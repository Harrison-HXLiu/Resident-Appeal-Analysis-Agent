# -*- coding: utf-8 -*-
"""Evaluate a saved Gate 6 neural model on the frozen Gate 5 test set."""
import argparse
import json
import os
import sys

import polars as pl
import torch
import torch.nn.functional as F
from sklearn.metrics import accuracy_score, f1_score
from transformers import AutoTokenizer

import sys as _sys
import pathlib as _pl

for _p in _pl.Path(__file__).resolve().parents:
    if (_p / "legacy_paths.py").exists():
        _sys.path.insert(0, str(_p))
        break

from legacy_paths import project_root  # noqa: E402

ROOT = str(project_root())
WD = os.path.join(ROOT, "02_ACTIVE", "phase41_semantic_quality")
G6 = os.path.join(WD, "gate6")
TESTS = os.path.join(WD, "annotation_v2_tests")
POOL = os.path.join(ROOT, "_phase4_semantic_delivery", "taxonomy", "topic_research_sample.parquet")
MAC = os.path.join(ROOT, "_phase4_semantic_delivery", "model_cache", "hfl--chinese-macbert-base")
sys.path.insert(0, os.path.join(WD, "tools"))
import annotation_workbench as aw  # noqa: E402
from gate6_train_transformer import Net  # noqa: E402


def met(y, p):
    return {"n": len(y), "accuracy": round(float(accuracy_score(y, p)), 4),
            "macro_f1": round(float(f1_score(y, p, average="macro", zero_division=0)), 4),
            "micro_f1": round(float(f1_score(y, p, average="micro", zero_division=0)), 4)}


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--tag", default="D")
    args = ap.parse_args()
    train = pl.read_parquet(os.path.join(G6, "dataset_train.parquet"))
    l1s = sorted(set(train["l1"].to_list()))
    l2s = sorted(set(train["l2"].to_list()))
    m1 = {x: i for i, x in enumerate(l1s)}
    m2 = {x: i for i, x in enumerate(l2s)}
    parent = {r["l2"]: r["l1"] for r in train.select(["l1", "l2"]).unique().to_dicts()}

    labs = []
    for line in open(os.path.join(TESTS, "teacher_predictions.jsonl"), encoding="utf-8"):
        r = json.loads(line)
        if r.get("annotation_status") == "completed" and r.get("data_quality_status") == "ok":
            labs.append(r)
    lab = pl.DataFrame(labs)
    tmap = pl.read_parquet(os.path.join(TESTS, "private", "sample_map.parquet")).select(
        ["sample_id", "message_id", "sample_type", "hard_reason"])
    pool = pl.read_parquet(POOL, columns=["message_id", "title_masked", "content_masked"])
    df = lab.join(tmap, on="sample_id", how="left").join(pool, on="message_id", how="left")
    terms = json.load(open(os.path.join(TESTS, "private", "privacy_entity_terms.json"),
                           encoding="utf-8"))["approved_terms"]
    rows = []
    for r in df.to_dicts():
        text = ((r["title_masked"] or "") + " " + (r["content_masked"] or "")).strip()
        safe, _, residual = aw.sanitize(text, terms)
        if residual or len(safe) < 10:
            continue
        l2 = r["topic_l2_id"]
        if l2 not in m2:
            continue
        rows.append({"text": safe, "l1": r["topic_l1_id"].split("_")[0], "l2": l2,
                     "sample_type": r["sample_type"], "hard_reason": r["hard_reason"]})
    test = pl.DataFrame(rows)

    tok = AutoTokenizer.from_pretrained(MAC)
    net = Net(MAC, len(l1s), len(l2s), "hier").cuda()
    net.load_state_dict(torch.load(os.path.join(G6, f"model_{args.tag}.pt"), map_location="cuda"))
    net.eval()
    p1, p2 = [], []
    texts = test["text"].to_list()
    with torch.no_grad():
        for i in range(0, len(texts), 16):
            e = tok(texts[i:i + 16], truncation=True, max_length=320, padding=True,
                    return_tensors="pt").to("cuda")
            with torch.cuda.amp.autocast():
                o1, o2 = net(e["input_ids"], e["attention_mask"])
            q1 = o1.argmax(1)
            q2 = o2.clone()
            for j, pred in enumerate(q1.tolist()):
                keep = [m2[x] for x in l2s if parent[x] == l1s[pred]]
                mask = torch.full_like(q2[j], -1e4)
                mask[keep] = q2[j, keep]
                q2[j] = mask
            p1.extend(q1.cpu().tolist())
            p2.extend(q2.argmax(1).cpu().tolist())
    out = {"tag": args.tag, "test_rows": test.height,
           "l1": met(test["l1"].to_list(), [l1s[i] for i in p1]),
           "l2": met(test["l2"].to_list(), [l2s[i] for i in p2])}
    for subset in ("probability", "hard"):
        sub = test.with_row_index().filter(pl.col("sample_type") == subset)
        idx = sub["index"].to_list()
        out[subset] = {"n": len(idx),
                       "l1": met([test["l1"][i] for i in idx], [l1s[p1[i]] for i in idx]),
                       "l2": met([test["l2"][i] for i in idx], [l2s[p2[i]] for i in idx])}
    json.dump(out, open(os.path.join(G6, f"GATE5_EVAL_{args.tag}.json"), "w", encoding="utf-8"),
              ensure_ascii=False, indent=1)
    print(json.dumps(out, ensure_ascii=False, indent=1))


if __name__ == "__main__":
    main()
