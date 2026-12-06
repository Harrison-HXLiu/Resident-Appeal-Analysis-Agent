# -*- coding: utf-8 -*-
"""Evaluate D+, BGE and fusion on the Phase 4.2-A independent test."""
import argparse
import json
import os
import pickle
import sys

import numpy as np
import polars as pl
import torch
import torch.nn.functional as F
import yaml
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
B = os.path.join(ROOT, "02_ACTIVE", "phase42_model_freeze")
T = os.path.join(B, "test_v3")
WORK = os.path.join(T, "workbench")
OUT = os.path.join(B, "experiments")
MAC = os.path.join(ROOT, "_phase4_semantic_delivery", "model_cache", "hfl--chinese-macbert-base")
BGE = os.path.join(ROOT, "_phase4_semantic_delivery", "model_cache", "BAAI--bge-base-zh-v1.5")
sys.path.insert(0, os.path.join(WD, "tools"))
import annotation_workbench as aw  # noqa: E402
from train_dplus import Net  # noqa: E402


def met(y, p, labels=None):
    return {"n": len(y), "accuracy": round(float(accuracy_score(y, p)), 4),
            "macro_f1": round(float(f1_score(y, p, average="macro", labels=labels, zero_division=0)), 4),
            "micro_f1": round(float(f1_score(y, p, average="micro", zero_division=0)), 4),
            "macro_denominator": len(labels) if labels else len(set(y) | set(p))}


def ht_ids(tok, text, max_len=320, head=192, tail=128):
    ids = tok(text or "", add_special_tokens=False, truncation=False)["input_ids"]
    if len(ids) > max_len:
        ids = ids[:head] + ids[-tail:]
    ids = [tok.cls_token_id] + ids[:max_len - 2] + [tok.sep_token_id]
    mask = [1] * len(ids) + [0] * (max_len - len(ids))
    ids = ids + [tok.pad_token_id] * (max_len - len(ids))
    return torch.tensor(ids), torch.tensor(mask)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--tag", default="Dplus")
    args = ap.parse_args()
    tr = pl.read_parquet(os.path.join(OUT, "dataset_train_plus.parquet"))
    l1s = sorted(set(tr["l1"].to_list())); l2s = sorted(set(tr["l2"].to_list()))
    m1 = {x: i for i, x in enumerate(l1s)}; m2 = {x: i for i, x in enumerate(l2s)}
    parent = {r["l2"]: r["l1"] for r in tr.select(["l1", "l2"]).unique().to_dicts()}
    children = {i: [] for i in m1.values()}
    for c, p in parent.items(): children[m1[p]].append(m2[c])
    tax = yaml.safe_load(open(os.path.join(WD, "taxonomy_v1_1", "taxonomy_v1.1.yaml"), encoding="utf-8"))
    all_l2 = sorted(s["l2_id"] for l in tax["labels"] for s in l["secondary"])
    labs = [json.loads(l) for l in open(os.path.join(WORK, "teacher_predictions.jsonl"), encoding="utf-8")]
    labs = [r for r in labs if r.get("annotation_status") == "completed" and r.get("data_quality_status") == "ok"]
    tm = pl.read_parquet(os.path.join(WORK, "private", "sample_map.parquet")).select(
        ["sample_id", "message_id", "sample_type"])
    ti = pl.read_parquet(os.path.join(T, "test_inputs.parquet"))
    terms = json.load(open(os.path.join(WORK, "private", "privacy_entity_terms.json"), encoding="utf-8"))["approved_terms"]
    rows = []
    for r in labs:
        mid = tm.filter(pl.col("sample_id") == r["sample_id"])["message_id"][0]
        t = ti.filter(pl.col("message_id") == mid)
        if not t.height: continue
        text = ((t["title_masked"][0] or "") + " " + (t["content_masked"][0] or "")).strip()
        safe, _, res = aw.sanitize(text, terms)
        if res or len(safe) < 10: continue
        rows.append({"sample_id": r["sample_id"], "text": safe, "l1": r["topic_l1_id"].split("_")[0],
                     "l2": r["topic_l2_id"], "sample_type": tm.filter(pl.col("sample_id") == r["sample_id"])["sample_type"][0]})
    data = pl.DataFrame(rows); texts = data["text"].to_list()
    y1 = [r["l1"] for r in rows]; y2 = [r["l2"] for r in rows]
    out = {"evaluable": data.height, "reference_source": "SAME_SOURCE_BLIND_REFERENCE"}

    tok = AutoTokenizer.from_pretrained(MAC, local_files_only=True)
    net = Net(MAC, len(l1s), len(l2s)).cuda()
    net.load_state_dict(torch.load(os.path.join(OUT, f"model_{args.tag}.pt"), map_location="cuda")); net.eval()
    p1, p2, probs = [], [], []
    with torch.no_grad():
        for i in range(0, len(texts), 16):
            ids = []; masks = []
            for t in texts[i:i + 16]:
                a, b = ht_ids(tok, t); ids.append(a); masks.append(b)
            ids = torch.stack(ids).cuda(); masks = torch.stack(masks).cuda()
            with torch.cuda.amp.autocast(): o1, o2 = net(ids, masks)
            q1 = o1.argmax(1); q2 = o2.clone()
            for j, pred in enumerate(q1.tolist()):
                mask = torch.full_like(q2[j], -1e4)
                if children.get(pred): mask[children[pred]] = q2[j, children[pred]]
                q2[j] = mask
            p1.extend(q1.cpu().tolist()); p2.extend(q2.argmax(1).cpu().tolist())
            probs.append(F.softmax(q2.float(), 1).cpu().numpy())
    probs = np.concatenate(probs, 0)
    pred1 = [l1s[i] for i in p1]; pred2 = [l2s[i] for i in p2]
    from collections import Counter as _C
    sup3 = sorted([k for k, n in _C(y2).items() if n >= 3])
    sup1 = sorted(set(y2))
    out["Dplus"] = {"l1": met(y1, pred1, labels=l1s), "l2_full_133": met(y2, pred2, labels=all_l2),
                    "l2_supported": met(y2, pred2, labels=l2s),
                    "l2_support_ge3": met(y2, pred2, labels=sup3),
                    "l2_support_ge1": met(y2, pred2, labels=sup1)}
    pl.DataFrame({"sample_id": data["sample_id"], "sample_type": data["sample_type"],
                  "true_l1": y1, "true_l2": y2, "pred_l1": pred1, "pred_l2": pred2,
                  "prob_l2": probs.max(1)}).write_parquet(
        os.path.join(OUT, f"test_pred_{args.tag}.parquet"))
    np.save(os.path.join(OUT, f"test_prob_{args.tag}.npy"), probs)

    # BGE
    if os.path.exists(os.path.join(OUT, "bge_head.pkl")):
        obj = pickle.load(open(os.path.join(OUT, "bge_head.pkl"), "rb"))
        from sentence_transformers import SentenceTransformer
        enc = SentenceTransformer(BGE, device="cuda")
        E = enc.encode(texts, batch_size=64, normalize_embeddings=True).astype(np.float32)
        bp = obj["model"].predict_proba(E)
        classes = list(obj["model"].classes_)
        bpred = [classes[i] for i in bp.argmax(1)]
        out["BGE"] = {"l2_full_133": met(y2, bpred, labels=all_l2),
                      "l2_supported": met(y2, bpred, labels=l2s),
                      "l2_support_ge3": met(y2, bpred, labels=sup3)}
        # align to l2s for fusion
        B = np.zeros((len(texts), len(l2s)), dtype=np.float32)
        for j, c in enumerate(classes):
            if c in m2: B[:, m2[c]] = bp[:, j]
        out["BGE"]["classes"] = len(classes)
    else:
        B = None; out["BGE"] = "NOT_RUN"

    # fusion alpha chosen on val probabilities
    if B is not None and os.path.exists(os.path.join(OUT, "val_prob_bge.npy")):
        vd = np.load(os.path.join(OUT, f"val_prob_{args.tag}.npy")); vb = np.load(os.path.join(OUT, "val_prob_bge.npy"))
        va = pl.read_parquet(os.path.join(WD, "gate6", "dataset_val.parquet"))
        yv = va["l2"].to_list()
        vclasses = pickle.load(open(os.path.join(OUT, "bge_head.pkl"), "rb"))["model"].classes_.tolist()
        VB = np.zeros((len(yv), len(l2s)), dtype=np.float32)
        for j, c in enumerate(vclasses):
            if c in m2: VB[:, m2[c]] = vb[:, j]
        best = None
        for a in np.linspace(0, 1, 11):
            pp = a * vd + (1 - a) * VB
            pred = [l2s[i] for i in pp.argmax(1)]
            score = f1_score(yv, pred, average="macro", labels=l2s, zero_division=0)
            if best is None or score > best[0]: best = (score, round(float(a), 2))
        alpha = best[1]
        fp = alpha * probs + (1 - alpha) * B
        fpred = [l2s[i] for i in fp.argmax(1)]
        out["fusion"] = {"alpha": alpha, "val_macro_supported": round(float(best[0]), 4),
                         "l2_full_133": met(y2, fpred, labels=all_l2),
                         "l2_supported": met(y2, fpred, labels=l2s),
                         "l2_support_ge3": met(y2, fpred, labels=sup3)}
    json.dump(out, open(os.path.join(OUT, "EXPERIMENT_TEST_METRICS.json"), "w", encoding="utf-8"),
              ensure_ascii=False, indent=1)
    json.dump(out, open(os.path.join(OUT, f"TEST_METRICS_{args.tag}.json"), "w", encoding="utf-8"),
              ensure_ascii=False, indent=1)
    print(json.dumps(out, ensure_ascii=False, indent=1))


if __name__ == "__main__":
    main()
