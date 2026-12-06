# -*- coding: utf-8 -*-
"""Evaluate frozen V2 (theme) and ctype head on the Phase 4.2-A test set."""
import json
import os
import pickle
import sys

import numpy as np
import polars as pl
import torch
import torch.nn.functional as F
import yaml
from sklearn.metrics import accuracy_score, f1_score, confusion_matrix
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
WORK = os.path.join(B, "test_v3", "workbench")
OUT = os.path.join(B, "test_v3")
MAC = os.path.join(ROOT, "_phase4_semantic_delivery", "model_cache", "hfl--chinese-macbert-base")
sys.path.insert(0, os.path.join(WD, "tools"))
import annotation_workbench as aw  # noqa: E402
from gate6_train_transformer import Net  # noqa: E402


def met(y, p, labels=None):
    return {"n": len(y), "accuracy": round(float(accuracy_score(y, p)), 4),
            "macro_f1": round(float(f1_score(y, p, average="macro", labels=labels, zero_division=0)), 4),
            "micro_f1": round(float(f1_score(y, p, average="micro", zero_division=0)), 4),
            "macro_denominator": len(labels) if labels else len(set(y) | set(p))}


def load_labels():
    labs = []
    for line in open(os.path.join(WORK, "teacher_predictions.jsonl"), encoding="utf-8"):
        r = json.loads(line); labs.append(r)
    return labs


def main():
    train = pl.read_parquet(os.path.join(WD, "gate6", "dataset_train.parquet"))
    l1s = sorted(set(train["l1"].to_list())); l2s = sorted(set(train["l2"].to_list()))
    m1 = {x: i for i, x in enumerate(l1s)}; m2 = {x: i for i, x in enumerate(l2s)}
    parent = {r["l2"]: r["l1"] for r in train.select(["l1", "l2"]).unique().to_dicts()}
    tax = yaml.safe_load(open(os.path.join(WD, "taxonomy_v1_1", "taxonomy_v1.1.yaml"), encoding="utf-8"))
    all_l2 = sorted(s["l2_id"] for l in tax["labels"] for s in l["secondary"])
    labs = load_labels()
    tm = pl.read_parquet(os.path.join(WORK, "private", "sample_map.parquet")).select(
        ["sample_id", "message_id", "sample_type", "hard_reason"])
    ti = pl.read_parquet(os.path.join(OUT, "test_inputs.parquet"))
    terms = json.load(open(os.path.join(WORK, "private", "privacy_entity_terms.json"), encoding="utf-8"))["approved_terms"]
    rows = []
    for r in labs:
        if not (r.get("annotation_status") == "completed" and r.get("data_quality_status") == "ok"):
            continue
        t = ti.filter(pl.col("message_id") == tm.filter(pl.col("sample_id") == r["sample_id"])["message_id"][0])
        if not t.height:
            continue
        text = ((t["title_masked"][0] or "") + " " + (t["content_masked"][0] or "")).strip()
        safe, _, res = aw.sanitize(text, terms)
        if res or len(safe) < 10:
            continue
        rows.append({"sample_id": r["sample_id"], "text": safe, "l1": r["topic_l1_id"].split("_")[0],
                     "l2": r["topic_l2_id"], "ctype": r["ctype_normalized"],
                     "sample_type": tm.filter(pl.col("sample_id") == r["sample_id"])["sample_type"][0]})
    data = pl.DataFrame(rows)
    print("evaluable", data.height)
    tok = AutoTokenizer.from_pretrained(MAC, local_files_only=True)
    net = Net(MAC, len(l1s), len(l2s), "hier").cuda()
    net.load_state_dict(torch.load(os.path.join(WD, "gate6", "model_D.pt"), map_location="cuda"))
    net.eval()
    p1, p2, prob2 = [], [], []
    texts = data["text"].to_list()
    with torch.no_grad():
        for i in range(0, len(texts), 16):
            e = tok(texts[i:i + 16], truncation=True, max_length=320, padding=True, return_tensors="pt").to("cuda")
            with torch.cuda.amp.autocast(): o1, o2 = net(e["input_ids"], e["attention_mask"])
            q1 = o1.argmax(1); q2 = o2.clone()
            for j, pred in enumerate(q1.tolist()):
                keep = [m2[x] for x in l2s if parent[x] == l1s[pred]]
                mask = torch.full_like(q2[j], -1e4); mask[keep] = q2[j, keep]; q2[j] = mask
            p1.extend(q1.cpu().tolist()); p2.extend(q2.argmax(1).cpu().tolist())
            prob2.append(F.softmax(q2.float(), dim=1).cpu().numpy())
    prob2 = np.concatenate(prob2, 0)
    y1 = [r["l1"] for r in rows]; y2 = [r["l2"] for r in rows]
    pred1 = [l1s[i] for i in p1]; pred2 = [l2s[i] for i in p2]
    res = {"rows_all": len(labs), "evaluable": data.height,
           "excluded": len(labs) - data.height,
           "excluded_detail": {
               "privacy_flagged": sum(1 for r in labs if r.get("annotation_status") == "privacy_flagged"),
               "insufficient_text": sum(1 for r in labs if r.get("data_quality_status") == "insufficient_text"),
               "form_noise": sum(1 for r in labs if r.get("data_quality_status") == "form_noise"),
           },
           "l1": met(y1, pred1, labels=sorted(set(l1s))),
           "l2_full_133": met(y2, pred2, labels=all_l2),
           "l2_supported": met(y2, pred2, labels=l2s),
           "reference_source": "SAME_SOURCE_BLIND_REFERENCE (Qoder isolated blind annotation)"}
    for subset in ("probability", "hard"):
        idx = [i for i, x in enumerate(data["sample_type"].to_list()) if x == subset]
        res[subset] = {"n": len(idx),
                       "l1": met([y1[i] for i in idx], [pred1[i] for i in idx], labels=sorted(set(l1s))),
                       "l2_full_133": met([y2[i] for i in idx], [pred2[i] for i in idx], labels=all_l2),
                       "l2_supported": met([y2[i] for i in idx], [pred2[i] for i in idx], labels=l2s)}
    json.dump(res, open(os.path.join(OUT, "V2_TEST_METRICS.json"), "w", encoding="utf-8"),
              ensure_ascii=False, indent=1)
    pl.DataFrame({"sample_id": data["sample_id"], "true_l1": y1, "pred_l1": pred1,
                  "true_l2": y2, "pred_l2": pred2, "prob_l2": prob2.max(1),
                  "sample_type": data["sample_type"]}).write_parquet(
        os.path.join(OUT, "V2_TEST_PREDICTIONS.parquet"))
    print(json.dumps(res, ensure_ascii=False, indent=1))

    # ctype evaluation
    cp = os.path.join(B, "ctype", "ctype_model.pkl")
    if os.path.exists(cp):
        obj = pickle.load(open(cp, "rb"))
        from sklearn.metrics import classification_report
        # encode with D encoder
        from transformers import AutoModel
        enc = AutoModel.from_pretrained(MAC, local_files_only=True).cuda()
        st = torch.load(os.path.join(WD, "gate6", "model_D.pt"), map_location="cpu")
        enc.load_state_dict({k[4:]: v for k, v in st.items() if k.startswith("enc.")}); enc.eval()
        E = []
        with torch.no_grad():
            for i in range(0, len(texts), 64):
                e = tok(texts[i:i + 64], truncation=True, max_length=320, padding=True, return_tensors="pt").to("cuda")
                with torch.cuda.amp.autocast():
                    h = enc(input_ids=e["input_ids"], attention_mask=e["attention_mask"]).last_hidden_state[:, 0]
                E.append(h.float().cpu().numpy())
        E = np.concatenate(E, 0)
        cpred = obj["model"].predict(E)
        ctrue = [r["ctype"] for r in rows]
        cm = confusion_matrix(ctrue, cpred, labels=obj["classes"])
        cr = {"rows": len(rows), "classes": obj["classes"],
              "macro_f1": round(float(f1_score(ctrue, cpred, average="macro", zero_division=0)), 4),
              "micro_f1": round(float(f1_score(ctrue, cpred, average="micro", zero_division=0)), 4),
              "accuracy": round(float(accuracy_score(ctrue, cpred)), 4),
              "report": classification_report(ctrue, cpred, output_dict=True, zero_division=0),
              "confusion": cm.tolist()}
        json.dump(cr, open(os.path.join(OUT, "CTYPE_TEST_METRICS.json"), "w", encoding="utf-8"),
                  ensure_ascii=False, indent=1)
        print("ctype", json.dumps({k: cr[k] for k in ("rows", "macro_f1", "micro_f1", "accuracy")}, ensure_ascii=False))


if __name__ == "__main__":
    main()
