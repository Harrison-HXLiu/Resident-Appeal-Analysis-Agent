# -*- coding: utf-8 -*-
"""A4 lightweight baseline: char/word TF-IDF + linear ctype classifier."""
import json
import os
import sys

import numpy as np
import polars as pl
from sklearn.feature_extraction.text import TfidfVectorizer
from sklearn.linear_model import LogisticRegression
from sklearn.metrics import accuracy_score, classification_report, confusion_matrix, f1_score
from sklearn.pipeline import FeatureUnion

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
OUT = os.path.join(B, "ctype")
T = os.path.join(B, "test_v3")
WORK = os.path.join(T, "workbench")
sys.path.insert(0, os.path.join(WD, "tools"))
import annotation_workbench as aw  # noqa: E402


def met(y, p):
    return {"accuracy": round(float(accuracy_score(y, p)), 4),
            "macro_f1": round(float(f1_score(y, p, average="macro", zero_division=0)), 4),
            "micro_f1": round(float(f1_score(y, p, average="micro", zero_division=0)), 4),
            "weighted_f1": round(float(f1_score(y, p, average="weighted", zero_division=0)), 4)}


def load_test_texts():
    labs = [json.loads(l) for l in open(os.path.join(WORK, "teacher_predictions.jsonl"), encoding="utf-8")]
    labs = [r for r in labs if r.get("annotation_status") == "completed"
            and r.get("data_quality_status") == "ok" and r.get("topic_l1_id")]
    tm = pl.read_parquet(os.path.join(WORK, "private", "sample_map.parquet")).select(
        ["sample_id", "message_id"])
    ti = pl.read_parquet(os.path.join(T, "test_inputs.parquet"))
    terms = json.load(open(os.path.join(WORK, "private", "privacy_entity_terms.json"),
                           encoding="utf-8"))["approved_terms"]
    rows = []
    for r in labs:
        mid = tm.filter(pl.col("sample_id") == r["sample_id"])["message_id"][0]
        t = ti.filter(pl.col("message_id") == mid)
        if not t.height:
            continue
        text = ((t["title_masked"][0] or "") + " " + (t["content_masked"][0] or "")).strip()
        safe, _, res = aw.sanitize(text, terms)
        if res or len(safe) < 10:
            continue
        rows.append({"text": safe, "ctype": r["ctype_normalized"]})
    return pl.DataFrame(rows)


def main():
    tr = pl.read_parquet(os.path.join(WD, "gate6", "dataset_train.parquet"))
    va = pl.read_parquet(os.path.join(WD, "gate6", "dataset_val.parquet"))
    feats = FeatureUnion([
        ("word", TfidfVectorizer(ngram_range=(1, 2), min_df=2, max_features=200000, sublinear_tf=True)),
        ("char", TfidfVectorizer(analyzer="char_wb", ngram_range=(1, 3), min_df=2,
                                 max_features=300000, sublinear_tf=True)),
    ])
    Xtr = feats.fit_transform(tr["text"].to_list())
    Xva = feats.transform(va["text"].to_list())
    ytr = tr["ctype"].to_list(); yva = va["ctype"].to_list()
    clf = LogisticRegression(max_iter=2000, class_weight="balanced", n_jobs=-1)
    clf.fit(Xtr, ytr)
    pva = clf.predict(Xva)
    out = {"model": "tfidf_wordchar_logreg", "train_rows": tr.height, "val_rows": va.height,
           "val": met(yva, list(pva)),
           "val_report": classification_report(yva, list(pva), output_dict=True, zero_division=0),
           "val_confusion": confusion_matrix(yva, list(pva), labels=sorted(set(ytr))).tolist(),
           "classes": sorted(set(ytr))}
    te = load_test_texts()
    if te.height:
        Xte = feats.transform(te["text"].to_list())
        pte = clf.predict(Xte)
        yte = te["ctype"].to_list()
        out["test"] = {"rows": te.height, **met(yte, list(pte)),
                       "macro_denominator": len(sorted(set(ytr)))}
        out["test_report"] = classification_report(yte, list(pte), output_dict=True, zero_division=0)
        out["test_confusion"] = confusion_matrix(yte, list(pte),
                                                 labels=sorted(set(ytr))).tolist()
    json.dump(out, open(os.path.join(OUT, "tfidf_baseline_metrics.json"), "w", encoding="utf-8"),
              ensure_ascii=False, indent=1)
    print(json.dumps({k: out[k] for k in ("model", "val", "test") if k in out},
                     ensure_ascii=False, indent=1))


if __name__ == "__main__":
    main()
