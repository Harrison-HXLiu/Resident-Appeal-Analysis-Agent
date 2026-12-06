# -*- coding: utf-8 -*-
"""A4 final ctype candidate: TF-IDF word+char + LogisticRegression, with calibration/rejection."""
import argparse
import json
import os
import pickle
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


def met(y, p, labels=None):
    return {"accuracy": round(float(accuracy_score(y, p)), 4),
            "macro_f1": round(float(f1_score(y, p, average="macro", labels=labels,
                                             zero_division=0)), 4),
            "micro_f1": round(float(f1_score(y, p, average="micro", zero_division=0)), 4),
            "weighted_f1": round(float(f1_score(y, p, average="weighted", zero_division=0)), 4)}


def ece(probs, y, classes, bins=15):
    conf = probs.max(1)
    pred = np.array([classes[i] for i in probs.argmax(1)])
    acc = (pred == y).astype(float)
    edges = np.linspace(0, 1, bins + 1)
    total = 0.0
    for lo, hi in zip(edges[:-1], edges[1:]):
        m = (conf >= lo) & (conf < hi)
        if m.sum():
            total += m.sum() / len(y) * abs(conf[m].mean() - acc[m].mean())
    return round(float(total), 4)


def rejection(probs, y, classes, thresholds=(0.4, 0.5, 0.6, 0.7, 0.8, 0.9)):
    conf = probs.max(1)
    pred = np.array([classes[i] for i in probs.argmax(1)])
    out = {}
    for t in thresholds:
        m = conf >= t
        if m.sum():
            out[str(t)] = {"coverage": round(float(m.mean()), 4),
                           "accepted": int(m.sum()),
                           "accuracy": round(float((pred[m] == y[m]).mean()), 4),
                           "macro_f1": round(float(f1_score(y[m], pred[m], average="macro",
                                                           zero_division=0)), 4)}
        else:
            out[str(t)] = {"coverage": 0.0, "accepted": 0}
    return out


def load_test_texts():
    labs = [json.loads(l) for l in open(os.path.join(WORK, "teacher_predictions.jsonl"),
                                        encoding="utf-8")]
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
    ap = argparse.ArgumentParser()
    ap.add_argument("--train", default=os.path.join(B, "experiments", "dataset_train_plus.parquet"))
    ap.add_argument("--tag", default="tfidf_plus")
    args = ap.parse_args()
    tr = pl.read_parquet(args.train)
    va = pl.read_parquet(os.path.join(WD, "gate6", "dataset_val.parquet"))
    feats = FeatureUnion([
        ("word", TfidfVectorizer(ngram_range=(1, 2), min_df=2, max_features=200000,
                                 sublinear_tf=True)),
        ("char", TfidfVectorizer(analyzer="char_wb", ngram_range=(1, 3), min_df=2,
                                 max_features=300000, sublinear_tf=True)),
    ])
    Xtr = feats.fit_transform(tr["text"].to_list())
    Xva = feats.transform(va["text"].to_list())
    clf = LogisticRegression(max_iter=2000, class_weight="balanced", n_jobs=-1)
    clf.fit(Xtr, tr["ctype"].to_list())
    classes = list(clf.classes_)
    yva = np.array(va["ctype"].to_list())
    pva = clf.predict_proba(Xva)
    out = {"model": "tfidf_wordchar_logreg", "tag": args.tag, "train": args.train,
           "train_rows": tr.height, "val_rows": va.height, "classes": classes,
           "val": met(yva, [classes[i] for i in pva.argmax(1)]),
           "val_ece": ece(pva, yva, classes),
           "val_rejection": rejection(pva, yva, classes),
           "val_report": classification_report(yva, [classes[i] for i in pva.argmax(1)],
                                               output_dict=True, zero_division=0)}
    te = load_test_texts()
    if te.height:
        pte = clf.predict_proba(feats.transform(te["text"].to_list()))
        yte = np.array(te["ctype"].to_list())
        out["test"] = {"rows": te.height, **met(yte, [classes[i] for i in pte.argmax(1)])}
        out["test_ece"] = ece(pte, yte, classes)
        out["test_rejection"] = rejection(pte, yte, classes)
        out["test_report"] = classification_report(yte, [classes[i] for i in pte.argmax(1)],
                                                   output_dict=True, zero_division=0)
        out["test_confusion"] = confusion_matrix(yte, [classes[i] for i in pte.argmax(1)],
                                                 labels=classes).tolist()
    with open(os.path.join(OUT, f"{args.tag}_model.pkl"), "wb") as f:
        pickle.dump({"features": feats, "model": clf, "classes": classes,
                     "train": args.train}, f, protocol=4)
    json.dump(out, open(os.path.join(OUT, f"{args.tag}_metrics.json"), "w", encoding="utf-8"),
              ensure_ascii=False, indent=1)
    print(json.dumps({k: out[k] for k in ("tag", "val", "val_ece", "test", "test_ece")
                      if k in out}, ensure_ascii=False, indent=1))


if __name__ == "__main__":
    main()
