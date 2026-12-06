# -*- coding: utf-8 -*-
"""Temperature scaling for the TF-IDF ctype candidate (fit on val only)."""
import json
import os
import pickle
import sys

import numpy as np
import polars as pl
from scipy.optimize import minimize_scalar
from sklearn.metrics import f1_score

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
sys.path.insert(0, os.path.join(OUT))
import train_tfidf_ctype as tt  # noqa: E402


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
        out[str(t)] = ({"coverage": round(float(m.mean()), 4), "accepted": int(m.sum()),
                        "accuracy": round(float((pred[m] == y[m]).mean()), 4),
                        "macro_f1": round(float(f1_score(y[m], pred[m], average="macro",
                                                        zero_division=0)), 4)}
                       if m.sum() else {"coverage": 0.0, "accepted": 0})
    return out


def softmax(z):
    z = z - z.max(1, keepdims=True)
    e = np.exp(z)
    return e / e.sum(1, keepdims=True)


def main():
    obj = pickle.load(open(os.path.join(OUT, "tfidf_plus_model.pkl"), "rb"))
    feats, clf, classes = obj["features"], obj["model"], list(obj["classes"])
    va = pl.read_parquet(os.path.join(WD, "gate6", "dataset_val.parquet"))
    Xv = feats.transform(va["text"].to_list())
    yv = np.array(va["ctype"].to_list())
    zv = clf.decision_function(Xv)
    p_raw = softmax(zv)

    def nll(logT):
        p = softmax(zv / np.exp(logT))
        return -np.log(np.clip(p[np.arange(len(yv)), [classes.index(x) for x in yv]], 1e-12, 1)).mean()

    res = minimize_scalar(nll, bounds=(np.log(0.2), np.log(10.0)), method="bounded")
    T = float(np.exp(res.x))
    p_cal = softmax(zv / T)
    te = tt.load_test_texts()
    out = {"temperature": round(T, 4), "val_rows": len(yv),
           "val_ece_raw": ece(p_raw, yv, classes),
           "val_ece_calibrated": ece(p_cal, yv, classes)}
    if te.height:
        Xt = feats.transform(te["text"].to_list())
        yt = np.array(te["ctype"].to_list())
        zt = clf.decision_function(Xt)
        ptr = softmax(zt); ptc = softmax(zt / T)
        pred = np.array([classes[i] for i in ptc.argmax(1)])
        out.update({
            "test_rows": te.height,
            "test_ece_raw": ece(ptr, yt, classes),
            "test_ece_calibrated": ece(ptc, yt, classes),
            "test_rejection_raw": rejection(ptr, yt, classes),
            "test_rejection_calibrated": rejection(ptc, yt, classes),
            "test_accuracy_calibrated": round(float((pred == yt).mean()), 4),
            "test_macro_f1_calibrated": round(float(f1_score(yt, pred, average="macro",
                                                             zero_division=0)), 4),
        })
    json.dump(out, open(os.path.join(OUT, "tfidf_plus_calibration.json"), "w", encoding="utf-8"),
              ensure_ascii=False, indent=1)
    with open(os.path.join(OUT, "tfidf_plus_temperature.json"), "w", encoding="utf-8") as f:
        json.dump({"temperature": T, "model": "tfidf_plus_model.pkl"}, f, indent=1)
    print(json.dumps(out, ensure_ascii=False, indent=1))


if __name__ == "__main__":
    main()
