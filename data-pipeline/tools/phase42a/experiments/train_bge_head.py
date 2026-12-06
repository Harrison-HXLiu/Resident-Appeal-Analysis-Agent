# -*- coding: utf-8 -*-
"""A3.2: BGE embedding + class-balanced linear/MLP head."""
import json
import os
import pickle

import numpy as np
import polars as pl
from sklearn.linear_model import LogisticRegression
from sklearn.metrics import accuracy_score, f1_score
from sklearn.neural_network import MLPClassifier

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
OUT = os.path.join(B, "experiments")
MODEL = os.path.join(ROOT, "_phase4_semantic_delivery", "model_cache", "BAAI--bge-base-zh-v1.5")
TR = os.path.join(OUT, "dataset_train_plus.parquet")
VA = os.path.join(WD, "gate6", "dataset_val.parquet")


def met(y, p):
    return {"accuracy": round(float(accuracy_score(y, p)), 4),
            "macro_f1": round(float(f1_score(y, p, average="macro", zero_division=0)), 4),
            "micro_f1": round(float(f1_score(y, p, average="micro", zero_division=0)), 4)}


def main():
    os.makedirs(OUT, exist_ok=True)
    tr = pl.read_parquet(TR); va = pl.read_parquet(VA)
    from sentence_transformers import SentenceTransformer
    m = SentenceTransformer(MODEL, device="cuda")
    Xtr = m.encode(tr["text"].to_list(), batch_size=64, normalize_embeddings=True,
                   show_progress_bar=True).astype(np.float32)
    Xva = m.encode(va["text"].to_list(), batch_size=64, normalize_embeddings=True,
                   show_progress_bar=True).astype(np.float32)
    ytr = np.array(tr["l2"].to_list()); yva = np.array(va["l2"].to_list())
    models = [("logreg", LogisticRegression(max_iter=3000, class_weight="balanced", n_jobs=-1)),
              ("mlp", MLPClassifier(hidden_layer_sizes=(512,), max_iter=40, early_stopping=True,
                                    random_state=20261205))]
    results = {}; best = None
    for name, clf in models:
        clf.fit(Xtr, ytr)
        pred = clf.predict(Xva)
        prob = clf.predict_proba(Xva)
        r = met(yva, pred); r["classes"] = list(clf.classes_)
        results[name] = r
        if best is None or r["macro_f1"] > best[1]["macro_f1"]:
            best = (name, r, clf, pred, prob)
    name, r, clf, pred, prob = best
    with open(os.path.join(OUT, "bge_head.pkl"), "wb") as f:
        pickle.dump({"model": clf, "model_name": name, "encoder": MODEL}, f)
    np.save(os.path.join(OUT, "val_prob_bge.npy"), prob)
    out = {"selected": name, "train_rows": tr.height, "val_rows": va.height,
           "val": results}
    json.dump(out, open(os.path.join(OUT, "metrics_BGE.json"), "w", encoding="utf-8"),
              ensure_ascii=False, indent=1)
    print(json.dumps(out, ensure_ascii=False, indent=1))


if __name__ == "__main__":
    main()
