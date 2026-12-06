# -*- coding: utf-8 -*-
"""A4: frozen D encoder + 7-class ctype head."""
import json
import os
import pickle

import numpy as np
import polars as pl
import torch
from sklearn.linear_model import LogisticRegression
from sklearn.metrics import accuracy_score, classification_report, f1_score
from sklearn.neural_network import MLPClassifier
from transformers import AutoModel, AutoTokenizer

import sys as _sys
import pathlib as _pl

for _p in _pl.Path(__file__).resolve().parents:
    if (_p / "legacy_paths.py").exists():
        _sys.path.insert(0, str(_p))
        break

from legacy_paths import project_root  # noqa: E402

ROOT = str(project_root())
WD = os.path.join(ROOT, "02_ACTIVE", "phase41_semantic_quality")
OUT = os.path.join(ROOT, "02_ACTIVE", "phase42_model_freeze", "ctype")
MAC = os.path.join(ROOT, "_phase4_semantic_delivery", "model_cache", "hfl--chinese-macbert-base")
CKPT = os.path.join(WD, "gate6", "model_D.pt")


def encode(model, tok, texts, device="cuda"):
    out = []
    with torch.no_grad():
        for i in range(0, len(texts), 64):
            e = tok(texts[i:i + 64], truncation=True, max_length=320, padding=True,
                    return_tensors="pt").to(device)
            with torch.cuda.amp.autocast():
                h = model(input_ids=e["input_ids"], attention_mask=e["attention_mask"]).last_hidden_state[:, 0]
            out.append(h.float().cpu().numpy())
    return np.concatenate(out, 0)


def met(y, p):
    return {"accuracy": round(float(accuracy_score(y, p)), 4),
            "macro_f1": round(float(f1_score(y, p, average="macro", zero_division=0)), 4),
            "micro_f1": round(float(f1_score(y, p, average="micro", zero_division=0)), 4),
            "weighted_f1": round(float(f1_score(y, p, average="weighted", zero_division=0)), 4)}


def main():
    os.makedirs(OUT, exist_ok=True)
    tr = pl.read_parquet(os.path.join(WD, "gate6", "dataset_train.parquet"))
    va = pl.read_parquet(os.path.join(WD, "gate6", "dataset_val.parquet"))
    classes = sorted(set(tr["ctype"].to_list()))
    model = AutoModel.from_pretrained(MAC, local_files_only=True).cuda()
    state = torch.load(CKPT, map_location="cpu")
    enc_state = {k[4:]: v for k, v in state.items() if k.startswith("enc.")}
    model.load_state_dict(enc_state)
    model.eval()
    tok = AutoTokenizer.from_pretrained(MAC, local_files_only=True)
    Xtr = encode(model, tok, tr["text"].to_list())
    Xva = encode(model, tok, va["text"].to_list())
    ytr = np.array(tr["ctype"].to_list()); yva = np.array(va["ctype"].to_list())
    results = {}
    best = None
    for name, clf in [
        ("logreg", LogisticRegression(max_iter=3000, class_weight="balanced", n_jobs=-1)),
        ("mlp", MLPClassifier(hidden_layer_sizes=(256,), max_iter=60, early_stopping=True,
                              random_state=20261205)),
    ]:
        clf.fit(Xtr, ytr)
        pred = clf.predict(Xva)
        r = met(yva, pred)
        r["report"] = classification_report(yva, pred, output_dict=True, zero_division=0)
        results[name] = r
        if best is None or r["macro_f1"] > best[1]["macro_f1"]:
            best = (name, r, clf, pred)
    name, r, clf, pred = best
    with open(os.path.join(OUT, "ctype_model.pkl"), "wb") as f:
        pickle.dump({"model": clf, "classes": classes, "encoder": MAC, "max_len": 320}, f)
    json.dump({"selected": name, "classes": classes, "val": results,
               "train_rows": tr.height, "val_rows": va.height},
              open(os.path.join(OUT, "ctype_metrics.json"), "w", encoding="utf-8"),
              ensure_ascii=False, indent=1)
    np.save(os.path.join(OUT, "ctype_val_pred.npy"), pred)
    print(json.dumps({"selected": name, "classes": classes,
                      "val": {k: results[k] for k in results}}, ensure_ascii=False, indent=1))


if __name__ == "__main__":
    main()
