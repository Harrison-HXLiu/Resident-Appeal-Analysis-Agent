# -*- coding: utf-8 -*-
"""Gate 6 transformer experiments C/D/E/F.

Modes:
  l1    : single L1 head (MacBERT only, scheme C)
  hier  : shared encoder + L1/L2 heads, masked L2 decoding (D/E)
  focal : shared encoder + L1 CE + class-weighted focal L2 (F)
"""
import argparse
import json
import math
import os
import time
from collections import Counter

import numpy as np
import polars as pl
import torch
import torch.nn as nn
import torch.nn.functional as F
from sklearn.metrics import accuracy_score, f1_score
from torch.utils.data import DataLoader, Dataset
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
G6 = os.path.join(WD, "gate6")
CACHE = os.path.join(ROOT, "_phase4_semantic_delivery", "model_cache")
ENCODERS = {"macbert": os.path.join(CACHE, "hfl--chinese-macbert-base"),
            "roberta": os.path.join(CACHE, "hfl--chinese-roberta-wwm-ext")}


class DS(Dataset):
    def __init__(self, texts, y1, y2, tok, max_len):
        self.t, self.y1, self.y2, self.tok, self.max_len = texts, y1, y2, tok, max_len

    def __len__(self):
        return len(self.t)

    def __getitem__(self, i):
        e = self.tok(self.t[i], truncation=True, max_length=self.max_len,
                     padding="max_length", return_tensors="pt")
        return (e["input_ids"][0], e["attention_mask"][0],
                torch.tensor(self.y1[i]), torch.tensor(self.y2[i]))


class Net(nn.Module):
    def __init__(self, path, n1, n2, mode, drop=0.1):
        super().__init__()
        self.enc = AutoModel.from_pretrained(path)
        h = self.enc.config.hidden_size
        self.drop = nn.Dropout(drop)
        self.mode = mode
        self.h1 = nn.Linear(h, n1)
        self.h2 = nn.Linear(h, n2) if mode != "l1" else None

    def forward(self, ids, mask):
        out = self.enc(input_ids=ids, attention_mask=mask).last_hidden_state[:, 0]
        z = self.drop(out)
        return self.h1(z), (self.h2(z) if self.h2 is not None else None)


def metrics(y, p):
    return {"accuracy": round(float(accuracy_score(y, p)), 4),
            "macro_f1": round(float(f1_score(y, p, average="macro", zero_division=0)), 4),
            "micro_f1": round(float(f1_score(y, p, average="micro", zero_division=0)), 4),
            "weighted_f1": round(float(f1_score(y, p, average="weighted", zero_division=0)), 4)}


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--encoder", choices=list(ENCODERS), required=True)
    ap.add_argument("--mode", choices=["l1", "hier", "focal"], required=True)
    ap.add_argument("--tag", required=True)
    ap.add_argument("--epochs", type=int, default=2)
    ap.add_argument("--max_len", type=int, default=320)
    ap.add_argument("--batch", type=int, default=16)
    ap.add_argument("--lr", type=float, default=2e-5)
    ap.add_argument("--no_class_weight", action="store_true")
    args = ap.parse_args()

    train = pl.read_parquet(os.path.join(G6, "dataset_train.parquet"))
    val = pl.read_parquet(os.path.join(G6, "dataset_val.parquet"))
    l1s = sorted(set(train["l1"].to_list()))
    l2s = sorted(set(train["l2"].to_list()))
    m1 = {x: i for i, x in enumerate(l1s)}
    m2 = {x: i for i, x in enumerate(l2s)}
    train = train.filter(pl.col("l1").is_in(l1s) & pl.col("l2").is_in(l2s))
    val = val.filter(pl.col("l1").is_in(l1s) & pl.col("l2").is_in(l2s))
    l2_parent = {}
    for r in train.select(["l1", "l2"]).unique().to_dicts():
        l2_parent[m2[r["l2"]]] = m1[r["l1"]]
    children = {i: [] for i in m1.values()}
    for c, p in l2_parent.items():
        children[p].append(c)

    cnt1 = Counter(train["l1"].to_list())
    w1 = torch.tensor([min(10.0, math.sqrt(sum(cnt1.values()) / max(1, cnt1[x]))) for x in l1s],
                      dtype=torch.float32)
    cnt = Counter(train["l2"].to_list())
    w2 = torch.tensor([min(20.0, math.sqrt(sum(cnt.values()) / max(1, cnt[x]))) for x in l2s],
                      dtype=torch.float32)
    tok = AutoTokenizer.from_pretrained(ENCODERS[args.encoder])
    tr = DS(train["text"].to_list(), [m1[x] for x in train["l1"]],
            [m2[x] for x in train["l2"]], tok, args.max_len)
    va = DS(val["text"].to_list(), [m1[x] for x in val["l1"]],
            [m2[x] for x in val["l2"]], tok, args.max_len)
    tl = DataLoader(tr, batch_size=args.batch, shuffle=True, num_workers=0)
    vl = DataLoader(va, batch_size=args.batch, shuffle=False, num_workers=0)

    dev = "cuda" if torch.cuda.is_available() else "cpu"
    net = Net(ENCODERS[args.encoder], len(l1s), len(l2s), args.mode).to(dev)
    opt = torch.optim.AdamW(net.parameters(), lr=args.lr)
    scaler = torch.cuda.amp.GradScaler(enabled=(dev == "cuda"))
    if args.no_class_weight:
        w1 = torch.ones_like(w1)
        w2 = torch.ones_like(w2)
    w1 = w1.to(dev)
    w2 = w2.to(dev)
    best = {"score": -1}
    t0 = time.time()
    for ep in range(1, args.epochs + 1):
        net.train()
        for ids, mask, y1, y2 in tl:
            ids, mask, y1, y2 = ids.to(dev), mask.to(dev), y1.to(dev), y2.to(dev)
            opt.zero_grad()
            with torch.cuda.amp.autocast(enabled=(dev == "cuda")):
                o1, o2 = net(ids, mask)
                loss = F.cross_entropy(o1, y1, weight=w1)
                if o2 is not None:
                    if args.mode == "focal":
                        ce = F.cross_entropy(o2, y2, weight=w2, reduction="none")
                        pt = torch.exp(-ce)
                        loss = loss + ((1 - pt) ** 2 * ce).mean()
                    else:
                        loss = loss + F.cross_entropy(o2, y2, weight=w2)
            scaler.scale(loss).backward()
            scaler.step(opt)
            scaler.update()
        net.eval()
        p1s, p2s, t1s, t2s = [], [], [], []
        with torch.no_grad():
            for ids, mask, y1, y2 in vl:
                ids, mask = ids.to(dev), mask.to(dev)
                with torch.cuda.amp.autocast(enabled=(dev == "cuda")):
                    o1, o2 = net(ids, mask)
                p1 = o1.argmax(1)
                p1s.extend(p1.cpu().tolist())
                t1s.extend(y1.tolist())
                if o2 is not None:
                    maskl2 = torch.full_like(o2, -1e4)
                    for i, pv in enumerate(p1.cpu().tolist()):
                        if children.get(pv):
                            maskl2[i, children[pv]] = o2[i, children[pv]]
                    p2s.extend(maskl2.argmax(1).cpu().tolist())
                    t2s.extend(y2.tolist())
        res = {"epoch": ep, "l1": metrics(t1s, p1s), "elapsed_seconds": round(time.time() - t0, 1)}
        if p2s:
            res["l2"] = metrics(t2s, p2s)
            score = res["l2"]["macro_f1"]
        else:
            score = res["l1"]["macro_f1"]
        print(json.dumps(res, ensure_ascii=False))
        if score > best["score"]:
            best = dict(res, score=score,
                        pred_l1=[l1s[i] for i in p1s],
                        pred_l2=[l2s[i] for i in p2s] if p2s else [],
                        true_l1=list(val["l1"]), true_l2=list(val["l2"]) if p2s else [])
    out = {"model": f"{args.tag}_{args.encoder}_{args.mode}", "args": vars(args),
           "n_train": train.height, "n_val": val.height,
           "best": {k: v for k, v in best.items() if k not in ("pred_l1", "pred_l2", "true_l1", "true_l2")}}
    json.dump(out, open(os.path.join(G6, f"metrics_{args.tag}.json"), "w", encoding="utf-8"),
              ensure_ascii=False, indent=1)
    if best.get("pred_l1"):
        data = {"true_l1": best["true_l1"], "pred_l1": best["pred_l1"]}
        if best.get("pred_l2"):
            data["true_l2"] = best["true_l2"]
            data["pred_l2"] = best["pred_l2"]
        pl.DataFrame(data).write_parquet(os.path.join(G6, f"pred_{args.tag}.parquet"))
    torch.save(net.state_dict(), os.path.join(G6, f"model_{args.tag}.pt"))
    print(json.dumps({k: out[k] for k in ("model", "best")}, ensure_ascii=False, indent=1))


if __name__ == "__main__":
    main()
