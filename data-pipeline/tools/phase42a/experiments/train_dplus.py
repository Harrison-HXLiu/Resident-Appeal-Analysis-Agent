# -*- coding: utf-8 -*-
"""A3.1: D+ warm-start hierarchical classifier with head-tail text and reliability weights."""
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
MAC = os.path.join(ROOT, "_phase4_semantic_delivery", "model_cache", "hfl--chinese-macbert-base")
OUT = os.path.join(B, "experiments")


class HTDataset(Dataset):
    def __init__(self, texts, y1, y2, w, tok, max_len=320, head=192, tail=128):
        self.items = []
        for t, a, b, ww in zip(texts, y1, y2, w):
            ids = tok(t or "", add_special_tokens=False, truncation=False)["input_ids"]
            if len(ids) > max_len:
                ids = ids[:head] + ids[-tail:]
            ids = [tok.cls_token_id] + ids[:max_len - 2] + [tok.sep_token_id]
            mask = [1] * len(ids)
            pad = max_len - len(ids)
            ids += [tok.pad_token_id] * pad; mask += [0] * pad
            self.items.append((torch.tensor(ids), torch.tensor(mask), torch.tensor(a),
                               torch.tensor(b), torch.tensor(ww, dtype=torch.float32)))

    def __len__(self):
        return len(self.items)

    def __getitem__(self, i):
        return self.items[i]


class Net(nn.Module):
    def __init__(self, path, n1, n2):
        super().__init__()
        from transformers import AutoModel
        self.enc = AutoModel.from_pretrained(path)
        h = self.enc.config.hidden_size
        self.drop = nn.Dropout(0.1); self.h1 = nn.Linear(h, n1); self.h2 = nn.Linear(h, n2)

    def forward(self, ids, mask):
        z = self.drop(self.enc(input_ids=ids, attention_mask=mask).last_hidden_state[:, 0])
        return self.h1(z), self.h2(z)


def metrics(y, p, labels=None):
    return {"accuracy": round(float(accuracy_score(y, p)), 4),
            "macro_f1": round(float(f1_score(y, p, average="macro", labels=labels, zero_division=0)), 4),
            "micro_f1": round(float(f1_score(y, p, average="micro", zero_division=0)), 4),
            "macro_denominator": len(labels) if labels else len(set(y) | set(p))}


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--tag", default="Dplus")
    ap.add_argument("--train", default=os.path.join(B, "experiments", "dataset_train_plus.parquet"))
    ap.add_argument("--val", default=os.path.join(WD, "gate6", "dataset_val.parquet"))
    ap.add_argument("--epochs", type=int, default=3)
    ap.add_argument("--batch", type=int, default=16)
    ap.add_argument("--lr", type=float, default=1e-5)
    ap.add_argument("--no_reliability", action="store_true")
    args = ap.parse_args()
    os.makedirs(OUT, exist_ok=True)
    tr = pl.read_parquet(args.train); va = pl.read_parquet(args.val)
    l1s = sorted(set(tr["l1"].to_list())); l2s = sorted(set(tr["l2"].to_list()))
    m1 = {x: i for i, x in enumerate(l1s)}; m2 = {x: i for i, x in enumerate(l2s)}
    parent = {r["l2"]: r["l1"] for r in tr.select(["l1", "l2"]).unique().to_dicts()}
    children = {i: [] for i in m1.values()}
    for c, p in parent.items(): children[m1[p]].append(m2[c])
    tok = AutoTokenizer.from_pretrained(MAC, local_files_only=True)
    def weights(df):
        w = np.ones(df.height, dtype=np.float32)
        if not args.no_reliability:
            amb = np.array(df["ambiguity"].to_list(), dtype=bool)
            conf = np.array(df["confidence"].to_list(), dtype=float)
            w[amb] = 0.5
            w[conf < 0.6] = np.minimum(w[conf < 0.6], 0.7)
        return w
    ds_tr = HTDataset(tr["text"].to_list(), [m1[x] for x in tr["l1"]],
                      [m2[x] for x in tr["l2"]], weights(tr), tok)
    ds_va = HTDataset(va["text"].to_list(), [m1[x] for x in va["l1"]],
                      [m2[x] for x in va["l2"]], np.ones(va.height, dtype=np.float32), tok)
    tl = DataLoader(ds_tr, batch_size=args.batch, shuffle=True); vl = DataLoader(ds_va, batch_size=32)
    cnt1 = Counter(tr["l1"].to_list()); cnt2 = Counter(tr["l2"].to_list())
    w1 = torch.tensor([min(10.0, math.sqrt(sum(cnt1.values()) / max(1, cnt1[x]))) for x in l1s])
    w2 = torch.tensor([min(20.0, math.sqrt(sum(cnt2.values()) / max(1, cnt2[x]))) for x in l2s])
    net = Net(MAC, len(l1s), len(l2s)).cuda()
    state = torch.load(os.path.join(WD, "gate6", "model_D.pt"), map_location="cpu")
    net.load_state_dict(state)
    opt = torch.optim.AdamW(net.parameters(), lr=args.lr)
    scaler = torch.cuda.amp.GradScaler(enabled=True)
    best = None; t0 = time.time()
    for ep in range(1, args.epochs + 1):
        net.train()
        for ids, mask, y1, y2, ww in tl:
            ids, mask, y1, y2, ww = ids.cuda(), mask.cuda(), y1.cuda(), y2.cuda(), ww.cuda()
            opt.zero_grad()
            with torch.cuda.amp.autocast():
                o1, o2 = net(ids, mask)
                loss = (F.cross_entropy(o1, y1, reduction="none", weight=w1.cuda()) * ww).mean()
                loss = loss + (F.cross_entropy(o2, y2, reduction="none", weight=w2.cuda()) * ww).mean()
            scaler.scale(loss).backward(); scaler.step(opt); scaler.update()
        net.eval(); p1, p2, yt1, yt2 = [], [], [], []; prob = []
        with torch.no_grad():
            for ids, mask, y1, y2, ww in vl:
                ids, mask = ids.cuda(), mask.cuda()
                with torch.cuda.amp.autocast(): o1, o2 = net(ids, mask)
                q1 = o1.argmax(1); q2 = o2.clone()
                for j, pred in enumerate(q1.tolist()):
                    mask2 = torch.full_like(q2[j], -1e4)
                    if children.get(pred): mask2[children[pred]] = q2[j, children[pred]]
                    q2[j] = mask2
                p1.extend(q1.cpu().tolist()); p2.extend(q2.argmax(1).cpu().tolist())
                prob.append(F.softmax(q2.float(), 1).cpu().numpy())
                yt1.extend(y1.tolist()); yt2.extend(y2.tolist())
        r = {"epoch": ep,
             "l1": metrics([l1s[i] for i in yt1], [l1s[i] for i in p1], labels=l1s),
             "l2_full_133": metrics([l2s[i] for i in yt2], [l2s[i] for i in p2], labels=sorted(parent)),
             "l2_supported": metrics([l2s[i] for i in yt2], [l2s[i] for i in p2], labels=l2s),
             "elapsed": round(time.time() - t0, 1)}
        print(json.dumps(r, ensure_ascii=False))
        score = r["l2_supported"]["macro_f1"]
        if best is None or score > best[0]:
            best = (score, r, {k: v.cpu().clone() for k, v in net.state_dict().items()}, prob, p1, p2)
    torch.save(best[2], os.path.join(OUT, f"model_{args.tag}.pt"))
    np.save(os.path.join(OUT, f"val_prob_{args.tag}.npy"), np.concatenate(best[3], 0))
    pl.DataFrame({"true_l1": va["l1"], "pred_l1": [l1s[i] for i in best[4]],
                  "true_l2": va["l2"], "pred_l2": [l2s[i] for i in best[5]]}).write_parquet(
        os.path.join(OUT, f"pred_{args.tag}.parquet"))
    out = {"model": args.tag, "train_rows": tr.height, "val_rows": va.height,
           "args": vars(args), "best": best[1]}
    json.dump(out, open(os.path.join(OUT, f"metrics_{args.tag}.json"), "w", encoding="utf-8"),
              ensure_ascii=False, indent=1)
    print(json.dumps({"model": args.tag, "best": best[1]}, ensure_ascii=False, indent=1))


if __name__ == "__main__":
    main()
