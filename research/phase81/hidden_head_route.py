#!/usr/bin/env python3
"""Route 1 (comparison): Qwen3.5-9B text hidden states + hierarchical L1/L2 heads + secondary multilabel head.
Frozen base in this baseline; evaluates same teacher-inherit validation split as SFT route.
"""
from __future__ import annotations

import argparse
import hashlib
import json
import time
from pathlib import Path

import numpy as np
import pandas as pd
import torch
import torch.nn as nn
import torch.nn.functional as F

from eval_sft import build_prompt, macro_f1


def split_val(df, seed, val_ratio=0.1):
    val = []
    for l2, grp in df.groupby("v01_primary_l2"):
        idx = list(grp.index)
        idx.sort(key=lambda i: hashlib.sha1(f"{seed}:{df.at[i, 'sample_id']}".encode()).hexdigest())
        if len(idx) >= 4:
            val += idx[:max(1, round(len(idx) * val_ratio))]
    return sorted(val)


class Heads(nn.Module):
    def __init__(self, h, n1, n2):
        super().__init__()
        self.l1 = nn.Linear(h, n1)
        self.l2 = nn.Linear(h, n2)
        self.sec = nn.Linear(h, n2)

    def forward(self, x):
        return self.l1(x), self.l2(x), self.sec(x)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--model-dir", default="/root/autodl-tmp/rads/models/Qwen3.5-9B")
    ap.add_argument("--data", default="/root/autodl-tmp/rads/datasets/phase81/teacher_v01_inherit_train.parquet")
    ap.add_argument("--taxonomy", default="/root/autodl-tmp/rads/datasets/phase81/taxonomy/TAXONOMY_V01.json")
    ap.add_argument("--out", default="/root/autodl-tmp/rads/outputs/phase81/HIDDEN_HEAD_ROUTE.json")
    ap.add_argument("--ckpt", default="/root/autodl-tmp/rads/checkpoints/phase81/hidden_heads_v01.pt")
    ap.add_argument("--seed", type=int, default=20261214)
    ap.add_argument("--val-ratio", type=float, default=0.1)
    ap.add_argument("--max-len", type=int, default=512)
    ap.add_argument("--max-text-chars", type=int, default=900)
    ap.add_argument("--batch-size", type=int, default=8)
    ap.add_argument("--epochs", type=int, default=60)
    ap.add_argument("--lr", type=float, default=2e-3)
    ap.add_argument("--pooling", choices=["last", "mean"], default="last")
    args = ap.parse_args()
    from transformers import AutoTokenizer, AutoModelForImageTextToText
    torch.manual_seed(args.seed); np.random.seed(args.seed)
    tax = json.load(open(args.taxonomy, encoding="utf-8"))
    l1_ids = [x["l1_id"] for x in tax["l1"]]
    l2_ids = [x["l2_id"] for x in tax["l2"]]
    l1_idx = {k: i for i, k in enumerate(l1_ids)}
    l2_idx = {k: i for i, k in enumerate(l2_ids)}
    l2_parent = [l1_idx[x["l1_id"]] for x in tax["l2"]]
    df = pd.read_parquet(args.data).reset_index(drop=True)
    val_idx = split_val(df, args.seed, args.val_ratio)
    train_idx = [i for i in range(len(df)) if i not in set(val_idx)]
    tok = AutoTokenizer.from_pretrained(args.model_dir, local_files_only=True)
    if tok.pad_token_id is None:
        tok.pad_token = tok.eos_token
    t0 = time.time()
    # tokenize prompts
    enc = []
    for i, row in df.iterrows():
        ids = build_prompt(row, tax, tok, args.max_len, args.max_text_chars)
        enc.append(ids)
    tok_s = time.time() - t0
    model = AutoModelForImageTextToText.from_pretrained(args.model_dir, dtype=torch.bfloat16, attn_implementation="sdpa",
                                                        local_files_only=True, low_cpu_mem_usage=True)
    if hasattr(model, "set_use_kernels"):
        try:
            model.set_use_kernels(False)
        except Exception:
            pass
    model.to("cuda").eval()
    pad = tok.pad_token_id
    feats = []
    t1 = time.time()
    n_tok = 0
    bs = max(1, args.batch_size)
    with torch.no_grad():
        for s in range(0, len(enc), bs):
            chunk = enc[s:s + bs]
            mlen = max(len(x) for x in chunk)
            ids = torch.tensor([[pad] * (mlen - len(x)) + x for x in chunk], dtype=torch.long, device="cuda")
            attn = torch.tensor([[0] * (mlen - len(x)) + [1] * len(x) for x in chunk], dtype=torch.long, device="cuda")
            out = model(input_ids=ids, attention_mask=attn, output_hidden_states=True, use_cache=False)
            h = out.hidden_states[-1].float()  # [B,L,H]
            if args.pooling == "last":
                # left-padded batch: the final position is always the last real token
                v = h[:, -1]
            else:
                m = attn.unsqueeze(-1).float()
                v = (h * m).sum(1) / m.sum(1).clamp(min=1)
            feats.append(v.cpu())
            n_tok += int(attn.sum())
            if (s // bs) % 50 == 0:
                print(f"extract {min(s+bs,len(enc))}/{len(enc)} elapsed={time.time()-t1:.1f}s", flush=True)
    X = torch.cat(feats, 0)
    extract_s = time.time() - t1
    H = X.shape[1]
    y1 = torch.tensor([l1_idx[df.at[i, "v01_primary_l1"]] for i in range(len(df))], dtype=torch.long)
    y2 = torch.tensor([l2_idx[df.at[i, "v01_primary_l2"]] for i in range(len(df))], dtype=torch.long)
    Ysec = torch.zeros(len(df), len(l2_ids), dtype=torch.float32)
    for i in range(len(df)):
        for sid in str(df.at[i, "secondary_l2_ids"] or "").split("|"):
            if sid in l2_idx:
                Ysec[i, l2_idx[sid]] = 1.0
    tr = torch.tensor(train_idx, dtype=torch.long); va = torch.tensor(val_idx, dtype=torch.long)
    Xtr, Xva = X[tr].to("cuda"), X[va].to("cuda")
    y1tr, y1va = y1[tr].to("cuda"), y1[va].to("cuda")
    y2tr, y2va = y2[tr].to("cuda"), y2[va].to("cuda")
    s2tr, s2va = Ysec[tr].to("cuda"), Ysec[va].to("cuda")
    parent_t = torch.tensor(l2_parent, device="cuda", dtype=torch.long)
    heads = Heads(H, len(l1_ids), len(l2_ids)).to("cuda")
    opt = torch.optim.AdamW(heads.parameters(), lr=args.lr, weight_decay=1e-2)
    sec_pos = s2tr.sum(0)
    sec_w = ((len(tr) - sec_pos) / (sec_pos + 1.0)).clamp(min=1.0, max=20.0)
    best = None; history = []
    t2 = time.time()
    for ep in range(1, args.epochs + 1):
        heads.train(); opt.zero_grad()
        perm = torch.randperm(len(tr), device="cuda")
        xb = Xtr[perm]
        l1, l2, sec = heads(xb)
        loss = F.cross_entropy(l1, y1tr[perm]) + F.cross_entropy(l2, y2tr[perm]) + 0.5 * F.binary_cross_entropy_with_logits(sec, s2tr[perm], pos_weight=sec_w)
        loss.backward(); opt.step()
        if ep % 10 == 0 or ep == args.epochs:
            heads.eval()
            with torch.no_grad():
                l1v, l2v, secv = heads(Xva)
                vl = float(F.cross_entropy(l1v, y1va) + F.cross_entropy(l2v, y2va))
                vl1 = l1v.argmax(1); vl2 = l2v.argmax(1)
                acc1 = float((vl1 == y1va).float().mean()); acc2 = float((vl2 == y2va).float().mean())
            rec = {"epoch": ep, "train_loss": float(loss), "val_ce": vl, "val_l1_acc": acc1, "val_l2_acc": acc2}
            history.append(rec); print(rec, flush=True)
            if best is None or vl < best["val_ce"]:
                best = {"val_ce": vl, "epoch": ep, "state": {k: v.detach().cpu().clone() for k, v in heads.state_dict().items()}}
    # final eval with hierarchical legal constraint
    heads.load_state_dict(best["state"]); heads.eval()
    with torch.no_grad():
        l1v, l2v, secv = heads(Xva)
        p1 = l1v.argmax(1)
        masked = l2v.masked_fill(parent_t.unsqueeze(0) != p1.unsqueeze(1), float("-inf"))
        p2 = masked.argmax(1)
        # unconstrained L2 too
        p2_raw = l2v.argmax(1)
        psec = (torch.sigmoid(secv) >= 0.5).float()
    g1 = [l1_ids[i] for i in y1va.cpu().tolist()]; q1 = [l1_ids[i] for i in p1.cpu().tolist()]
    g2 = [l2_ids[i] for i in y2va.cpu().tolist()]; q2 = [l2_ids[i] for i in p2.cpu().tolist()]
    l1_f1, l1_per = macro_f1(g1, q1, l1_ids); l2_f1, l2_per = macro_f1(g2, q2, l2_ids)
    tp = fp = fn = 0
    gs = s2va.cpu().numpy(); ps = psec.cpu().numpy()
    tp = int(((gs == 1) & (ps == 1)).sum()); fp = int(((gs == 0) & (ps == 1)).sum()); fn = int(((gs == 1) & (ps == 0)).sum())
    pr = tp / (tp + fp) if tp + fp else 0.0; rc = tp / (tp + fn) if tp + fn else 0.0
    sec_f1 = 2 * pr * rc / (pr + rc) if pr + rc else 0.0
    nval = len(va)
    res = {
        "route": "hidden_state_hierarchical_heads_frozen_base", "pooling": args.pooling, "n": len(df), "val_n": nval,
        "train_n": len(tr), "epochs": args.epochs, "best_epoch": best["epoch"],
        "l1_accuracy": sum(a == b for a, b in zip(g1, q1)) / nval, "l2_accuracy": sum(a == b for a, b in zip(g2, q2)) / nval,
        "l2_accuracy_unconstrained": float((p2_raw == y2va).float().mean()),
        "l1_macro_f1": l1_f1, "l2_macro_f1": l2_f1,
        "secondary_precision": pr, "secondary_recall": rc, "secondary_f1": sec_f1,
        "tokenize_s": tok_s, "extract_s": extract_s, "extract_samples_per_s": len(df) / max(extract_s, 1e-6),
        "tokens_per_s": n_tok / max(extract_s, 1e-6), "heads_train_s": time.time() - t2,
        "peak_alloc_gib": torch.cuda.max_memory_allocated() / 2**30,
        "history": history, "per_l1": l1_per, "per_l2": l2_per,
    }
    outp = Path(args.out); outp.parent.mkdir(parents=True, exist_ok=True)
    outp.write_text(json.dumps(res, ensure_ascii=False, indent=2), encoding="utf-8")
    Path(args.ckpt).parent.mkdir(parents=True, exist_ok=True)
    torch.save({"state": best["state"], "l1_ids": l1_ids, "l2_ids": l2_ids, "args": vars(args)}, args.ckpt)
    print(json.dumps({k: res[k] for k in ("n", "val_n", "l1_accuracy", "l2_accuracy", "l2_accuracy_unconstrained", "l1_macro_f1", "l2_macro_f1", "secondary_f1", "extract_samples_per_s", "extract_s", "peak_alloc_gib")}, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
