#!/usr/bin/env python3
"""Phase 8.2 — fast hidden-state linear heads v3: extract frozen hidden states WITH the selected v3_r16 LoRA adapter active,
train linear L1/L2 heads on the 9,910-row v3 train set, evaluate on holdout533 dev, and measure forward-only speed.
Goal: see whether an adapter-conditioned linear probe can approach SFT-constrained quality at ~100 samples/s for a full national scan."""
from __future__ import annotations

import argparse
import json
import time
from pathlib import Path

import numpy as np
import pandas as pd
import torch
import torch.nn as nn
import torch.nn.functional as F


class Heads(nn.Module):
    def __init__(self, h, n1, n2):
        super().__init__()
        self.l1 = nn.Linear(h, n1)
        self.l2 = nn.Linear(h, n2)

    def forward(self, x):
        return self.l1(x), self.l2(x)


def macro_f1(gold, pred, labels):
    per = {}
    for lab in labels:
        tp = sum(1 for g, p in zip(gold, pred) if g == lab and p == lab)
        fp = sum(1 for g, p in zip(gold, pred) if g != lab and p == lab)
        fn = sum(1 for g, p in zip(gold, pred) if g == lab and p != lab)
        pr = tp / (tp + fp) if tp + fp else 0.0
        rc = tp / (tp + fn) if tp + fn else 0.0
        f1 = 2 * pr * rc / (pr + rc) if pr + rc else 0.0
        if tp + fn > 0 or tp + fp > 0:
            per[lab] = {"precision": pr, "recall": rc, "f1": f1, "support": tp + fn}
    return float(np.mean([v["f1"] for v in per.values()])) if per else 0.0, per


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--model-dir", default="/root/autodl-tmp/rads/models/Qwen3.5-9B")
    ap.add_argument("--adapter-dir", default="/root/autodl-tmp/rads/checkpoints/phase82/v3_r16/latest")
    ap.add_argument("--taxonomy", default="/root/autodl-tmp/rads/datasets/phase81/taxonomy/TAXONOMY_V01.json")
    ap.add_argument("--train", default="/root/autodl-tmp/rads/datasets/phase82/v3_train_v1.parquet")
    ap.add_argument("--holdout-input", default="/root/autodl-tmp/rads/datasets/phase82/freeze_dev_holdout585_input.parquet")
    ap.add_argument("--holdout-pred", default="/root/autodl-tmp/rads/outputs/phase82/EVAL_v3_holdout533_dev.pred.parquet")
    ap.add_argument("--speed-data", default="/root/autodl-tmp/rads/datasets/phase81/empirical_sample_100k_v1.parquet")
    ap.add_argument("--speed-limit", type=int, default=5000)
    ap.add_argument("--out-dir", default="/root/autodl-tmp/rads/outputs/phase82/hidden_head_v3")
    ap.add_argument("--max-len", type=int, default=384)
    ap.add_argument("--batch-size", type=int, default=48)
    ap.add_argument("--epochs", type=int, default=120)
    ap.add_argument("--seed", type=int, default=20261217)
    args = ap.parse_args()
    from transformers import AutoTokenizer, AutoModelForImageTextToText
    torch.manual_seed(args.seed); np.random.seed(args.seed)
    out_dir = Path(args.out_dir); out_dir.mkdir(parents=True, exist_ok=True)
    tax = json.load(open(args.taxonomy, encoding="utf-8"))
    l1_ids = [x["l1_id"] for x in tax["l1"]]; l2_ids = [x["l2_id"] for x in tax["l2"]]
    l1_idx = {k: i for i, k in enumerate(l1_ids)}; l2_idx = {k: i for i, k in enumerate(l2_ids)}
    l2_parent = [l1_idx[x["l1_id"]] for x in tax["l2"]]
    tr = pd.read_parquet(args.train)
    tr = tr[tr["v01_primary_l1"].isin(l1_idx) & tr["v01_primary_l2"].isin(l2_idx)].reset_index(drop=True)
    hid = pd.read_parquet(args.holdout_input, columns=["sample_id", "text"]).astype({"sample_id": str})
    hpred = pd.read_parquet(args.holdout_pred, columns=["sample_id", "gold_l1", "gold_l2"]).astype({"sample_id": str})
    hd = hpred.merge(hid, on="sample_id", how="inner")
    tok = AutoTokenizer.from_pretrained(args.model_dir, local_files_only=True)
    if tok.pad_token_id is None:
        tok.pad_token = tok.eos_token
    pad = tok.pad_token_id
    model = AutoModelForImageTextToText.from_pretrained(args.model_dir, dtype=torch.bfloat16, attn_implementation="sdpa",
                                                        local_files_only=True, low_cpu_mem_usage=True)
    if hasattr(model, "set_use_kernels"):
        try:
            model.set_use_kernels(False)
        except Exception:
            pass
    if args.adapter_dir:
        from peft import PeftModel
        model = PeftModel.from_pretrained(model, args.adapter_dir)
        print("loaded adapter", args.adapter_dir, flush=True)
    model.to("cuda").eval()
    base = model.base_model.model if hasattr(model, "base_model") and hasattr(model.base_model, "model") else model
    inner = getattr(base, "model", base)
    print("inner class", inner.__class__.__name__, "train", len(tr), "holdout", len(hd), flush=True)

    def extract(texts, bs, max_len, do_len_sort=False, tag="extract"):
        enc = tok(texts, truncation=True, max_length=max_len, add_special_tokens=True, padding=False)["input_ids"]
        order = list(range(len(enc)))
        if do_len_sort:
            order.sort(key=lambda i: len(enc[i]))
        lasts, means = [None] * len(enc), [None] * len(enc)
        ntok = 0; t0 = time.time()
        with torch.no_grad():
            for start in range(0, len(order), bs):
                idxs = order[start:start + bs]
                chunk = [enc[i] for i in idxs]
                mlen = max(len(x) for x in chunk)
                ids = torch.tensor([[pad] * (mlen - len(x)) + x for x in chunk], dtype=torch.long, device="cuda")
                attn = torch.tensor([[0] * (mlen - len(x)) + [1] * len(x) for x in chunk], dtype=torch.long, device="cuda")
                out = inner(input_ids=ids, attention_mask=attn, use_cache=False)
                h = out.last_hidden_state.float()
                last = h[:, -1]
                m = attn.unsqueeze(-1).float()
                mean = (h * m).sum(1) / m.sum(1).clamp(min=1)
                for j, i in enumerate(idxs):
                    lasts[i] = last[j].cpu().numpy().astype(np.float32)
                    means[i] = mean[j].cpu().numpy().astype(np.float32)
                ntok += int(attn.sum())
                if (start // bs) % 40 == 0:
                    print(f"{tag} {min(start+bs,len(order))}/{len(order)} elapsed={time.time()-t0:.1f}s", flush=True)
        return np.stack(lasts), np.stack(means), time.time() - t0, ntok

    t_all = time.time()
    Xtr_l, Xtr_m, el_tr, ntok_tr = extract(tr["text"].astype(str).tolist(), args.batch_size, args.max_len, tag="train")
    Xtr = {"last": torch.tensor(Xtr_l), "mean": torch.tensor(Xtr_m)}
    y1tr = torch.tensor([l1_idx[x] for x in tr["v01_primary_l1"]], dtype=torch.long)
    y2tr = torch.tensor([l2_idx[x] for x in tr["v01_primary_l2"]], dtype=torch.long)
    Xh_l, Xh_m, el_h, ntok_h = extract(hd["text"].astype(str).tolist(), args.batch_size, args.max_len, tag="holdout")
    Xh = {"last": torch.tensor(Xh_l), "mean": torch.tensor(Xh_m)}
    gold1 = hd["gold_l1"].astype(str).tolist(); gold2 = hd["gold_l2"].astype(str).tolist()
    m_idx = [i for i, g in enumerate(gold2) if g in l2_idx]
    parent_t = torch.tensor(l2_parent, dtype=torch.long).to("cuda")
    results = {}
    for pooling in ("last", "mean"):
        torch.manual_seed(args.seed)
        X = Xtr[pooling].to("cuda"); Xv = Xh[pooling].to("cuda")
        heads = Heads(X.shape[1], len(l1_ids), len(l2_ids)).to("cuda")
        opt = torch.optim.AdamW(heads.parameters(), lr=2e-3, weight_decay=1e-2)
        best = None
        for ep in range(1, args.epochs + 1):
            heads.train(); opt.zero_grad()
            perm = torch.randperm(len(X), device="cuda")
            l1, l2 = heads(X[perm])
            loss = F.cross_entropy(l1, y1tr.to("cuda")[perm]) + F.cross_entropy(l2, y2tr.to("cuda")[perm])
            loss.backward(); opt.step()
            if ep in (40, 80, 120) or ep == args.epochs:
                heads.eval()
                with torch.no_grad():
                    l1v, l2v = heads(Xv)
                    p1 = l1v.argmax(1)
                    p2 = l2v.masked_fill(parent_t.unsqueeze(0) != p1.unsqueeze(1), float("-inf")).argmax(1)
                rec_loss = float(loss.item())
                if best is None or rec_loss < best[0]:
                    best = (rec_loss, ep, p1.cpu().clone(), p2.cpu().clone())
        pred1 = [l1_ids[i] for i in best[2].tolist()]; pred2 = [l2_ids[i] for i in best[3].tolist()]
        l1_acc = sum(a == b for a, b in zip(pred1, gold1)) / len(gold1)
        l1_f1, _ = macro_f1(gold1, pred1, l1_ids)
        l2_acc = sum(pred2[i] == gold2[i] for i in m_idx) / len(m_idx)
        l2_f1, _ = macro_f1([gold2[i] for i in m_idx], [pred2[i] for i in m_idx], l2_ids)
        results[pooling] = {"best_epoch": best[1], "train_loss": best[0], "holdout_n": len(gold1), "holdout_matched_n": len(m_idx),
                            "l1_acc": l1_acc, "l1_macro_f1": l1_f1, "l2_acc": l2_acc, "l2_macro_f1": l2_f1}
        print(pooling, results[pooling], flush=True)
        torch.save({"l1_state": heads.l1.state_dict(), "l2_state": heads.l2.state_dict(), "l1_ids": l1_ids, "l2_ids": l2_ids,
                    "dim": int(X.shape[1]), "args": vars(args), "pooling": pooling}, out_dir / f"hidden_heads_v3_{pooling}.pt")
    sp = pd.read_parquet(args.speed_data, columns=["text"]).head(args.speed_limit)
    torch.cuda.reset_peak_memory_stats()
    Xs_l, Xs_m, el_sp, ntok_sp = extract(sp["text"].astype(str).tolist(), 64, args.max_len, do_len_sort=True, tag="speed")
    speed = {"n": len(sp), "batch_size": 64, "max_len": args.max_len, "len_sorted": True, "use_instruction_prompt": False,
             "samples_per_s": round(len(sp) / max(el_sp, 1e-6), 3), "tokens_per_s": round(ntok_sp / max(el_sp, 1e-6), 1),
             "elapsed_s": round(el_sp, 2), "peak_alloc_gib": round(torch.cuda.max_memory_allocated() / 2**30, 3),
             "est_hours_1_992_550": round(1992550 / max(len(sp) / max(el_sp, 1e-6), 1e-6) / 3600, 2)}
    summary = {"route": "fast_hidden_state_heads_v3_with_adapter", "adapter": args.adapter_dir, "base_model": args.model_dir,
               "train_rows": len(tr), "max_len": args.max_len, "epochs": args.epochs, "results_holdout533_ai_ref": results,
               "comparison": {"sft_v3_holdout533": {"l1_acc": 0.861163, "l2_acc": 0.737336, "l2_macro_f1": 0.690803},
                              "hidden_base_v2_mean": {"l1_acc": 0.787992, "l2_acc": 0.613508}},
               "speed_5000_empirical": speed, "extract_train_s": round(el_tr, 1), "extract_holdout_s": round(el_h, 1),
               "note": "Linear heads on hidden states of Qwen3.5-9B with v3_r16 LoRA adapter active (raw text, no instruction prompt); trained on 9,910 v3 rows; holdout533 gold is AI reference.",
               "elapsed_total_s": round(time.time() - t_all, 1)}
    (out_dir / "HIDDEN_HEAD_V3_RESULT.json").write_text(json.dumps(summary, ensure_ascii=False, indent=2), encoding="utf-8")
    print(json.dumps({"results": results, "speed": speed}, ensure_ascii=False)[:1200])


if __name__ == "__main__":
    main()
