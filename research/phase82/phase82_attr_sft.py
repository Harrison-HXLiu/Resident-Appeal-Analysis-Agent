#!/usr/bin/env python3
"""Phase 8.2 — attribute SFT (诉求性质 + 情感倾向) on the 1,200-row AI trial labels.
Single short-output prompt: "诉求性质：X；情感倾向：Y". Stratified 80/20 split; fresh LoRA r16; 2 epochs;
evaluates on the held-out 240 rows vs AI reference labels (NOT human gold) and compares with base-model zero-shot."""
from __future__ import annotations

import argparse
import json
import math
import random
import re
import time
from pathlib import Path

import numpy as np
import pandas as pd
import torch
import torch.nn as nn

NATURE = ["投诉", "咨询", "建议", "求助", "表扬", "举报", "其他", "未知"]
SENT = ["正面", "中性", "负面", "混合", "未知"]
PROMPT_HEAD = ("你是居民诉求属性标注助手。请阅读留言，判断其诉求性质和情感倾向。\n"
               "诉求性质（单选，按主要目的选唯一值）：投诉/咨询/建议/求助/表扬/举报/其他/未知。\n"
               "情感倾向（单选，仅针对留言对具体事项、公共服务或政策执行的评价表达）:正面/中性/负面/混合/未知。\n"
               "只输出一行，格式：诉求性质：X；情感倾向：Y（不要解释）。\n留言：")


def build_msgs(row, max_chars):
    user = PROMPT_HEAD + str(row["text"])[:max_chars]
    target = f"诉求性质：{row['nature']}；情感倾向：{row['sentiment']}"
    return user, target


def parse_out(s):
    t = str(s).replace("\n", " ")
    n = None; se = None
    m = re.search(r"诉求性质[：:]\s*([^\s；;|]+)", t)
    if m:
        v = m.group(1).strip("，。；;|")
        if v in NATURE: n = v
    m = re.search(r"情感倾向[：:]\s*([^\s；;|]+)", t)
    if m:
        v = m.group(1).strip("，。；;|")
        if v in SENT: se = v
    return n, se


def generate(tok, model, prompts, bs, max_new, eos_ids):
    pad = tok.pad_token_id
    out = []
    for start in range(0, len(prompts), bs):
        chunk = prompts[start:start + bs]
        ids_l = []
        for user in chunk:
            try:
                pr = tok.apply_chat_template([{"role": "user", "content": user}], tokenize=False, add_generation_prompt=True, enable_thinking=False)
            except TypeError:
                pr = tok.apply_chat_template([{"role": "user", "content": user}], tokenize=False, add_generation_prompt=True)
            ids_l.append(tok(pr, add_special_tokens=False)["input_ids"])
        mlen = max(len(x) for x in ids_l)
        ids = torch.tensor([[pad] * (mlen - len(x)) + x for x in ids_l], dtype=torch.long, device="cuda")
        attn = torch.tensor([[0] * (mlen - len(x)) + [1] * len(x) for x in ids_l], dtype=torch.long, device="cuda")
        with torch.no_grad():
            gen = model.generate(input_ids=ids, attention_mask=attn, max_new_tokens=max_new, do_sample=False, use_cache=True, pad_token_id=pad, eos_token_id=eos_ids)
        for j in range(len(chunk)):
            out.append(tok.decode(gen[j, mlen:], skip_special_tokens=True).strip())
    return out


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--sample", default="/root/autodl-tmp/rads/datasets/phase81/attribute_candidate_sample_1200_v1.parquet")
    ap.add_argument("--labels", default="/root/autodl-tmp/rads/datasets/phase82/report_inputs/ATTR_AI_full1200.parquet")
    ap.add_argument("--out-dir", default="/root/autodl-tmp/rads/checkpoints/phase82/attr_r16")
    ap.add_argument("--report-dir", default="/root/autodl-tmp/rads/outputs/phase82/attr_sft_v1")
    ap.add_argument("--model-dir", default="/root/autodl-tmp/rads/models/Qwen3.5-9B")
    ap.add_argument("--max-len", type=int, default=512)
    ap.add_argument("--max-chars", type=int, default=600)
    ap.add_argument("--epochs", type=int, default=2)
    ap.add_argument("--lr", type=float, default=1e-4)
    ap.add_argument("--rank", type=int, default=16)
    ap.add_argument("--alpha", type=int, default=32)
    ap.add_argument("--micro-batch", type=int, default=4)
    ap.add_argument("--grad-accum", type=int, default=4)
    ap.add_argument("--seed", type=int, default=20261216)
    ap.add_argument("--batch-size", type=int, default=32, help="generation batch for eval")
    args = ap.parse_args()
    random.seed(args.seed); np.random.seed(args.seed); torch.manual_seed(args.seed)
    t0 = time.time()
    out_dir = Path(args.out_dir); out_dir.mkdir(parents=True, exist_ok=True)
    rep_dir = Path(args.report_dir); rep_dir.mkdir(parents=True, exist_ok=True)
    smp = pd.read_parquet(args.sample)[["sample_id", "text"]].astype({"sample_id": str})
    lab = pd.read_parquet(args.labels)[["sample_id", "nature_ai", "sentiment_ai"]].astype({"sample_id": str})
    df = smp.merge(lab, on="sample_id", how="inner")
    df["nature"] = df["nature_ai"].astype(str).str.split("|").str[0].str.strip()
    df["sentiment"] = df["sentiment_ai"].astype(str).str.split("|").str[0].str.strip()
    df = df[df["nature"].isin(NATURE) & df["sentiment"].isin(SENT)].reset_index(drop=True)
    rng = random.Random(args.seed)
    dev_idx = []
    # stratified 20% per nature class (>=1 per class)
    for labv, g in df.groupby("nature"):
        ids = sorted(g.index.tolist()); rng.shuffle(ids)
        k = max(1, int(round(0.2 * len(ids))))
        dev_idx.extend(ids[:k])
    dev_idx = sorted(set(dev_idx)); train_idx = [i for i in range(len(df)) if i not in set(dev_idx)]
    print(f"rows={len(df)} train={len(train_idx)} dev={len(dev_idx)}", flush=True)

    from transformers import AutoTokenizer, AutoModelForImageTextToText
    from peft import LoraConfig, get_peft_model

    tok = AutoTokenizer.from_pretrained(args.model_dir, local_files_only=True)
    if tok.pad_token_id is None:
        tok.pad_token = tok.eos_token
    pad_id = tok.pad_token_id
    eos_ids = [tok.eos_token_id]
    im = tok.convert_tokens_to_ids("<|im_end|>")
    if im is not None and im not in eos_ids:
        eos_ids.append(im)

    # pre-tokenized train examples
    examples = []
    for i in train_idx:
        r = df.iloc[i]
        user, target = build_msgs(r, args.max_chars)
        try:
            pr = tok.apply_chat_template([{"role": "user", "content": user}], tokenize=False, add_generation_prompt=True, enable_thinking=False)
        except TypeError:
            pr = tok.apply_chat_template([{"role": "user", "content": user}], tokenize=False, add_generation_prompt=True)
        pids = tok(pr, add_special_tokens=False)["input_ids"]
        tids = tok(target, add_special_tokens=False)["input_ids"] + [tok.eos_token_id]
        if len(pids) + len(tids) > args.max_len:
            keep = max(32, args.max_len - len(tids))
            pids = pids[-keep:]
        ids = pids + tids
        labels = [-100] * len(pids) + tids
        examples.append({"ids": ids, "labels": labels})
    print(f"tokenized train={len(examples)} mean_len={np.mean([len(e['ids']) for e in examples]):.1f}", flush=True)

    base = AutoModelForImageTextToText.from_pretrained(args.model_dir, dtype=torch.bfloat16, attn_implementation="sdpa", local_files_only=True, low_cpu_mem_usage=True)
    if hasattr(base, "set_use_kernels"):
        try:
            base.set_use_kernels(False)
        except Exception:
            pass
    base.config.use_cache = False
    base.gradient_checkpointing_enable(gradient_checkpointing_kwargs={"use_reentrant": False})
    allowed = {"q_proj", "k_proj", "v_proj", "o_proj", "gate_proj", "up_proj", "down_proj", "in_proj_qkvz", "in_proj_ba", "out_proj", "in_proj_qkv", "in_proj_z", "in_proj_b", "in_proj_a"}
    target_names = [n for n, m in base.named_modules() if isinstance(m, nn.Linear) and "language_model" in n and n.split(".")[-1] in allowed]
    lora = LoraConfig(r=args.rank, lora_alpha=args.alpha, lora_dropout=0.05, bias="none", task_type="CAUSAL_LM", target_modules=target_names)
    model = get_peft_model(base, lora)
    if hasattr(model, "enable_input_require_grads"):
        model.enable_input_require_grads()
    model.to("cuda")
    trainable = [p for p in model.parameters() if p.requires_grad]
    opt = torch.optim.AdamW(trainable, lr=args.lr, weight_decay=0.01)
    steps_per_epoch = math.ceil(len(examples) / (args.micro_batch * args.grad_accum))
    total_steps = args.epochs * steps_per_epoch
    sched = torch.optim.lr_scheduler.CosineAnnealingLR(opt, T_max=max(1, total_steps))
    model.train()
    gstep = 0; losses = []
    for ep in range(args.epochs):
        rng.shuffle(examples)
        opt.zero_grad()
        for s in range(0, len(examples), args.micro_batch):
            batch = examples[s:s + args.micro_batch]
            mlen = max(len(x["ids"]) for x in batch)
            ids = torch.tensor([[pad_id] * (mlen - len(x["ids"])) + x["ids"] for x in batch], dtype=torch.long, device="cuda")
            attn = torch.tensor([[0] * (mlen - len(x["ids"])) + [1] * len(x["ids"]) for x in batch], dtype=torch.long, device="cuda")
            labels = torch.tensor([[-100] * (mlen - len(x["labels"])) + x["labels"] for x in batch], dtype=torch.long, device="cuda")
            out = model(input_ids=ids, attention_mask=attn, labels=labels, use_cache=False)
            loss = out.loss / args.grad_accum
            loss.backward()
            losses.append(float(out.loss))
            if (s // args.micro_batch + 1) % args.grad_accum == 0 or s + args.micro_batch >= len(examples):
                torch.nn.utils.clip_grad_norm_(trainable, 1.0)
                opt.step(); sched.step(); opt.zero_grad(); gstep += 1
                if gstep % 10 == 0 or gstep == total_steps:
                    print(f"step {gstep}/{total_steps} loss={np.mean(losses[-10:]):.4f} elapsed={time.time()-t0:.1f}s", flush=True)
    model.eval()
    model.config.use_cache = True
    # eval dev (SFT)
    dev_rows = df.iloc[dev_idx].reset_index(drop=True)
    prompts = [build_msgs(r, args.max_chars)[0] for _, r in dev_rows.iterrows()]
    outs = generate(tok, model, prompts, args.batch_size, 24, eos_ids)
    pn, ps = zip(*[parse_out(o) for o in outs])
    nan_acc = float(np.mean([a == b for a, b in zip(pn, dev_rows["nature"])]))
    sen_acc = float(np.mean([a == b for a, b in zip(ps, dev_rows["sentiment"])]))
    nan_valid = float(np.mean([a is not None for a in pn])); sen_valid = float(np.mean([a is not None for a in ps]))
    # base zero-shot eval on same dev for reference
    model.eval()
    peft_backup = None
    with model.disable_adapter():
        base_outs = generate(tok, model, prompts, args.batch_size, 24, eos_ids)
    bn, bs = zip(*[parse_out(o) for o in base_outs])
    b_nan_acc = float(np.mean([a == b for a, b in zip(bn, dev_rows["nature"])]))
    b_sen_acc = float(np.mean([a == b for a, b in zip(bs, dev_rows["sentiment"])]))
    pred = dev_rows[["sample_id", "nature", "sentiment"]].copy()
    pred["sft_nature"] = pn; pred["sft_sentiment"] = ps; pred["sft_raw"] = outs
    pred["base_nature"] = bn; pred["base_sentiment"] = bs; pred["base_raw"] = base_outs
    pred.to_parquet(rep_dir / "ATTR_SFT_DEV_PRED_V1.parquet", index=False)
    model.save_pretrained(out_dir / "latest")
    tok.save_pretrained(out_dir / "latest")
    summary = {"schema": "rads-attr-sft-v1", "generated_at": time.strftime("%Y-%m-%dT%H:%M:%S%z"), "rows": int(len(df)),
               "train_rows": len(train_idx), "dev_rows": len(dev_idx), "epochs": args.epochs, "steps": gstep, "lr": args.lr,
               "final_train_loss_mean_last10": float(np.mean(losses[-10:])),
               "dev_sft": {"nature_acc_vs_ai_ref": nan_acc, "sentiment_acc_vs_ai_ref": sen_acc, "nature_parse_rate": nan_valid, "sentiment_parse_rate": sen_valid},
               "dev_base_zeroshot": {"nature_acc_vs_ai_ref": b_nan_acc, "sentiment_acc_vs_ai_ref": b_sen_acc},
               "label_source": "AI_REFERENCE_1_200_TRIAL_PASS1 (NOT human gold; dev accuracy = agreement with AI reference labels)",
               "adapter_path": str(out_dir / "latest"), "elapsed_s": round(time.time() - t0, 1), "peak_alloc_gib": round(torch.cuda.max_memory_allocated() / 2**30, 3)}
    (rep_dir / "ATTR_SFT_SUMMARY_V1.json").write_text(json.dumps(summary, ensure_ascii=False, indent=2), encoding="utf-8")
    print(json.dumps({k: summary[k] for k in ["rows", "train_rows", "dev_rows", "final_train_loss_mean_last10", "dev_sft", "dev_base_zeroshot", "elapsed_s"]}, ensure_ascii=False))


if __name__ == "__main__":
    main()
