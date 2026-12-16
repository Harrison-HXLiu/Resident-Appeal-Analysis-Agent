#!/usr/bin/env python3
"""Phase 8.2 — small real-sample throughput benchmark for existing attr_r16 (nature+sentiment).

Run ONLY after the national topic scan GPU is free (do not contend with full scan).
Uses existing base Qwen3.5-9B + attr_r16 adapter; no training/model selection.
Response mode is NOT inferred here: only records with valid reply body are eligible,
to be processed via the existing response-mode prompt program (phase82_response_mode_blind.py).
Writes JSON with rows/s, parse rates, and projected ETA (1,992,550 pool rows).
"""
from __future__ import annotations

import argparse
import json
import re
import time
from pathlib import Path

import pandas as pd
import torch

PROMPT_HEAD = ("你是居民诉求属性标注助手。请阅读留言，判断其诉求性质和情感倾向。\n"
               "诉求性质（单选，按主要目的选唯一值）：投诉/咨询/建议/求助/表扬/举报/其他/未知。\n"
               "情感倾向（单选，仅针对留言对具体事项、公共服务或政策执行的评价表达）:正面/中性/负面/混合/未知。\n"
               "只输出一行，格式：诉求性质：X；情感倾向：Y（不要解释）。\n留言：")
NATURE = ["投诉", "咨询", "建议", "求助", "表扬", "举报", "其他", "未知"]
SENT = ["正面", "中性", "负面", "混合", "未知"]


def parse_out(s: str):
    t = str(s).replace("\n", " ")
    n = se = None
    m = re.search(r"诉求性质[：:]\s*([^\s；;|]+)", t)
    if m and m.group(1).strip("，。；;|") in NATURE:
        n = m.group(1).strip("，。；;|")
    m = re.search(r"情感倾向[：:]\s*([^\s；;|]+)", t)
    if m and m.group(1).strip("，。；;|") in SENT:
        se = m.group(1).strip("，。；;|")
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
    ap.add_argument("--model-dir", default="/root/autodl-tmp/rads/models/Qwen3.5-9B")
    ap.add_argument("--adapter-dir", default="/root/autodl-tmp/rads/checkpoints/phase82/attr_r16/latest")
    ap.add_argument("--input", required=True, help="parquet with text (and optional pid)")
    ap.add_argument("--text-col", default="text")
    ap.add_argument("--rows", type=int, default=300)
    ap.add_argument("--batch-size", type=int, default=16)
    ap.add_argument("--max-chars", type=int, default=800)
    ap.add_argument("--max-new", type=int, default=24)
    ap.add_argument("--out", required=True)
    args = ap.parse_args()
    df = pd.read_parquet(args.input)
    if args.text_col not in df.columns:
        raise SystemExit(f"missing text column {args.text_col} in {args.input}")
    df = df[df[args.text_col].fillna("").astype(str).str.len() > 0].head(args.rows).reset_index(drop=True)

    from transformers import AutoTokenizer, AutoModelForImageTextToText
    from peft import PeftModel
    tok = AutoTokenizer.from_pretrained(args.model_dir, local_files_only=True)
    if tok.pad_token_id is None:
        tok.pad_token = tok.eos_token
    eos_ids = [tok.eos_token_id]
    im = tok.convert_tokens_to_ids("<|im_end|>")
    if im is not None and im not in eos_ids:
        eos_ids.append(im)
    base = AutoModelForImageTextToText.from_pretrained(args.model_dir, dtype=torch.bfloat16, attn_implementation="sdpa", local_files_only=True, low_cpu_mem_usage=True)
    if hasattr(base, "set_use_kernels"):
        try:
            base.set_use_kernels(False)
        except Exception:
            pass
    model = PeftModel.from_pretrained(base, args.adapter_dir)
    model.to("cuda")
    model.eval()
    prompts = [PROMPT_HEAD + str(t)[:args.max_chars] for t in df[args.text_col].tolist()]
    if torch.cuda.is_available():
        torch.cuda.reset_peak_memory_stats()
    t0 = time.time()
    outs = generate(tok, model, prompts, args.batch_size, args.max_new, eos_ids)
    elapsed = time.time() - t0
    parsed = [parse_out(x) for x in outs]
    n = len(prompts)
    res = {
        "schema": "rads-phase82-attr-batch-bench-v1",
        "generated_at": time.strftime("%Y-%m-%dT%H:%M:%S%z"),
        "adapter_dir": args.adapter_dir,
        "input": args.input, "rows": n, "batch_size": args.batch_size, "max_chars": args.max_chars, "max_new": args.max_new,
        "elapsed_s": round(elapsed, 2), "rows_per_s": round(n / max(elapsed, 1e-6), 3),
        "nature_parse_rate": round(sum(1 for a, _ in parsed if a is not None) / max(1, n), 4),
        "sentiment_parse_rate": round(sum(1 for _, b in parsed if b is not None) / max(1, n), 4),
        "eta_hours_for_1992550_rows": round(1992550 / max(n / max(elapsed, 1e-6), 1e-6) / 3600, 2),
        "peak_alloc_gib": round(torch.cuda.max_memory_allocated() / 2**30, 3) if torch.cuda.is_available() else None,
        "responsibility_note": "nature+sentiment only; response_mode must use existing response-mode prompt program on valid reply-body records only; no inference on empty reply text.",
        "label_source": "AI_REFERENCE_NOT_HUMAN_GOLD",
    }
    Path(args.out).parent.mkdir(parents=True, exist_ok=True)
    Path(args.out).write_text(json.dumps(res, ensure_ascii=False, indent=2), encoding="utf-8")
    print(json.dumps(res, ensure_ascii=False))


if __name__ == "__main__":
    main()
