#!/usr/bin/env python3
"""AI-assisted candidate-constrained re-judgment of Phase 8.1 review queue (NOT human gold).
Input: review_queue_inputs_v1.parquet (sanitized text + candidate V0.1 labels/definitions).
Outputs decisions parquet + summary JSON; every output explicitly labeled AI_ASSISTED.
"""
from __future__ import annotations

import argparse
import json
import re
import time
from pathlib import Path

import pandas as pd
import torch


def build_prompt(row, max_chars=700):
    cands = json.loads(row["candidate_l2_json"])
    lines = []
    for c in cands:
        lines.append(f"- {c['l2_id']}｜{c['l1_id']} {c['l1_name']}｜{c['l2_name']}：{c['definition']} 排除：{c['exclusion']}")
    cand_txt = "\n".join(lines)
    text = str(row["text"])[:max_chars]
    return (
        "你是居民政策诉求二级标签复核助手。请根据 V0.1 标签定义，判断下面留言最符合哪一个候选二级标签，或判断候选均不合适/信息不足。\n"
        f"旧体系标签（仅参考，可能已更名或调整口径）：{row.get('old_l2', '')}\n"
        f"V0.1 候选标签：\n{cand_txt}\n"
        "输出要求：只输出一行，不要解释。\n"
        "- 若最符合某个候选：输出 Txxx|二级名称（必须来自上面候选）；\n"
        "- 若候选均不合适：输出 OTHER；\n"
        "- 若文本信息不足/无法判断：输出 UNSURE。\n"
        f"留言：{text}\n"
    )


def parse_decision(raw, cand_ids):
    t = raw.strip().replace(" ", "")
    up = t.upper()
    if "UNSURE" in up:
        return "UNSURE", None
    if "OTHER" in up:
        return "OTHER", None
    m = re.search(r"(T\d{3})", t)
    if m:
        tid = m.group(1)
        if tid in cand_ids:
            return "CANDIDATE", tid
        return "OUT_OF_CANDIDATE", tid
    return "INVALID_FORMAT", None


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--model-dir", default="/root/autodl-tmp/rads/models/Qwen3.5-9B")
    ap.add_argument("--taxonomy", default="/root/autodl-tmp/rads/datasets/phase81/taxonomy/TAXONOMY_V01.json")
    ap.add_argument("--data", default="/root/autodl-tmp/rads/datasets/phase81/review_queue_inputs_v1.parquet")
    ap.add_argument("--out", required=True)
    ap.add_argument("--out-pred", required=True)
    ap.add_argument("--limit", type=int, default=0)
    ap.add_argument("--offset", type=int, default=0)
    ap.add_argument("--batch-size", type=int, default=16)
    ap.add_argument("--max-new-tokens", type=int, default=20)
    ap.add_argument("--max-chars", type=int, default=700)
    args = ap.parse_args()
    from transformers import AutoTokenizer, AutoModelForImageTextToText
    tax = json.load(open(args.taxonomy, encoding="utf-8"))
    l2_by_id = {x["l2_id"]: x for x in tax["l2"]}
    df = pd.read_parquet(args.data).reset_index(drop=True)
    df = df[df["n_candidates"] > 0].reset_index(drop=True)
    if args.offset:
        df = df.iloc[args.offset:].reset_index(drop=True)
    if args.limit:
        df = df.head(args.limit).reset_index(drop=True)
    tok = AutoTokenizer.from_pretrained(args.model_dir, local_files_only=True)
    if tok.pad_token_id is None:
        tok.pad_token = tok.eos_token
    tok.padding_side = "left"
    eos_ids = [tok.eos_token_id]
    im_end = tok.convert_tokens_to_ids("<|im_end|>")
    if im_end is not None and im_end not in eos_ids:
        eos_ids.append(im_end)
    model = AutoModelForImageTextToText.from_pretrained(args.model_dir, dtype=torch.bfloat16, attn_implementation="sdpa",
                                                        local_files_only=True, low_cpu_mem_usage=True)
    if hasattr(model, "set_use_kernels"):
        try:
            model.set_use_kernels(False)
        except Exception:
            pass
    model.to("cuda").eval()
    pad = tok.pad_token_id
    bs = max(1, args.batch_size)
    t0 = time.time()
    out_rows = []
    # sort by prompt length within chunks? keep order; left-pad batches
    for start in range(0, len(df), bs):
        chunk = df.iloc[start:start + bs]
        prompts = []
        for _, row in chunk.iterrows():
            user = build_prompt(row, args.max_chars)
            try:
                p = tok.apply_chat_template([{"role": "user", "content": user}], tokenize=False, add_generation_prompt=True, enable_thinking=False)
            except TypeError:
                p = tok.apply_chat_template([{"role": "user", "content": user}], tokenize=False, add_generation_prompt=True)
            prompts.append(tok(p, add_special_tokens=False)["input_ids"])
        mlen = max(len(p) for p in prompts)
        ids = torch.tensor([[pad] * (mlen - len(p)) + p for p in prompts], dtype=torch.long, device="cuda")
        attn = torch.tensor([[0] * (mlen - len(p)) + [1] * len(p) for p in prompts], dtype=torch.long, device="cuda")
        with torch.no_grad():
            gen = model.generate(input_ids=ids, attention_mask=attn, max_new_tokens=args.max_new_tokens, do_sample=False,
                                 use_cache=True, pad_token_id=pad, eos_token_id=eos_ids)
        for j, (_, row) in enumerate(chunk.iterrows()):
            raw = tok.decode(gen[j, mlen:], skip_special_tokens=True).strip()
            cands = json.loads(row["candidate_l2_json"])
            cand_ids = {c["l2_id"] for c in cands}
            dtype_, tid = parse_decision(raw, cand_ids)
            out_rows.append({
                "sample_id": row["sample_id"], "old_l1": row.get("old_l1"), "old_l2": row.get("old_l2"),
                "candidate_l2_ids": row["candidate_l2_ids"], "n_candidates": int(row["n_candidates"]),
                "decision_type": dtype_, "chosen_l2": tid,
                "chosen_l2_name": l2_by_id[tid]["l2_name"] if tid in l2_by_id else None,
                "chosen_l1": l2_by_id[tid]["l1_id"] if tid in l2_by_id else None,
                "raw_output": raw[:120], "label_source": "AI_ASSISTED_QWEN35_9B_NOT_HUMAN_GOLD",
                "review_reasons": row.get("review_reasons"),
            })
        if start % (bs * 20) == 0 or start + bs >= len(df):
            print(f"rejudge {min(start+bs, len(df))}/{len(df)} elapsed={time.time()-t0:.1f}s", flush=True)
    pred = pd.DataFrame(out_rows)
    outp = Path(args.out_pred); outp.parent.mkdir(parents=True, exist_ok=True)
    pred.to_parquet(outp, index=False)
    elapsed = time.time() - t0
    summary = {
        "n": int(len(pred)), "elapsed_s": round(elapsed, 2), "samples_per_s": round(len(pred) / max(elapsed, 1e-6), 3),
        "decision_counts": pred["decision_type"].value_counts().to_dict(),
        "candidate_choice_rate": float((pred["decision_type"] == "CANDIDATE").mean()) if len(pred) else None,
        "single_candidate_rows": int((pred["n_candidates"] == 1).sum()), "two_candidate_rows": int((pred["n_candidates"] == 2).sum()),
        "two_candidate_choice_rate": float((pred.loc[pred["n_candidates"] == 2, "decision_type"] == "CANDIDATE").mean()) if (pred["n_candidates"] == 2).any() else None,
        "label_source": "AI_ASSISTED_QWEN35_9B_NOT_HUMAN_GOLD",
        "model_dir": args.model_dir, "max_new_tokens": args.max_new_tokens, "batch_size": bs, "peak_alloc_gib": round(torch.cuda.max_memory_allocated() / 2**30, 3),
        "note": "AI-assisted candidate-constrained re-judgment for triage only; not human gold and must not be reported as such. Rows with no candidate (74 L1-only) are excluded.",
    }
    Path(args.out).parent.mkdir(parents=True, exist_ok=True)
    Path(args.out).write_text(json.dumps(summary, ensure_ascii=False, indent=2), encoding="utf-8")
    print(json.dumps(summary, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
