#!/usr/bin/env python3
"""Two-stage zero-shot AI reference annotation for the 585-row independent holdout using BASE Qwen3.5-9B.
Stage 1: choose L1 from 18 domains (provided names + child L2 names).
Stage 2: choose L2 among chosen L1's children (definitions + exclusions provided) or NONE (only L1 determinable).
Explicitly AI_REFERENCE_QWEN35_9B_ZERO_SHOT_BASE_NOT_HUMAN_GOLD; not human gold, not used for training.
"""
from __future__ import annotations

import argparse
import collections
import json
import re
import time
from pathlib import Path

import pandas as pd
import torch

ACTIVE81 = Path(__file__).resolve().parents[3]


def generate(tok, model, prompts, bs, max_new, eos_ids):
    pad = tok.pad_token_id; out = []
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
        print(f"  generated {min(start+bs,len(prompts))}/{len(prompts)}", flush=True)
    return out


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--model-dir", default="/root/autodl-tmp/rads/models/Qwen3.5-9B")
    ap.add_argument("--taxonomy", required=True)
    ap.add_argument("--data", required=True)
    ap.add_argument("--out", required=True)
    ap.add_argument("--out-eval", required=True)
    ap.add_argument("--batch-size", type=int, default=16)
    ap.add_argument("--max-chars", type=int, default=650)
    args = ap.parse_args()
    from transformers import AutoTokenizer, AutoModelForImageTextToText
    tax = json.load(open(args.taxonomy, encoding="utf-8"))
    l1s = tax["l1"]; l2s = tax["l2"]; l2_by = {x["l2_id"]: x for x in l2s}
    l1_name = {x["l1_id"]: x["l1_name"] for x in l1s}
    children = collections.defaultdict(list)
    for x in l2s:
        children[x["l1_id"]].append(x)
    l1_list = "\n".join(f"- {x['l1_id']} {x['l1_name']}：{ '、'.join(c['l2_name'] for c in children[x['l1_id']]) }" for x in l1s)
    df = pd.read_parquet(args.data).reset_index(drop=True)
    tok = AutoTokenizer.from_pretrained(args.model_dir, local_files_only=True)
    if tok.pad_token_id is None:
        tok.pad_token = tok.eos_token
    tok.padding_side = "left"
    eos_ids = [tok.eos_token_id]
    im = tok.convert_tokens_to_ids("<|im_end|>")
    if im is not None and im not in eos_ids:
        eos_ids.append(im)
    model = AutoModelForImageTextToText.from_pretrained(args.model_dir, dtype=torch.bfloat16, attn_implementation="sdpa", local_files_only=True, low_cpu_mem_usage=True)
    if hasattr(model, "set_use_kernels"):
        try: model.set_use_kernels(False)
        except Exception: pass
    model.to("cuda").eval()
    t0 = time.time()
    # Stage 1: L1
    p1 = []
    for _, r in df.iterrows():
        p1.append("你是居民政策诉求分类助手。请阅读留言，从以下 18 个一级领域中选择最符合的一个（按居民希望解决的具体事项判断）。\n"
                  f"一级领域（括号内为所属二级事项名称）：\n{l1_list}\n"
                  "只输出一行：Lxx|一级名称\n"
                  f"留言：{str(r['text'])[:args.max_chars]}\n")
    out1 = generate(tok, model, p1, args.batch_size, 12, eos_ids)
    l1_parsed, l2_prompts, l2_idx = [], [], []
    for i, ((_, r), raw) in enumerate(zip(df.iterrows(), out1)):
        t = str(raw).replace("\n", " ").strip()
        m = re.search(r"(L\d{2})", t)
        lid = m.group(1) if m and m.group(1) in l1_name else None
        l1_parsed.append((lid, t[:60]))
        if lid:
            cand_lines = "\n".join(f"- {c['l2_id']} {c['l2_name']}：纳入 {c['definition']} ｜ 排除/转判 {c['exclusion_or_transfer']}" for c in children[lid])
            l2_prompts.append("你是居民政策诉求二级标签复核助手。已确定留言属于一级领域："
                              f"{lid} {l1_name[lid]}。请从该一级下的二级事项中选择最符合的一个；若只能确定一级、无法确定二级，输出 NONE。\n"
                              f"候选二级事项：\n{cand_lines}\n"
                              "只输出一项：Txxx|二级名称 或 NONE\n"
                              f"留言：{str(r['text'])[:args.max_chars]}\n")
            l2_idx.append(i)
    out2_map = {}
    if l2_prompts:
        outs2 = generate(tok, model, l2_prompts, args.batch_size, 16, eos_ids)
        out2_map = {i: raw for i, raw in zip(l2_idx, outs2)}
    rows = []; eval_rows = []
    status_counter = collections.Counter()
    for i, (_, r) in enumerate(df.iterrows()):
        lid, raw1 = l1_parsed[i]; raw2 = str(out2_map.get(i, "")).replace("\n", " ").strip()
        l2id = None; status = "NO_L1"; l2name = None
        if lid:
            up = raw2.upper()
            mm = re.search(r"(T\d{3})", raw2)
            if mm and mm.group(1) in l2_by and l2_by[mm.group(1)]["l1_id"] == lid:
                l2id = mm.group(1); l2name = l2_by[l2id]["l2_name"]; status = "MATCHED"
            elif "NONE" in up:
                status = "NONE_L1_ONLY"
            else:
                status = "INVALID_L2"
        status_counter[status] += 1
        rows.append({"sample_id": r["sample_id"], "city": r["city"], "platform_key": r["platform_key"], "year": r["year"],
                     "ai_ref_l1": lid, "ai_ref_l1_name": l1_name.get(lid), "ai_ref_l2": l2id, "ai_ref_l2_name": l2name,
                     "ai_ref_l2_status": status, "stage1_raw": raw1, "stage2_raw": raw2[:120],
                     "label_source": "AI_REFERENCE_QWEN35_9B_ZERO_SHOT_BASE_NOT_HUMAN_GOLD"})
        if status == "MATCHED":
            eval_rows.append({"sample_id": r["sample_id"], "text": r["text"], "v01_primary_l1": lid, "v01_primary_l2": l2id,
                              "v01_primary_l2_name": l2name, "secondary_l2_ids": "", "appeal_type": None,
                              "ai_ref_l2_status": status})
    out = Path(args.out); out.parent.mkdir(parents=True, exist_ok=True)
    pd.DataFrame(rows).to_parquet(out, index=False)
    oute = Path(args.out_eval); oute.parent.mkdir(parents=True, exist_ok=True)
    pd.DataFrame(eval_rows).to_parquet(oute, index=False)
    summary = {
        "holdout": "holdout585_v1", "n": len(rows), "elapsed_s": round(time.time() - t0, 2), "samples_per_s": round(len(rows) / max(time.time() - t0, 1e-6), 3),
        "l1_parse_ok": sum(1 for x in rows if x["ai_ref_l1"]), "l1_parse_rate": sum(1 for x in rows if x["ai_ref_l1"]) / max(1, len(rows)),
        "l2_status_counts": dict(status_counter),
        "l1_distribution": dict(collections.Counter(x["ai_ref_l1"] for x in rows)),
        "l2_distinct_matched": len({x["ai_ref_l2"] for x in rows if x["ai_ref_l2"]}),
        "label_source": "AI_REFERENCE_QWEN35_9B_ZERO_SHOT_BASE_NOT_HUMAN_GOLD",
        "method_notes": ["Stage 1 chose L1 from 18 domains with child L2 names listed; Stage 2 chose L2 among chosen L1's children with definitions/exclusions or NONE.",
                         "Base Qwen3.5-9B zero-shot, NOT the SFT adapter; not human gold; not used for training. Agreement with SFT is not accuracy vs human."],
        "peak_alloc_gib": round(torch.cuda.max_memory_allocated() / 2**30, 3),
    }
    Path(str(out).replace(".parquet", "_SUMMARY.json")).write_text(json.dumps(summary, ensure_ascii=False, indent=2), encoding="utf-8")
    print(json.dumps(summary, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
