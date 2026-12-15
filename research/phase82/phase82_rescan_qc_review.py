#!/usr/bin/env python3
"""Phase 8.2 — independent blind reference check of 500 stratified QC rows from the national_rescan_v2_2026 10K scan.
For each row shows the text + the predicted L2 class and its sibling candidates (definitions), and asks BASE Qwen3.5-9B
zero-shot whether the prediction is supported. AI reference, NOT human gold."""
from __future__ import annotations

import argparse
import collections
import json
import re
import time
from pathlib import Path

import pandas as pd
import torch

BASE = Path("/root/autodl-tmp/rads/outputs/phase82/national_rescan_v2_2026")
TAX = "/root/autodl-tmp/rads/datasets/phase81/taxonomy/TAXONOMY_V01.json"


def generate(tok, model, prompts, bs, max_new, eos_ids, tag):
    pad = tok.pad_token_id
    out = []
    t0 = time.time()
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
            gen = model.generate(input_ids=ids, attention_mask=attn, max_new_tokens=max_new, do_sample=False, use_cache=True,
                                 pad_token_id=pad, eos_token_id=eos_ids)
        for j in range(len(chunk)):
            out.append(tok.decode(gen[j, mlen:], skip_special_tokens=True).strip())
        if start % (bs * 10) == 0 or start + bs >= len(prompts):
            print(f"{tag} {min(start+bs, len(prompts))}/{len(prompts)} elapsed={time.time()-t0:.1f}s", flush=True)
    return out


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--pred", default=str(BASE / "scan_10k_predictions_v1.parquet"))
    ap.add_argument("--qc", default=str(BASE / "qc_500_input.parquet"))
    ap.add_argument("--out-dir", default=str(BASE / "qc_review_v1"))
    ap.add_argument("--model-dir", default="/root/autodl-tmp/rads/models/Qwen3.5-9B")
    ap.add_argument("--batch-size", type=int, default=32)
    ap.add_argument("--max-chars", type=int, default=500)
    args = ap.parse_args()
    t0 = time.time()
    tax = json.load(open(TAX, encoding="utf-8"))
    l1_name = {x["l1_id"]: x["l1_name"] for x in tax["l1"]}
    l2_by = {x["l2_id"]: x for x in tax["l2"]}
    children = collections.defaultdict(list)
    for x in tax["l2"]:
        children[x["l1_id"]].append(x)
    pred = pd.read_parquet(args.pred)
    pred["sample_id"] = pred["sample_id"].astype(str)
    sample = pd.read_parquet(BASE / "sample_10k_with_sid.parquet", columns=["pid", "sample_id"]).astype({"sample_id": str, "pid": str})
    pred = pred.merge(sample[["sample_id", "pid"]], on="sample_id", how="left")
    qc = pd.read_parquet(args.qc)[["pid", "text"]].astype({"pid": str})
    q = pred[pred["pid"].isin(set(qc["pid"]))].merge(qc, on="pid", how="left").reset_index(drop=True)
    print(f"qc rows={len(q)} l1_parse={q['primary_l1'].notna().mean():.4f}", flush=True)
    from transformers import AutoTokenizer, AutoModelForImageTextToText
    tok = AutoTokenizer.from_pretrained(args.model_dir, local_files_only=True)
    if tok.pad_token_id is None:
        tok.pad_token = tok.eos_token
    tok.padding_side = "left"
    eos_ids = [tok.eos_token_id]
    im = tok.convert_tokens_to_ids("<|im_end|>")
    if im is not None and im not in eos_ids:
        eos_ids.append(im)
    model = AutoModelForImageTextToText.from_pretrained(args.model_dir, dtype=torch.bfloat16, attn_implementation="sdpa",
                                                        local_files_only=True, low_cpu_mem_usage=True)
    if hasattr(model, "set_use_kernels"):
        try:
            model.set_use_kernels(False)
        except Exception:
            pass
    model.to("cuda").eval()
    prompts = []
    for _, r in q.iterrows():
        lid = r.get("primary_l1"); l2id = r.get("primary_l2")
        if lid not in children or l2id not in l2_by:
            prompts.append(None); continue
        cand = "\n".join(f"- {c['l2_id']} {c['l2_name']}：{str(c.get('definition',''))[:70]}" for c in children[lid])
        prompts.append("你是居民政策诉求分类质检助手。已给出留言与模型预测的二级标签，请独立判断该预测是否符合留言希望解决的具体事项。\n"
                       f"所属一级领域：{lid} {l1_name[lid]}\n候选二级事项：\n{cand}\n"
                       f"模型预测：{l2id} {l2_by[l2id]['l2_name']}\n"
                       "如果预测符合留言主旨，输出 SUPPORT；如果不符合但属于同一一级下其他二级，输出 CHANGE|Txxx；如果属于其他一级或无法判断，输出 OTHER 或 NONE。只输出一行，不要解释。\n"
                       f"留言：{str(r['text'])[:args.max_chars]}\n")
    idx = [i for i, p in enumerate(prompts) if p]
    outs = generate(tok, model, [prompts[i] for i in idx], args.batch_size, 12, eos_ids, "qc_review") if idx else []
    out_map = {i: o for i, o in zip(idx, outs)}
    recs = []
    for i, r in q.iterrows():
        raw = str(out_map.get(i, "")).replace("\n", " ").strip()
        up = raw.upper()
        if "SUPPORT" in up:
            status = "SUPPORT"
        elif "CHANGE" in up:
            status = "CHANGE_SAME_L1"
        elif "OTHER" in up:
            status = "OTHER_L1_OR_UNCLEAR"
        elif "NONE" in up:
            status = "NONE"
        else:
            status = "INVALID"
        recs.append({"sample_id": r["sample_id"], "pid": r.get("pid"), "pred_l1": r.get("primary_l1"), "pred_l2": r.get("primary_l2"),
                     "pred_l2_name": l2_by.get(r.get("primary_l2"), {}).get("l2_name"), "qc_status": status, "raw": raw[:60],
                     "mean_logprob": r.get("mean_logprob"), "parse_ok": r.get("parse_ok"), "legal_l2": r.get("legal_l2")})
    df = pd.DataFrame(recs)
    out = Path(args.out_dir); out.mkdir(parents=True, exist_ok=True)
    df.to_parquet(out / "QC_500_REVIEW_V1.parquet", index=False)
    vc = df["qc_status"].value_counts().to_dict()
    n = len(df)
    summary = {"schema": "rads-national-rescan-qc-500-v1", "generated_at": time.strftime("%Y-%m-%dT%H:%M:%S%z"), "n": int(n),
               "pred_parse_rate": float(q["parse_ok"].mean()), "pred_legal_l2_rate": float(q["legal_l2"].mean()),
               "review_status_counts": vc,
               "ai_reference_support_rate": round(vc.get("SUPPORT", 0) / max(1, n), 4),
               "ai_reference_agree_or_same_l1_change_rate": round((vc.get("SUPPORT", 0) + vc.get("CHANGE_SAME_L1", 0)) / max(1, n), 4),
               "note": "Independent base Qwen3.5-9B zero-shot check of 500 stratified QC rows; AI reference only, NOT human gold; reviewer sees the prediction label (not blind).",
               "elapsed_s": round(time.time() - t0, 1), "peak_alloc_gib": round(torch.cuda.max_memory_allocated() / 2**30, 3)}
    (out / "QC_500_REVIEW_SUMMARY_V1.json").write_text(json.dumps(summary, ensure_ascii=False, indent=2), encoding="utf-8")
    print(json.dumps({k: summary[k] for k in ["n", "review_status_counts", "ai_reference_support_rate", "elapsed_s"]}, ensure_ascii=False))


if __name__ == "__main__":
    main()
