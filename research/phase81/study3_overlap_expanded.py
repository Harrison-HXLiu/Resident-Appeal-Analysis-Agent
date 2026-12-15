#!/usr/bin/env python3
"""Study 3 supplement B — expanded same-matter alternative-candidate annotation on 1,000 full-100K predictions.
Sampling: 500 low-confidence (mean_logprob < -0.05) + 500 higher-confidence deterministic sha1 rows from S80K.
Same-matter alternative L2 candidates are elicited explicitly (not Top2 probabilities / embeddings) and
multi-issue is judged separately. AI-assisted zero-shot (base Qwen3.5-9B), NOT human gold."""
from __future__ import annotations

import argparse
import collections
import hashlib
import json
import re
import time
from pathlib import Path

import numpy as np
import pandas as pd
import torch


def pick(df, n, prefix):
    if n <= 0 or len(df) == 0:
        return df.iloc[0:0]
    h = [hashlib.sha1((prefix + ":" + str(s)).encode()).hexdigest() for s in df["sample_id"]]
    return df.assign(_h=h).sort_values("_h").head(n).drop(columns=["_h"])


def build_prompt(row, l2_by, l1_name, l1_l2, max_text=650):
    cand_lines = "\n".join(f"- {x['l2_id']} {x['l2_name']}：{str(x.get('definition', ''))[:90]}" for x in l1_l2)
    text = str(row["text"])[:max_text]
    l1 = row["pred_l1"]
    l2 = row["pred_l2"]
    return (
        "你是居民政策诉求二级标签边界评估助手。给定留言及当前主要一级/二级标签，请判断同一具体事项是否还可以合理归入同一一级下的其他二级标签（分类歧义），并单独判断留言是否包含多个相互独立的诉求（多主题）。\n"
        f"当前主要一级：{l1} {l1_name[l1]}；当前主要二级：{l2} {l2_by[l2]['l2_name']}\n"
        f"同属该一级的候选二级标签：\n{cand_lines}\n"
        "注意：请如实列出与当前主要二级同样能合理覆盖该具体事项的其他二级标签（即使当前主要二级也合理，只要另一条定义也能成立就列出）；不要因已有当前标签而省略合理候选，也不要虚构；不要把同一留言中的其他独立诉求列为候选（多主题单独判断）。\n"
        "输出要求：只输出一行，不要解释：\n"
        "候选: Txxx, Txxx（至多2个，且必须是上面同属该一级的候选；若该事项只对应当前主要二级则写“无”） | 多主题: 是/否 | 歧义原因: 不超过25字\n"
        f"留言：{text}\n")


def parse_overlap(raw, primary, allowed_ids):
    t = str(raw or "").replace("\n", " ").strip()
    m = re.search(r"候选\s*[:：]\s*([^|｜]+)", t)
    cands = []
    if m:
        for tid in re.findall(r"T\d{3}", m.group(1)):
            if tid in allowed_ids and tid != primary and tid not in cands:
                cands.append(tid)
    cands = cands[:2]
    mm = re.search(r"多主题\s*[:：]\s*(是|否|yes|no|true|false)", t, re.I)
    multi = None
    if mm:
        multi = mm.group(1).lower() in ("是", "yes", "true")
    mr = re.search(r"歧义原因\s*[:：]\s*(.+)$", t)
    reason = mr.group(1).strip()[:80] if mr else ""
    return {"alt_candidates": cands, "multi_issue": multi, "ambiguity_reason": reason, "parse_ok": bool(m and mm), "raw": t[:200]}


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--model-dir", default="/root/autodl-tmp/rads/models/Qwen3.5-9B")
    ap.add_argument("--taxonomy", default="/root/autodl-tmp/rads/datasets/phase81/taxonomy/TAXONOMY_V01.json")
    ap.add_argument("--shards-dir", default="/root/autodl-tmp/rads/outputs/phase81/full100k_v2_shards")
    ap.add_argument("--meta", default="/root/autodl-tmp/rads/datasets/phase81/empirical_sample_100k_v1.parquet")
    ap.add_argument("--out-dir", default="/root/autodl-tmp/rads/outputs/phase81/study3_expanded_100k")
    ap.add_argument("--stratum", default="S80K_CITY_STRATIFIED")
    ap.add_argument("--low-threshold", type=float, default=-0.05)
    ap.add_argument("--n-low", type=int, default=500)
    ap.add_argument("--n-high", type=int, default=500)
    ap.add_argument("--batch-size", type=int, default=16)
    ap.add_argument("--max-new-tokens", type=int, default=64)
    args = ap.parse_args()

    tax = json.load(open(args.taxonomy, encoding="utf-8"))
    l1_name = {x["l1_id"]: x["l1_name"] for x in tax["l1"]}
    l2_by = {x["l2_id"]: x for x in tax["l2"]}
    by_l1 = collections.defaultdict(list)
    for x in tax["l2"]:
        by_l1[x["l1_id"]].append(x)
    parts = []
    for i in range(10):
        pp = Path(args.shards_dir) / f"shard_{i:02d}.parquet"
        if pp.exists():
            parts.append(pd.read_parquet(pp, columns=["sample_id", "primary_l1", "primary_l2", "secondary_l2", "parse_ok", "legal_l2", "mean_logprob"]))
    pred = pd.concat(parts, ignore_index=True)
    meta = pd.read_parquet(args.meta, columns=["sample_id", "stratum", "city", "text"])
    df = pred.merge(meta, on="sample_id", how="left")
    df = df[df["parse_ok"] & df["legal_l2"] & df["primary_l1"].isin(l1_name) & df["primary_l2"].isin(l2_by)].copy()
    if args.stratum:
        df = df[df["stratum"] == args.stratum]
    df["pred_l1"] = df["primary_l1"]; df["pred_l2"] = df["primary_l2"]
    lp = df["mean_logprob"].astype(float)
    low = pick(df[lp < args.low_threshold], args.n_low, "s3x-low")
    high = pick(df[lp >= args.low_threshold], args.n_high, "s3x-high")
    low = low.assign(conf_band="low"); high = high.assign(conf_band="high")
    sub = pd.concat([low, high], ignore_index=True)
    print(f"sampled {len(sub)} rows (low={len(low)}, high={len(high)})", flush=True)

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
    pad = tok.pad_token_id
    bs = max(1, args.batch_size)
    t0 = time.time()
    recs = []
    for start in range(0, len(sub), bs):
        chunk = sub.iloc[start:start + bs]
        prompts = []
        for _, row in chunk.iterrows():
            user = build_prompt(row, l2_by, l1_name, by_l1[row["pred_l1"]])
            try:
                pr = tok.apply_chat_template([{"role": "user", "content": user}], tokenize=False, add_generation_prompt=True, enable_thinking=False)
            except TypeError:
                pr = tok.apply_chat_template([{"role": "user", "content": user}], tokenize=False, add_generation_prompt=True)
            prompts.append(tok(pr, add_special_tokens=False)["input_ids"])
        mlen = max(len(x) for x in prompts)
        ids = torch.tensor([[pad] * (mlen - len(x)) + x for x in prompts], dtype=torch.long, device="cuda")
        attn = torch.tensor([[0] * (mlen - len(x)) + [1] * len(x) for x in prompts], dtype=torch.long, device="cuda")
        with torch.no_grad():
            gen = model.generate(input_ids=ids, attention_mask=attn, max_new_tokens=args.max_new_tokens, do_sample=False,
                                 use_cache=True, pad_token_id=pad, eos_token_id=eos_ids)
        for j, (_, row) in enumerate(chunk.iterrows()):
            raw = tok.decode(gen[j, mlen:], skip_special_tokens=True).strip()
            allowed = {x["l2_id"] for x in by_l1[row["pred_l1"]]}
            r = parse_overlap(raw, row["pred_l2"], allowed)
            sec = row["secondary_l2"] if isinstance(row["secondary_l2"], (list, tuple, np.ndarray)) else []
            recs.append({
                "sample_id": row["sample_id"], "city": row["city"], "conf_band": row["conf_band"], "mean_logprob": float(row["mean_logprob"]),
                "pred_l1": row["pred_l1"], "pred_l1_name": l1_name[row["pred_l1"]], "pred_l2": row["pred_l2"],
                "pred_l2_name": l2_by[row["pred_l2"]]["l2_name"],
                "alt_candidates": "|".join(r["alt_candidates"]), "n_alt_candidates": len(r["alt_candidates"]),
                "multi_issue": r["multi_issue"], "ambiguity_reason": r["ambiguity_reason"], "parse_ok": r["parse_ok"],
                "raw_output": r["raw"], "has_secondary_pred": len(sec) > 0, "secondary_pred": "|".join(str(s) for s in sec),
            })
        if start % (bs * 5) == 0 or start + bs >= len(sub):
            print(f"overlap-expanded {min(start + bs, len(sub))}/{len(sub)} elapsed={time.time() - t0:.1f}s", flush=True)

    out = Path(args.out_dir)
    out.mkdir(parents=True, exist_ok=True)
    rec_df = pd.DataFrame(recs)
    rec_df.to_parquet(out / "STUDY3_EXPANDED_ANNOTATIONS.parquet", index=False)

    pair_count = collections.Counter(); prim_count = collections.Counter(); pair_by_band = collections.defaultdict(collections.Counter)
    for r in recs:
        prim_count[(r["pred_l1"], r["pred_l2"])] += 1
        for alt in [x for x in r["alt_candidates"].split("|") if x]:
            a, b = sorted([r["pred_l2"], alt])
            pair_count[(r["pred_l1"], a, b)] += 1
            pair_by_band[(r["pred_l1"], a, b)][r["conf_band"]] += 1
    pairs = []
    for (lid, a, b), c in sorted(pair_count.items(), key=lambda kv: -kv[1]):
        denom = prim_count[(lid, a)] + prim_count[(lid, b)]
        pairs.append({"l1_id": lid, "l1_name": l1_name[lid], "l2_a": a, "l2_a_name": l2_by[a]["l2_name"], "l2_b": b, "l2_b_name": l2_by[b]["l2_name"],
                      "co_occurrence_count": c, "low_conf_count": int(pair_by_band[(lid, a, b)]["low"]), "high_conf_count": int(pair_by_band[(lid, a, b)]["high"]),
                      "denominator_primary_count_in_subset": denom, "rate_among_primary_rows": (c / denom) if denom else None})
    pd.DataFrame(pairs, columns=["l1_id", "l1_name", "l2_a", "l2_a_name", "l2_b", "l2_b_name", "co_occurrence_count", "low_conf_count", "high_conf_count", "denominator_primary_count_in_subset", "rate_among_primary_rows"]).to_csv(
        out / "STUDY3_EXPANDED_WITHIN_L1_PAIRS.csv", index=False, encoding="utf-8-sig")

    def band_stats(g):
        return {"n": int(len(g)), "parse_ok_rate": float(g["parse_ok"].mean()) if len(g) else None,
                "rows_with_alt_candidates": int((g["n_alt_candidates"] > 0).sum()),
                "alt_candidate_rate": float((g["n_alt_candidates"] > 0).mean()) if len(g) else None,
                "rows_alt_ge2": int((g["n_alt_candidates"] >= 2).sum()),
                "multi_issue_yes": int((g["multi_issue"] == True).sum()),
                "multi_issue_yes_rate": float((g["multi_issue"] == True).mean()) if len(g) else None,
                "multi_issue_unknown": int(g["multi_issue"].isna().sum())}

    summary = {
        "study": "Study 3 supplement B — expanded same-matter alternative-candidate annotation (1,000 rows: 500 low-confidence + 500 higher-confidence, S80K full-100K v2expand predictions)",
        "sample": {"n": int(len(rec_df)), "low_n": int(len(low)), "high_n": int(len(high)), "low_threshold": args.low_threshold, "stratum": args.stratum, "cities": int(sub["city"].nunique())},
        "overall": band_stats(rec_df),
        "by_conf_band": {"low": band_stats(rec_df[rec_df["conf_band"] == "low"]), "high": band_stats(rec_df[rec_df["conf_band"] == "high"])},
        "within_l1_pairs": len(pairs), "top_within_l1_pairs": pairs[:20],
        "pred_l1_with_any_alt": int(rec_df[rec_df["n_alt_candidates"] > 0]["pred_l1"].nunique()),
        "notes": [
            "AI-assisted zero-shot by base Qwen3.5-9B (no SFT adapter), candidate labels limited to the predicted L1; NOT human gold.",
            "Sampling is confidence-enriched (500 low-confidence mean_logprob<-0.05 + 500 higher-confidence, deterministic sha1, S80K); rates are NOT population estimates.",
            "Prompt explicitly asks not to omit a reasonable sibling candidate; candidates describe same-matter label ambiguity, multi-issue is judged separately; Top2 probabilities/embeddings are NOT used as overlap proxies.",
            "Compared with the earlier 300-row study3_v2 (alt 1/300=0.3%, multi 18=6.0%) on the balanced 2,250 sample; this expanded sample is a supplement, not a replacement of the earlier denominator.",
        ],
        "label_source": "AI_ASSISTED_QWEN35_9B_ZERO_SHOT_NOT_HUMAN_GOLD",
        "elapsed_s": round(time.time() - t0, 2), "peak_alloc_gib": round(torch.cuda.max_memory_allocated() / 2**30, 3),
    }
    (out / "STUDY3_EXPANDED_V1.json").write_text(json.dumps(summary, ensure_ascii=False, indent=2), encoding="utf-8")
    print(json.dumps({k: summary[k] for k in ["sample", "overall", "by_conf_band", "within_l1_pairs", "elapsed_s", "peak_alloc_gib"]}, ensure_ascii=False)[:1200])


if __name__ == "__main__":
    main()
