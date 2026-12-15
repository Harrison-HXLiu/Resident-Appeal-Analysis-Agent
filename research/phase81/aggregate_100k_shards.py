#!/usr/bin/env python3
"""Aggregate 10x10K v2expand sharded inference outputs (partial or complete)."""
from __future__ import annotations

import collections
import json
from pathlib import Path

import pandas as pd

OUT = Path("/root/autodl-tmp/rads/outputs/phase81/full100k_v2_shards")
TAX = "/root/autodl-tmp/rads/datasets/phase81/taxonomy/TAXONOMY_V01.json"


def main():
    tax = json.load(open(TAX, encoding="utf-8"))
    l1_name = {x["l1_id"]: x["l1_name"] for x in tax["l1"]}
    l2_by = {x["l2_id"]: x for x in tax["l2"]}
    jsons, preds = [], []
    shards_done, shards_missing = [], []
    for i in range(10):
        tag = f"{i:02d}"
        jp = OUT / f"shard_{tag}.json"; pp = OUT / f"shard_{tag}.parquet"
        if jp.exists() and pp.exists():
            jsons.append(json.load(open(jp, encoding="utf-8")))
            preds.append(pd.read_parquet(pp))
            shards_done.append(i)
        else:
            shards_missing.append(i)
    if not jsons:
        print("no shards yet"); return
    df = pd.concat(preds, ignore_index=True)
    n = len(df)
    tot_gen = sum(j["generation_s"] for j in jsons); tot_total = sum(j["total_s"] for j in jsons)
    tot_tokens = sum(j["output_tokens_per_s"] * j["generation_s"] for j in jsons)
    parse_rate = float(df["parse_ok"].mean()); legal_rate = float(df["legal_l2"].mean())
    sec_nonempty = int((df["secondary_l2"].map(len) > 0).sum())
    l1_counts = df["primary_l1"].value_counts().to_dict()
    l2_counts = df["primary_l2"].value_counts().to_dict()
    l2_present = [x["l2_id"] for x in tax["l2"] if l2_counts.get(x["l2_id"], 0) > 0]
    l2_zero = [x["l2_id"] for x in tax["l2"] if l2_counts.get(x["l2_id"], 0) == 0]
    lp = df["mean_logprob"].dropna() if "mean_logprob" in df.columns else pd.Series([], dtype=float)
    summary = {
        "model_adapter": "/root/autodl-tmp/rads/checkpoints/phase81/v2_expand_r16/latest",
        "data": "/root/autodl-tmp/rads/datasets/phase81/empirical_sample_100k_v1.parquet",
        "shards_done": shards_done, "shards_missing": shards_missing, "complete_100k": len(shards_done) == 10,
        "rows": n, "batch_size": 32, "max_len": 768, "max_new_tokens": 80, "constrained": True,
        "total_generation_s": round(tot_gen, 2), "total_end_to_end_s": round(tot_total, 2),
        "samples_per_s_generation": round(n / max(tot_gen, 1e-6), 3), "samples_per_s_end_to_end": round(n / max(tot_total, 1e-6), 3),
        "output_tokens_per_s": round(tot_tokens / max(tot_gen, 1e-6), 2), "mean_new_tokens": round(float(df["new_tokens"].mean()), 2),
        "parse_rate": parse_rate, "legal_l2_rate": legal_rate,
        "active_l1": len(l1_counts), "active_l2": len(l2_present), "zero_support_l2_count": len(l2_zero), "zero_support_l2": l2_zero,
        "secondary_nonempty": sec_nonempty, "secondary_nonempty_rate": sec_nonempty / n,
        "l1_distribution": l1_counts, "l2_top20": [{"l2_id": k, "l2_name": l2_by[k]["l2_name"], "l1_id": l2_by[k]["l1_id"], "count": v} for k, v in sorted(l2_counts.items(), key=lambda kv: -kv[1])[:20]],
        "confidence": {"mean_logprob_p10": float(lp.quantile(0.10)) if len(lp) else None, "mean_logprob_p25": float(lp.quantile(0.25)) if len(lp) else None,
                       "mean_logprob_median": float(lp.median()) if len(lp) else None, "low_conf_pct_below_-0.05": float((lp < -0.05).mean()) if len(lp) else None},
        "peak_alloc_gib_max": max(j["peak_alloc_gib"] for j in jsons), "peak_reserved_gib_max": max(j["peak_reserved_gib"] for j in jsons),
        "gpu_mean_util_pct_weighted": round(sum(j["gpu_sampling"]["mean_util_pct"] * j["n"] for j in jsons) / n, 2),
        "gpu_mean_power_w_weighted": round(sum(j["gpu_sampling"]["mean_power_w"] * j["n"] for j in jsons) / n, 2),
        "gpu_max_temp_c": max(j["gpu_sampling"]["max_temp_c"] for j in jsons),
        "note": "Performance + coverage inference with v2expand candidate adapter; AI-assisted study output, not final accepted taxonomy; 20K supplement + 80K stratified full sample; secondary labels predicted only for trained classes (132/158).",
    }
    p = OUT / "full100k_v2_summary.json"
    p.write_text(json.dumps(summary, ensure_ascii=False, indent=2), encoding="utf-8")
    pd.DataFrame([{"l1_id": k, "l1_name": l1_name.get(k, ""), "count": v, "share": v / n} for k, v in sorted(l1_counts.items(), key=lambda kv: -kv[1])]).to_csv(OUT / "full100k_v2_l1_distribution.csv", index=False, encoding="utf-8-sig")
    pd.DataFrame([{"l2_id": k, "l2_name": l2_by[k]["l2_name"], "l1_id": l2_by[k]["l1_id"], "count": v, "share": v / n} for k, v in sorted(l2_counts.items(), key=lambda kv: -kv[1])]).to_csv(OUT / "full100k_v2_l2_distribution.csv", index=False, encoding="utf-8-sig")
    print(json.dumps({k: summary[k] for k in ["shards_done", "rows", "complete_100k", "samples_per_s_end_to_end", "parse_rate", "legal_l2_rate", "active_l2", "secondary_nonempty_rate", "gpu_mean_util_pct_weighted", "peak_alloc_gib_max"]}, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
