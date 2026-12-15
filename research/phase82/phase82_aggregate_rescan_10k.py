#!/usr/bin/env python3
"""Phase 8.2 — aggregate national_rescan_v2_2026 10K scan shards (lease/resume friendly: skips existing shards).
Outputs RESCAN_10K_SUMMARY_V1.json + distributions + QC subset stats. Never claims full 1.99M scan."""
from __future__ import annotations

import glob
import hashlib
import json
import time
from pathlib import Path

import pandas as pd

BASE = Path("/root/autodl-tmp/rads/outputs/phase82/national_rescan_v2_2026")
SCAN = BASE / "scan_10k_v1"


def main():
    shards = sorted(glob.glob(str(SCAN / "shard_*.parquet")))
    jsons = sorted(glob.glob(str(SCAN / "shard_*.json")))
    if not shards:
        raise SystemExit("no shards")
    df = pd.concat([pd.read_parquet(f) for f in shards], ignore_index=True)
    sample = pd.read_parquet(BASE / "sample_10k_with_sid.parquet")
    m = df.merge(sample[["pid", "sample_id", "city", "platform_key", "message_date"]].astype({"sample_id": str}), on="sample_id", how="left")
    qc = pd.read_parquet(BASE / "qc_500_input.parquet")
    q = m[m["sample_id"].isin(set(qc["sample_id"].astype(str)))]
    n = len(df)
    summ = {
        "schema": "rads-national-rescan-v2-2026-10k-summary-v1",
        "generated_at": time.strftime("%Y-%m-%dT%H:%M:%S%z"),
        "namespace": "national_rescan_v2_2026",
        "scope": {"sample": "10,000-row deterministic hash sample of 1,992,550-row sanitized dedup pool", "full_pool_scanned": False,
                  "note": "Only 10K pilot + 500 stratified QC; full 1,992,550 scan is NOT claimed."},
        "shards": {"n_shards": len(shards), "n_json": len(jsons), "rows": int(n), "shard_files": [Path(f).name for f in shards]},
        "parse_rate": float(df["parse_ok"].mean()) if "parse_ok" in df.columns else None,
        "legal_l2_rate": float(df["legal_l2"].mean()) if "legal_l2" in df.columns else None,
        "active_l1": int(df["primary_l1"].nunique()), "active_l2": int(df["primary_l2"].nunique()) if "primary_l2" in df.columns else None,
        "secondary_nonempty": int(df["secondary_l2"].apply(lambda x: 0 if x is None else len(list(x))).gt(0).sum()) if "secondary_l2" in df.columns else None,
        "confidence": {"mean_confidence": None},
        "qc_500": {"n_in_scan": int(len(q)),
                   "parse_rate": float(q["parse_ok"].mean()) if len(q) and "parse_ok" in q.columns else None,
                   "legal_l2_rate": float(q["legal_l2"].mean()) if len(q) and "legal_l2" in q.columns else None,
                   "l2_low_confidence_lt_0p05": int((pd.to_numeric(q["mean_logprob"], errors="coerce") > -0.05).sum()) if len(q) and "mean_logprob" in q.columns else None},
        "l1_distribution": df["primary_l1"].value_counts().to_dict() if "primary_l1" in df.columns else {},
        "l2_top20": df["primary_l2"].value_counts().head(20).to_dict() if "primary_l2" in df.columns else {},
        "source_shard_jsons": [json.load(open(j, encoding="utf-8")).get("samples_per_s_end_to_end") for j in jsons],
        "elapsed_s_total": round(sum(float(json.load(open(j, encoding="utf-8")).get("total_s", json.load(open(j, encoding="utf-8")).get("elapsed_s", 0)) or 0) for j in jsons), 2),
    }
    if "mean_logprob" in df.columns:
        ml = pd.to_numeric(df["mean_logprob"], errors="coerce")
        summ["confidence"] = {"mean_logprob_mean": round(float(ml.mean()), 4), "mean_logprob_p10": round(float(ml.quantile(0.10)), 4),
                              "share_mean_logprob_gt_-0.05": round(float((ml > -0.05).mean()), 4)}
    df.to_parquet(BASE / "scan_10k_predictions_v1.parquet", index=False)
    pd.DataFrame([{"l1": k, "n": v} for k, v in df["primary_l1"].value_counts().items()]).to_csv(BASE / "SCAN_10K_L1_DISTRIBUTION.csv", index=False)
    pd.DataFrame([{"l2": k, "n": v} for k, v in df["primary_l2"].value_counts().items()]).to_csv(BASE / "SCAN_10K_L2_DISTRIBUTION.csv", index=False)
    (BASE / "RESCAN_10K_SUMMARY_V1.json").write_text(json.dumps(summ, ensure_ascii=False, indent=2), encoding="utf-8")
    print(json.dumps({k: summ[k] for k in ["shards", "parse_rate", "legal_l2_rate", "active_l1", "active_l2", "qc_500"]}, ensure_ascii=False))


if __name__ == "__main__":
    main()
