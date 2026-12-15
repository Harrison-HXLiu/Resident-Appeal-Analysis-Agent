#!/usr/bin/env python3
"""Phase 8.2 — aggregate national_rescan_v2_2026 full-pool scan predictions (supports partial or complete)."""
from __future__ import annotations

import glob
import json
import time
from pathlib import Path

import pandas as pd

BASE = Path("/root/autodl-tmp/rads/outputs/phase82/national_rescan_v2_2026")
SCAN = BASE / "full_scan_v1"


def main():
    files = sorted(glob.glob(str(SCAN / "shard_*.pred.parquet")))
    if not files:
        raise SystemExit("no pred files")
    parts = []
    for f in files:
        try:
            d = pd.read_parquet(f, columns=["sample_id", "primary_l1", "primary_l2", "parse_ok", "legal_l2", "secondary_l2", "mean_logprob"])
            parts.append(d)
        except Exception as e:
            print("skip", f, e)
    df = pd.concat(parts, ignore_index=True)
    n = len(df)
    df["sample_id"] = df["sample_id"].astype(str)
    df = df.drop_duplicates("sample_id")
    n = len(df)
    sec = df["secondary_l2"].apply(lambda x: 0 if x is None else len(list(x)))
    summ = {"schema": "rads-national-full-scan-summary-v1", "generated_at": time.strftime("%Y-%m-%dT%H:%M:%S%z"),
            "namespace": "national_rescan_v2_2026", "status": "COMPLETE" if n == 1992550 else "PARTIAL",
            "rows": int(n), "expected_rows": 1992550, "shards_aggregated": len(files),
            "parse_rate": float(df["parse_ok"].mean()), "legal_l2_rate": float(df["legal_l2"].mean()),
            "active_l1": int(df["primary_l1"].nunique()), "active_l2": int(df["primary_l2"].nunique()),
            "secondary_nonempty": int((sec > 0).sum()), "secondary_nonempty_rate": round(float((sec > 0).mean()), 5),
            "confidence": {"mean_logprob_mean": round(float(pd.to_numeric(df["mean_logprob"], errors="coerce").mean()), 4)},
            "note": "Full-pool candidate rescan with SFT v3_r16 constrained decoding; labels are AI reference, not human gold; use FULL_SCAN_PROGRESS_V1.json for live progress."}
    (BASE / "FULL_SCAN_SUMMARY_V1.json").write_text(json.dumps(summ, ensure_ascii=False, indent=2), encoding="utf-8")
    df["primary_l1"].value_counts().rename_axis("l1_id").reset_index(name="count").to_csv(BASE / "FULL_SCAN_L1_DISTRIBUTION.csv", index=False)
    top = df["primary_l2"].value_counts()
    top.rename_axis("l2_id").reset_index(name="count").to_csv(BASE / "FULL_SCAN_L2_DISTRIBUTION.csv", index=False)
    print(json.dumps({k: summ[k] for k in ["status", "rows", "parse_rate", "legal_l2_rate", "active_l1", "active_l2"]}, ensure_ascii=False))


if __name__ == "__main__":
    main()
