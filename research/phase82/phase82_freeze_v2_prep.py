#!/usr/bin/env python3
"""Phase 8.2 — prepare eval_sft-compatible gold-matched file for complementary frozen eval v2 (1,000 hash-random rows).
Uses blind base-Qwen AI-reference annotations only (not human gold)."""
from __future__ import annotations

import hashlib
import json
import time
from pathlib import Path

import pandas as pd

P82 = Path("/root/autodl-tmp/rads")
INP = P82 / "datasets/phase82/freeze_eval_v2_input_v1.parquet"
ANN = P82 / "outputs/phase82/freeze_eval_v2/ANNOT_freeze_V1.parquet"
OUT = P82 / "outputs/phase82/freeze_eval_v2/freeze_eval_v2_gold_matched_v1.parquet"
SUM = P82 / "outputs/phase82/freeze_eval_v2/FREEZE_EVAL_V2_PREP_SUMMARY_V1.json"


def main():
    inp = pd.read_parquet(INP).astype({"sample_id": str})
    an = pd.read_parquet(ANN).astype({"sample_id": str})
    m = inp.merge(an[["sample_id", "ai_ref_l1", "ai_ref_l2", "ai_ref_l2_name", "ai_ref_l2_status", "secondary_l2"]], on="sample_id", how="left")
    matched = m[m["ai_ref_l2"].notna() & (m["ai_ref_l2_status"] == "MATCHED")].copy()
    matched["v01_primary_l1"] = matched["ai_ref_l1"]
    matched["v01_primary_l2"] = matched["ai_ref_l2"]
    matched["v01_primary_l2_name"] = matched["ai_ref_l2_name"]
    matched["secondary_l2_ids"] = matched["secondary_l2"].fillna("").astype(str)
    cols = ["sample_id", "text", "v01_primary_l1", "v01_primary_l2", "v01_primary_l2_name", "secondary_l2_ids", "stratum"]
    out = matched[cols].reset_index(drop=True)
    out.to_parquet(OUT, index=False)
    summ = {"schema": "rads-freeze-eval-v2-prep", "generated_at": time.strftime("%Y-%m-%dT%H:%M:%S%z"), "input_rows": int(len(inp)),
            "status_counts": m["ai_ref_l2_status"].fillna("MISSING").value_counts().to_dict(), "matched_rows": int(len(out)),
            "secondary_nonempty": int((out["secondary_l2_ids"].str.len() > 0).sum()),
            "sha256": hashlib.sha256(OUT.read_bytes()).hexdigest(),
            "note": "AI reference labels (base Qwen3.5-9B zero-shot two-stage + secondary); NOT human gold; never used in training/tuning."}
    SUM.write_text(json.dumps(summ, ensure_ascii=False, indent=2), encoding="utf-8")
    print(json.dumps(summ, ensure_ascii=False))


if __name__ == "__main__":
    main()
