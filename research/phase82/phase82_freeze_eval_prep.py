#!/usr/bin/env python3
"""Phase 8.2 (server-side) — build freeze-eval gold-matched parquet (AI reference, not human gold) for eval_sft.py
and a meta table (stratum) for stratified reporting."""
from __future__ import annotations

import json
from pathlib import Path

import pandas as pd

D = Path("/root/autodl-tmp/rads/datasets/phase82")
A = Path("/root/autodl-tmp/rads/outputs/phase82/freeze_eval_v1")


def main():
    inp = pd.read_parquet(D / "freeze_eval_input_v1.parquet").astype({"sample_id": str})
    ann = pd.read_parquet(A / "ANNOT_freeze_V1.parquet").astype({"sample_id": str})
    df = inp.merge(ann[["sample_id", "ai_ref_l1", "ai_ref_l1_name", "ai_ref_l2", "ai_ref_l2_name", "ai_ref_l2_status", "secondary_l2"]], on="sample_id", how="left")
    df["secondary_l2"] = df["secondary_l2"].fillna("")
    df[["sample_id", "stratum", "city", "platform_key", "message_date", "ai_ref_l1", "ai_ref_l1_name", "ai_ref_l2", "ai_ref_l2_name", "ai_ref_l2_status", "secondary_l2"]].to_parquet(A / "freeze_eval_meta_v1.parquet", index=False)
    m = df[df["ai_ref_l2_status"] == "MATCHED"].copy()
    out = pd.DataFrame({
        "sample_id": m["sample_id"], "text": m["text"], "v01_primary_l1": m["ai_ref_l1"], "v01_primary_l2": m["ai_ref_l2"],
        "v01_primary_l2_name": m["ai_ref_l2_name"], "secondary_l2_ids": m["secondary_l2"], "appeal_type": None,
        "ai_ref_l2_status": m["ai_ref_l2_status"],
    })
    out.to_parquet(A / "freeze_eval_gold_matched_v1.parquet", index=False)
    print(json.dumps({"all": int(len(df)), "matched": int(len(out)), "secondary_nonempty": int((out["secondary_l2_ids"] != "").sum())}, ensure_ascii=False))


if __name__ == "__main__":
    main()
