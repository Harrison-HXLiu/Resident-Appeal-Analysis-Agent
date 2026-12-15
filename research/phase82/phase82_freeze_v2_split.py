#!/usr/bin/env python3
"""Phase 8.2 — prepare freeze_eval_v2 gold-matched split: dev 400 / test remainder (hash order, label-free split)."""
from __future__ import annotations

import hashlib
import json
import time
from pathlib import Path

import pandas as pd

D = Path("/root/autodl-tmp/rads/outputs/phase82/freeze_eval_v2")
GOLD = D / "freeze_eval_v2_gold_matched_v1.parquet"
DEV = D / "freeze_eval_v2_dev400.parquet"
TEST = D / "freeze_eval_v2_test.parquet"
SUM = D / "FREEZE_EVAL_V2_SPLIT_SUMMARY_V1.json"


def main():
    df = pd.read_parquet(GOLD).astype({"sample_id": str}).reset_index(drop=True)
    h = [hashlib.sha1(("v2split:" + s).encode()).hexdigest() for s in df["sample_id"]]
    df["_h"] = h
    df = df.sort_values(["_h", "sample_id"]).reset_index(drop=True).drop(columns=["_h"])
    dev = df.iloc[:400].reset_index(drop=True)
    test = df.iloc[400:].reset_index(drop=True)
    dev.to_parquet(DEV, index=False)
    test.to_parquet(TEST, index=False)
    summ = {"schema": "rads-freeze-eval-v2-split", "generated_at": time.strftime("%Y-%m-%dT%H:%M:%S%z"), "gold_matched_rows": int(len(df)),
            "dev_rows": int(len(dev)), "test_rows": int(len(test)),
            "dev_secondary_nonempty": int((dev["secondary_l2_ids"].fillna("").astype(str).str.len() > 0).sum()),
            "test_secondary_nonempty": int((test["secondary_l2_ids"].fillna("").astype(str).str.len() > 0).sum()),
            "method": "sort by sha1('v2split:'+sample_id); first 400 dev (selection), remainder test (untouched final evaluation if a new model is selected)",
            "note": "AI reference annotations from base Qwen zero-shot; NOT human gold."}
    SUM.write_text(json.dumps(summ, ensure_ascii=False, indent=2), encoding="utf-8")
    print(json.dumps(summ, ensure_ascii=False))


if __name__ == "__main__":
    main()
