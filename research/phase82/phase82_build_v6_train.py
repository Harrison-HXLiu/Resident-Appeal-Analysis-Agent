#!/usr/bin/env python3
"""Phase 8.2 — v6 training set: v3_train + second copy of the 1,318 rows with non-empty secondary labels (secondary oversampling),
to test whether secondary-issue recall can be improved. Excludes freeze v1 & holdout533 texts."""
from __future__ import annotations

import hashlib
import json
import re
from pathlib import Path

import pandas as pd

P82 = Path("/root/autodl-tmp/rads")
V3 = P82 / "datasets/phase82/v3_train_v1.parquet"
OUT = P82 / "datasets/phase82/v6_train_v1.parquet"
REP = P82 / "outputs/phase82/V6_TRAIN_REPORT.json"


def th(t):
    return hashlib.sha1(re.sub(r"\s+", "", str(t or "")).encode("utf-8")).hexdigest()


def main():
    v3 = pd.read_parquet(V3)
    sec_mask = v3["secondary_l2_ids"].fillna("").astype(str).str.len() > 0
    sec = v3[sec_mask].copy()
    sec["sample_id"] = "SECX2_" + sec["sample_id"].astype(str)
    sec["label_source"] = sec["label_source"].astype(str) + "_SECONDARY_OVERSAMPLE"
    out = pd.concat([v3, sec], ignore_index=True)
    # verify freeze/holdout disjoint unchanged
    freeze_h = {th(t) for t in pd.read_parquet(P82 / "datasets/phase82/freeze_eval_input_v1.parquet")["text"]}
    hold_h = {th(t) for t in pd.read_parquet(P82 / "datasets/phase82/holdout533_ai_ref_eval_v1.parquet")["text"]}
    out.to_parquet(OUT, index=False)
    rep = {"v3_rows": int(len(v3)), "secondary_rows_duplicated": int(len(sec)), "total_rows": int(len(out)),
           "secondary_nonempty_rows": int((out["secondary_l2_ids"].fillna("").astype(str).str.len() > 0).sum()),
           "secondary_nonempty_rate": round(float((out["secondary_l2_ids"].fillna("").astype(str).str.len() > 0).mean()), 4),
           "freeze_hash_overlap": int(sum(1 for t in out["text"] if th(t) in freeze_h)),
           "holdout_hash_overlap": int(sum(1 for t in out["text"] if th(t) in hold_h)),
           "note": "v6 = v3 + duplicate of secondary-nonempty rows (2x weight); primary labels unchanged; AI reference labels."}
    REP.write_text(json.dumps(rep, ensure_ascii=False, indent=2), encoding="utf-8")
    print(json.dumps(rep, ensure_ascii=False))


if __name__ == "__main__":
    main()
