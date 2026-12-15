#!/usr/bin/env python3
"""Prepare candidate-constrained inputs for 3,403 Phase 8.1 review-queue items (text already sanitized)."""
from __future__ import annotations

import csv
import json
import sys
from pathlib import Path

import pandas as pd

ACTIVE81 = Path(__file__).resolve().parents[3]


def main():
    tax = json.load(open(ACTIVE81 / "02_taxonomy/TAXONOMY_V01.json", encoding="utf-8"))
    l2_by_id = {x["l2_id"]: x for x in tax["l2"]}
    x21 = {r["v2_l2_id"]: r for r in csv.DictReader(open(ACTIVE81 / "02_taxonomy/CROSSWALK_V21_TO_V01.csv", encoding="utf-8-sig"))}
    rq = pd.read_parquet(ACTIVE81 / "04_datasets/upload/teacher_v01_review_queue.parquet")
    out = []
    for r in rq.itertuples(index=False):
        old = r.old_primary_l2 if isinstance(r.old_primary_l2, str) else None
        cands = []
        if old and old in x21:
            row = x21[old]
            for tid in str(row["v01_l2_id"] or "").split("|"):
                if tid in l2_by_id:
                    x = l2_by_id[tid]
                    cands.append({"l2_id": tid, "l1_id": x["l1_id"], "l1_name": x["l1_name"], "l2_name": x["l2_name"],
                                  "definition": x["definition"], "exclusion": x["exclusion_or_transfer"]})
        # if no candidates (e.g., old label removed/missing), allow full L1 scope of old L1
        out.append({
            "sample_id": r.sample_id, "text": r.text, "classification_status": r.classification_status,
            "old_l1": r.old_primary_l1, "old_l2": old or "", "inherit_policy": r.inherit_policy,
            "review_reasons": r.review_reasons or "", "reuse_split": r.reuse_split,
            "confidence_level": r.confidence_level, "boundary_conflict": bool(r.boundary_conflict), "needs_review": bool(r.needs_review),
            "candidate_l2_json": json.dumps(cands, ensure_ascii=False),
            "candidate_l2_ids": "|".join(c["l2_id"] for c in cands),
            "n_candidates": len(cands),
        })
    df = pd.DataFrame(out)
    op = ACTIVE81 / "03_annotation/review_queue_inputs_v1.parquet"
    op.parent.mkdir(parents=True, exist_ok=True)
    df.to_parquet(op, index=False)
    stats = {"rows": len(df), "with_candidates": int((df.n_candidates > 0).sum()), "no_candidates": int((df.n_candidates == 0).sum()),
             "multi_candidate_split": int((df.n_candidates > 1).sum()),
             "n_candidates_dist": df.n_candidates.value_counts().to_dict(),
             "by_policy": df.inherit_policy.value_counts().to_dict(), "by_reuse_split": df.reuse_split.value_counts().to_dict(),
             "by_old_l1": df.old_l1.fillna("UNKNOWN").value_counts().head(20).to_dict(),
             "no_candidate_reasons": df[df.n_candidates == 0].review_reasons.fillna("").value_counts().head(10).to_dict()}
    (ACTIVE81 / "03_annotation/REVIEW_QUEUE_INPUT_STATS.json").write_text(json.dumps(stats, ensure_ascii=False, indent=2), encoding="utf-8")
    print(json.dumps(stats, ensure_ascii=False, indent=2))
    print("WROTE", op, op.stat().st_size)


if __name__ == "__main__":
    main()
