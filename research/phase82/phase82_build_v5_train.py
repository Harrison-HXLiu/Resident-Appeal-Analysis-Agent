#!/usr/bin/env python3
"""Phase 8.2 — assemble v5 training set: v3_train + blind-confirmed round-3 error-class positives (<=80/class),
excluding freeze-eval, holdout533 dev and all seen text hashes. Round-3 targets: T151 T027 T038 T149 T001 T021 T086 T046 T005 T025 T127 T090."""
from __future__ import annotations

import hashlib
import json
import re
from pathlib import Path

import pandas as pd

P82 = Path("/root/autodl-tmp/rads")
PATHS = {
    "v3_train": P82 / "datasets/phase82/v3_train_v1.parquet",
    "freeze_input": P82 / "datasets/phase82/freeze_eval_input_v1.parquet",
    "holdout_input": P82 / "datasets/phase82/holdout533_ai_ref_eval_v1.parquet",
    "r3_input": P82 / "datasets/phase82/round3_errorclass_input_v1.parquet",
    "r3_annot": P82 / "outputs/phase82/round3_annot_v1/ANNOT_missing26_V1.parquet",
    "tax": P82 / "datasets/phase81/taxonomy/TAXONOMY_V01.json",
    "out": P82 / "datasets/phase82/v5_train_v1.parquet",
    "report": P82 / "outputs/phase82/V5_TRAIN_REPORT.json",
}


def th(t: str) -> str:
    return hashlib.sha1(re.sub(r"\s+", "", str(t or "")).encode("utf-8")).hexdigest()


def main():
    tax = json.load(open(PATHS["tax"], encoding="utf-8"))
    l2_by = {x["l2_id"]: x for x in tax["l2"]}
    excluded = set()
    freeze_hashes = set()
    for key in ("freeze_input", "holdout_input"):
        d = pd.read_parquet(PATHS[key])
        hs = {th(t) for t in d["text"]}
        excluded |= hs
        if key == "freeze_input":
            freeze_hashes = hs
    v3 = pd.read_parquet(PATHS["v3_train"])
    seen = {th(t) for t in v3["text"]}
    report = {"v3_train_rows": int(len(v3)), "excluded_hashes_freeze_holdout": len(excluded)}
    added = []
    if PATHS["r3_annot"].exists() and PATHS["r3_input"].exists():
        an = pd.read_parquet(PATHS["r3_annot"]).astype({"sample_id": str})
        an = an[an["ai_ref_l2"].notna() & (an["ai_ref_l2"] == an["target_l2"]) & an["ai_ref_l2"].isin(l2_by)].copy()
        inp = pd.read_parquet(PATHS["r3_input"], columns=["sample_id", "text"]).astype({"sample_id": str})
        mm = an.merge(inp, on="sample_id", how="left").sort_values(["target_l2", "sample_id"])
        mm = mm.groupby("target_l2", group_keys=False).head(80)
        for r in mm.itertuples(index=False):
            t = str(r.text or ""); h = th(t); l2 = r.ai_ref_l2
            if h in excluded or h in seen or not t.strip():
                continue
            seen.add(h)
            added.append({"sample_id": "R3_" + str(r.sample_id), "text": t, "v01_primary_l1": l2_by[l2]["l1_id"], "v01_primary_l2": l2,
                          "v01_primary_l2_name": l2_by[l2]["l2_name"], "secondary_l2_ids": "", "appeal_type": None,
                          "label_source": "AI_REFERENCE_BLIND_ROUND3_ERRORCLASS_POSITIVE"})
    report["round3_added"] = int(len(added))
    report["round3_added_per_class"] = pd.Series([x["v01_primary_l2"] for x in added]).value_counts().to_dict() if added else {}
    out = pd.concat([v3, pd.DataFrame(added)], ignore_index=True) if added else v3.copy()
    out.to_parquet(PATHS["out"], index=False)
    report.update({"total_rows": int(len(out)), "distinct_l2": int(out["v01_primary_l2"].nunique()),
                   "freeze_hash_overlap": int(sum(1 for t in out["text"] if th(t) in freeze_hashes)),
                   "label_source_counts": out["label_source"].value_counts().to_dict(),
                   "note": "v5 = v3 + round3 error-class blind positives; freeze/holdout hashes excluded; AI reference labels."})
    PATHS["report"].write_text(json.dumps(report, ensure_ascii=False, indent=2), encoding="utf-8")
    print(json.dumps({k: report[k] for k in ["v3_train_rows", "round3_added", "round3_added_per_class", "total_rows", "distinct_l2", "freeze_hash_overlap"]}, ensure_ascii=False))


if __name__ == "__main__":
    main()
