#!/usr/bin/env python3
"""Phase 8.2 — assemble v3 training set (server-side):
v2expand 7,147 rows + blind-confirmed missing-26 positives (<=80/class) + blind secondary-enrichment candidates.
Freeze-eval text hashes are excluded (freeze eval must never be used for training)."""
from __future__ import annotations

import argparse
import hashlib
import json
import re
from pathlib import Path

import pandas as pd

ACTIVE_PATHS = {
    "v2_train": "/root/autodl-tmp/rads/datasets/phase81/v2_expand_train_v1.parquet",
    "freeze_input": "/root/autodl-tmp/rads/datasets/phase82/freeze_eval_input_v1.parquet",
    "m26_input": "/root/autodl-tmp/rads/datasets/phase82/missing26_candidates_input_v1.parquet",
    "m26_annot": "/root/autodl-tmp/rads/outputs/phase82/missing26_annot_v1/ANNOT_missing26_V1.parquet",
    "m26b_input": "/root/autodl-tmp/rads/datasets/phase82/round2_underfilled_input_v1.parquet",
    "m26b_annot": "/root/autodl-tmp/rads/outputs/phase82/round2_annot_v1/ANNOT_missing26_V1.parquet",
    "sec_input": "/root/autodl-tmp/rads/datasets/phase82/secondary_candidates_input_v1.parquet",
    "sec_annot": "/root/autodl-tmp/rads/outputs/phase82/secondary_annot_v1/ANNOT_freeze_V1.parquet",
    "out": "/root/autodl-tmp/rads/datasets/phase82/v3_train_v1.parquet",
    "report": "/root/autodl-tmp/rads/outputs/phase82/V3_TRAIN_REPORT.json",
}


def th(t: str) -> str:
    return hashlib.sha1(re.sub(r"\s+", "", str(t or "")).encode("utf-8")).hexdigest()


def main():
    import sys
    tax = json.load(open("/root/autodl-tmp/rads/datasets/phase81/taxonomy/TAXONOMY_V01.json", encoding="utf-8"))
    l2_by = {x["l2_id"]: x for x in tax["l2"]}
    l1_ids = {x["l1_id"] for x in tax["l1"]}
    freeze = pd.read_parquet(ACTIVE_PATHS["freeze_input"])
    freeze_hashes = {th(t) for t in freeze["text"]}
    v2 = pd.read_parquet(ACTIVE_PATHS["v2_train"])
    seen = {th(t) for t in v2["text"]}
    parts = [v2.assign(_src="v2expand_train")]
    report = {"v2_train_rows": int(len(v2))}

    # missing 26 positives (round1 + round2 combined, <=80 per class)
    add_pool = []
    for tag, ipath, apath in [("M26", "m26_input", "m26_annot"), ("M26B", "m26b_input", "m26b_annot")]:
        if Path(ACTIVE_PATHS[apath]).exists() and Path(ACTIVE_PATHS[ipath]).exists():
            an = pd.read_parquet(ACTIVE_PATHS[apath]).astype({"sample_id": str})
            an = an[an["ai_ref_l2"].notna() & (an["ai_ref_l2"] == an["target_l2"]) & an["ai_ref_l2"].isin(l2_by)].copy()
            inp = pd.read_parquet(ACTIVE_PATHS[ipath], columns=["sample_id", "text"]).astype({"sample_id": str})
            mm = an.merge(inp, on="sample_id", how="left")
            mm["_src_tag"] = tag
            add_pool.append(mm[["sample_id", "target_l2", "ai_ref_l2", "text", "_src_tag"]])
    if add_pool:
        mm = pd.concat(add_pool, ignore_index=True).sort_values(["target_l2", "_src_tag", "sample_id"])
        mm = mm.groupby("target_l2", group_keys=False).head(80)
        add_rows = []
        for r in mm.itertuples(index=False):
            t = str(r.text or ""); h = th(t); l2 = r.ai_ref_l2
            if h in freeze_hashes or h in seen or not t.strip() or l2 not in l2_by:
                continue
            seen.add(h)
            add_rows.append({"sample_id": str(r._src_tag) + "_" + str(r.sample_id), "text": t, "v01_primary_l1": l2_by[l2]["l1_id"], "v01_primary_l2": l2,
                             "v01_primary_l2_name": l2_by[l2]["l2_name"], "secondary_l2_ids": "", "appeal_type": None,
                             "label_source": "AI_REFERENCE_BLIND_MISSING26_POSITIVE"})
        if add_rows:
            parts.append(pd.DataFrame(add_rows).assign(_src="missing26_positive"))
        report["missing26_positives_added"] = int(len(add_rows))
        report["missing26_classes_with_positives"] = int(len({x["v01_primary_l2"] for x in add_rows}))
    else:
        report["missing26_positives_added"] = 0

    # secondary-enrichment candidates
    sec = pd.read_parquet(ACTIVE_PATHS["sec_annot"]) if Path(ACTIVE_PATHS["sec_annot"]).exists() else None
    if sec is not None:
        sec["sample_id"] = sec["sample_id"].astype(str)
        sinp = pd.read_parquet(ACTIVE_PATHS["sec_input"], columns=["sample_id", "stratum", "text"]).astype({"sample_id": str})
        ss = sec[sec["ai_ref_l2"].notna() & sec["ai_ref_l2"].isin(l2_by)].merge(sinp[["sample_id", "text"]], on="sample_id", how="left")
        add_rows = []
        for r in ss.itertuples(index=False):
            t = str(r.text or "")
            h = th(t)
            if h in freeze_hashes or h in seen or not t.strip():
                continue
            l2 = r.ai_ref_l2
            sec_ids = [x for x in str(getattr(r, "secondary_l2", "") or "").split("|") if x in l2_by and x != l2]
            seen.add(h)
            add_rows.append({"sample_id": "SEC_" + str(r.sample_id), "text": t, "v01_primary_l1": l2_by[l2]["l1_id"], "v01_primary_l2": l2,
                             "v01_primary_l2_name": l2_by[l2]["l2_name"], "secondary_l2_ids": "|".join(sec_ids[:2]), "appeal_type": None,
                             "label_source": "AI_REFERENCE_BLIND_SECONDARY_" + str(getattr(r, "stratum", "")).upper()})
        if add_rows:
            parts.append(pd.DataFrame(add_rows).assign(_src="secondary_candidate"))
        report["secondary_candidates_added"] = int(len(add_rows))
        report["secondary_added_with_nonempty_secondary"] = int(sum(1 for x in add_rows if x["secondary_l2_ids"]))
    else:
        report["secondary_candidates_added"] = 0

    out = pd.concat(parts, ignore_index=True)
    out = out.drop(columns=[c for c in ["_src"] if c in out.columns])
    out.to_parquet(ACTIVE_PATHS["out"], index=False)
    report.update({"total_rows": int(len(out)), "distinct_l2": int(out["v01_primary_l2"].nunique()),
                   "classes_missing_vs_taxonomy": sorted(set(l2_by) - set(out["v01_primary_l2"].unique())),
                   "secondary_nonempty_rows": int((out["secondary_l2_ids"].fillna("").astype(str) != "").sum()),
                   "secondary_nonempty_rate": float((out["secondary_l2_ids"].fillna("").astype(str) != "").mean()),
                   "freeze_hash_overlap": int(sum(1 for t in out["text"] if th(t) in freeze_hashes)),
                   "label_source_counts": out["label_source"].value_counts().to_dict(),
                   "note": "All new labels are blind base-Qwen AI reference, NOT human gold; freeze-eval hashes excluded."})
    Path(ACTIVE_PATHS["report"]).write_text(json.dumps(report, ensure_ascii=False, indent=2), encoding="utf-8")
    print(json.dumps(report, ensure_ascii=False)[:1200])


if __name__ == "__main__":
    main()
