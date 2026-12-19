#!/usr/bin/env python3
"""Phase 8.2 — final full mapping reconciliation (actual counts + unmatched reasons) from full merged facts."""
from __future__ import annotations

import argparse
import json
import time
from pathlib import Path

import pandas as pd


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--facts", default="/root/autodl-tmp/rads/outputs/phase82/full_build/full_build/facts/research_facts_v3.parquet")
    ap.add_argument("--build-report", default="/root/autodl-tmp/rads/outputs/phase82/full_build/REAL_CANDIDATE_FULL_BUILD_REPORT_V1.json")
    ap.add_argument("--package-dir", default="/root/autodl-tmp/rads/outputs/phase82/full_build/package_full")
    ap.add_argument("--out", default="/root/autodl-tmp/rads/outputs/phase82/full_build/REAL_CANDIDATE_FULL_MAPPING_AUDIT_V1.json")
    args = ap.parse_args()
    t0 = time.time()
    df = pd.read_parquet(args.facts, columns=["statistics_eligible", "v3_label_match_method", "v3_status", "geo_status", "reporting_city_id"])
    rep = json.loads(Path(args.build_report).read_text(encoding="utf-8")) if Path(args.build_report).exists() else {}
    pkg_over = json.loads((Path(args.package_dir) / "statistics" / "national_overview.json").read_text(encoding="utf-8"))
    method = df["v3_label_match_method"].fillna("unmapped").astype(str)
    matched_mask = method.isin(["pid", "content_hash_dedup"])
    elig = df["statistics_eligible"] == True
    unmatched = ~matched_mask
    matched = matched_mask
    audit = {
        "schema": "rads-phase82-full-mapping-audit-v1",
        "generated_at": time.strftime("%Y-%m-%dT%H:%M:%S%z"),
        "identity_rows": int(len(df)),
        "candidate_pool_rows": int(rep.get("merge", {}).get("label_rows", 1992550)),
        "matched_rows": int(matched.sum()),
        "matched_direct_pid_rows": int((method == "pid").sum()),
        "matched_content_hash_inherited_rows": int((method == "content_hash_dedup").sum()),
        "unmatched_rows": int(unmatched.sum()),
        "statistics_eligible_rows": int(elig.sum()),
        "duplicate_ingestion_excluded_rows": int((~elig).sum()),
        "matched_stats_eligible_rows": int((matched & elig).sum()),
        "matched_duplicate_excluded_rows": int((matched & ~elig).sum()),
        "unmatched_stats_eligible_rows": int((unmatched & elig).sum()),
        "unmatched_duplicate_excluded_rows": int((unmatched & ~elig).sum()),
        "matched_v3_status": df.loc[matched, "v3_status"].fillna("null").value_counts().to_dict(),
        "unmatched_v3_status": df.loc[unmatched, "v3_status"].fillna("null").value_counts().to_dict(),
        "unmatched_geo_status": df.loc[unmatched, "geo_status"].fillna("null").value_counts().to_dict(),
        "matched_geo_status": df.loc[matched, "geo_status"].fillna("null").value_counts().to_dict(),
        "policy": "PID direct + exact content_hash dedup inheritance; unmatched identities are never force-matched (kept not_in_rescan_pool, null topic IDs). Old 199万 Tokenizer-defect predictions not used.",
        "cross_check": {
            "package_current_identity_rows": pkg_over.get("current_identity_rows"),
            "package_topic_ok_rows": pkg_over.get("topic_ok_rows"),
            "package_reportable_geography_rows": pkg_over.get("reportable_geography_rows"),
            "package_distinct_cities": pkg_over.get("distinct_reporting_city_ids"),
            "merge_report_matched_rows": rep.get("merge", {}).get("matched_rows"),
        },
        "elapsed_s": round(time.time() - t0, 1),
    }
    # consistency asserts
    assert audit["matched_rows"] + audit["unmatched_rows"] == audit["identity_rows"]
    assert audit["matched_stats_eligible_rows"] + audit["matched_duplicate_excluded_rows"] == audit["matched_rows"]
    assert audit["unmatched_stats_eligible_rows"] + audit["unmatched_duplicate_excluded_rows"] == audit["unmatched_rows"]
    if rep.get("merge", {}).get("matched_rows") is not None:
        assert audit["matched_rows"] == int(rep["merge"]["matched_rows"]), (audit["matched_rows"], rep["merge"]["matched_rows"])
    if audit["candidate_pool_rows"] == 1992550:
        assert audit["matched_direct_pid_rows"] == 1992550, audit["matched_direct_pid_rows"]
    Path(args.out).parent.mkdir(parents=True, exist_ok=True)
    Path(args.out).write_text(json.dumps(audit, ensure_ascii=False, indent=2), encoding="utf-8")
    print(json.dumps({k: audit[k] for k in ("identity_rows", "matched_rows", "matched_direct_pid_rows", "matched_content_hash_inherited_rows", "unmatched_rows", "statistics_eligible_rows", "matched_stats_eligible_rows", "unmatched_stats_eligible_rows", "unmatched_duplicate_excluded_rows")}, ensure_ascii=False))


if __name__ == "__main__":
    main()
