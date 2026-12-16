#!/usr/bin/env python3
"""Merge Phase 8.2 V0.1 candidate labels into a formal V3 facts copy (controlled env only).

Runs in the controlled build/staging environment where the formal facts table and
the pseudonymized candidate export are both available; the output still contains
message_id/raw facts and MUST stay in the controlled environment (never upload to
AutoDL, Git or delivery).

Mapping: pid = substr(sha1('p82:' || message_id), 1, 16)  (same as pool builder).
Output schema:
- original V3 topic fields renamed to legacy_v3_* (kept for audit/compat);
- new v3_topic_l1_id/v3_topic_l2_id/v3_status/has_v3_topic carry V0.1 labels for
  matched rows; unmatched rows get v3_status='not_in_rescan_pool', null topic IDs,
  has_v3_topic=False (scope explicit: only the dedup pool is rescanned);
- v3_predicted_type / ctype columns are preserved unchanged for 48-API compat;
- adds v3_taxonomy_version, v3_release_id, v01_parse_ok, v01_legal_l2, v01_mean_logprob.
"""
from __future__ import annotations

import argparse
import hashlib
import json
import time
from pathlib import Path

import polars as pl

TAXONOMY_VERSION = "rads-taxonomy-v0.1-l1-confirmed"
DEFAULT_RELEASE_ID = "rads-phase82-v3_r16-research-candidate"


def make_pid(message_id: str) -> str:
    return hashlib.sha1(("p82:" + str(message_id)).encode("utf-8")).hexdigest()[:16]


def load_labels(labels_path: Path) -> pl.DataFrame:
    labels = pl.read_parquet(labels_path)
    required = {"pid", "l1_id", "l2_id", "v3_status"}
    missing = required - set(labels.columns)
    if missing:
        raise ValueError(f"labels export missing columns: {sorted(missing)}")
    n = labels.height
    unique = labels["pid"].n_unique()
    if unique != n:
        raise ValueError(f"labels export has duplicate pid: rows={n} unique={unique}")
    out = labels.rename({"v3_status": "label_v3_status"})
    keep = ["pid", "l1_id", "l2_id", "label_v3_status"]
    for opt in ("parse_ok", "legal_l2", "mean_logprob"):
        if opt in out.columns:
            out = out.rename({opt: f"v01_{opt}"})
            keep.append(f"v01_{opt}")
    return out.select(keep)


def merge_facts(facts: pl.DataFrame, labels: pl.DataFrame, release_id: str = DEFAULT_RELEASE_ID) -> tuple[pl.DataFrame, dict]:
    if "message_id" not in facts.columns:
        raise ValueError("facts table must contain message_id for pid mapping")
    # preserve legacy topic/confidence/status columns for audit and compatibility
    rename_legacy = {}
    for col in ("v3_topic_l1_id", "v3_topic_l2_id", "v3_status", "v3_model_confidence", "v3_l1_confidence", "v3_l2_confidence", "has_v3_topic"):
        if col in facts.columns:
            rename_legacy[col] = f"legacy_{col}"
    base = facts.rename(rename_legacy)
    pids = pl.Series("pid", [make_pid(m) for m in base["message_id"].to_list()], dtype=pl.String)
    base = base.with_columns(pids)
    joined = base.join(labels, on="pid", how="left")
    matched = pl.col("l1_id").is_not_null()
    out = joined.with_columns([
        pl.when(matched).then(pl.col("l1_id")).otherwise(None).alias("v3_topic_l1_id"),
        pl.when(matched).then(pl.col("l2_id")).otherwise(None).alias("v3_topic_l2_id"),
        pl.when(matched).then(pl.col("label_v3_status")).otherwise(pl.lit("not_in_rescan_pool")).alias("v3_status"),
        matched.alias("has_v3_topic"),
        pl.lit(None, dtype=pl.Float64).alias("v3_l1_confidence"),
        pl.lit(None, dtype=pl.Float64).alias("v3_l2_confidence"),
        pl.lit(None, dtype=pl.Float64).alias("v3_model_confidence"),
        pl.lit(TAXONOMY_VERSION).alias("v3_taxonomy_version"),
        pl.lit(release_id).alias("v3_release_id"),
    ]).drop(["pid", "l1_id", "l2_id", "label_v3_status"])
    n = out.height
    matched_n = int(out["has_v3_topic"].sum())
    ok_n = int(out.filter(pl.col("v3_status") == "ok").height)
    flagged_n = int(out.filter(pl.col("v3_status") == "flagged").height)
    unmatched_n = int(out.filter(pl.col("v3_status") == "not_in_rescan_pool").height)
    report = {
        "schema": "rads-phase82-v01-facts-merge-v1",
        "rows": n,
        "matched_rows": matched_n,
        "unmatched_rows": unmatched_n,
        "ok_rows": ok_n,
        "flagged_rows": flagged_n,
        "label_rows": labels.height,
        "unmatched_policy": "flag_as_not_in_rescan_pool_preserve_identity_rows",
        "taxonomy_version": TAXONOMY_VERSION,
        "release_id": release_id,
        "legacy_topic_columns_preserved_as": sorted(rename_legacy.values()),
    }
    return out, report


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--facts-in", required=True, help="formal research_facts_v3.parquet (controlled env only)")
    ap.add_argument("--labels", required=True, help="full_scan_candidate_export_v1/candidate_labels_v3_r16.parquet")
    ap.add_argument("--facts-out", required=True)
    ap.add_argument("--report-out", required=True)
    ap.add_argument("--release-id", default=DEFAULT_RELEASE_ID)
    args = ap.parse_args(argv)
    labels = load_labels(Path(args.labels))
    facts = pl.read_parquet(args.facts_in)
    out, report = merge_facts(facts, labels, args.release_id)
    out_path = Path(args.facts_out)
    out_path.parent.mkdir(parents=True, exist_ok=True)
    out.write_parquet(out_path, compression="zstd")
    report.update({
        "generated_at": time.strftime("%Y-%m-%dT%H:%M:%S%z"),
        "facts_in": str(args.facts_in),
        "labels": str(args.labels),
        "facts_out": str(out_path),
        "facts_out_bytes": out_path.stat().st_size,
        "warning": "Output contains raw formal facts; keep in controlled environment only; never upload to AutoDL/Git/delivery.",
    })
    rp = Path(args.report_out)
    rp.parent.mkdir(parents=True, exist_ok=True)
    rp.write_text(json.dumps(report, ensure_ascii=False, indent=2), encoding="utf-8")
    print(json.dumps({k: report[k] for k in ("rows", "matched_rows", "unmatched_rows", "ok_rows", "flagged_rows", "label_rows")}, ensure_ascii=False))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
