# -*- coding: utf-8 -*-
"""Attach national V2 labels to the Gate 7 fact table, preserving V1 audit columns."""
import glob
import json
import os

import polars as pl

import sys as _sys
import pathlib as _pl

for _p in _pl.Path(__file__).resolve().parents:
    if (_p / "legacy_paths.py").exists():
        _sys.path.insert(0, str(_p))
        break

from legacy_paths import project_root  # noqa: E402

ROOT = str(project_root())
WD = os.path.join(ROOT, "02_ACTIVE", "phase41_semantic_quality")
FACTS = os.path.join(WD, "gate7", "research_message_facts_v2.parquet")
PRED = os.path.join(WD, "gate8", "national_classification_v2_candidate", "predictions",
                    "part-*.parquet")
OUT = os.path.join(WD, "gate7", "research_message_facts_v2_v2classified.parquet")


def main():
    f = pl.scan_parquet(FACTS).rename({
        "topic_l1_id": "v1_topic_l1_id", "topic_l2_id": "v1_topic_l2_id",
        "model_confidence": "v1_model_confidence", "taxonomy_version": "v1_taxonomy_version",
        "model_version": "v1_model_version", "classification_run_id": "v1_classification_run_id",
        "data_quality_status": "v1_data_quality_status",
    })
    p = pl.scan_parquet(PRED).select([
        "message_id", "topic_l1_id", "topic_l2_id", "ctype_normalized",
        "classification_status", "model_confidence", "taxonomy_version",
        "model_version", "privacy_version", "classification_run_id",
        "classified_at"]).rename({
        "classification_status": "data_quality_status",
        "privacy_version": "v2_privacy_version",
        "classified_at": "v2_classified_at",
    })
    out = f.join(p, on="message_id", how="left").with_columns(
        pl.col("data_quality_status").is_not_null().alias("has_v2_prediction"))
    out.sink_parquet(OUT, compression="zstd", engine="streaming", row_group_size=250000)
    rec = pl.scan_parquet(OUT).select([
        pl.len().alias("rows"),
        pl.col("has_v2_prediction").sum().alias("has_v2_prediction"),
        (pl.col("data_quality_status") == "ok").sum().alias("v2_ok"),
        pl.col("v1_topic_l1_id").is_not_null().sum().alias("v1_labeled"),
    ]).collect(engine="streaming").to_dicts()[0]
    json.dump(rec, open(os.path.join(WD, "gate7", "V2_FACTS_PATCH.json"), "w",
                        encoding="utf-8"), ensure_ascii=False, indent=1)
    print(json.dumps(rec, ensure_ascii=False, indent=1))


if __name__ == "__main__":
    main()
