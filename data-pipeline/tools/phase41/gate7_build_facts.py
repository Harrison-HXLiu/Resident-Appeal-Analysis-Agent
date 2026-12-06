# -*- coding: utf-8 -*-
"""Gate 7: build research_message_facts_v2 from RC2 current identity view.

Left-joins the 4,582,548 current message identities with national V1
classification records and the department/platform/city registries. Missing
values stay null; no model-based guessing.
"""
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
OUT = os.path.join(WD, "gate7")
INDEX = os.path.join(ROOT, "warehouse", "releases", "current_message_index.parquet")
PRED = os.path.join(ROOT, "_phase4_semantic_delivery", "national_classification",
                    "predictions", "part-*.parquet")
DEPT = os.path.join(ROOT, "warehouse", "manifests", "department_registry.csv")
PLAT = os.path.join(ROOT, "warehouse", "manifests", "platform_registry.csv")
CITY = os.path.join(ROOT, "warehouse", "manifests", "city_registry.csv")
FACTS = os.path.join(OUT, "research_message_facts_v2.parquet")


def main():
    os.makedirs(OUT, exist_ok=True)
    idx = pl.scan_parquet(INDEX).select([
        "record_id", "message_id", "source_observation_id", "source_file_id",
        "platform_key", "source_city_code", "source_city_name", "message_date",
        "reply_date", "department", "raw_category", "quality_flags",
        "identity_key", "identity_key_type", "version_no", "dedupe_reason"])
    pred = pl.scan_parquet(PRED).select([
        "message_id", "topic_l1_id", "topic_l2_id", "ctype_normalized",
        "classification_status", "model_confidence", "taxonomy_version",
        "model_version", "privacy_version", "city_code", "quarter",
        "post_month", "post_year", "classification_run_id",
        "model_input_hash", "classification_input_hash", "classified_at"])
    dept = pl.read_csv(DEPT).select(["department_name", "department_id", "normalized_name"]).lazy()
    plat = pl.read_csv(PLAT).select(["platform_key", "platform_name"]).lazy()
    city = pl.read_csv(CITY).select(["city_code", "province_name", "normalized_city",
                                     "official_code_status"]).lazy()

    facts = (idx.join(pred, on="message_id", how="left")
                .join(dept, left_on="department", right_on="department_name", how="left")
                .join(plat, on="platform_key", how="left")
                .join(city, left_on="source_city_code", right_on="city_code", how="left")
                .with_columns([
                    pl.col("platform_key").alias("platform_raw"),
                    pl.col("platform_key").alias("platform_id"),
                    pl.col("department").alias("department_raw"),
                    pl.col("normalized_name").alias("department_normalized"),
                    pl.col("source_city_code").alias("city_code_source"),
                    pl.col("city_code").alias("city_code_official"),
                    pl.col("message_date").alias("post_date"),
                    pl.when(pl.col("reply_date").is_not_null())
                      .then(pl.lit("replied")).otherwise(pl.lit("no_reply_date"))
                      .alias("reply_status"),
                    ((pl.col("reply_date") - pl.col("message_date"))
                     .dt.total_days().alias("reply_interval_days")),
                    pl.col("message_id").is_not_null().alias("has_prediction"),
                    (pl.col("classification_status") != "empty_text").alias("valid_text"),
                    ((pl.col("classification_status") == "ok")
                     & pl.col("topic_l1_id").is_not_null()).alias("classification_eligible"),
                    pl.when((pl.col("classification_status") == "flagged")
                            | pl.col("quality_flags").list.eval(
                                pl.element().str.starts_with("pii_")).list.any())
                      .then(pl.lit("flagged")).otherwise(pl.lit("ok"))
                      .alias("privacy_review_status"),
                    pl.col("classification_status").alias("data_quality_status"),
                ])
                .select([
                    "record_id", "message_id", "source_observation_id", "source_file_id",
                    "platform_raw", "platform_id", "platform_name",
                    "department_raw", "department_normalized", "department_id",
                    "city_code_source", "source_city_name", "city_code_official",
                    "province_name", "official_code_status",
                    "post_date", "reply_date", "reply_interval_days", "reply_status",
                    "quarter", "post_month", "post_year", "raw_category",
                    "quality_flags", "privacy_review_status",
                    "identity_key", "identity_key_type", "version_no", "dedupe_reason",
                    "has_prediction", "valid_text", "classification_eligible",
                    "classification_status", "data_quality_status",
                    "topic_l1_id", "topic_l2_id", "ctype_normalized",
                    "model_confidence", "taxonomy_version", "model_version",
                    "privacy_version", "classification_run_id",
                    "model_input_hash", "classification_input_hash", "classified_at",
                ]))
    facts.sink_parquet(FACTS, compression="zstd", engine="streaming", row_group_size=250000)

    scan = pl.scan_parquet(FACTS)
    rec = scan.select([
        pl.len().alias("rows"),
        pl.col("message_id").n_unique().alias("unique_message_ids"),
        pl.col("has_prediction").sum().alias("with_prediction"),
        (pl.col("has_prediction") == False).sum().alias("without_prediction"),
        pl.col("valid_text").sum().alias("valid_text"),
        pl.col("classification_eligible").sum().alias("classification_eligible"),
        pl.col("reply_date").is_not_null().sum().alias("with_reply_date"),
        pl.col("reply_interval_days").is_not_null().sum().alias("with_reply_interval"),
        pl.col("department_id").is_not_null().sum().alias("department_matched"),
        pl.col("platform_name").is_not_null().sum().alias("platform_matched"),
        pl.col("province_name").is_not_null().sum().alias("city_matched"),
        pl.col("post_date").is_not_null().sum().alias("with_post_date"),
        pl.col("quality_flags").list.len().gt(0).sum().alias("with_quality_flags"),
        (pl.col("data_quality_status") == "flagged").sum().alias("flag_status"),
        (pl.col("data_quality_status") == "empty_text").sum().alias("empty_text"),
    ]).collect(engine="streaming").to_dicts()[0]
    rec.update({
        "index_rows": 4582548,
        "observation_rows_baseline": 5306866,
        "classification_input_rows_baseline": 4582432,
        "valid_text_baseline": 4582418,
        "index_without_prediction_expected": 116,
        "empty_text_expected": 14,
        "source_index": INDEX,
        "source_predictions": "national_classification/predictions",
        "note": "left join on unique message_id; no text, no model guessing",
    })
    json.dump(rec, open(os.path.join(OUT, "GATE7_RECONCILIATION.json"), "w", encoding="utf-8"),
              ensure_ascii=False, indent=1)
    print(json.dumps(rec, ensure_ascii=False, indent=1))


if __name__ == "__main__":
    main()
