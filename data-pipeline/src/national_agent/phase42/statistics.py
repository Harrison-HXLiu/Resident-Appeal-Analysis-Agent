"""Pre-aggregated V3 statistics and map products.

Every denominator is explicit and stored next to the metric it belongs to. The
national total is never silently redistributed into known cities: unknown and
unverified geography stay in their own buckets.
"""
from __future__ import annotations

import json
import time
from pathlib import Path

import polars as pl

from .config import Phase42Config
from .dates import (
    INTERVAL_STATUS_LABELS,
    POST_STATUS_LABELS,
    REPLY_STATUS_LABELS,
)
from .departments import CATEGORY_LABELS, category_of
from .geo import UNKNOWN_CITY

REPORT_LEVELS = (
    "COMPLETE",
    "DESCRIPTIVE_ONLY",
    "INSUFFICIENT_SAMPLE",
    "NO_COMPARABLE_QUARTER",
    "CASE_UNAVAILABLE",
    "GEOGRAPHY_UNVERIFIED",
    "NO_DATA",
)


def _write(df: pl.DataFrame, path: Path) -> dict:
    path.parent.mkdir(parents=True, exist_ok=True)
    df.write_parquet(path, compression="zstd")
    return {"path": str(path), "rows": df.height, "columns": df.columns}


def build_statistics(cfg: Phase42Config, log=print) -> dict:
    started = time.time()
    facts_path = cfg.output_path("facts_v3")
    stats_dir = cfg.output_path("statistics_dir")
    map_dir = cfg.output_path("map_dir")
    stats_dir.mkdir(parents=True, exist_ok=True)
    map_dir.mkdir(parents=True, exist_ok=True)

    policy = cfg.section("policy")
    tiers = [float(t) for t in policy["confidence_tiers"]]
    ctype_hi = float(policy["ctype_high_confidence"])
    topic_low = float(policy["topic_low_confidence"])
    quality_cfg = cfg.section("quality")
    min_l2_support = int(quality_cfg.get("min_l2_national_support", 1000))

    lf_all = pl.scan_parquet(facts_path)
    lf = lf_all.filter(pl.col("statistics_eligible"))

    log("[stats] national overview ...")
    totals = lf.select(
        pl.len().alias("current_identity_rows"),
        pl.col("has_v3_topic").sum().alias("classification_input_rows"),
        (pl.col("v3_status") == "ok").sum().alias("topic_ok_rows"),
        (pl.col("v3_status") == "flagged").sum().alias("topic_flagged_rows"),
        (pl.col("v3_status") == "empty_text").sum().alias("topic_empty_text_rows"),
        (pl.col("v3_ctype_status") == "ok").sum().alias("ctype_ok_rows"),
        (pl.col("post_status") == 3).sum().alias("valid_post_date_rows"),
        (pl.col("reply_status") == 3).sum().alias("valid_reply_date_rows"),
        pl.col("reply_date").is_not_null().sum().alias("reply_date_present_rows"),
        pl.col("interval_valid_v3").sum().alias("valid_reply_interval_rows"),
        pl.col("interval_positive_only").sum().alias("positive_reply_interval_rows"),
        (pl.col("geo_status") == "reportable").sum().alias("reportable_geography_rows"),
        (pl.col("geo_status") == "unverified_attribution").sum().alias("unverified_geography_rows"),
        (pl.col("geo_status") == "unknown").sum().alias("unknown_geography_rows"),
        (pl.col("geo_status") == "unmapped_source_code").sum().alias("unmapped_geography_rows"),
        ((pl.col("geo_status") == "reportable") & pl.col("quarter_effective").is_null())
        .sum()
        .alias("reportable_no_valid_quarter_rows"),
        (
            (pl.col("geo_status") == "reportable")
            & pl.col("quarter_effective").is_not_null()
            & (pl.col("v3_status") != "ok")
        )
        .sum()
        .alias("reportable_dated_topic_not_ok_rows"),
        (
            (pl.col("geo_status") == "reportable")
            & pl.col("quarter_effective").is_not_null()
            & (pl.col("v3_status") == "ok")
        )
        .sum()
        .alias("map_scope_rows"),
        pl.col("reporting_city_id")
        .filter(pl.col("geo_status") == "reportable")
        .n_unique()
        .alias("distinct_reporting_city_ids"),
        pl.col("quarter_effective").drop_nulls().n_unique().alias("distinct_quarters"),
        pl.col("v3_topic_l1_id").drop_nulls().n_unique().alias("distinct_l1"),
        pl.col("v3_topic_l2_id").drop_nulls().n_unique().alias("distinct_l2"),
        pl.col("v3_predicted_type").drop_nulls().n_unique().alias("distinct_predicted_ctype"),
        pl.col("department_normalized").drop_nulls().n_unique().alias("distinct_departments"),
        pl.col("post_date_effective").min().alias("observed_start"),
        pl.col("post_date_effective").max().alias("observed_end"),
    ).collect()

    identity_totals = lf_all.select(
        pl.len().alias("identity_rows"),
        (~pl.col("statistics_eligible")).sum().alias("duplicate_ingestion_rows"),
        (pl.col("geo_status") == "reassigned_by_override").sum().alias("reassigned_by_override_rows"),
    ).collect().to_dicts()[0]

    overview = totals.to_dicts()[0]
    overview.update(identity_totals)
    overview["observed_start"] = None if overview["observed_start"] is None else str(overview["observed_start"])
    overview["observed_end"] = None if overview["observed_end"] is None else str(overview["observed_end"])
    overview["denominator_note"] = (
        "current_identity_rows 及以下统计均基于 statistics_eligible=true 的记录；"
        "identity_rows 为全部当前身份记录数（含重复入库行），两者差额为 duplicate_ingestion_rows。"
    )
    overview["release_id"] = cfg.release_id
    overview["statistics_version"] = cfg.statistics_version
    overview["taxonomy_version"] = cfg.taxonomy_version
    overview["generated_at_utc"] = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
    overview["denominators"] = {
        "current_identity_rows": "all current identities in the V3 fact table",
        "classification_input_rows": "identities present in the national classification input",
        "topic_ok_rows": "V3 topic status == ok",
        "ctype_ok_rows": "V3 ctype status == ok",
        "valid_post_date_rows": "post_status == 3 (not missing, not before min, not after cutoff)",
        "valid_reply_date_rows": "reply_status == 3 (not missing, not placeholder, not after cutoff)",
        "valid_reply_interval_rows": "interval_valid_v3 (both dates effective and interval within policy)",
        "reportable_geography_rows": "geo_status == reportable",
    }
    overview["unknown_geography_note"] = (
        "unknown and unverified geography are never redistributed into known cities"
    )
    overview["map_scope_note"] = (
        "地图累计口径 = geo_status=reportable 且 quarter_effective 非空且 v3_status=ok 的记录；"
        "全国统计可用量与该口径的差额可完全分解为 "
        "reportable_no_valid_quarter_rows + reportable_dated_topic_not_ok_rows + "
        "unknown_geography_rows + unverified_geography_rows + unmapped_geography_rows + "
        "reassigned_by_override_rows。"
    )
    overview["date_cutoff"] = policy["date_cutoff"]
    overview["date_cutoff_note"] = (
        "统计截止使用冻结的数据观察截止日期，不使用当前系统日期；"
        "observed_start/observed_end 为实际有效发帖日期范围。"
    )

    artifacts: list[dict] = []

    log("[stats] national topic distributions ...")
    l1 = (
        lf.filter(pl.col("v3_status") == "ok")
        .group_by("v3_topic_l1_id")
        .agg(
            pl.len().alias("messages"),
            pl.col("v3_l1_confidence").mean().alias("mean_l1_confidence"),
            (pl.col("v3_l1_confidence") < topic_low).sum().alias("low_confidence_rows"),
            (pl.col("v3_l1_confidence") >= tiers[0]).sum().alias("conf_ge_0_6_rows"),
            (pl.col("v3_l1_confidence") >= tiers[1]).sum().alias("conf_ge_0_8_rows"),
            (pl.col("v3_l1_confidence") >= tiers[2]).sum().alias("conf_ge_0_9_rows"),
        )
        .with_columns(pl.lit(overview["topic_ok_rows"]).alias("denominator"))
        .sort("messages", descending=True)
        .collect()
    )
    artifacts.append(_write(l1, stats_dir / "national_l1.parquet"))

    l2 = (
        lf.filter(pl.col("v3_status") == "ok")
        .group_by(["v3_topic_l1_id", "v3_topic_l2_id"])
        .agg(
            pl.len().alias("messages"),
            pl.col("v3_l2_confidence").mean().alias("mean_l2_confidence"),
            (pl.col("v3_l2_confidence") < topic_low).sum().alias("low_confidence_rows"),
        )
        .with_columns(pl.lit(overview["topic_ok_rows"]).alias("denominator"))
        .sort("messages", descending=True)
        .collect()
    )
    l2 = l2.with_columns(
        (pl.col("messages") < min_l2_support).alias("low_support"),
        pl.lit(min_l2_support).alias("low_support_threshold"),
    )
    artifacts.append(_write(l2, stats_dir / "national_l2.parquet"))

    log("[stats] ctype distributions ...")
    ctype = (
        lf.filter(pl.col("v3_ctype_status") == "ok")
        .group_by("v3_predicted_type")
        .agg(
            pl.len().alias("messages"),
            pl.col("v3_ctype_confidence").mean().alias("mean_confidence"),
            (pl.col("v3_ctype_confidence") >= ctype_hi).sum().alias("high_confidence_rows"),
        )
        .with_columns(pl.lit(overview["ctype_ok_rows"]).alias("denominator"))
        .sort("messages", descending=True)
        .collect()
    )
    artifacts.append(_write(ctype, stats_dir / "national_ctype_predicted.parquet"))

    observed = (
        lf.filter(pl.col("v3_ctype_status") == "ok")
        .group_by("v3_observed_type")
        .agg(pl.len().alias("messages"))
        .with_columns(pl.lit(overview["ctype_ok_rows"]).alias("denominator"))
        .sort("messages", descending=True)
        .collect()
    )
    artifacts.append(_write(observed, stats_dir / "national_ctype_observed.parquet"))

    log("[stats] geography aggregates ...")
    province = (
        lf.group_by(["reporting_province", "reporting_region", "reporting_macro_region", "geo_status"])
        .agg(
            pl.len().alias("messages"),
            (pl.col("v3_status") == "ok").sum().alias("topic_ok_rows"),
            (pl.col("v3_ctype_status") == "ok").sum().alias("ctype_ok_rows"),
            pl.col("interval_valid_v3").sum().alias("valid_reply_interval_rows"),
            (pl.col("post_status") == 3).sum().alias("valid_post_date_rows"),
        )
        .sort("messages", descending=True)
        .collect()
    )
    artifacts.append(_write(province, stats_dir / "province.parquet"))

    city = (
        lf.filter(pl.col("geo_status") == "reportable")
        .group_by(
            [
                "reporting_city_id",
                "reporting_city_name",
                "reporting_province",
                "reporting_region",
                "reporting_macro_region",
            ]
        )
        .agg(
            pl.len().alias("messages"),
            (pl.col("v3_status") == "ok").sum().alias("topic_ok_rows"),
            (pl.col("v3_ctype_status") == "ok").sum().alias("ctype_ok_rows"),
            pl.col("interval_valid_v3").sum().alias("valid_reply_interval_rows"),
            pl.col("reply_date").is_not_null().sum().alias("reply_date_present_rows"),
            (pl.col("post_status") == 3).sum().alias("valid_post_date_rows"),
            pl.col("quarter_effective").n_unique().alias("distinct_quarters"),
        )
        .sort("messages", descending=True)
        .collect()
    )
    artifacts.append(_write(city, stats_dir / "city.parquet"))

    log("[stats] city cumulative (temporal coverage aware) ...")
    cumulative = (
        lf.filter(pl.col("geo_status") == "reportable")
        .group_by(
            [
                "reporting_city_id",
                "reporting_city_name",
                "reporting_province",
                "reporting_region",
                "reporting_macro_region",
            ]
        )
        .agg(
            pl.len().alias("messages"),
            (pl.col("v3_status") == "ok").sum().alias("topic_ok_rows"),
            (pl.col("v3_ctype_status") == "ok").sum().alias("ctype_ok_rows"),
            (pl.col("post_status") == 3).sum().alias("valid_post_date_rows"),
            pl.col("reply_date").is_not_null().sum().alias("reply_date_present_rows"),
            pl.col("interval_valid_v3").sum().alias("valid_reply_interval_rows"),
            pl.col("quarter_effective").drop_nulls().n_unique().alias("distinct_quarters"),
            pl.col("post_date_effective").min().alias("observed_start"),
            pl.col("post_date_effective").max().alias("observed_end"),
        )
        .with_columns(
            pl.when(pl.col("valid_post_date_rows") == 0)
            .then(pl.lit("NO_VALID_POST_DATE"))
            .otherwise(pl.lit("HAS_VALID_POST_DATE"))
            .alias("temporal_status")
        )
        .sort("messages", descending=True)
        .collect()
    )
    artifacts.append(_write(cumulative, stats_dir / "city_cumulative.parquet"))

    log("[stats] city-quarter and city-month indexes ...")
    cq = (
        lf.filter((pl.col("geo_status") == "reportable") & pl.col("quarter_effective").is_not_null())
        .group_by(["reporting_city_id", "quarter_effective"])
        .agg(
            pl.len().alias("messages"),
            (pl.col("v3_status") == "ok").sum().alias("topic_ok_rows"),
            (pl.col("v3_ctype_status") == "ok").sum().alias("ctype_ok_rows"),
            pl.col("interval_valid_v3").sum().alias("valid_reply_interval_rows"),
            pl.col("reply_date").is_not_null().sum().alias("reply_date_present_rows"),
            (pl.col("reply_status") == 3).sum().alias("reply_date_effective_rows"),
            (pl.col("post_status") == 3).sum().alias("valid_post_date_rows"),
            pl.col("department_normalized").n_unique().alias("distinct_departments"),
            pl.col("post_date_effective").min().alias("observed_start"),
            pl.col("post_date_effective").max().alias("observed_end"),
            pl.col("post_date_effective").n_unique().alias("observed_days"),
            (pl.col("v3_l1_confidence") < topic_low).sum().alias("low_confidence_rows"),
            (pl.col("v3_l1_confidence") >= tiers[0]).sum().alias("conf_ge_0_6_rows"),
            (pl.col("v3_l1_confidence") >= tiers[1]).sum().alias("conf_ge_0_8_rows"),
            (pl.col("v3_l1_confidence") >= tiers[2]).sum().alias("conf_ge_0_9_rows"),
            (pl.col("privacy_review_status") == "flagged").sum().alias("privacy_flagged_rows"),
            (pl.col("data_quality_status") == "ok").sum().alias("data_quality_ok_rows"),
        )
        .sort(["reporting_city_id", "quarter_effective"])
        .collect()
    )
    artifacts.append(_write(cq, stats_dir / "city_quarter_index.parquet"))

    cq_dept = (
        lf.filter(
            (pl.col("geo_status") == "reportable")
            & pl.col("quarter_effective").is_not_null()
            & pl.col("department_normalized").is_not_null()
        )
        .group_by(["reporting_city_id", "quarter_effective", "department_normalized"])
        .agg(pl.len().alias("messages"))
        .collect()
    )
    cq_dept = cq_dept.with_columns(
        pl.col("department_normalized").map_elements(category_of, return_dtype=pl.Utf8).alias("category")
    )
    artifacts.append(_write(cq_dept, stats_dir / "city_quarter_department.parquet"))

    cm = (
        lf.filter(
            (pl.col("geo_status") == "reportable")
            & pl.col("post_month_effective").is_not_null()
            & pl.col("post_year_effective").is_not_null()
        )
        .group_by(["reporting_city_id", "post_year_effective", "post_month_effective"])
        .agg(
            pl.len().alias("messages"),
            (pl.col("v3_status") == "ok").sum().alias("topic_ok_rows"),
        )
        .sort(["reporting_city_id", "post_year_effective", "post_month_effective"])
        .collect()
    )
    artifacts.append(_write(cm, stats_dir / "city_month.parquet"))

    log("[stats] topic and ctype cross-tabs for maps ...")
    cql1 = (
        lf.filter(
            (pl.col("geo_status") == "reportable")
            & pl.col("quarter_effective").is_not_null()
            & (pl.col("v3_status") == "ok")
        )
        .group_by(["reporting_city_id", "quarter_effective", "v3_topic_l1_id"])
        .agg(pl.len().alias("messages"))
        .collect()
    )
    artifacts.append(_write(cql1, map_dir / "city_quarter_topic_l1.parquet"))

    cql2 = (
        lf.filter(
            (pl.col("geo_status") == "reportable")
            & pl.col("quarter_effective").is_not_null()
            & (pl.col("v3_status") == "ok")
        )
        .group_by(["reporting_city_id", "quarter_effective", "v3_topic_l1_id", "v3_topic_l2_id"])
        .agg(
            pl.len().alias("messages"),
            pl.col("v3_l2_confidence").mean().alias("mean_l2_confidence"),
            (pl.col("v3_l2_confidence") < topic_low).sum().alias("low_confidence_rows"),
        )
        .collect()
    )
    artifacts.append(_write(cql2, map_dir / "city_quarter_topic_l2.parquet"))

    cqctype = (
        lf.filter(
            (pl.col("geo_status") == "reportable")
            & pl.col("quarter_effective").is_not_null()
            & (pl.col("v3_ctype_status") == "ok")
        )
        .group_by(["reporting_city_id", "quarter_effective", "v3_predicted_type"])
        .agg(
            pl.len().alias("messages"),
            (pl.col("v3_ctype_confidence") >= ctype_hi).sum().alias("high_confidence_rows"),
        )
        .collect()
    )
    artifacts.append(_write(cqctype, map_dir / "city_quarter_ctype.parquet"))

    l1_ctype = (
        lf.filter(
            (pl.col("geo_status") == "reportable")
            & pl.col("quarter_effective").is_not_null()
            & (pl.col("v3_status") == "ok")
            & (pl.col("v3_ctype_status") == "ok")
        )
        .group_by(["reporting_city_id", "quarter_effective", "v3_topic_l1_id", "v3_predicted_type"])
        .agg(pl.len().alias("messages"))
        .collect()
    )
    artifacts.append(_write(l1_ctype, map_dir / "city_quarter_l1_ctype.parquet"))

    l2_ctype = (
        lf.filter(
            (pl.col("geo_status") == "reportable")
            & pl.col("quarter_effective").is_not_null()
            & (pl.col("v3_status") == "ok")
            & (pl.col("v3_ctype_status") == "ok")
        )
        .group_by(["reporting_city_id", "quarter_effective", "v3_topic_l2_id", "v3_predicted_type"])
        .agg(pl.len().alias("messages"))
        .collect()
    )
    artifacts.append(_write(l2_ctype, map_dir / "city_quarter_l2_ctype.parquet"))

    log("[stats] V2 comparison and high-confidence sensitivity tables ...")
    cql2_v2 = (
        lf.filter(
            (pl.col("geo_status") == "reportable")
            & pl.col("quarter_effective").is_not_null()
            & pl.col("has_v2_prediction")
            & pl.col("v2_topic_l2_id").is_not_null()
        )
        .group_by(["reporting_city_id", "quarter_effective", "v2_topic_l2_id"])
        .agg(pl.len().alias("messages"))
        .collect()
    )
    artifacts.append(_write(cql2_v2, stats_dir / "city_quarter_topic_l2_v2.parquet"))

    cql2_hc = (
        lf.filter(
            (pl.col("geo_status") == "reportable")
            & pl.col("quarter_effective").is_not_null()
            & (pl.col("v3_status") == "ok")
            & (pl.col("v3_l2_confidence") >= tiers[1])
        )
        .group_by(["reporting_city_id", "quarter_effective", "v3_topic_l1_id", "v3_topic_l2_id"])
        .agg(pl.len().alias("messages"))
        .collect()
    )
    artifacts.append(_write(cql2_hc, stats_dir / "city_quarter_topic_l2_high_conf.parquet"))

    log("[stats] departments ...")
    dept = (
        lf.filter(pl.col("department_normalized").is_not_null())
        .group_by("department_normalized")
        .agg(
            pl.len().alias("messages"),
            pl.col("reporting_city_id").n_unique().alias("distinct_cities"),
        )
        .sort("messages", descending=True)
        .collect()
    )
    dept = dept.with_columns(
        pl.col("department_normalized").map_elements(category_of, return_dtype=pl.Utf8).alias("category")
    ).with_columns(
        pl.col("category").replace_strict(CATEGORY_LABELS, default="其他").alias("category_label")
    )
    artifacts.append(_write(dept, stats_dir / "department_national.parquet"))

    dept_city = (
        lf.filter((pl.col("geo_status") == "reportable") & pl.col("department_normalized").is_not_null())
        .group_by(["reporting_city_id", "department_normalized"])
        .agg(pl.len().alias("messages"))
        .collect()
    )
    dept_city = dept_city.with_columns(
        pl.col("department_normalized").map_elements(category_of, return_dtype=pl.Utf8).alias("category")
    )
    artifacts.append(_write(dept_city, stats_dir / "department_by_city.parquet"))

    log("[stats] reply coverage and interval ...")
    coverage = (
        lf.group_by("geo_status")
        .agg(
            pl.len().alias("messages"),
            pl.col("reply_date").is_not_null().sum().alias("reply_date_present_rows"),
            (pl.col("reply_status") == 3).sum().alias("reply_date_effective_rows"),
            pl.col("interval_valid_v3").sum().alias("valid_interval_rows"),
        )
        .collect()
    )
    artifacts.append(_write(coverage, stats_dir / "reply_coverage.parquet"))

    interval_national = (
        lf.filter(pl.col("interval_valid_v3"))
        .select(
            pl.len().alias("n"),
            pl.col("reply_interval_days_v3").mean().alias("mean_days"),
            pl.col("reply_interval_days_v3").median().alias("median_days"),
            pl.col("reply_interval_days_v3").quantile(0.25).alias("p25_days"),
            pl.col("reply_interval_days_v3").quantile(0.75).alias("p75_days"),
            pl.col("reply_interval_days_v3").quantile(0.90).alias("p90_days"),
            (pl.col("reply_interval_days_v3") == 0).sum().alias("zero_day_rows"),
        )
        .collect()
    )
    interval_positive = (
        lf.filter(pl.col("interval_positive_only"))
        .select(
            pl.len().alias("n"),
            pl.col("reply_interval_days").mean().alias("mean_days"),
            pl.col("reply_interval_days").median().alias("median_days"),
            pl.col("reply_interval_days").quantile(0.25).alias("p25_days"),
            pl.col("reply_interval_days").quantile(0.75).alias("p75_days"),
            pl.col("reply_interval_days").quantile(0.90).alias("p90_days"),
        )
        .collect()
    )
    interval_by_city = (
        lf.filter((pl.col("geo_status") == "reportable") & pl.col("interval_valid_v3"))
        .group_by("reporting_city_id")
        .agg(
            pl.len().alias("n"),
            pl.col("reply_interval_days_v3").mean().alias("mean_days"),
            pl.col("reply_interval_days_v3").median().alias("median_days"),
            (pl.col("reply_interval_days_v3") == 0).sum().alias("zero_day_rows"),
        )
        .collect()
    )
    artifacts.append(_write(interval_by_city, stats_dir / "reply_interval_by_city.parquet"))

    interval_by_l1 = (
        lf.filter((pl.col("v3_status") == "ok") & pl.col("interval_valid_v3"))
        .group_by("v3_topic_l1_id")
        .agg(
            pl.len().alias("n"),
            pl.col("reply_interval_days_v3").mean().alias("mean_days"),
            pl.col("reply_interval_days_v3").median().alias("median_days"),
            (pl.col("reply_interval_days_v3") == 0).sum().alias("zero_day_rows"),
        )
        .sort("n", descending=True)
        .collect()
    )
    artifacts.append(_write(interval_by_l1, stats_dir / "reply_interval_by_l1.parquet"))

    log("[stats] quality and coverage ...")
    quality = (
        lf.group_by(["data_quality_status", "classification_status", "privacy_review_status"])
        .agg(pl.len().alias("messages"))
        .sort("messages", descending=True)
        .collect()
    )
    artifacts.append(_write(quality, stats_dir / "data_quality.parquet"))

    topic_cov = (
        lf.group_by("v3_status")
        .agg(
            pl.len().alias("messages"),
            pl.col("v3_l1_confidence").mean().alias("mean_l1_confidence"),
            (pl.col("v3_l1_confidence") < topic_low).sum().alias("low_confidence_rows"),
        )
        .collect()
    )
    artifacts.append(_write(topic_cov, stats_dir / "topic_coverage.parquet"))

    time_cov = (
        lf.filter(pl.col("post_year_effective").is_not_null())
        .group_by(["post_year_effective", "post_month_effective"])
        .agg(
            pl.len().alias("messages"),
            (pl.col("v3_status") == "ok").sum().alias("topic_ok_rows"),
            (pl.col("geo_status") == "reportable").sum().alias("reportable_geography_rows"),
        )
        .sort(["post_year_effective", "post_month_effective"])
        .collect()
    )
    artifacts.append(_write(time_cov, stats_dir / "time_coverage.parquet"))

    date_status = (
        lf.group_by(["post_status", "reply_status", "interval_status"])
        .agg(pl.len().alias("messages"))
        .collect()
    )
    date_status = date_status.with_columns(
        pl.col("post_status").replace_strict(POST_STATUS_LABELS, default="unknown").alias("post_status_label"),
        pl.col("reply_status").replace_strict(REPLY_STATUS_LABELS, default="unknown").alias("reply_status_label"),
        pl.col("interval_status")
        .replace_strict(INTERVAL_STATUS_LABELS, default="unknown")
        .alias("interval_status_label"),
    )
    artifacts.append(_write(date_status, stats_dir / "date_status.parquet"))

    log("[stats] map index ...")
    map_city = (
        lf.filter(pl.col("geo_status") == "reportable")
        .group_by(
            [
                "reporting_city_id",
                "reporting_city_name",
                "reporting_province",
                "reporting_region",
                "reporting_macro_region",
            ]
        )
        .agg(
            pl.len().alias("messages"),
            (pl.col("v3_status") == "ok").sum().alias("topic_ok_rows"),
            (pl.col("v3_ctype_status") == "ok").sum().alias("ctype_ok_rows"),
            pl.col("interval_valid_v3").sum().alias("valid_reply_interval_rows"),
            pl.col("quarter_effective").n_unique().alias("distinct_quarters"),
            pl.col("post_year_effective").n_unique().alias("distinct_years"),
        )
        .sort("messages", descending=True)
        .collect()
    )
    artifacts.append(_write(map_city, map_dir / "map_city_index.parquet"))

    map_overview = {
        "release_id": cfg.release_id,
        "statistics_version": cfg.statistics_version,
        "generated_at_utc": overview["generated_at_utc"],
        "current_identity_rows": overview["current_identity_rows"],
        "reportable_geography_rows": overview["reportable_geography_rows"],
        "unknown_geography_rows": overview["unknown_geography_rows"],
        "unverified_geography_rows": overview["unverified_geography_rows"],
        "reporting_cities": overview["distinct_reporting_city_ids"],
        "unknown_city_bucket": UNKNOWN_CITY,
        "note": "unknown geography is reported separately and never merged into a city",
    }
    (map_dir / "map_overview.json").write_text(
        json.dumps(map_overview, ensure_ascii=False, indent=2), encoding="utf-8"
    )
    artifacts.append({"path": str(map_dir / "map_overview.json"), "rows": 1})

    (stats_dir / "national_overview.json").write_text(
        json.dumps(overview, ensure_ascii=False, indent=2), encoding="utf-8"
    )
    artifacts.append({"path": str(stats_dir / "national_overview.json"), "rows": 1})

    interval_summary = {
        "metric_name": str(policy.get("reply_interval_metric_name", "公开回复日期间隔")),
        "definition": str(policy.get("reply_interval_definition", "calendar days between the post date and the reply date; not an administrative completion time")),
        "zero_day_policy": "same-day reply counts as 0 calendar days apart and is included by default",
        "valid_interval_rows": int(interval_national["n"][0]),
        "valid_interval_stats": interval_national.to_dicts()[0],
        "positive_only_rows": int(interval_positive["n"][0]),
        "positive_only_stats": interval_positive.to_dicts()[0],
    }
    (stats_dir / "reply_interval_summary.json").write_text(
        json.dumps(interval_summary, ensure_ascii=False, indent=2), encoding="utf-8"
    )
    artifacts.append({"path": str(stats_dir / "reply_interval_summary.json"), "rows": 1})

    return {
        "gate": "B4",
        "generated_at_utc": overview["generated_at_utc"],
        "elapsed_seconds": round(time.time() - started, 1),
        "facts_path": str(facts_path),
        "overview": overview,
        "artifacts": artifacts,
    }
