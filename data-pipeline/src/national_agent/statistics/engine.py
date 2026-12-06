"""Deterministic Phase 3 statistics over masked RC2 overlay facts.

The engine never reads raw source data and never calls a model. It emits only
aggregates, preserves unknown states, and declares unavailable metrics instead
of treating missing data as zero.
"""
from __future__ import annotations

import json
from dataclasses import asdict, dataclass
from datetime import date, datetime, timezone
from pathlib import Path
from typing import Any, Iterable, Mapping, Sequence

import polars as pl

STATISTICS_ENGINE_VERSION = "phase3-statistics-engine-1.0.0"
FACT_SCHEMA_VERSION = "phase3-statistics-facts-1.0.0"
DEDUPE_VERSION = "current-message-identity-s1"
TAXONOMY_VERSION_PENDING = "phase3-candidate-1.0.0"
PROVINCE_MAPPING_VERSION = "province-prefix-gb2260-candidate-1.0.0"
DEFAULT_MIN_CELL = 50
OBSERVATION_CUTOFF = "2026-12-01"
UNKNOWN_QUARTER = "unknown_quarter"

PROVINCE_BY_PREFIX: dict[str, str] = {
    "11": "北京市", "12": "天津市", "13": "河北省", "14": "山西省", "15": "内蒙古自治区",
    "21": "辽宁省", "22": "吉林省", "23": "黑龙江省",
    "31": "上海市", "32": "江苏省", "33": "浙江省", "34": "安徽省", "35": "福建省",
    "36": "江西省", "37": "山东省",
    "41": "河南省", "42": "湖北省", "43": "湖南省", "44": "广东省", "45": "广西壮族自治区",
    "46": "海南省",
    "50": "重庆市", "51": "四川省", "52": "贵州省", "53": "云南省", "54": "西藏自治区",
    "61": "陕西省", "62": "甘肃省", "63": "青海省", "64": "宁夏回族自治区", "65": "新疆维吾尔自治区",
    "71": "台湾省", "81": "香港特别行政区", "82": "澳门特别行政区",
}
UNKNOWN_PROVINCE = "UNKNOWN_PROVINCE"
UNKNOWN_CITY = "unknown"


@dataclass(frozen=True)
class MetricDefinition:
    metric_id: str
    metric_name: str
    definition: str
    numerator: str
    denominator: str
    eligibility: str
    grouping: str
    exclusions: str
    coverage_status: str
    dedupe_version: str
    taxonomy_version: str
    statistics_version: str
    approval_status: str = "candidate_pending_approval"


def metric_registry() -> list[MetricDefinition]:
    base = dict(
        dedupe_version=DEDUPE_VERSION, taxonomy_version=TAXONOMY_VERSION_PENDING,
        statistics_version=STATISTICS_ENGINE_VERSION, approval_status="candidate_pending_approval",
    )
    rows = [
        ("original_observations", "原始观察量", "RC2 overlay 行数；不可直接作为独立留言量", "overlay rows", "not applicable", "overlay row exists", "national", "none; historical duplicates not separable in RC2", "UNAVAILABLE_NOT_SEPARABLE_IN_RC2"),
        ("current_message_identities", "当前留言身份量", "按 message_id 去重后的当前身份数", "distinct message_id", "distinct message_id", "message_id non-empty", "national/province/city/year/quarter/month/ctype", "empty message_id", "AVAILABLE"),
        ("valid_text_messages", "有效文本量", "标题或正文脱敏文本非空的留言数", "masked title/content non-empty", "current message identities", "masked text non-empty", "national/city", "empty masked text", "AVAILABLE"),
        ("valid_dated_messages", "有效日期量", "post_date 可解析为合法日期的留言数；未来日期保留并单独标记", "non-null parsed post_date", "current message identities", "post_date parses", "national/city", "invalid or missing date", "AVAILABLE"),
        ("future_dated_messages", "观测截止后日期量", f"post_date 晚于观测截止日 {OBSERVATION_CUTOFF} 的留言数", "post_date > observation cutoff", "current message identities", "post_date parses", "national/city/quarter", "future date excluded from current-period interpretation", "AVAILABLE_WITH_QUALITY_FLAG"),
        ("valid_source_city_messages", "有效城市归属量", "city_code 非空且非 unknown 的留言数", "city_code valid", "current message identities", "city_code present", "national/province/city", "missing/unknown city code", "AVAILABLE"),
        ("reply_information_coverage", "回复信息覆盖率", "reply_masked 非空的留言占当前身份比例", "reply_masked non-empty", "current message identities", "reply field present", "national/city/quarter", "missing reply field", "AVAILABLE"),
        ("reply_interval_mean_median", "回复间隔均值/中位数/分位数", "需要留言日期与回复日期", "reply date - post date", "messages with both dates", "both dates present", "national/city", "reply date absent in RC2", "UNAVAILABLE_MISSING_FIELD"),
        ("classified_messages", "已分类量", "具备弱标签或人工批准分类结果的留言数", "classification result exists", "current message identities", "classification result joined", "national/city/quarter/taxonomy", "no result or unclassified", "NOT_RUN_NO_APPROVED_CLASSIFICATION"),
        ("unclassified_messages", "未分类/拒识量", "分类结果为 unclassified 的留言数", "unclassified results", "messages with classification attempt", "classification attempted", "national/city", "not attempted", "NOT_RUN_NO_APPROVED_CLASSIFICATION"),
        ("topic_distribution_l1_l2", "一级/二级主题分布", "仅批准分类结果可发布", "topic count", "classified messages", "approved classification", "national/province/city/quarter", "weak or unapproved labels excluded from formal output", "PENDING_APPROVAL"),
        ("city_top_issues", "城市十大问题", "按城市统计主题排名，仅批准结果", "topic count", "classified messages", "approved classification and sufficient sample", "city/quarter", "low sample or unapproved taxonomy", "PENDING_APPROVAL"),
        ("platform_metrics", "来源平台统计", "按来源平台分组", "message count by platform", "current message identities", "platform field present", "national/city", "platform absent in RC2 overlay", "UNAVAILABLE_MISSING_FIELD"),
        ("department_metrics", "部门统计", "按承办部门分组", "message count by department", "current message identities", "department field present", "national/city", "department absent in RC2 overlay", "UNAVAILABLE_MISSING_FIELD"),
        ("ctype_distribution", "诉求类型分布", "ctype_raw 类型计数", "ctype_raw count", "current message identities", "ctype_raw present", "national/city", "missing ctype", "AVAILABLE"),
        ("d2_scenario_counts", "D2候选归并情景数量", "S1 当前身份；S2/S3 需审批后的归并映射", "scenario count", "current message identities", "approved dedupe mapping", "national", "S2/S3 mapping not approved", "S1_AVAILABLE_S2_S3_NOT_APPROVED"),
        ("city_quarter_comparability", "城市季度可比性", "按样本量与覆盖状态标注可比性", "messages in cell", "cell message count", "known city and quarter", "city/quarter", "unknown time/city or low sample", "AVAILABLE"),
        ("national_city_reconciliation", "全国与城市汇总对账", "全国计数应等于城市分组计数之和（含 unknown）", "sum city counts", "national count", "same snapshot", "national/city", "version mixing", "AVAILABLE"),
    ]
    return [MetricDefinition(metric_id=row[0], metric_name=row[1], definition=row[2], numerator=row[3], denominator=row[4], eligibility=row[5], grouping=row[6], exclusions=row[7], coverage_status=row[8], **base) for row in rows]


OVERLAY_COLUMNS = ("message_id", "city_code", "post_date", "ctype_raw", "privacy_status", "classification_status")


def _city_expr() -> pl.Expr:
    cleaned = pl.col("city_code").cast(pl.Utf8).fill_null("").str.strip_chars()
    return pl.when(cleaned.str.len_chars() == 6).then(cleaned).otherwise(pl.lit(UNKNOWN_CITY)).alias("city_key")


def normalize_facts(frame: pl.DataFrame) -> pl.DataFrame:
    text = pl.col("post_date").cast(pl.Utf8).str.slice(0, 10)
    parsed = text.str.to_date(format="%Y-%m-%d", strict=False)
    frame = frame.with_columns(parsed.alias("post_date_parsed"))
    frame = frame.with_columns(_city_expr())
    frame = frame.with_columns([
        pl.col("city_key").str.slice(0, 2).replace_strict(PROVINCE_BY_PREFIX, default=UNKNOWN_PROVINCE).alias("province_name"),
        pl.col("post_date_parsed").dt.year().alias("year"),
        pl.col("post_date_parsed").dt.quarter().alias("quarter_number"),
        pl.col("post_date_parsed").dt.month().alias("month"),
    ])
    frame = frame.with_columns([
        pl.when(pl.col("year").is_not_null() & pl.col("quarter_number").is_not_null())
        .then(pl.col("year").cast(pl.Utf8) + pl.lit("-Q") + pl.col("quarter_number").cast(pl.Utf8))
        .otherwise(pl.lit("unknown_quarter")).alias("quarter"),
        pl.when(pl.col("year").is_not_null() & pl.col("month").is_not_null())
        .then(pl.col("year").cast(pl.Utf8) + pl.lit("-") + pl.col("month").cast(pl.Utf8).str.zfill(2))
        .otherwise(pl.lit("unknown_month")).alias("month_key"),
        pl.when(pl.col("year").is_not_null()).then(pl.col("year").cast(pl.Utf8)).otherwise(pl.lit("unknown_year")).alias("year_key"),
    ])
    return frame


def _count_table(frame: pl.DataFrame, by: str, total: int, dimension: str) -> pl.DataFrame:
    grouped = frame.group_by(by).agg(pl.len().alias("message_count")).sort(["message_count", by], descending=[True, False])
    return grouped.with_columns([
        pl.lit(total).alias("denominator"),
        (pl.col("message_count") / total if total else pl.lit(0.0)).round(9).alias("share"),
        pl.lit(dimension).alias("dimension"),
        pl.lit("current_message_identities").alias("share_denominator"),
        pl.lit(DEDUPE_VERSION).alias("dedupe_version"),
    ])


def _quarter_start(value: str) -> date | None:
    try:
        year, quarter = value.split("-Q")
        month = 3 * (int(quarter) - 1) + 1
        return date(int(year), month, 1)
    except (ValueError, TypeError):
        return None


def _quarter_temporal_status(value: str, cutoff: date) -> str:
    start = _quarter_start(value)
    if start is None:
        return "UNKNOWN_QUARTER"
    return "AFTER_OBSERVATION_CUTOFF_INVALID_CURRENT" if start > cutoff else "WITHIN_CUTOFF"


def city_quarter_comparability(frame: pl.DataFrame, min_cell: int = DEFAULT_MIN_CELL) -> pl.DataFrame:
    city_counts = frame.select(["city_key", "quarter"]).group_by(["city_key", "quarter"]).agg(pl.len().alias("message_count"))
    cities = city_counts.select("city_key").unique().sort("city_key")
    known_quarters = [value for value in frame.get_column("quarter").unique().to_list() if value != "unknown_quarter"]
    quarters = sorted(known_quarters)
    if not quarters:
        return city_counts.with_columns(pl.lit("NO_DATA").alias("comparability_status")).head(0)
    from itertools import product

    grid = pl.DataFrame({"city_key": [pair[0] for pair in product(cities.get_column("city_key").to_list(), quarters)],
                         "quarter": [pair[1] for pair in product(cities.get_column("city_key").to_list(), quarters)]})
    merged = grid.join(city_counts, on=["city_key", "quarter"], how="left").with_columns(pl.col("message_count").fill_null(0))
    cutoff = date.fromisoformat(OBSERVATION_CUTOFF)
    merged = merged.with_columns(
        pl.col("quarter").map_elements(lambda value: _quarter_temporal_status(value, cutoff), return_dtype=pl.Utf8).alias("temporal_status")
    )
    merged = merged.with_columns([
        pl.when(pl.col("message_count") == 0).then(pl.lit("NO_DATA"))
        .when(pl.col("message_count") < min_cell).then(pl.lit("INSUFFICIENT_SAMPLE"))
        .otherwise(pl.lit("READY_FOR_DESCRIPTIVE_ANALYSIS")).alias("comparability_status"),
        pl.when(pl.col("message_count") < min_cell).then(pl.lit("NOT_RANKABLE"))
        .otherwise(pl.lit("DESCRIPTIVE_ONLY_NOT_POPULATION_REPRESENTATIVE")).alias("ranking_status"),
        pl.lit(min_cell).alias("min_cell_threshold_candidate"),
    ])
    return merged.sort(["city_key", "quarter"])


def _unknown_counts(frame: pl.DataFrame) -> dict[str, int]:
    return {
        "unknown_city_messages": int(frame.filter(pl.col("city_key") == UNKNOWN_CITY).height),
        "unknown_province_messages": int(frame.filter(pl.col("province_name") == UNKNOWN_PROVINCE).height),
        "unknown_date_messages": int(frame.filter(pl.col("post_date_parsed").is_null()).height),
        "unknown_quarter_messages": int(frame.filter(pl.col("quarter") == "unknown_quarter").height),
        "empty_ctype_messages": int(frame.filter(
            pl.col("ctype_raw").is_null() | (pl.col("ctype_raw").cast(pl.Utf8).str.strip_chars().str.len_chars() == 0)
        ).height),
    }


def _identity_expr() -> pl.Expr:
    return (
        pl.col("message_id").is_not_null()
        & (pl.col("message_id").cast(pl.Utf8).str.strip_chars().str.len_chars() > 0)
    )


def compute_statistics(
    frame: pl.DataFrame,
    *,
    min_cell: int = DEFAULT_MIN_CELL,
    text_valid_count: int | None = None,
    reply_count: int | None = None,
) -> dict[str, Any]:
    if frame.height == 0:
        raise ValueError("no rows to aggregate")
    raw_total = frame.height
    empty_message_id_rows = int(frame.filter(~_identity_expr()).height)
    frame = frame.filter(_identity_expr()).unique(subset=["message_id"], keep="first", maintain_order=True)
    if frame.height == 0:
        raise ValueError("no rows with a non-empty message_id to aggregate")
    total = frame.height
    distinct = total
    tables = {
        "province_counts": _count_table(frame, "province_name", total, "province"),
        "city_counts": _count_table(frame, "city_key", total, "city"),
        "year_counts": _count_table(frame, "year_key", total, "year"),
        "quarter_counts": _count_table(frame, "quarter", total, "quarter"),
        "month_counts": _count_table(frame, "month_key", total, "month"),
        "ctype_counts": _count_table(frame.filter(pl.col("ctype_raw").is_not_null()), "ctype_raw", total, "ctype"),
        "classification_status_counts": _count_table(frame, "classification_status", total, "classification_status"),
        "privacy_status_counts": _count_table(frame, "privacy_status", total, "privacy_status"),
    }
    quarter_table = tables["quarter_counts"]
    ordered = quarter_table.filter(pl.col("quarter") != UNKNOWN_QUARTER).sort("quarter")
    ordered = ordered.with_columns([
        pl.col("message_count").cast(pl.Int64),
        pl.col("message_count").cast(pl.Int64).shift(1).alias("previous_quarter_messages"),
        (pl.col("message_count").cast(pl.Int64) - pl.col("message_count").cast(pl.Int64).shift(1)).alias("delta_messages"),
    ]).with_columns(
        pl.when(pl.col("previous_quarter_messages").is_null() | (pl.col("previous_quarter_messages") == 0))
        .then(pl.lit(None, dtype=pl.Float64))
        .otherwise((pl.col("delta_messages") / pl.col("previous_quarter_messages")).round(9)).alias("delta_pct"),
        pl.when(pl.col("previous_quarter_messages").is_null() | (pl.col("previous_quarter_messages") < min_cell))
        .then(pl.lit("INSUFFICIENT_BASE_NOT_REPORTABLE"))
        .otherwise(pl.lit("REPORTABLE_DESCRIPTIVE_CHANGE")).alias("change_status"),
    )
    cutoff = date.fromisoformat(OBSERVATION_CUTOFF)
    ordered = ordered.with_columns(
        pl.col("quarter").map_elements(lambda value: _quarter_temporal_status(value, cutoff), return_dtype=pl.Utf8).alias("temporal_status")
    )
    tables["quarter_change"] = ordered
    tables["year_counts"] = tables["year_counts"].sort("year_key")
    tables["quarter_counts"] = tables["quarter_counts"].sort("quarter")
    tables["month_counts"] = tables["month_counts"].sort("month_key")
    comparability = city_quarter_comparability(frame, min_cell=min_cell)
    tables["city_quarter_comparability"] = comparability
    table_city_quarter = frame.group_by(["city_key", "quarter"]).agg(pl.len().alias("message_count")).sort(["city_key", "quarter"])
    tables["city_quarter_counts"] = table_city_quarter
    quality = _unknown_counts(frame)
    future_date_messages = int(frame.filter(pl.col("post_date_parsed") > cutoff).height)
    quality.update({
        "distinct_message_ids": distinct,
        "duplicate_message_rows": raw_total - total,
        "message_id_unique": raw_total == total,
        "total_rows": raw_total,
        "current_identity_rows": total,
        "future_date_messages": future_date_messages,
        "observation_cutoff": OBSERVATION_CUTOFF,
        "empty_message_id_rows": empty_message_id_rows,
    })
    national = {
        "current_message_identities": total,
        "distinct_message_ids": distinct,
        "message_id_unique": raw_total == total,
        "valid_text_messages": int(text_valid_count) if text_valid_count is not None else None,
        "valid_dated_messages": int(frame.filter(pl.col("post_date_parsed").is_not_null()).height),
        "future_date_messages": quality["future_date_messages"],
        "within_cutoff_dated_messages": int(frame.filter(
            pl.col("post_date_parsed").is_not_null() & (pl.col("post_date_parsed") <= cutoff)
        ).height),
        "observation_cutoff": OBSERVATION_CUTOFF,
        "valid_source_city_messages": int(frame.filter(pl.col("city_key") != UNKNOWN_CITY).height),
        "reply_information_messages": int(reply_count) if reply_count is not None else None,
        "reply_information_coverage": round(int(reply_count) / total, 9) if reply_count is not None and total else None,
        "classified_messages": int(frame.filter(
            pl.col("classification_status").is_not_null()
            & ~pl.col("classification_status").is_in(["not_run", "unclassified"])
        ).height),
        "classification_status_source": "overlay field only; no approved semantic results",
        "city_count": int(frame.get_column("city_key").n_unique()),
        "province_count": int(frame.filter(pl.col("province_name") != UNKNOWN_PROVINCE).get_column("province_name").n_unique()),
        "earliest_post_date": str(frame.get_column("post_date_parsed").min()) if frame.get_column("post_date_parsed").min() is not None else None,
        "latest_post_date": str(frame.get_column("post_date_parsed").max()) if frame.get_column("post_date_parsed").max() is not None else None,
        "statistics_engine_version": STATISTICS_ENGINE_VERSION,
        "dedupe_version": DEDUPE_VERSION,
        "taxonomy_version": TAXONOMY_VERSION_PENDING,
        "status": "PILOT_NON_SEMANTIC_DESCRIPTIVE_ONLY",
        "formal_publication_authorized": False,
    }
    province_sum = int(tables["province_counts"].get_column("message_count").sum())
    city_sum = int(tables["city_counts"].get_column("message_count").sum())
    year_sum = int(tables["year_counts"].get_column("message_count").sum())
    quarter_sum = int(quarter_table.get_column("message_count").sum())
    month_sum = int(tables["month_counts"].get_column("message_count").sum())
    validation = {
        "national_total": total,
        "province_sum": province_sum,
        "city_sum": city_sum,
        "year_sum": year_sum,
        "quarter_sum": quarter_sum,
        "month_sum": month_sum,
        "province_reconciles": province_sum == total,
        "city_reconciles": city_sum == total,
        "year_reconciles": year_sum == total,
        "quarter_reconciles": quarter_sum == total,
        "month_reconciles": month_sum == total,
        "message_id_unique": raw_total == total,
    }
    unavailable = {
        "original_observations": "UNAVAILABLE_NOT_SEPARABLE_IN_RC2",
        "reply_interval": "UNAVAILABLE_MISSING_REPLY_DATE",
        "platform": "UNAVAILABLE_MISSING_PLATFORM_FIELD",
        "department": "UNAVAILABLE_MISSING_DEPARTMENT_FIELD",
        "d2_scenarios": {"S1": "AVAILABLE_CURRENT_IDENTITY", "S2": "NOT_APPROVED", "S3": "NOT_APPROVED"},
        "semantic_topics": "PENDING_APPROVAL_NO_APPROVED_CLASSIFICATION",
    }
    return {
        "national": national,
        "quality": quality,
        "validation": validation,
        "unavailable_metrics": unavailable,
        "tables": tables,
    }


def _write_csv(frame: pl.DataFrame, path: Path) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    frame.write_csv(path)


def run_statistics(
    overlay_dir: str | Path,
    output_dir: str | Path,
    *,
    min_cell: int = DEFAULT_MIN_CELL,
    sample_cities: Sequence[str] = (),
) -> dict[str, Any]:
    overlay = Path(overlay_dir)
    output = Path(output_dir)
    output.mkdir(parents=True, exist_ok=True)
    pattern = str(overlay / "**" / "*.parquet")
    facts = (
        pl.scan_parquet(pattern)
        .select(list(OVERLAY_COLUMNS))
        .collect(engine="streaming")
    )
    if facts.height == 0:
        raise ValueError("overlay scan returned no rows")
    frame = normalize_facts(facts)
    text_frame = (
        pl.scan_parquet(pattern)
        .select([
            pl.col("message_id").cast(pl.Utf8).alias("message_id"),
            (
                (pl.col("title_masked").cast(pl.Utf8).fill_null("").str.strip_chars().str.len_chars() > 0)
                | (pl.col("content_masked").cast(pl.Utf8).fill_null("").str.strip_chars().str.len_chars() > 0)
            ).alias("has_text"),
            (pl.col("reply_masked").cast(pl.Utf8).fill_null("").str.strip_chars().str.len_chars() > 0).alias("has_reply"),
        ])
        .filter(pl.col("message_id").is_not_null() & (pl.col("message_id").str.strip_chars().str.len_chars() > 0))
        .group_by("message_id")
        .agg([pl.col("has_text").max().alias("has_text"), pl.col("has_reply").max().alias("has_reply")])
        .select([pl.col("has_text").sum().alias("text_count"), pl.col("has_reply").sum().alias("reply_count")])
        .collect(engine="streaming")
    )
    text_count = int(text_frame["text_count"][0])
    reply_count = int(text_frame["reply_count"][0])
    result = compute_statistics(frame, min_cell=min_cell, text_valid_count=text_count, reply_count=reply_count)
    output.mkdir(parents=True, exist_ok=True)
    for name in ("province_counts", "city_counts", "year_counts", "quarter_counts", "month_counts", "ctype_counts",
                 "classification_status_counts", "privacy_status_counts", "quarter_change",
                 "city_quarter_counts", "city_quarter_comparability"):
        _write_csv(result["tables"][name], output / f"{name}.csv")
    registry = pl.DataFrame([asdict(item) for item in metric_registry()])
    _write_csv(registry, output / "STATS_METRIC_REGISTRY.csv")
    national = {
        **result["national"],
        "quality": result["quality"],
        "validation": result["validation"],
        "unavailable_metrics": result["unavailable_metrics"],
        "province_mapping_version": PROVINCE_MAPPING_VERSION,
        "province_mapping_status": "candidate_pending_approval",
        "generated_at": datetime.now(timezone.utc).isoformat(),
        "overlay_path": str(overlay.resolve()),
    }
    (output / "national_summary.json").write_text(json.dumps(national, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    (output / "reply_metrics.json").write_text(json.dumps({
        "reply_information_messages": reply_count,
        "reply_information_coverage": round(reply_count / result["national"]["current_message_identities"], 9),
        "reply_interval": result["unavailable_metrics"]["reply_interval"],
        "note": "公开回复不等于实际办结；回复间隔不等于完整行政处理时长。",
    }, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    (output / "platform_metrics.json").write_text(json.dumps({"status": result["unavailable_metrics"]["platform"],
        "note": "RC2 overlay 无来源平台字段；不得以城市或类型代替平台。"}, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    (output / "department_metrics.json").write_text(json.dumps({"status": result["unavailable_metrics"]["department"],
        "note": "RC2 overlay 无承办部门字段；历史部门口径需另行核对。"}, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    (output / "classification_topic_status.json").write_text(json.dumps({
        "status": "NOT_RUN_NO_APPROVED_CLASSIFICATION",
        "weak_label_results_may_be_generated_under_pilot_only": True,
        "formal_topic_publication_authorized": False,
    }, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    city_counts = result["tables"]["city_counts"]
    available_cities = [code for code in city_counts.get_column("city_key").to_list() if code != UNKNOWN_CITY]
    selected = [code for code in sample_cities if code in available_cities]
    if "320500" in available_cities and "320500" not in selected:
        selected.insert(0, "320500")
    ranked = city_counts.filter(pl.col("city_key") != UNKNOWN_CITY).sort("message_count", descending=True)
    if ranked.height:
        if ranked["city_key"][0] not in selected:
            selected.append(ranked["city_key"][0])
        smallest = ranked.tail(1)["city_key"][0]
        if smallest not in selected:
            selected.append(smallest)
    pilot_validation = []
    for code in selected[:4]:
        rows = result["tables"]["city_quarter_counts"].filter(pl.col("city_key") == code)
        pilot_validation.append({
            "city_code": code,
            "message_count": int(rows.get_column("message_count").sum()) if rows.height else 0,
            "quarters_observed": int(rows.filter(pl.col("quarter") != "unknown_quarter").height),
            "quarters_insufficient": int(result["tables"]["city_quarter_comparability"].filter(
                (pl.col("city_key") == code) & (pl.col("comparability_status") == "INSUFFICIENT_SAMPLE")
            ).height),
            "city_quarter_rows": rows.height,
        })
    validation = {
        **result["validation"],
        "pilot_cities": pilot_validation,
        "province_mapping_version": PROVINCE_MAPPING_VERSION,
        "province_mapping_status": "candidate_pending_approval",
        "stats_version": STATISTICS_ENGINE_VERSION,
        "dedupe_scenario_status": result["unavailable_metrics"]["d2_scenarios"],
        "cross_city_ranking_guard": "cities below min_cell are NOT_RANKABLE; all city shares are descriptive sample shares, not population shares.",
        "quarter_comparability_guard": "quarter changes are descriptive only; missing quarters are not zero appeals.",
    }
    (output / "validation.json").write_text(json.dumps(validation, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    manifest = {
        "schema_version": STATISTICS_ENGINE_VERSION,
        "fact_schema_version": FACT_SCHEMA_VERSION,
        "status": "TECHNICAL_READY_PENDING_APPROVAL",
        "input": str(overlay.resolve()),
        "output": str(output.resolve()),
        "rows": result["quality"]["total_rows"],
        "current_message_identities": result["national"]["current_message_identities"],
        "duplicate_message_rows": result["quality"]["duplicate_message_rows"],
        "min_cell": min_cell,
        "dedupe_version": DEDUPE_VERSION,
        "taxonomy_version": TAXONOMY_VERSION_PENDING,
        "province_mapping_version": PROVINCE_MAPPING_VERSION,
        "generated_at": national["generated_at"],
        "files": sorted(path.name for path in output.glob("*")),
    }
    (output / "STATISTICS_ENGINE_MANIFEST.json").write_text(json.dumps(manifest, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    return {"national": national, "validation": validation, "manifest": manifest}


def compute_topic_statistics(results: pl.DataFrame, taxonomy_label_ids: Iterable[str], *, min_cell: int = DEFAULT_MIN_CELL) -> dict[str, Any]:
    required = {"message_id", "topic_l1_id", "classification_status"}
    missing = required - set(results.columns)
    if missing:
        raise ValueError(f"results missing columns: {sorted(missing)}")
    frame = results.filter(pl.col("classification_status") == "weak_labeled")
    total = results.height
    classified = frame.height
    labels = set(taxonomy_label_ids)
    unknown_labels = sorted(set(frame.get_column("topic_l1_id").drop_nulls().to_list()) - labels)
    if unknown_labels:
        raise ValueError(f"results contain labels outside taxonomy: {unknown_labels}")
    distribution = frame.group_by("topic_l1_id").agg(pl.len().alias("message_count")).sort(["message_count", "topic_l1_id"], descending=[True, False])
    distribution = distribution.with_columns([
        (pl.col("message_count") / classified if classified else pl.lit(0.0)).round(9).alias("share_of_classified"),
        pl.lit(classified).alias("classified_denominator"),
        pl.lit("WEAK_LABEL_PILOT_ONLY_NOT_HUMAN_ACCURACY").alias("label_status"),
    ])
    city_topics = frame.group_by(["city_code", "topic_l1_id"]).agg(pl.len().alias("message_count")).sort(["city_code", "message_count"], descending=[False, True])
    city_topics = city_topics.with_columns(
        pl.col("message_count").rank(method="ordinal", descending=True).over("city_code").alias("rank_in_city")
    )
    top_issues = city_topics.filter(pl.col("rank_in_city") <= 10)
    return {
        "status": "WEAK_LABEL_PILOT_ONLY_NOT_HUMAN_ACCURACY",
        "total_messages": total,
        "classified_messages": classified,
        "coverage": round(classified / total, 9) if total else 0.0,
        "abstention": round((total - classified) / total, 9) if total else 0.0,
        "distribution": distribution,
        "city_top_issues": top_issues,
        "min_cell": min_cell,
        "formal_publication_authorized": False,
    }
