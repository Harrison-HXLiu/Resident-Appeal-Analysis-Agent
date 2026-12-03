"""Deterministic, aggregate-only city-quarter statistics.

This module never opens raw source data and never calls a model.  Inputs are
already aggregated facts (Phase 0 inventories or pipeline gold parquet rows).
"""

from __future__ import annotations

import hashlib
import json
import math
import re
from datetime import date, timedelta
from typing import Any, Iterable, Mapping, Sequence

QUARTER_RE = re.compile(r"^(\d{4})-Q([1-4])$")
UNKNOWN_QUARTER = "unknown_quarter"
STATISTICS_VERSION = "statistics-v1.0"
DEFAULT_TAXONOMY_VERSION = "phase1-candidate-0.1.0"
DEFAULT_TAXONOMY_STATUS = "candidate"
SHARE_PRECISION = 9


class StatisticsError(ValueError):
    """Raised when aggregate facts violate a deterministic statistics rule."""


def parse_quarter(value: str) -> tuple[int, int]:
    match = QUARTER_RE.fullmatch(value)
    if not match:
        raise StatisticsError(f"invalid quarter: {value!r}; expected YYYY-Q[1-4]")
    year = int(match.group(1))
    if year < 1:
        raise StatisticsError(f"invalid quarter year: {value!r}; expected 0001-9999")
    return year, int(match.group(2))


def is_quarter(value: Any) -> bool:
    if not isinstance(value, str):
        return False
    match = QUARTER_RE.fullmatch(value)
    return bool(match and int(match.group(1)) >= 1)


def is_period(value: Any) -> bool:
    return value == UNKNOWN_QUARTER or is_quarter(value)


def quarter_bounds(value: str) -> tuple[date, date]:
    year, quarter = parse_quarter(value)
    start_month = 3 * (quarter - 1) + 1
    start = date(year, start_month, 1)
    if quarter == 4:
        end = date(year, 12, 31)
    else:
        end = date(year, start_month + 3, 1) - timedelta(days=1)
    return start, end


def row_is_invalid_current(row: Mapping[str, Any], observation_cutoff: Mapping[str, Any]) -> bool:
    quality_counts = parse_json_value(row.get("quality_flag_counts_json"), {})
    if isinstance(quality_counts, dict) and int(quality_counts.get("future_message_date", 0) or 0) > 0:
        return True
    if row.get("quarter") == UNKNOWN_QUARTER:
        return False
    cutoff_date = str(observation_cutoff.get("as_of", ""))[:10]
    if not cutoff_date:
        return False
    quarter_start, _ = quarter_bounds(str(row["quarter"]))
    return quarter_start.isoformat() > cutoff_date


def previous_quarter(value: str) -> str | None:
    if not is_quarter(value):
        return None
    year, quarter = parse_quarter(value)
    if quarter == 1:
        return f"{year - 1}-Q4" if year > 1 else None
    return f"{year}-Q{quarter - 1}"


def period_sort_key(value: str) -> tuple[int, int]:
    if value == UNKNOWN_QUARTER:
        return (10000, 0)
    if not is_quarter(value):
        raise StatisticsError(f"invalid period: {value!r}")
    year, quarter = parse_quarter(value)
    return year, quarter


def volume_grade(records: int) -> str:
    """Phase 0 pilot thresholds, retained for snapshot comparability."""

    if records < 0:
        raise StatisticsError("record count cannot be negative")
    if records >= 1000:
        return "A"
    if records >= 300:
        return "B"
    if records >= 50:
        return "C"
    return "D"


def proportion(numerator: int, denominator: int) -> float:
    """Return a proportion in [0, 1]; a zero denominator yields 0.0."""

    if numerator < 0 or denominator < 0:
        raise StatisticsError("proportion inputs cannot be negative")
    if numerator > denominator:
        raise StatisticsError("proportion numerator cannot exceed denominator")
    if denominator == 0:
        return 0.0
    return round(numerator / denominator, SHARE_PRECISION)


def delta_pp(current_share: float, previous_share: float) -> float:
    """Return percentage-point change from two [0,1] proportions."""

    for value in (current_share, previous_share):
        if not math.isfinite(value) or not 0.0 <= value <= 1.0:
            raise StatisticsError("delta_pp inputs must be finite proportions in [0,1]")
    result = round((current_share - previous_share) * 100.0, SHARE_PRECISION)
    return 0.0 if result == 0 else result


def relative_delta(current: int, previous: int) -> float | None:
    if current < 0 or previous < 0:
        raise StatisticsError("record counts cannot be negative")
    if previous == 0:
        return None
    return round((current - previous) / previous, SHARE_PRECISION)


def stable_city_key(province: str, city: str, *, namespace: str = "phase1") -> str:
    """Stable internal key for path claims that lack an official admin code."""

    digest = hashlib.sha256(f"{namespace}\0{province}\0{city}".encode("utf-8")).hexdigest()
    return f"city_{digest[:20]}"


def canonical_json(value: Any) -> str:
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":"))


def parse_json_value(value: Any, default: Any) -> Any:
    if value is None or value == "":
        return default
    if isinstance(value, (list, dict)):
        return value
    if isinstance(value, str):
        try:
            parsed = json.loads(value)
            return default if parsed is None else parsed
        except json.JSONDecodeError as exc:
            raise StatisticsError(f"invalid JSON aggregate field: {exc}") from exc
    raise StatisticsError(f"unsupported JSON aggregate type: {type(value).__name__}")


def _int(value: Any, field: str, default: int = 0) -> int:
    if value is None or value == "":
        return default
    try:
        result = int(value)
    except (TypeError, ValueError) as exc:
        raise StatisticsError(f"{field} must be an integer, got {value!r}") from exc
    if result < 0:
        raise StatisticsError(f"{field} cannot be negative")
    return result


def _text(value: Any, default: str = "") -> str:
    return default if value is None else str(value)


def _nullable_text(value: Any) -> str | None:
    return None if value is None or value == "" else str(value)


def _iso_date_value(value: Any) -> str | None:
    if value is None or value == "":
        return None
    if isinstance(value, date):
        return value.isoformat()
    return str(value)


def _level(value: Any) -> str:
    normalized = _text(value, "unknown").strip().lower()
    aliases = {
        "地级行政区候选（名称判定，未官方编码核实）": "prefecture",
        "县级行政区候选（名称判定，未官方编码核实）": "county",
        "直辖市（名称判定，未官方编码核实）": "municipality",
        "其他/无法确认": "other",
        "未知": "unknown",
        "prefecture_city": "prefecture",
        "prefectural": "prefecture",
    }
    normalized = aliases.get(normalized, normalized)
    return normalized if normalized in {"prefecture", "municipality", "county", "district", "other", "unknown"} else "other"


def _confirmation(value: Any) -> str:
    normalized = _text(value, "unknown").strip().lower()
    aliases = {"path": "path_claim", "record": "record_field", "confirmed": "confirmed"}
    normalized = aliases.get(normalized, normalized)
    return normalized if normalized in {"confirmed", "path_claim", "record_field", "unknown"} else "unknown"


def normalize_quarter_row(raw: Mapping[str, Any]) -> dict[str, Any]:
    """Normalize Phase 0 or pipeline aggregate column names without guessing labels."""

    row = dict(raw)

    def pick(*names: str, default: Any = None) -> Any:
        for name in names:
            if name in row and row[name] is not None and row[name] != "":
                return row[name]
        return default

    effective = _int(pick("effective_records", "message_count", "current_records", default=0), "effective_records")
    raw_records = _int(pick("raw_records", "observation_count", default=effective), "raw_records")
    if raw_records < effective:
        raise StatisticsError("raw_records cannot be smaller than effective_records")
    classified = _int(pick("classified_records", default=0), "classified_records")
    if classified > effective:
        raise StatisticsError("classified_records cannot exceed effective_records")
    unclassified = _int(pick("unclassified_records", default=max(raw_records - classified, 0)), "unclassified_records")

    quarter = _text(pick("quarter", "period", default=UNKNOWN_QUARTER), UNKNOWN_QUARTER)
    if not is_period(quarter):
        raise StatisticsError(f"invalid quarter: {quarter!r}")
    if quarter == UNKNOWN_QUARTER:
        start = end = None
    else:
        start_value, end_value = quarter_bounds(quarter)
        start, end = start_value.isoformat(), end_value.isoformat()

    coverage = _text(pick("coverage_status", default="partial"), "partial")
    if coverage not in {"confirmed", "partial", "unknown", "insufficient", "not_covered", "has_data", "scanned_zero", "unknown_time"}:
        coverage = "unknown"
    if coverage == "has_data":
        coverage = "partial"
    elif coverage == "scanned_zero":
        coverage = "insufficient"
    elif coverage == "unknown_time":
        coverage = "unknown"

    taxonomy_version = _nullable_text(pick("taxonomy_version", "label_version"))
    taxonomy_status = _text(pick("taxonomy_status", default="approved" if taxonomy_version else "unknown"), "unknown")
    if taxonomy_status not in {"candidate", "approved", "unknown"}:
        taxonomy_status = "unknown"
    classification_status = _text(pick("classification_status", default="not_run"), "not_run")
    allowed_classification = {"not_run", "weak_labeled", "pending_review", "reviewed", "partial", "unclassified", "unknown"}
    if classification_status not in allowed_classification:
        classification_status = "unknown"

    source_coverage = parse_json_value(pick("source_coverage_json"), {})
    if not isinstance(source_coverage, dict):
        source_coverage = {}
    source_coverage = {
        "basis": _text(source_coverage.get("basis"), pick("source_basis", default="pipeline_gold")),
        "city_identity": _confirmation(pick("confirmation", default=source_coverage.get("city_identity", "unknown"))),
        "coverage_status": coverage if coverage in {"confirmed", "partial", "unknown", "insufficient", "not_covered"} else "unknown",
        "national_frame_available": bool(source_coverage.get("national_frame_available", False)),
        "source_file_count": _int(pick("source_file_count", default=source_coverage.get("source_file_count", 0)), "source_file_count"),
        "platform_count": _int(pick("platform_count", default=source_coverage.get("platform_count", 0)), "platform_count"),
        "notes": _text(source_coverage.get("notes"), "聚合口径；未扫描原始数据。"),
    }

    flags = parse_json_value(pick("quality_flags_json", "quality_flags", default=[]), [])
    if isinstance(flags, str):
        flags = [flags]
    if not isinstance(flags, list):
        flags = []
    flags = [str(flag) for flag in flags]

    platforms = parse_json_value(pick("platforms_json", "platforms", default=[]), [])
    if isinstance(platforms, str):
        platforms = [platforms]
    if not isinstance(platforms, list):
        platforms = []

    return {
        "city_code": _text(pick("city_code", "city_key", default="unknown"), "unknown"),
        "admin_code": _nullable_text(pick("admin_code")),
        "city_name": _text(pick("city_name", "name", "city_claim", default="unknown"), "unknown"),
        "province_name": _text(pick("province_name", "province", "province_claim", default="未知省份"), "未知省份"),
        "city_level": _level(pick("city_level", "level", "admin_level_claim", default="unknown")),
        "confirmation": _confirmation(pick("confirmation", default="unknown")),
        "quarter": quarter,
        "period_start": start,
        "period_end": end,
        "raw_records": raw_records,
        "effective_records": effective,
        "records_with_reply": _int(pick("records_with_reply", "reply_count", default=0), "records_with_reply"),
        "classified_records": classified,
        "unclassified_records": unclassified,
        "classification_status": classification_status,
        "taxonomy_version": taxonomy_version,
        "taxonomy_status": taxonomy_status,
        "classification_model_version": _nullable_text(pick("classification_model_version", "model_version")),
        "statistics_version": _text(pick("statistics_version", default=STATISTICS_VERSION), STATISTICS_VERSION),
        "data_snapshot_id": _text(pick("data_snapshot_id", default="unspecified-snapshot"), "unspecified-snapshot"),
        "source_file_count": source_coverage["source_file_count"],
        "platform_count": source_coverage["platform_count"],
        "platforms": platforms,
        "coverage_status": source_coverage["coverage_status"],
        "volume_grade": _text(pick("volume_grade", default=volume_grade(effective)), volume_grade(effective)),
        "source_coverage": source_coverage,
        "quality_flags": flags,
        "quality_flag_counts_json": pick("quality_flag_counts_json", "quality_counts_json"),
        "first_message_date": _iso_date_value(pick("first_message_date")),
        "last_message_date": _iso_date_value(pick("last_message_date")),
        "last_reply_date": _iso_date_value(pick("last_reply_date")),
        "category_counts_json": pick("category_counts_json", "label_counts_json", "top_issues_json"),
        "department_counts_json": pick("department_counts_json", "major_departments_json"),
        "typical_voices_json": pick("typical_voices_json"),
        "benchmark_json": pick("benchmark_json"),
        "report_json": pick("report_json"),
        "report_status": _nullable_text(pick("report_status")),
        "unavailable_reason": _nullable_text(pick("unavailable_reason")),
        "comparison_reason": _nullable_text(pick("comparison_reason")),
        "review_status": _text(pick("review_status", default="pending"), "pending"),
        "previous_quarter": _nullable_text(pick("previous_quarter", default=previous_quarter(quarter))),
        "previous_quarter_records": _int(pick("previous_quarter_records", "previous_quarter_effective_records", default=0), "previous_quarter_records"),
        "record_count_delta": pick("record_count_delta"),
        "record_count_delta_pct": pick("record_count_delta_pct"),
        "mapping_version": _nullable_text(pick("mapping_version")),
        "pipeline_version": _nullable_text(pick("pipeline_version")),
        "report_version": _nullable_text(pick("report_version")),
        "reviewed_at": _nullable_text(pick("reviewed_at")),
        "reviewer_note": _nullable_text(pick("reviewer_note")),
    }


def _count_items(value: Any, denominator: int, *, kind: str, taxonomy_version: str | None) -> list[dict[str, Any]]:
    if denominator <= 0 or value is None or value == "":
        return []
    parsed = parse_json_value(value, [])
    items: list[dict[str, Any]] = []
    if isinstance(parsed, dict):
        iterable = []
        for key, payload in parsed.items():
            if isinstance(payload, dict):
                iterable.append({"label_id": key, **payload})
            else:
                iterable.append({"label_id": key, "count": payload})
    elif isinstance(parsed, list):
        iterable = parsed
    else:
        raise StatisticsError(f"{kind} counts must be a JSON object or array")

    for position, item in enumerate(iterable):
        if not isinstance(item, dict):
            raise StatisticsError(f"{kind} count item must be an object")
        label_id = _text(item.get("label_id", item.get("id", item.get("name", ""))), "")
        if not label_id:
            raise StatisticsError(f"{kind} count item lacks a stable label/id")
        item_count = _int(item.get("count", item.get("value", 0)), f"{kind}.count")
        if item_count == 0:
            continue
        if kind == "issue":
            level = int(item.get("level", 1))
            if level not in (1, 2):
                level = 1
            items.append({
                "label_id": label_id,
                "label_name": _text(item.get("label_name", item.get("name", label_id)), label_id),
                "level": level,
                "count": item_count,
                "share": proportion(item_count, denominator),
                "label_version": _nullable_text(item.get("label_version", taxonomy_version)),
                "taxonomy_version": _nullable_text(item.get("taxonomy_version", taxonomy_version)),
                "share_denominator": "classified_records",
            })
        else:
            items.append({
                "name": _text(item.get("name", item.get("department", label_id)), label_id),
                "count": item_count,
                "share": proportion(item_count, denominator),
            })
    items.sort(key=lambda item: (-item["count"], item.get("label_id", item.get("name", ""))))
    if kind == "issue":
        for rank, item in enumerate(items, start=1):
            item["rank"] = rank
        return items[:10]
    return items[:10]


def _benchmark(value: Any, row: Mapping[str, Any]) -> dict[str, Any]:
    parsed = parse_json_value(value, {})
    if not isinstance(parsed, dict):
        parsed = {}
    benchmark_type = _text(parsed.get("type", row.get("benchmark_type", "unknown")), "unknown")
    if benchmark_type not in {"sample_city_unweighted", "sample_city_weighted", "population_representative", "unknown"}:
        benchmark_type = "unknown"
    return {
        "type": benchmark_type,
        "city_count": _int(parsed.get("city_count", row.get("benchmark_city_count", 0)), "benchmark.city_count"),
        "population_representative": bool(parsed.get("population_representative", benchmark_type == "population_representative")),
        "notes": _text(parsed.get("notes"), "未提供已确认基准；不得解释为全国人口代表性均值。"),
    }


def _comparison_reason(effective: int, previous: int, classified: int, explicit: str | None) -> str:
    if effective == 0:
        return "not_applicable"
    if previous <= 0:
        return "missing_previous_quarter"
    if effective < 50 or previous < 50:
        return "low_volume"
    if classified < effective:
        return "taxonomy_unavailable"
    if explicit in {"comparable", "taxonomy_unavailable", "missing_previous_quarter", "low_volume", "not_applicable", "unknown"}:
        return explicit
    return "comparable"


def build_report(
    row: Mapping[str, Any],
    *,
    generated_at: str,
    observation_cutoff: Mapping[str, Any],
    previous_row: Mapping[str, Any] | None = None,
) -> dict[str, Any]:
    """Build a schema-shaped report from one normalized aggregate row."""

    if not is_period(row["quarter"]):
        raise StatisticsError("cannot build a report for an invalid quarter")
    effective = row["effective_records"]
    classified = row["classified_records"]
    coverage = proportion(classified, effective)
    previous_records = row.get("previous_quarter_records", 0)
    if previous_row is not None:
        previous_records = max(previous_records, previous_row["effective_records"])

    warnings = list(dict.fromkeys(row.get("quality_flags", [])))
    if row.get("confirmation") == "path_claim":
        warnings.append("城市名来自路径声称，未用官方区划编码核实。")
    if classified < effective:
        warnings.append("语义标签未覆盖全部有效记录；未分类记录不进入议题占比。")
    if not row.get("platforms"):
        warnings.append("聚合输入未提供平台名称清单；platform_count不等于已确认平台数。")
    quality_counts = parse_json_value(row.get("quality_flag_counts_json"), {})
    if not isinstance(quality_counts, dict):
        quality_counts = {}
    future_date_records = _int(quality_counts.get("future_message_date", 0), "quality.future_message_date")
    max_observed_message_date = row.get("last_message_date")
    cutoff_date = str(observation_cutoff.get("as_of", ""))[:10]
    quarter_after_cutoff = False
    if row["quarter"] != UNKNOWN_QUARTER:
        quarter_start, _ = quarter_bounds(row["quarter"])
        quarter_after_cutoff = bool(cutoff_date and quarter_start.isoformat() > cutoff_date)
    if row["quarter"] == UNKNOWN_QUARTER:
        temporal_status = "unknown_quarter"
    elif future_date_records:
        temporal_status = "contains_future_date_records"
    elif quarter_after_cutoff:
        temporal_status = "after_cutoff"
    else:
        temporal_status = "within_cutoff"
    invalid_current = future_date_records > 0 or quarter_after_cutoff
    if invalid_current:
        warnings.append("该季度不作为current发布，计数保留用于审计。")

    current_issues = _count_items(row.get("category_counts_json"), classified, kind="issue", taxonomy_version=row.get("taxonomy_version"))
    explicit_status = row.get("report_status")
    if effective == 0:
        report_status = "unavailable"
    elif explicit_status == "unavailable":
        report_status = "unavailable"
    elif invalid_current:
        report_status = "invalid_current"
    elif explicit_status == "full" and classified == effective and row.get("taxonomy_status") == "approved" and row.get("review_status") == "approved" and current_issues:
        report_status = "full"
    else:
        report_status = "descriptive"
    if explicit_status == "full" and report_status != "full":
        if report_status == "invalid_current":
            warnings.append("请求的full状态含未来或截止后数据，未按full发布。")
        else:
            warnings.append("请求的full状态缺少已审核完整分类、已批准标签体系或议题计数，已降级为descriptive。")

    unavailable_reason = row.get("unavailable_reason")
    if report_status == "unavailable" and not unavailable_reason:
        if row["raw_records"] == 0:
            unavailable_reason = "scanned_zero_not_zero_appeals"
        elif effective == 0:
            unavailable_reason = "no_effective_records"
        else:
            unavailable_reason = "report_not_approved"
    if report_status == "invalid_current" and not unavailable_reason:
        unavailable_reason = "future_date_records_excluded_from_current" if future_date_records else "quarter_after_observation_cutoff"
    if report_status not in {"unavailable", "invalid_current"}:
        unavailable_reason = None

    benchmark = _benchmark(row.get("benchmark_json"), row)
    denominator = {
        "unit": "cities",
        "count": benchmark["city_count"],
        "inclusion": "当前快照中该季度有有效记录且进入聚合基准的城市",
        "population_weighted": benchmark["population_representative"],
        "notes": benchmark["notes"],
    }
    comparison_reason = _comparison_reason(effective, previous_records, classified, row.get("comparison_reason"))
    if report_status == "invalid_current":
        comparison_reason = "not_applicable"

    semantic_changes: list[dict[str, Any]] = []
    if previous_row is not None and current_issues and previous_row["classified_records"] > 0:
        previous_issues = _count_items(previous_row.get("category_counts_json"), previous_row["classified_records"], kind="issue", taxonomy_version=previous_row.get("taxonomy_version"))
        previous_by_id = {item["label_id"]: item for item in previous_issues}
        for item in current_issues:
            old = previous_by_id.get(item["label_id"])
            if old is None:
                continue
            change = delta_pp(item["share"], old["share"])
            semantic_changes.append({
                "label_id": item["label_id"],
                "label_name": item["label_name"],
                "current_share": item["share"],
                "previous_share": old["share"],
                "delta_pp": change,
                "significance_status": "descriptive_only",
            })
        semantic_changes.sort(key=lambda item: (-abs(item["delta_pp"]), item["label_id"]))
        semantic_changes = semantic_changes[:4]

    if effective == 0:
        reliability = "not_applicable"
    elif previous_records <= 0:
        reliability = "missing_previous_quarter"
    elif effective < 50 or previous_records < 50:
        reliability = "unreliable_low_volume"
    else:
        reliability = "descriptive_only"

    voices = parse_json_value(row.get("typical_voices_json"), [])
    if not isinstance(voices, list):
        voices = []
    approved_voices = [voice for voice in voices if isinstance(voice, dict) and voice.get("review_status") == "approved"][:2]

    period_start = row.get("period_start")
    period_end = row.get("period_end")
    if row["quarter"] != UNKNOWN_QUARTER:
        start_date, end_date = quarter_bounds(row["quarter"])
        period_start, period_end = start_date.isoformat(), end_date.isoformat()

    return {
        "schema_version": "1.1.0",
        "city": {
            "admin_code": row.get("admin_code"),
            "name": row["city_name"],
            "province": row["province_name"],
            "level": row["city_level"],
            "confirmation": row["confirmation"],
        },
        "quarter": row["quarter"],
        "data_coverage": {
            "period_start": period_start,
            "period_end": period_end,
            "raw_records": row["raw_records"],
            "effective_records": effective,
            "platforms": row.get("platforms", []),
            "coverage_status": row["coverage_status"],
            "volume_grade": row["volume_grade"],
            "source_file_count": row["source_file_count"],
            "platform_count": row["platform_count"],
        },
        "profile": {
            "total_messages": effective,
            "major_departments": _count_items(row.get("department_counts_json"), effective, kind="department", taxonomy_version=row.get("taxonomy_version")),
        },
        "top_issues": current_issues,
        "city_characteristics": [],
        "typical_voices": approved_voices,
        "quarter_changes": {
            "previous_quarter": row.get("previous_quarter"),
            "available": bool(semantic_changes) and report_status != "invalid_current",
            "changes": [] if report_status == "invalid_current" else semantic_changes,
            "current_records": effective,
            "previous_records": previous_records,
            "volume_change": {
                "delta_records": effective - previous_records,
                "delta_pct": relative_delta(effective, previous_records),
                "reliability": reliability,
            },
            "comparison_scope": "none" if report_status == "invalid_current" else ("semantic_shares" if semantic_changes else ("record_counts" if effective > 0 and previous_records > 0 else "none")),
        },
        "benchmark": benchmark,
        "quality": {
            "warnings": list(dict.fromkeys(warnings)),
            "missing_label_records": max(effective - classified, 0),
            "review_required": row.get("review_status") != "approved",
            "future_date_records": future_date_records,
            "max_observed_message_date": max_observed_message_date,
        },
        "generated_at": generated_at,
        "disclaimer": (
            "该季度不作为current发布，计数保留用于审计；不代表全国人口代表性结论，未分类记录不进入议题占比。"
            if report_status == "invalid_current"
            else "本报告为预计算聚合数据的确定性描述性结果，不代表全国人口代表性结论；扫描为零不等于零诉求，未分类记录不进入议题占比。"
        ),
        "report_period": {
            "quarter": row["quarter"],
            "period_start": period_start,
            "period_end": period_end,
            "time_zone": "Asia/Shanghai",
        },
        "observation_cutoff": dict(observation_cutoff),
        "data_snapshot_id": row["data_snapshot_id"],
        "source_coverage": dict(row["source_coverage"]),
        "statistics_version": row["statistics_version"],
        "taxonomy_version": row.get("taxonomy_version"),
        "taxonomy_status": row.get("taxonomy_status", "unknown"),
        "classification_model_version": row.get("classification_model_version"),
        "classification_coverage": coverage,
        "classified_records": classified,
        "unclassified_records": row["unclassified_records"],
        "classification_status": row["classification_status"],
        "report_status": report_status,
        "temporal_status": temporal_status,
        "unavailable_reason": unavailable_reason,
        "benchmark_denominator": denominator,
        "comparison_reason": comparison_reason,
    }


def report_url(city_code: str, quarter: str) -> str:
    return f"/api/v1/cities/{city_code}/reports/{quarter}"


def city_quarter_url(city_code: str) -> str:
    return f"/api/v1/cities/{city_code}/quarters"


def build_city_summaries(quarter_rows: Sequence[Mapping[str, Any]]) -> dict[str, list[dict[str, Any]]]:
    """Group normalized quarter rows by stable city code in deterministic order."""

    grouped: dict[str, list[Mapping[str, Any]]] = {}
    for row in quarter_rows:
        grouped.setdefault(row["city_code"], []).append(row)
    for rows in grouped.values():
        rows.sort(key=lambda item: period_sort_key(item["quarter"]))
    return grouped


__all__ = [
    "DEFAULT_TAXONOMY_STATUS",
    "DEFAULT_TAXONOMY_VERSION",
    "QUARTER_RE",
    "STATISTICS_VERSION",
    "UNKNOWN_QUARTER",
    "StatisticsError",
    "build_city_summaries",
    "build_report",
    "canonical_json",
    "city_quarter_url",
    "delta_pp",
    "is_period",
    "is_quarter",
    "normalize_quarter_row",
    "parse_json_value",
    "period_sort_key",
    "previous_quarter",
    "proportion",
    "quarter_bounds",
    "relative_delta",
    "report_url",
    "row_is_invalid_current",
    "stable_city_key",
    "volume_grade",
]
