"""Versioned report fact packs built only from deterministic statistics outputs."""
from __future__ import annotations

import hashlib
import json
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Mapping

import polars as pl

from ..statistics.engine import (
    PROVINCE_BY_PREFIX,
    STATISTICS_ENGINE_VERSION,
    TAXONOMY_VERSION_PENDING,
    DEFAULT_MIN_CELL,
)

FACT_PACK_SCHEMA_VERSION = "report-fact-pack-1.0.0"
REQUIRED_KEYS = (
    "schema_version", "fact_pack_id", "snapshot_id", "classification_release_id",
    "taxonomy_version", "model_version", "statistics_version", "region", "period",
    "data_coverage", "metrics", "chart_data", "evidence_refs", "limitations", "approval_status",
)


class FactPackError(ValueError):
    pass


def _sha(value: str) -> str:
    return hashlib.sha256(value.encode("utf-8")).hexdigest()[:16]


def _read_json(path: Path) -> dict[str, Any]:
    return json.loads(path.read_text(encoding="utf-8"))


def _evidence(path: Path, stats_dir: Path, query_id: str) -> dict[str, Any]:
    return {
        "artifact": str(path.relative_to(stats_dir)),
        "query_id": query_id,
        "statistics_version": STATISTICS_ENGINE_VERSION,
    }


def _coverage_status(count: int, min_cell: int) -> str:
    if count == 0:
        return "NO_DATA"
    if count < min_cell:
        return "INSUFFICIENT_SAMPLE"
    return "PARTIAL_COVERAGE"


def _snapshot_id(stats: Path, manifest: Mapping[str, Any], summary: Mapping[str, Any]) -> str:
    parts = [
        str(manifest.get("input")),
        str(manifest.get("dedupe_version")),
        str(manifest.get("taxonomy_version")),
        str(manifest.get("rows")),
        str(summary.get("current_message_identities")),
        str(summary.get("earliest_post_date")),
        str(summary.get("latest_post_date")),
        str(summary.get("city_count")),
        str(summary.get("province_count")),
    ]
    for name in (
        "city_counts.csv", "quarter_counts.csv", "ctype_counts.csv",
        "classification_status_counts.csv",
    ):
        path = stats / name
        parts.append(f"{name}:{hashlib.sha256(path.read_bytes()).hexdigest() if path.is_file() else 'missing'}")
    return _sha("|".join(parts))


def build_city_quarter_fact_pack(
    stats_dir: str | Path,
    city_code: str,
    quarter: str,
    *,
    min_cell: int = DEFAULT_MIN_CELL,
) -> dict[str, Any]:
    stats = Path(stats_dir)
    summary = _read_json(stats / "national_summary.json")
    manifest = _read_json(stats / "STATISTICS_ENGINE_MANIFEST.json")
    counts = pl.read_csv(stats / "city_quarter_counts.csv", schema_overrides={"city_key": pl.Utf8, "quarter": pl.Utf8})
    comparability = pl.read_csv(
        stats / "city_quarter_comparability.csv",
        schema_overrides={"city_key": pl.Utf8, "quarter": pl.Utf8},
    )
    cell = counts.filter((pl.col("city_key") == city_code) & (pl.col("quarter") == quarter))
    message_count = int(cell["message_count"][0]) if cell.height else 0
    comp_cell = comparability.filter((pl.col("city_key") == city_code) & (pl.col("quarter") == quarter))
    coverage_status = _coverage_status(message_count, min_cell)
    temporal_status = "UNKNOWN_QUARTER"
    if comp_cell.height:
        coverage_status = str(comp_cell["comparability_status"][0])
        temporal_status = str(comp_cell["temporal_status"][0])
        if temporal_status == "AFTER_OBSERVATION_CUTOFF_INVALID_CURRENT":
            coverage_status = "NOT_COMPARABLE"
    series = counts.filter(pl.col("city_key") == city_code).sort("quarter")
    city_total = int(series["message_count"].sum()) if series.height else 0
    province_name = PROVINCE_BY_PREFIX.get(city_code[:2], "UNKNOWN_PROVINCE") if len(city_code) >= 2 else "UNKNOWN_PROVINCE"
    snapshot_id = _snapshot_id(stats, manifest, summary)
    fact_pack_id = _sha(f"city|{city_code}|{quarter}|{snapshot_id}|{FACT_PACK_SCHEMA_VERSION}")
    metrics = [
        {
            "metric_id": "current_message_identities",
            "value": message_count,
            "numerator": message_count,
            "denominator": message_count,
            "status": "AVAILABLE" if message_count else "NO_DATA",
            "definition": "该城市该季度当前留言身份量；不等同于居民人口诉求比例。",
        },
        {
            "metric_id": "city_total_current_message_identities",
            "value": city_total,
            "numerator": city_total,
            "denominator": city_total,
            "status": "AVAILABLE" if city_total else "NO_DATA",
            "definition": "该城市全部季度当前留言身份总量。",
        },
        {
            "metric_id": "national_total_current_message_identities",
            "value": summary["current_message_identities"],
            "numerator": summary["current_message_identities"],
            "denominator": summary["current_message_identities"],
            "status": "AVAILABLE",
            "definition": "全国当前留言身份总量。",
        },
        {
            "metric_id": "city_share_of_national_sample",
            "value": round(message_count / summary["current_message_identities"], 9) if summary["current_message_identities"] else None,
            "numerator": message_count,
            "denominator": summary["current_message_identities"],
            "status": "DESCRIPTIVE_ONLY_NOT_POPULATION_SHARE",
            "definition": "城市样本占全国样本比例；不是居民总体比例。",
        },
        {"metric_id": "semantic_topic_distribution", "value": None, "status": "PENDING_APPROVAL",
         "definition": "无已批准分类结果，不生成十大问题或城市特色。"},
        {"metric_id": "reply_information_coverage", "value": None, "status": "NOT_AVAILABLE_AT_CITY_QUARTER_IN_RC2",
         "definition": "当前统计目录未提供城市季度回复覆盖；不得推断办结效果。"},
        {"metric_id": "platform_metrics", "value": None, "status": "UNAVAILABLE_MISSING_PLATFORM_FIELD",
         "definition": "RC2 overlay 无来源平台字段。"},
        {"metric_id": "department_metrics", "value": None, "status": "UNAVAILABLE_MISSING_DEPARTMENT_FIELD",
         "definition": "RC2 overlay 无承办部门字段。"},
        {"metric_id": "reply_interval", "value": None, "status": "UNAVAILABLE_MISSING_REPLY_DATE",
         "definition": "无回复日期字段，不计算回复间隔。"},
    ]
    pack = {
        "schema_version": FACT_PACK_SCHEMA_VERSION,
        "fact_pack_id": fact_pack_id,
        "snapshot_id": snapshot_id,
        "classification_release_id": None,
        "taxonomy_version": TAXONOMY_VERSION_PENDING,
        "model_version": None,
        "statistics_version": STATISTICS_ENGINE_VERSION,
        "region": {
            "level": "city",
            "city_code": city_code,
            "city_name": None,
            "province_name": province_name,
            "confirmation": "official_city_code_from_overlay; name and province mapping candidate_pending_approval",
        },
        "period": {"type": "quarter", "quarter": quarter},
        "data_coverage": {
            "message_count": message_count,
            "coverage_status": coverage_status,
            "population_representativeness": "DESCRIPTIVE_SAMPLE_ONLY_NOT_POPULATION_REPRESENTATIVE",
            "temporal_status": temporal_status,
            "observation_cutoff": summary.get("observation_cutoff"),
            "min_cell_threshold_candidate": min_cell,
            "city_total_messages": city_total,
            "quarters_observed": int(series.filter(pl.col("quarter") != "unknown_quarter").height),
            "note": "缺失季度不等于零诉求；样本不足城市不可直接排名。",
        },
        "metrics": metrics,
        "chart_data": {
            "city_quarter_series": series.to_dicts(),
            "denominator": "current_message_identities",
        },
        "evidence_refs": [
            _evidence(stats / "national_summary.json", stats, "national_summary"),
            _evidence(stats / "city_quarter_counts.csv", stats, "city_quarter_counts"),
            _evidence(stats / "city_counts.csv", stats, "city_counts"),
        ],
        "limitations": [
            "仅描述性样本统计，不代表全国居民人口比例。",
            "来源城市不等同于居民居住地。",
            "公开回复不等同于实际办结。",
            "未覆盖时期不视为零诉求。",
            "无已批准分类结果，不得生成十大问题或城市特色。",
            "D2 归并情景 S2/S3 未获批准，不得替代当前留言身份口径。",
        ],
        "approval_status": "PENDING_APPROVAL_DESCRIPTIVE_ONLY",
        "generated_at": datetime.now(timezone.utc).isoformat(),
    }
    validate_fact_pack(pack)
    return pack


def build_national_fact_pack(stats_dir: str | Path) -> dict[str, Any]:
    stats = Path(stats_dir)
    summary = _read_json(stats / "national_summary.json")
    manifest = _read_json(stats / "STATISTICS_ENGINE_MANIFEST.json")
    quarter_counts = pl.read_csv(stats / "quarter_counts.csv", schema_overrides={"quarter": pl.Utf8})
    city_counts = pl.read_csv(stats / "city_counts.csv", schema_overrides={"city_key": pl.Utf8})
    snapshot_id = _snapshot_id(stats, manifest, summary)
    fact_pack_id = _sha(f"national|{snapshot_id}|{FACT_PACK_SCHEMA_VERSION}")
    metrics = [
        {"metric_id": "current_message_identities", "value": summary["current_message_identities"],
         "numerator": summary["current_message_identities"], "denominator": summary["current_message_identities"],
         "status": "AVAILABLE", "definition": "按 message_id 去重的当前身份数量。"},
        {"metric_id": "valid_text_messages", "value": summary["valid_text_messages"],
         "numerator": summary["valid_text_messages"], "denominator": summary["current_message_identities"],
         "status": "AVAILABLE", "definition": "脱敏标题或正文非空的留言数。"},
        {"metric_id": "valid_dated_messages", "value": summary["valid_dated_messages"],
         "numerator": summary["valid_dated_messages"], "denominator": summary["current_message_identities"],
         "status": "AVAILABLE", "definition": "留言日期可解析的留言数。"},
        {"metric_id": "future_dated_messages", "value": summary.get("future_date_messages"),
         "numerator": summary.get("future_date_messages"), "denominator": summary["current_message_identities"],
         "status": "AVAILABLE_WITH_QUALITY_FLAG", "definition": "晚于观测截止日的日期量；保留但不用于当期趋势解释。"},
        {"metric_id": "valid_source_city_messages", "value": summary["valid_source_city_messages"],
         "numerator": summary["valid_source_city_messages"], "denominator": summary["current_message_identities"],
         "status": "AVAILABLE", "definition": "来源城市代码有效的留言数；不等同居住地。"},
        {"metric_id": "reply_information_coverage", "value": summary["reply_information_coverage"],
         "numerator": summary["reply_information_messages"], "denominator": summary["current_message_identities"],
         "status": "AVAILABLE", "definition": "脱敏回复字段非空占比；不等同办结率。"},
        {"metric_id": "reply_interval", "value": None, "status": "UNAVAILABLE_MISSING_REPLY_DATE",
         "definition": "无回复日期字段。"},
        {"metric_id": "original_observations", "value": None, "status": "UNAVAILABLE_NOT_SEPARABLE_IN_RC2",
         "definition": "RC2 仅保留当前身份，历史观察重复不可分离。"},
        {"metric_id": "platform_metrics", "value": None, "status": "UNAVAILABLE_MISSING_PLATFORM_FIELD",
         "definition": "RC2 overlay 无平台字段。"},
        {"metric_id": "department_metrics", "value": None, "status": "UNAVAILABLE_MISSING_DEPARTMENT_FIELD",
         "definition": "RC2 overlay 无部门字段。"},
        {"metric_id": "semantic_topic_distribution", "value": None, "status": "PENDING_APPROVAL",
         "definition": "无已批准分类结果。"},
        {"metric_id": "d2_scenarios", "value": None, "status": "S1_AVAILABLE_S2_S3_NOT_APPROVED",
         "definition": "S2/S3 归并需要审批映射。"},
    ]
    pack = {
        "schema_version": FACT_PACK_SCHEMA_VERSION,
        "fact_pack_id": fact_pack_id,
        "snapshot_id": snapshot_id,
        "classification_release_id": None,
        "taxonomy_version": TAXONOMY_VERSION_PENDING,
        "model_version": None,
        "statistics_version": STATISTICS_ENGINE_VERSION,
        "region": {"level": "national", "city_code": None, "city_name": "全国", "province_name": None,
                    "confirmation": "overlay_scope"},
        "period": {"type": "all_observed", "quarter": None},
        "data_coverage": {
            "message_count": summary["current_message_identities"],
            "city_count": summary["city_count"],
            "province_count": summary["province_count"],
            "earliest_post_date": summary["earliest_post_date"],
            "latest_post_date": summary["latest_post_date"],
            "observation_cutoff": summary.get("observation_cutoff"),
            "future_date_messages": summary.get("future_date_messages"),
            "within_cutoff_dated_messages": summary.get("within_cutoff_dated_messages"),
            "coverage_status": "PARTIAL_COVERAGE",
            "note": "全国样本覆盖不等于全国居民总体；尾部季度覆盖不完整。",
        },
        "metrics": metrics,
        "chart_data": {
            "quarter_counts": quarter_counts.to_dicts(),
            "city_counts": city_counts.head(50).to_dicts(),
            "denominator": "current_message_identities",
        },
        "evidence_refs": [
            _evidence(stats / "national_summary.json", stats, "national_summary"),
            _evidence(stats / "quarter_counts.csv", stats, "quarter_counts"),
            _evidence(stats / "city_counts.csv", stats, "city_counts"),
            _evidence(stats / "STATS_METRIC_REGISTRY.csv", stats, "metric_registry"),
        ],
        "limitations": [
            "留言样本分布不得解释为全国居民人口比例。",
            "来源城市不等同于居民居住地。",
            "公开回复不等同于实际办结，回复间隔不等同完整处理时长。",
            "文本重复不等同于独立居民支持人数。",
            "未覆盖时期视为未知，不视为零诉求。",
            "无已批准分类结果，不生成主题结论。",
        ],
        "approval_status": "PENDING_APPROVAL_DESCRIPTIVE_ONLY",
        "generated_at": datetime.now(timezone.utc).isoformat(),
    }
    validate_fact_pack(pack)
    return pack


def validate_fact_pack(pack: Mapping[str, Any]) -> None:
    missing = [key for key in REQUIRED_KEYS if key not in pack]
    if missing:
        raise FactPackError(f"fact pack missing keys: {missing}")
    if pack["schema_version"] != FACT_PACK_SCHEMA_VERSION:
        raise FactPackError("unexpected fact pack schema version")
    forbidden = {"title_masked", "content_masked", "reply_masked", "body", "content", "title"}
    if forbidden & set(pack):
        raise FactPackError("fact pack must not embed resident text")
    for metric in pack["metrics"]:
        if "metric_id" not in metric or "status" not in metric:
            raise FactPackError("metric requires metric_id and status")
        if metric["status"] == "AVAILABLE" and metric.get("value") is None:
            raise FactPackError(f"available metric lacks value: {metric['metric_id']}")
    if pack["approval_status"] != "PENDING_APPROVAL_DESCRIPTIVE_ONLY":
        raise FactPackError("fact packs remain pending approval")
    if pack["classification_release_id"] is not None or pack["model_version"] is not None:
        raise FactPackError("no approved classification release exists")


def write_fact_pack(pack: Mapping[str, Any], path: str | Path) -> None:
    validate_fact_pack(pack)
    target = Path(path)
    target.parent.mkdir(parents=True, exist_ok=True)
    target.write_text(json.dumps(dict(pack), ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
