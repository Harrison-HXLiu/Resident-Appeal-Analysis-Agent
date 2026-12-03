"""Build a real descriptive prototype from read-only Phase 0 aggregates."""

from __future__ import annotations

import csv
import json
from collections import Counter
from pathlib import Path
from typing import Any

from .core import (
    DEFAULT_TAXONOMY_STATUS,
    DEFAULT_TAXONOMY_VERSION,
    STATISTICS_VERSION,
    build_report,
    normalize_quarter_row,
    period_sort_key,
    previous_quarter,
    stable_city_key,
    volume_grade,
)
from .gold import (
    build_map_index,
    file_sha256,
    normalize_map_row,
    publish_gold_snapshot,
    snapshot_id_from_inputs,
    staged_gold_output,
    write_parquet,
)

PHASE0_INPUTS = (
    "inventories/city_inventory.csv",
    "inventories/city_quarter_coverage.csv",
    "inventories/report_readiness.csv",
    "inventories/city_quarter_benchmarks.csv",
    "inventories/report_readiness_summary.json",
)


def _read_csv(path: Path) -> list[dict[str, str]]:
    with path.open(encoding="utf-8-sig", newline="") as handle:
        return list(csv.DictReader(handle))


def _as_bool(value: Any) -> bool:
    return str(value).strip().lower() in {"1", "true", "yes"}


def _source_inputs(phase0_dir: Path) -> list[dict[str, Any]]:
    inputs = []
    for relative in PHASE0_INPUTS:
        path = phase0_dir / relative
        if not path.is_file():
            raise FileNotFoundError(f"required Phase 0 aggregate not found: {path}")
        inputs.append({
            "path": relative,
            "sha256": file_sha256(path),
            "bytes": path.stat().st_size,
            "role": "read_only_phase0_aggregate",
        })
    return inputs


def build_phase0_gold(
    phase0_dir: Path | str,
    output_dir: Path | str,
    *,
    generated_at: str,
    snapshot_id: str | None = None,
    taxonomy_version: str | None = DEFAULT_TAXONOMY_VERSION,
) -> dict[str, Any]:
    """Create city-quarter/map parquet plus release metadata from real aggregates."""

    phase0 = Path(phase0_dir)
    output = Path(output_dir)
    inventories = phase0 / "inventories"
    inventory = _read_csv(inventories / "city_inventory.csv")
    coverage = _read_csv(inventories / "city_quarter_coverage.csv")
    readiness = _read_csv(inventories / "report_readiness.csv")
    benchmark_rows = _read_csv(inventories / "city_quarter_benchmarks.csv")
    readiness_summary = json.loads((inventories / "report_readiness_summary.json").read_text(encoding="utf-8"))

    inputs = _source_inputs(phase0)
    for item, rows in zip(inputs, (inventory, coverage, readiness, benchmark_rows, readiness_summary)):
        item["rows"] = len(rows) if isinstance(rows, list) else None
    data_snapshot_id = snapshot_id or snapshot_id_from_inputs(inputs, prefix="phase0")
    latest_date = max(
        (row["last_message_date"] for row in inventory if row.get("last_message_date")),
        default="1970-01-01",
    )
    observation_cutoff = {
        "as_of": f"{latest_date}T23:59:59+08:00",
        "precision": "date",
        "time_zone": "Asia/Shanghai",
        "basis": "Phase0 city_inventory中最新可解析来件日期；仅日期精度，不代表抓取截止时刻。",
    }

    city_keys = {
        (row["province"], row["city"]): stable_city_key(row["province"], row["city"], namespace="phase0")
        for row in inventory
    }
    readiness_map = {
        (row["province_claim"], row["city_claim"], row["quarter"]): row
        for row in readiness
    }
    benchmark_map = {row["quarter"]: row for row in benchmark_rows}
    coverage_effective = {
        (row["province_claim"], row["city_claim"], row["period"]): int(row["candidate_records"])
        for row in coverage
    }

    normalized: list[dict[str, Any]] = []
    for cov in sorted(coverage, key=lambda row: (row["city_claim"], row["province_claim"], period_sort_key(row["period"]))):
        key = (cov["province_claim"], cov["city_claim"], cov["period"])
        ready = readiness_map.get(key)
        candidate = int(cov["candidate_records"])
        effective = int(ready["candidate_effective_records"]) if ready else candidate
        raw = int(ready["raw_non_backup_records"]) if ready else candidate
        quarter = cov["period"]
        prior = previous_quarter(quarter)
        prior_effective = (
            int(ready["previous_quarter_effective_records"])
            if ready
            else coverage_effective.get((cov["province_claim"], cov["city_claim"], prior), 0)
        )
        benchmark = benchmark_map.get(quarter)
        benchmark_json = None
        if benchmark:
            benchmark_json = {
                "type": "sample_city_unweighted",
                "city_count": int(benchmark["observed_city_count"]),
                "population_representative": _as_bool(benchmark["population_representative"]),
                "notes": benchmark["notes"],
                "quarter": quarter,
                "unweighted_sample_city_mean": float(benchmark["unweighted_sample_city_mean"]),
                "sample_city_median": float(benchmark["sample_city_median"]),
            }
        source_coverage = {
            "basis": "phase0_aggregate",
            "city_identity": "path_claim",
            "coverage_status": "partial" if effective > 0 else "insufficient",
            "national_frame_available": False,
            "source_file_count": int(cov["source_file_count"]),
            "platform_count": int(cov["platform_claim_count"]),
            "notes": cov["notes"],
        }
        warnings = [
            "Phase0候选唯一记录口径尚未作为正式清洗验收口径。",
            "城市名为路径声称；官方区划编码与真实诉求发生地未确认。",
            "Phase0未提供可用语义标签，top_issues与城市特征为空。",
            "Phase0聚合未提供回复部门清单与可审核典型声音。",
            "基准仅为当前数据集样本城市非加权均值，不是全国人口代表性口径。",
        ]
        row = normalize_quarter_row({
            "city_code": city_keys[(cov["province_claim"], cov["city_claim"])],
            "admin_code": None,
            "city_name": cov["city_claim"],
            "province_name": cov["province_claim"],
            "city_level": "other",
            "confirmation": "path_claim",
            "quarter": quarter,
            "raw_records": raw,
            "effective_records": effective,
            "records_with_reply": int(ready["records_with_reply"]) if ready else 0,
            "classified_records": 0,
            "unclassified_records": effective,
            "classification_coverage": 0.0,
            "classification_status": "not_run",
            "taxonomy_version": taxonomy_version,
            "taxonomy_status": DEFAULT_TAXONOMY_STATUS if taxonomy_version else "unknown",
            "classification_model_version": None,
            "statistics_version": STATISTICS_VERSION,
            "data_snapshot_id": data_snapshot_id,
            "source_file_count": int(cov["source_file_count"]),
            "platform_count": int(cov["platform_claim_count"]),
            "platforms": [],
            "coverage_status": source_coverage["coverage_status"],
            "volume_grade": ready["volume_grade"] if ready else volume_grade(effective),
            "source_coverage_json": source_coverage,
            "quality_flags": warnings,
            "report_status": "descriptive" if effective > 0 else "unavailable",
            "unavailable_reason": None if effective > 0 else ("scanned_zero_not_zero_appeals" if candidate == 0 else "no_effective_records"),
            "comparison_reason": None,
            "review_status": "pending",
            "previous_quarter": prior,
            "previous_quarter_records": prior_effective,
            "benchmark_json": benchmark_json,
            "category_counts_json": [],
            "department_counts_json": [],
            "typical_voices_json": [],
            "mapping_version": None,
            "pipeline_version": "phase0-audit-aggregates",
            "report_version": "1.1.0",
        })
        normalized.append(row)

    normalized.sort(key=lambda row: (row["city_code"], period_sort_key(row["quarter"])))
    by_key = {(row["city_code"], row["quarter"]): row for row in normalized}
    for row in normalized:
        prior = by_key.get((row["city_code"], row["previous_quarter"])) if row["previous_quarter"] else None
        row["report_json"] = build_report(
            row,
            generated_at=generated_at,
            observation_cutoff=observation_cutoff,
            previous_row=prior,
        )

    map_rows: list[dict[str, Any]] = []
    for inv in sorted(inventory, key=lambda row: (row["province"], row["city"])):
        candidate = int(inv["candidate_unique_records"])
        unknown_dates = int(inv["unknown_message_date_records"])
        if candidate > 0 and unknown_dates == candidate:
            coverage_status = "unknown_time"
        elif candidate > 0:
            coverage_status = "has_data"
        else:
            coverage_status = "scanned_zero"
        source_coverage = {
            "basis": "phase0_aggregate",
            "city_identity": "path_claim",
            "coverage_status": "partial" if candidate > 0 else "insufficient",
            "national_frame_available": False,
            "source_file_count": int(inv["source_file_count"]),
            "platform_count": int(inv["platform_claim_count"]),
            "notes": inv["notes"],
        }
        map_rows.append({
            "city_code": city_keys[(inv["province"], inv["city"])],
            "city_key": city_keys[(inv["province"], inv["city"])],
            "admin_code": None,
            "city_name": inv["city"],
            "province_name": inv["province"],
            "city_level": inv["admin_level_claim"],
            "confirmation": "path_claim",
            "record_count": candidate,
            "earliest_message_date": inv["first_message_date"] or None,
            "latest_message_date": inv["last_message_date"] or None,
            "platform_count": int(inv["platform_claim_count"]),
            "source_file_count": int(inv["source_file_count"]),
            "unknown_date_records": unknown_dates,
            "coverage_status": coverage_status,
            "quality_flags": [
                "city_identity_path_claim",
                "no_national_city_denominator",
                "semantic_labels_not_available",
                *(["unknown_message_date_records"] if unknown_dates else []),
            ],
            "report_available": False,
            "source_coverage_json": source_coverage,
            "centroid": None,
            "bounds": None,
            "mapping_version": None,
            "pipeline_version": "phase0-audit-aggregates",
        })

    release: dict[str, Any] = {
        "schema_version": "1.1.0",
        "data_snapshot_id": data_snapshot_id,
        "snapshot_kind": "phase0_descriptive_prototype",
        "generated_at": generated_at,
        "observation_cutoff": observation_cutoff,
        "statistics_version": STATISTICS_VERSION,
        "taxonomy_version": taxonomy_version,
        "taxonomy_status": DEFAULT_TAXONOMY_STATUS if taxonomy_version else "unknown",
        "classification_model_version": None,
        "pipeline_version": "phase0-audit-aggregates",
        "mapping_version": None,
        "city_frame_source": "Phase0 city_inventory.csv（仅path_claim；未提供全国城市分母框架）",
        "national_frame_available": False,
        "source_file_count": sum(int(row["source_file_count"]) for row in inventory),
        "platform_count": sum(int(row["platform_claim_count"]) for row in inventory),
        "source_inputs": inputs,
        "counts": {
            "cities": len(map_rows),
            "city_quarter_rows": len(normalized),
            "descriptive_reports": sum(row["report_status"] == "descriptive" for row in normalized),
            "unavailable_reports": sum(row["report_status"] == "unavailable" for row in normalized),
            "full_reports": 0,
            "invalid_current_reports": sum(row["report_status"] == "invalid_current" for row in normalized),
        },
        "phase0_readiness_summary": readiness_summary,
        "limitations": [
            "Phase0城市名均为路径声称，admin_code为空；city_code是稳定内部键。",
            "Phase0候选有效记录口径未作为正式清洗验收口径。",
            "没有语义分类结果，因此不输出议题占比、城市特征或语义跨期变化。",
            "平台与回复部门只有计数或缺省，不补造名称。",
            "地图索引不包含坐标或边界；未列出城市不能判定为零诉求。",
            "observation_cutoff来自最新可解析来件日期，仅日期精度。",
        ],
        "read_only": True,
        "raw_data_scanned": False,
        "llm_called": False,
    }

    index = build_map_index([normalize_map_row(row, release) for row in map_rows], normalized, release)

    summary = {
        "data_snapshot_id": data_snapshot_id,
        "snapshot_kind": release["snapshot_kind"],
        "generated_at": generated_at,
        "observation_cutoff": observation_cutoff,
        "source_inputs": inputs,
        "counts": release["counts"],
        "map_coverage_summary": index["coverage_summary"],
        "report_status_counts": dict(Counter(row["report_status"] for row in normalized)),
        "comparison_reason_counts": dict(Counter(row["report_json"]["comparison_reason"] for row in normalized)),
        "output_dir": str(output),
        "read_only_inputs": True,
        "raw_data_scanned": False,
        "llm_called": False,
    }
    with staged_gold_output(output) as staging:
        write_parquet(staging / "city_quarter" / "city_quarter.parquet", normalized)
        write_parquet(staging / "map_index" / "map_index.parquet", index["cities"])
        publish_gold_snapshot(staging, output, release, summary)
    return {
        "release": release,
        "map_index": index,
        "quarter_rows": normalized,
        "map_rows": index["cities"],
        "summary": summary,
    }


__all__ = ["PHASE0_INPUTS", "build_phase0_gold"]
