"""Repackage pipeline gold aggregates without reading raw data or running models."""

from __future__ import annotations

import json
import os
from pathlib import Path
from typing import Any

import polars as pl

from .core import STATISTICS_VERSION, build_report, normalize_quarter_row, parse_json_value, row_is_invalid_current
from .gold import (
    build_map_index,
    file_sha256,
    normalize_map_row,
    publish_gold_snapshot,
    read_parquet_rows,
    snapshot_id_from_inputs,
    staged_gold_output,
    write_parquet,
)


def _read_input_gold(input_dir: Path) -> tuple[dict[str, Any], list[dict[str, Any]], list[dict[str, Any]], list[dict[str, Any]]]:
    release_path = input_dir / "release.json"
    quarter_files = sorted((input_dir / "city_quarter").glob("*.parquet"))
    map_files = sorted((input_dir / "map_index").glob("*.parquet"))
    if not quarter_files or not map_files:
        raise FileNotFoundError("pipeline gold requires city_quarter/*.parquet and map_index/*.parquet")
    release = json.loads(release_path.read_text(encoding="utf-8")) if release_path.is_file() else {}
    upstream_manifest_path = input_dir.parent / "releases" / "release_manifest.json"
    upstream_catalog_path = input_dir.parent / "releases" / "catalog.parquet"
    if upstream_manifest_path.is_file():
        upstream_manifest = json.loads(upstream_manifest_path.read_text(encoding="utf-8"))
        release = {**upstream_manifest, **release}
        release["upstream_release_manifest"] = upstream_manifest
        release["upstream_release_manifest_path"] = "../releases/release_manifest.json"
    quarter_rows = [row for path in quarter_files for row in read_parquet_rows(path)]
    map_rows = [row for path in map_files for row in read_parquet_rows(path)]
    file_items: list[tuple[Path, str]] = []
    if release_path.is_file():
        file_items.append((release_path, "read_only_pipeline_gold"))
    if upstream_manifest_path.is_file():
        file_items.append((upstream_manifest_path, "pipeline_release_manifest"))
    if upstream_catalog_path.is_file():
        file_items.append((upstream_catalog_path, "pipeline_release_catalog"))
    file_items.extend((path, "read_only_pipeline_gold") for path in quarter_files + map_files)
    inputs = [
        {
            "path": os.path.relpath(path, input_dir).replace("\\", "/"),
            "sha256": file_sha256(path),
            "bytes": path.stat().st_size,
            "role": role,
        }
        for path, role in file_items
    ]
    return release, quarter_rows, map_rows, inputs


def _release_index_quality(input_dir: Path) -> dict[str, Any]:
    index_path = input_dir.parent / "releases" / "current_message_index.parquet"
    if not index_path.is_file():
        return {}
    future = pl.col("quality_flags").list.contains("future_message_date").fill_null(False)
    frame = (
        pl.scan_parquet(index_path)
        .select(["message_date", "quality_flags"])
        .select(
            pl.col("message_date").max().alias("max_observed_message_date"),
            pl.when(~future).then(pl.col("message_date")).otherwise(None).max().alias("max_non_future_message_date"),
            future.sum().alias("future_date_records"),
        )
        .collect()
        .to_dicts()[0]
    )
    return {
        "max_observed_message_date": frame["max_observed_message_date"].isoformat() if frame["max_observed_message_date"] else None,
        "max_non_future_message_date": frame["max_non_future_message_date"].isoformat() if frame["max_non_future_message_date"] else None,
        "future_date_records": int(frame["future_date_records"] or 0),
    }


def _coerce_cutoff(value: Any, latest_date: str) -> dict[str, Any]:
    if isinstance(value, dict) and value.get("as_of"):
        as_of = str(value["as_of"])
        has_time = "T" in as_of
        if not has_time:
            as_of = f"{as_of}T23:59:59+08:00"
            precision = "date"
        else:
            precision = str(value.get("precision", "datetime"))
        if precision not in {"date", "datetime"}:
            precision = "datetime" if has_time else "date"
        basis = str(value.get("basis", "pipeline gold observation_cutoff"))
        if not has_time and "日期上限" not in basis:
            basis += "；源值仅日期，as_of补至当日23:59:59作为日期上限。"
        return {
            "as_of": as_of,
            "precision": precision,
            "time_zone": "Asia/Shanghai",
            "basis": basis,
        }
    if value:
        text = str(value)
        has_time = "T" in text
        as_of = text if has_time else f"{text}T23:59:59+08:00"
        return {
            "as_of": as_of,
            "precision": "datetime" if has_time else "date",
            "time_zone": "Asia/Shanghai",
            "basis": (
                "pipeline gold observation_cutoff（源值含时间）"
                if has_time
                else "pipeline gold observation_cutoff；源值仅日期，as_of补至当日23:59:59作为日期上限。"
            ),
        }
    return {
        "as_of": f"{latest_date}T23:59:59+08:00",
        "precision": "date",
        "time_zone": "Asia/Shanghai",
        "basis": "pipeline gold 最大可解析消息/回复日期；仅日期精度，as_of补至当日23:59:59作为日期上限。",
    }


def build_pipeline_gold(
    input_dir: Path | str,
    output_dir: Path | str,
    *,
    generated_at: str,
    snapshot_id: str | None = None,
    statistics_version: str = STATISTICS_VERSION,
) -> dict[str, Any]:
    """Copy/normalize precomputed pipeline aggregates into an API snapshot."""

    source = Path(input_dir)
    output = Path(output_dir)
    if source.resolve() == output.resolve():
        raise ValueError("pipeline gold output must differ from input; inputs are read-only")
    base_release, raw_quarters, raw_cities, inputs = _read_input_gold(source)
    index_quality = _release_index_quality(source)
    data_snapshot_id = snapshot_id or base_release.get("data_snapshot_id") or snapshot_id_from_inputs(inputs, prefix="pipeline")

    quarter_rows = [normalize_quarter_row(row) for row in raw_quarters]
    for row in quarter_rows:
        row["data_snapshot_id"] = data_snapshot_id
        row["statistics_version"] = statistics_version
    quarter_rows.sort(key=lambda row: (row["city_code"], row["quarter"] == "unknown_quarter", row["quarter"]))

    date_candidates: list[str] = []
    cutoff_candidates: list[str] = []
    valid_cutoff_candidates: list[str] = []
    row_future_records: list[int] = []
    for row in raw_cities:
        for key in ("latest_message_date", "last_message_date"):
            if row.get(key):
                date_candidates.append(str(row[key])[:10])
    for row in raw_quarters:
        quality_counts = parse_json_value(row.get("quality_flag_counts_json"), {})
        if not isinstance(quality_counts, dict):
            quality_counts = {}
        future_count = int(quality_counts.get("future_message_date", 0) or 0)
        row_future_records.append(future_count)
        if row.get("observation_cutoff"):
            value = row["observation_cutoff"]
            cutoff_text = str(value.get("as_of") if isinstance(value, dict) and value.get("as_of") else value)
            cutoff_candidates.append(cutoff_text)
            if future_count == 0:
                valid_cutoff_candidates.append(cutoff_text)
            date_candidates.append(cutoff_text[:10])
    latest_date = max(date_candidates, default="1970-01-01")
    max_observed_message_date = (
        base_release.get("max_observed_message_date")
        or index_quality.get("max_observed_message_date")
        or max((row["last_message_date"] for row in quarter_rows if row.get("last_message_date")), default=None)
    )
    max_non_future_message_date = base_release.get("max_non_future_message_date") or index_quality.get("max_non_future_message_date")
    future_date_records = base_release.get("future_date_records", index_quality.get("future_date_records", sum(row_future_records)))
    cutoff_value = base_release.get("observation_cutoff")
    cutoff_method = "release_manifest"
    if cutoff_value is None and max_non_future_message_date:
        cutoff_value = {
            "as_of": max_non_future_message_date,
            "basis": "release index中quality_flags不含future_message_date的最大message_date；作为有效覆盖日期上限。",
        }
        cutoff_method = "current_message_index_quality_flags"
    if cutoff_value is None and valid_cutoff_candidates:
        cutoff_value = {
            "as_of": max(valid_cutoff_candidates),
            "basis": "city_quarter中无future_message_date行的最大observation_cutoff；混合行可能低估有效日期上限。",
        }
        cutoff_method = "city_quarter_row_level_exclusion"
    if cutoff_value is None and cutoff_candidates:
        cutoff_value = {
            "as_of": max(cutoff_candidates),
            "basis": "city_quarter最大observation_cutoff；缺少可用于排除future_message_date的release index。",
        }
        cutoff_method = "city_quarter_max_unfiltered"
    observation_cutoff = _coerce_cutoff(cutoff_value, latest_date)
    cutoff_after_generated_at = observation_cutoff["as_of"][:10] > generated_at[:10]
    future_date_quarter_rows = sum(count > 0 for count in row_future_records)

    taxonomy_version = base_release.get("taxonomy_version")
    if taxonomy_version is None:
        taxonomy_version = next((row.get("taxonomy_version") for row in quarter_rows if row.get("taxonomy_version")), None)
    taxonomy_status = base_release.get("taxonomy_status", "candidate" if taxonomy_version else "unknown")
    classification_model_version = base_release.get("classification_model_version")
    if classification_model_version is None:
        classification_model_version = next((row.get("classification_model_version") for row in quarter_rows if row.get("classification_model_version")), None)

    release: dict[str, Any] = {
        **base_release,
        "schema_version": "1.1.0",
        "data_snapshot_id": data_snapshot_id,
        "snapshot_kind": "pipeline_gold",
        "generated_at": generated_at,
        "observation_cutoff": observation_cutoff,
        "observation_cutoff_after_generated_at": cutoff_after_generated_at,
        "max_observed_message_date": max_observed_message_date,
        "max_non_future_message_date": observation_cutoff["as_of"][:10],
        "future_date_records": int(future_date_records or 0),
        "cutoff_computation": {
            "method": cutoff_method,
            "release_index_path": "../releases/current_message_index.parquet" if index_quality else None,
            "note": "只读取预计算release index的message_date/quality_flags元数据列；服务运行时不扫描。",
        },
        "statistics_version": statistics_version,
        "taxonomy_version": taxonomy_version,
        "taxonomy_status": taxonomy_status,
        "classification_model_version": classification_model_version,
        "city_frame_source": base_release.get("city_frame_source", "pipeline gold/map_index/*.parquet"),
        "national_frame_available": bool(base_release.get("national_frame_available", False)),
        "source_inputs": inputs,
        "counts": {
            "cities": len(raw_cities),
            "city_quarter_rows": len(quarter_rows),
            "descriptive_reports": sum(row["effective_records"] > 0 for row in quarter_rows),
            "unavailable_reports": sum(row["effective_records"] == 0 for row in quarter_rows),
            "full_reports": sum(row.get("report_status") == "full" for row in quarter_rows),
        },
        "limitations": [
            "服务只读取预计算gold聚合，不读取原始数据、不调用LLM。",
            "分类字段缺失时按not_run/descriptive门禁处理，不猜测议题占比。",
            "未列出城市与扫描为零均不能解释为真实零诉求。",
        ],
        "read_only": True,
        "raw_data_scanned": False,
        "llm_called": False,
    }
    if cutoff_after_generated_at:
        release["limitations"].append("observation_cutoff晚于快照生成日期；源数据可能包含未来日期异常，未擅自截断。")
    if future_date_records:
        release["limitations"].append("源数据包含future_message_date记录；原值保留，observation_cutoff排除这些记录。")
    release["source_file_count"] = sum(int(city.get("source_file_count") or 0) for city in raw_cities)
    release["platform_count"] = sum(int(city.get("platform_count") or 0) for city in raw_cities)

    lookup = {(row["city_code"], row["quarter"]): row for row in quarter_rows}
    for row in quarter_rows:
        prior = lookup.get((row["city_code"], row["previous_quarter"])) if row["previous_quarter"] else None
        precomputed = parse_json_value(row.get("report_json"), None)
        required = {
            "schema_version", "report_period", "observation_cutoff", "data_snapshot_id", "source_coverage",
            "statistics_version", "classification_coverage", "classified_records", "unclassified_records",
            "classification_status", "report_status", "unavailable_reason", "benchmark_denominator",
            "comparison_reason", "temporal_status",
        }
        if (
            not row_is_invalid_current(row, observation_cutoff)
            and isinstance(precomputed, dict)
            and required.issubset(precomputed)
            and precomputed.get("schema_version") == "1.1.0"
            and precomputed.get("quarter") == row["quarter"]
            and isinstance(precomputed.get("quality"), dict)
            and "future_date_records" in precomputed["quality"]
            and "max_observed_message_date" in precomputed["quality"]
        ):
            report = precomputed
            report["data_snapshot_id"] = data_snapshot_id
        else:
            report = build_report(
                row,
                generated_at=generated_at,
                observation_cutoff=observation_cutoff,
                previous_row=prior,
            )
        row["report_json"] = report
        row["report_status"] = report["report_status"]
        row["unavailable_reason"] = report["unavailable_reason"]
        row["comparison_reason"] = report["comparison_reason"]
    release["counts"] = {
        "cities": len(raw_cities),
        "city_quarter_rows": len(quarter_rows),
        "descriptive_reports": sum(row["report_status"] == "descriptive" for row in quarter_rows),
        "unavailable_reports": sum(row["report_status"] == "unavailable" for row in quarter_rows),
        "full_reports": sum(row["report_status"] == "full" for row in quarter_rows),
        "invalid_current_reports": sum(row["report_status"] == "invalid_current" for row in quarter_rows),
        "future_dated_quarter_rows": future_date_quarter_rows,
    }

    city_rows = [normalize_map_row(row, release) for row in raw_cities]
    index = build_map_index(city_rows, quarter_rows, release)
    summary = {
        "data_snapshot_id": data_snapshot_id,
        "snapshot_kind": release["snapshot_kind"],
        "generated_at": generated_at,
        "observation_cutoff": observation_cutoff,
        "source_inputs": inputs,
        "counts": release["counts"],
        "map_coverage_summary": index["coverage_summary"],
        "output_dir": str(output),
        "read_only_inputs": True,
        "raw_data_scanned": False,
        "llm_called": False,
    }
    with staged_gold_output(output) as staging:
        write_parquet(staging / "city_quarter" / "city_quarter.parquet", quarter_rows)
        write_parquet(staging / "map_index" / "map_index.parquet", index["cities"])
        publish_gold_snapshot(staging, output, release, summary)
    return {"release": release, "map_index": index, "quarter_rows": quarter_rows, "map_rows": index["cities"], "summary": summary}


__all__ = ["build_pipeline_gold"]
