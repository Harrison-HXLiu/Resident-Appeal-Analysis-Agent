"""Phase 3 team-facing service contracts.

Every response is JSON-safe, aggregate-only, and omits resident text, internal
absolute paths, credentials, and audit internals. Implementations cover the
approved Phase 3 pilot boundary; crawler capture and cleaning stay with the
existing Phase 2.6 baseline and are exposed as contract-only operations.
"""
from __future__ import annotations

import hashlib
import json
import re
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Mapping, Sequence

import polars as pl

from ..reporting.fact_packs import (
    build_city_quarter_fact_pack,
    build_national_fact_pack,
    validate_fact_pack,
)
from ..statistics.engine import (
    DEFAULT_MIN_CELL,
    PROVINCE_BY_PREFIX,
    STATISTICS_ENGINE_VERSION,
    TAXONOMY_VERSION_PENDING,
)

INTERFACE_VERSION = "phase3-team-interface-1.0.0"
TAXONOMY_VERSION = "phase3-candidate-1.0.0"
AGENT_ROOT = Path(__file__).resolve().parents[6]
PHASE3 = AGENT_ROOT / "_phase3_classification_statistics"
DEFAULT_STATS = PHASE3 / "statistics_results"
TASKS = PHASE3 / "interface_tasks"
EXPORTS = PHASE3 / "interface_exports"
RESULTS = PHASE3 / "interface_results"

TASK_ID_PATTERN = re.compile(r"^[0-9a-f]{16}$")
EXPORT_NAME_PATTERN = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]*\.parquet$")
PUBLIC_METRIC_IDS = {
    "current_message_identities",
    "distinct_message_ids",
    "valid_text_messages",
    "valid_dated_messages",
    "future_date_messages",
    "within_cutoff_dated_messages",
    "valid_source_city_messages",
    "reply_information_messages",
    "reply_information_coverage",
    "classified_messages",
    "city_count",
    "province_count",
}

ERROR_CODES = {
    "INVALID_REQUEST": "Request does not satisfy the interface schema.",
    "SCHEMA_VALIDATION_FAILED": "Batch records failed the canonical ingest schema.",
    "MISSING_ARTIFACT": "Required statistics or task artifact is absent.",
    "UNAUTHORIZED_DATA": "Request would expose unauthorized raw or resident text.",
    "VERSION_MISMATCH": "Artifact versions do not match the pinned interface contract.",
    "NOT_AVAILABLE": "Requested metric is unavailable in the current RC2 snapshot.",
    "FORMAL_OUTPUT_FORBIDDEN": "Formal national classification/report output is not approved.",
}


class InterfaceError(Exception):
    def __init__(self, code: str, detail: str = ""):
        if code not in ERROR_CODES:
            raise ValueError(f"unknown interface error code: {code}")
        self.code = code
        self.detail = detail
        super().__init__(f"{code}: {detail}")


def _error(code: str, detail: str = "") -> dict[str, Any]:
    return {"status": "error", "error_code": code, "message": ERROR_CODES[code], "detail": detail}


def _ok(data: Mapping[str, Any]) -> dict[str, Any]:
    return {"status": "ok", "interface_version": INTERFACE_VERSION, "data": dict(data)}


def _root(path: Path | str | None) -> Path:
    return AGENT_ROOT if path is None else Path(path)


def _task_path(root: Path, task_id: str) -> Path:
    return root / "_phase3_classification_statistics" / "interface_tasks" / f"{task_id}.json"


def register_incremental_batch(request: Mapping[str, Any], root: Path | str | None = None) -> dict[str, Any]:
    """Validate an incremental crawler batch against the canonical ingest schema.

    This records a validation task only. It does not capture, clean, or publish data.
    """
    base = _root(root)
    records = request.get("records")
    if not isinstance(records, list) or not records:
        return _error("INVALID_REQUEST", "records must be a non-empty list")
    if any(("content" in record or "title" in record) and record.get("synthetic") is not True for record in records):
        # Masked/raw resident text must never be posted to this interface.
        return _error("UNAUTHORIZED_DATA", "non-synthetic resident text is not accepted")
    schema_path = Path(__file__).resolve().parents[3] / "schemas" / "ingest_batch.schema.json"
    schema = json.loads(schema_path.read_text(encoding="utf-8"))
    try:
        import jsonschema
    except Exception as exc:  # pragma: no cover - environment guard
        raise InterfaceError("NOT_AVAILABLE", f"jsonschema unavailable: {type(exc).__name__}") from exc
    validator = jsonschema.Draft202012Validator(schema)
    errors: list[str] = []
    for index, record in enumerate(records):
        for issue in validator.iter_errors(record):
            errors.append(f"record[{index}].{'.'.join(str(part) for part in issue.path)}: {issue.message}")
            if len(errors) >= 20:
                break
        if len(errors) >= 20:
            break
    task_id = hashlib.sha256(
        json.dumps(request, ensure_ascii=False, sort_keys=True, default=str).encode("utf-8")
    ).hexdigest()[:16]
    status = "REJECTED_SCHEMA" if errors else "VALIDATED_AWAITING_PIPELINE"
    task = {
        "task_id": task_id,
        "task_type": "incremental_batch_validation",
        "status": status,
        "record_count": len(records),
        "schema_errors": errors,
        "cleaning_status": "NOT_EXECUTED_PHASE3_BOUNDARY",
        "created_at": datetime.now(timezone.utc).isoformat(),
        "raw_text_stored": False,
    }
    path = _task_path(base, task_id)
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(task, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    if errors:
        return _error("SCHEMA_VALIDATION_FAILED", f"task {task_id} rejected with {len(errors)} schema error(s)")
    return _ok({**task, "task_ref": task_id})


def clean_and_validate_batch(task_id: str, root: Path | str | None = None) -> dict[str, Any]:
    if not TASK_ID_PATTERN.fullmatch(str(task_id)):
        return _error("INVALID_REQUEST", "task_id must be a 16-character hex identifier")
    base = _root(root)
    path = _task_path(base, task_id)
    if not path.is_file():
        return _error("MISSING_ARTIFACT", f"unknown task {task_id}")
    task = json.loads(path.read_text(encoding="utf-8"))
    if task["status"] == "REJECTED_SCHEMA":
        return _error("SCHEMA_VALIDATION_FAILED", "see stored task schema_errors")
    return _ok({
        "task_id": task_id,
        "status": "CONTRACT_ONLY_CLEANING_NOT_EXECUTED",
        "cleaning_version": "rads-cleaning-1.0-candidate (read-only Phase 2.6 baseline)",
        "schema_validated_records": task["record_count"],
        "note": "Cleaning and candidate publication remain Phase 2.6 pipeline responsibilities.",
    })


def list_candidate_versions(root: Path | str | None = None) -> dict[str, Any]:
    base = _root(root)
    candidates = []
    for name in ("_phase3_classification_statistics", "warehouse/releases", "warehouse/gold"):
        directory = base / name
        if not directory.is_dir():
            continue
        for child in sorted(directory.iterdir()):
            if child.is_dir():
                candidates.append({"artifact": child.name, "category": name, "versioned": True})
    return _ok({"candidates": candidates[:200], "count": min(len(candidates), 200)})


def export_classification_inputs(
    limit: int = 1000,
    root: Path | str | None = None,
    output_name: str = "classification_input_export.parquet",
) -> dict[str, Any]:
    if limit <= 0:
        return _error("INVALID_REQUEST", "limit must be positive")
    if not EXPORT_NAME_PATTERN.fullmatch(str(output_name)) or ".." in str(output_name):
        return _error("INVALID_REQUEST", "output_name must be a plain .parquet filename")
    base = _root(root)
    overlay = base / "_phase26_recovery_v2" / "overlay" / "rads_phase2_overlay_v2"
    if not overlay.is_dir():
        return _error("MISSING_ARTIFACT", "masked overlay not present")
    columns = ["message_id", "title_masked", "content_masked", "privacy_version", "city_code",
               "post_date", "ctype_raw", "classification_input_hash"]
    frame = (
        pl.scan_parquet(str(overlay / "**" / "*.parquet"))
        .select(columns)
        .head(limit)
        .collect(engine="streaming")
    )
    target = base / "_phase3_classification_statistics" / "interface_exports" / output_name
    target.parent.mkdir(parents=True, exist_ok=True)
    frame.write_parquet(target)
    export_id = hashlib.sha256(target.read_bytes()).hexdigest()[:16]
    return _ok({
        "export_id": export_id,
        "rows": frame.height,
        "fields": columns,
        "privacy_version": sorted(set(frame.get_column("privacy_version").drop_nulls().to_list())),
        "status": "PILOT_EXPORT_PENDING_APPROVAL",
        "contains_masked_resident_text": True,
        "contains_raw_text": False,
        "sensitive_handling": "CONTROLLED_LOCAL_FILE_ONLY",
        "distribution": "controlled_local_only",
    })


def writeback_classification_results(
    results_path: str | Path,
    root: Path | str | None = None,
) -> dict[str, Any]:
    base = _root(root)
    source = Path(results_path)
    if not source.is_file():
        return _error("MISSING_ARTIFACT", "results parquet not found")
    frame = pl.read_parquet(source)
    required = {"message_id", "topic_l1_id", "classification_status", "model_version", "taxonomy_version", "weak_label_only", "is_gold"}
    missing = required - set(frame.columns)
    if missing:
        return _error("VERSION_MISMATCH", f"results missing columns: {sorted(missing)}")
    if bool(frame["is_gold"].any()):
        return _error("FORMAL_OUTPUT_FORBIDDEN", "golden/approved flags are not permitted in pilot writeback")
    if not bool(frame["weak_label_only"].all()):
        return _error("FORMAL_OUTPUT_FORBIDDEN", "pilot writeback must be weak_label_only=true")
    taxonomy_values = {str(value) for value in frame["taxonomy_version"].drop_nulls().unique().to_list()}
    if taxonomy_values != {TAXONOMY_VERSION}:
        return _error("VERSION_MISMATCH", f"taxonomy_version must be exactly {TAXONOMY_VERSION}")
    if "formal_national_classification_authorized" in frame.columns and bool(frame["formal_national_classification_authorized"].any()):
        return _error("FORMAL_OUTPUT_FORBIDDEN", "formal national classification is not approved")
    target = base / "_phase3_classification_statistics" / "interface_results" / source.name
    target.parent.mkdir(parents=True, exist_ok=True)
    frame.write_parquet(target)
    result_id = hashlib.sha256(target.read_bytes()).hexdigest()[:16]
    return _ok({
        "result_id": result_id,
        "rows": frame.height,
        "status": "PILOT_WRITEBACK_ACCEPTED",
        "weak_label_only": True,
        "is_gold": False,
    })


def query_metric(
    metric_id: str,
    region_type: str,
    region_id: str | None = None,
    period: str | None = None,
    root: Path | str | None = None,
) -> dict[str, Any]:
    base = _root(root)
    stats = base / "_phase3_classification_statistics" / "statistics_results"
    summary_path = stats / "national_summary.json"
    if not summary_path.is_file():
        return _error("MISSING_ARTIFACT", "statistics results not generated")
    summary = json.loads(summary_path.read_text(encoding="utf-8"))
    value = None
    denominator = None
    status = "NOT_AVAILABLE"
    unavailable_reason = None
    if metric_id in PUBLIC_METRIC_IDS and metric_id in summary:
        value = summary[metric_id]
        denominator = summary.get("current_message_identities")
        status = "AVAILABLE"
    elif metric_id in {"platform", "department", "reply_interval"}:
        unavailable_reason = summary.get("unavailable_metrics", {}).get(metric_id, "NOT_AVAILABLE")
        status = "NOT_AVAILABLE"
    elif metric_id not in PUBLIC_METRIC_IDS:
        unavailable_reason = "METRIC_NOT_PUBLIC_OR_UNKNOWN"
    if metric_id == "current_message_identities":
        if region_type == "city" and region_id:
            frame = pl.read_csv(stats / "city_quarter_counts.csv", schema_overrides={"city_key": pl.Utf8, "quarter": pl.Utf8})
            cell = frame.filter(pl.col("city_key") == region_id)
            if period:
                cell = cell.filter(pl.col("quarter") == period)
            if cell.height:
                value = int(cell["message_count"].sum())
                denominator = value
                status = "AVAILABLE"
            else:
                value = None
                denominator = None
                status = "NO_DATA"
        elif region_type == "province" and region_id:
            frame = pl.read_csv(stats / "city_quarter_counts.csv", schema_overrides={"city_key": pl.Utf8, "quarter": pl.Utf8})
            if region_id.isdigit() and len(region_id) == 2:
                prefix = region_id
            else:
                prefix = next((p for p, name in PROVINCE_BY_PREFIX.items() if name == region_id), None)
            cell = frame.filter(pl.col("city_key").str.slice(0, 2) == prefix) if prefix else frame.head(0)
            if period:
                cell = cell.filter(pl.col("quarter") == period)
            if cell.height:
                value = int(cell["message_count"].sum())
                denominator = value
                status = "AVAILABLE"
            else:
                value = None
                denominator = None
                status = "NO_DATA"
        elif region_type == "national" and period:
            quarters = pl.read_csv(stats / "quarter_counts.csv", schema_overrides={"quarter": pl.Utf8})
            cell = quarters.filter(pl.col("quarter") == period)
            if cell.height:
                value = int(cell["message_count"][0])
                denominator = value
                status = "AVAILABLE"
                unavailable_reason = None
            else:
                value = None
                denominator = None
                status = "NO_DATA"
    return _ok({
        "metric_id": metric_id,
        "region_type": region_type,
        "region_id": region_id,
        "period": period,
        "value": value,
        "denominator": denominator,
        "status": status,
        "unavailable_reason": unavailable_reason,
        "statistics_version": STATISTICS_ENGINE_VERSION,
        "taxonomy_version": TAXONOMY_VERSION_PENDING,
        "approval_status": "PENDING_APPROVAL_DESCRIPTIVE_ONLY",
    })


def get_city_quarter_fact_pack(
    city_code: str,
    quarter: str,
    root: Path | str | None = None,
) -> dict[str, Any]:
    base = _root(root)
    stats = base / "_phase3_classification_statistics" / "statistics_results"
    if not (stats / "STATISTICS_ENGINE_MANIFEST.json").is_file():
        return _error("MISSING_ARTIFACT", "statistics results not generated")
    pack = build_city_quarter_fact_pack(stats, city_code, quarter)
    validate_fact_pack(pack)
    return _ok({"fact_pack": pack})


def get_national_fact_pack(root: Path | str | None = None) -> dict[str, Any]:
    base = _root(root)
    stats = base / "_phase3_classification_statistics" / "statistics_results"
    if not (stats / "STATISTICS_ENGINE_MANIFEST.json").is_file():
        return _error("MISSING_ARTIFACT", "statistics results not generated")
    pack = build_national_fact_pack(stats)
    validate_fact_pack(pack)
    return _ok({"fact_pack": pack})


def get_task_status(task_id: str, root: Path | str | None = None) -> dict[str, Any]:
    if not TASK_ID_PATTERN.fullmatch(str(task_id)):
        return _error("INVALID_REQUEST", "task_id must be a 16-character hex identifier")
    base = _root(root)
    path = _task_path(base, task_id)
    if not path.is_file():
        return _error("MISSING_ARTIFACT", f"unknown task {task_id}")
    task = json.loads(path.read_text(encoding="utf-8"))
    return _ok({"task": task})


def get_quality_status(root: Path | str | None = None) -> dict[str, Any]:
    base = _root(root)
    stats = base / "_phase3_classification_statistics" / "statistics_results"
    summary_path = stats / "national_summary.json"
    if not summary_path.is_file():
        return _error("MISSING_ARTIFACT", "statistics results not generated")
    summary = json.loads(summary_path.read_text(encoding="utf-8"))
    return _ok({
        "quality": summary.get("quality", {}),
        "validation": summary.get("validation", {}),
        "unavailable_metrics": summary.get("unavailable_metrics", {}),
        "statistics_version": STATISTICS_ENGINE_VERSION,
        "overlay_status": "BUILT_NOT_PUBLISHED",
        "approval_status": "PENDING_APPROVAL",
    })


__all__ = [
    "ERROR_CODES",
    "INTERFACE_VERSION",
    "InterfaceError",
    "clean_and_validate_batch",
    "export_classification_inputs",
    "get_city_quarter_fact_pack",
    "get_national_fact_pack",
    "get_quality_status",
    "get_task_status",
    "list_candidate_versions",
    "query_metric",
    "register_incremental_batch",
    "writeback_classification_results",
]
