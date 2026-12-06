"""Read/write helpers for immutable, precomputed gold aggregates."""

from __future__ import annotations

import hashlib
import json
import os
import re
import shutil
import tempfile
import uuid
from contextlib import contextmanager
from datetime import date, datetime
from pathlib import Path, PurePosixPath
from typing import Any, Iterable, Iterator, Mapping, Sequence

import polars as pl

from .core import (
    STATISTICS_VERSION,
    StatisticsError,
    build_city_summaries,
    canonical_json,
    is_period,
    normalize_quarter_row,
    parse_json_value,
    period_sort_key,
    proportion,
    report_url,
)


def file_sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for chunk in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def snapshot_id_from_inputs(inputs: Iterable[Mapping[str, Any]], *, prefix: str = "snapshot") -> str:
    material = [
        {"path": str(item.get("path", "")), "sha256": str(item.get("sha256", ""))}
        for item in sorted(inputs, key=lambda item: str(item.get("path", "")))
    ]
    digest = hashlib.sha256(canonical_json(material).encode("utf-8")).hexdigest()
    return f"{prefix}-{digest[:20]}"


def write_json(path: Path, value: Any) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(value, ensure_ascii=False, indent=2, sort_keys=True) + "\n", encoding="utf-8")


def source_manifest_sha256(inputs: Iterable[Mapping[str, Any]]) -> str:
    material = [
        {
            "path": str(item.get("path", "")),
            "sha256": str(item.get("sha256", "")),
            "bytes": int(item.get("bytes", 0)),
            "role": str(item.get("role", "")),
        }
        for item in sorted(inputs, key=lambda item: str(item.get("path", "")))
    ]
    return hashlib.sha256(canonical_json(material).encode("utf-8")).hexdigest()


def resolve_gold_dir(gold_dir: Path | str) -> Path:
    """Resolve an atomic CURRENT pointer, or use a legacy flat snapshot directory."""

    root = Path(gold_dir)
    pointer = root / "CURRENT"
    if not pointer.is_file():
        return root
    relative = pointer.read_text(encoding="utf-8").strip()
    if not relative:
        raise StatisticsError("gold CURRENT pointer is empty")
    target = (root / relative).resolve()
    versions = (root / ".snapshots").resolve()
    try:
        target.relative_to(versions)
    except ValueError as exc:
        raise StatisticsError("gold CURRENT pointer must stay inside .snapshots") from exc
    if not target.is_dir():
        raise StatisticsError(f"gold CURRENT snapshot does not exist: {target}")
    return target


def _validate_source_inputs(release: Mapping[str, Any]) -> list[Mapping[str, Any]]:
    inputs = release.get("source_inputs", [])
    if not isinstance(inputs, list):
        raise StatisticsError("release source_inputs must be an array")
    for item in inputs:
        if not isinstance(item, dict) or not item.get("path"):
            raise StatisticsError("release source_inputs entries require path")
        if not re.fullmatch(r"[0-9a-fA-F]{64}", str(item.get("sha256", ""))):
            raise StatisticsError(f"invalid source sha256 for {item['path']}")
        if not isinstance(item.get("bytes"), int) or item["bytes"] < 0:
            raise StatisticsError(f"invalid source bytes for {item['path']}")
    return inputs


def _artifact_entry(directory: Path, relative: str, role: str, rows: int) -> dict[str, Any]:
    path = directory / relative
    return {
        "path": relative,
        "role": role,
        "bytes": path.stat().st_size,
        "sha256": file_sha256(path),
        "rows": rows,
    }


def validate_gold_integrity(gold_dir: Path | str) -> tuple[Path, dict[str, Any]]:
    """Validate release/source metadata and immutable artifact hashes before parsing gold."""

    directory = resolve_gold_dir(gold_dir)
    release_path = directory / "release.json"
    if not release_path.is_file():
        raise StatisticsError(f"gold release metadata not found: {release_path}")
    release = json.loads(release_path.read_text(encoding="utf-8"))
    if not isinstance(release, dict):
        raise StatisticsError("release.json must contain a JSON object")
    inputs = _validate_source_inputs(release)
    expected_source_hash = release.get("source_manifest_sha256")
    if expected_source_hash is not None and expected_source_hash != source_manifest_sha256(inputs):
        raise StatisticsError("release source_manifest_sha256 does not match source_inputs")

    manifest = release.get("artifact_manifest")
    if manifest is None:
        return directory, release
    if not isinstance(manifest, dict) or not isinstance(manifest.get("files"), list):
        raise StatisticsError("release artifact_manifest.files must be an array")
    if not expected_source_hash:
        raise StatisticsError("versioned gold release requires source_manifest_sha256")
    entries = manifest["files"]
    roles: set[str] = set()
    paths: set[str] = set()
    row_counts: dict[str, int] = {}
    for entry in entries:
        if not isinstance(entry, dict):
            raise StatisticsError("artifact_manifest entries must be objects")
        relative = str(entry.get("path", ""))
        pure = PurePosixPath(relative)
        if not relative or pure.is_absolute() or ".." in pure.parts or "\\" in relative:
            raise StatisticsError(f"unsafe artifact path: {relative!r}")
        path = directory.joinpath(*pure.parts)
        if not path.is_file():
            raise StatisticsError(f"gold artifact missing: {relative}")
        if path.stat().st_size != entry.get("bytes"):
            raise StatisticsError(f"gold artifact size mismatch: {relative}")
        if file_sha256(path) != entry.get("sha256"):
            raise StatisticsError(f"gold artifact sha256 mismatch: {relative}")
        rows = pl.scan_parquet(path).select(pl.len()).collect().item()
        if rows != entry.get("rows"):
            raise StatisticsError(f"gold artifact row-count mismatch: {relative}")
        role = str(entry.get("role", ""))
        roles.add(role)
        paths.add(relative)
        row_counts[role] = rows
    if roles != {"city_quarter", "map_index"}:
        raise StatisticsError("artifact_manifest must contain city_quarter and map_index")
    actual = {
        path.relative_to(directory).as_posix()
        for pattern in ("city_quarter/*.parquet", "map_index/*.parquet")
        for path in directory.glob(pattern)
    }
    if actual != paths:
        raise StatisticsError("gold artifact files do not match artifact_manifest")
    counts = release.get("counts", {})
    if counts.get("city_quarter_rows") != row_counts["city_quarter"]:
        raise StatisticsError("release city_quarter_rows does not match artifact")
    if counts.get("cities") != row_counts["map_index"]:
        raise StatisticsError("release cities count does not match map_index artifact")
    return directory, release


@contextmanager
def staged_gold_output(output_dir: Path | str) -> Iterator[Path]:
    """Create a same-volume staging directory and remove it if publication fails."""

    output = Path(output_dir)
    output.parent.mkdir(parents=True, exist_ok=True)
    staging = Path(tempfile.mkdtemp(prefix=f".{output.name}.staging-", dir=output.parent))
    try:
        yield staging
    finally:
        if staging.exists():
            shutil.rmtree(staging, ignore_errors=True)


def publish_gold_snapshot(
    staging_dir: Path | str,
    output_dir: Path | str,
    release: Mapping[str, Any],
    summary: Mapping[str, Any],
) -> Path:
    """Seal a staged snapshot and atomically switch the CURRENT pointer."""

    staging = Path(staging_dir)
    output = Path(output_dir)
    output.mkdir(parents=True, exist_ok=True)
    original_release = release
    release = dict(release)
    release["source_manifest_sha256"] = source_manifest_sha256(release.get("source_inputs", []))
    release["artifact_manifest"] = {
        "schema_version": "1.1.0",
        "files": [
            _artifact_entry(staging, "city_quarter/city_quarter.parquet", "city_quarter", int(release["counts"]["city_quarter_rows"])),
            _artifact_entry(staging, "map_index/map_index.parquet", "map_index", int(release["counts"]["cities"])),
        ],
    }
    release["publication"] = {"mode": "versioned_atomic_pointer", "pointer": "CURRENT", "versions_dir": ".snapshots"}
    write_json(staging / "release.json", release)
    write_json(staging / "build_summary.json", {**summary, "output_dir": str(output)})
    validate_gold_integrity(staging)
    from .store import GoldStore

    GoldStore(staging)

    versions = output / ".snapshots"
    versions.mkdir(parents=True, exist_ok=True)
    safe_snapshot = re.sub(r"[^A-Za-z0-9_.-]", "_", str(release["data_snapshot_id"]))[:80]
    version_dir = versions / f"{safe_snapshot}-{uuid.uuid4().hex}"
    os.replace(staging, version_dir)

    pointer_tmp = output / f".CURRENT.{uuid.uuid4().hex}.tmp"
    try:
        pointer_tmp.write_text(version_dir.relative_to(output).as_posix() + "\n", encoding="utf-8")
        with pointer_tmp.open("r+b") as handle:
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(pointer_tmp, output / "CURRENT")
    finally:
        if pointer_tmp.exists():
            pointer_tmp.unlink()
    if isinstance(original_release, dict):
        original_release.update(release)
    return version_dir


def _parquet_value(key: str, value: Any) -> Any:
    if key.endswith("_json") and not isinstance(value, str):
        return canonical_json(value)
    if isinstance(value, (dict, list)):
        return canonical_json(value)
    return value


def write_parquet(path: Path, rows: Sequence[Mapping[str, Any]]) -> None:
    if not rows:
        raise StatisticsError(f"refusing to write an empty gold table: {path}")
    path.parent.mkdir(parents=True, exist_ok=True)
    columns = sorted({key for row in rows for key in row})
    normalized = [{key: _parquet_value(key, row.get(key)) for key in columns} for row in rows]
    pl.from_dicts(normalized, infer_schema_length=None).write_parquet(path, compression="zstd")


def read_parquet_rows(path: Path) -> list[dict[str, Any]]:
    return pl.read_parquet(path).to_dicts()


def load_gold(gold_dir: Path | str, *, release: Mapping[str, Any] | None = None) -> tuple[dict[str, Any], list[dict[str, Any]], list[dict[str, Any]]]:
    """Load only gold parquet and release metadata; never inspect raw inputs."""

    directory = Path(gold_dir)
    release_path = directory / "release.json"
    if release is None:
        if not release_path.is_file():
            raise StatisticsError(f"gold release metadata not found: {release_path}")
        release = json.loads(release_path.read_text(encoding="utf-8"))
    quarter_files = sorted((directory / "city_quarter").glob("*.parquet"))
    map_files = sorted((directory / "map_index").glob("*.parquet"))
    if not quarter_files or not map_files:
        raise StatisticsError("gold release requires both city_quarter/*.parquet and map_index/*.parquet")
    quarter_rows = [row for path in quarter_files for row in read_parquet_rows(path)]
    map_rows = [row for path in map_files for row in read_parquet_rows(path)]
    return release, quarter_rows, map_rows


def normalize_map_row(raw: Mapping[str, Any], release: Mapping[str, Any]) -> dict[str, Any]:
    row = dict(raw)

    def pick(*names: str, default: Any = None) -> Any:
        for name in names:
            if name in row and row[name] is not None and row[name] != "":
                return row[name]
        return default

    flags = parse_json_value(pick("quality_flags_json", "quality_flags", default=[]), [])
    if isinstance(flags, str):
        flags = [flags]
    if not isinstance(flags, list):
        flags = []
    source_coverage = parse_json_value(pick("source_coverage_json", "source_coverage"), {})
    if not isinstance(source_coverage, dict):
        source_coverage = {}
    level = str(pick("city_level", "level", default="unknown"))
    if level not in {"prefecture", "municipality", "county", "district", "other", "unknown"}:
        level = "other"
    confirmation = str(pick("confirmation", default="unknown"))
    if confirmation not in {"confirmed", "path_claim", "record_field", "unknown"}:
        confirmation = "unknown"
    coverage_status = str(pick("coverage_status", default="unknown"))
    if coverage_status not in {"has_data", "scanned_zero", "not_covered", "unreadable", "unknown_time", "unknown"}:
        coverage_status = "unknown"

    def as_int(value: Any, default: int = 0) -> int:
        if value is None or value == "":
            return default
        result = int(value)
        if result < 0:
            raise StatisticsError("map counts cannot be negative")
        return result

    def iso_date(value: Any) -> str | None:
        if value is None or value == "":
            return None
        if isinstance(value, (date, datetime)):
            return value.isoformat()
        return str(value)

    def as_list(value: Any) -> list[Any]:
        parsed = parse_json_value(value, [])
        return parsed if isinstance(parsed, list) else []

    return {
        "city_code": str(pick("city_code", "city_key", default="unknown")),
        "city_key": str(pick("city_key", "city_code", default="unknown")),
        "admin_code": pick("admin_code"),
        "name": str(pick("city_name", "name", default="unknown")),
        "province": str(pick("province_name", "province", default="未知省份")),
        "level": level,
        "confirmation": confirmation,
        "record_count": as_int(pick("record_count", "candidate_unique_records", default=0)),
        "quarter_count": as_int(pick("quarter_count", default=0)),
        "earliest_message_date": iso_date(pick("earliest_message_date", "first_message_date")),
        "latest_message_date": iso_date(pick("latest_message_date", "last_message_date")),
        "platform_count": as_int(pick("platform_count", "platform_claim_count", default=0)),
        "source_file_count": as_int(pick("source_file_count", default=0)),
        "unknown_date_records": as_int(pick("unknown_date_records", "unknown_message_date_records", default=0)),
        "coverage_status": coverage_status,
        "quality_flags": [str(flag) for flag in flags],
        "report_available": bool(pick("report_available", default=False)),
        "report_path": pick("report_path"),
        "available_quarters": as_list(pick("available_quarters", default=[])),
        "observed_quarters": as_list(pick("observed_quarters", default=[])),
        "latest_quarter": pick("latest_quarter"),
        "latest_available_report_quarter": pick("latest_available_report_quarter"),
        "latest_report_status": pick("latest_report_status", default="unknown"),
        "latest_report_url": pick("latest_report_url"),
        "classified_records": as_int(pick("classified_records", default=0)),
        "unclassified_records": as_int(pick("unclassified_records", default=0)),
        "classification_coverage": float(pick("classification_coverage", default=0.0)),
        "classification_status": str(pick("classification_status", default="unknown")),
        "report_status": str(pick("report_status", default="unknown")),
        "unavailable_reason": pick("unavailable_reason"),
        "mapping_version": pick("mapping_version"),
        "pipeline_version": pick("pipeline_version"),
        "data_snapshot_id": str(release.get("data_snapshot_id", "unspecified-snapshot")),
        "centroid": pick("centroid"),
        "bounds": pick("bounds"),
        "source_coverage": source_coverage,
    }


def enrich_map_row(
    city: Mapping[str, Any],
    quarter_rows: Sequence[Mapping[str, Any]],
    release: Mapping[str, Any],
) -> dict[str, Any]:
    result = dict(city)
    all_rows = sorted(quarter_rows, key=lambda row: period_sort_key(row["quarter"]))
    invalid_rows = [row for row in all_rows if row.get("report_status") == "invalid_current"]
    rows = [row for row in all_rows if row.get("report_status") != "invalid_current"]
    observed = [row["quarter"] for row in rows]
    available = [row for row in rows if row["effective_records"] > 0 and row.get("report_status") != "unavailable"]
    known = [row for row in rows if row["quarter"] != "unknown_quarter"]
    latest = known[-1]["quarter"] if known else None
    latest_available = [row for row in available if row["quarter"] != "unknown_quarter"]
    latest_available_row = latest_available[-1] if latest_available else None
    latest_row = known[-1] if known else (rows[-1] if rows else None)

    effective = sum(row["effective_records"] for row in rows)
    classified = sum(row["classified_records"] for row in rows)
    statuses = {row["classification_status"] for row in rows}
    if not statuses:
        classification_status = "not_run"
    elif statuses == {"not_run"}:
        classification_status = "not_run"
    elif statuses <= {"reviewed"} and classified == effective and effective > 0:
        classification_status = "reviewed"
    elif "reviewed" in statuses or "weak_labeled" in statuses or "pending_review" in statuses:
        classification_status = "partial"
    else:
        classification_status = sorted(statuses)[0]

    latest_status = "unknown"
    unavailable_reason = None
    if latest_row is None and invalid_rows:
        latest_status = "invalid_current"
        unavailable_reason = invalid_rows[-1].get("unavailable_reason") or "future_date_records_excluded_from_current"
    if latest_row is not None:
        if latest_row["effective_records"] == 0 or latest_row.get("report_status") == "unavailable":
            latest_status = "unavailable"
            unavailable_reason = latest_row.get("unavailable_reason") or "no_effective_records"
        elif latest_row.get("report_status") == "invalid_current":
            latest_status = "invalid_current"
            unavailable_reason = latest_row.get("unavailable_reason") or "future_date_records_excluded_from_current"
        else:
            latest_status = "full" if latest_row.get("report_status") == "full" else "descriptive"
    if available:
        report_status = "full" if all(row.get("report_status") == "full" for row in available) else "descriptive"
        unavailable_reason = None
    else:
        report_status = "unavailable"
        unavailable_reason = unavailable_reason or "no_available_report"

    source_coverage = dict(result.get("source_coverage") or {})
    coverage_note = str(source_coverage.get("notes", "仅覆盖当前快照聚合城市；未列出城市不能判定为零诉求。"))
    exclusion_note = "城市记录数、分类覆盖率与日期范围已排除invalid_current季度。"
    if exclusion_note not in coverage_note:
        coverage_note = f"{coverage_note} {exclusion_note}"
    source_coverage = {
        "basis": str(source_coverage.get("basis", release.get("snapshot_kind", "pipeline_gold"))),
        "city_identity": result["confirmation"],
        "coverage_status": str(source_coverage.get("coverage_status", "partial" if effective else "insufficient")),
        "national_frame_available": bool(source_coverage.get("national_frame_available", release.get("national_frame_available", False))),
        "source_file_count": int(source_coverage.get("source_file_count", result["source_file_count"])),
        "platform_count": int(source_coverage.get("platform_count", result["platform_count"])),
        "notes": coverage_note,
    }
    if source_coverage["coverage_status"] not in {"confirmed", "partial", "unknown", "insufficient", "not_covered"}:
        source_coverage["coverage_status"] = "unknown"

    unknown_date_records = sum(row["effective_records"] for row in rows if row["quarter"] == "unknown_quarter")
    flags = list(dict.fromkeys(result.get("quality_flags", [])))
    if result["confirmation"] == "path_claim":
        flags.append("city_identity_path_claim")
    if classified < effective:
        flags.append("classification_incomplete")
    future_date_records = 0
    for row in all_rows:
        quality_counts = parse_json_value(row.get("quality_flag_counts_json"), {})
        if isinstance(quality_counts, dict):
            future_date_records += int(quality_counts.get("future_message_date", 0) or 0)
    if future_date_records:
        flags.append("future_message_date")
    if unknown_date_records:
        flags.append("unknown_message_date_records")
    flags = list(dict.fromkeys(flags))

    valid_first_dates = [row["first_message_date"] for row in rows if row.get("first_message_date")]
    valid_last_dates = [row["last_message_date"] for row in rows if row.get("last_message_date")]
    result.update({
        "earliest_message_date": min(valid_first_dates) if valid_first_dates else None,
        "latest_message_date": max(valid_last_dates) if valid_last_dates else None,
        "observed_quarters": sorted(set(observed), key=period_sort_key),
        "available_quarters": sorted({row["quarter"] for row in available if row["quarter"] != "unknown_quarter"}, key=period_sort_key),
        "latest_quarter": latest,
        "latest_available_report_quarter": latest_available_row["quarter"] if latest_available_row else None,
        "latest_report_status": latest_status,
        "latest_report_url": report_url(result["city_code"], latest_available_row["quarter"]) if latest_available_row else None,
        "quarter_count": len(observed),
        "record_count": effective,
        "report_available": bool(available),
        "classified_records": classified,
        "unclassified_records": sum(row["unclassified_records"] for row in rows),
        "classification_coverage": proportion(classified, effective),
        "classification_status": classification_status,
        "report_status": report_status,
        "unavailable_reason": unavailable_reason,
        "unknown_date_records": unknown_date_records,
        "quality_flags": flags,
        "source_coverage": source_coverage,
        "data_snapshot_id": release["data_snapshot_id"],
    })
    return result


def build_map_index(
    city_rows: Sequence[Mapping[str, Any]],
    quarter_rows: Sequence[Mapping[str, Any]],
    release: Mapping[str, Any],
) -> dict[str, Any]:
    grouped = build_city_summaries(quarter_rows)
    cities = [enrich_map_row(city, grouped.get(city["city_code"], []), release) for city in city_rows]
    cities.sort(key=lambda city: (city["province"], city["name"], city["city_code"]))
    valid_quarter_rows = [row for row in quarter_rows if row.get("report_status") != "invalid_current"]
    invalid_current_quarter_rows = len(quarter_rows) - len(valid_quarter_rows)
    public_fields = (
        "admin_code", "city_code", "city_key", "name", "province", "level", "confirmation",
        "record_count", "earliest_message_date", "latest_message_date", "platform_count",
        "coverage_status", "report_available", "quality_flags", "available_quarters",
        "observed_quarters", "latest_quarter", "latest_available_report_quarter",
        "latest_report_status", "latest_report_url", "data_snapshot_id", "classified_records",
        "unclassified_records", "classification_coverage", "classification_status",
        "report_status", "unavailable_reason", "unknown_date_records", "source_coverage",
        "centroid", "bounds",
    )
    public_cities = [{field: city.get(field) for field in public_fields} for city in cities]

    starts = [row["period_start"] for row in valid_quarter_rows if row.get("period_start")]
    ends = [row["period_end"] for row in valid_quarter_rows if row.get("period_end")]
    cutoff_date = str(release["observation_cutoff"]["as_of"])[:10]
    statuses = {city["report_status"] for city in cities}
    if statuses == {"full"}:
        overall_status = "full"
    elif statuses == {"unavailable"}:
        overall_status = "unavailable"
    elif "descriptive" in statuses or len(statuses) > 1:
        overall_status = "mixed"
    else:
        overall_status = "unknown"

    return {
        "schema_version": "1.1.0",
        "generated_at": release["generated_at"],
        "city_frame_source": release.get("city_frame_source", "pipeline gold map_index"),
        "coverage_summary": {
            "cities_in_frame": len(cities),
            "cities_with_data": sum(city["record_count"] > 0 for city in cities),
            "cities_scanned_zero": sum(city["coverage_status"] == "scanned_zero" for city in cities),
            "cities_unknown": sum(city["coverage_status"] in {"unknown", "not_covered", "unreadable"} for city in cities),
            "note": "城市框架仅代表当前快照；未列出城市不能判定为无记录或零诉求。invalid_current季度不进入地图聚合。",
            "observed_quarter_rows": len(valid_quarter_rows),
            "invalid_current_quarter_rows": invalid_current_quarter_rows,
            "cities_with_full_report": sum(city["report_status"] == "full" for city in cities),
            "cities_with_descriptive_report": sum(city["report_status"] == "descriptive" for city in cities),
            "cities_with_unavailable_latest_report": sum(city["latest_report_status"] == "unavailable" for city in cities),
        },
        "cities": public_cities,
        "report_period": {
            "quarter": None,
            "period_start": min(starts) if starts else cutoff_date,
            "period_end": max(ends) if ends else cutoff_date,
            "time_zone": "Asia/Shanghai",
        },
        "observation_cutoff": dict(release["observation_cutoff"]),
        "data_snapshot_id": release["data_snapshot_id"],
        "source_coverage": {
            "basis": release.get("snapshot_kind", "pipeline_gold"),
            "city_identity": "unknown",
            "coverage_status": "partial",
            "national_frame_available": bool(release.get("national_frame_available", False)),
            "source_file_count": int(release.get("source_file_count", 0)),
            "platform_count": int(release.get("platform_count", 0)),
            "notes": "source_file_count/platform_count为快照级汇总；城市明细见各city.source_coverage。",
        },
        "statistics_version": release.get("statistics_version", STATISTICS_VERSION),
        "taxonomy_version": release.get("taxonomy_version"),
        "taxonomy_status": release.get("taxonomy_status", "candidate"),
        "classification_model_version": release.get("classification_model_version"),
        "report_status": overall_status,
        "unavailable_reason": None if overall_status != "unavailable" else "no_available_report",
    }


__all__ = [
    "build_map_index",
    "enrich_map_row",
    "file_sha256",
    "load_gold",
    "normalize_map_row",
    "publish_gold_snapshot",
    "read_parquet_rows",
    "resolve_gold_dir",
    "snapshot_id_from_inputs",
    "source_manifest_sha256",
    "staged_gold_output",
    "validate_gold_integrity",
    "write_json",
    "write_parquet",
]
