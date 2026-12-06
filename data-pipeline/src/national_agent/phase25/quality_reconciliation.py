"""Phase 2.5 Gate 3 dataset and business-quality reconciliation.

The scanner is deterministic, CPU-only, single-worker, and read-only with respect
to Phase 1/Phase 2 formal assets.  It streams Parquet in bounded batches and uses
a temporary, disk-backed SQLite database for exact key/linkage checks.  Candidate
business flags are evidence only: they never replace the formal RADS validity
rules or publish a new snapshot.
"""
from __future__ import annotations

import argparse
import csv
import datetime as dt
import json
import os
import sqlite3
import tempfile
import time
import uuid
from collections import Counter, defaultdict
from pathlib import Path
from typing import Any, Iterable, Mapping, Sequence

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

from national_agent.phase2.processing import CLASSIFICATION_FIELDS, INDEX_FIELDS, VERSION_FIELDS
from national_agent.phase2.runtime import parquet_paths, read_json, sha256_file, utc_now, write_json_atomic
from national_agent.phase25.safety import ensure_safe_output_path, output_directory_lock
from national_agent.phase2.standard import STANDARD_ARROW_SCHEMA

DATASETS = ("standard_observations", "current_message_index", "classification_input", "history_versions")
EXPECTED_FIELDS = {
    "standard_observations": tuple(STANDARD_ARROW_SCHEMA.names),
    "current_message_index": tuple(INDEX_FIELDS),
    "classification_input": tuple(CLASSIFICATION_FIELDS),
    "history_versions": tuple(VERSION_FIELDS),
}
PRIMARY_KEYS = {
    "standard_observations": ("source_observation_id",),
    "current_message_index": ("message_id",),
    "classification_input": ("message_id",),
    "history_versions": ("source_observation_id",),
}
ALL_RECONCILIATION_FIELDS = tuple(sorted(set().union(*(set(fields) for fields in EXPECTED_FIELDS.values()))))
FOREIGN_KEYS = {
    "standard_observations": [
        {"fields": ("source_observation_id",), "target": "history_versions.source_observation_id"},
        {"fields": ("message_id",), "target": "current_message_index.message_id", "condition": "is_current=true"},
    ],
    "current_message_index": [
        {"fields": ("message_id",), "target": "standard_observations.message_id", "condition": "is_current=true"},
        {"fields": ("source_observation_id",), "target": "standard_observations.source_observation_id"},
    ],
    "classification_input": [
        {"fields": ("message_id",), "target": "current_message_index.message_id"},
        {"fields": ("content_hash",), "target": "current_message_index.content_hash", "condition": "same message_id"},
    ],
    "history_versions": [
        {"fields": ("source_observation_id",), "target": "standard_observations.source_observation_id"},
        {"fields": ("message_id",), "target": "current_message_index.message_id", "condition": "is_current=true"},
    ],
}
VERSION_FIELDS_OBSERVED = (
    "schema_version", "cleaning_version", "pipeline_version", "mapping_version",
    "standard_version", "taxonomy_version", "classification_model_version", "model_version",
)
VALIDITY_FIELDS = (
    "valid_for_text_analysis", "valid_for_time_statistics", "valid_for_city_statistics",
    "valid_for_reply_statistics", "eligible_for_public_case",
)
CANDIDATE_FIELDS = (
    "valid_for_source_city_statistics", "valid_for_official_map",
    "valid_for_city_quarter_statistics", "eligible_for_city_comparison",
)
STANDARD_ANALYTIC_FIELDS = tuple(dict.fromkeys((
    "source_observation_id", "observation_id", "message_id", "identity_key", "identity_key_type",
    "content_hash", "is_current", "version_no", "internal_city_id", "source_city_name", "city",
    "city_code", "official_admin_code", "province", "message_date", "post_date", "quality_flags",
    *VALIDITY_FIELDS, "classification_status", "collected_at", "ingested_at", "dept",
    "mapping_status", "mapping_version", "pipeline_version", "schema_version", "cleaning_version",
    "standard_version", "duplicate_of_observation_id",
)))
CURRENT_ANALYTIC_FIELDS = tuple(dict.fromkeys((
    *INDEX_FIELDS, "review_status", "approval_status", "collected_at", "department", "dept",
)))
CLASSIFICATION_ANALYTIC_FIELDS = tuple(dict.fromkeys((*CLASSIFICATION_FIELDS, "review_status", "label_id")))
HISTORY_ANALYTIC_FIELDS = tuple(dict.fromkeys((*VERSION_FIELDS, "schema_version", "pipeline_version", "mapping_version")))
ANALYTIC_FIELDS = {
    "standard_observations": STANDARD_ANALYTIC_FIELDS,
    "current_message_index": CURRENT_ANALYTIC_FIELDS,
    "classification_input": CLASSIFICATION_ANALYTIC_FIELDS,
    "history_versions": HISTORY_ANALYTIC_FIELDS,
}
UNKNOWN_TOKENS = {"", "unknown", "unknown_city", "未知", "none", "null", "nan", "n/a"}
DEPARTMENT_ANOMALY_FLAGS = {"missing_dept", "empty_department", "unknown_department", "invalid_department"}
DEFAULT_BATCH_SIZE = 5000
MAX_BATCH_SIZE = 10000
DEFAULT_MEMORY_LIMIT_MB = 1536


class QualityReconciliationError(ValueError):
    """Invalid reconciliation invocation or unsupported resource settings."""


def quarter_range(start: str = "2025Q1", end: str = "2026Q4") -> list[str]:
    """Return inclusive ISO-like quarter labels (YYYY-QN)."""
    def parse(value: str) -> tuple[int, int]:
        text = str(value).upper().replace("-", "")
        if len(text) != 6 or text[4] != "Q" or text[5] not in "1234" or not text[:4].isdigit():
            raise QualityReconciliationError(f"invalid quarter: {value!r}")
        return int(text[:4]), int(text[5])

    start_year, start_quarter = parse(start)
    end_year, end_quarter = parse(end)
    if (start_year, start_quarter) > (end_year, end_quarter):
        raise QualityReconciliationError("start quarter must not exceed end quarter")
    result: list[str] = []
    year, quarter = start_year, start_quarter
    while (year, quarter) <= (end_year, end_quarter):
        result.append(f"{year}-Q{quarter}")
        quarter += 1
        if quarter == 5:
            year += 1
            quarter = 1
    return result


def _as_date(value: Any) -> dt.date | None:
    if value is None or value == "":
        return None
    if isinstance(value, dt.datetime):
        return value.date()
    if isinstance(value, dt.date):
        return value
    try:
        return dt.date.fromisoformat(str(value)[:10])
    except ValueError:
        return None


def _as_datetime(value: Any) -> dt.datetime | None:
    if value is None or value == "":
        return None
    if isinstance(value, dt.datetime):
        result = value
    else:
        try:
            result = dt.datetime.fromisoformat(str(value).replace("Z", "+00:00"))
        except ValueError:
            return None
    if result.tzinfo is None:
        result = result.replace(tzinfo=dt.timezone(dt.timedelta(hours=8)))
    return result.astimezone(dt.timezone.utc)


def _quarter(value: Any) -> str | None:
    parsed = _as_date(value)
    return f"{parsed.year}-Q{(parsed.month - 1) // 3 + 1}" if parsed else None


def _text(value: Any) -> str | None:
    if value is None:
        return None
    result = str(value).strip()
    return result or None


def _unknown(value: Any) -> bool:
    text = _text(value)
    return text is None or text.lower() in UNKNOWN_TOKENS


def _department_value(value: Any) -> str | None:
    if value is None:
        return None
    text = str(value)
    return text if text.strip() else None


def _flags(value: Any) -> list[str]:
    if value is None:
        return []
    if isinstance(value, str):
        return [value] if value else []
    if isinstance(value, Mapping):
        return sorted(str(key) for key, enabled in value.items() if enabled)
    try:
        return sorted({str(item) for item in value if str(item)})
    except TypeError:
        return [str(value)]


def _official_code_valid(value: Any, official_codes: set[str], registry_loaded: bool) -> bool:
    code = _text(value)
    if code is None or len(code) != 6 or not code.isdigit():
        return False
    return bool(registry_loaded and code in official_codes)


def _city_identity(row: Mapping[str, Any], official_codes: set[str], registry_loaded: bool) -> tuple[str, str, str, bool]:
    province = _text(row.get("province") or row.get("source_province_name") or row.get("record_province_name"))
    city = _text(row.get("city") or row.get("source_city_name") or row.get("record_city_name"))
    code = _text(row.get("official_admin_code") or row.get("city_code"))
    official_valid = _official_code_valid(code, official_codes, registry_loaded)
    if official_valid:
        return f"official:{code}", city or code, code or "", True
    source_label = f"{province or 'unknown_province'}:{city or 'unknown_city'}"
    return f"source:{source_label}", city or "unknown", code or "", False


def evaluate_current_candidate_fields(
    row: Mapping[str, Any], *, observation_cutoff: dt.date, official_codes: set[str],
    official_registry_loaded: bool, in_classification_input: bool,
) -> dict[str, bool]:
    """Evaluate proposed business flags without changing formal RADS rules."""
    flags = set(_flags(row.get("quality_flags")))
    message_date = _as_date(row.get("post_date") or row.get("message_date"))
    province_known = not _unknown(row.get("province") or row.get("source_province_name"))
    city_known = not _unknown(row.get("city") or row.get("source_city_name"))
    source_confirmed = bool(
        province_known and city_known
        and not ({"unknown_city", "unknown_city_name", "admin_mismatch"} & flags)
    )
    official_valid = _official_code_valid(row.get("official_admin_code") or row.get("city_code"), official_codes, official_registry_loaded)
    valid_time = bool(
        row.get("valid_for_time_statistics") is True and message_date is not None
        and message_date <= observation_cutoff and "future_message_date" not in flags
    )
    valid_text = row.get("valid_for_text_analysis") is True
    source_city = source_confirmed and valid_time
    official_map = source_city and official_valid
    city_quarter = official_map
    comparison = bool(city_quarter and valid_text and in_classification_input)
    return {
        "source_city_confirmed": source_confirmed,
        "official_map_valid": official_valid,
        "valid_for_source_city_statistics": source_city,
        "valid_for_official_map": official_map,
        "valid_for_city_quarter_statistics": city_quarter,
        "eligible_for_city_comparison": comparison,
    }


def _resolve_snapshot(snapshot_dir: str | Path) -> tuple[Path, Path, str | None]:
    path = Path(snapshot_dir).resolve()
    if (path / "datasets").is_dir():
        return path, path, None
    if (path / "CURRENT").is_file():
        pointer = (path / "CURRENT").read_text(encoding="utf-8").strip()
        target = Path(pointer)
        if not target.is_absolute():
            target = path / target
        target = target.resolve()
        try:
            target.relative_to(path.resolve())
        except ValueError as exc:
            raise QualityReconciliationError("CURRENT pointer escapes candidate root") from exc
        return target, path, pointer
    if path.is_dir() and any((path / name).is_dir() for name in DATASETS):
        return path, path, None
    raise QualityReconciliationError(f"snapshot datasets not found: {path}")


def _load_official_codes(
    path: str | Path, explicit_codes: set[str] | None,
) -> tuple[set[str], dict[str, str], dict[str, Any]]:
    if explicit_codes is not None:
        return set(explicit_codes), {}, {"loaded": True, "source": "explicit_argument", "rows": len(explicit_codes), "sha256": None}
    source = Path(path)
    if not source.is_file():
        return set(), {}, {"loaded": False, "source": str(source), "rows": 0, "sha256": None, "status": "NOT_RUN"}
    codes: set[str] = set()
    mapping: dict[str, str] = {}
    with source.open("r", encoding="utf-8-sig", newline="") as handle:
        for row in csv.DictReader(handle):
            code = _text(row.get("official_admin_code"))
            internal = _text(row.get("internal_city_id") or row.get("internal_city_code"))
            if code and len(code) == 6 and code.isdigit():
                codes.add(code)
                if internal:
                    mapping[internal] = code
    return codes, mapping, {"loaded": True, "source": str(source), "rows": len(codes), "sha256": sha256_file(source)}


def _load_observation_cutoff(snapshot: Path, container: Path, explicit: dt.date | str | None) -> tuple[dt.date, str | None]:
    if explicit is not None:
        parsed = _as_date(explicit)
        if parsed is None:
            raise QualityReconciliationError("invalid observation cutoff")
        return parsed, "explicit_argument"
    manifest_path = snapshot / "manifest.json"
    manifest = read_json(manifest_path, {}) if manifest_path.is_file() else {}
    batch_id = manifest.get("batch_id") if isinstance(manifest, Mapping) else None
    candidates = []
    if batch_id:
        candidates.append(container / "staging" / str(batch_id) / "batch_manifest.json")
    candidates.append(Path(__file__).resolve().parents[3] / "configs" / "rads_v1.json")
    for candidate in candidates:
        value = read_json(candidate, {})
        if not isinstance(value, Mapping):
            continue
        for key in ("observation_cutoff", "audit_date"):
            parsed = _as_date(value.get(key))
            if parsed:
                return parsed, str(candidate)
        dates = value.get("dates")
        if isinstance(dates, Mapping):
            parsed = _as_date(dates.get("audit_date"))
            if parsed:
                return parsed, str(candidate)
    raise QualityReconciliationError("observation cutoff is unavailable; pass --observation-cutoff")


def _inspect_schema(paths: Sequence[Path]) -> dict[str, Any]:
    types: dict[str, set[str]] = defaultdict(set)
    null_counts: Counter[str] = Counter()
    unknown_null_fields: set[str] = set()
    files: list[dict[str, Any]] = []
    rows = 0
    for path in paths:
        parquet = pq.ParquetFile(path)
        metadata = parquet.metadata
        rows += int(metadata.num_rows)
        files.append({"path": str(path), "rows": int(metadata.num_rows), "row_groups": int(metadata.num_row_groups), "bytes": path.stat().st_size})
        for field_index, field in enumerate(parquet.schema_arrow):
            types[field.name].add(str(field.type))
            field_unknown = False
            for group_index in range(metadata.num_row_groups):
                column = metadata.row_group(group_index).column(field_index)
                statistics = column.statistics
                if statistics is None or statistics.null_count is None:
                    field_unknown = True
                else:
                    null_counts[field.name] += int(statistics.null_count)
            if field_unknown:
                unknown_null_fields.add(field.name)
    return {
        "rows": rows,
        "files": files,
        "types": {name: sorted(values) for name, values in sorted(types.items())},
        "null_counts": dict(null_counts),
        "unknown_null_fields": sorted(unknown_null_fields),
    }


def _count_unknown_nulls(paths: Sequence[Path], fields: Sequence[str]) -> Counter[str]:
    counts: Counter[str] = Counter()
    for path in paths:
        parquet = pq.ParquetFile(path)
        available = [field for field in fields if field in parquet.schema_arrow.names]
        if not available:
            continue
        for batch in parquet.iter_batches(batch_size=DEFAULT_BATCH_SIZE, columns=available, use_threads=False):
            for field in available:
                counts[field] += int(batch.column(batch.schema.get_field_index(field)).null_count)
    return counts


def _empty_string_counts(batch: pa.RecordBatch, string_fields: Sequence[str]) -> Counter[str]:
    counts: Counter[str] = Counter()
    for field in string_fields:
        column = batch.column(batch.schema.get_field_index(field))
        trimmed = pc.utf8_trim_whitespace(column)
        empty_mask = pc.fill_null(pc.equal(trimmed, ""), False)
        counts[field] += int(pc.sum(empty_mask).as_py() or 0)
    return counts


def _open_key_db(path: Path) -> sqlite3.Connection:
    connection = sqlite3.connect(str(path))
    connection.execute("PRAGMA journal_mode=OFF")
    connection.execute("PRAGMA synchronous=OFF")
    connection.execute("PRAGMA temp_store=FILE")
    connection.execute("PRAGMA cache_size=-65536")
    connection.executescript(
        """
        CREATE TABLE standard_keys (
            observation_id TEXT PRIMARY KEY,
            message_id TEXT,
            identity_key TEXT,
            identity_key_type TEXT,
            is_current INTEGER,
            content_hash TEXT,
            duplicate_of_observation_id TEXT
        ) WITHOUT ROWID;
        CREATE TABLE history_keys (
            observation_id TEXT PRIMARY KEY,
            message_id TEXT,
            identity_key TEXT,
            identity_key_type TEXT,
            version_no INTEGER,
            is_current INTEGER,
            source_file_id TEXT,
            duplicate_of_observation_id TEXT
        ) WITHOUT ROWID;
        CREATE TABLE classification_input (
            message_id TEXT PRIMARY KEY,
            content_hash TEXT,
            quarter TEXT,
            city_code TEXT
        ) WITHOUT ROWID;
        CREATE TABLE current_message (
            message_id TEXT PRIMARY KEY,
            observation_id TEXT,
            identity_key TEXT,
            content_hash TEXT,
            quarter TEXT,
            city_key TEXT,
            city_name TEXT,
            official_code TEXT,
            source_confirmed INTEGER,
            official_valid INTEGER,
            valid_text INTEGER,
            valid_time INTEGER,
            valid_city INTEGER,
            valid_reply INTEGER,
            eligible_public INTEGER,
            in_classification INTEGER,
            future INTEGER,
            reply_days REAL
        ) WITHOUT ROWID;
        CREATE TEMP TABLE batch_class (message_id TEXT PRIMARY KEY) WITHOUT ROWID;
        """
    )
    return connection


def _insert_or_ignore(connection: sqlite3.Connection, table: str, rows: Sequence[tuple[Any, ...]], columns: int) -> int:
    if not rows:
        return 0
    before = connection.total_changes
    placeholders = ",".join("?" for _ in range(columns))
    connection.executemany(f"INSERT OR IGNORE INTO {table} VALUES ({placeholders})", rows)
    return connection.total_changes - before


def _classification_membership(connection: sqlite3.Connection, message_ids: Sequence[str]) -> set[str]:
    connection.execute("DELETE FROM batch_class")
    values = [(value,) for value in message_ids if value]
    if values:
        connection.executemany("INSERT OR IGNORE INTO batch_class VALUES (?)", values)
    return {str(row[0]) for row in connection.execute("SELECT b.message_id FROM batch_class b JOIN classification_input c ON c.message_id=b.message_id")}


def _rss_mb() -> float | None:
    try:
        import psutil
        return float(psutil.Process(os.getpid()).memory_info().rss) / 1024**2
    except Exception:
        return None


class _ProgressReporter:
    def __init__(self, output_dir: Path, snapshot: Path) -> None:
        self.directory = output_dir / "logs"
        self.directory.mkdir(parents=True, exist_ok=True)
        self.log_path = self.directory / "gate3_quality_progress.jsonl"
        self.checkpoint_path = self.directory / "gate3_quality_checkpoint.json"
        self.state: dict[str, Any] = {
            "status": "RUNNING", "resume": False, "snapshot_dir": str(snapshot),
            "started_at": utc_now(), "updated_at": utc_now(),
        }

    def emit(self, event: str, **fields: Any) -> None:
        self.state.update(fields)
        self.state["event"] = event
        self.state["updated_at"] = utc_now()
        self.state["sampled_rss_mb"] = round(_rss_mb() or 0, 2)
        try:
            with self.log_path.open("a", encoding="utf-8") as handle:
                handle.write(json.dumps(self.state, ensure_ascii=False, sort_keys=True) + "\n")
        except OSError:
            # Progress evidence is best-effort and must never abort a data scan.
            pass
        for attempt in range(5):
            try:
                write_json_atomic(self.checkpoint_path, self.state)
                break
            except OSError:
                if attempt == 4:
                    self.state["checkpoint_warning"] = "transient checkpoint replacement failure"
                else:
                    time.sleep(0.05 * (attempt + 1))


def _new_aggregate() -> dict[str, Any]:
    return {
        "rows": 0,
        "quality_flags": Counter(),
        "version_values": defaultdict(set),
        "status_counts": Counter(),
        "validity_counts": Counter(),
        "quarter_counts": Counter(),
        "city_quarter_counts": Counter(),
        "empty_counts": Counter(),
        "primary_key_missing": 0,
        "primary_key_duplicate_rows": 0,
        "primary_key_inserted": 0,
        "department_all": set(),
        "department_current": set(),
        "department_clean": set(),
        "department_anomaly_rows": 0,
        "department_anomaly_values": set(),
        "latest_message_date": None,
        "latest_non_future_message_date": None,
        "collected_at_non_null": 0,
        "collected_at_max": None,
        "ingested_at_max": None,
        "future_rows": 0,
        "missing_or_invalid_message_date_rows": 0,
        "version_no_min": None,
        "version_no_max": None,
        "version_no_invalid_or_null": 0,
        "is_current_counts": Counter(),
    }


def _record_common(aggregate: dict[str, Any], row: Mapping[str, Any]) -> None:
    aggregate["quality_flags"].update(_flags(row.get("quality_flags")))
    for field in VERSION_FIELDS_OBSERVED:
        value = _text(row.get(field))
        if value:
            aggregate["version_values"][field].add(value)
    status = _text(row.get("classification_status"))
    if status:
        aggregate["status_counts"][status] += 1
    for field in VALIDITY_FIELDS:
        if field in row:
            value = row.get(field)
            aggregate["validity_counts"][f"{field}:{'true' if value is True else 'false' if value is False else 'null'}"] += 1
    current = row.get("is_current")
    aggregate["is_current_counts"]["true" if current is True else "false" if current is False else "null"] += 1
    version_no = row.get("version_no")
    if "version_no" not in row:
        pass
    elif version_no is None:
        aggregate["version_no_invalid_or_null"] += 1
    else:
        try:
            numeric = int(version_no)
        except (TypeError, ValueError):
            aggregate["version_no_invalid_or_null"] += 1
        else:
            aggregate["version_no_min"] = numeric if aggregate["version_no_min"] is None else min(aggregate["version_no_min"], numeric)
            aggregate["version_no_max"] = numeric if aggregate["version_no_max"] is None else max(aggregate["version_no_max"], numeric)
            if numeric < 1:
                aggregate["version_no_invalid_or_null"] += 1
    collected = _as_datetime(row.get("collected_at"))
    if collected is not None:
        aggregate["collected_at_non_null"] += 1
        aggregate["collected_at_max"] = max(aggregate["collected_at_max"] or collected, collected)
    ingested = _as_datetime(row.get("ingested_at"))
    if ingested is not None:
        aggregate["ingested_at_max"] = max(aggregate["ingested_at_max"] or ingested, ingested)


def _record_department(aggregate: dict[str, Any], row: Mapping[str, Any]) -> None:
    department = _department_value(row.get("dept") if "dept" in row else row.get("department"))
    flags = set(_flags(row.get("quality_flags")))
    if department:
        aggregate["department_all"].add(department)
        if row.get("is_current") is True:
            aggregate["department_current"].add(department)
        if not (flags & DEPARTMENT_ANOMALY_FLAGS):
            aggregate["department_clean"].add(department)
    if flags & DEPARTMENT_ANOMALY_FLAGS:
        aggregate["department_anomaly_rows"] += 1
        if department:
            aggregate["department_anomaly_values"].add(department)


def _record_date(aggregate: dict[str, Any], row: Mapping[str, Any], cutoff: dt.date) -> tuple[str | None, bool]:
    message_date = _as_date(row.get("message_date") or row.get("post_date"))
    quarter = _quarter(message_date)
    flags = set(_flags(row.get("quality_flags")))
    future = bool((message_date is not None and message_date > cutoff) or "future_message_date" in flags)
    if message_date is None:
        aggregate["missing_or_invalid_message_date_rows"] += 1
    else:
        aggregate["latest_message_date"] = max(aggregate["latest_message_date"] or message_date, message_date)
        if not future:
            aggregate["latest_non_future_message_date"] = max(aggregate["latest_non_future_message_date"] or message_date, message_date)
    if future:
        aggregate["future_rows"] += 1
    if quarter:
        aggregate["quarter_counts"][quarter] += 1
    return quarter, future


def _scan_standard(
    paths: Sequence[Path], connection: sqlite3.Connection, aggregate: dict[str, Any], *,
    batch_size: int, cutoff: dt.date, official_codes: set[str], registry_loaded: bool,
    city_dimensions: dict[str, dict[str, str]], memory_limit_mb: int,
    report: _ProgressReporter | None = None,
) -> None:
    for file_index, path in enumerate(paths, start=1):
        if report is not None:
            report.emit("dataset_file_started", dataset="standard_observations", file_index=file_index, files=len(paths), current_file=str(path))
        parquet = pq.ParquetFile(path)
        names = parquet.schema_arrow.names
        string_fields = [field for field in names if pa.types.is_string(parquet.schema_arrow.field(field).type) or pa.types.is_large_string(parquet.schema_arrow.field(field).type)]
        analytic = [field for field in STANDARD_ANALYTIC_FIELDS if field in names]
        columns = list(dict.fromkeys(string_fields + analytic))
        for batch in parquet.iter_batches(batch_size=batch_size, columns=columns, use_threads=False):
            aggregate["empty_counts"].update(_empty_string_counts(batch, string_fields))
            rows = batch.select([batch.schema.get_field_index(field) for field in analytic]).to_pylist()
            key_rows: list[tuple[Any, ...]] = []
            for row in rows:
                aggregate["rows"] += 1
                _record_common(aggregate, row)
                _record_department(aggregate, row)
                quarter, _ = _record_date(aggregate, row, cutoff)
                city_key, city_name, code, official_valid = _city_identity(row, official_codes, registry_loaded)
                city_dimensions[city_key] = {"city_key": city_key, "city_name": city_name, "official_admin_code": code}
                if quarter:
                    aggregate["city_quarter_counts"][(quarter, city_key)] += 1
                observation_id = _text(row.get("source_observation_id") or row.get("observation_id"))
                if not observation_id:
                    aggregate["primary_key_missing"] += 1
                else:
                    key_rows.append((
                        observation_id, _text(row.get("message_id")), _text(row.get("identity_key")),
                        _text(row.get("identity_key_type")), int(row.get("is_current") is True),
                        _text(row.get("content_hash")), _text(row.get("duplicate_of_observation_id")),
                    ))
            inserted = _insert_or_ignore(connection, "standard_keys", key_rows, 7)
            aggregate["primary_key_inserted"] += inserted
            aggregate["primary_key_duplicate_rows"] += len(key_rows) - inserted
            rss = _rss_mb()
            if rss is not None and rss > memory_limit_mb:
                raise MemoryError(f"RSS {rss:.1f} MiB exceeds reconciliation limit {memory_limit_mb} MiB")
        if report is not None:
            report.emit("dataset_file_completed", dataset="standard_observations", file_index=file_index, files=len(paths), rows_scanned=int(aggregate["rows"]))


def _scan_history(
    paths: Sequence[Path], connection: sqlite3.Connection, aggregate: dict[str, Any], *,
    batch_size: int, memory_limit_mb: int, report: _ProgressReporter | None = None,
) -> None:
    for file_index, path in enumerate(paths, start=1):
        if report is not None:
            report.emit("dataset_file_started", dataset="history_versions", file_index=file_index, files=len(paths), current_file=str(path))
        parquet = pq.ParquetFile(path)
        names = parquet.schema_arrow.names
        string_fields = [field for field in names if pa.types.is_string(parquet.schema_arrow.field(field).type) or pa.types.is_large_string(parquet.schema_arrow.field(field).type)]
        analytic = [field for field in HISTORY_ANALYTIC_FIELDS if field in names]
        columns = list(dict.fromkeys(string_fields + analytic))
        for batch in parquet.iter_batches(batch_size=batch_size, columns=columns, use_threads=False):
            aggregate["empty_counts"].update(_empty_string_counts(batch, string_fields))
            rows = batch.select([batch.schema.get_field_index(field) for field in analytic]).to_pylist()
            key_rows: list[tuple[Any, ...]] = []
            for row in rows:
                aggregate["rows"] += 1
                _record_common(aggregate, row)
                observation_id = _text(row.get("source_observation_id"))
                if not observation_id:
                    aggregate["primary_key_missing"] += 1
                else:
                    key_rows.append((
                        observation_id, _text(row.get("message_id")), _text(row.get("identity_key")),
                        _text(row.get("identity_key_type")), int(row["version_no"]) if row.get("version_no") is not None else None,
                        int(row.get("is_current") is True), _text(row.get("source_file_id")),
                        _text(row.get("duplicate_of_observation_id")),
                    ))
            inserted = _insert_or_ignore(connection, "history_keys", key_rows, 8)
            aggregate["primary_key_inserted"] += inserted
            aggregate["primary_key_duplicate_rows"] += len(key_rows) - inserted
            rss = _rss_mb()
            if rss is not None and rss > memory_limit_mb:
                raise MemoryError(f"RSS {rss:.1f} MiB exceeds reconciliation limit {memory_limit_mb} MiB")
        if report is not None:
            report.emit("dataset_file_completed", dataset="history_versions", file_index=file_index, files=len(paths), rows_scanned=int(aggregate["rows"]))


def _scan_classification(
    paths: Sequence[Path], connection: sqlite3.Connection, aggregate: dict[str, Any], *,
    batch_size: int, memory_limit_mb: int, report: _ProgressReporter | None = None,
) -> None:
    for file_index, path in enumerate(paths, start=1):
        if report is not None:
            report.emit("dataset_file_started", dataset="classification_input", file_index=file_index, files=len(paths), current_file=str(path))
        parquet = pq.ParquetFile(path)
        names = parquet.schema_arrow.names
        string_fields = [field for field in names if pa.types.is_string(parquet.schema_arrow.field(field).type) or pa.types.is_large_string(parquet.schema_arrow.field(field).type)]
        analytic = [field for field in CLASSIFICATION_ANALYTIC_FIELDS if field in names]
        columns = list(dict.fromkeys(string_fields + analytic))
        for batch in parquet.iter_batches(batch_size=batch_size, columns=columns, use_threads=False):
            aggregate["empty_counts"].update(_empty_string_counts(batch, string_fields))
            rows = batch.select([batch.schema.get_field_index(field) for field in analytic]).to_pylist()
            key_rows: list[tuple[Any, ...]] = []
            for row in rows:
                aggregate["rows"] += 1
                _record_common(aggregate, row)
                aggregate["quarter_counts"][_quarter(row.get("post_date") or row.get("message_date"))] += 1
                message_id = _text(row.get("message_id"))
                if not message_id:
                    aggregate["primary_key_missing"] += 1
                else:
                    key_rows.append((message_id, _text(row.get("content_hash")), _quarter(row.get("post_date")), _text(row.get("city_code"))))
            inserted = _insert_or_ignore(connection, "classification_input", key_rows, 4)
            aggregate["primary_key_inserted"] += inserted
            aggregate["primary_key_duplicate_rows"] += len(key_rows) - inserted
            rss = _rss_mb()
            if rss is not None and rss > memory_limit_mb:
                raise MemoryError(f"RSS {rss:.1f} MiB exceeds reconciliation limit {memory_limit_mb} MiB")
        if report is not None:
            report.emit("dataset_file_completed", dataset="classification_input", file_index=file_index, files=len(paths), rows_scanned=int(aggregate["rows"]))


def _scan_current(
    paths: Sequence[Path], connection: sqlite3.Connection, aggregate: dict[str, Any], *,
    batch_size: int, cutoff: dt.date, official_codes: set[str], registry_loaded: bool,
    city_dimensions: dict[str, dict[str, str]], memory_limit_mb: int,
    report: _ProgressReporter | None = None,
) -> None:
    reply_days: list[float] = []
    for file_index, path in enumerate(paths, start=1):
        if report is not None:
            report.emit("dataset_file_started", dataset="current_message_index", file_index=file_index, files=len(paths), current_file=str(path))
        parquet = pq.ParquetFile(path)
        names = parquet.schema_arrow.names
        string_fields = [field for field in names if pa.types.is_string(parquet.schema_arrow.field(field).type) or pa.types.is_large_string(parquet.schema_arrow.field(field).type)]
        analytic = [field for field in CURRENT_ANALYTIC_FIELDS if field in names]
        columns = list(dict.fromkeys(string_fields + analytic))
        for batch in parquet.iter_batches(batch_size=batch_size, columns=columns, use_threads=False):
            aggregate["empty_counts"].update(_empty_string_counts(batch, string_fields))
            rows = batch.select([batch.schema.get_field_index(field) for field in analytic]).to_pylist()
            message_ids = [_text(row.get("message_id")) for row in rows]
            in_classification = _classification_membership(connection, [value for value in message_ids if value])
            key_rows: list[tuple[Any, ...]] = []
            for row, message_id in zip(rows, message_ids):
                aggregate["rows"] += 1
                _record_common(aggregate, row)
                _record_department(aggregate, row)
                quarter, future = _record_date(aggregate, row, cutoff)
                candidate = evaluate_current_candidate_fields(
                    row, observation_cutoff=cutoff, official_codes=official_codes,
                    official_registry_loaded=registry_loaded,
                    in_classification_input=message_id in in_classification,
                )
                city_key, city_name, code, _ = _city_identity(row, official_codes, registry_loaded)
                city_dimensions[city_key] = {"city_key": city_key, "city_name": city_name, "official_admin_code": code}
                if quarter:
                    aggregate["city_quarter_counts"][(quarter, city_key)] += 1
                for field in CANDIDATE_FIELDS:
                    aggregate["validity_counts"][f"{field}:{'true' if candidate[field] else 'false'}"] += 1
                aggregate["validity_counts"][f"source_city_confirmed:{'true' if candidate['source_city_confirmed'] else 'false'}"] += 1
                aggregate["validity_counts"][f"official_map_valid:{'true' if candidate['official_map_valid'] else 'false'}"] += 1
                if row.get("valid_for_city_statistics") is True and not candidate["official_map_valid"]:
                    aggregate["validity_counts"]["formal_city_true_without_official_map:true"] += 1
                if message_id in in_classification:
                    aggregate["validity_counts"]["in_classification_input:true"] += 1
                else:
                    aggregate["validity_counts"]["in_classification_input:false"] += 1
                approved = str(row.get("review_status") or row.get("approval_status") or "").lower() == "approved"
                if approved and row.get("eligible_for_public_case") is True:
                    aggregate["validity_counts"]["approved_public_case:true"] += 1
                message_date = _as_date(row.get("post_date") or row.get("message_date"))
                reply_date = _as_date(row.get("reply_date"))
                duration: float | None = None
                if row.get("valid_for_reply_statistics") is True and message_date is not None and reply_date is not None:
                    duration = float((reply_date - message_date).days)
                    if duration < 0:
                        aggregate["validity_counts"]["reply_duration_negative:true"] += 1
                    else:
                        reply_days.append(duration)
                if not message_id:
                    aggregate["primary_key_missing"] += 1
                else:
                    key_rows.append((
                        message_id, _text(row.get("source_observation_id") or row.get("observation_id")),
                        _text(row.get("identity_key")), _text(row.get("content_hash")), quarter,
                        city_key, city_name, code, int(candidate["source_city_confirmed"]),
                        int(candidate["official_map_valid"]), int(row.get("valid_for_text_analysis") is True),
                        int(candidate["valid_for_source_city_statistics"]), int(row.get("valid_for_city_statistics") is True),
                        int(row.get("valid_for_reply_statistics") is True), int(row.get("eligible_for_public_case") is True),
                        int(message_id in in_classification), int(future), duration,
                    ))
            inserted = _insert_or_ignore(connection, "current_message", key_rows, 18)
            aggregate["primary_key_inserted"] += inserted
            aggregate["primary_key_duplicate_rows"] += len(key_rows) - inserted
            rss = _rss_mb()
            if rss is not None and rss > memory_limit_mb:
                raise MemoryError(f"RSS {rss:.1f} MiB exceeds reconciliation limit {memory_limit_mb} MiB")
        if report is not None:
            report.emit("dataset_file_completed", dataset="current_message_index", file_index=file_index, files=len(paths), rows_scanned=int(aggregate["rows"]))
    if reply_days:
        reply_days.sort()
        aggregate["reply_duration"] = {
            "available_rows": len(reply_days),
            "min_days": reply_days[0],
            "median_days": reply_days[len(reply_days) // 2],
            "p90_days": reply_days[min(len(reply_days) - 1, int(len(reply_days) * 0.9))],
            "max_days": reply_days[-1],
            "mean_days": round(sum(reply_days) / len(reply_days), 6),
        }
    else:
        aggregate["reply_duration"] = {"available_rows": 0, "min_days": None, "median_days": None, "p90_days": None, "max_days": None, "mean_days": None}


def _scalar(connection: sqlite3.Connection, sql: str, parameters: Sequence[Any] = ()) -> int:
    value = connection.execute(sql, parameters).fetchone()
    return int(value[0] or 0) if value else 0


def _duplicate_hash_stats(connection: sqlite3.Connection, table: str, column: str) -> dict[str, Any]:
    columns = {row[1] for row in connection.execute(f"PRAGMA table_info({table})")}
    if column not in columns:
        return {"status": "NOT_APPLICABLE", "duplicate_groups": None, "participating_rows": None}
    groups, rows = connection.execute(
        f"SELECT COUNT(*), COALESCE(SUM(c),0) FROM (SELECT {column}, COUNT(*) AS c FROM {table} "
        f"WHERE {column} IS NOT NULL AND {column} <> '' GROUP BY {column} HAVING COUNT(*) > 1)"
    ).fetchone()
    return {"status": "MEASURED", "duplicate_groups": int(groups or 0), "participating_rows": int(rows or 0)}


def _build_dataset_quality(
    name: str, paths: Sequence[Path], inspected: Mapping[str, Any], aggregate: Mapping[str, Any],
    connection: sqlite3.Connection, manifest_rows: int | None,
) -> dict[str, Any]:
    actual_fields = set(inspected["types"])
    fields: dict[str, Any] = {}
    for field in sorted(set(ALL_RECONCILIATION_FIELDS) | actual_fields):
        types = inspected["types"].get(field, [])
        applicable = field in actual_fields
        null_known = applicable and field not in inspected["unknown_null_fields"]
        null_count = int(inspected["null_counts"].get(field, 0)) if null_known else None
        empty_count = int(aggregate["empty_counts"].get(field, 0)) if applicable else None
        missing_count = null_count + empty_count if null_count is not None and empty_count is not None else None
        fields[field] = {
            "applicability": "APPLICABLE" if applicable else "NOT_APPLICABLE",
            "arrow_types": types,
            "null_count": null_count,
            "null_count_status": "MEASURED" if null_known else ("NOT_APPLICABLE" if not applicable else "UNKNOWN"),
            "empty_or_whitespace_count": empty_count,
            "missing_count": missing_count,
            "missing_denominator": int(inspected["rows"]) if applicable else None,
            "missing_rate": round(missing_count / inspected["rows"], 8) if missing_count is not None and inspected["rows"] else (0.0 if missing_count == 0 else None),
        }
    primary = PRIMARY_KEYS[name]
    key_missing = [field for field in primary if field not in actual_fields]
    table = {"standard_observations": "standard_keys", "current_message_index": "current_message", "classification_input": "classification_input", "history_versions": "history_keys"}[name]
    duplicates = {
        "primary_key": list(primary),
        "status": "NOT_APPLICABLE" if key_missing else "MEASURED",
        "missing_key_rows": int(aggregate["primary_key_missing"]) if not key_missing else None,
        "distinct_primary_keys": int(aggregate["primary_key_inserted"]) if not key_missing else None,
        "duplicate_primary_key_rows": int(aggregate["primary_key_duplicate_rows"]) if not key_missing else None,
        "duplicate_rate": round(aggregate["primary_key_duplicate_rows"] / inspected["rows"], 8) if not key_missing and inspected["rows"] else 0.0,
    }
    if name == "current_message_index":
        duplicates["identity_key"] = _duplicate_hash_stats(connection, table, "identity_key")
    if name != "history_versions":
        duplicates["content_hash_candidate_groups"] = _duplicate_hash_stats(connection, table, "content_hash")
    else:
        duplicates["content_hash_candidate_groups"] = {"status": "NOT_APPLICABLE", "duplicate_groups": None, "participating_rows": None}
    quality_flags = dict(sorted(aggregate["quality_flags"].items())) if "quality_flags" in actual_fields else "NOT_APPLICABLE"
    return {
        "files": len(paths),
        "rows_actual": int(inspected["rows"]),
        "rows_manifest": manifest_rows,
        "row_count_match": inspected["rows"] == manifest_rows if manifest_rows is not None else None,
        "primary_key": list(primary),
        "required_key_fields_missing": key_missing,
        "foreign_keys": FOREIGN_KEYS[name],
        "field_applicability_policy": "Present columns are APPLICABLE; contract columns absent from this representation are NOT_APPLICABLE, not zero missing.",
        "fields": fields,
        "quality_flags": quality_flags,
        "duplicates": duplicates,
        "version_values": {field: sorted(values) for field, values in sorted(aggregate["version_values"].items())},
        "version_no": ({
            "status": "APPLICABLE", "min": aggregate["version_no_min"], "max": aggregate["version_no_max"],
            "invalid_or_null_rows": int(aggregate["version_no_invalid_or_null"]),
            "denominator": int(inspected["rows"]),
        } if "version_no" in actual_fields else {
            "status": "NOT_APPLICABLE", "min": None, "max": None,
            "invalid_or_null_rows": None, "denominator": None,
        }),
        "is_current_counts": dict(aggregate["is_current_counts"]),
        "file_inventory": inspected["files"],
    }


def _dataset_quality_status(datasets: Mapping[str, Mapping[str, Any]], linkage: Mapping[str, Any]) -> dict[str, Any]:
    details: list[dict[str, Any]] = []
    for name, item in datasets.items():
        if item.get("row_count_match") is False:
            details.append({"dataset": name, "check": "row_count_match", "status": "FAIL"})
        elif item.get("row_count_match") is None:
            details.append({"dataset": name, "check": "row_count_evidence_missing", "status": "FAIL"})
        if item.get("required_key_fields_missing"):
            details.append({"dataset": name, "check": "required_key_fields_missing", "status": "FAIL"})
        version_no = item.get("version_no", {})
        if version_no.get("status") == "APPLICABLE" and int(version_no.get("invalid_or_null_rows") or 0) > 0:
            details.append({"dataset": name, "check": "invalid_version_no", "status": "REVIEW_REQUIRED", "count": version_no.get("invalid_or_null_rows")})
        duplicates = item.get("duplicates", {})
        if duplicates.get("status") == "MEASURED" and (
            int(duplicates.get("duplicate_primary_key_rows") or 0) > 0
            or int(duplicates.get("missing_key_rows") or 0) > 0
        ):
            details.append({"dataset": name, "check": "primary_key_uniqueness_or_presence", "status": "FAIL"})
        identity_duplicates = duplicates.get("identity_key", {})
        if identity_duplicates.get("status") == "MEASURED" and int(identity_duplicates.get("duplicate_groups") or 0) > 0:
            details.append({"dataset": name, "check": "duplicate_identity_key", "status": "FAIL", "count": identity_duplicates.get("duplicate_groups")})
    for name, item in linkage.items():
        if isinstance(item, Mapping) and item.get("status") in {"FAIL", "BLOCKED", "REVIEW_REQUIRED"}:
            details.append({"check": name, "status": item["status"], "count": item.get("count")})
    status = "FAIL" if any(item["status"] in {"FAIL", "BLOCKED"} for item in details) else ("REVIEW_REQUIRED" if details else "PASS")
    return {"status": status, "details": details, "policy": "Only FAIL/BLOCKED/REVIEW_REQUIRED items affect status; MEASURED and NOT_APPLICABLE do not."}


def _build_linkage(connection: sqlite3.Connection, report: Any = None) -> dict[str, Any]:
    checks: dict[str, Any] = {}

    def add(name: str, sql: str, denominator: int, *, severity: str = "REVIEW_REQUIRED") -> None:
        if report is not None:
            report.emit("key_linkage_check_started", check=name)
        count = _scalar(connection, sql)
        if report is not None:
            report.emit("key_linkage_check_completed", check=name, count=count)
        checks[name] = {"count": count, "denominator": denominator, "status": "PASS" if count == 0 else severity}

    current_rows = _scalar(connection, "SELECT COUNT(*) FROM current_message")
    standard_rows = _scalar(connection, "SELECT COUNT(*) FROM standard_keys")
    history_rows = _scalar(connection, "SELECT COUNT(*) FROM history_keys")
    class_rows = _scalar(connection, "SELECT COUNT(*) FROM classification_input")
    add("standard_observations_missing_history", "SELECT COUNT(*) FROM standard_keys s LEFT JOIN history_keys h ON h.observation_id=s.observation_id WHERE h.observation_id IS NULL", standard_rows)
    add("history_missing_standard_observation", "SELECT COUNT(*) FROM history_keys h LEFT JOIN standard_keys s ON s.observation_id=h.observation_id WHERE s.observation_id IS NULL", history_rows)
    add("current_missing_standard_observation", "SELECT COUNT(*) FROM current_message c LEFT JOIN standard_keys s ON s.observation_id=c.observation_id WHERE s.observation_id IS NULL", current_rows)
    add("current_missing_standard_current_message", "SELECT COUNT(*) FROM current_message c LEFT JOIN standard_keys s ON s.message_id=c.message_id AND s.is_current=1 WHERE s.message_id IS NULL", current_rows)
    add("standard_multiple_current_rows_per_message", "SELECT COUNT(*) FROM (SELECT message_id FROM standard_keys WHERE is_current=1 AND message_id IS NOT NULL GROUP BY message_id HAVING COUNT(*) > 1)", standard_rows, severity="FAIL")
    add("classification_missing_current", "SELECT COUNT(*) FROM classification_input i LEFT JOIN current_message c ON c.message_id=i.message_id WHERE c.message_id IS NULL", class_rows)
    add("current_missing_classification_input", "SELECT COUNT(*) FROM current_message c LEFT JOIN classification_input i ON i.message_id=c.message_id WHERE i.message_id IS NULL", current_rows, severity="REVIEW_REQUIRED")
    add("history_current_flag_missing_current_index", "SELECT COUNT(*) FROM history_keys h LEFT JOIN current_message c ON c.message_id=h.message_id WHERE h.is_current=1 AND c.message_id IS NULL", history_rows)
    add("history_multiple_current_rows_per_message", "SELECT COUNT(*) FROM (SELECT message_id FROM history_keys WHERE is_current=1 AND message_id IS NOT NULL GROUP BY message_id HAVING COUNT(*) > 1)", history_rows, severity="FAIL")
    add("current_missing_history_current_flag", "SELECT COUNT(*) FROM current_message c LEFT JOIN history_keys h ON h.message_id=c.message_id AND h.is_current=1 WHERE h.message_id IS NULL", current_rows)
    add("classification_content_hash_mismatch", "SELECT COUNT(*) FROM classification_input i JOIN current_message c ON c.message_id=i.message_id WHERE i.content_hash IS NOT c.content_hash", class_rows)
    add("standard_duplicate_pointer_orphan", "SELECT COUNT(*) FROM standard_keys s LEFT JOIN standard_keys p ON p.observation_id=s.duplicate_of_observation_id WHERE s.duplicate_of_observation_id IS NOT NULL AND p.observation_id IS NULL", standard_rows)
    add("history_duplicate_pointer_orphan", "SELECT COUNT(*) FROM history_keys h LEFT JOIN history_keys p ON p.observation_id=h.duplicate_of_observation_id WHERE h.duplicate_of_observation_id IS NOT NULL AND p.observation_id IS NULL", history_rows)
    if report is not None:
        report.emit("key_linkage_check_started", check="multi_version_identity_groups")
    checks["multi_version_identity_groups"] = {
        "count": _scalar(connection, "SELECT COUNT(*) FROM (SELECT identity_key FROM history_keys WHERE identity_key IS NOT NULL GROUP BY identity_key HAVING COUNT(DISTINCT version_no) > 1)"),
        "status": "MEASURED",
        "note": "Multiple version numbers are retained history, not an error.",
    }
    if report is not None:
        report.emit("key_linkage_check_completed", check="multi_version_identity_groups", count=checks["multi_version_identity_groups"]["count"])
    checks["summary"] = {
        "status": "FAIL" if any(item.get("status") in {"FAIL", "BLOCKED"} for item in checks.values()) else ("REVIEW_REQUIRED" if any(item.get("status") == "REVIEW_REQUIRED" for item in checks.values()) else "PASS"),
        "note": "Counts are exact SQL anti-joins over streamed keys; no row text is retained in evidence.",
    }
    return checks


def _validity_summary(aggregate: Mapping[str, Any], fields: Iterable[str]) -> dict[str, Any]:
    result: dict[str, Any] = {}
    for field in fields:
        true = int(aggregate["validity_counts"].get(f"{field}:true", 0))
        false = int(aggregate["validity_counts"].get(f"{field}:false", 0))
        null = int(aggregate["validity_counts"].get(f"{field}:null", 0))
        denominator = true + false + null
        result[field] = {"true": true, "false": false, "null": null, "denominator": denominator, "true_rate": round(true / denominator, 8) if denominator else None}
    return result


def _quarter_boundaries(quarter: str) -> tuple[dt.date, dt.date]:
    year = int(quarter[:4])
    number = int(quarter[-1])
    start = dt.date(year, (number - 1) * 3 + 1, 1)
    end = dt.date(year + 1, 1, 1) - dt.timedelta(days=1) if number == 4 else dt.date(year, number * 3 + 1, 1) - dt.timedelta(days=1)
    return start, end


def _load_phase1_gold(path: str | Path) -> tuple[dict[str, dict[str, int]], dict[str, Any]]:
    source = Path(path)
    if not source.is_file():
        return {}, {"status": "NOT_RUN", "source": str(source)}
    table = pq.read_table(source, columns=["quarter", "effective_records", "classified_records", "unclassified_records"], use_threads=False)
    result: dict[str, dict[str, int]] = {}
    for row in table.to_pylist():
        quarter = str(row["quarter"])
        item = result.setdefault(quarter, {"effective_records": 0, "classified_records": 0, "unclassified_records": 0})
        for field in item:
            item[field] += int(row.get(field) or 0)
    return result, {"status": "MEASURED", "source": str(source), "sha256": sha256_file(source), "rows": table.num_rows}


def _scan_department_source(paths: Sequence[Path], field: str, *, quality_flags_field: str | None = None, current_only: bool = False) -> dict[str, Any]:
    result: dict[str, Any] = {
        "files": len(paths), "rows_scanned": 0, "nonempty_department_rows": 0,
        "distinct_nonempty_all": set(), "distinct_nonempty_current": set(),
        "distinct_nonempty_excluding_empty_and_flagged": set(), "anomaly_rows": 0,
    }
    for path in paths:
        parquet = pq.ParquetFile(path)
        names = parquet.schema_arrow.names
        if field not in names:
            continue
        columns = [field]
        if quality_flags_field and quality_flags_field in names:
            columns.append(quality_flags_field)
        if current_only and "is_current" in names:
            columns.append("is_current")
        for batch in parquet.iter_batches(batch_size=DEFAULT_BATCH_SIZE, columns=columns, use_threads=False):
            rows = batch.to_pylist()
            for row in rows:
                if current_only and "is_current" in row and row.get("is_current") is not True:
                    continue
                result["rows_scanned"] += 1
                department = _department_value(row.get(field))
                flags = set(_flags(row.get(quality_flags_field))) if quality_flags_field else set()
                if department:
                    result["nonempty_department_rows"] += 1
                    result["distinct_nonempty_all"].add(department)
                    result["distinct_nonempty_current"].add(department)
                    if not (flags & DEPARTMENT_ANOMALY_FLAGS):
                        result["distinct_nonempty_excluding_empty_and_flagged"].add(department)
                if flags & DEPARTMENT_ANOMALY_FLAGS:
                    result["anomaly_rows"] += 1
    return result


def _department_reconciliation(
    phase1_warehouse: Path, standard_aggregate: Mapping[str, Any], prompt_reference: int,
) -> dict[str, Any]:
    release_path = phase1_warehouse / "releases" / "current_message_index.parquet"
    silver_paths = parquet_paths(phase1_warehouse / "silver" / "messages")
    release = _scan_department_source([release_path] if release_path.is_file() else [], "department", quality_flags_field="quality_flags", current_only=True)
    silver = _scan_department_source(silver_paths, "department", quality_flags_field="quality_flags")
    raw_current = release["distinct_nonempty_current"]
    raw_all = silver["distinct_nonempty_all"]
    std_current = set(standard_aggregate["department_current"])
    std_all = set(standard_aggregate["department_all"])
    std_clean = set(standard_aggregate["department_clean"])
    verified = len(raw_current)
    return {
        "generated_at": utc_now(),
        "status": "REVIEW_REQUIRED" if verified != prompt_reference else "PASS",
        "prompt_reference": prompt_reference,
        "verified_phase1_current_distinct_nonempty": verified,
        "difference_vs_prompt": verified - prompt_reference,
        "authoritative_for_phase2": verified,
        "counts": {
            "phase1_release_current": {
                "rows_scanned": release["rows_scanned"], "nonempty_department_rows": release["nonempty_department_rows"],
                "distinct_nonempty": len(raw_current), "anomaly_rows": release["anomaly_rows"],
                "distinct_nonempty_excluding_empty_and_flagged": len(release["distinct_nonempty_excluding_empty_and_flagged"]),
            },
            "phase1_silver_all_observations": {
                "files": silver["files"], "rows_scanned": silver["rows_scanned"],
                "nonempty_department_rows": silver["nonempty_department_rows"],
                "distinct_nonempty": len(raw_all), "anomaly_rows": silver["anomaly_rows"],
                "distinct_nonempty_excluding_empty_and_flagged": len(silver["distinct_nonempty_excluding_empty_and_flagged"]),
            },
            "phase2_standard_all_observations": {
                "rows_scanned": int(standard_aggregate["rows"]),
                "distinct_nonempty_dept": len(std_all),
                "distinct_nonempty_excluding_empty_and_flagged": len(std_clean),
                "anomaly_rows": int(standard_aggregate["department_anomaly_rows"]),
            },
            "phase2_standard_current": {
                "current_rows": int(standard_aggregate["is_current_counts"].get("true", 0)),
                "distinct_nonempty_dept": len(std_current),
            },
            "phase2_current_message_index": {
                "applicability": "NOT_APPLICABLE", "distinct_nonempty": None,
                "reason": "current_message_index has no department/dept column; join to standard_observations by source_observation_id.",
            },
            "phase2_history_versions": {"applicability": "NOT_APPLICABLE", "distinct_nonempty": None},
            "phase2_classification_input": {"applicability": "NOT_APPLICABLE", "distinct_nonempty": None},
        },
        "set_reconciliation": {
            "current_raw_vs_standard": {
                "intersection": len(raw_current & std_current),
                "raw_only": len(raw_current - std_current),
                "standard_only": len(std_current - raw_current),
                "raw_release_file_sha256": sha256_file(release_path) if release_path.is_file() else None,
            },
            "all_observations_raw_vs_standard": {
                "intersection": len(raw_all & std_all),
                "raw_only": len(raw_all - std_all),
                "standard_only": len(std_all - raw_all),
            },
        },
        "conclusion": "33,837 is a superseded narrative reference; direct Phase 1 current Parquet verification is authoritative. No records are removed to force the prompt number.",
    }


def _write_csv_atomic(path: Path, rows: Sequence[Mapping[str, Any]], fieldnames: Sequence[str]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    descriptor, temp_name = tempfile.mkstemp(prefix=f".{path.name}.", suffix=".tmp", dir=path.parent)
    try:
        with os.fdopen(descriptor, "w", encoding="utf-8-sig", newline="") as handle:
            writer = csv.DictWriter(handle, fieldnames=list(fieldnames), extrasaction="ignore")
            writer.writeheader()
            writer.writerows(rows)
        os.replace(temp_name, path)
    except BaseException:
        try:
            os.unlink(temp_name)
        except FileNotFoundError:
            pass
        raise


def _current_sql_summary(connection: sqlite3.Connection, quarters: Sequence[str], report: Any = None) -> tuple[dict[str, Any], dict[str, dict[str, int]], dict[tuple[str, str], dict[str, int]]]:
    if report is not None:
        report.emit("current_business_aggregation_started")
    row = connection.execute(
        "SELECT COUNT(*), COALESCE(SUM(source_confirmed),0), COALESCE(SUM(official_valid),0), "
        "COALESCE(SUM(valid_text),0), COALESCE(SUM(valid_time),0), COALESCE(SUM(valid_city),0), "
        "COALESCE(SUM(valid_reply),0), COALESCE(SUM(eligible_public),0), COALESCE(SUM(in_classification),0), "
        "COALESCE(SUM(source_confirmed*valid_time),0), COALESCE(SUM(source_confirmed*valid_time*official_valid),0), "
        "COALESCE(SUM(source_confirmed*valid_time*official_valid*valid_text*in_classification),0), COALESCE(SUM(future),0) "
        "FROM current_message"
    ).fetchone()
    keys = ("rows", "source_city_confirmed", "official_map_valid", "valid_text", "valid_time", "valid_city", "valid_reply", "eligible_public_case", "in_classification_input", "valid_for_source_city_statistics", "valid_for_official_map", "eligible_for_city_comparison", "future_dated")
    summary = dict(zip(keys, (int(value or 0) for value in row)))
    summary["valid_for_city_quarter_statistics"] = summary["valid_for_official_map"]
    by_quarter: dict[str, dict[str, int]] = {}
    for quarter in quarters:
        values = connection.execute(
            "SELECT COUNT(*), COALESCE(SUM(valid_text),0), COALESCE(SUM(valid_time),0), "
            "COALESCE(SUM(source_confirmed),0), COALESCE(SUM(official_valid),0), "
            "COALESCE(SUM(source_confirmed*valid_time*official_valid),0), COALESCE(SUM(in_classification),0), "
            "COALESCE(SUM(source_confirmed*valid_time*official_valid*valid_text*in_classification),0), "
            "COALESCE(SUM(eligible_public),0), COALESCE(SUM(future),0) "
            "FROM current_message WHERE quarter=?", (quarter,),
        ).fetchone()
        names = ("current_identities", "valid_text", "valid_time", "source_city_confirmed", "official_map_valid", "city_quarter_candidate", "classification_input", "analyzable_candidate", "eligible_public_case", "future_dated")
        by_quarter[quarter] = dict(zip(names, (int(value or 0) for value in values)))
    by_city_quarter: dict[tuple[str, str], dict[str, int]] = {}
    for quarter, city_key, count, valid_text, valid_time, source_confirmed, official_valid, in_classification, analyzable, eligible_public, reply_available in connection.execute(
        "SELECT quarter, city_key, COUNT(*), COALESCE(SUM(valid_text),0), COALESCE(SUM(valid_time),0), "
        "COALESCE(SUM(source_confirmed),0), COALESCE(SUM(official_valid),0), COALESCE(SUM(in_classification),0), "
        "COALESCE(SUM(source_confirmed*valid_time*official_valid*valid_text*in_classification),0), "
        "COALESCE(SUM(eligible_public),0), COALESCE(SUM(CASE WHEN reply_days IS NOT NULL AND reply_days>=0 THEN 1 ELSE 0 END),0) "
        "FROM current_message WHERE quarter IS NOT NULL GROUP BY quarter, city_key"
    ):
        by_city_quarter[(str(quarter), str(city_key))] = {
            "current_identities": int(count or 0), "valid_text": int(valid_text or 0), "valid_time": int(valid_time or 0),
            "source_city_confirmed": int(source_confirmed or 0), "official_map_valid": int(official_valid or 0),
            "classification_input": int(in_classification or 0), "analyzable_candidate": int(analyzable or 0),
            "eligible_public_case": int(eligible_public or 0), "reply_duration_available": int(reply_available or 0),
        }
    return summary, by_quarter, by_city_quarter


def _write_reconciliation_md(
    path: Path, dataset_quality: Mapping[str, Any], current_quality: Mapping[str, Any],
    recent_rows: Sequence[Mapping[str, Any]], department: Mapping[str, Any], linkage: Mapping[str, Any],
) -> None:
    lines = [
        "# Phase 2.5 Gate 3 数据质量与业务口径对账", "",
        f"- 生成时间：{current_quality['generated_at']}",
        f"- 快照：`{current_quality['snapshot_id']}`",
        f"- 状态：**{current_quality['status']}**",
        f"- 扫描约束：worker=1，batch={current_quality['scan']['batch_size']}，CUDA=''，只读正式快照。", "",
        "## 1. 四数据集实际行数与键", "",
        "| 数据集 | 实际行数 | 文件数 | 主键 | 重复主键行 | 缺失主键行 |",
        "|---|---:|---:|---|---:|---:|",
    ]
    for name in DATASETS:
        item = dataset_quality["datasets"][name]
        duplicates = item["duplicates"]
        lines.append(f"| {name} | {item['rows_actual']} | {item['files']} | {', '.join(item['primary_key'])} | {duplicates['duplicate_primary_key_rows']} | {duplicates['missing_key_rows']} |")
    lines += [
        "", "字段缺失均以本数据集实际行数为分母；schema 中不存在的字段标 `NOT_APPLICABLE`，不按 0 缺失参与比率。", "",
        "## 2. 当前身份与候选业务口径", "",
        "| 口径 | 数量 | 分母 | 说明 |", "|---|---:|---:|---|",
    ]
    for key, label in (
        ("valid_text", "有效文本"), ("valid_time", "有效时间"), ("source_city_confirmed", "已确认来源城市"),
        ("official_map_valid", "官方区划码有效"), ("in_classification_input", "分类输入覆盖"),
        ("valid_for_source_city_statistics", "候选：来源城市统计"), ("valid_for_official_map", "候选：官方地图"),
        ("valid_for_city_quarter_statistics", "候选：城市季度"), ("eligible_for_city_comparison", "候选：城市比较"),
    ):
        item = current_quality["current_identity"].get(key, {})
        lines.append(f"| {label} | {item.get('count')} | {item.get('denominator')} | {item.get('note', '')} |")
    formal = current_quality["formal_rule_audit"]["valid_for_city_statistics"]
    lines += [
        "", f"正式 `valid_for_city_statistics=true` 但无有效官方区划码：**{formal['true_without_official_map']}** 条。",
        "因此不能把正式 city validity 直接当作官方地图/城市季度资格。四个新字段仅为候选证据，未修改正式规则。", "",
        "## 3. 2025Q1–2026Q4 观察与可分析记录", "",
        "| 季度 | 原始观察 | 当前身份 | 可分析候选 | 分类输入 | 未来日期 |", "|---|---:|---:|---:|---:|---:|",
    ]
    for row in recent_rows:
        lines.append(f"| {row['quarter']} | {row['raw_observations']} | {row['current_identities']} | {row['analyzable_candidate']} | {row['classification_input']} | {row['future_dated_current']} |")
    temporal = current_quality["temporal"]
    gap = current_quality["historical_classification_gap"]
    collected_at_conclusion = "保持 Null" if temporal["collected_at_max"] is None else f"实测最大值 {temporal['collected_at_max']}"
    lines += [
        "", "## 4. 时间与历史分类缺口对账", "",
        f"- 最晚来件（保留源值）：**{temporal['latest_message_date']}**。",
        f"- 最晚非未来来件：**{temporal['latest_non_future_message_date']}**。",
        f"- Phase 2 observation cutoff：**{temporal['observation_cutoff']}**；Phase 1 API coverage cutoff：**{temporal['coverage_cutoff']}**。",
        f"- `collected_at` 非空行：**{temporal['collected_at_non_null']}**；最大值{collected_at_conclusion}。`ingested_at` 仅表示处理时间，不冒充采集时间。",
        f"- 2026-Q3 Phase 1 Gold effective/unclassified：**{gap['phase1_gold'].get('effective_records')} / {gap['phase1_gold'].get('unclassified_records')}**；",
        f"  Phase 2 current/classification_input：**{gap['phase2_current']} / {gap['phase2_classification_input']}**。",
        f"  结论：{gap['interpretation']}", "",
        "## 5. 部门 33,837 vs 35,160 对账", "",
        f"- 提示数：{department['prompt_reference']}；直接复核 Phase 1 current 非空部门基数：**{department['verified_phase1_current_distinct_nonempty']}**；差 {department['difference_vs_prompt']}。",
        f"- Phase 1 Silver 全部观察非空部门基数：{department['counts']['phase1_silver_all_observations']['distinct_nonempty']}。",
        f"- Phase 2 standard 全部观察非空部门基数：{department['counts']['phase2_standard_all_observations']['distinct_nonempty_dept']}。",
        f"- Phase 2 standard current 非空部门基数：{department['counts']['phase2_standard_current']['distinct_nonempty_dept']}。",
        f"- current/history/classification_input 无部门字段，均标 `NOT_APPLICABLE`；{department['conclusion']}", "",
        "## 6. 版本关联完整性", "",
        "| 检查 | 异常数 | 分母 | 状态 |", "|---|---:|---:|---|",
    ]
    for name, item in linkage.items():
        if name == "summary" or not isinstance(item, Mapping) or "count" not in item:
            continue
        lines.append(f"| {name} | {item['count']} | {item.get('denominator', 'N/A')} | {item.get('status')} |")
    lines += [
        "", "## 7. 证据文件", "",
        "- `dataset_quality_summary.json`：四数据集字段、类型、缺失分母、质量标记、重复与版本值。",
        "- `current_message_quality.json`：当前身份、候选业务字段、时间口径、历史分类缺口对账。",
        "- `city_quarter_readiness.csv`：城市×季度就绪度与阻塞原因。",
        "- `recent_quarter_coverage.csv`：2025Q1–2026Q4 覆盖与可分析记录。",
        "- `department_count_reconciliation.json`：部门基数与原始/标准化集合差。",
        "- 本文件：人工阅读摘要。", "",
        "所有输出仅含聚合计数和标识，不含原始留言文本；未发布快照、未改 CURRENT/state、未执行正式分类。", "",
    ]
    path.write_text("\n".join(lines), encoding="utf-8")


def _write_run_status(output: Path, generation: str, status: str, **fields: Any) -> None:
    payload = {
        "generation": generation, "status": status, "updated_at": utc_now(),
        "stale": status != "COMPLETED", "incomplete": status != "COMPLETED",
        **fields,
    }
    write_json_atomic(output / "RUN_STATUS.json", payload)



def run_reconciliation(
    snapshot_dir: str | Path,
    output_dir: str | Path,
    *,
    project_root: str | Path | None = None,
    phase1_warehouse: str | Path | None = None,
    official_mapping_path: str | Path | None = None,
    official_codes: set[str] | None = None,
    observation_cutoff: dt.date | str | None = None,
    start_quarter: str = "2025Q1",
    end_quarter: str = "2026Q4",
    batch_size: int = DEFAULT_BATCH_SIZE,
    workers: int = 1,
    memory_limit_mb: int = DEFAULT_MEMORY_LIMIT_MB,
    department_prompt_reference: int = 33837,
    phase1_gold_path: str | Path | None = None,
) -> dict[str, Any]:
    """Serialize and run the bounded read-only reconciliation."""
    root = Path(project_root).resolve() if project_root else Path(__file__).resolve().parents[4]
    output = ensure_safe_output_path(output_dir, project_root=root)
    output.mkdir(parents=True, exist_ok=True)
    with output_directory_lock(output, timeout=600.0, project_root=root):
        generation = uuid.uuid4().hex
        try:
            result = _run_reconciliation_locked(
                snapshot_dir, output, project_root=root, phase1_warehouse=phase1_warehouse,
                official_mapping_path=official_mapping_path, official_codes=official_codes,
                observation_cutoff=observation_cutoff, start_quarter=start_quarter,
                end_quarter=end_quarter, batch_size=batch_size, workers=workers,
                memory_limit_mb=memory_limit_mb, department_prompt_reference=department_prompt_reference,
                phase1_gold_path=phase1_gold_path, generation=generation,
            )
            previous = read_json(output / "RUN_STATUS.json", {})
            _write_run_status(output, generation, "COMPLETED", **{key: value for key, value in previous.items() if key not in {"generation", "status", "updated_at", "stale", "incomplete"}})
            return result
        except Exception as exc:
            previous = read_json(output / "RUN_STATUS.json", {})
            _write_run_status(output, generation, "FAILED", error_type=type(exc).__name__, **{key: value for key, value in previous.items() if key not in {"generation", "status", "updated_at", "stale", "incomplete", "error_type"}})
            raise


def _run_reconciliation_locked(
    snapshot_dir: str | Path,
    output_dir: str | Path,
    *,
    project_root: str | Path | None = None,
    phase1_warehouse: str | Path | None = None,
    official_mapping_path: str | Path | None = None,
    official_codes: set[str] | None = None,
    observation_cutoff: dt.date | str | None = None,
    start_quarter: str = "2025Q1",
    end_quarter: str = "2026Q4",
    batch_size: int = DEFAULT_BATCH_SIZE,
    workers: int = 1,
    memory_limit_mb: int = DEFAULT_MEMORY_LIMIT_MB,
    department_prompt_reference: int = 33837,
    phase1_gold_path: str | Path | None = None,
    generation: str | None = None,
) -> dict[str, Any]:
    """Run the bounded read-only reconciliation and write the six Gate 3 files."""
    started = time.perf_counter()
    if int(workers) != 1:
        raise QualityReconciliationError("Gate 3 reconciliation requires workers=1")
    if not 1 <= int(batch_size) <= MAX_BATCH_SIZE:
        raise QualityReconciliationError(f"batch_size must be in 1..{MAX_BATCH_SIZE}")
    if int(memory_limit_mb) <= 0:
        raise QualityReconciliationError("memory_limit_mb must be positive")
    os.environ["CUDA_VISIBLE_DEVICES"] = ""
    os.environ.setdefault("PYTHONNOUSERSITE", "1")
    root = Path(project_root).resolve() if project_root else Path(__file__).resolve().parents[4]
    output = ensure_safe_output_path(Path(output_dir), project_root=root)
    snapshot, container, pointer = _resolve_snapshot(snapshot_dir)
    if output == snapshot or output.is_relative_to(snapshot):
        raise QualityReconciliationError("output_dir must not be inside the formal snapshot")
    output.mkdir(parents=True, exist_ok=True)
    reporter = _ProgressReporter(output, snapshot)
    manifest_path = snapshot / "manifest.json"
    manifest = read_json(manifest_path, {}) if manifest_path.is_file() else {}
    if not isinstance(manifest, Mapping):
        manifest = {}
    if generation:
        _write_run_status(
            output, generation, "RUNNING", snapshot_dir=str(snapshot),
            snapshot_id=manifest.get("snapshot_id") or snapshot.name,
            snapshot_manifest_sha256=sha256_file(manifest_path) if manifest_path.is_file() else None,
        )
    cutoff, cutoff_source = _load_observation_cutoff(snapshot, container, observation_cutoff)
    quarters = quarter_range(start_quarter, end_quarter)
    phase1 = Path(phase1_warehouse).resolve() if phase1_warehouse else root / "warehouse"
    mapping_path = Path(official_mapping_path) if official_mapping_path else root / "_phase2_data_evidence" / "master_data" / "official_admin_mapping.csv"
    codes, internal_to_official, mapping_evidence = _load_official_codes(mapping_path, official_codes)
    registry_loaded = bool(mapping_evidence.get("loaded"))
    reporter.emit(
        "scan_started", resume=False, workers=1, batch_size=int(batch_size), memory_limit_mb=int(memory_limit_mb),
        observation_cutoff=cutoff.isoformat(), official_mapping_loaded=registry_loaded,
        formal_state_access="NOT_OPENED",
    )
    dataset_paths = {name: parquet_paths(snapshot / "datasets" / name) for name in DATASETS}
    if not any(dataset_paths.values()):
        dataset_paths = {name: parquet_paths(snapshot / name) for name in DATASETS}
    inspected = {name: _inspect_schema(dataset_paths[name]) for name in DATASETS}
    for name in DATASETS:
        unknown_fields = inspected[name]["unknown_null_fields"]
        if unknown_fields:
            measured = _count_unknown_nulls(dataset_paths[name], unknown_fields)
            inspected[name]["null_counts"].update(measured)
            inspected[name]["unknown_null_fields"] = []
    aggregates = {name: _new_aggregate() for name in DATASETS}
    city_dimensions: dict[str, dict[str, str]] = {}
    descriptor, db_name = tempfile.mkstemp(prefix=".quality_keys_", suffix=".sqlite", dir=output)
    os.close(descriptor)
    db_path = Path(db_name)
    connection: sqlite3.Connection | None = None
    try:
        connection = _open_key_db(db_path)
        _scan_standard(dataset_paths["standard_observations"], connection, aggregates["standard_observations"], batch_size=int(batch_size), cutoff=cutoff, official_codes=codes, registry_loaded=registry_loaded, city_dimensions=city_dimensions, memory_limit_mb=int(memory_limit_mb), report=reporter)
        reporter.emit("dataset_completed", dataset="standard_observations", rows_scanned=int(aggregates["standard_observations"]["rows"]))
        _scan_history(dataset_paths["history_versions"], connection, aggregates["history_versions"], batch_size=int(batch_size), memory_limit_mb=int(memory_limit_mb), report=reporter)
        reporter.emit("dataset_completed", dataset="history_versions", rows_scanned=int(aggregates["history_versions"]["rows"]))
        _scan_classification(dataset_paths["classification_input"], connection, aggregates["classification_input"], batch_size=int(batch_size), memory_limit_mb=int(memory_limit_mb), report=reporter)
        reporter.emit("dataset_completed", dataset="classification_input", rows_scanned=int(aggregates["classification_input"]["rows"]))
        _scan_current(dataset_paths["current_message_index"], connection, aggregates["current_message_index"], batch_size=int(batch_size), cutoff=cutoff, official_codes=codes, registry_loaded=registry_loaded, city_dimensions=city_dimensions, memory_limit_mb=int(memory_limit_mb), report=reporter)
        reporter.emit("dataset_completed", dataset="current_message_index", rows_scanned=int(aggregates["current_message_index"]["rows"]))
        reporter.emit("building_key_indexes")
        connection.execute("CREATE INDEX idx_standard_message ON standard_keys(message_id)")
        connection.execute("CREATE INDEX idx_standard_current_message ON standard_keys(message_id,is_current)")
        connection.execute("CREATE INDEX idx_history_message ON history_keys(message_id)")
        connection.execute("CREATE INDEX idx_history_current_message ON history_keys(message_id,is_current)")
        connection.execute("CREATE INDEX idx_history_identity ON history_keys(identity_key)")
        connection.execute("CREATE INDEX idx_current_identity ON current_message(identity_key)")
        connection.execute("CREATE INDEX idx_current_observation ON current_message(observation_id)")
        connection.execute("CREATE INDEX idx_current_quarter_city ON current_message(quarter,city_key)")
        connection.commit()
        reporter.emit("key_indexes_completed")
        linkage = _build_linkage(connection, report=reporter)
        reporter.emit("key_linkage_completed", linkage_status=linkage["summary"]["status"])
        current_sql, current_by_quarter, current_by_city_quarter = _current_sql_summary(connection, quarters, report=reporter)
        reporter.emit("current_business_aggregation_completed", current_rows=current_sql["rows"])
        manifest_datasets = manifest.get("datasets") if isinstance(manifest.get("datasets"), Mapping) else {}
        dataset_items = {
            name: _build_dataset_quality(
                name, dataset_paths[name], inspected[name], aggregates[name], connection,
                int(manifest_datasets[name]["rows"]) if name in manifest_datasets and isinstance(manifest_datasets[name], Mapping) and manifest_datasets[name].get("rows") is not None else None,
            )
            for name in DATASETS
        }
        quality_status = _dataset_quality_status(dataset_items, linkage)
        dataset_quality = {
            "generated_at": utc_now(),
            "status": quality_status["status"],
            "status_details": quality_status["details"],
            "status_policy": quality_status["policy"],
            "snapshot_id": manifest.get("snapshot_id") or snapshot.name,
            "snapshot_dir": str(snapshot),
            "manifest_path": str(manifest_path) if manifest_path.is_file() else None,
            "manifest_sha256": sha256_file(manifest_path) if manifest_path.is_file() else None,
            "current_pointer": pointer,
            "datasets": dataset_items,
            "cumulative_non_message_rows": sum(item["rows"] for item in inspected.values()),
            "key_linkage": linkage,
            "official_mapping": mapping_evidence,
            "scan": {"workers": 1, "batch_size": int(batch_size), "use_threads": False, "memory_limit_mb": int(memory_limit_mb), "sampled_rss_mb": round(_rss_mb() or 0, 2)},
            "safety": {"formal_snapshot_mutated": False, "current_pointer_mutated": False, "state_mutated": False, "formal_state_access": "NOT_OPENED", "phase1_mutated": False, "network_used": False, "gpu_used": False, "raw_text_in_evidence": False},
        }
        gold, gold_evidence = _load_phase1_gold(phase1_gold_path or phase1 / "gold_api" / "city_quarter" / "city_quarter.parquet")
        gold_release_path = phase1 / "gold_api" / "release.json"
        gold_release = read_json(gold_release_path, {}) if gold_release_path.is_file() else {}
        coverage_cutoff = None
        if isinstance(gold_release, Mapping):
            cutoff_info = gold_release.get("observation_cutoff")
            if isinstance(cutoff_info, Mapping):
                coverage_cutoff = str(cutoff_info.get("as_of") or "")[:10] or None
            coverage_cutoff = coverage_cutoff or gold_release.get("max_non_future_message_date")
        current_aggregate = aggregates["current_message_index"]
        current_identity: dict[str, Any] = {}
        for key in ("valid_text", "valid_time", "valid_city", "valid_reply", "eligible_public_case"):
            count = current_sql[key]
            current_identity[key] = {"count": count, "denominator": current_sql["rows"], "rate": round(count / current_sql["rows"], 8) if current_sql["rows"] else None, "note": "formal stored validity flag"}
        for key in ("source_city_confirmed", "official_map_valid", "in_classification_input", "valid_for_source_city_statistics", "valid_for_official_map", "valid_for_city_quarter_statistics", "eligible_for_city_comparison"):
            count = current_sql[key]
            current_identity[key] = {"count": count, "denominator": current_sql["rows"], "rate": round(count / current_sql["rows"], 8) if current_sql["rows"] else None, "note": "candidate evidence only; not a formal rule"}
        current_identity["rows"] = current_sql["rows"]
        current_identity["unique_message_ids"] = current_sql["rows"]
        current_identity["duplicate_message_rows"] = int(current_aggregate["primary_key_duplicate_rows"])
        current_identity["approved_public_case"] = {
            "count": int(current_aggregate["validity_counts"].get("approved_public_case:true", 0)),
            "denominator": current_sql["rows"], "status": "NOT_RUN",
            "note": "No approved public-case evidence is present in current_message_index; eligible_for_public_case is only a candidate flag.",
        }
        q3_gold = gold.get("2026-Q3", {})
        q3_current = current_by_quarter.get("2026-Q3", {})
        historical_gap = {
            "quarter": "2026-Q3",
            "phase1_gold": q3_gold,
            "phase1_gold_evidence": gold_evidence,
            "phase2_current": int(q3_current.get("current_identities", 0)),
            "phase2_classification_input": int(aggregates["classification_input"]["quarter_counts"].get("2026-Q3", 0)),
            "phase2_current_missing_classification_input": max(0, int(q3_current.get("current_identities", 0) - q3_current.get("classification_input", 0))),
            "current_minus_phase1_gold_effective": int(q3_current.get("current_identities", 0) - q3_gold.get("effective_records", 0)),
            "interpretation": (
                f"{q3_gold.get('unclassified_records', 0)} is the Phase1 latest-complete-quarter historical classification gap "
                f"(effective records with classification not run), not Phase2 cleaning loss. Phase2 current={q3_current.get('current_identities', 0)} "
                f"and classification_input={aggregates['classification_input']['quarter_counts'].get('2026-Q3', 0)} are reconciled separately."
                if q3_gold else "Phase1 Gold quarter evidence is unavailable; no historical classification-gap count is asserted."
            ),
        }
        current_quality = {
            "generated_at": utc_now(),
            "status": "REVIEW_REQUIRED",
            "snapshot_id": manifest.get("snapshot_id") or snapshot.name,
            "denominator_policy": "Current-identity rates use distinct current_message_index.message_id rows; raw observation rates use standard_observations rows. They are never added together.",
            "current_identity": current_identity,
            "formal_validity": _validity_summary(current_aggregate, VALIDITY_FIELDS),
            "candidate_rules": {
                "valid_for_source_city_statistics": "confirmed source province/city AND formal valid time within observation cutoff; official code not required",
                "valid_for_official_map": "valid_for_source_city_statistics AND official code present in the loaded official mapping registry",
                "valid_for_city_quarter_statistics": "valid_for_official_map AND valid message quarter",
                "eligible_for_city_comparison": "valid_for_city_quarter_statistics AND valid text AND membership in classification_input; still not a national-representativeness claim",
                "status": "CANDIDATE_NOT_FORMAL",
            },
            "formal_rule_audit": {
                "valid_for_city_statistics": {
                    "true_rows": int(current_aggregate["validity_counts"].get("valid_for_city_statistics:true", 0)),
                    "true_without_official_map": int(current_aggregate["validity_counts"].get("formal_city_true_without_official_map:true", 0)),
                    "allows_missing_official_code": int(current_aggregate["validity_counts"].get("formal_city_true_without_official_map:true", 0)) > 0,
                    "denominator": int(current_aggregate["rows"]),
                    "conclusion": "Formal city validity cannot be reused as official-map or city-quarter eligibility when official codes are absent.",
                }
            },
            "reply_duration": current_aggregate["reply_duration"],
            "temporal": {
                "observation_cutoff": cutoff.isoformat(),
                "observation_cutoff_source": cutoff_source,
                "coverage_cutoff": coverage_cutoff,
                "coverage_cutoff_source": str(gold_release_path) if gold_release_path.is_file() else None,
                "coverage_cutoff_note": "Phase1 API cutoff is a historical reference (its release metadata may precede Phase1 v0.5); Phase2 recomputes the latest non-future date from current rows.",
                "latest_message_date": (current_aggregate["latest_message_date"] or aggregates["standard_observations"]["latest_message_date"]).isoformat() if (current_aggregate["latest_message_date"] or aggregates["standard_observations"]["latest_message_date"]) else None,
                "latest_non_future_message_date": (current_aggregate["latest_non_future_message_date"] or aggregates["standard_observations"]["latest_non_future_message_date"]).isoformat() if (current_aggregate["latest_non_future_message_date"] or aggregates["standard_observations"]["latest_non_future_message_date"]) else None,
                "future_dated_current_rows": int(current_aggregate["future_rows"]),
                "collected_at_non_null": int(aggregates["standard_observations"]["collected_at_non_null"]),
                "collected_at_max": aggregates["standard_observations"]["collected_at_max"].isoformat() if aggregates["standard_observations"]["collected_at_max"] else None,
                "ingested_at_max": aggregates["standard_observations"]["ingested_at_max"].isoformat() if aggregates["standard_observations"]["ingested_at_max"] else None,
                "collected_at_policy": "Unknown collection time remains null; ingested_at is processing time and is never substituted for collected_at.",
            },
            "historical_classification_gap": historical_gap,
            "quarters": [{"quarter": quarter, **current_by_quarter.get(quarter, {})} for quarter in quarters],
            "scan": dataset_quality["scan"],
            "safety": dataset_quality["safety"],
        }
        recent_rows: list[dict[str, Any]] = []
        for quarter in quarters:
            start, end = _quarter_boundaries(quarter)
            current = current_by_quarter.get(quarter, {})
            gold_item = gold.get(quarter, {})
            raw = int(aggregates["standard_observations"]["quarter_counts"].get(quarter, 0))
            analyzable = int(current.get("analyzable_candidate", 0))
            coverage_status = "NO_OBSERVATIONS" if not raw and not current.get("current_identities", 0) else "PARTIAL_SOURCE_FRAME"
            if coverage_cutoff and end.isoformat() > coverage_cutoff:
                coverage_status = "PARTIAL_AFTER_COVERAGE_CUTOFF"
            recent_rows.append({
                "quarter": quarter, "period_start": start.isoformat(), "period_end": end.isoformat(),
                "raw_observations": raw, "current_identities": int(current.get("current_identities", 0)),
                "valid_text": int(current.get("valid_text", 0)), "valid_time": int(current.get("valid_time", 0)),
                "source_city_confirmed": int(current.get("source_city_confirmed", 0)),
                "official_map_valid": int(current.get("official_map_valid", 0)),
                "city_quarter_candidate": int(current.get("city_quarter_candidate", 0)),
                "classification_input": int(current.get("classification_input", 0)),
                "analyzable_candidate": analyzable, "eligible_public_case": int(current.get("eligible_public_case", 0)),
                "approved_public_case": 0, "future_dated_current": int(current.get("future_dated", 0)),
                "phase1_gold_effective_records": int(gold_item.get("effective_records", 0)),
                "phase1_gold_unclassified_records": int(gold_item.get("unclassified_records", 0)),
                "coverage_status": coverage_status, "observation_cutoff": cutoff.isoformat(),
                "coverage_cutoff": coverage_cutoff or "",
                "note": "Zero observations do not prove zero appeals; no complete national source frame is asserted.",
            })
        city_rows: list[dict[str, Any]] = []
        for quarter in quarters:
            for city_key in sorted(city_dimensions):
                dimension = city_dimensions[city_key]
                current = current_by_city_quarter.get((quarter, city_key), {})
                raw = int(aggregates["standard_observations"]["city_quarter_counts"].get((quarter, city_key), 0))
                current_count = int(current.get("current_identities", 0))
                analyzable = int(current.get("analyzable_candidate", 0))
                blockers: list[str] = []
                if not current_count:
                    blockers.append("no_current_records")
                if not current.get("official_map_valid", 0):
                    blockers.append("no_valid_official_code")
                if current_count and not current.get("valid_text", 0):
                    blockers.append("no_valid_text")
                if current_count and not current.get("valid_time", 0):
                    blockers.append("no_valid_time")
                if current_count and not current.get("source_city_confirmed", 0):
                    blockers.append("source_city_unconfirmed")
                if current_count and not current.get("classification_input", 0):
                    blockers.append("not_in_classification_input")
                if analyzable < current_count:
                    blockers.append("partial_analyzable_coverage")
                readiness = "NO_CURRENT_RECORDS" if not current_count else ("CANDIDATE_READY" if analyzable == current_count and analyzable > 0 else "PARTIAL" if analyzable else "NOT_READY")
                city_rows.append({
                    "quarter": quarter, "city_key": city_key, "source_city_name": dimension["city_name"],
                    "official_admin_code": dimension["official_admin_code"],
                    "official_map_status": "VALID" if dimension["official_admin_code"] in codes and registry_loaded else "UNKNOWN",
                    "raw_observations": raw, "current_identities": current_count,
                    "valid_text": int(current.get("valid_text", 0)), "valid_time": int(current.get("valid_time", 0)),
                    "source_city_confirmed": int(current.get("source_city_confirmed", 0)),
                    "official_map_valid": int(current.get("official_map_valid", 0)),
                    "classification_input": int(current.get("classification_input", 0)),
                    "analyzable_candidate": analyzable, "eligible_public_case": int(current.get("eligible_public_case", 0)),
                    "reply_duration_available": int(current.get("reply_duration_available", 0)),
                    "readiness_status": readiness, "blocking_reasons": ";".join(blockers),
                    "rule_status": "CANDIDATE_NOT_FORMAL",
                })
        reporter.emit("department_reconciliation_started")
        department = _department_reconciliation(phase1, aggregates["standard_observations"], int(department_prompt_reference))
        reporter.emit("department_reconciliation_completed", verified_departments=department["verified_phase1_current_distinct_nonempty"])
        current_quality["quarter_reconciliation"] = recent_rows
        current_quality["department_reconciliation_file"] = "department_count_reconciliation.json"
        write_json_atomic(output / "dataset_quality_summary.json", dataset_quality)
        write_json_atomic(output / "current_message_quality.json", current_quality)
        _write_csv_atomic(output / "recent_quarter_coverage.csv", recent_rows, list(recent_rows[0].keys()) if recent_rows else ["quarter"])
        _write_csv_atomic(output / "city_quarter_readiness.csv", city_rows, list(city_rows[0].keys()) if city_rows else ["quarter", "city_key"])
        write_json_atomic(output / "department_count_reconciliation.json", department)
        _write_reconciliation_md(output / "DATA_QUALITY_RECONCILIATION.md", dataset_quality, current_quality, recent_rows, department, linkage)
        reporter.emit("completed", resume=False, status=current_quality["status"], output_files=6, elapsed_seconds=round(time.perf_counter() - started, 3))
        return {
            "status": current_quality["status"], "output_dir": str(output),
            "progress_files": [str(reporter.log_path), str(reporter.checkpoint_path)],
            "files": [str(output / name) for name in ("dataset_quality_summary.json", "current_message_quality.json", "city_quarter_readiness.csv", "recent_quarter_coverage.csv", "department_count_reconciliation.json", "DATA_QUALITY_RECONCILIATION.md")],
            "elapsed_seconds": round(time.perf_counter() - started, 3),
            "sampled_rss_mb": round(_rss_mb() or 0, 2),
            "rows": {name: inspected[name]["rows"] for name in DATASETS},
        }
    except BaseException as exc:
        reporter.emit("failed", error_type=type(exc).__name__, error=str(exc)[:1000])
        raise
    finally:
        if connection is not None:
            connection.close()
        resolved_db = db_path.resolve()
        if resolved_db.parent != output or not resolved_db.name.startswith(".quality_keys_") or resolved_db.suffix != ".sqlite":
            raise RuntimeError("refusing to delete an unexpected temporary database path")
        try:
            resolved_db.unlink()
        except FileNotFoundError:
            pass


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Phase 2.5 Gate 3 read-only quality reconciliation")
    parser.add_argument("--snapshot", default="warehouse/phase2_candidate")
    parser.add_argument("--output-dir", default="_phase25_overnight/quality")
    parser.add_argument("--project-root", default=None)
    parser.add_argument("--phase1-warehouse", default=None)
    parser.add_argument("--official-mapping-path", default=None)
    parser.add_argument("--observation-cutoff", default=None)
    parser.add_argument("--start-quarter", default="2025Q1")
    parser.add_argument("--end-quarter", default="2026Q4")
    parser.add_argument("--batch-size", type=int, default=DEFAULT_BATCH_SIZE)
    parser.add_argument("--workers", type=int, default=1)
    parser.add_argument("--memory-limit-mb", type=int, default=DEFAULT_MEMORY_LIMIT_MB)
    args = parser.parse_args(argv)
    result = run_reconciliation(
        args.snapshot, args.output_dir, project_root=args.project_root,
        phase1_warehouse=args.phase1_warehouse, official_mapping_path=args.official_mapping_path,
        observation_cutoff=args.observation_cutoff, start_quarter=args.start_quarter,
        end_quarter=args.end_quarter, batch_size=args.batch_size, workers=args.workers,
        memory_limit_mb=args.memory_limit_mb,
    )
    print(json.dumps(result, ensure_ascii=False, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
