"""RADS V1.0 candidate data contract and deterministic Phase1 row adapter.

This module does not approve a standard.  Every emitted record carries
``status='candidate'`` and ``valid_for`` describes candidate-only uses.
"""
from __future__ import annotations

import datetime as dt
import hashlib
import json
from pathlib import Path
from typing import Any, Iterable, Mapping

import pyarrow as pa

from national_agent.privacy.redaction import redact_text

STANDARD_VERSION = "RADS-V1.0-candidate"
SCHEMA_VERSION = "rads-v1.0-candidate"
CLEANING_VERSION = "rads-cleaning-1.0-candidate"
VALID_FOR = ["descriptive_statistics", "classification_input", "rag_input"]

# The sixteen PRD candidate fields.  Phase1/integration identifiers are extensions.
CORE_FIELDS = (
    "source_id", "external_id", "source_url", "province", "city", "city_code",
    "post_date", "title", "content", "reply_date", "reply", "dept",
    "ctype_raw", "topic_l1", "topic_l2", "collected_at",
)

EXTENSION_FIELDS = tuple(dict.fromkeys((
    "message_id", "observation_id", "platform_id", "internal_city_id",
    "source_file_id", "source_row_locator", "content_hash", "identity_key_type",
    "version_no", "is_current", "title_masked", "content_masked", "reply_masked",
    "mapping_status", "quality_flags", "classification_status", "valid_for_text_analysis",
    "valid_for_time_statistics", "valid_for_city_statistics", "valid_for_reply_statistics",
    "eligible_for_public_case", "schema_version",
    "standard_version", "status", "cleaning_version", "ingested_at", "batch_id",
    "record_province_name", "record_city_name", "record_district_name",
    "source_province_name", "source_city_name", "resident_province_name",
    "resident_city_name", "resident_district_name", "message_date", "reply_date",
    "message_datetime", "reply_datetime", "message_time_raw", "reply_time_raw",
    "message_date_status", "reply_date_status", "message_date_precision",
    "reply_date_precision", "official_admin_code", "source_observation_id",
    "duplicate_of_observation_id", "source_rank", "source_order", "source_file_sha256",
    "source_role", "raw_hash", "department_masked", "ctype", "region", "embedding",
    "identity_key", "source_pointer", "source_sheet", "source_row", "source_line",
    "source_json_pointer", "pii_flags", "mapping_version", "pipeline_version",
    "dedupe_reason", "valid_for",
)))

STANDARD_ARROW_SCHEMA = pa.schema([
    pa.field("source_id", pa.string()),
    pa.field("external_id", pa.string()),
    pa.field("source_url", pa.string()),
    pa.field("province", pa.string()),
    pa.field("city", pa.string()),
    pa.field("city_code", pa.string()),
    pa.field("post_date", pa.date32()),
    pa.field("title", pa.string()),
    pa.field("content", pa.string()),
    pa.field("reply_date", pa.date32()),
    pa.field("reply", pa.string()),
    pa.field("dept", pa.string()),
    pa.field("ctype_raw", pa.string()),
    pa.field("topic_l1", pa.string()),
    pa.field("topic_l2", pa.string()),
    pa.field("collected_at", pa.timestamp("us", tz="UTC")),
    pa.field("message_id", pa.string()),
    pa.field("observation_id", pa.string()),
    pa.field("platform_id", pa.string()),
    pa.field("internal_city_id", pa.string()),
    pa.field("source_file_id", pa.string()),
    pa.field("source_row_locator", pa.string()),
    pa.field("content_hash", pa.string()),
    pa.field("identity_key_type", pa.string()),
    pa.field("version_no", pa.int32()),
    pa.field("is_current", pa.bool_()),
    pa.field("title_masked", pa.string()),
    pa.field("content_masked", pa.string()),
    pa.field("reply_masked", pa.string()),
    pa.field("mapping_status", pa.string()),
    pa.field("quality_flags", pa.list_(pa.string())),
    pa.field("classification_status", pa.string()),
    pa.field("valid_for_text_analysis", pa.bool_()),
    pa.field("valid_for_time_statistics", pa.bool_()),
    pa.field("valid_for_city_statistics", pa.bool_()),
    pa.field("valid_for_reply_statistics", pa.bool_()),
    pa.field("eligible_for_public_case", pa.bool_()),
    pa.field("schema_version", pa.string()),
    pa.field("standard_version", pa.string()),
    pa.field("status", pa.string()),
    pa.field("cleaning_version", pa.string()),
    pa.field("ingested_at", pa.timestamp("us", tz="UTC")),
    pa.field("batch_id", pa.string()),
    pa.field("record_province_name", pa.string()),
    pa.field("record_city_name", pa.string()),
    pa.field("record_district_name", pa.string()),
    pa.field("source_province_name", pa.string()),
    pa.field("source_city_name", pa.string()),
    pa.field("resident_province_name", pa.string()),
    pa.field("resident_city_name", pa.string()),
    pa.field("resident_district_name", pa.string()),
    pa.field("message_date", pa.date32()),
    pa.field("message_datetime", pa.timestamp("us")),
    pa.field("reply_datetime", pa.timestamp("us")),
    pa.field("message_time_raw", pa.string()),
    pa.field("reply_time_raw", pa.string()),
    pa.field("message_date_status", pa.string()),
    pa.field("reply_date_status", pa.string()),
    pa.field("message_date_precision", pa.string()),
    pa.field("reply_date_precision", pa.string()),
    pa.field("official_admin_code", pa.string()),
    pa.field("source_observation_id", pa.string()),
    pa.field("duplicate_of_observation_id", pa.string()),
    pa.field("source_rank", pa.int32()),
    pa.field("source_order", pa.int64()),
    pa.field("source_file_sha256", pa.string()),
    pa.field("source_role", pa.string()),
    pa.field("raw_hash", pa.string()),
    pa.field("department_masked", pa.string()),
    pa.field("ctype", pa.string()),
    pa.field("region", pa.string()),
    pa.field("embedding", pa.list_(pa.float32())),
    pa.field("identity_key", pa.string()),
    pa.field("source_pointer", pa.string()),
    pa.field("source_sheet", pa.string()),
    pa.field("source_row", pa.int64()),
    pa.field("source_line", pa.int64()),
    pa.field("source_json_pointer", pa.string()),
    pa.field("pii_flags", pa.list_(pa.string())),
    pa.field("mapping_version", pa.string()),
    pa.field("pipeline_version", pa.string()),
    pa.field("dedupe_reason", pa.string()),
    pa.field("valid_for", pa.list_(pa.string())),
])


class StandardError(ValueError):
    """Raised for an invalid candidate standard or incompatible row."""


def load_standard(root: str | Path | None = None, config_path: str | Path | None = None) -> dict[str, Any]:
    """Load the candidate config, optionally from an explicit config path."""
    base = Path(root) if root is not None else Path(__file__).resolve().parents[3]
    path = Path(config_path) if config_path is not None else base / "configs" / "rads_v1.json"
    try:
        standard = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as exc:
        raise StandardError(f"RADS-STD-001 cannot load standard: {path}") from exc
    if standard.get("standard_version") != STANDARD_VERSION or standard.get("status") != "candidate":
        raise StandardError("RADS-STD-002 unsupported standard version or status")
    if tuple(standard.get("core_fields", ())) != CORE_FIELDS:
        raise StandardError("RADS-STD-003 core field contract mismatch")
    return standard


def _text(value: Any) -> str | None:
    if value is None:
        return None
    if isinstance(value, str) and not value.strip():
        return None
    return str(value).strip() or None


def _date(value: Any) -> dt.date | None:
    if value is None or value == "":
        return None
    if isinstance(value, dt.datetime):
        return value.date()
    if isinstance(value, dt.date):
        return value
    try:
        return dt.date.fromisoformat(str(value)[:10])
    except ValueError as exc:
        raise StandardError(f"RADS-MAP-002 invalid ISO date: {value!r}") from exc


def _datetime(value: Any) -> dt.datetime | None:
    if value is None or value == "":
        return None
    if isinstance(value, dt.datetime):
        result = value
    else:
        try:
            result = dt.datetime.fromisoformat(str(value).replace("Z", "+00:00"))
        except ValueError as exc:
            raise StandardError(f"RADS-MAP-003 invalid ISO datetime: {value!r}") from exc
    if result.tzinfo is None:
        # RADS source wall-clock values use the configured standard time zone.
        from zoneinfo import ZoneInfo

        result = result.replace(tzinfo=ZoneInfo("Asia/Shanghai"))
    return result.astimezone(dt.timezone.utc)


def _flags(row: Mapping[str, Any], pii_flags: list[str]) -> list[str]:
    values = row.get("quality_flags") or []
    if isinstance(values, str):
        try:
            parsed = json.loads(values)
            values = parsed if isinstance(parsed, list) else [values]
        except json.JSONDecodeError:
            values = [values]
    flags = sorted({str(value) for value in values if _text(value)})
    if pii_flags and "pii_detected" not in flags:
        flags.append("pii_detected")
    if row.get("admin_mismatch") and "admin_mismatch" not in flags:
        flags.append("admin_mismatch")
    return sorted(set(flags))


def _raw_extension(row: Mapping[str, Any]) -> dict[str, Any]:
    value = row.get("raw_extension")
    if isinstance(value, Mapping):
        return dict(value)
    encoded = row.get("raw_extension_json")
    if not encoded:
        return {}
    try:
        parsed = json.loads(encoded)
    except (TypeError, json.JSONDecodeError):
        return {}
    return parsed if isinstance(parsed, dict) else {}


def _locator(row: Mapping[str, Any]) -> str:
    explicit = _text(row.get("source_row_locator") or row.get("source_pointer"))
    if explicit:
        return explicit
    sheet = _text(row.get("source_sheet"))
    number = row.get("source_row")
    if sheet and number is not None:
        return f"{sheet}!row:{number}"
    line = row.get("source_line")
    if line is not None:
        return f"line:{line}"
    pointer = row.get("source_json_pointer")
    return str(pointer) if pointer else "unknown"


def _identity_type(row: Mapping[str, Any]) -> str:
    explicit = _text(row.get("identity_key_type"))
    if explicit:
        return explicit
    if _text(row.get("original_link")):
        return "original_link"
    if _text(row.get("platform_message_id")):
        return "platform_message_id"
    return "source_raw_hash"


def _content_hash(row: Mapping[str, Any]) -> str:
    explicit = _text(row.get("content_hash"))
    if explicit:
        return explicit
    payload = [row.get(key) for key in ("title", "body", "reply_body", "department", "message_date", "reply_date", "raw_category")]
    encoded = json.dumps(payload, ensure_ascii=False, sort_keys=True, default=str, separators=(",", ":"))
    return hashlib.sha256(encoded.encode("utf-8")).hexdigest()


def map_phase1_row(row: Mapping[str, Any], standard: Mapping[str, Any], *, include_masked: bool = True) -> dict[str, Any]:
    """Map one Phase1 silver row to the candidate RADS contract.

    No source columns are mutated.  Classification is deliberately not run;
    ``topic_l1``/``topic_l2`` stay null.  Unknown collected/ingested timestamps
    remain null rather than being replaced by the processing time.
    """
    if not isinstance(row, Mapping):
        raise StandardError("RADS-MAP-001 row must be a mapping")
    if standard.get("standard_version") != STANDARD_VERSION or standard.get("status") != "candidate":
        raise StandardError("RADS-MAP-004 map_phase1_row requires a loaded RADS V1.0 candidate standard")
    source_file = _text(row.get("source_file_id")) or "unknown"
    observation = _text(row.get("source_observation_id") or row.get("observation_id") or row.get("record_id"))
    locator = _locator(row)
    raw_hash = _text(row.get("raw_hash"))
    observation = observation or hashlib.sha256(f"{source_file}|{locator}|{raw_hash or ''}".encode("utf-8")).hexdigest()
    title = redact_text(_text(row.get("title"))).text or None if include_masked else None
    body = redact_text(_text(row.get("body"))).text or None if include_masked else None
    reply = redact_text(_text(row.get("reply_body"))).text or None if include_masked else None
    pii_flags = sorted({str(x) for x in (row.get("pii_flags") or [])})
    if include_masked:
        for value in (row.get("title"), row.get("body"), row.get("reply_body")):
            result = redact_text(value)
            pii_flags = sorted(set(pii_flags) | set(result.flags))
    missing_semantic = [name for name, value in (("message_date", row.get("message_date")), ("title", row.get("title")), ("body", row.get("body"))) if not _text(value)]
    mapping_status = "mapped" if not missing_semantic else "partial"
    message_date = _date(row.get("message_date"))
    reply_date = _date(row.get("reply_date"))
    identity_type = _identity_type(row)
    identity_key = _text(row.get("identity_key")) or (
        f"{_text(row.get('platform_key')) or 'unknown'}:{_text(row.get('source_city_code')) or 'unknown'}:{observation}"
    )
    raw_extension = _raw_extension(row)
    record = {name: None for name in STANDARD_ARROW_SCHEMA.names}
    record.update({
        "source_id": _text(row.get("source_id") or row.get("platform_key")) or "unknown",
        "external_id": _text(row.get("external_id") or row.get("platform_message_id")),
        "source_url": _text(row.get("source_url") or row.get("original_link")),
        "province": _text(row.get("source_province_name")),
        "city": _text(row.get("source_city_name")),
        "city_code": _text(row.get("official_admin_code")) or "unknown",
        "post_date": message_date,
        "title": _text(row.get("title")),
        "content": _text(row.get("body")),
        "reply_date": reply_date,
        "reply": _text(row.get("reply_body")),
        "dept": _text(row.get("department")),
        "ctype_raw": _text(row.get("raw_category")),
        "topic_l1": None,
        "topic_l2": None,
        "collected_at": _datetime(row.get("collected_at")),
        "message_id": _text(row.get("message_id")) or observation,
        "observation_id": observation,
        "platform_id": _text(row.get("platform_key") or row.get("platform_id")) or "unknown",
        "internal_city_id": _text(row.get("source_city_code")) or "unknown",
        "source_file_id": source_file,
        "source_row_locator": locator,
        "content_hash": _content_hash(row),
        "identity_key_type": identity_type,
        "version_no": int(row.get("version_no") or 1),
        "is_current": bool(row.get("is_current", False)),
        "title_masked": title,
        "content_masked": body,
        "reply_masked": reply,
        "mapping_status": mapping_status,
        "quality_flags": _flags(row, pii_flags),
        "classification_status": "not_run",
        "valid_for_text_analysis": bool(row.get("valid_for_text_analysis", False)),
        "valid_for_time_statistics": bool(row.get("valid_for_time_statistics", False)),
        "valid_for_city_statistics": bool(row.get("valid_for_city_statistics", False)),
        "valid_for_reply_statistics": bool(row.get("valid_for_reply_statistics", False)),
        "eligible_for_public_case": bool(row.get("eligible_for_public_case", False)),
        "schema_version": SCHEMA_VERSION,
        "standard_version": STANDARD_VERSION,
        "status": "candidate",
        "cleaning_version": CLEANING_VERSION,
        "ingested_at": _datetime(row.get("ingested_at")),
        "collected_at": _datetime(row.get("collected_at")),
        "batch_id": _text(row.get("batch_id")) or source_file,
        "record_province_name": _text(row.get("record_province_name")),
        "record_city_name": _text(row.get("record_city_name")),
        "record_district_name": _text(row.get("record_district_name")),
        "source_province_name": _text(row.get("source_province_name")),
        "source_city_name": _text(row.get("source_city_name")),
        "resident_province_name": _text(row.get("resident_province_name") or raw_extension.get("resident_province_name")),
        "resident_city_name": _text(row.get("resident_city_name") or raw_extension.get("resident_city_name")),
        "resident_district_name": _text(row.get("resident_district_name") or raw_extension.get("resident_district_name")),
        "message_date": message_date,
        "reply_date": reply_date,
        "message_datetime": _datetime(row.get("message_datetime")),
        "reply_datetime": _datetime(row.get("reply_datetime")),
        "message_time_raw": _text(row.get("message_time_raw")),
        "reply_time_raw": _text(row.get("reply_time_raw")),
        "message_date_status": _text(row.get("message_date_status")) or ("valid" if message_date else "missing"),
        "reply_date_status": _text(row.get("reply_date_status")) or ("valid" if reply_date else "missing"),
        "message_date_precision": _text(row.get("message_date_precision")) or ("date" if message_date else "unknown"),
        "reply_date_precision": _text(row.get("reply_date_precision")) or ("date" if reply_date else "unknown"),
        "official_admin_code": _text(row.get("official_admin_code")),
        "source_observation_id": observation,
        "duplicate_of_observation_id": _text(row.get("duplicate_of_observation_id")),
        "source_rank": int(row.get("source_rank") or 0),
        "source_order": int(row.get("source_order") or 0),
        "source_file_sha256": _text(row.get("source_file_sha256")),
        "source_role": _text(row.get("source_role")),
        "raw_hash": raw_hash,
        "department_masked": (redact_text(_text(row.get("department"))).text or None) if include_masked else None,
        "ctype": None,
        "ctype_raw": _text(row.get("raw_category")),
        "topic_l1": None,
        "topic_l2": None,
        "region": _text(row.get("region") or row.get("source_province_name")),
        "embedding": row.get("embedding"),
        "identity_key": identity_key,
        "source_pointer": _text(row.get("source_pointer")),
        "source_sheet": _text(row.get("source_sheet")),
        "source_row": int(row["source_row"]) if row.get("source_row") is not None else None,
        "source_line": int(row["source_line"]) if row.get("source_line") is not None else None,
        "source_json_pointer": _text(row.get("source_json_pointer")),
        "pii_flags": pii_flags,
        "mapping_version": _text(row.get("mapping_version")),
        "pipeline_version": _text(row.get("pipeline_version")),
        "dedupe_reason": _text(row.get("dedupe_reason")),
        "valid_for": list(VALID_FOR),
    })
    return record


def build_standard_record(row: Mapping[str, Any], standard: Mapping[str, Any], *, include_masked: bool = True) -> dict[str, Any]:
    """Single-row alias used by validation and batch writers."""
    return map_phase1_row(row, standard, include_masked=include_masked)


def build_public_projection(row: Mapping[str, Any], standard: Mapping[str, Any] | None = None) -> dict[str, Any]:
    """Return a masked 16-field projection; raw standard text is never selected."""
    standard = standard or load_standard()
    record = map_phase1_row(row, standard)
    projection = {name: record.get(name) for name in CORE_FIELDS}
    projection.update({
        "title": record["title_masked"], "content": record["content_masked"],
        "reply": record["reply_masked"], "dept": record["department_masked"],
        "title_masked": record["title_masked"], "content_masked": record["content_masked"],
        "reply_masked": record["reply_masked"], "department_masked": record["department_masked"],
        "schema_version": record["schema_version"], "standard_version": record["standard_version"],
        "cleaning_version": record["cleaning_version"], "status": record["status"],
        "classification_status": record["classification_status"],
        "valid_for": list(record["valid_for"]),
    })
    return projection


def validate_standard_record(record: Mapping[str, Any], standard: Mapping[str, Any]) -> list[str]:
    """Return deterministic candidate-contract violations; never mutate input."""
    errors: list[str] = []
    missing = [name for name in CORE_FIELDS if name not in record]
    if missing:
        errors.append(f"RADS-VAL-001 missing core fields: {missing}")
    if record.get("schema_version") != SCHEMA_VERSION:
        errors.append("RADS-VAL-002 schema_version mismatch")
    if record.get("status") != "candidate":
        errors.append("RADS-VAL-003 status must be candidate")
    if record.get("classification_status") != "not_run" or record.get("topic_l1") is not None or record.get("topic_l2") is not None:
        errors.append("RADS-VAL-004 standard mapping must not claim classification")
    if record.get("valid_for") != list(VALID_FOR):
        errors.append("RADS-VAL-005 valid_for mismatch")
    if record.get("mapping_status") not in {"mapped", "partial", "unmapped"}:
        errors.append("RADS-VAL-006 invalid mapping_status")
    return errors


def _arrow_value(name: str, value: Any) -> Any:
    if value is None:
        return None
    if name in {"ingested_at", "collected_at"}:
        return _datetime(value)
    if name in {"message_date", "reply_date"}:
        return _date(value)
    if name in {"message_datetime", "reply_datetime"}:
        return _datetime(value)
    return value


def build_standard_table(rows: Iterable[Mapping[str, Any]], standard: Mapping[str, Any] | None = None) -> pa.Table:
    """Build a stable-schema Arrow table; omitted optional values become null."""
    standard = standard or load_standard()
    rows = list(rows)
    columns: list[list[Any]] = []
    for field in STANDARD_ARROW_SCHEMA:
        columns.append([_arrow_value(field.name, row.get(field.name)) for row in rows])
    return pa.Table.from_arrays([pa.array(values, type=field.type) for values, field in zip(columns, STANDARD_ARROW_SCHEMA)], schema=STANDARD_ARROW_SCHEMA)
