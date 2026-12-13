"""Normalization and the canonical Task-8 ingest contract.

Silver records follow ``silver-message-v1``. Imported batches additionally
carry the Phase-2 canonical fields so root warehouses can consume them without
re-interpreting legacy column names.
"""
from __future__ import annotations

import hashlib
import json
import os
import re
import tempfile
from datetime import datetime, timezone
from typing import Any, Mapping
from zoneinfo import ZoneInfo

from .models import CANONICAL_SCHEMA_VERSION, RawRecord, SCHEMA_VERSION

REQUIRED_FIELDS = (
    "record_id", "message_id", "source_observation_id", "source_file_id",
    "platform_key", "source_city_code", "source_city_name", "message_date",
    "title", "body", "identity_key", "version_no", "dedupe_reason",
    "mapping_version", "pipeline_version",
)

RAW_EXTENSION_FIELDS = ("source_id", "source_url", "published_at", "replied_at",
                        "external_id", "reply_unit", "category", "ingested_at", "schema_version")

CANONICAL_FIELDS = (
    "source_id", "platform_id", "external_id", "source_url", "province", "city",
    "city_code", "post_date", "title", "content", "reply_date", "reply", "dept",
    "ctype_raw", "collected_at", "batch_id", "coverage", "status", "count", "synthetic",
)

CANONICAL_HASH_FIELDS = (
    "source_id", "platform_id", "external_id", "source_url", "province", "city",
    "city_code", "post_date", "title", "content", "reply_date", "reply", "dept", "ctype_raw",
)

ALIASES = {
    "source": "source_id", "platform": "platform_id", "url": "source_url",
    "message_time": "post_date", "text": "content", "reply_text": "reply",
    "department": "dept", "category": "ctype_raw", "internal_city_id": "city_code",
    "body": "content", "reply_body": "reply", "published_at": "post_date",
    "replied_at": "reply_date", "reply_content": "reply", "reply_unit": "dept",
    "raw_category": "ctype_raw", "message_date": "post_date", "source_city_name": "city",
    "source_city_code": "city_code",
}


def parse_datetime(value: Any) -> datetime:
    if isinstance(value, datetime):
        result = value
    elif isinstance(value, (int, float)):
        result = datetime.fromtimestamp(value, tz=timezone.utc)
    else:
        text = str(value or "").strip()
        if not text:
            raise ValueError("empty datetime")
        # Legacy exports are Beijing wall-clock values without an offset.
        result = datetime.fromisoformat(text.replace("/", "-").replace("Z", "+00:00"))
    if result.tzinfo is None:
        result = result.replace(tzinfo=ZoneInfo("Asia/Shanghai"))
    return result


def normalize_record(raw: RawRecord | Mapping[str, Any]) -> dict[str, Any]:
    """Return one Silver-compatible record; reject missing required values."""
    if isinstance(raw, RawRecord):
        if not raw.external_id.strip():
            raise ValueError("stable external_id is required")
        if not raw.source_url.startswith(("https://", "http://")):
            raise ValueError("absolute source_url is required")
        platform, city = raw.source_id.split(":", 1)
        extension = {"source_id": raw.source_id, "source_url": raw.source_url,
                     "external_id": raw.external_id,
                     "published_at": parse_datetime(raw.published_at).isoformat(),
                     "replied_at": parse_datetime(raw.replied_at).isoformat() if raw.replied_at else None,
                     "ingested_at": datetime.now().astimezone().isoformat(),
                     "schema_version": SCHEMA_VERSION}
        record_id = f"{raw.source_id}:{raw.external_id}"
        message_date = parse_datetime(raw.published_at).date().isoformat()
        reply_date = parse_datetime(raw.replied_at).date().isoformat() if raw.replied_at else None
        record = {
            "record_id": record_id, "message_id": record_id,
            "source_observation_id": record_id,
            "source_file_id": f"collection:{raw.source_id}",
            "platform_key": platform, "source_city_code": "unknown",
            "source_city_name": city, "message_date": message_date,
            "reply_date": reply_date, "title": raw.title.strip(), "body": raw.content.strip(),
            "reply_body": raw.reply_content.strip() if raw.reply_content else None,
            "department": raw.reply_unit.strip() if raw.reply_unit else None,
            "raw_category": raw.category.strip() if raw.category else None,
            "content_hash": "", "identity_key": f"{platform}:{city}:{raw.external_id}",
            "version_no": 1, "dedupe_reason": "first_observation",
            "mapping_version": "phase1-adapter-v1", "pipeline_version": "phase1-collection-v1",
            "quality_flags": [], "raw_extension": extension,
        }
    else:
        record = dict(raw)
        missing = [key for key in REQUIRED_FIELDS if not record.get(key)]
        if missing:
            raise ValueError(f"missing silver fields: {missing}")
        record.setdefault("mapping_version", "phase1-adapter-v1")
        record.setdefault("pipeline_version", "phase1-collection-v1")
        record.setdefault("quality_flags", [])
        record.setdefault("source_city_code", "unknown")
    missing = [key for key in REQUIRED_FIELDS if not record.get(key)]
    if missing:
        raise ValueError(f"missing silver fields: {missing}")
    record["message_date"] = parse_datetime(record["message_date"]).date().isoformat()
    if record.get("reply_date"):
        record["reply_date"] = parse_datetime(record["reply_date"]).date().isoformat()
    payload = json.dumps([record.get("title"), record.get("body"),
                          record.get("reply_body"), record.get("reply_date")],
                         ensure_ascii=False, sort_keys=True)
    record["content_hash"] = hashlib.sha256(payload.encode("utf-8")).hexdigest()
    extension = {key: record.pop(key) for key in RAW_EXTENSION_FIELDS if key in record}
    extension.update(record.get("raw_extension") or {})
    record["raw_extension"] = extension
    return record


def write_jsonl(path: Any, records: list[dict[str, Any]]) -> None:
    """Atomically replace a JSONL file; a crash cannot truncate the old output."""
    path.parent.mkdir(parents=True, exist_ok=True)
    descriptor, temp_name = tempfile.mkstemp(prefix=f".{path.name}.", suffix=".tmp", dir=path.parent)
    try:
        with os.fdopen(descriptor, "w", encoding="utf-8", newline="\n") as handle:
            for record in records:
                handle.write(json.dumps(record, ensure_ascii=False, sort_keys=True) + "\n")
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(temp_name, path)
    except BaseException:
        try:
            os.unlink(temp_name)
        except FileNotFoundError:
            pass
        raise


def coverage_check(records: list[dict[str, Any]], start: datetime, end: datetime,
                   expected_count: int | None = None) -> dict[str, Any]:
    """Report, never infer, completeness from latest timestamps alone."""
    in_window = []
    parse_errors = 0
    for record in records:
        try:
            ts = parse_datetime(record.get("message_date") or record.get("published_at"))
        except (ValueError, KeyError, TypeError):
            parse_errors += 1
            continue
        if start <= ts < end:
            in_window.append(ts)
    expected = expected_count if expected_count is not None else len(records)
    result = {
        "requested_start": start.isoformat(), "requested_end": end.isoformat(),
        "input_count": len(records), "in_window_count": len(in_window),
        "expected_count": expected, "out_of_window_count": len(records) - len(in_window),
        "datetime_parse_errors": parse_errors,
        "complete_coverage_claimed": False,
        "latest_in_window": max(in_window).isoformat() if in_window else None,
        "reason": "latest timestamp is not evidence of complete coverage",
    }
    result["coverage_ok"] = (len(in_window) == expected and parse_errors == 0
                             and len(records) == expected)
    return result


def canonical_content_hash(record: Mapping[str, Any]) -> str:
    payload = [record.get(key) for key in CANONICAL_HASH_FIELDS]
    text = json.dumps(payload, ensure_ascii=False, sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(text.encode("utf-8")).hexdigest()


def resolve_columns(row: Mapping[str, Any], field_map: Mapping[str, str]) -> dict[str, Any]:
    """Map arbitrary source columns to canonical names; aliases apply in memory."""
    lowered = {str(key).strip(): value for key, value in row.items()}
    mapped: dict[str, Any] = {}
    for target, source_column in field_map.items():
        if source_column in lowered:
            mapped[target] = lowered[source_column]
    for alias, target in ALIASES.items():
        if target not in mapped and alias in lowered:
            mapped[target] = lowered[alias]
    for key in CANONICAL_FIELDS:
        if key not in mapped and key in lowered:
            mapped[key] = lowered[key]
    return mapped


def _sha256_text(text: str) -> str:
    return hashlib.sha256(text.encode("utf-8")).hexdigest()


def historical_content_hash(record: Mapping[str, Any]) -> str:
    """Exact Phase-2 content_hash rule: title/body/reply/dept/message_date/reply_date/raw_category."""
    reply_date = record.get("reply_date")
    if reply_date:
        try:
            reply_date = parse_datetime(reply_date).date().isoformat()
        except (ValueError, TypeError):
            reply_date = str(reply_date)
    post_date = record.get("post_date")
    if post_date:
        try:
            post_date = parse_datetime(post_date).date().isoformat()
        except (ValueError, TypeError):
            post_date = str(post_date)
    payload = [record.get("title"), record.get("content"), record.get("reply"),
               record.get("dept"), post_date, reply_date, record.get("ctype_raw")]
    encoded = json.dumps(payload, ensure_ascii=False, sort_keys=True, default=str, separators=(",", ":"))
    return _sha256_text(encoded)


def compatibility_identity(record: Mapping[str, Any], *, batch_id: str, raw_hash: str,
                           id_strategy: str = "column") -> tuple[str, str, str, str]:
    """Same basis/prefix rules as the Phase-2 pipeline identity function."""
    external_id = str(record.get("external_id") or "").strip()
    platform_id = str(record.get("platform_id") or "").strip().lower()
    province = str(record.get("province") or "").strip() or "unknown"
    city = re.sub(r"\s+", "", str(record.get("city") or ""))
    if city.endswith("市"):
        city = city[:-1]
    city_scope = f"unknown:{province}:{city or 'unknown'}"
    if id_strategy == "column" and external_id and platform_id and platform_id != "unknown":
        basis = f"platform_id|{platform_id}|{city_scope}|{external_id}"
        identity_type = "platform_message_id"
    else:
        basis = f"source_raw|batch:{batch_id}|{raw_hash}"
        identity_type = "source_raw_hash"
    identity_key = _sha256_text(basis)
    record_id = "rec_" + _sha256_text("record|" + identity_key)[:32]
    message_id = "msg_" + _sha256_text("message|" + identity_key)[:32]
    return identity_key, identity_type, record_id, message_id


def refresh_hashes(record: dict[str, Any]) -> dict[str, Any]:
    """Recompute fingerprints after privacy redaction so validation is stable."""
    record["content_hash"] = historical_content_hash(record)
    record["body_hash"] = _sha256_text(str(record.get("content") or ""))
    record["content_date_hash"] = _sha256_text(json.dumps(
        [record.get("title"), record.get("content"), record.get("post_date")],
        ensure_ascii=False, sort_keys=True, default=str, separators=(",", ":")))
    record["sha256"] = canonical_content_hash(record)
    return record


def canonicalize_row(row: Mapping[str, Any], *, source_id: str, platform_id: str,
                     batch_id: str, collected_at: str, fixed: Mapping[str, str] | None = None,
                     field_map: Mapping[str, str] | None = None, synthetic: bool = False,
                     coverage: str = "unknown", status: str = "partial",
                     id_strategy: str = "column") -> tuple[dict[str, Any], list[str]]:
    """Return (canonical record, error codes). Never includes cell values in errors."""
    errors: list[str] = []
    mapped = resolve_columns(row, field_map or {})
    for key, value in (fixed or {}).items():
        mapped.setdefault(key, value)
    record: dict[str, Any] = {}
    record["source_id"] = str(mapped.get("source_id") or source_id).strip()
    record["platform_id"] = str(mapped.get("platform_id") or platform_id).strip()
    record["external_id"] = str(mapped.get("external_id") or "").strip()
    if not record["external_id"]:
        errors.append("MISSING_EXTERNAL_ID")
    url = str(mapped.get("source_url") or "").strip()
    if url and not url.startswith(("https://", "http://")):
        errors.append("URL_NOT_ABSOLUTE")
    record["source_url"] = url
    record["province"] = str(mapped.get("province") or "").strip()
    record["city"] = str(mapped.get("city") or "").strip()
    record["city_code"] = str(mapped.get("city_code") or "unknown").strip() or "unknown"
    for name in ("post_date", "reply_date"):
        value = mapped.get(name)
        if value in (None, ""):
            record[name] = None
            continue
        try:
            parsed = parse_datetime(value)
            record[name] = parsed.isoformat() if name == "reply_date" else parsed.date().isoformat()
        except (ValueError, TypeError):
            errors.append(f"BAD_{name.upper()}")
            record[name] = None
    if not record.get("post_date"):
        errors.append("MISSING_POST_DATE")
    if record.get("post_date") and record.get("reply_date") and \
            record["reply_date"] < record["post_date"]:
        errors.append("REPLY_BEFORE_POST")
    record["title"] = str(mapped.get("title") or "").strip()
    record["content"] = str(mapped.get("content") or "").strip()
    record["reply"] = str(mapped.get("reply") or "").strip() or None
    record["dept"] = str(mapped.get("dept") or "").strip() or None
    record["ctype_raw"] = str(mapped.get("ctype_raw") or "").strip() or None
    record["collected_at"] = collected_at
    parsed_collected = parse_datetime(collected_at)
    if parsed_collected.tzinfo is None:
        errors.append("COLLECTED_AT_NAIVE")
    if record.get("post_date") and parsed_collected.date().isoformat() < record["post_date"]:
        errors.append("COLLECTED_BEFORE_POST")
    record["batch_id"] = batch_id
    record["coverage"] = coverage
    record["status"] = status
    record["count"] = 1
    record["synthetic"] = bool(synthetic)
    if not record["content"]:
        errors.append("EMPTY_CONTENT")
    record["content_hash"] = historical_content_hash(record)
    record["body_hash"] = _sha256_text(str(record.get("content") or ""))
    record["content_date_hash"] = _sha256_text(json.dumps(
        [record.get("title"), record.get("content"), record.get("post_date")],
        ensure_ascii=False, sort_keys=True, default=str, separators=(",", ":")))
    record["sha256"] = canonical_content_hash(record)
    raw_hash = _sha256_text(json.dumps(mapped, ensure_ascii=False, sort_keys=True,
                                       default=str, separators=(",", ":")))
    identity_key, identity_type, record_id, message_id = compatibility_identity(
        record, batch_id=batch_id, raw_hash=raw_hash, id_strategy=id_strategy)
    record["identity_key"] = identity_key
    record["identity_key_type"] = identity_type
    record["record_id"] = record_id
    record["message_id"] = message_id
    record["record_key"] = record_id
    record["source_observation_id"] = "obs_" + _sha256_text(f"{batch_id}|{raw_hash}")[:32]
    record["raw_hash"] = raw_hash
    record["source_file_id"] = f"batch:{batch_id}"
    record["schema_version"] = CANONICAL_SCHEMA_VERSION
    return record, errors


def validate_canonical_record(record: Mapping[str, Any]) -> list[str]:
    errors = [f"MISSING_{key.upper()}" for key in CANONICAL_FIELDS
              if key not in ("reply", "reply_date", "dept", "ctype_raw")
              and record.get(key) in (None, "")]
    url = str(record.get("source_url") or "")
    if not url.startswith(("https://", "http://")):
        errors.append("URL_NOT_ABSOLUTE")
    try:
        parse_datetime(record.get("post_date"))
    except (ValueError, TypeError):
        errors.append("BAD_POST_DATE")
    try:
        collected = parse_datetime(record.get("collected_at"))
        if collected.tzinfo is None:
            errors.append("COLLECTED_AT_NAIVE")
    except (ValueError, TypeError):
        errors.append("BAD_COLLECTED_AT")
    if record.get("reply_date") and record.get("post_date"):
        try:
            if parse_datetime(record["reply_date"]) < parse_datetime(record["post_date"]):
                errors.append("REPLY_BEFORE_POST")
        except (ValueError, TypeError):
            errors.append("BAD_REPLY_DATE")
    if record.get("sha256") and record["sha256"] != canonical_content_hash(record):
        errors.append("SHA256_MISMATCH")
    if record.get("version_no") is not None:
        try:
            if int(record["version_no"]) < 1:
                errors.append("BAD_VERSION_NO")
        except (TypeError, ValueError):
            errors.append("BAD_VERSION_NO")
    if record.get("status") == "success" and record.get("coverage") != "complete":
        errors.append("SUCCESS_WITHOUT_COMPLETE")
    if record.get("status") in ("failed", "blocked"):
        errors.append("INVALID_BATCH_STATUS")
    return errors
