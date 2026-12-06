"""Silver-message JSONL contract shared by every candidate adapter.

Downstream silver pipelines may consume these lines directly or call
``normalize_record`` to add their own envelope. No legacy crawler is imported.
"""
from __future__ import annotations

import hashlib
import json
import os
import tempfile
from datetime import datetime, timezone
from typing import Any, Mapping

from .models import RawRecord, SCHEMA_VERSION

REQUIRED_FIELDS = (
    "record_id", "message_id", "source_observation_id", "source_file_id",
    "platform_key", "source_city_code", "source_city_name", "message_date",
    "title", "body", "identity_key", "version_no", "dedupe_reason",
    "mapping_version", "pipeline_version",
)

# Legacy aliases remain in raw_extension, not as competing formal timestamps.
RAW_EXTENSION_FIELDS = ("source_id", "source_url", "published_at", "replied_at",
                        "external_id", "reply_unit", "category", "ingested_at", "schema_version")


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
        result = datetime.fromisoformat(text.replace("/", "-"))
    if result.tzinfo is None:
        # Deliberately do not guess local machine timezone.
        from zoneinfo import ZoneInfo
        result = result.replace(tzinfo=ZoneInfo("Asia/Shanghai"))
    return result


def normalize_record(raw: RawRecord | Mapping[str, Any]) -> dict[str, Any]:
    """Return one Silver-compatible JSONL record; reject missing required values."""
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
        # Silver message_date/reply_date are date32 (YYYY-MM-DD).
        # Full timestamps remain available in raw_extension above.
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
    # Formal silver dates are date32 even when the input carried a timestamp.
    record["message_date"] = parse_datetime(record["message_date"]).date().isoformat()
    if record.get("reply_date"):
        record["reply_date"] = parse_datetime(record["reply_date"]).date().isoformat()
    # Deterministic content fingerprint makes refresh/change detection auditable.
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
