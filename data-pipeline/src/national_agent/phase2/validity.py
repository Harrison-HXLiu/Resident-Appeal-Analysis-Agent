"""Deterministic task-specific validity and quality-flag derivation."""
from __future__ import annotations

import datetime as dt
from collections import Counter
from typing import Any, Iterable, Mapping

from national_agent.pipeline.normalization import clean_text, parse_temporal

from .cleaning import coerce_audit_date, inspect_field


VALIDITY_FIELDS = (
    "valid_for_text_analysis",
    "valid_for_time_statistics",
    "valid_for_city_statistics",
    "valid_for_reply_statistics",
    "eligible_for_public_case",
)
VALIDITY_RULE_IDS = frozenset({"RADS-VALID-001", "RADS-DATE-005", "RADS-DATE-006"})
_PII_FLAGS = frozenset(
    {
        "pii_phone", "pii_landline", "pii_idcard", "pii_id_card", "pii_email",
        "pii_address", "pii_account", "pii_name", "pii_long_number", "pii_url",
        "pii_detected", "phone", "landline", "id_card", "email", "address",
        "account", "name", "long_number", "url",
    }
)
_ENCODING_FLAGS = frozenset({"mojibake", "encoding_replacement_character"})
_CITY_FIELDS = ("internal_city_id", "source_city_code", "city_code")
_CITY_NAME_FIELDS = ("source_city_name", "city_name", "city")


def audit_date_from_config(config: Mapping[str, Any]) -> dt.date:
    """Read the observation cutoff from configuration; never infer or hard-code it."""
    candidates = []
    for path in (
        ("audit_date",),
        ("observation_cutoff",),
        ("dates", "audit_date"),
        ("observation", "audit_date"),
        ("cleaning", "audit_date"),
        ("validity", "audit_date"),
    ):
        value: Any = config
        found = True
        for key in path:
            if not isinstance(value, Mapping) or key not in value:
                found = False
                break
            value = value[key]
        if found and value is not None:
            candidates.append(value)
    if not candidates:
        raise ValueError("configuration must define audit_date/observation_cutoff")
    return coerce_audit_date(candidates[0])


def _flag_list(value: Any) -> list[str]:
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


def _first_present(row: Mapping[str, Any], names: tuple[str, ...]) -> Any:
    for name in names:
        if name in row and row[name] is not None:
            return row[name]
    return None


def _date_input(row: Mapping[str, Any], field: str) -> Any:
    value = row.get(field)
    if value is not None:
        return value
    if field == "message_date":
        return row.get("message_time_raw")
    if field == "reply_date":
        return row.get("reply_time_raw")
    return None


def _valid_precision(temporal: Mapping[str, Any]) -> bool:
    return (
        temporal.get("status") == "valid"
        and temporal.get("precision") in {"date", "datetime"}
        and temporal.get("parsed_date") is not None
    )


def derive_validity(row: Mapping[str, Any], audit_date: dt.date | str) -> dict[str, Any]:
    """Derive five task-validity booleans and merge deterministic flags into ``row``.

    The input mapping is mutated only for ``quality_flags``.  Text values are not
    rewritten or truncated.  Date precision and missing semantics are returned as
    metadata for evidence/reporting.
    """
    cutoff = coerce_audit_date(audit_date)
    rules = {"audit_date": cutoff}
    flags = set(_flag_list(row.get("quality_flags")))
    missing_semantics: dict[str, str] = {}
    rule_ids: set[str] = {"RADS-VALID-001"}

    for field in ("title", "content", "body", "reply", "reply_body", "dept", "department", "platform_key"):
        if field not in row:
            continue
        result = inspect_field(row[field], field, rules)
        flags.update(result["flags"])
        rule_ids.update(result["rule_ids"])
        if result["missing_semantic"]:
            missing_semantics[field] = result["missing_semantic"]

    city_code = clean_text(_first_present(row, _CITY_FIELDS))
    city_name = clean_text(_first_present(row, _CITY_NAME_FIELDS))
    if city_code in {None, "", "unknown"}:
        flags.add("unknown_city")
    if city_name in {None, "", "unknown"}:
        flags.add("unknown_city_name")

    message_input = row.get("post_date") if row.get("post_date") is not None else _date_input(row, "message_date")
    message_field = "post_date" if row.get("post_date") is not None else "message_date"
    message_result = inspect_field(message_input, message_field, rules)
    reply_result = inspect_field(_date_input(row, "reply_date"), "reply_date", rules)
    message_temporal = message_result["temporal"]
    reply_temporal = reply_result["temporal"]
    assert message_temporal is not None and reply_temporal is not None
    flags.update(message_result["flags"])
    flags.update(reply_result["flags"])
    rule_ids.update(message_result["rule_ids"])
    rule_ids.update(reply_result["rule_ids"])
    if message_result["missing_semantic"]:
        missing_semantics[message_field] = message_result["missing_semantic"]
    if reply_result["missing_semantic"]:
        missing_semantics["reply_date"] = reply_result["missing_semantic"]

    message_date = message_temporal.get("parsed_date")
    reply_date = reply_temporal.get("parsed_date")
    message_valid = _valid_precision(message_temporal) and message_date <= cutoff
    reply_valid = _valid_precision(reply_temporal) and reply_date <= cutoff
    if message_date is not None and message_date > cutoff:
        flags.add("future_message_date")
        rule_ids.add("RADS-DATE-005")
    if reply_date is not None and reply_date > cutoff:
        flags.add("future_reply_date")
        rule_ids.add("RADS-DATE-005")
    if message_date is not None and reply_date is not None and reply_date < message_date:
        flags.add("reply_before_message")
        rule_ids.add("RADS-DATE-006")

    title = clean_text(row.get("title"))
    body = clean_text(row.get("content") if row.get("content") is not None else row.get("body"))
    reply_body = clean_text(row.get("reply") if row.get("reply") is not None else row.get("reply_body"))
    department = clean_text(row.get("dept") if row.get("dept") is not None else row.get("department"))
    text_valid = bool(title or body or reply_body)
    city_valid = city_code not in {None, "", "unknown"} and "admin_mismatch" not in flags
    reply_valid = bool(
        message_valid
        and reply_valid
        and reply_date is not None
        and message_date is not None
        and reply_date >= message_date
        and (reply_body or department)
    )
    public_blockers = _PII_FLAGS | _ENCODING_FLAGS | {"admin_mismatch", "unknown_city", "unknown_city_name"}
    eligible_public = bool(
        text_valid
        and city_valid
        and message_valid
        and not (flags & public_blockers)
    )

    merged_flags = sorted(flags)
    if isinstance(row, dict):
        row["quality_flags"] = merged_flags
    return {
        **{field: bool(value) for field, value in zip(VALIDITY_FIELDS, (text_valid, message_valid, city_valid, reply_valid, eligible_public))},
        "audit_date": cutoff.isoformat(),
        "message_date": message_temporal,
        "reply_date": reply_temporal,
        "missing_semantics": missing_semantics,
        "quality_flags": merged_flags,
        "rule_ids": sorted(rule_ids),
    }


def validity_impact(rows: Iterable[Mapping[str, Any]], audit_date: dt.date | str) -> dict[str, Any]:
    """Aggregate task-validity rates over an iterator without retaining row content."""
    counts: Counter[str] = Counter()
    flags: Counter[str] = Counter()
    missing: Counter[str] = Counter()
    total = 0
    for row in rows:
        total += 1
        result = derive_validity(row, audit_date)
        for field in VALIDITY_FIELDS:
            counts[field] += int(result[field])
        flags.update(result["quality_flags"])
        missing.update(result["missing_semantics"].values())
    return {
        "rows": total,
        "counts": {field: counts[field] for field in VALIDITY_FIELDS},
        "rates": {
            field: round(counts[field] / total, 6) if total else 0.0
            for field in VALIDITY_FIELDS
        },
        "quality_flags": dict(sorted(flags.items())),
        "missing_semantics": dict(sorted(missing.items())),
    }


__all__ = [
    "VALIDITY_FIELDS",
    "VALIDITY_RULE_IDS",
    "audit_date_from_config",
    "derive_validity",
    "validity_impact",
]
