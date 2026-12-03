"""Deterministic, non-generative cleaning helpers for Phase 2.

The functions in this module never call an LLM, never truncate formal text, and
never mutate an input row in place.  ``clean_field`` returns a cleaned scalar;
``inspect_field`` exposes the PII-free metadata needed for impact statistics.
"""
from __future__ import annotations

import datetime as dt
import html
import math
import re
import unicodedata
from collections import Counter
from typing import Any, Iterable, Mapping

from national_agent.pipeline.normalization import clean_text, is_null, parse_temporal, raw_scalar


CORE_FIELDS = (
    "source_id",
    "external_id",
    "source_url",
    "province",
    "city",
    "city_code",
    "post_date",
    "title",
    "content",
    "reply_date",
    "reply",
    "dept",
    "ctype_raw",
    "topic_l1",
    "topic_l2",
    "collected_at",
)

RULE_IDS = frozenset(
    {
        "RADS-TXT-001",
        "RADS-TXT-002",
        "RADS-TXT-003",
        "RADS-TXT-004",
        "RADS-TXT-005",
        "RADS-TXT-006",
        "RADS-TXT-007",
        "RADS-TXT-008",
        "RADS-TXT-009",
        "RADS-TXT-010",
        "RADS-MISS-001",
        "RADS-MISS-002",
        "RADS-MISS-003",
        "RADS-MISS-004",
        "RADS-MISS-005",
        "RADS-DATE-001",
        "RADS-DATE-002",
        "RADS-DATE-003",
        "RADS-DATE-004",
        "RADS-DATE-005",
        "RADS-DATE-006",
        "RADS-VALID-001",
    }
)

DATE_FIELDS = frozenset({"post_date", "reply_date", "message_date"})
DATETIME_FIELDS = frozenset({"collected_at", "message_datetime", "reply_datetime"})
TEXT_FIELDS = frozenset(
    {
        "source_id",
        "external_id",
        "source_url",
        "province",
        "city",
        "city_code",
        "title",
        "content",
        "body",
        "reply",
        "reply_body",
        "dept",
        "department",
        "department_raw",
        "ctype_raw",
        "raw_category",
        "topic_l1",
        "topic_l2",
        "theme",
        "status",
        "satisfaction",
        "source_file_path",
        "source_pointer",
        "original_link",
        "original_link_raw",
        "raw_extension_json",
    }
)
DEFAULT_MISSING_TOKENS = frozenset({"", "null", "none", "nan", "n/a", "na", "undefined", "--", "—"})
MISSING_RULE_IDS = {
    "null": "RADS-MISS-001",
    "empty": "RADS-MISS-002",
    "whitespace": "RADS-MISS-003",
    "placeholder": "RADS-MISS-004",
    "empty_after_cleaning": "RADS-MISS-005",
}
_MOJIBAKE_MARKERS = ("Ã", "Â", "â€", "ðŸ", "ï¿½")
_CONTROL_RE = re.compile(r"[\x00-\x08\x0b\x0c\x0e-\x1f\x7f-\x9f]")
_BLANK_LINES_RE = re.compile(r"\n{3,}")
_HTML_ENTITY_RE = re.compile(r"&(?:amp|quot|apos|nbsp|lt|gt|#\d+|#x[0-9a-f]+);", re.IGNORECASE)


def coerce_audit_date(value: Any) -> dt.date:
    """Return an audit date from configuration without imposing a default date."""
    if isinstance(value, dt.datetime):
        return value.date()
    if isinstance(value, dt.date):
        return value
    if value is None:
        raise ValueError("audit_date must be supplied by configuration")
    # parse_temporal does not consult its audit_date argument; None avoids
    # inventing an observation cutoff while reusing the Phase1 parser.
    parsed = parse_temporal(value, None)  # type: ignore[arg-type]
    if parsed["status"] not in {"valid", "ambiguous"} or parsed["parsed_date"] is None:
        raise ValueError("audit_date is not a parseable date")
    return parsed["parsed_date"]


def _merge_rules(rules: Mapping[str, Any] | None, field: str) -> dict[str, Any]:
    source = dict(rules or {})
    fields_section = source.get("fields", {})
    if isinstance(fields_section, Mapping):
        field_rules = dict(fields_section.get(field, {}) or {})
    elif isinstance(fields_section, list):
        field_rules = dict(next((item for item in fields_section if isinstance(item, Mapping) and item.get("name") == field), {}) or {})
    else:
        field_rules = {}
    merged: dict[str, Any] = {}
    for key in ("text", "dates", "missing", "length"):
        section = source.get(key, {})
        if isinstance(section, Mapping):
            merged.update(dict(section))
    merged.update({key: value for key, value in source.items() if key not in {"fields", "text", "dates", "missing", "length"}})
    merged.update(field_rules)
    merged["field"] = field
    return merged


def _missing_semantic(value: Any, tokens: frozenset[str]) -> str | None:
    if value is None:
        return "null"
    if isinstance(value, float) and math.isnan(value):
        return "null"
    if isinstance(value, str):
        if value == "":
            return "empty"
        if not value.strip():
            return "whitespace"
        if value.strip().lower() in tokens:
            return "placeholder"
    return None


def _as_flag_list(value: Any) -> list[str]:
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


def _field_type(field: str, field_rules: Mapping[str, Any]) -> str:
    explicit = field_rules.get("type")
    if explicit:
        normalized = str(explicit).lower()
        if normalized in {"timestamp_utc", "timestamp"}:
            return "datetime"
        if normalized in {"date32", "date"}:
            return "date"
        if normalized in {"int32", "int64", "integer", "int"}:
            return "integer"
        return normalized
    if field in DATE_FIELDS:
        return "date"
    if field in DATETIME_FIELDS:
        return "datetime"
    if field in TEXT_FIELDS:
        return "text"
    if field in {"version_no", "source_rank", "source_row", "source_line"}:
        return "integer"
    return "string"


def inspect_field(value: Any, field: str, rules: Mapping[str, Any] | None = None) -> dict[str, Any]:
    """Clean one field and return deterministic, content-free impact metadata."""
    field_rules = _merge_rules(rules, field)
    field_type = _field_type(field, field_rules)
    raw = raw_scalar(value)
    tokens = frozenset(str(item).lower() for item in field_rules.get("missing_tokens", DEFAULT_MISSING_TOKENS))
    missing_semantic = _missing_semantic(value, tokens)
    flags: set[str] = set()
    rule_ids: set[str] = set()
    temporal: dict[str, Any] | None = None

    if missing_semantic is not None:
        flags.add(f"missing_{field}")
        rule_ids.add(MISSING_RULE_IDS[missing_semantic])
        temporal = None
        if field_type in {"date", "datetime"}:
            temporal = {"raw": raw, "parsed_date": None, "parsed_datetime": None, "precision": "missing", "status": "missing"}
            flags.add(f"{field}_missing")
            rule_ids.add("RADS-DATE-002")
        raw_display = raw if raw is not None else (value if isinstance(value, str) else None)
        return {
            "field": field,
            "type": field_type,
            "raw": raw_display,
            "value": None,
            "changed": value is not None,
            "missing": True,
            "missing_semantic": missing_semantic,
            "length_before": len(raw_display) if raw_display is not None else 0,
            "length_after": 0,
            "flags": sorted(flags),
            "rule_ids": sorted(rule_ids),
            "temporal": temporal,
        }

    if field_type in {"date", "datetime"}:
        audit_value = field_rules.get("audit_date")
        if audit_value is None:
            raise ValueError(f"rules.audit_date is required to clean date field {field}")
        audit_date = coerce_audit_date(audit_value)
        temporal = parse_temporal(value, audit_date)
        status = temporal["status"]
        precision = temporal["precision"]
        if status == "valid":
            cleaned = temporal["parsed_datetime"] if field_type == "datetime" else temporal["parsed_date"]
            flags.add(f"{field}_precision_{precision}")
            rule_ids.add("RADS-DATE-001")
        else:
            cleaned = None
            flags.add(f"{field}_{status}")
            rule_ids.add({"missing": "RADS-DATE-002", "invalid": "RADS-DATE-003", "ambiguous": "RADS-DATE-004"}.get(status, "RADS-DATE-003"))
            if status == "invalid":
                flags.add(f"invalid_{field}")
        if temporal["parsed_date"] is not None and temporal["parsed_date"] > audit_date:
            flags.add(f"future_{field}")
            rule_ids.add("RADS-DATE-005")
        result = {
            "field": field,
            "type": field_type,
            "raw": raw,
            "value": cleaned,
            "changed": raw != (cleaned.isoformat() if isinstance(cleaned, (dt.date, dt.datetime)) else cleaned),
            "missing": False,
            "missing_semantic": None,
            "length_before": len(raw) if raw is not None else 0,
            "length_after": 0,
            "flags": sorted(flags),
            "rule_ids": sorted(rule_ids),
            "temporal": temporal,
        }
        return result

    if field_type in {"integer", "number", "boolean"}:
        try:
            if field_type == "integer":
                cleaned = int(value)
            elif field_type == "number":
                cleaned = float(value)
            else:
                if isinstance(value, str):
                    lowered = value.strip().lower()
                    if lowered not in {"true", "false", "1", "0", "yes", "no"}:
                        raise ValueError("invalid boolean")
                    cleaned = lowered in {"true", "1", "yes"}
                else:
                    cleaned = bool(value)
        except (TypeError, ValueError):
            flags.add(f"invalid_{field}")
            cleaned = None
        return {
            "field": field,
            "type": field_type,
            "raw": raw,
            "value": cleaned,
            "changed": raw != cleaned,
            "missing": False,
            "missing_semantic": None,
            "length_before": len(raw) if raw is not None else 0,
            "length_after": 0,
            "flags": sorted(flags),
            "rule_ids": sorted(rule_ids),
            "temporal": None,
        }

    text = str(value)
    before = text
    if unicodedata.normalize("NFKC", text) != text:
        rule_ids.add("RADS-TXT-001")
    if re.search(r"<[^>]{1,200}>", text, re.IGNORECASE) or _HTML_ENTITY_RE.search(text):
        flags.add("html_cleaned")
        rule_ids.add("RADS-TXT-002")
        text = html.unescape(text)
    if _CONTROL_RE.search(text):
        flags.add("control_characters_removed")
        rule_ids.add("RADS-TXT-003")
    if _BLANK_LINES_RE.search(text):
        flags.add("blank_lines_collapsed")
        rule_ids.add("RADS-TXT-004")
    if re.search(r"[ \t\u00a0]{2,}| *\n *", text):
        flags.add("whitespace_normalized")
        rule_ids.add("RADS-TXT-005")
    if any(character in text for character in ("\u200b", "\ufeff")):
        flags.add("unicode_format_removed")
        rule_ids.add("RADS-TXT-006")
    if "\ufffd" in text:
        flags.add("encoding_replacement_character")
        rule_ids.add("RADS-TXT-007")
    if any(marker in text for marker in _MOJIBAKE_MARKERS):
        flags.add("mojibake")
        rule_ids.add("RADS-TXT-008")

    cleaned = clean_text(text)
    if cleaned is not None:
        cleaned = _CONTROL_RE.sub("", cleaned) or None
    if cleaned is None:
        flags.add(f"missing_{field}")
        flags.add("missing_after_cleaning")
        rule_ids.add("RADS-MISS-005")
    rule_ids.add("RADS-TXT-009")
    max_length = field_rules.get("max_length")
    if max_length is not None and cleaned is not None and len(cleaned) > int(max_length):
        flags.add("length_limit_exceeded")
        rule_ids.add("RADS-TXT-010")

    return {
        "field": field,
        "type": field_type,
        "raw": raw,
        "value": cleaned,
        "changed": before != (cleaned or ""),
        "missing": cleaned is None,
        "missing_semantic": "empty_after_cleaning" if cleaned is None else None,
        "length_before": len(before),
        "length_after": len(cleaned or ""),
        "flags": sorted(flags),
        "rule_ids": sorted(rule_ids),
        "temporal": None,
    }


def clean_field(value: Any, field: str, rules: Mapping[str, Any] | None = None) -> Any:
    """Return a cleaned scalar.  Formal text is never truncated."""
    return inspect_field(value, field, rules)["value"]


def clean_row(row: Mapping[str, Any], rules: Mapping[str, Any] | None = None) -> dict[str, Any]:
    """Return a cleaned copy of ``row`` and merge deterministic quality flags."""
    cleaned_row = dict(row)
    flags = set(_as_flag_list(row.get("quality_flags")))
    for field in CORE_FIELDS:
        if field == "quality_flags" or field not in row:
            continue
        result = inspect_field(row[field], field, rules)
        cleaned_row[field] = result["value"]
        flags.update(result["flags"])
    scalar_types = {"string", "text", "date", "date32", "datetime", "timestamp", "timestamp_utc", "integer", "int", "int32", "int64", "number", "float", "boolean", "bool"}
    for field in row:
        if field in CORE_FIELDS or field == "quality_flags":
            continue
        extra_rules = field_rules_for(rules, field)
        explicit_type = str(extra_rules.get("type", "")).lower()
        if explicit_type in scalar_types or field in DATE_FIELDS or field in DATETIME_FIELDS:
            result = inspect_field(row[field], field, rules)
            cleaned_row[field] = result["value"]
            flags.update(result["flags"])
    cleaned_row["quality_flags"] = sorted(flags)
    return cleaned_row


def field_rules_for(rules: Mapping[str, Any] | None, field: str) -> dict[str, Any]:
    """Expose field-specific rules for callers that need schema-driven extra fields."""
    fields_section = (rules or {}).get("fields", {})
    if isinstance(fields_section, Mapping):
        return dict(fields_section.get(field, {}) or {})
    if isinstance(fields_section, list):
        return dict(next((item for item in fields_section if isinstance(item, Mapping) and item.get("name") == field), {}) or {})
    return {}


def quality_impact(
    rows: Iterable[Mapping[str, Any]],
    rules: Mapping[str, Any] | None = None,
    fields: Iterable[str] | None = None,
) -> dict[str, Any]:
    """Aggregate cleaning impact over an iterator without retaining record content."""
    selected_fields = tuple(fields) if fields is not None else CORE_FIELDS
    field_stats: dict[str, Counter[str]] = {
        field: Counter() for field in selected_fields
    }
    flags: Counter[str] = Counter()
    rule_ids: Counter[str] = Counter()
    missing_semantics: Counter[str] = Counter()
    input_flags: Counter[str] = Counter()
    row_count = 0
    changed_rows = 0
    for row in rows:
        row_count += 1
        row_changed = False
        input_flags.update(_as_flag_list(row.get("quality_flags")))
        for field in selected_fields:
            if field == "quality_flags" or field not in row:
                continue
            result = inspect_field(row[field], field, rules)
            stats = field_stats[field]
            stats["present"] += 1
            stats["missing"] += int(result["missing"])
            stats["changed"] += int(result["changed"])
            stats["length_before"] += int(result["length_before"])
            stats["length_after"] += int(result["length_after"])
            if result["missing_semantic"]:
                missing_semantics[result["missing_semantic"]] += 1
            flags.update(result["flags"])
            rule_ids.update(result["rule_ids"])
            row_changed = row_changed or result["changed"]
        changed_rows += int(row_changed)
    return {
        "rows": row_count,
        "changed_rows": changed_rows,
        "fields": {
            field: {
                **dict(stats),
                "missing_rate": round(stats["missing"] / stats["present"], 6) if stats["present"] else 0.0,
                "change_rate": round(stats["changed"] / stats["present"], 6) if stats["present"] else 0.0,
            }
            for field, stats in field_stats.items()
        },
        "flags": dict(sorted(flags.items())),
        "rule_ids": dict(sorted(rule_ids.items())),
        "missing_semantics": dict(sorted(missing_semantics.items())),
        "input_quality_flags": dict(sorted(input_flags.items())),
    }


__all__ = [
    "CORE_FIELDS",
    "RULE_IDS",
    "clean_field",
    "clean_row",
    "coerce_audit_date",
    "field_rules_for",
    "inspect_field",
    "quality_impact",
]
