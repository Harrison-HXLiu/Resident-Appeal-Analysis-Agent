"""Privacy minimization for imported message batches.

Only text features remain. Direct identifiers are redacted before any record is
allowed into the candidate warehouse, and per-record hit counts are reported.
No cross-platform identity linking or personal profiling is performed here.
"""
from __future__ import annotations

import re
from typing import Any

_PATTERNS: tuple[tuple[str, re.Pattern[str], str], ...] = (
    ("MOBILE", re.compile(r"(?<!\d)1[3-9]\d{9}(?!\d)"), "[MOBILE]"),
    ("ID_CARD", re.compile(r"(?<!\d)\d{6}(?:19|20)\d{2}(?:0[1-9]|1[0-2])"
                           r"(?:0[1-9]|[12]\d|3[01])\d{3}[\dXx](?!\d)"), "[ID_CARD]"),
    ("EMAIL", re.compile(r"[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}"), "[EMAIL]"),
    ("LANDLINE", re.compile(r"(?<!\d)0\d{2,3}-\d{7,8}(?!\d)"), "[LANDLINE]"),
    ("BANK_CARD", re.compile(r"(?<!\d)\d{16,19}(?!\d)"), "[BANK_CARD]"),
)

ALLOWED_TEXT_FIELDS = ("title", "content", "reply", "dept", "ctype_raw")
FORBIDDEN_COLUMNS = ("name", "real_name", "id_card", "id_number", "phone", "mobile",
                     "contact", "email", "address", "home_address", "ip", "user_id",
                     "姓名", "身份证", "手机号", "联系电话", "邮箱", "地址", "住址")


def redact_text(text: str | None) -> tuple[str | None, dict[str, int]]:
    if not text:
        return text, {}
    hits: dict[str, int] = {}
    result = text
    for name, pattern, replacement in _PATTERNS:
        result, count = pattern.subn(replacement, result)
        if count:
            hits[name] = hits.get(name, 0) + count
    return result, hits


def scrub_record(record: dict[str, Any]) -> tuple[dict[str, Any], dict[str, int]]:
    """Redact allowed text fields; drop any forbidden column smuggled in metadata."""
    total: dict[str, int] = {}
    for field in ALLOWED_TEXT_FIELDS:
        value = record.get(field)
        if isinstance(value, str):
            record[field], hits = redact_text(value)
            for name, count in hits.items():
                total[name] = total.get(name, 0) + count
    for column in FORBIDDEN_COLUMNS:
        record.pop(column, None)
    record["privacy_hits"] = total
    record["privacy_filtered"] = bool(total)
    return record, total
