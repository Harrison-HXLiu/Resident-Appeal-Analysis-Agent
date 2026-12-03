from __future__ import annotations

import re
from dataclasses import dataclass


PHONE_RE = re.compile(r"(?<!\d)1[3-9]\d{9}(?!\d)")
LANDLINE_RE = re.compile(r"(?<!\d)0\d{2,3}[ -]?\d{7,8}(?!\d)")
ID_CARD_RE = re.compile(r"(?<!\d)\d{17}[\dXx](?!\d)")
EMAIL_RE = re.compile(r"[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}")
ADDRESS_RE = re.compile(
    r"(?:\u7701|\u5e02|\u53bf|\u533a|\u8def|\u9547|\u4e61|\u6751|\u793a\u8303\u533a|\u5c0f\u533a|\u95e8\u724c|\u697c\u680b|\u5355\u5143|\u5ba4|\u53f7\u697c)"
    r"[\w\u4e00-\u9fff\-]{0,20}\d+[\w\u4e00-\u9fff\-]{0,12}"
)
LONG_NUMBER_RE = re.compile(r"(?<!\d)\d{8,}(?!\d)")
URL_RE = re.compile(r"https?://\S+")
SALUTATION_RE = re.compile(r"(?m)^\s*[\u4e00-\u9fff]{2,4}(?=\s*[\uff1a:])")
TITLE_NAME_RE = re.compile(r"[\u4e00-\u9fff]{2,4}(?=\u540c\u5fd7|\u5148\u751f|\u5973\u58eb)")


@dataclass(frozen=True)
class RedactionResult:
    text: str
    counts: dict[str, int]
    flags: list[str]


def redact_text(text: str | None, *, limit: int | None = None) -> RedactionResult:
    """Mask common direct identifiers while preserving useful analytic context."""
    value = "" if text is None else str(text)
    counts: dict[str, int] = {}

    def sub(pattern: re.Pattern[str], replacement: str, name: str) -> None:
        nonlocal value
        value, n = pattern.subn(replacement, value)
        if n:
            counts[name] = counts.get(name, 0) + n

    sub(EMAIL_RE, "[\u90ae\u7bb1\u5df2\u8131\u654f]", "email")
    sub(ID_CARD_RE, "[\u8bc1\u4ef6\u53f7\u7801\u5df2\u8131\u654f]", "id_card")
    sub(PHONE_RE, "[\u624b\u673a\u53f7\u7801\u5df2\u8131\u654f]", "phone")
    sub(LANDLINE_RE, "[\u7535\u8bdd\u5df2\u8131\u654f]", "landline")
    sub(LONG_NUMBER_RE, "[\u7f16\u53f7\u5df2\u8131\u654f]", "long_number")
    sub(URL_RE, "[\u94fe\u63a5\u5df2\u8131\u654f]", "url")
    sub(ADDRESS_RE, "[\u8be6\u7ec6\u5730\u5740\u5df2\u8131\u654f]", "address")
    sub(TITLE_NAME_RE, "[\u59d3\u540d\u5df2\u8131\u654f]", "name")
    sub(SALUTATION_RE, "[\u59d3\u540d\u5df2\u8131\u654f]", "name")
    if limit is not None and len(value) > limit:
        value = value[:limit] + "..."
    return RedactionResult(text=value, counts=counts, flags=sorted(counts))


def contains_sensitive_patterns(text: str | None) -> list[str]:
    value = "" if text is None else str(text)
    flags = []
    for name, pattern in (
        ("phone", PHONE_RE), ("landline", LANDLINE_RE), ("id_card", ID_CARD_RE),
        ("email", EMAIL_RE), ("address", ADDRESS_RE), ("long_number", LONG_NUMBER_RE),
    ):
        if pattern.search(value):
            flags.append(name)
    return flags
