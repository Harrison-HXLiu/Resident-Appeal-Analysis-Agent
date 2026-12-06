from __future__ import annotations

import datetime as dt
import html
import json
import re
import unicodedata
from html.parser import HTMLParser
from typing import Any
from urllib.parse import parse_qsl, urlencode, urlsplit, urlunsplit

from national_agent.registries.common import clean_scalar, normalize_city, stable_hash

_NULL_TOKENS = {"", "null", "none", "nan", "n/a", "na", "undefined", "--", "—"}
_HTML_RE = re.compile(r"<[^>]{1,120}>|&nbsp;|&lt;|&gt;", re.IGNORECASE)
_PHONE_RE = re.compile(r"(?<!\d)1[3-9]\d{9}(?!\d)")
_IDCARD_RE = re.compile(r"(?<!\d)\d{17}[\dXx](?!\d)")
_EMAIL_RE = re.compile(r"[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}")
_ADDRESS_RE = re.compile(r"(?:省|市|县|区|镇|乡|村|示范小区|小区|门牌|楼栋|单元|室|号楼)[\w\u4e00-\u9fff\-]{0,20}\d+[\w\u4e00-\u9fff\-]{0,12}")
_BLOCK_TAGS = {"br", "p", "div", "li", "tr", "td", "th", "h1", "h2", "h3", "h4", "h5", "h6", "section", "article"}
_TRACKING_PARAMS = {
    "gclid", "dclid", "fbclid", "msclkid", "mc_cid", "mc_eid", "igshid", "yclid",
    "ref_src", "ref_url", "spm", "scm", "share_source", "share_from",
}
_STABLE_ID_PARAMS = {
    "id", "message_id", "messageid", "msg_id", "msgid", "notice_id", "noticeid",
    "article_id", "articleid", "content_id", "contentid", "docid", "newsid", "wid", "sid",
}
_UNSTABLE_PATH_SEGMENTS = {"", "index", "index.html", "list", "list.html", "search", "home"}


def normalize_link(value: Any) -> str | None:
    """Remove fragments and known tracking parameters while preserving id/unknown parameters."""
    text = clean_text(value)
    if not text:
        return None
    text = text.strip()
    try:
        parts = urlsplit(text)
    except ValueError:
        return text.split("#", 1)[0] or None
    if not parts.scheme and not parts.netloc:
        return text.split("#", 1)[0] or None
    filtered = [
        (key, item)
        for key, item in parse_qsl(parts.query, keep_blank_values=True)
        if not key.lower().startswith("utm_") and key.lower() not in _TRACKING_PARAMS
    ]
    return urlunsplit(
        (
            parts.scheme.lower(),
            parts.netloc.lower(),
            parts.path or "/",
            urlencode(filtered, doseq=True),
            "",
        )
    )


def is_stable_link(value: Any) -> bool:
    """Only links with a meaningful path or explicit id parameter may define identity."""
    text = clean_text(value)
    if not text:
        return False
    try:
        parts = urlsplit(text)
    except ValueError:
        return False
    segments = [segment for segment in parts.path.split("/") if segment]
    if segments and segments[-1].lower() not in _UNSTABLE_PATH_SEGMENTS:
        return True
    for key, _ in parse_qsl(parts.query, keep_blank_values=True):
        normalized_key = key.lower().replace("-", "_")
        if normalized_key in _STABLE_ID_PARAMS:
            return True
    return False


class _HTMLTextExtractor(HTMLParser):
    def __init__(self) -> None:
        super().__init__(convert_charrefs=True)
        self.parts: list[str] = []

    def handle_data(self, data: str) -> None:
        self.parts.append(data)

    def handle_starttag(self, tag: str, attrs: list[tuple[str, str | None]]) -> None:
        if tag.lower() in _BLOCK_TAGS:
            self.parts.append("\n")

    def handle_endtag(self, tag: str) -> None:
        if tag.lower() in _BLOCK_TAGS:
            self.parts.append("\n")


def is_null(value: Any) -> bool:
    if value is None:
        return True
    if isinstance(value, float) and value != value:
        return True
    if isinstance(value, str):
        return value.strip().lower() in _NULL_TOKENS
    return False


def clean_text(value: Any) -> str | None:
    if is_null(value):
        return None
    if isinstance(value, (dt.datetime, dt.date)):
        text = value.isoformat()
    elif isinstance(value, (dict, list)):
        text = json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":"))
    else:
        text = str(value)
    text = unicodedata.normalize("NFKC", text).replace("\r\n", "\n").replace("\r", "\n")
    text = text.replace("\u200b", "").replace("\ufeff", "")
    if _HTML_RE.search(text):
        parser = _HTMLTextExtractor()
        try:
            parser.feed(text)
            text = "".join(parser.parts)
        except Exception:
            text = re.sub(r"<[^>]+>", " ", text)
        text = html.unescape(text)
    text = re.sub(r"[\x00-\x08\x0b\x0c\x0e-\x1f]", "", text)
    text = re.sub(r"[ \t\u00a0]+", " ", text)
    text = re.sub(r" *\n *", "\n", text)
    text = re.sub(r"\n{3,}", "\n\n", text).strip()
    return text or None


def raw_scalar(value: Any) -> str | None:
    if is_null(value):
        return None
    if isinstance(value, (dt.datetime, dt.date)):
        return value.isoformat()
    if isinstance(value, (dict, list)):
        return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":"))
    return str(value).replace("\r\n", "\n").replace("\r", "\n").strip() or None


def _coerce_datetime(value: Any) -> tuple[dt.datetime | None, str]:
    if isinstance(value, dt.datetime):
        return value, "datetime"
    if isinstance(value, dt.date):
        return dt.datetime.combine(value, dt.time()), "date"
    if isinstance(value, bool):
        return None, "invalid"
    if isinstance(value, (int, float)):
        try:
            from openpyxl.utils.datetime import from_excel

            converted = from_excel(float(value))
            if isinstance(converted, dt.time):
                return None, "invalid"
            return converted, "datetime"
        except Exception:
            return None, "invalid"
    text = clean_scalar(value)
    if not text:
        return None, "missing"
    text = text.replace("年", "-").replace("月", "-").replace("日", " ").replace("时", ":").replace("分", ":").replace("秒", "")
    text = re.sub(r"\s+", " ", text).strip()
    # Explicit common formats avoid locale-dependent ambiguity.
    patterns = [
        (re.compile(r"^(\d{4})[-/.](\d{1,2})[-/.](\d{1,2})(?:[ T](\d{1,2}):(\d{2})(?::(\d{2}))?)?$"), "ymd"),
        (re.compile(r"^(\d{4})(\d{2})(\d{2})$"), "ymd"),
        (re.compile(r"^(\d{4})[-/.](\d{1,2})$"), "ym"),
    ]
    for pattern, kind in patterns:
        match = pattern.match(text)
        if not match:
            continue
        try:
            year = int(match.group(1))
            month = int(match.group(2))
            if kind == "ym":
                return dt.datetime(year, month, 1), "month"
            day = int(match.group(3))
            hour = int(match.group(4) or 0)
            minute = int(match.group(5) or 0)
            second = int(match.group(6) or 0)
            precision = "datetime" if match.group(4) else "date"
            return dt.datetime(year, month, day, hour, minute, second), precision
        except ValueError:
            return None, "invalid"
    try:
        from dateutil import parser

        parsed = parser.parse(text, fuzzy=False, yearfirst=False, dayfirst=False)
        precision = "datetime" if any(token in text for token in (":", "T")) else "date"
        return parsed, precision
    except Exception:
        return None, "invalid"


def parse_temporal(value: Any, audit_date: dt.date) -> dict[str, Any]:
    parsed, precision = _coerce_datetime(value)
    raw = raw_scalar(value)
    if parsed is None:
        status = "missing" if precision == "missing" else precision
        return {"raw": raw, "parsed_date": None, "parsed_datetime": None, "precision": precision, "status": status}
    if parsed.year < 1900 or parsed.year > 2100:
        return {"raw": raw, "parsed_date": None, "parsed_datetime": None, "precision": precision, "status": "invalid"}
    status = "ambiguous" if precision == "month" else "valid"
    return {
        "raw": raw,
        "parsed_date": parsed.date(),
        "parsed_datetime": parsed if precision == "datetime" else None,
        "precision": precision,
        "status": status,
    }


def text_quality_flags(text: str) -> set[str]:
    flags: set[str] = set()
    if _HTML_RE.search(text):
        flags.add("html_cleaned")
    if "\ufffd" in text or ("Ã" in text and "Â" in text):
        flags.add("mojibake")
    if _PHONE_RE.search(text):
        flags.add("pii_phone")
    if _IDCARD_RE.search(text):
        flags.add("pii_idcard")
    if _EMAIL_RE.search(text):
        flags.add("pii_email")
    if _ADDRESS_RE.search(text):
        flags.add("pii_address")
    return flags


def normalize_record(
    picked: dict[str, Any],
    raw_extension: dict[str, Any],
    raw_hash: str,
    source: dict[str, Any],
    pointer: str,
    sheet: str | None,
    row_no: int | None,
    line_no: int | None,
    json_pointer: str | None,
    duplicate_header_mapping: bool,
    unmapped_fields: list[str],
    audit_date: dt.date,
) -> dict[str, Any]:
    title = clean_text(picked.get("title"))
    body = clean_text(picked.get("body"))
    reply_body = clean_text(picked.get("reply_body"))
    department_raw = clean_text(picked.get("reply_department"))
    department = re.sub(r"\s+", "", department_raw) if department_raw else None
    raw_category = clean_text(picked.get("category"))
    message_time = parse_temporal(picked.get("message_time"), audit_date)
    reply_time = parse_temporal(picked.get("reply_time"), audit_date)
    message_date = message_time["parsed_date"]
    reply_date = reply_time["parsed_date"]
    platform_message_id = clean_text(picked.get("message_id"))
    original_link_raw = clean_text(picked.get("original_link"))
    original_link = normalize_link(original_link_raw)
    record_city = clean_text(picked.get("city"))
    record_province = clean_text(picked.get("province"))
    record_district = clean_text(picked.get("district"))
    record_platform = clean_text(picked.get("platform"))

    combined = "\n".join(item for item in (title, body, reply_body) if item)
    flags = text_quality_flags(combined)
    if not title:
        flags.add("missing_title")
    if not body:
        flags.add("empty_body")
    elif len(body) < 20:
        flags.add("short_body")
    if len(body or "") > 5000:
        flags.add("long_body")
    if message_time["status"] == "missing":
        flags.add("missing_message_date")
    elif message_time["status"] in {"invalid", "ambiguous"}:
        flags.add("invalid_message_date" if message_time["status"] == "invalid" else "ambiguous_message_date")
    if reply_time["status"] == "invalid":
        flags.add("invalid_reply_date")
    if message_date and reply_date and reply_date < message_date:
        flags.add("reply_before_message")
    if message_date and message_date > audit_date:
        flags.add("future_message_date")
    if reply_date and reply_date > audit_date:
        flags.add("future_reply_date")
    if duplicate_header_mapping:
        flags.add("duplicate_header_mapping")
    if unmapped_fields:
        flags.add("unmapped_fields")
    if source.get("city_code") == "unknown":
        flags.add("unknown_city")
    if source.get("platform_key") == "unknown":
        flags.add("unknown_platform")
    if original_link and not is_stable_link(original_link):
        flags.add("unstable_original_link")
    admin_mismatch = False
    if record_city and source.get("city_name") not in {"", "unknown"}:
        admin_mismatch = normalize_city(record_city) != normalize_city(source.get("city_name"))
    if record_province and source.get("province_name"):
        admin_mismatch = admin_mismatch or normalize_province_for_compare(record_province) != normalize_province_for_compare(source.get("province_name"))
    if admin_mismatch:
        flags.add("admin_mismatch")

    content_payload = {
        "title": title,
        "body": body,
        "reply_body": reply_body,
        "department": department,
        "message_date": message_date.isoformat() if message_date else None,
        "reply_date": reply_date.isoformat() if reply_date else None,
        "raw_category": raw_category,
    }
    content_hash = stable_hash(json.dumps(content_payload, ensure_ascii=False, sort_keys=True, separators=(",", ":")), 64)
    chinese = bool(re.search(r"[\u4e00-\u9fff]", combined))
    latin = bool(re.search(r"[A-Za-z]", combined))
    language = "zh" if chinese and not latin else ("mixed" if chinese and latin else "unknown")
    pii_flags = sorted(flag for flag in flags if flag.startswith("pii_"))
    raw_extension_json = json.dumps(
        {str(key): raw_scalar(value) for key, value in raw_extension.items() if not is_null(value)},
        ensure_ascii=False,
        sort_keys=True,
        separators=(",", ":"),
    )

    return {
        "source_file_id": source["source_file_id"],
        "source_file_path": source["relative_path"],
        "source_file_sha256": source.get("raw_file_sha256", ""),
        "source_role": source["source_role"],
        "source_rank": int(source["source_rank"]),
        "source_schema": source.get("schema_id", ""),
        "source_sheet": sheet,
        "source_row": row_no,
        "source_line": line_no,
        "source_json_pointer": json_pointer,
        "source_pointer": pointer,
        "platform_key": source["platform_key"],
        "platform_name": source.get("platform_name", ""),
        "source_city_code": source["city_code"],
        "source_city_name": source["city_name"],
        "source_province_name": source.get("province_name", ""),
        "city_confidence": source.get("city_confidence", "unknown"),
        "platform_confidence": source.get("platform_confidence", "unknown"),
        "record_city_name": record_city,
        "record_province_name": record_province,
        "record_district_name": record_district,
        "record_platform_name": record_platform,
        "message_date": message_date,
        "reply_date": reply_date,
        "message_datetime": message_time["parsed_datetime"],
        "reply_datetime": reply_time["parsed_datetime"],
        "message_date_status": message_time["status"],
        "reply_date_status": reply_time["status"],
        "message_time_raw": message_time["raw"],
        "reply_time_raw": reply_time["raw"],
        "title": title,
        "body": body,
        "reply_body": reply_body,
        "department": department,
        "department_raw": department_raw,
        "raw_category": raw_category,
        "theme": clean_text(picked.get("theme")),
        "status": clean_text(picked.get("status")),
        "satisfaction": clean_text(picked.get("satisfaction")),
        "platform_message_id": platform_message_id,
        "original_link": original_link,
        "original_link_raw": original_link_raw,
        "language": language,
        "raw_hash": raw_hash,
        "content_hash": content_hash,
        "raw_extension_json": raw_extension_json,
        "duplicate_header_mapping": duplicate_header_mapping,
        "admin_mismatch": admin_mismatch,
        "unmapped_field_count": len(unmapped_fields),
        "pii_flags": pii_flags,
        "quality_flags": sorted(flags),
        "mapping_version": source.get("mapping_version", ""),
        "pipeline_version": source.get("pipeline_version", ""),
        "version_no": 1,
        "dedupe_reason": "pending",
        "duplicate_of_observation_id": None,
        "duplicate_group_id": None,
        "is_current": False,
    }


def normalize_province_for_compare(value: str) -> str:
    text = clean_scalar(value)
    for suffix in ("壮族自治区", "回族自治区", "维吾尔自治区", "自治区", "省"):
        if text.endswith(suffix):
            text = text[: -len(suffix)]
            break
    return text
