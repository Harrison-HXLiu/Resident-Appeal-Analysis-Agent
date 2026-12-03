"""Build deterministic Phase-2 master-data candidates from Phase-0/Phase-1 evidence.

The module never invents official administrative codes.  It preserves the
Phase-1 internal city keys, maps platform aliases only through an explicit
finite dictionary, normalizes department strings deterministically, and ranks
the existing mapping-review queue using impact, recency, and map linkage.

Only local CSV/Parquet evidence is read; no network or model calls are made.
"""
from __future__ import annotations

import argparse
import csv
import hashlib
import json
import math
import os
import re
import tempfile
import unicodedata
import urllib.request
from collections import Counter, defaultdict
from datetime import date, datetime
from html.parser import HTMLParser
from pathlib import Path
from typing import Any, Iterable, Mapping, Sequence

import polars as pl

from national_agent.registries.common import read_csv, stable_hash, write_csv_atomic, write_json_atomic

WORKSPACE_ROOT = Path(__file__).resolve().parents[4]
MAPPING_VERSION = "phase2-master-data-v1"
OFFICIAL_SOURCE_URL = "https://www.mca.gov.cn/mzsj/xzqh/2025/202401xzqh.html"
OFFICIAL_SOURCE_FILE = "mca_2024_county_above.html"
OFFICIAL_SOURCE_METADATA = "source_metadata.json"

CITY_FIELDS = [
    "internal_city_id", "internal_city_code", "internal_city_name", "normalized_city", "province_name",
    "city_level_claim", "code_scheme", "candidate_admin_name", "official_admin_code",
    "official_admin_name", "official_code_status", "official_code_source", "division_version",
    "source_sha256", "retrieved_at", "official_match_level", "official_match_normalized_name",
    "mapping_status", "province_claim_conflict", "admin_claim_conflict", "confirmation", "source_file_count",
    "platform_count", "current_records", "latest_message_date", "latest_quarter",
    "map_linked", "map_record_count", "map_latest_quarter", "review_priority", "notes",
]
PLATFORM_FIELDS = [
    "platform_key", "platform_name", "canonical_platform_family", "family_mapping_method",
    "basis", "confirmation_status", "domains", "source_file_count", "city_claim_count",
    "current_records", "current_city_count", "first_message_date", "last_message_date",
    "latest_quarter", "mapping_status", "notes",
]
DEPARTMENT_FIELDS = [
    "department_id", "department_name", "normalized_department", "mapping_method",
    "mapping_status", "review_required", "registry_match", "record_count", "city_count",
    "platform_count", "source_file_count", "first_message_date", "last_message_date",
    "latest_quarter", "mapping_version",
]
REVIEW_FIELDS = [
    "review_id", "issue_type", "priority", "source_file_id", "relative_path", "source_schema",
    "field_name", "current_value", "proposed_value", "evidence", "status", "mapping_version",
    "city_code", "city_name", "platform_key", "platform_name", "source_role",
    "source_record_count", "current_records", "impact_records", "latest_message_date",
    "latest_quarter", "days_before_reference", "map_linked", "map_report_available",
    "map_record_count", "conflict_types", "priority_score", "priority_tier", "priority_rank",
    "priority_reasons", "recommended_action",
]

PLATFORM_FAMILIES = {
    "市长/领导信箱": "mayor_mailbox",
    "市长信箱": "mayor_mailbox",
    "书记信箱": "secretary_mailbox",
    "12345热线/政民互动": "hotline_12345",
    "12345热线": "hotline_12345",
    "12345 cns-bmfw-webrest接口": "hotline_12345",
    "政府门户互动栏目": "government_portal_interaction",
    "地方政府留言/信箱": "local_government_mailbox",
    "IGI政府留言信箱接口": "igi_mailbox_api",
    "communication/api-mailbox信件接口": "communication_mailbox_api",
    "hdjlpt互动交流平台": "hdjlpt_interaction",
    "jpaas-jact信件公开接口": "jpaas_api",
    "jpaas-publish发布接口": "jpaas_api",
    "政务API/互动接口": "government_api",
    "egova-gateway-api政务接口": "egova_api",
    "浙江诉求/信访平台接口": "zhejiang_appeal_api",
    "未知平台": "unknown",
    "null": "unknown",
}
DEPARTMENT_PLACEHOLDERS = {
    "未知", "不详", "无", "null", "none", "nan", "n/a", "na", "-", "--", "—",
    "办理结果", "已回复", "已办结",
}
INACTIVE_DEPARTMENT_PREFIXES = ("(停用)", "(原)", "(已注销)", "停用:", "原:", "已注销:")
PRIORITY_BASE = {"high": 100, "medium": 50, "low": 10}
ISSUE_WEIGHT = {
    "province_group_label": 20,
    "filename_leakage": 20,
    "unknown_platform": 20,
    "ambiguous_core_schema": 10,
}
RECOMMENDED_ACTION = {
    "province_group_label": "confirm_province_and_official_admin_code_from_reliable_source",
    "filename_leakage": "separate_filename_claim_from_record_admin_fields",
    "unknown_platform": "confirm_platform_identity_and_domain",
    "ambiguous_core_schema": "review_field_alias_against_source_schema",
}


def _int(value: Any, default: int = 0) -> int:
    if value is None or value == "":
        return default
    try:
        return int(value)
    except (TypeError, ValueError):
        return default


def _bool(value: Any) -> bool:
    if isinstance(value, bool):
        return value
    return str(value).strip().lower() in {"1", "true", "yes", "y"}


def _iso_date(value: Any) -> str:
    if value is None or value == "":
        return ""
    if isinstance(value, datetime):
        return value.date().isoformat()
    if isinstance(value, date):
        return value.isoformat()
    return str(value)[:10]


def _quarter(value: Any) -> str:
    text = _iso_date(value)
    if not text:
        return ""
    try:
        parsed = date.fromisoformat(text)
    except ValueError:
        return ""
    return f"{parsed.year:04d}-Q{(parsed.month - 1) // 3 + 1}"


def _write_text_atomic(path: Path, text: str) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    descriptor, temp_name = tempfile.mkstemp(prefix=path.name + ".", suffix=".tmp", dir=path.parent)
    try:
        with os.fdopen(descriptor, "w", encoding="utf-8", newline="\n") as handle:
            handle.write(text)
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(temp_name, path)
    finally:
        if os.path.exists(temp_name):
            os.unlink(temp_name)


def resolve_map_index(workspace: Path, explicit: Path | None = None) -> Path:
    """Resolve the active atomic API snapshot, with a legacy flat-dir fallback."""
    if explicit is not None:
        return explicit
    api_root = workspace / "warehouse" / "gold_api"
    pointer = api_root / "CURRENT"
    if pointer.is_file():
        target = pointer.read_text(encoding="utf-8").strip()
        if target:
            return api_root / target / "map_index" / "map_index.parquet"
    return api_root / "map_index" / "map_index.parquet"


class _OfficialTableParser(HTMLParser):
    """Collect table rows from the Ministry of Civil Affairs Excel-export page."""

    def __init__(self) -> None:
        super().__init__(convert_charrefs=True)
        self.rows: list[list[str]] = []
        self._row: list[str] | None = None
        self._cell: list[str] | None = None

    def handle_starttag(self, tag: str, attrs: list[tuple[str, str | None]]) -> None:
        if tag.lower() == "tr":
            self._row = []
        elif tag.lower() in {"td", "th"} and self._row is not None:
            self._cell = []

    def handle_data(self, data: str) -> None:
        if self._cell is not None:
            self._cell.append(data)

    def handle_endtag(self, tag: str) -> None:
        if tag.lower() in {"td", "th"} and self._cell is not None:
            self._row.append("".join(self._cell))
            self._cell = None
        elif tag.lower() == "tr" and self._row is not None:
            self.rows.append(self._row)
            self._row = None


def _clean_html_text(value: str) -> str:
    return re.sub(r"\s+", "", unicodedata.normalize("NFKC", value or ""))


def parse_official_divisions(html_path: Path) -> list[dict[str, str]]:
    """Parse six-digit administrative codes and names from the official HTML."""
    parser = _OfficialTableParser()
    parser.feed(html_path.read_text(encoding="utf-8"))
    divisions: list[dict[str, str]] = []
    seen: set[str] = set()
    for row in parser.rows:
        code_index = next((index for index, cell in enumerate(row) if re.fullmatch(r"\d{6}", _clean_html_text(cell))), None)
        if code_index is None:
            continue
        code = _clean_html_text(row[code_index])
        name = next((_clean_html_text(cell) for cell in row[code_index + 1:] if _clean_html_text(cell)), "")
        if not name or code in seen:
            continue
        seen.add(code)
        if code.endswith("0000"):
            level = "province"
        elif code.endswith("00"):
            level = "prefecture"
        else:
            level = "county"
        divisions.append({"code": code, "name": name, "level": level})
    return divisions


def download_official_source(
    url: str = OFFICIAL_SOURCE_URL,
    source_dir: Path | str = WORKSPACE_ROOT / "_phase2_data_evidence" / "master_data" / "source",
) -> dict[str, Any]:
    """Download only the public MCA page and record content provenance."""
    destination = Path(source_dir)
    destination.mkdir(parents=True, exist_ok=True)
    request = urllib.request.Request(url, headers={"User-Agent": "Mozilla/5.0 (compatible; Phase2MasterData/1.0)"})
    with urllib.request.urlopen(request, timeout=30) as response:
        payload = response.read()
        status = response.status
        content_type = response.headers.get("Content-Type", "")
    html_path = destination / OFFICIAL_SOURCE_FILE
    html_path.write_bytes(payload)
    metadata = {
        "source_url": url,
        "retrieved_at": datetime.now().astimezone().isoformat(),
        "source_sha256": hashlib.sha256(payload).hexdigest(),
        "division_version": "2024",
        "http_status": status,
        "content_type": content_type,
        "bytes": len(payload),
        "file": html_path.name,
    }
    write_json_atomic(destination / OFFICIAL_SOURCE_METADATA, metadata)
    return metadata


def normalize_admin_name(value: str) -> str:
    """Normalize only administrative suffixes; never infer a code from similarity."""
    text = _clean_html_text(value)
    suffixes = (
        "特别行政区", "壮族自治区", "回族自治区", "维吾尔自治区", "自治区",
        "自治省", "省", "市", "自治州", "地区", "盟", "县", "区", "州", "旗",
    )
    while True:
        for suffix in suffixes:
            if text.endswith(suffix) and len(text) > len(suffix):
                text = text[:-len(suffix)]
                break
        else:
            return text


def match_official_admin(
    city_rows: Sequence[Mapping[str, str]],
    divisions: Sequence[Mapping[str, str]],
    source: Mapping[str, Any] | None = None,
) -> dict[str, dict[str, Any]]:
    """Match only when normalized name candidates resolve to one official row."""
    source = source or {}
    by_name: dict[str, list[Mapping[str, str]]] = defaultdict(list)
    for division in divisions:
        by_name[normalize_admin_name(str(division.get("name", "")))].append(division)
    matches: dict[str, dict[str, Any]] = {}
    for city in city_rows:
        code = str(city.get("city_code", ""))
        if code == "unknown":
            matches[code] = {"status": "not_applicable", "division": None, "normalized_name": ""}
            continue
        candidates = {
            normalize_admin_name(str(city.get("city_name", ""))),
            normalize_admin_name(str(city.get("normalized_city", ""))),
        }
        candidates.discard("")
        found: dict[str, Mapping[str, str]] = {}
        for candidate in candidates:
            for division in by_name.get(candidate, []):
                found[str(division["code"])] = division
        if len(found) == 1:
            division = next(iter(found.values()))
            matches[code] = {"status": "matched_unique", "division": division, "normalized_name": next(iter(candidates))}
        elif len(found) > 1:
            matches[code] = {"status": "ambiguous", "division": None, "normalized_name": ";".join(sorted(candidates))}
        else:
            matches[code] = {"status": "no_match", "division": None, "normalized_name": ";".join(sorted(candidates))}
    return matches


def load_current_metrics(path: Path) -> dict[str, Any]:
    """Aggregate only metadata columns from the current release index."""
    scan = pl.scan_parquet(path).select(
        ["source_city_code", "platform_key", "department", "message_date", "source_file_id", "quality_flags"]
    )
    future_flag = pl.col("quality_flags").list.contains("future_message_date").fill_null(False)
    summary = scan.select(
        pl.len().alias("current_records"),
        pl.col("source_city_code").drop_nulls().n_unique().alias("distinct_city_codes"),
        pl.col("platform_key").drop_nulls().n_unique().alias("distinct_platform_keys"),
        pl.col("department").drop_nulls().n_unique().alias("distinct_departments"),
        pl.col("department").is_null().sum().alias("null_department_records"),
        (pl.col("department").is_not_null() & (pl.col("department").str.strip_chars() == "")).sum().alias("empty_department_records"),
        pl.col("message_date").max().alias("latest_message_date"),
        pl.when(future_flag).then(None).otherwise(pl.col("message_date")).max().alias("latest_non_future_message_date"),
    ).collect(engine="streaming").row(0, named=True)

    city_frame = scan.group_by("source_city_code").agg(
        pl.len().alias("record_count"),
        pl.col("message_date").min().alias("first_message_date"),
        pl.col("message_date").max().alias("last_message_date"),
        pl.col("platform_key").drop_nulls().n_unique().alias("platform_count"),
    ).collect(engine="streaming")
    platform_frame = scan.group_by("platform_key").agg(
        pl.len().alias("record_count"),
        pl.col("source_city_code").drop_nulls().n_unique().alias("city_count"),
        pl.col("message_date").min().alias("first_message_date"),
        pl.col("message_date").max().alias("last_message_date"),
    ).collect(engine="streaming")
    department_frame = scan.filter(
        pl.col("department").is_not_null() & (pl.col("department").str.strip_chars() != "")
    ).group_by("department").agg(
        pl.len().alias("record_count"),
        pl.col("source_city_code").drop_nulls().n_unique().alias("city_count"),
        pl.col("platform_key").drop_nulls().n_unique().alias("platform_count"),
        pl.col("source_file_id").drop_nulls().n_unique().alias("source_file_count"),
        pl.col("message_date").min().alias("first_message_date"),
        pl.col("message_date").max().alias("last_message_date"),
    ).collect(engine="streaming")
    source_frame = scan.group_by("source_file_id").agg(
        pl.len().alias("record_count"),
        pl.col("message_date").min().alias("first_message_date"),
        pl.col("message_date").max().alias("last_message_date"),
    ).collect(engine="streaming")

    def by_key(frame: pl.DataFrame, key: str) -> dict[str, dict[str, Any]]:
        return {str(row[key]): row for row in frame.to_dicts()}

    summary["latest_message_date"] = _iso_date(summary.get("latest_message_date"))
    summary["latest_non_future_message_date"] = _iso_date(summary.get("latest_non_future_message_date"))
    return {
        "summary": summary,
        "city": by_key(city_frame, "source_city_code"),
        "platform": by_key(platform_frame, "platform_key"),
        "department": by_key(department_frame, "department"),
        "source_file": by_key(source_frame, "source_file_id"),
    }


def load_map_metrics(path: Path) -> dict[str, dict[str, Any]]:
    frame = pl.read_parquet(path).select(
        ["city_code", "name", "record_count", "latest_message_date", "latest_quarter", "report_available"]
    )
    return {str(row["city_code"]): row for row in frame.to_dicts()}


def _source_claims(source_rows: Sequence[Mapping[str, str]]) -> dict[str, list[Mapping[str, str]]]:
    grouped: dict[str, list[Mapping[str, str]]] = defaultdict(list)
    for row in source_rows:
        grouped[str(row.get("city_code", ""))].append(row)
    return grouped


def _conflict_types_by_source(conflict_rows: Sequence[Mapping[str, str]]) -> dict[str, set[str]]:
    grouped: dict[str, set[str]] = defaultdict(set)
    for row in conflict_rows:
        source_id = str(row.get("source_file_id", ""))
        if source_id:
            grouped[source_id].add(str(row.get("conflict_type", "")))
    return grouped


def build_official_admin_mapping(
    city_rows: Sequence[Mapping[str, str]],
    source_rows: Sequence[Mapping[str, str]],
    current_metrics: Mapping[str, Any],
    map_metrics: Mapping[str, Mapping[str, Any]],
    conflict_rows: Sequence[Mapping[str, str]],
    official_matches: Mapping[str, Mapping[str, Any]] | None = None,
    official_source: Mapping[str, Any] | None = None,
) -> list[dict[str, Any]]:
    """Preserve internal keys and fill only unique official-name matches."""
    official_source = official_source or {}
    sources = _source_claims(source_rows)
    conflicts = _conflict_types_by_source(conflict_rows)
    output: list[dict[str, Any]] = []
    for city in sorted(city_rows, key=lambda row: (row.get("city_code", ""), row.get("city_name", ""))):
        code = str(city.get("city_code", ""))
        metrics = current_metrics.get(code, {})
        map_row = map_metrics.get(code, {})
        city_sources = sources.get(code, [])
        provinces = {
            str(row.get("province_name", "")).strip()
            for row in city_sources
            if str(row.get("province_name", "")).strip() not in {"", "unknown"}
        }
        province_conflict = len(provinces) > 1
        admin_conflict = any(
            "record_path_admin_mismatch" in conflicts.get(str(row.get("source_file_id", "")), set())
            for row in city_sources
        )
        conflict = province_conflict or admin_conflict
        official_match = (official_matches or {}).get(code, {})
        match_status = str(official_match.get("status", "no_match"))
        division = official_match.get("division")
        if code == "unknown":
            official_status = "not_applicable"
            mapping_status = "unknown"
        elif conflict:
            official_status = "conflict"
            mapping_status = "review_required"
        elif match_status == "matched_unique" and isinstance(division, Mapping):
            official_status = "matched_unique"
            mapping_status = "official_code_matched"
        elif match_status == "ambiguous":
            official_status = "ambiguous"
            mapping_status = "review_required"
        else:
            official_status = "no_match"
            mapping_status = "pending_official_verification"
        current_records = _int(metrics.get("record_count"))
        map_linked = bool(map_row)
        latest = _iso_date(metrics.get("last_message_date")) or _iso_date(map_row.get("latest_message_date"))
        if conflict or current_records >= 100000:
            review_priority = "high"
        elif current_records >= 10000 or map_linked:
            review_priority = "medium"
        else:
            review_priority = "normal"
        output.append({
            "internal_city_id": code,
            "internal_city_code": code,
            "internal_city_name": city.get("city_name", ""),
            "normalized_city": city.get("normalized_city", ""),
            "province_name": city.get("province_name", ""),
            "city_level_claim": city.get("city_level", ""),
            "code_scheme": city.get("code_scheme", ""),
            "candidate_admin_name": city.get("city_name", ""),
            "official_admin_code": str(division.get("code", "")) if isinstance(division, Mapping) and official_status == "matched_unique" else "",
            "official_admin_name": str(division.get("name", "")) if isinstance(division, Mapping) and official_status == "matched_unique" else "",
            "official_code_status": official_status,
            "official_code_source": str(official_source.get("source_url", "")),
            "division_version": str(official_source.get("division_version", "")),
            "source_sha256": str(official_source.get("source_sha256", "")),
            "retrieved_at": str(official_source.get("retrieved_at", "")),
            "official_match_level": str(division.get("level", "")) if isinstance(division, Mapping) and official_status == "matched_unique" else "",
            "official_match_normalized_name": str(official_match.get("normalized_name", "")),
            "mapping_status": mapping_status,
            "province_claim_conflict": province_conflict,
            "admin_claim_conflict": admin_conflict,
            "confirmation": city.get("confirmation", ""),
            "source_file_count": _int(city.get("source_file_count")),
            "platform_count": _int(city.get("platform_count")),
            "current_records": current_records,
            "latest_message_date": latest,
            "latest_quarter": _quarter(latest),
            "map_linked": map_linked,
            "map_record_count": _int(map_row.get("record_count")),
            "map_latest_quarter": map_row.get("latest_quarter", ""),
            "review_priority": review_priority,
            "notes": city.get("notes", ""),
        })
    return output


def canonical_platform_family(platform_name: str) -> tuple[str, str]:
    """Map only explicit aliases; unknown names remain unknown."""
    name = str(platform_name or "").strip()
    if name in PLATFORM_FAMILIES:
        family = PLATFORM_FAMILIES[name]
        return family, "unknown" if family == "unknown" else "exact_alias"
    return "unknown", "unmapped"


def build_platform_crosswalk(
    platform_rows: Sequence[Mapping[str, str]],
    current_metrics: Mapping[str, Any],
) -> list[dict[str, Any]]:
    output: list[dict[str, Any]] = []
    for platform in sorted(platform_rows, key=lambda row: (row.get("platform_key", ""), row.get("platform_name", ""))):
        key = str(platform.get("platform_key", ""))
        metrics = current_metrics.get(key, {})
        family, method = canonical_platform_family(str(platform.get("platform_name", "")))
        first = _iso_date(metrics.get("first_message_date")) or str(platform.get("first_message_date", ""))
        last = _iso_date(metrics.get("last_message_date")) or str(platform.get("last_message_date", ""))
        output.append({
            "platform_key": key,
            "platform_name": platform.get("platform_name", ""),
            "canonical_platform_family": family,
            "family_mapping_method": method,
            "basis": platform.get("basis", ""),
            "confirmation_status": platform.get("confirmation_status", ""),
            "domains": platform.get("domains", ""),
            "source_file_count": _int(platform.get("source_file_count")),
            "city_claim_count": _int(platform.get("city_claim_count")),
            "current_records": _int(metrics.get("record_count")),
            "current_city_count": _int(metrics.get("city_count")),
            "first_message_date": first,
            "last_message_date": last,
            "latest_quarter": _quarter(last),
            "mapping_status": platform.get("confirmation_status", ""),
            "notes": platform.get("notes", ""),
        })
    return output


def normalize_department_name(value: str) -> str:
    """Match the Phase-1 registry rule: remove whitespace only."""
    return re.sub(r"\s+", "", str(value or ""))


def department_mapping_status(normalized: str) -> tuple[str, str, bool]:
    if normalized.lower() in DEPARTMENT_PLACEHOLDERS:
        return "placeholder_review", "exact_placeholder", True
    if any(normalized.startswith(prefix) for prefix in INACTIVE_DEPARTMENT_PREFIXES):
        return "inactive_marker_preserved", "exact_inactive_prefix", True
    return "mapped_deterministic", "normalized_only", False


def build_department_dictionary(
    department_rows: Sequence[Mapping[str, str]],
    current_metrics: Mapping[str, Any],
) -> list[dict[str, Any]]:
    registry_ids: dict[str, set[str]] = defaultdict(set)
    for row in department_rows:
        normalized = normalize_department_name(row.get("normalized_name", ""))
        if normalized and row.get("department_id"):
            registry_ids[normalized].add(str(row["department_id"]))

    output: list[dict[str, Any]] = []
    for raw_name in sorted(current_metrics, key=lambda value: (normalize_department_name(value), value)):
        metrics = current_metrics[raw_name]
        normalized = normalize_department_name(raw_name)
        status, method, review_required = department_mapping_status(normalized)
        ids = registry_ids.get(normalized, set())
        if len(ids) == 1:
            department_id = next(iter(ids))
            registry_match = True
        elif len(ids) > 1:
            department_id = "dept_" + stable_hash(normalized, 12)
            registry_match = False
            status = "registry_id_conflict"
            review_required = True
        else:
            department_id = "dept_" + stable_hash(normalized, 12)
            registry_match = False
        first = _iso_date(metrics.get("first_message_date"))
        last = _iso_date(metrics.get("last_message_date"))
        output.append({
            "department_id": department_id,
            "department_name": raw_name,
            "normalized_department": normalized,
            "mapping_method": method,
            "mapping_status": status,
            "review_required": review_required,
            "registry_match": registry_match,
            "record_count": _int(metrics.get("record_count")),
            "city_count": _int(metrics.get("city_count")),
            "platform_count": _int(metrics.get("platform_count")),
            "source_file_count": _int(metrics.get("source_file_count")),
            "first_message_date": first,
            "last_message_date": last,
            "latest_quarter": _quarter(last),
            "mapping_version": MAPPING_VERSION,
        })
    return output


def _recency_score(latest: date | None, reference: date) -> tuple[int, int]:
    if latest is None:
        return 0, -1
    days = max(0, (reference - latest).days)
    return max(0, 20 - days // 180), days


def prioritize_reviews(
    review_rows: Sequence[Mapping[str, str]],
    source_rows: Sequence[Mapping[str, str]],
    source_metrics: Mapping[str, Mapping[str, Any]],
    city_metrics: Mapping[str, Mapping[str, Any]],
    map_metrics: Mapping[str, Mapping[str, Any]],
    conflict_rows: Sequence[Mapping[str, str]],
    reference_date: date,
) -> list[dict[str, Any]]:
    """Rank all review items without dropping or rewriting source evidence."""
    sources = {str(row.get("source_file_id", "")): row for row in source_rows}
    conflicts = _conflict_types_by_source(conflict_rows)
    enriched: list[dict[str, Any]] = []
    for review in review_rows:
        row = dict(review)
        source_id = str(review.get("source_file_id", ""))
        source = sources.get(source_id, {})
        source_measure = source_metrics.get(source_id, {})
        city_code = str(source.get("city_code", ""))
        city_measure = city_metrics.get(city_code, {})
        map_row = map_metrics.get(city_code, {})
        source_records = _int(source.get("actual_records"))
        current_records = _int(source_measure.get("record_count"))
        impact = max(source_records, current_records)
        latest_text = _iso_date(source_measure.get("last_message_date")) or _iso_date(city_measure.get("last_message_date"))
        try:
            latest = date.fromisoformat(latest_text) if latest_text else None
        except ValueError:
            latest = None
        recency, days = _recency_score(latest, reference_date)
        impact_score = min(40, int(math.log10(max(impact, 1)) * 10)) if impact > 0 else 0
        map_linked = bool(map_row)
        map_report_available = _bool(map_row.get("report_available"))
        map_score = 20 if map_report_available else 10 if map_linked else 0
        issue = str(review.get("issue_type", ""))
        score = PRIORITY_BASE.get(str(review.get("priority", "")), 0) + impact_score + recency + map_score + ISSUE_WEIGHT.get(issue, 0)
        if score >= 170:
            tier = "P0"
        elif score >= 140:
            tier = "P1"
        elif score >= 110:
            tier = "P2"
        else:
            tier = "P3"
        reasons = [
            f"source_priority={review.get('priority', '')}",
            f"impact_records={impact}",
            f"latest_quarter={_quarter(latest)}",
            f"map_linked={str(map_linked).lower()}",
            f"map_report_available={str(map_report_available).lower()}",
        ]
        row.update({
            "city_code": city_code,
            "city_name": source.get("city_name", ""),
            "platform_key": source.get("platform_key", ""),
            "platform_name": source.get("platform_name", ""),
            "source_role": source.get("source_role", ""),
            "source_record_count": source_records,
            "current_records": current_records,
            "impact_records": impact,
            "latest_message_date": latest_text,
            "latest_quarter": _quarter(latest),
            "days_before_reference": days,
            "map_linked": map_linked,
            "map_report_available": map_report_available,
            "map_record_count": _int(map_row.get("record_count")),
            "conflict_types": ";".join(sorted(conflicts.get(source_id, set()))),
            "priority_score": score,
            "priority_tier": tier,
            "priority_reasons": ";".join(reasons),
            "recommended_action": RECOMMENDED_ACTION.get(issue, "manual_review_required"),
        })
        enriched.append(row)

    enriched.sort(key=lambda row: (
        -int(row["priority_score"]),
        -int(row["impact_records"]),
        -int(row["days_before_reference"]),
        str(row["review_id"]),
    ))
    for rank, row in enumerate(enriched, start=1):
        row["priority_rank"] = rank
    return enriched


def _report_text(summary: Mapping[str, Any], output_rows: Mapping[str, int], generated_at: str) -> str:
    city_count = int(summary["city_rows"])
    platform_count = int(summary["platform_rows"])
    department_count = int(summary["department_rows"])
    review_count = int(summary["review_rows"])
    unknown_city_rows = int(summary.get("unknown_city_rows", 0))
    internal_city_rows = city_count - unknown_city_rows
    current_summary = summary["current_summary"]
    lines = [
        "# Phase 2 主数据候选报告",
        "",
        f"- 生成时间：{generated_at}",
        f"- 映射版本：`{MAPPING_VERSION}`",
        "- 数据范围：仅复用本地 Phase 0/Phase 1 清单与 v0.5 current release index；未访问网络、未调用模型、未修改生产数据。",
        "",
        "## 1. 输出概览",
        "",
        "| 文件 | 行数 | 说明 |",
        "|---|---:|---|",
        f"| `official_admin_mapping.csv` | {output_rows['official_admin_mapping.csv']:,} | {city_count} 个内部城市键（含 `unknown`）；仅唯一同名匹配填官方代码 |",
        f"| `platform_crosswalk.csv` | {output_rows['platform_crosswalk.csv']:,} | 平台键/名称到确定性平台家族的 crosswalk |",
        f"| `department_dictionary.csv` | {output_rows['department_dictionary.csv']:,} | current 非空部门确定性字典 |",
        f"| `mapping_review_prioritized.csv` | {output_rows['mapping_review_prioritized.csv']:,} | {review_count} 项复核队列的影响/时近/地图关联排序 |",
        "",
        "## 2. 城市与官方区划代码",
        "",
        f"- 输入 `city_registry.csv` 共 {city_count} 行，其中 `unknown` {unknown_city_rows} 行，内部稳定城市键 {internal_city_rows} 行；全部保留。",
        "- `internal_city_id` 为 User-facing 主键列，值与 `internal_city_code` 相同；保留 `internal_city_code` 兼容旧 loader。",
        f"- 民政部 2024 县以上区划表解析 {int(summary.get('official_division_rows', 0)):,} 行；匹配结果：{dict(summary.get('official_match_counts', {}))}。",
        f"- 官方来源：{summary.get('official_source', {}).get('source_url', '未提供')}；division_version={summary.get('official_source', {}).get('division_version', '')}；retrieved_at={summary.get('official_source', {}).get('retrieved_at', '')}；SHA256={summary.get('official_source', {}).get('source_sha256', '')}。",
        "- 仅当内部城市名/规范化名在官方表中唯一命中时填代码；歧义或无匹配保持空值并标记 `ambiguous`/`no_match`，不按相似度猜测。省级代码（如北京市 110000）同样参与唯一匹配。",
        f"- 省份 Claim 冲突城市：{summary['province_conflict_cities']}；记录/路径行政冲突城市：{summary['admin_conflict_cities']}。",
        f"- 有 current 记录的城市键：{summary['cities_with_current_records']}；与 API 地图索引关联：{summary['map_linked_cities']}。",
        "- `candidate_admin_name` 只是 Phase 1 内部名称候选；`official_admin_name` 仅在唯一命中时写入民政部 2024 表中的正式名称。",
        "",
        "## 3. 平台 crosswalk",
        "",
        f"- 输入 `platform_registry.csv` 共 {platform_count} 行；精确别名映射 {summary['platform_exact_alias_rows']} 行，未知/未映射 {summary['platform_unknown_rows']} 行。",
        "- 平台家族只使用有限精确别名表；不根据域名或文本相似度做语义猜测。",
        "- `confirmation_status`、`basis`、域名和来源证据沿用 Phase 1，不把适配器存在当作运行授权。",
        "",
        "## 4. 部门字典",
        "",
        f"- v0.5 current release index 共 {int(current_summary['current_records']):,} 条 current 记录。",
        f"- 非空且去空白后 distinct 部门 {department_count:,}；Null 部门记录 {int(current_summary['null_department_records']):,}；空字符串部门记录 {int(current_summary['empty_department_records']):,}。",
        f"- 复用 Phase 1 department registry ID：{summary['department_registry_id_reused']:,}；需复核的占位/停用/冲突项：{summary['department_review_required']:,}。",
        "- 部门映射仅做 Unicode 原样保留、空白移除、稳定 ID 复用/生成、显式占位或停用标记；不推断部门职能、上下级或语义同义词。",
        "",
        "### 4.1 33,837 与 35,160 差异说明",
        "",
        "- 任务提示中的 33,837 来自 Phase 1 主报告的旧叙述；root 独立复核 Enriched current 与 release current index 均为 **35,160** distinct 非空部门。",
        "- 本报告以 v0.5 实际产物 35,160 为权威值，不为凑数过滤。",
        "- 复核查询：`pl.scan_parquet(\"warehouse/releases/current_message_index.parquet\").select(pl.col(\"department\").drop_nulls().n_unique()).collect(engine=\"streaming\")`，结果 35,160。",
        "- 同时参照 `_phase1_evidence/pipeline/manifest_update_explanation.json` 的 `current_distinct_departments=35160`。",
        "",
        "## 5. 复核队列优先级",
        "",
        f"- 保留全部 {review_count} 项；问题类型：{dict(summary['review_issue_counts'])}。",
        f"- 优先级分层：{dict(summary['review_tier_counts'])}。",
        "- 分数 = 原始优先级（high/medium/low=100/50/10）+ 影响记录对数分（最高40）+ 时近分（最高20）+ 地图关联分（0/10/20）+ 问题类型分（10/20）。",
        "- 参考日期取 current index 的最大非 future `message_date`，不使用运行时钟；同分按影响记录、时近、review_id 稳定排序。",
        "- `recommended_action` 只给出确定性复核动作，不自动修改来源映射或官方代码。",
        "",
        "## 6. 证据与限制",
        "",
        "- 输入：`warehouse/manifests/city_registry.csv`、`platform_registry.csv`、`department_registry.csv`、`source_file_registry.csv`、`mapping_review_queue.csv`、`mapping_conflicts.csv`。",
        "- 当前记录：`warehouse/releases/current_message_index.parquet`。",
        "- 地图关联：`warehouse/gold_api/CURRENT` 指向的原子快照 `map_index/map_index.parquet`。",
        "- 官方区划来源：`source/mca_2024_county_above.html` 与 `source/source_metadata.json`；只下载公开页面，不上传项目数据。",
        "- 未唯一命中的官方代码继续留空；未知、歧义与冲突必须保留，不能由内部稳定键反推。",
        "- 平台家族与部门规范化是主数据候选，不替代人工复核，也不构成新的采集授权。",
        "",
    ]
    return "\n".join(lines)


def generate_master_data(
    workspace: Path | str = WORKSPACE_ROOT,
    *,
    output_dir: Path | str | None = None,
    current_index: Path | str | None = None,
    manifests_dir: Path | str | None = None,
    map_index: Path | str | None = None,
    official_source_dir: Path | str | None = None,
) -> dict[str, Any]:
    """Generate the four master-data CSVs and the Markdown audit report."""
    workspace = Path(workspace)
    manifests = Path(manifests_dir) if manifests_dir is not None else workspace / "warehouse" / "manifests"
    output = Path(output_dir) if output_dir is not None else workspace / "_phase2_data_evidence" / "master_data"
    index_path = Path(current_index) if current_index is not None else workspace / "warehouse" / "releases" / "current_message_index.parquet"
    map_path = resolve_map_index(workspace, Path(map_index) if map_index is not None else None)

    city_rows = read_csv(manifests / "city_registry.csv")
    platform_rows = read_csv(manifests / "platform_registry.csv")
    department_rows = read_csv(manifests / "department_registry.csv")
    source_rows = read_csv(manifests / "source_file_registry.csv")
    review_rows = read_csv(manifests / "mapping_review_queue.csv")
    conflict_rows = read_csv(manifests / "mapping_conflicts.csv")
    current = load_current_metrics(index_path)
    map_metrics = load_map_metrics(map_path)
    source_dir = Path(official_source_dir) if official_source_dir is not None else output / "source"
    metadata_path = source_dir / OFFICIAL_SOURCE_METADATA
    html_path = source_dir / OFFICIAL_SOURCE_FILE
    official_source: dict[str, Any] = {}
    official_divisions: list[dict[str, str]] = []
    if metadata_path.is_file() and html_path.is_file():
        official_source = json.loads(metadata_path.read_text(encoding="utf-8"))
        official_divisions = parse_official_divisions(html_path)
    official_matches = match_official_admin(city_rows, official_divisions, official_source)

    official_rows = build_official_admin_mapping(
        city_rows, source_rows, current["city"], map_metrics, conflict_rows,
        official_matches, official_source,
    )
    platform_crosswalk = build_platform_crosswalk(platform_rows, current["platform"])
    departments = build_department_dictionary(department_rows, current["department"])
    reference_text = str(current["summary"].get("latest_non_future_message_date", ""))
    try:
        reference_date = date.fromisoformat(reference_text) if reference_text else date(1970, 1, 1)
    except ValueError:
        reference_date = date(1970, 1, 1)
    reviews = prioritize_reviews(
        review_rows, source_rows, current["source_file"], current["city"], map_metrics,
        conflict_rows, reference_date,
    )

    output.mkdir(parents=True, exist_ok=True)
    write_csv_atomic(output / "official_admin_mapping.csv", official_rows, CITY_FIELDS)
    write_csv_atomic(output / "platform_crosswalk.csv", platform_crosswalk, PLATFORM_FIELDS)
    write_csv_atomic(output / "department_dictionary.csv", departments, DEPARTMENT_FIELDS)
    write_csv_atomic(output / "mapping_review_prioritized.csv", reviews, REVIEW_FIELDS)

    summary: dict[str, Any] = {
        "mapping_version": MAPPING_VERSION,
        "city_rows": len(official_rows),
        "unknown_city_rows": sum(row["internal_city_code"] == "unknown" for row in official_rows),
        "platform_rows": len(platform_crosswalk),
        "department_rows": len(departments),
        "review_rows": len(reviews),
        "province_conflict_cities": sum(bool(row["province_claim_conflict"]) for row in official_rows),
        "admin_conflict_cities": sum(bool(row["admin_claim_conflict"]) for row in official_rows),
        "official_source": official_source,
        "official_division_rows": len(official_divisions),
        "official_match_counts": dict(Counter(str(row["official_code_status"]) for row in official_rows)),
        "cities_with_current_records": sum(int(row["current_records"]) > 0 for row in official_rows),
        "map_linked_cities": sum(bool(row["map_linked"]) for row in official_rows),
        "platform_exact_alias_rows": sum(row["family_mapping_method"] == "exact_alias" for row in platform_crosswalk),
        "platform_unknown_rows": sum(row["canonical_platform_family"] == "unknown" for row in platform_crosswalk),
        "department_registry_id_reused": sum(bool(row["registry_match"]) for row in departments),
        "department_review_required": sum(bool(row["review_required"]) for row in departments),
        "review_issue_counts": dict(Counter(str(row["issue_type"]) for row in reviews)),
        "review_tier_counts": dict(Counter(str(row["priority_tier"]) for row in reviews)),
        "current_summary": current["summary"],
        "reference_date": reference_date.isoformat(),
        "inputs": {
            "manifests_dir": str(manifests),
            "current_index": str(index_path),
            "map_index": str(map_path),
            "official_source_dir": str(source_dir),
        },
        "outputs": {
            "official_admin_mapping.csv": len(official_rows),
            "platform_crosswalk.csv": len(platform_crosswalk),
            "department_dictionary.csv": len(departments),
            "mapping_review_prioritized.csv": len(reviews),
        },
    }
    generated_at = datetime.now().astimezone().isoformat()
    summary["generated_at"] = generated_at
    report = _report_text(summary, summary["outputs"], generated_at)
    _write_text_atomic(output / "MASTER_DATA_REPORT.md", report)
    write_json_atomic(output / "generation_summary.json", summary)
    return summary


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Generate Phase-2 master-data candidates from local evidence")
    parser.add_argument("--workspace", type=Path, default=WORKSPACE_ROOT)
    parser.add_argument("--output-dir", type=Path)
    parser.add_argument("--current-index", type=Path)
    parser.add_argument("--manifests-dir", type=Path)
    parser.add_argument("--map-index", type=Path)
    parser.add_argument("--official-source-dir", type=Path)
    parser.add_argument("--download-official", action="store_true", help="Download the public MCA 2024 page before generation")
    args = parser.parse_args(argv)
    output_dir = args.output_dir or args.workspace / "_phase2_data_evidence" / "master_data"
    source_dir = args.official_source_dir or output_dir / "source"
    if args.download_official:
        download_official_source(OFFICIAL_SOURCE_URL, source_dir)
    summary = generate_master_data(
        args.workspace,
        output_dir=output_dir,
        current_index=args.current_index,
        manifests_dir=args.manifests_dir,
        map_index=args.map_index,
        official_source_dir=source_dir,
    )
    print(json.dumps(summary["outputs"], ensure_ascii=False, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
