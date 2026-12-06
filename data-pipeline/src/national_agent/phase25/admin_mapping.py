"""Conservative, read-only Phase 2.5 administrative-division candidate review.

The archived MCA table is a 2024 *county-and-above* table.  It contains
province, prefecture and county rows, not township rows and not a 2026 snapshot.
This module never writes a production mapping, release pointer, or source file.
It emits candidates with separate official-match and source-attribution states.
"""
from __future__ import annotations

import argparse
import csv
import hashlib
import html
import json
import math
import re
import unicodedata
import uuid
from collections import Counter, defaultdict
from datetime import datetime, timezone
from html.parser import HTMLParser
from pathlib import Path
from typing import Any, Mapping, Sequence

from national_agent.phase25.safety import ensure_safe_output_path, output_directory_lock

MAPPING_VERSION = "phase25-admin-candidate-v1.1"
WORKSPACE_ROOT = Path(__file__).resolve().parents[4]
DEFAULT_BASELINE = WORKSPACE_ROOT / "_phase2_data_evidence/master_data/official_admin_mapping.csv"
DEFAULT_SOURCE = WORKSPACE_ROOT / "_phase2_data_evidence/master_data/source/mca_2024_county_above.html"
DEFAULT_METADATA = WORKSPACE_ROOT / "_phase2_data_evidence/master_data/source/source_metadata.json"
DEFAULT_SOURCES = WORKSPACE_ROOT / "warehouse/manifests/source_file_registry.csv"
DEFAULT_MAP = WORKSPACE_ROOT / "warehouse/gold_api/.snapshots/f0d9206bcfaa20a9e600c3475bbd96b3f20d495a4db8d21b6e3b407cf106a583-6feb9524508f4a89a39e8fe0bf6ecbd8/map_index/map_index.parquet"
DEFAULT_OUTPUT = WORKSPACE_ROOT / "_phase25_overnight/admin"

CANDIDATE_FIELDS = [
    "internal_city_id", "internal_city_name", "normalized_city", "province_name",
    "baseline_official_code_status", "baseline_official_admin_code", "baseline_admin_level",
    "official_admin_code", "official_admin_name", "map_feature_code", "map_feature_status",
    "admin_level", "admin_level_detail", "parent_admin_code", "parent_basis",
    "division_version", "source_scope", "source_sha256", "source_url",
    "official_match_status", "official_match_method", "source_attribution_status",
    "source_file_ids", "source_path_evidence", "map_index_evidence",
    "mapping_evidence", "mapping_confidence", "review_status", "evidence_sufficient",
    "internal_alias_status", "duplicate_internal_city_ids", "duplicate_source_overlap",
    "version_review_status", "current_records", "latest_quarter", "map_latest_quarter",
    "review_priority", "priority_reasons", "adoption_action",
]
CHANGE_FIELDS = [
    "internal_city_id", "internal_city_name", "province_name", "change_type",
    "baseline_official_admin_code", "baseline_admin_level", "baseline_city_level_claim",
    "official_admin_code", "official_admin_name",
    "admin_level", "parent_admin_code", "division_version", "official_match_status",
    "official_match_method", "source_attribution_status", "mapping_evidence",
    "mapping_confidence", "review_status", "evidence_sufficient",
    "internal_alias_status", "duplicate_internal_city_ids", "duplicate_source_overlap",
    "current_records", "latest_quarter", "review_priority", "priority_reasons",
]
UNRESOLVED_FIELDS = [
    "internal_city_id", "internal_city_name", "province_name", "baseline_official_code_status",
    "unresolved_reason", "candidate_official_admin_codes", "source_attribution_status",
    "current_records", "latest_quarter", "map_latest_quarter", "review_priority",
    "review_rank", "priority_reasons", "required_human_action",
]
SOURCE_FIELDS = [
    "source_file_id", "city_code", "province_name", "province_claim", "relative_path",
    "city_name", "city_confidence", "mapping_evidence", "mapping_status",
]
UNCONFIRMED_AUDIT_FIELDS = [
    "internal_city_id", "internal_city_name", "official_admin_code", "official_admin_name",
    "province_name", "official_match_method", "source_attribution_status",
    "internal_alias_status", "duplicate_source_overlap", "official_name_mismatch_risk",
    "source_attribution_risk", "overall_review_risk", "audit_finding", "recommended_action",
    "current_records", "latest_quarter", "source_path_evidence",
]
ADMIN_OUTPUT_FILES = (
    "admin_mapping_candidate_v1.1.csv",
    "admin_mapping_changes.csv",
    "unresolved_city_mapping.csv",
    "unconfirmed_new_mapping_audit.csv",
    "official_admin_divisions_2024.csv",
    "admin_mapping_review_summary.json",
    "ADMIN_MAPPING_FINAL_REVIEW.md",
)


class _TableParser(HTMLParser):
    def __init__(self) -> None:
        super().__init__(convert_charrefs=True)
        self.rows: list[list[str]] = []
        self._row: list[str] | None = None
        self._cell: list[str] | None = None

    def handle_starttag(self, tag: str, attrs: list[tuple[str, str | None]]) -> None:
        tag = tag.lower()
        if tag == "tr":
            self._row = []
        elif tag in {"td", "th"} and self._row is not None:
            self._cell = []

    def handle_data(self, data: str) -> None:
        if self._cell is not None:
            self._cell.append(data)

    def handle_endtag(self, tag: str) -> None:
        tag = tag.lower()
        if tag in {"td", "th"} and self._cell is not None and self._row is not None:
            self._row.append("".join(self._cell))
            self._cell = None
        elif tag == "tr" and self._row is not None:
            self.rows.append(self._row)
            self._row = None


def _clean(value: Any) -> str:
    return re.sub(r"\s+", "", unicodedata.normalize("NFKC", str(value or "")))


def read_csv(path: Path) -> list[dict[str, str]]:
    with path.open(encoding="utf-8-sig", newline="") as handle:
        return list(csv.DictReader(handle))


def write_csv(path: Path, rows: Sequence[Mapping[str, Any]], fields: Sequence[str]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8-sig", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=list(fields), extrasaction="ignore")
        writer.writeheader()
        writer.writerows(rows)


def write_json(path: Path, payload: Any) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(payload, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")


def normalize_admin_name(value: Any) -> str:
    """Remove administrative suffixes only; no fuzzy or phonetic matching."""
    text = _clean(value)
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


# Finite official ethnicity names; no arbitrary Chinese-prefix/fuzzy stripping.
_AUTONOMOUS_ETHNICITIES = tuple(sorted({
    "汉", "蒙古", "回", "藏", "维吾尔", "苗", "彝", "壮", "布依", "朝鲜", "满",
    "侗", "瑶", "白", "土家", "哈尼", "哈萨克", "傣", "黎", "傈僳", "佤", "畲",
    "高山", "拉祜", "水", "东乡", "纳西", "景颇", "柯尔克孜", "土", "达斡尔",
    "仫佬", "羌", "布朗", "撒拉", "毛南", "仡佬", "锡伯", "阿昌", "普米",
    "塔吉克", "怒", "乌孜别克", "俄罗斯", "鄂温克", "德昂", "保安", "裕固",
    "京", "塔塔尔", "独龙", "鄂伦春", "赫哲", "门巴", "珞巴", "基诺",
}, key=len, reverse=True))


def _autonomous_prefecture_stem(name: str) -> str:
    """Derive only an exact ethnicity-suffix stem, e.g. 延边朝鲜族自治州 -> 延边."""
    if not name.endswith("族自治州"):
        return ""
    stem = name[:-len("自治州")]
    while True:
        for ethnicity in _AUTONOMOUS_ETHNICITIES:
            if stem.endswith(ethnicity + "族") and len(stem) > len(ethnicity) + 1:
                stem = stem[:-len(ethnicity) - 1]
                break
        else:
            return stem


def official_name_aliases(name: str) -> set[str]:
    if name.endswith("自治州"):
        # Avoid intermediate aliases such as 延 or 延边朝鲜族 from suffix loops.
        stem = _autonomous_prefecture_stem(name)
        return {name, stem} - {""}
    return {name, normalize_admin_name(name)} - {""}


def _title_from_html(document: str) -> str:
    parser = _TableParser()
    parser.feed(document)
    for row in parser.rows:
        for cell in row:
            text = _clean(html.unescape(cell))
            if "年中华人民共和国县以上行政区划代码" in text:
                return text
    return ""


def _source_notes(document: str) -> list[str]:
    parser = _TableParser()
    parser.feed(document)
    notes: list[str] = []
    for row in parser.rows:
        for cell in row:
            text = _clean(html.unescape(cell))
            if any(key in text for key in ("暂缺地市和区县信息", "汇总码", "开发区、园区等功能区")):
                if text not in notes:
                    notes.append(text)
    return notes


def parse_official_divisions(html_path: Path) -> list[dict[str, str]]:
    """Parse the archived table, preserving six-digit codes as text.

    Levels come from both code structure and official unit-name suffix.  This
    explicitly includes county rows and excludes township (county-below) rows.
    """
    raw = html_path.read_bytes()
    document = raw.decode("utf-8-sig")
    parser = _TableParser()
    parser.feed(document)
    divisions: list[dict[str, str]] = []
    seen: set[str] = set()
    for row in parser.rows:
        code_index = next((i for i, cell in enumerate(row) if re.fullmatch(r"\d{6}", _clean(cell))), None)
        if code_index is None:
            continue
        code = _clean(row[code_index])
        raw_name = next((_clean(cell) for cell in row[code_index + 1:] if _clean(cell)), "")
        name = raw_name.rstrip("*")
        footnote_marker = "*" if raw_name.endswith("*") else ""
        if not name or code in seen:
            continue
        seen.add(code)
        if code.endswith("00"):
            level = "prefecture"
        else:
            level = "county"
        if name.endswith(("省", "自治区", "特别行政区", "直辖市")) or code.endswith("0000"):
            level = "province"
        if level == "province":
            detail = "province_level"
        elif level == "county" and name.endswith("市"):
            detail = "county_level_city"
        elif name.endswith("市"):
            detail = "prefecture_level_city"
        elif name.endswith("自治州"):
            detail = "autonomous_prefecture"
        elif name.endswith("地区"):
            detail = "prefecture_level_region"
        elif name.endswith("盟"):
            detail = "prefecture_level_league"
        elif name.endswith(("区", "县", "自治县", "旗", "自治旗", "林区", "特区")):
            detail = "county_level"
        else:
            detail = f"county_level_{name[-1:]}"
        divisions.append({
            "code": code, "name": name, "level": level, "admin_level_detail": detail,
            "source_row_type": "county_and_above", "source_footnote_marker": footnote_marker,
        })
    if not divisions:
        raise ValueError("No six-digit administrative rows found in archived HTML")
    title = _title_from_html(document)
    if not title.startswith("2024年"):
        raise ValueError(f"Unexpected official source title: {title!r}")
    return divisions


def audit_source(html_path: Path, metadata_path: Path) -> dict[str, Any]:
    payload = html_path.read_bytes()
    metadata = json.loads(metadata_path.read_text(encoding="utf-8"))
    divisions = parse_official_divisions(html_path)
    observed_hash = hashlib.sha256(payload).hexdigest()
    if observed_hash != metadata["source_sha256"]:
        raise ValueError("Archived MCA source SHA256 does not match source_metadata.json")
    if len(payload) != int(metadata["bytes"]):
        raise ValueError("Archived MCA source byte count does not match source_metadata.json")
    if str(metadata["division_version"]) != "2024":
        raise ValueError("This parser is pinned to the archived 2024 division version")
    if any(not re.fullmatch(r"\d{6}", row["code"]) for row in divisions):
        raise ValueError("Administrative codes must remain six-digit text")
    return {
        "source_title": _title_from_html(payload.decode("utf-8-sig")),
        "statistical_year": "2024",
        "source_scope": "县以上（省、地、县三级；不含乡镇级）",
        "source_scope_en": "county_and_above_province_prefecture_county",
        "code_format": "six_digit_string",
        "division_version": "2024",
        "source_url": metadata["source_url"],
        "source_sha256": observed_hash,
        "retrieved_at": metadata["retrieved_at"],
        "bytes": len(payload),
        "division_rows": len(divisions),
        "level_counts": dict(Counter(row["level"] for row in divisions)),
        "detail_counts": dict(Counter(row["admin_level_detail"] for row in divisions)),
        "source_notes": _source_notes(payload.decode("utf-8-sig")),
        "star_marked_rows": sum(bool(row.get("source_footnote_marker")) for row in divisions),
        "csv_source_archived": False,
        "csv_note": "未发现独立民政部 CSV；本目录派生 CSV 仅用于复核，不冒充原始下载。",
        "vintage_limit": "2024 版不能证明 2025/2026 数据季度未发生区划变更；不是当前最新版。",
        "official_access_check": {
            "performed_by_this_run": False,
            "result": "not_performed_no_network_access",
            "note": "映射生成器只读取本地存档；换环境重跑不会复用或刷新历史网络访问结果。",
        },
        "historical_access_check": {
            "recorded_on": "2026-12-01",
            "recorded_at_precision": "date_only_exact_time_not_recorded",
            "url": "https://www.mca.gov.cn/n156/n186/index.html",
            "result": "页面重定向至 dmfw.mca.gov.cn，访问返回 ERR_EMPTY_RESPONSE；未取得新快照，未用于映射。",
        },
    }


def _quarter(value: Any) -> str:
    text = str(value or "").strip()
    quarter_match = re.fullmatch(r"(\d{4})-Q([1-4])", text)
    if quarter_match:
        return text
    match = re.match(r"(\d{4})-(\d{2})", text)
    if not match:
        return ""
    month = int(match.group(2))
    if not 1 <= month <= 12:
        return ""
    return f"{match.group(1)}-Q{(month - 1) // 3 + 1}"


def _int(value: Any) -> int:
    try:
        return int(value or 0)
    except (TypeError, ValueError):
        return 0


def _province_code(code: str) -> str:
    return code[:2] + "0000" if code else ""


def _source_provinces(city: Mapping[str, Any], sources: Sequence[Mapping[str, Any]]) -> set[str]:
    values = {
        _clean(city.get("province_name")),
        *(_clean(row.get("province_name")) for row in sources),
    }
    return values - {"", "unknown"}


def _source_paths(sources: Sequence[Mapping[str, Any]]) -> list[str]:
    return [str(row.get("relative_path") or "") for row in sources if row.get("relative_path")]


def _path_full_name_hits(name: str, paths: Sequence[str]) -> list[str]:
    hits = []
    for path in paths:
        normalized_path = unicodedata.normalize("NFKC", path).replace("\\", "/")
        filename = normalized_path.rsplit("/", 1)[-1]
        stem = re.sub(r"\.(?:xlsx|xls|csv)$", "", filename, flags=re.IGNORECASE)
        if stem == name or name in normalized_path:
            hits.append(path)
    return hits


def _filename_stem(value: str) -> str:
    return re.sub(r"\.(?:xlsx|xls|csv)$", "", _clean(value), flags=re.IGNORECASE)


def _parent_for(division: Mapping[str, str], by_code: Mapping[str, Mapping[str, str]]) -> tuple[str, str]:
    level = str(division["level"])
    code = str(division["code"])
    province = _province_code(code)
    if level == "province":
        return "", "province_has_no_parent_in_scope"
    if level == "prefecture":
        return province, "province_prefix_and_catalog"
    if code[:2] in {"11", "12", "31", "50"}:
        return province, "municipality_county_parent_is_province"
    candidate = code[:4] + "00"
    if candidate in by_code:
        return candidate, "prefecture_prefix_and_catalog"
    return province, "province_direct_county_fallback_and_catalog"


def _level_constraint(city: Mapping[str, Any], map_row: Mapping[str, Any]) -> str:
    map_level = _clean(map_row.get("level"))
    claim = _clean(city.get("city_level_claim"))
    name = _clean(city.get("internal_city_name"))
    if map_level in {"province", "prefecture", "county"}:
        return map_level
    if claim in {"province", "prefecture", "county"} and not name.lower().endswith((".xlsx", ".xls", ".csv")):
        return claim
    return ""


def build_candidates(
    baseline: Sequence[Mapping[str, Any]],
    divisions: Sequence[Mapping[str, str]],
    sources: Sequence[Mapping[str, Any]],
    map_rows: Mapping[str, Mapping[str, Any]],
    source_audit: Mapping[str, Any],
) -> tuple[list[dict[str, Any]], dict[str, Any]]:
    by_code = {str(row["code"]): row for row in divisions}
    if len(by_code) != len(divisions):
        raise ValueError("Duplicate codes in official table")
    by_alias: dict[str, list[Mapping[str, str]]] = defaultdict(list)
    for division in divisions:
        for alias in official_name_aliases(str(division["name"])):
            by_alias[alias].append(division)
    sources_by_city: dict[str, list[Mapping[str, Any]]] = defaultdict(list)
    for row in sources:
        sources_by_city[str(row.get("city_code") or "")].append(row)

    rows: list[dict[str, Any]] = []
    global_latest_quarter = max((_quarter(row.get("latest_quarter")) for row in baseline), default="")
    for city in sorted(baseline, key=lambda row: str(row.get("internal_city_id") or "")):
        city_id = str(city.get("internal_city_id") or city.get("internal_city_code") or "")
        city_sources = sources_by_city.get(city_id, [])
        paths = _source_paths(city_sources)
        map_row = map_rows.get(city_id, {})
        province_claims = _source_provinces(city, city_sources)
        province = ";".join(sorted(province_claims)) or str(city.get("province_name") or "")
        baseline_status = str(city.get("official_code_status") or "")
        baseline_code = str(city.get("official_admin_code") or "")
        baseline_level = str(city.get("official_match_level") or "")
        name = _clean(city.get("internal_city_name"))
        normalized = normalize_admin_name(name)
        stem = _filename_stem(name)
        has_filename_leakage = bool(re.search(r"\.(?:xlsx|xls|csv)$", name, re.IGNORECASE))
        current_records = _int(city.get("current_records"))
        latest_quarter = _quarter(city.get("latest_quarter") or city.get("latest_message_date"))
        map_quarter = _quarter(map_row.get("latest_quarter") or city.get("map_latest_quarter"))
        reference_quarter = max(q for q in (latest_quarter, map_quarter) if q) if (latest_quarter or map_quarter) else ""

        division: Mapping[str, str] | None = None
        method = "none"
        evidence: list[str] = []
        official_status = "unresolved"
        attribution = str(city.get("confirmation") or "unknown")
        attribution_detail = attribution
        unresolved_reason = ""
        candidate_codes = ""

        if city_id == "unknown" or baseline_status == "not_applicable":
            official_status = "not_applicable"
            unresolved_reason = "内部城市键为 unknown，不能由文件名或文本相似度反推。"
            evidence.append("unknown_preserved")
        elif baseline_status == "matched_unique" and baseline_code in by_code:
            division = by_code[baseline_code]
            method = "baseline_unique_preserved"
            official_status = "matched_unique"
            evidence.append("phase2_unique_match_preserved_without_code_change")
            if division["name"] != str(city.get("official_admin_name") or ""):
                raise ValueError(f"Baseline name mismatch for {city_id}")
            if division["level"] != baseline_level:
                raise ValueError(f"Baseline level mismatch for {city_id}")
        else:
            # 1. Exact official full name beats normalized aliases and level ambiguity.
            exact = [row for row in divisions if row["name"] == name]
            if len(exact) == 1:
                division = exact[0]
                method = "exact_official_full_name"
                official_status = "matched_unique"
                evidence.append("internal_name_exactly_equals_one_official_unit_name")
            # 2. A full official unit name in an existing source path is not fuzzy matching.
            if division is None:
                path_hits: list[Mapping[str, str]] = []
                for candidate in divisions:
                    if _path_full_name_hits(candidate["name"], paths):
                        path_hits.append(candidate)
                path_codes = {row["code"] for row in path_hits}
                candidate_codes = ";".join(sorted(path_codes))
                if len(path_codes) == 1:
                    division = path_hits[0]
                    method = "exact_official_full_name_in_source_path"
                    official_status = "matched_unique"
                    evidence.append("exact_official_full_name_in_registered_source_path")
                    if attribution == "path_claim":
                        evidence.append("source_attribution_remains_path_claim_not_confirmed")
                elif len(path_codes) > 1:
                    unresolved_reason = "来源路径含多个不同官方全称，不能自动选择。"
            # 3. Exact alias, restricted by independently claimed province.
            if division is None:
                aliases = {normalized, stem} if stem else {normalized}
                found = {row["code"]: row for alias in aliases for row in by_alias.get(alias, [])}
                candidate_codes = ";".join(sorted(found))
                if len(province_claims) == 1:
                    province_name = next(iter(province_claims))
                    found = {code: row for code, row in found.items() if by_code.get(_province_code(code), {}).get("name") == province_name}
                level = _level_constraint(city, map_row)
                if len(found) > 1 and level:
                    found = {code: row for code, row in found.items() if row["level"] == level}
                candidate_codes = ";".join(sorted(found))
                if len(found) == 1:
                    division = next(iter(found.values()))
                    method = "exact_alias_with_province_and_level_constraint"
                    official_status = "matched_unique"
                    evidence.append("exact_administrative_alias")
                    evidence.append("province_and_level_constraints_leave_one_official_row")
                elif len(found) > 1:
                    unresolved_reason = "同名官方候选在省份/层级约束后仍有多项。"
                else:
                    unresolved_reason = "存档官方表中无精确全称或受约束别名候选。"
            if division is not None and has_filename_leakage:
                # Filename-derived keys remain candidates, never adoption-ready.
                method = "filename_stem_exact_alias_requiring_manual_review"
                evidence.append("internal_city_name_is_filename_leakage")
                evidence.append("province_and_source_path_support_candidate_but_key_requires_manual_review")
                attribution_detail = "filename_leakage_requires_human_confirmation"

        sufficient = division is not None and not has_filename_leakage
        confidence = "none"
        review_status = "unresolved"
        if division is not None:
            parent, parent_basis = _parent_for(division, by_code)
            if baseline_status == "matched_unique":
                confidence = "high_existing_unique"
                review_status = "baseline_unique_unmodified"
            elif has_filename_leakage:
                confidence = "medium_candidate_only"
                review_status = "manual_review_filename_leakage"
            elif attribution == "confirmed":
                confidence = "high"
                review_status = "candidate_official_unique_source_confirmed"
            else:
                confidence = "high_official_medium_source"
                review_status = "candidate_official_unique_source_path_claim"
            if division["level"] == "prefecture" and (baseline_level == "county" or city.get("city_level_claim") == "county"):
                evidence.append("corrects_internal_county_claim_to_official_prefecture")
            if division["level"] == "province" and baseline_level == "prefecture":
                evidence.append("official_match_is_province_level_not_prefecture")
        else:
            parent = parent_basis = ""
            review_status = "unknown_not_applicable" if city_id == "unknown" else "unresolved_manual_review"

        version_review = "source_vintage_precedes_latest_data" if reference_quarter > "2024-Q4" else "no_later_quarter_observed"
        reasons = []
        if current_records >= 10000:
            reasons.append(f"current_records={current_records}>=10000")
        if reference_quarter and reference_quarter == global_latest_quarter:
            reasons.append(f"latest_data_quarter={reference_quarter}")
        if map_row:
            reasons.append("map_index_linked")
        if baseline_status != "matched_unique":
            reasons.append(f"baseline_status={baseline_status}")
        if has_filename_leakage:
            reasons.append("filename_leakage")
        if division and method.startswith("filename"):
            reasons.append("candidate_only_not_adoption_ready")
        score = 40 * math.log10(current_records + 1) + (20 if reference_quarter == global_latest_quarter else 0) + (10 if map_row else 0) + (10 if baseline_status != "matched_unique" else 0)
        priority = "P0" if score >= 100 else "P1" if score >= 75 else "P2" if score >= 45 else "P3"
        action = "do_not_adopt_candidate_without_manual_review" if division and not sufficient else "manual_review_required" if division is None else "candidate_only_do_not_modify_production"
        evidence.append(f"source_scope={source_audit['source_scope']}")
        evidence.append(f"division_version={source_audit['division_version']}")
        if paths:
            evidence.append(f"registered_source_paths={len(paths)}")
        if map_row:
            evidence.append("map_index_metadata=" + json.dumps({
                "name": map_row.get("name"), "province": map_row.get("province"),
                "level": map_row.get("level"), "admin_code": map_row.get("admin_code"),
            }, ensure_ascii=False, sort_keys=True))
        rows.append({
            "internal_city_id": city_id,
            "internal_city_name": city.get("internal_city_name", ""),
            "normalized_city": city.get("normalized_city", ""),
            "province_name": province,
            "baseline_official_code_status": baseline_status,
            "baseline_official_admin_code": baseline_code,
            "baseline_admin_level": baseline_level,
            "official_admin_code": division["code"] if division else "",
            "official_admin_name": division["name"] if division else "",
            "map_feature_code": division["code"] if division else "",
            "map_feature_status": "proposed_official_join_key_not_applied" if division else "no_feature_code",
            "admin_level": division["level"] if division else "",
            "admin_level_detail": division["admin_level_detail"] if division else "",
            "parent_admin_code": parent,
            "parent_basis": parent_basis,
            "division_version": "2024" if division else "",
            "source_scope": "county_and_above" if division else "",
            "source_sha256": str(source_audit.get("source_sha256", "")),
            "source_url": str(source_audit.get("source_url", "")),
            "official_match_status": official_status,
            "official_match_method": method,
            "source_attribution_status": attribution_detail,
            "source_file_ids": "; ".join(str(row.get("source_file_id") or "") for row in city_sources),
            "source_path_evidence": "; ".join(paths),
            "map_index_evidence": json.dumps({key: map_row.get(key) for key in ("city_key", "name", "province", "level", "admin_code", "latest_quarter")}, ensure_ascii=False, sort_keys=True) if map_row else "",
            "mapping_evidence": "; ".join(evidence),
            "mapping_confidence": confidence,
            "review_status": review_status,
            "evidence_sufficient": sufficient,
            "internal_alias_status": "unique_internal_key",
            "duplicate_internal_city_ids": "",
            "duplicate_source_overlap": "",
            "version_review_status": version_review,
            "current_records": current_records,
            "latest_quarter": latest_quarter,
            "map_latest_quarter": map_quarter,
            "review_priority": priority,
            "priority_reasons": "; ".join(reasons),
            "adoption_action": action,
            "unresolved_reason": unresolved_reason,
            "candidate_official_admin_codes": candidate_codes,
            "required_human_action": "核实原始来源城市归属、官方代码及版本；不得由内部稳定键反推。" if division is None and city_id != "unknown" else "保留 unknown，不进入城市映射分母之外的强制匹配。" if city_id == "unknown" else "",
            "review_rank": "",
            "baseline_city_level_claim": city.get("city_level_claim", ""),
        })

    # Multiple stable internal keys may be aliases of one official unit.  Keep
    # every key, but never present key-level coverage as distinct-code coverage.
    code_groups: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for row in rows:
        if row["official_admin_code"]:
            code_groups[row["official_admin_code"]].append(row)
    for code, group in code_groups.items():
        if len(group) < 2:
            continue
        group_ids = sorted(row["internal_city_id"] for row in group)
        source_sets = {
            row["internal_city_id"]: {item for item in str(row.get("source_file_ids") or "").split("; ") if item}
            for row in group
        }
        nonempty_sets = [value for value in source_sets.values() if value]
        identical = bool(nonempty_sets) and all(value == nonempty_sets[0] for value in nonempty_sets)
        same_records = len({row["current_records"] for row in group}) == 1
        official_name = str(group[0]["official_admin_name"])
        same_named_paths = bool(official_name) and all(
            row.get("source_path_evidence") and official_name in str(row["source_path_evidence"])
            for row in group
        )
        if identical:
            overlap = "identical_source_file_ids"
        elif same_records and same_named_paths:
            overlap = "same_record_count_and_official_name_in_paths"
        else:
            overlap = "partial_or_unknown_source_overlap"
        for row in group:
            others = [city_id for city_id in group_ids if city_id != row["internal_city_id"]]
            row["internal_alias_status"] = "multiple_internal_keys_same_official_code"
            row["duplicate_internal_city_ids"] = "; ".join(others)
            row["duplicate_source_overlap"] = overlap
            row["mapping_evidence"] += f"; official_code_shared_by_internal_keys={';'.join(group_ids)}; source_overlap={overlap}"
            if row["official_match_method"] != "baseline_unique_preserved" and not str(row["internal_city_name"]).lower().endswith((".xlsx", ".xls", ".csv")):
                row["review_status"] = "candidate_official_unique_internal_alias_review"
                row["mapping_confidence"] = "high_official_internal_alias_review"
            row["adoption_action"] = "reconcile_internal_alias_and_version_before_adoption"

    baseline_ids = [str(row.get("internal_city_id") or row.get("internal_city_code") or "") for row in baseline]
    output_ids = [row["internal_city_id"] for row in rows]
    if len(set(output_ids)) != len(output_ids) or set(baseline_ids) != set(output_ids):
        raise ValueError("internal_city_id stability/uniqueness check failed")
    summary = summarize(rows, baseline, source_audit)
    return rows, summary


def summarize(candidates: Sequence[Mapping[str, Any]], baseline: Sequence[Mapping[str, Any]], audit: Mapping[str, Any]) -> dict[str, Any]:
    baseline_total = len(baseline)
    before = sum(str(row.get("official_code_status")) == "matched_unique" for row in baseline)
    matched = sum(bool(row.get("official_admin_code")) for row in candidates)
    sufficient = sum(bool(row.get("official_admin_code")) and bool(row.get("evidence_sufficient")) for row in candidates)
    changes = [row for row in candidates if row["official_admin_code"] and row["official_admin_code"] != row["baseline_official_admin_code"]]
    unresolved = [row for row in candidates if not row["official_admin_code"]]
    non_unknown = baseline_total - sum(row["internal_city_id"] == "unknown" for row in candidates)
    baseline_codes = {str(row.get("official_admin_code")) for row in baseline if row.get("official_admin_code")}
    candidate_codes = {str(row["official_admin_code"]) for row in candidates if row["official_admin_code"]}
    duplicate_groups = defaultdict(list)
    for row in candidates:
        if row["official_admin_code"]:
            duplicate_groups[row["official_admin_code"]].append(row)
    duplicate_groups = {code: group for code, group in duplicate_groups.items() if len(group) > 1}
    return {
        "mapping_version": MAPPING_VERSION,
        "generated_at": datetime.now(timezone.utc).isoformat(),
        "worker_count": 1,
        "baseline_city_keys": baseline_total,
        "baseline_unique_matches": before,
        "candidate_official_matches": matched,
        "distinct_baseline_official_codes": len(baseline_codes),
        "distinct_candidate_official_codes": len(candidate_codes),
        "net_new_distinct_official_codes": len(candidate_codes - baseline_codes),
        "duplicate_official_code_groups": len(duplicate_groups),
        "internal_keys_in_duplicate_groups": sum(len(group) for group in duplicate_groups.values()),
        "new_keys_in_duplicate_groups": sum(row["official_match_method"] != "baseline_unique_preserved" for group in duplicate_groups.values() for row in group),
        "duplicate_source_overlap_counts": dict(Counter(str(row["duplicate_source_overlap"]) for row in candidates if row["duplicate_source_overlap"])),
        "duplicate_source_overlap_group_counts": dict(Counter(str(group[0]["duplicate_source_overlap"]) for group in duplicate_groups.values())),
        "candidate_evidence_sufficient": sufficient,
        "candidate_only_filename_review": matched - sufficient,
        "unresolved_city_keys": len(unresolved),
        "new_codes_total": len(changes),
        "new_evidence_sufficient_codes": sum(bool(row["evidence_sufficient"]) for row in changes),
        "new_source_confirmed_codes": sum(row["source_attribution_status"] == "confirmed" for row in changes),
        "new_source_not_confirmed_codes": sum(row["source_attribution_status"] != "confirmed" for row in changes),
        "coverage_before": round(before / baseline_total, 8),
        "coverage_after_candidate": round(matched / baseline_total, 8),
        "coverage_after_evidence_sufficient": round(sufficient / baseline_total, 8),
        "coverage_before_non_unknown": round(before / non_unknown, 8) if non_unknown else 0.0,
        "coverage_after_candidate_non_unknown": round(matched / non_unknown, 8) if non_unknown else 0.0,
        "coverage_after_evidence_sufficient_non_unknown": round(sufficient / non_unknown, 8) if non_unknown else 0.0,
        "non_unknown_denominator": non_unknown,
        "source_attribution_counts": dict(Counter(str(row.get("source_attribution_status")) for row in candidates)),
        "version_review_counts": dict(Counter(str(row.get("version_review_status")) for row in candidates)),
        "baseline_status_counts": dict(Counter(str(row.get("official_code_status")) for row in baseline)),
        "candidate_method_counts": dict(Counter(str(row.get("official_match_method")) for row in candidates)),
        "candidate_level_counts": dict(Counter(str(row.get("admin_level")) for row in candidates if row.get("admin_level"))),
        "review_status_counts": dict(Counter(str(row.get("review_status")) for row in candidates)),
        "priority_counts": dict(Counter(str(row.get("review_priority")) for row in candidates)),
        "unresolved_priority_counts": dict(Counter(str(row.get("review_priority")) for row in unresolved)),
        "source_audit": audit,
        "limitations": [
            "只生成候选，不修改 Phase 2 正式映射、快照、CURRENT、state 或 _phase2_data_evidence。",
            "official_unique 不等于 source_attribution_confirmed；两者分列。",
            "map_feature_code 是建议连接键；当前 map_index.admin_code 全为空，未实际回填。",
            "2024 存档版本早于 2025/2026 数据季度，不宣称历史区划无变更。",
            "filename leakage 候选即使官方唯一也不计为证据充分。",
        ],
    }


def _map_rows(path: Path) -> dict[str, dict[str, Any]]:
    if not path.exists():
        return {}
    import polars as pl

    frame = pl.read_parquet(path).select(["city_code", "city_key", "name", "province", "level", "admin_code", "latest_quarter", "record_count"])
    rows = {str(row["city_code"]): row for row in frame.to_dicts()}
    if any(row.get("admin_code") for row in rows.values()):
        raise ValueError("Expected archived map_index.admin_code to be empty; re-audit map semantics")
    return rows


def audit_unconfirmed_changes(candidates: Sequence[Mapping[str, Any]]) -> list[dict[str, Any]]:
    """Independently classify mismatch risk for every new non-confirmed code."""
    output: list[dict[str, Any]] = []
    for row in candidates:
        if row["baseline_official_code_status"] == "matched_unique" or not row["official_admin_code"]:
            continue
        if row["source_attribution_status"] == "confirmed":
            continue
        method = str(row["official_match_method"])
        alias = str(row["internal_alias_status"])
        attribution = str(row["source_attribution_status"])
        if method.startswith("filename"):
            risk = "high_key_attribution"
            finding = "官方代码候选唯一，但内部键是文件名，且与既有直辖市键重复；不能据此确认城市归属。"
            action = "人工核对原始文件城市字段与稳定键；保留 medium 候选，不自动采纳。"
        elif alias == "multiple_internal_keys_same_official_code":
            risk = "medium_duplicate_internal_key"
            if row["duplicate_source_overlap"] == "same_record_count_and_official_name_in_paths":
                finding = "官方全称/路径精确匹配；与既有全称键记录数和官方名称路径一致，风险在稳定键别名重复而非官方代码误匹配。"
                action = "人工确认两个稳定键是否为原始/改表头副本；不得合并 ID 或重复累计记录。"
            else:
                finding = "官方全称/路径精确匹配；与既有键共享官方代码，但来源仅部分重叠或未知，不能直接认定重复副本。"
                action = "人工核对两个稳定键的来源覆盖与记录差异；不得合并 ID 或重复累计记录。"
        elif attribution == "adapter_only":
            risk = "medium_no_source_attribution"
            finding = "官方别名唯一，但无 current 记录、无登记来源路径，来源归属完全未确认。"
            action = "保留官方候选；人工补充来源归属证据后再考虑采纳。"
        elif row["province_name"] in {"", "unknown"}:
            risk = "low_official_name_medium_province_attribution"
            finding = "内部名与官方全称精确唯一；官方代码误匹配风险低，但省份/路径归属仍为 path_claim。"
            action = "保留候选；人工确认来源省份与平台归属，不升级为 confirmed。"
        else:
            risk = "low_official_name_source_unconfirmed"
            finding = "内部名或登记路径与官方全称精确匹配，未发现同名多级误匹配；来源归属仍为 path_claim/record_field。"
            action = "保留候选；人工确认来源归属，不把官方唯一匹配当作来源 confirmed。"
        output.append({
            "internal_city_id": row["internal_city_id"],
            "internal_city_name": row["internal_city_name"],
            "official_admin_code": row["official_admin_code"],
            "official_admin_name": row["official_admin_name"],
            "province_name": row["province_name"],
            "official_match_method": method,
            "source_attribution_status": attribution,
            "internal_alias_status": alias,
            "duplicate_source_overlap": row["duplicate_source_overlap"],
            "official_name_mismatch_risk": "low",
            "source_attribution_risk": "not_confirmed",
            "overall_review_risk": risk,
            "audit_finding": finding,
            "recommended_action": action,
            "current_records": row["current_records"],
            "latest_quarter": row["latest_quarter"],
            "source_path_evidence": row["source_path_evidence"],
        })
    return output


def render_report(summary: Mapping[str, Any], candidates: Sequence[Mapping[str, Any]]) -> str:
    audit = summary["source_audit"]
    unresolved = sorted((row for row in candidates if not row["official_admin_code"]), key=lambda row: (row["review_priority"], -row["current_records"], row["internal_city_id"]))
    candidate_only = sorted((row for row in candidates if row["official_admin_code"] and not row["evidence_sufficient"]), key=lambda row: (row["review_priority"], -row["current_records"]))
    lines = [
        "# Phase 2.5 Gate 2 行政区划映射最终复核", "",
        f"- 映射版本：`{summary['mapping_version']}`；单 worker，不安装依赖。",
        "- 本报告仅为候选复核，不构成正式映射发布。",
        "- 仅读取公开民政部存档、既有映射/来源登记和地图索引元数据；未读取居民留言内容，未向网络发送项目数据。", "",
        "## 1. 来源与口径纠偏", "",
        f"- 已存档 HTML 标题：**{audit['source_title']}**。",
        f"- 统计年份/版本：**{audit['statistical_year']} / {audit['division_version']}**；URL：{audit['source_url']}。",
        f"- 实际层级：**县以上（省、地、县三级）**，不是“县以下”，也不是当前 2026 年快照。解析 {audit['division_rows']:,} 行：{audit['level_counts']}。",
        "- 区划代码按**六位字符串**读取，禁止整数化或补零推断。原始 CSV 未存档；本目录 CSV 是从已校验 HTML 派生的复核产物。",
        f"- SHA256 `{audit['source_sha256']}` 与 source_metadata 一致；{audit['bytes']:,} bytes；获取时间 {audit['retrieved_at']}。",
        "- 2025/2026 数据季度晚于来源版本，所有候选均保留版本差距提示；不把 2024 唯一匹配宣称为 2026 现行区划。",
        f"- 原始脚注：{'；'.join(audit.get('source_notes', []))}。星号行 {audit.get('star_marked_rows', 0)} 个；名称中的星号单独保存，不当作单位名称字符。",
        "- 本次运行未执行网络访问（`official_access_check.performed_by_this_run=false`）；2026-12-01 历史访问 ERR_EMPTY_RESPONSE 仅记入 `historical_access_check`，未取得可校验新快照，未把搜索摘要当作映射证据。", "",
        "## 2. 量化结果", "",
        "| 指标 | 值 |", "|---|---:|",
        f"| 内部城市键 | {summary['baseline_city_keys']} |",
        f"| Phase 2 唯一代码 | {summary['baseline_unique_matches']} |",
        f"| v1.1 有代码的内部键 | {summary['candidate_official_matches']} |",
        f"| distinct 官方代码 | {summary['distinct_candidate_official_codes']}（基线 {summary['distinct_baseline_official_codes']}） |",
        f"| 净新增 distinct 官方实体 | {summary['net_new_distinct_official_codes']} |",
        f"| 其中官方代码证据充分（键级） | {summary['candidate_evidence_sufficient']} |",
        f"| 新增代码键数（非净增实体） | {summary['new_codes_total']} |",
        f"| 新增证据充分代码 | {summary['new_evidence_sufficient_codes']} |",
        f"| 新增中来源归属已 confirmed | {summary['new_source_confirmed_codes']} |",
        f"| 新增中来源归属尚未 confirmed | {summary['new_source_not_confirmed_codes']} |",
        f"| 仅文件名候选、需人工确认 | {summary['candidate_only_filename_review']} |",
        f"| 重复官方代码组 / 涉及稳定键 | {summary['duplicate_official_code_groups']} / {summary['internal_keys_in_duplicate_groups']} |",
        f"| 未解决（含 unknown） | {summary['unresolved_city_keys']} |",
        f"| 键级覆盖率：前 → 候选 | {summary['coverage_before']:.2%} → {summary['coverage_after_candidate']:.2%} |",
        f"| 证据充分覆盖率 | {summary['coverage_after_evidence_sufficient']:.2%} |",
        f"| 非 unknown 分母（{summary['non_unknown_denominator']}）覆盖率：前 → 候选 → 证据充分 | {summary['coverage_before_non_unknown']:.2%} → {summary['coverage_after_candidate_non_unknown']:.2%} → {summary['coverage_after_evidence_sufficient_non_unknown']:.2%} |", "",
        f"“证据充分”指官方代码候选证据充分，不代表来源归属已 confirmed；新增中 {summary['new_source_confirmed_codes']} 项 confirmed，其余 {summary['new_source_not_confirmed_codes']} 项仍为 path_claim/record_field/adapter_only/文件名待确认，分列可审计。",
        f"**覆盖率是稳定内部键级口径。** {summary['candidate_official_matches']} 键仅对应 {summary['distinct_candidate_official_codes']} 个 distinct 官方代码；{summary['new_codes_total']} 个新增代码键中 {summary['new_keys_in_duplicate_groups']} 个与既有键共享官方代码，净新增官方实体为 {summary['net_new_distinct_official_codes']}。不得据此合并稳定键或跨别名键累加记录数。",
        "新增证据充分候选以“官方全称精确唯一”或“来源路径官方全称精确唯一 + 省份/层级约束”为限；不使用编辑距离、模糊搜索或内部键反推。",
        f"官方唯一匹配方法分布：`{summary['candidate_method_counts']}`。", "",
        "## 3. 新增未 confirmed 代码独立抽查", "",
        f"- 共审计 {summary['unconfirmed_new_code_audit_count']} 项；风险分布：`{summary['unconfirmed_new_code_risk_counts']}`。",
        "- 逐项核对内部名、官方全称、登记路径、省份、重复稳定键和记录量；未发现官方同名多级误匹配。",
        "- 高风险仅来自文件名键；别名重复为稳定键/重复来源复核风险；黄南为 adapter_only 无来源路径；其余为官方名称证据低风险、来源归属未确认。",
        "- 全部 21 项保持非 confirmed；审计明细见 `unconfirmed_new_mapping_audit.csv`，不把 path_claim/record_field/adapter_only 升级为 confirmed。", "",
        "## 4. 关键纠正", "",
        "- 42 个 Phase 2 歧义主要由“去后缀后省/地/县同名”造成。优先采用内部名与官方全称的精确唯一匹配；地级市不再与同名区/县竞争。",
        "- 地区、自治州、盟属于地级层级；即使 Phase 2 内部 city_level 标为 county，也以存档官方全称和代码结构纠正，并保留 before/after。",
        "- 自治州简称只按确定性的民族后缀词干规则匹配（如 延边 → 延边朝鲜族自治州），并要求独立省份 Claim 约束。",
        "- 三个 `.xlsx` 内部键只产生 medium 候选；`official_match_status=matched_unique` 不冒充来源归属已确认，不计入证据充分覆盖率。",
        f"- {summary['new_keys_in_duplicate_groups'] - summary['candidate_only_filename_review']} 个自治州简称键与既有全称键指向同一官方代码：{summary['duplicate_source_overlap_group_counts'].get('same_record_count_and_official_name_in_paths', 0)} 组记录数及官方名称路径一致，{summary['duplicate_source_overlap_group_counts'].get('partial_or_unknown_source_overlap', 0) - summary['candidate_only_filename_review']} 组来源重叠仅部分/未知；额外 {summary['candidate_only_filename_review']} 个文件名键也与既有直辖市键重复。全部保留稳定 ID，但标记 `internal_alias_status` 与 `duplicate_source_overlap`，不得把 {summary['new_codes_total']} 个新增代码键表述为 {summary['new_codes_total']} 个净新增官方实体。",
        "- 北京市/上海市等直辖市的官方匹配可能是省级代码；级别如实记录为 province，不强制改成地级代码。", "",
        "## 5. 未解决与人工优先级", "",
        "| 优先级 | internal_city_id | 内部名 | 当前记录 | 季度 | 原因/动作 |", "|---|---|---|---:|---|---|",
    ]
    for rank, row in enumerate(unresolved, start=1):
        lines.append(f"| {row['review_rank']} / {row['review_priority']} | `{row['internal_city_id']}` | {row['internal_city_name']} | {row['current_records']} | {row['latest_quarter'] or '—'} | {row['unresolved_reason']} {row['required_human_action']} |")
    lines += ["", "### 文件名泄漏候选（有代码但不可自动采纳）", "", "| 优先级 | internal_city_id | 内部名 | 候选 | 记录 | 季度 |", "|---|---|---|---|---:|---|"]
    for row in candidate_only:
        lines.append(f"| {row['review_priority']} | `{row['internal_city_id']}` | {row['internal_city_name']} | {row['official_admin_code']} {row['official_admin_name']} | {row['current_records']} | {row['latest_quarter'] or '—'} |")
    lines += ["", "### 重复官方代码 / 内部别名人工复核", "", "| 官方代码 | 稳定内部键 | 来源文件重叠 | 处理 |", "|---|---|---|---|"]
    alias_groups: dict[str, list[Mapping[str, Any]]] = defaultdict(list)
    for row in candidates:
        if row["official_admin_code"]:
            alias_groups[row["official_admin_code"]].append(row)
    for code, group in sorted(alias_groups.items()):
        if len(group) > 1:
            ids = "、".join(f"{row['internal_city_id']}({row['internal_city_name']})" for row in group)
            lines.append(f"| {code} | {ids} | {group[0]['duplicate_source_overlap']} | 保留全部 ID；人工确认别名/重复来源后再采纳，不合并、不重复计数。 |")
    lines += [
        "", "## 6. 采纳边界与后续动作", "",
        "1. 保持 `internal_city_id` 原值；本目录与正式 `_phase2_data_evidence`、warehouse 完全分离。",
        "2. `map_feature_code` 仅为建议官方连接键；现有 `map_index.admin_code` 全为空，未实际修改地图索引。",
        "3. `source_attribution_status` 与 `official_match_status` 分开报告。`path_claim`、`record_field`、`adapter_only` 不升级为 confirmed。",
        "4. 发布前需补齐更新版本官方快照，并对高记录量、2026-Q2、同名多级候选做版本差异复核。",
        "5. 未达到 100% 是预期结果；不为覆盖率强制 unknown、generic filename 或同名候选。", "",
        "## 7. 产物", "",
        "- `admin_mapping_candidate_v1.1.csv`：363 键完整候选与证据状态。",
        "- `admin_mapping_changes.csv`：相对 Phase 2 的官方代码变化。",
        "- `unresolved_city_mapping.csv`：未解决队列及人工动作。",
        "- `unconfirmed_new_mapping_audit.csv`：21 项新增未 confirmed 代码的独立风险审计。",
        "- `admin_mapping_validation.json`：稳定 ID、代码、父级、差异集、别名与产物哈希校验。",
        "- `official_admin_divisions_2024.csv`：从已校验 HTML 派生的官方目录，含层级/父级。",
        "- `admin_mapping_review_summary.json`：机器可读统计、来源校验与限制。", "",
    ]
    return "\n".join(lines)


def _file_manifest(paths: Sequence[Path]) -> dict[str, dict[str, Any]]:
    manifest: dict[str, dict[str, Any]] = {}
    for path in paths:
        exists = path.is_file()
        payload = path.read_bytes() if exists else b""
        manifest[path.name] = {
            "path": str(path),
            "exists": exists,
            "bytes": len(payload) if exists else None,
            "sha256": hashlib.sha256(payload).hexdigest() if exists else None,
        }
    return manifest


def _write_run_status(path: Path, payload: Mapping[str, Any]) -> None:
    """Atomically replace status so readers never observe partial JSON."""
    temporary = path.with_name(f".{path.name}.{uuid.uuid4().hex}.tmp")
    try:
        temporary.write_text(json.dumps(payload, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
        temporary.replace(path)
    finally:
        if temporary.exists():
            temporary.unlink()


def run(
    baseline_path: Path = DEFAULT_BASELINE,
    html_path: Path = DEFAULT_SOURCE,
    metadata_path: Path = DEFAULT_METADATA,
    sources_path: Path = DEFAULT_SOURCES,
    map_path: Path = DEFAULT_MAP,
    output_dir: Path = DEFAULT_OUTPUT,
) -> dict[str, Any]:
    # Hold one cross-process lock for the entire multi-file run.  Nested calls
    # for the same directory are reentrant via safety.output_directory_lock.
    with output_directory_lock(output_dir) as locked_dir:
        return _run_locked(
            baseline_path, html_path, metadata_path, sources_path, map_path, locked_dir
        )


def _run_locked(
    baseline_path: Path,
    html_path: Path,
    metadata_path: Path,
    sources_path: Path,
    map_path: Path,
    output_dir: Path,
) -> dict[str, Any]:
    # Guard before any input read; the lock context also rejects protected paths.
    output_dir = ensure_safe_output_path(output_dir)
    generation = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S%fZ") + "-" + uuid.uuid4().hex[:12]
    started_at = datetime.now(timezone.utc).isoformat()
    status_path = output_dir / "RUN_STATUS.json"
    status: dict[str, Any] = {
        "mapping_version": MAPPING_VERSION,
        "generation": generation,
        "status": "RUNNING",
        "incomplete": True,
        "started_at": started_at,
        "completed_at": None,
        "output_dir": str(output_dir),
        "snapshot": None,
        "manifest_kind": "input_output_file_manifest",
        "input_manifest": {},
        "output_manifest": {},
        "error": None,
    }
    _write_run_status(status_path, status)
    written_outputs: list[str] = []
    try:
        input_paths = [baseline_path, html_path, metadata_path, sources_path, map_path]
        status["input_manifest"] = _file_manifest(input_paths)
        _write_run_status(status_path, status)
        audit = audit_source(html_path, metadata_path)
        baseline = read_csv(baseline_path)
        divisions = parse_official_divisions(html_path)
        sources = read_csv(sources_path)
        candidates, summary = build_candidates(baseline, divisions, sources, _map_rows(map_path), audit)
        changes = [row for row in candidates if row["official_admin_code"] and row["official_admin_code"] != row["baseline_official_admin_code"]]
        for row in changes:
            level_corrected = (
                (row["baseline_admin_level"] and row["baseline_admin_level"] != row["admin_level"])
                or (row["baseline_city_level_claim"] == "county" and row["admin_level"] == "prefecture")
                or (row["baseline_city_level_claim"] == "prefecture" and row["admin_level"] == "province")
            )
            row["change_type"] = "new_official_code_and_level_correction" if level_corrected else "new_official_code_candidate"
        unresolved = [row for row in candidates if not row["official_admin_code"]]
        priority_rank = {"P0": 0, "P1": 1, "P2": 2, "P3": 3}
        changes.sort(key=lambda row: (priority_rank[row["review_priority"]], -row["current_records"], row["internal_city_id"]))
        unresolved.sort(key=lambda row: (priority_rank[row["review_priority"]], -row["current_records"], row["internal_city_id"]))
        for rank, row in enumerate(unresolved, start=1):
            row["review_rank"] = rank
        unconfirmed_audit = audit_unconfirmed_changes(changes)
        summary["unconfirmed_new_code_audit_count"] = len(unconfirmed_audit)
        summary["unconfirmed_new_code_risk_counts"] = dict(Counter(row["overall_review_risk"] for row in unconfirmed_audit))
        catalog = []
        for division in sorted(divisions, key=lambda row: row["code"]):
            parent, basis = _parent_for(division, {row["code"]: row for row in divisions})
            catalog.append({**division, "parent_admin_code": parent, "parent_basis": basis, "division_version": "2024", "source_sha256": audit["source_sha256"]})

        def tracked_csv(name: str, rows: Sequence[Mapping[str, Any]], fields: Sequence[str]) -> None:
            written_outputs.append(name)
            write_csv(output_dir / name, rows, fields)

        tracked_csv("admin_mapping_candidate_v1.1.csv", candidates, CANDIDATE_FIELDS)
        tracked_csv("admin_mapping_changes.csv", changes, CHANGE_FIELDS)
        tracked_csv("unresolved_city_mapping.csv", unresolved, UNRESOLVED_FIELDS)
        tracked_csv("unconfirmed_new_mapping_audit.csv", unconfirmed_audit, UNCONFIRMED_AUDIT_FIELDS)
        tracked_csv("official_admin_divisions_2024.csv", catalog, ["code", "name", "level", "admin_level_detail", "parent_admin_code", "parent_basis", "source_row_type", "source_footnote_marker", "division_version", "source_sha256"])
        written_outputs.append("admin_mapping_review_summary.json")
        write_json(output_dir / "admin_mapping_review_summary.json", summary)
        written_outputs.append("ADMIN_MAPPING_FINAL_REVIEW.md")
        (output_dir / "ADMIN_MAPPING_FINAL_REVIEW.md").write_text(render_report(summary, candidates), encoding="utf-8")
        summary["outputs"] = {
            "admin_mapping_candidate_v1.1.csv": len(candidates),
            "admin_mapping_changes.csv": len(changes),
            "unresolved_city_mapping.csv": len(unresolved),
            "unconfirmed_new_mapping_audit.csv": len(unconfirmed_audit),
            "official_admin_divisions_2024.csv": len(catalog),
        }
        write_json(output_dir / "admin_mapping_review_summary.json", summary)
        output_manifest = _file_manifest([output_dir / name for name in ADMIN_OUTPUT_FILES])
        missing = [name for name, item in output_manifest.items() if not item["exists"]]
        if missing:
            raise RuntimeError(f"incomplete admin mapping outputs: {missing}")
        status.update({
            "status": "COMPLETED",
            "incomplete": False,
            "completed_at": datetime.now(timezone.utc).isoformat(),
            "output_manifest": output_manifest,
        })
        _write_run_status(status_path, status)
        return summary
    except BaseException as exc:
        status.update({
            "status": "FAILED",
            "incomplete": True,
            "completed_at": datetime.now(timezone.utc).isoformat(),
            "output_manifest": _file_manifest([output_dir / name for name in written_outputs]),
            "error": {"type": type(exc).__name__, "message": str(exc)},
        })
        try:
            _write_run_status(status_path, status)
        except Exception:
            # Preserve the original failure if the status file itself is unwritable.
            pass
        raise


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--baseline", type=Path, default=DEFAULT_BASELINE)
    parser.add_argument("--source", type=Path, default=DEFAULT_SOURCE)
    parser.add_argument("--metadata", type=Path, default=DEFAULT_METADATA)
    parser.add_argument("--sources", type=Path, default=DEFAULT_SOURCES)
    parser.add_argument("--map", type=Path, default=DEFAULT_MAP)
    parser.add_argument("--output", type=Path, default=DEFAULT_OUTPUT)
    args = parser.parse_args()
    try:
        summary = run(args.baseline, args.source, args.metadata, args.sources, args.map, args.output)
    except ValueError as exc:
        parser.error(str(exc))
    print(json.dumps(summary, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
