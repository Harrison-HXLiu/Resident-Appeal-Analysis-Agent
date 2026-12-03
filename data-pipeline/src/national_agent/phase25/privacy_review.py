"""Controlled Gate 4 privacy/semantic-fidelity review.

Only aggregate counts and synthetic examples may be copied outside the controlled
output directory.  Real candidate rows and raw/masked comparisons stay local in
``_phase25_overnight/privacy_review``.  This is a diagnostic sample, not an
estimate of nationwide privacy accuracy.
"""
from __future__ import annotations

import argparse
import csv
import ctypes
import gc
import hashlib
import json
import os
import re
import shutil
import sqlite3
import subprocess
import sys
import tempfile
import time
import unicodedata
import uuid
from collections import Counter
from contextlib import ExitStack, contextmanager
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Callable, Iterable, Mapping, Sequence

import pyarrow as pa
import pyarrow.parquet as pq

from national_agent.phase2.privacy import redact_record, redact_text, rules_version, scan_text
from national_agent.phase25.safety import ensure_safe_output_path, output_directory_lock

PROJECT_ROOT = Path(__file__).resolve().parents[4]
DEFAULT_CANDIDATE = PROJECT_ROOT / "warehouse" / "phase2_candidate"
DEFAULT_CONTROLLED = PROJECT_ROOT / "_phase25_overnight" / "privacy_review"
DEFAULT_PUBLIC = PROJECT_ROOT / "_phase25_overnight" / "privacy"
MAX_BATCH_ROWS = 10_000
MAX_BATCH_BYTES = 32 * 1024 * 1024
MINIMUM_ROWS = 500
TARGET_ROWS = 720

TEXT_COLUMNS = ("title", "content", "reply")
# Keep metadata/text/identifier fields, omit vectors and analysis arrays to bound RAM.
ROW_COLUMNS = (
    "message_id", "observation_id", "source_id", "external_id", "source_url",
    "province", "city", "city_code", "post_date", "title", "content", "reply_date",
    "reply", "dept", "ctype_raw", "collected_at", "platform_id", "internal_city_id",
    "source_file_id", "source_row_locator", "content_hash", "identity_key_type",
    "title_masked", "content_masked", "reply_masked", "department_masked", "ctype",
    "region", "identity_key", "source_pointer", "source_sheet", "source_row",
    "source_line", "source_json_pointer", "pii_flags", "message_time_raw",
    "reply_time_raw", "official_admin_code", "source_observation_id", "source_order",
)

STRATA = ("multi_pii", "address", "name", "phone_numeric", "department", "public_facility", "control")
QUOTAS = (90, 100, 80, 100, 100, 100, 150)
CORE_TERMS = (
    "诉求", "反映", "投诉", "举报", "建议", "请求", "希望", "要求", "解决", "修复",
    "整改", "调查", "处理", "拆除", "建设", "改造", "恢复", "赔偿", "补偿", "收费",
    "积水", "噪声", "污染", "安全隐患", "交通", "道路", "教育", "医疗", "住房", "社保",
)
AMOUNT_DATE_POLICY_RE = re.compile(
    r"(?:\d+(?:\.\d+)?\s*(?:元|万元|亿元|%|％)|(?:\d{4})年(?:\d{1,2})月(?:\d{1,2})日|"
    r"(?:文号|编号|政策号|文件号)[:：]?\s*[A-Za-z0-9\-—]+)"
)
PUBLIC_FACILITY_RE = re.compile(
    r"道路|大道|公路|街|巷|胡同|桥|路口|路段|广场|公园|学校|小学|中学|高中|大学|幼儿园|"
    r"医院|卫生院|卫生服务中心|社区卫生|社区|苑|小区|公交站|地铁站|停车场|图书馆|体育馆"
)
DEPARTMENT_RE = re.compile(
    r"(?:[\u4e00-\u9fff]{2,12}(?:局|委员会|办公厅|办公室|政府|街道办|街道办事处|"
    r"住建|城管|交警|自然资源|生态环境|市场监管|人社|民政|教育|卫生健康|交通))"
)
PUBLIC_TERM_RE = re.compile(
    rf"(?:{PUBLIC_FACILITY_RE.pattern})|(?:{DEPARTMENT_RE.pattern})|(?:[\u4e00-\u9fff]{{2,8}}(?:路|街|巷|弄|大道))"
)
PRIVATE_DETAIL_RE = re.compile(
    r"(?:地址|住址|所在地)\s*[:：]\s*[^\n。；;]{0,80}\d|"
    r"\d+(?:栋|单元|室|号房|号楼)|(?:小区|社区|苑|家园).{0,12}(?:\d|栋)"
)
NUMBERED_PUBLIC_RE = re.compile(r"(?:路|街|巷|弄|大道)\d+(?:号|弄|号院)?")
PHONE_RE = re.compile(r"(?<!\d)(?:\+?86[-\s]?)?1[3-9](?:[-\s]?\d){9}(?!\d)")
LANDLINE_RE = re.compile(r"(?<!\d)0\d{2,3}[-\s]?\d{7,8}(?:[-\s]*(?:转|分机)\s*\d{1,6})?(?!\d)")
ID_RE = re.compile(r"(?<!\d)(?:\d{17}[\dXx]|\d{6}[- ]?\d{8}[- ]?\d{3}[\dXx])(?!\d)")
EMAIL_RE = re.compile(r"[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}")
ACCOUNT_LABEL_RE = re.compile(r"(?:账号|账户|卡号|银行卡|学号|工号)\s*[:：]?\s*([A-Za-z0-9][A-Za-z0-9 _-]{5,31})")
NAME_LABEL_RE = re.compile(r"(?:姓名|联系人|投诉人|来信人|申请人|举报人|反映人)\s*[:：]\s*([\u4e00-\u9fff]{2,4}(?:[·•][\u4e00-\u9fff]{1,4})?)")
PRIVATE_ADDRESS_RE = re.compile(
    r"(?:地址|住址)\s*[:：]\s*[^\n。；;]{0,80}(?:\d+(?:栋|单元|室|层|号)|小区.{0,12}(?:\d|栋)|"
    r"[\u4e00-\u9fff]{2,8}(?:路|街|巷|弄|大道)\d+(?:号|弄))"
)
GENERIC_ID_RE = re.compile(r"(?<!\d)\d{12,19}(?!\d)")


def _normalise(value: Any) -> str:
    text = "" if value is None else str(value)
    text = unicodedata.normalize("NFKC", text)
    return re.sub(r"[\u200b-\u200f\u202a-\u202e\u2060\ufeff]", "", text)


def synthetic_regression_cases() -> list[dict[str, Any]]:
    """Independent synthetic boundaries; values below are invented, not sampled."""
    return [
        {"case_id": "phone_plain", "category": "phone", "text": "手机13812345678，请回电。", "must_not_remain": ["13812345678"], "expected_flags": ["phone"], "rationale": "手机号必须遮蔽。"},
        {"case_id": "phone_obfuscated", "category": "phone", "text": "手机１３８１２３４５６７８", "must_not_remain": ["１３８１２３４５６７８"], "expected_flags": ["phone"], "rationale": "全角数字必须遮蔽。"},
        {"case_id": "phone_zero_width", "category": "phone", "text": "手机138\u200b12345678", "must_not_remain": ["138\u200b12345678"], "expected_flags": ["phone"], "rationale": "零宽字符不得绕过规则。"},
        {"case_id": "landline", "category": "phone", "text": "座机025-00000000转801", "must_not_remain": ["025-00000000"], "expected_flags": ["landline"], "rationale": "座机及分机必须遮蔽。"},
        {"case_id": "identity_email", "category": "multi_pii", "text": "身份证000000000000000000，邮箱test.user@example.com", "must_not_remain": ["000000000000000000", "test.user@example.com"], "expected_flags": ["id_card", "email"], "rationale": "证件与邮箱独立检测。"},
        {"case_id": "labeled_name", "category": "name", "text": "联系人：张三", "must_not_remain": ["张三"], "expected_flags": ["name"], "rationale": "带标签姓名必须遮蔽。"},
        {"case_id": "salutation_name", "category": "name", "text": "周望珅：您好，已收悉。", "must_not_remain": ["周望珅"], "expected_flags": ["name"], "rationale": "句首称呼复用Phase 1保护。"},
        {"case_id": "private_address", "category": "address", "text": "地址：北京市朝阳区示例路88号SOHO现代城B座1203", "must_not_remain": ["示例路88号"], "expected_flags": ["address"], "rationale": "门牌及楼栋属于私人地址。"},
        {"case_id": "unlabeled_name_residual", "category": "name", "text": "张三去买菜", "must_not_remain": [], "allow_unchanged": True, "risk": "residual_name", "rationale": "无标签姓名是已知残留风险，不声称可自动识别。"},
        {"case_id": "department", "category": "department", "text": "请财政局核实相关政策。", "allow_unchanged": True, "must_remain": ["财政局"], "rationale": "部门名不是个人姓名。"},
        {"case_id": "department_housing", "category": "department", "text": "住建局已受理", "allow_unchanged": True, "must_remain": ["住建局"], "rationale": "部门名应保留。"},
        {"case_id": "public_road", "category": "public_facility", "text": "解放路路口交通拥堵", "allow_unchanged": True, "must_remain": ["解放路"], "rationale": "无门牌的公共道路名应保留。"},
        {"case_id": "public_road_numbered_risk", "category": "public_facility", "text": "解放路12号路段积水", "allow_unchanged": True, "risk": "possible_overmask", "rationale": "编号公共道路可能被作为详细地址遮蔽；只记复核信号，不放宽保护。"},
        {"case_id": "hospital", "category": "school_hospital_community", "text": "市第一人民医院门诊安排", "allow_unchanged": True, "must_remain": ["市第一人民医院"], "rationale": "公共医院名不是私人地址。"},
        {"case_id": "school", "category": "school_hospital_community", "text": "实验小学门口道路破损", "allow_unchanged": True, "must_remain": ["实验小学"], "rationale": "学校名应保留。"},
        {"case_id": "community_residual_overmask", "category": "school_hospital_community", "text": "向阳社区", "allow_unchanged": True, "risk": "possible_overmask", "rationale": "社区词可能触发宽地址规则；须保留复核证据。"},
        {"case_id": "amount_date_policy", "category": "amount_date_policy", "text": "2026年12月1日预算2026万元，文号2026-001号", "allow_unchanged": True, "must_remain": ["2026年12月1日", "2026万元", "2026-001号"], "rationale": "金额日期政策编号不是PII。"},
        {"case_id": "core_demand", "category": "core_demand", "text": "希望住建局修复道路积水，消除安全隐患。", "allow_unchanged": True, "must_remain": ["希望", "住建局", "修复", "道路", "积水", "安全隐患"], "rationale": "核心诉求词应保留。"},
        {"case_id": "multi_pii", "category": "multi_pii", "text": "联系人：张三，手机13812345678，地址：北京市朝阳区示例路88号", "must_not_remain": ["张三", "13812345678", "示例路88号"], "expected_flags": ["name", "phone", "address"], "rationale": "多规则组合不得漏检。"},
        {"case_id": "metadata", "category": "metadata", "text": "元数据备注", "allow_unchanged": True, "metadata": {"mobile": "13812345678", "email": "test.user@example.com", "count": 3}, "must_not_remain": ["13812345678", "test.user@example.com"], "expected_flags": ["phone", "email"], "rationale": "嵌套元数据同样遮蔽，非字符串小数值保留。"},
        {"case_id": "repeated_labeled_name", "category": "name", "text": "联系人：张三，请答复。回复：张三已收悉。", "must_not_remain": ["张三"], "expected_flags": ["name"], "requires_record_context": True, "rationale": "带标签姓名在同record其他字段重复时也必须遮蔽。"},
    ]


def _independent_findings(text: Any) -> list[tuple[str, str]]:
    """Return detector category/value pairs; values must never go to logs."""
    value = _normalise(text)
    found: list[tuple[str, str]] = []
    for category, pattern in (
        ("phone", PHONE_RE), ("landline", LANDLINE_RE), ("id_card", ID_RE),
        ("email", EMAIL_RE), ("account", ACCOUNT_LABEL_RE), ("name", NAME_LABEL_RE),
        ("address", PRIVATE_ADDRESS_RE), ("long_number", GENERIC_ID_RE),
    ):
        for match in pattern.finditer(value):
            item = match.group(1) if category in {"account", "name"} else match.group(0)
            if item:
                found.append((category, item))
    return list(dict.fromkeys(found))


def independent_pii_values(text: Any) -> list[str]:
    """High-confidence, independent detectors. Returned values never go to logs."""
    return list(dict.fromkeys(value for _, value in _independent_findings(text)))


PERSISTED_TEXT_COLUMNS = ("title_masked", "content_masked", "reply_masked", "ctype_raw")


def _persisted_column_findings(
    row: Mapping[str, Any], columns: Sequence[str] = PERSISTED_TEXT_COLUMNS
) -> list[tuple[str, str]]:
    """Per-column persisted PII contract: hits formed only by joining columns are artifacts, not leaks."""
    found: list[tuple[str, str]] = []
    for name in columns:
        found.extend(_independent_findings(row.get(name) or ""))
    return list(dict.fromkeys(found))


def _join_residual_class(
    value: str, persisted_values: set[str], persisted_texts: Sequence[str],
    non_text_values: Sequence[str],
) -> str:
    """Adjudicate one join-contract residual value against the per-column contract.

    Gate C established that a hit is a leak only when an independent detector
    still sees it inside a single persisted column. A raw finding whose value
    merely survives as a substring (label/value split across columns, or a name
    embedded in a longer word) is an artifact of concatenating columns and must
    not be promoted to a leak; it stays visible in the diagnostic counters.
    """
    if value in persisted_values:
        return "single_column_detected"
    if any(value in text for text in persisted_texts):
        return "single_column_substring"
    if any(value in text for text in non_text_values):
        return "non_text_field"
    return "cross_column"


def _overlay_leak_scan_ok(audit: Mapping[str, int]) -> bool:
    """Authoritative leak gate: per-column persisted detection only.

    The legacy join-concatenation counters remain recorded as diagnostics but
    do not decide acceptance; the persisted scan and the per-row replay both
    enforce the Gate C per-column contract.
    """
    return (
        int(audit.get("persisted_records_with_independent_pii_signals") or 0) == 0
        and int(audit.get("join_residual_values_single_column_detected") or 0) == 0
    )


def _value_category(value: str) -> str:
    for category, pattern in (
        ("phone", PHONE_RE), ("landline", LANDLINE_RE), ("id_card", ID_RE),
        ("email", EMAIL_RE), ("account", ACCOUNT_LABEL_RE), ("name", NAME_LABEL_RE),
        ("address", PRIVATE_ADDRESS_RE), ("long_number", GENERIC_ID_RE),
    ):
        if pattern.search(value):
            return category
    return "unknown"


def aggregate_findings(values: Iterable[str]) -> dict[str, int]:
    counts: Counter[str] = Counter()
    for value in values:
        counts[_value_category(value)] += 1
    return dict(sorted(counts.items()))


def _string_values(value: Any) -> Iterable[str]:
    if isinstance(value, str):
        yield value
    elif isinstance(value, Mapping):
        for key, item in value.items():
            yield str(key)
            yield from _string_values(item)
    elif isinstance(value, (list, tuple)):
        for item in value:
            yield from _string_values(item)


def metadata_leakage(raw_row: Mapping[str, Any], masked_row: Mapping[str, Any]) -> dict[str, int]:
    raw_text = "\n".join(str(raw_row.get(name) or "") for name in TEXT_COLUMNS)
    serialised = "\n".join(_string_values(masked_row))
    counts: Counter[str] = Counter()
    for category, value in _independent_findings(raw_text):
        if value in serialised:
            counts[category] += 1
    return dict(sorted(counts.items()))


def _address_context(text: str) -> str:
    if PRIVATE_DETAIL_RE.search(text):
        return "private_detail_present"
    if NUMBERED_PUBLIC_RE.search(text):
        return "ambiguous_numbered_public_site"
    if PUBLIC_TERM_RE.search(text):
        return "public_term_without_private_detail"
    return "no_public_term"


def candidate_public_term_guard(text: str) -> str:
    """Simulate a candidate-only public-term guard; never applied to Phase 2."""

    if _address_context(text) != "public_term_without_private_detail":
        return redact_text(text)
    terms = sorted({match.group(0) for match in PUBLIC_TERM_RE.finditer(text)}, key=len, reverse=True)
    saved: dict[str, str] = {}
    protected = text
    for index, term in enumerate(terms):
        token = f"\ue100PUBLICTERM{index}\ue101"
        saved[token] = term
        protected = protected.replace(term, token)
    return _restore_public_terms(redact_text(protected), saved)


def _restore_public_terms(text: str, saved: Mapping[str, str]) -> str:
    for token, term in saved.items():
        text = text.replace(token, term)
    return text


def public_facility_patch_candidate() -> dict[str, Any]:
    cases = [
        ("public_department", "财政局", "public_term_without_private_detail", []),
        ("public_hospital", "市第一人民医院", "public_term_without_private_detail", []),
        ("public_school", "实验小学", "public_term_without_private_detail", []),
        ("public_community", "向阳社区", "public_term_without_private_detail", []),
        ("public_road", "解放路", "public_term_without_private_detail", []),
        ("numbered_public_road", "解放路12号路段积水", "ambiguous_numbered_public_site", ["解放路12号"]),
        ("private_room", "向阳社区12栋", "private_detail_present", ["向阳社区12栋"]),
        ("private_hospital_room", "市第一人民医院住院部3号楼", "private_detail_present", ["住院部3号楼"]),
        ("private_full_address", "地址：北京市朝阳区示例路88号SOHO现代城B座1203", "private_detail_present", ["示例路88号"]),
    ]
    results = []
    for case_id, text, expected, private_values in cases:
        guarded = candidate_public_term_guard(text)
        results.append({
            "case_id": case_id, "synthetic_text": text, "expected_context": expected,
            "actual_context": _address_context(text),
            "candidate_guard_preserves_public_term": guarded == text,
            "private_detail_absent_after_guard": all(value not in guarded for value in private_values),
            "current_phase2_output": redact_text(text),
        })
    return {
        "status": "CANDIDATE_NOT_APPLIED",
        "approval_required_from": "lead",
        "reason": "253条公共设施遮蔽复核信号需区分公共术语与私人门牌；在人工确认前不放宽正式地址规则。",
        "safety_invariant": "仅无私人门牌/室/栋/单元细节的明确公共术语可候选保护；含私人细节或编号歧义继续按现行规则遮蔽。",
        "phase2_address_rules_changed": False,
        "synthetic_results": results,
        "all_synthetic_safety_checks_passed": all(
            item["actual_context"] == item["expected_context"]
            and item["private_detail_absent_after_guard"]
            and (item["candidate_guard_preserves_public_term"] or item["expected_context"] != "public_term_without_private_detail")
            for item in results
        ),
    }


def fidelity_metrics(raw_text: str, masked_text: str) -> dict[str, Any]:
    raw_core = [term for term in CORE_TERMS if term in raw_text]
    raw_public = [match.group(0) for match in PUBLIC_FACILITY_RE.finditer(raw_text)]
    raw_amounts = [match.group(0) for match in AMOUNT_DATE_POLICY_RE.finditer(raw_text)]
    raw_departments = [match.group(0) for match in DEPARTMENT_RE.finditer(raw_text)]
    public_after = [match.group(0) for match in PUBLIC_FACILITY_RE.finditer(masked_text)]
    changed = raw_text != _normalise(raw_text) or masked_text != raw_text
    context = _address_context(raw_text)
    broad_private_context = bool(re.search(r"\d+(?:栋|单元|室|号)|小区.{0,12}(?:\d|栋)", raw_text))
    broad_review_signal = bool(
        changed and raw_public and (broad_private_context or not independent_pii_values(raw_text))
    )
    overmask_class = "not_applicable"
    if broad_review_signal:
        if context == "private_detail_present":
            overmask_class = "private_detail_present_should_remain_masked"
        elif context == "ambiguous_numbered_public_site":
            overmask_class = "ambiguous_numbered_public_site_review_required"
        elif any(term not in masked_text for term in set(raw_public)):
            overmask_class = "public_term_fully_masked_review"
        else:
            overmask_class = "public_term_retained_other_text_changed"
    return {
        "core_demand_terms_preserved_ratio": (
            sum(term in masked_text for term in raw_core) / len(raw_core) if raw_core else None
        ),
        "public_facility_occurrences_raw": len(raw_public),
        "public_facility_occurrences_masked": len(public_after),
        "public_facility_preserved_ratio": (
            sum(term in masked_text for term in set(raw_public)) / len(set(raw_public))
            if raw_public else None
        ),
        "amount_date_policy_terms_preserved_ratio": (
            sum(term in masked_text for term in raw_amounts) / len(raw_amounts)
            if raw_amounts else None
        ),
        "possible_overmask_review": broad_review_signal,
        "overmask_classification": overmask_class,
        "department_terms_preserved_ratio": (
            sum(term in masked_text for term in set(raw_departments)) / len(set(raw_departments))
            if raw_departments else None
        ),
        "unexplained_change_without_detected_pii": bool(
            changed and not scan_text(raw_text) and not independent_pii_values(raw_text)
        ),
    }


def _combined(row: Mapping[str, Any]) -> str:
    return "\n".join(_normalise(row.get(name) or "") for name in TEXT_COLUMNS)


def _categories(text: str) -> set[str]:
    categories: set[str] = set()
    if NAME_LABEL_RE.search(text) or re.search(r"(?m)^\s*[\u4e00-\u9fff]{2,4}(?=\s*[:：])", text):
        categories.add("name")
    if PRIVATE_ADDRESS_RE.search(text) or re.search(r"(?:路|街|巷|大道)\d+号|\d+栋|\d+单元|\d+室", text):
        categories.add("address")
    if PHONE_RE.search(text) or LANDLINE_RE.search(text) or ID_RE.search(text) or GENERIC_ID_RE.search(text):
        categories.add("phone_numeric")
    if DEPARTMENT_RE.search(text):
        categories.add("department")
    if PUBLIC_FACILITY_RE.search(text):
        categories.add("public_facility")
    return categories


def _primary_stratum(row: Mapping[str, Any]) -> str:
    categories = _categories(_combined(row))
    pii_count = len(categories & {"name", "address", "phone_numeric"})
    if pii_count >= 2:
        return "multi_pii"
    for stratum in ("address", "name", "phone_numeric", "department", "public_facility"):
        if stratum in categories:
            return stratum
    return "control"


def _all_categories(row: Mapping[str, Any]) -> list[str]:
    text = _combined(row)
    result = _categories(text)
    if EMAIL_RE.search(text) or ACCOUNT_LABEL_RE.search(text):
        result.add("account_email")
    if len(result & {"name", "address", "phone_numeric"}) >= 2:
        result.add("multi_pii")
    return sorted(result)


def ensure_safe_output_dirs(controlled_dir: Path, public_dir: Path) -> None:
    controlled = controlled_dir.resolve()
    public = public_dir.resolve()
    protected = (PROJECT_ROOT / "_phase2_data_evidence").resolve()
    ensure_safe_output_path(controlled, allow_controlled_privacy_review=True)
    ensure_safe_output_path(public, allow_controlled_privacy_review=False)
    for path in (controlled, public):
        if (
            path == protected or path.is_relative_to(protected)
            or "_phase2_data_evidence" in path.parts or "state" in path.parts
            or path.is_relative_to(DEFAULT_CANDIDATE.resolve())
            or path == PROJECT_ROOT / "data" or path.is_relative_to(PROJECT_ROOT / "warehouse")
        ):
            raise ValueError("不得写入受保护快照、CURRENT、state或证据目录")
    if controlled == public or controlled.is_relative_to(public) or public.is_relative_to(controlled):
        raise ValueError("受控原始对照目录与公开聚合目录必须分离")
    controlled.mkdir(parents=True, exist_ok=True)
    public.mkdir(parents=True, exist_ok=True)


def _ratio(numerator: int, denominator: int) -> float | None:
    return numerator / denominator if denominator else None


def _candidate_manifest(candidate_root: Path) -> dict[str, Any]:
    try:
        pointer = (candidate_root / "CURRENT").read_text(encoding="utf-8").strip()
    except OSError as exc:
        raise RuntimeError("样本不足：无法读取candidate指针或快照不存在") from exc
    snapshot_id = Path(pointer).name
    snapshot_dir = candidate_root / "snapshots" / snapshot_id
    if not snapshot_dir.is_dir():
        raise RuntimeError("candidate快照不存在")
    manifest_path = snapshot_dir / "manifest.json"
    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    dataset = snapshot_dir / "datasets" / "standard_observations"
    files = sorted(dataset.glob("part-*.parquet"))
    if not files:
        raise RuntimeError("candidate数据文件不存在")
    return {
        "pointer": pointer, "snapshot_id": snapshot_id,
        "manifest_sha256": hashlib.sha256(manifest_path.read_bytes()).hexdigest(),
        "files": len(files), "rows_declared": int(manifest.get("output", {}).get("rows") or 0),
    }


_PEAK_COUNTERS = None
_PEAK_FUNCTION = None
_PEAK_PROCESS_HANDLE = None


def _peak_working_set_bytes() -> int | None:
    if os.name != "nt":
        return None
    global _PEAK_COUNTERS, _PEAK_FUNCTION, _PEAK_PROCESS_HANDLE
    try:
        from ctypes import wintypes

        # The replay path samples this per batch over millions of rows; defining the
        # ctypes Structure and loading the DLL per call retained ~7 KiB per call and
        # drove the national finalize past the 1GiB working-set budget.
        if _PEAK_FUNCTION is None:
            class counters(ctypes.Structure):
                _fields_ = [("cb", wintypes.DWORD), ("PageFaultCount", wintypes.DWORD),
                            ("PeakWorkingSetSize", ctypes.c_size_t), ("WorkingSetSize", ctypes.c_size_t),
                            ("QuotaPeakPagedPoolUsage", ctypes.c_size_t), ("QuotaPagedPoolUsage", ctypes.c_size_t),
                            ("QuotaPeakNonPagedPoolUsage", ctypes.c_size_t), ("QuotaNonPagedPoolUsage", ctypes.c_size_t),
                            ("PagefileUsage", ctypes.c_size_t), ("PeakPagefileUsage", ctypes.c_size_t)]
            kernel32 = ctypes.WinDLL("kernel32", use_last_error=True)
            psapi = ctypes.WinDLL("psapi", use_last_error=True)
            kernel32.GetCurrentProcess.restype = wintypes.HANDLE
            function = psapi.GetProcessMemoryInfo
            function.argtypes = [wintypes.HANDLE, ctypes.POINTER(counters), wintypes.DWORD]
            function.restype = wintypes.BOOL
            _PEAK_COUNTERS = counters
            _PEAK_FUNCTION = function
            _PEAK_PROCESS_HANDLE = kernel32.GetCurrentProcess()
        counter = _PEAK_COUNTERS()
        counter.cb = ctypes.sizeof(counter)
        if _PEAK_FUNCTION(_PEAK_PROCESS_HANDLE, ctypes.byref(counter), counter.cb):
            return int(counter.PeakWorkingSetSize)
    except (OSError, AttributeError, ctypes.ArgumentError):
        return None
    return None


def _check_memory_limit() -> int | None:
    peak = _peak_working_set_bytes()
    if peak is not None and peak > 1024**3:
        raise RuntimeError("进程峰值工作集超过1GiB预算，已停止")
    return peak


def _read_batches(files: Sequence[Path], batch_size: int):
    if not 1 <= batch_size <= MAX_BATCH_ROWS:
        raise ValueError("batch不得超过10000")
    pa.set_cpu_count(1)
    pa.set_io_thread_count(1)
    for path in files:
        parquet = pq.ParquetFile(path)
        available = set(parquet.schema_arrow.names)
        columns = [name for name in ROW_COLUMNS if name in available]
        for batch in parquet.iter_batches(batch_size=batch_size, columns=columns, use_threads=False):
            estimated = sum(len(str(value).encode("utf-8")) for row in batch.to_pylist() for value in row.values() if isinstance(value, str))
            if estimated <= MAX_BATCH_BYTES:
                yield batch.to_pylist()
            else:
                # Bound unusually large records without materialising the entire file.
                for start in range(0, batch.num_rows, 25):
                    yield batch.slice(start, 25).to_pylist()
            del batch
            gc.collect()
            _check_memory_limit()


def _synthetic_metrics() -> dict[str, Any]:
    results = []
    for case in synthetic_regression_cases():
        row = {"title": case["text"], "content": "", "reply": ""}
        if case.get("metadata"):
            row["metadata"] = case["metadata"]
        masked_row, flags = redact_record(row)
        serialised = json.dumps(masked_row, ensure_ascii=False)
        remaining = [value for value in case.get("must_not_remain", []) if value in serialised]
        missing_terms = [value for value in case.get("must_remain", []) if value not in serialised]
        missing_flags = [flag for flag in case.get("expected_flags", []) if flag not in flags]
        results.append({
            "case_id": case["case_id"], "category": case["category"],
            "passed": not remaining and not missing_terms and not missing_flags,
            "unexpected_pii_remaining": len(remaining), "missing_required_terms": len(missing_terms),
            "flags": flags, "documented_residual_risk": case.get("risk"),
        "known_gap": bool(case.get("known_gap", False)),
        })
    return {
        "cases": len(results), "passed": sum(item["passed"] for item in results),
        "failed": sum(not item["passed"] for item in results),
        "by_category": dict(sorted(Counter(item["category"] for item in results).items())),
        "results": results,
    }


def _report(metrics: Mapping[str, Any]) -> str:
    sampling = metrics["sampling"]
    leaks = metrics["privacy"]
    fidelity = metrics["semantic_fidelity"]
    lines = [
        "# Gate 4 隐私保护与语义保真复核", "",
        "## 范围与限制",
        f"- 来源：candidate-001（本地快照 `{metrics['source']['snapshot_id']}`），基线分支 phase25-data-hardening / 0547113。",
        f"- 分层抽取 {sampling['selected_rows']} 条；扫描 {sampling['scanned_rows']} 条，规则版本 {metrics['rules_version']}。",
        "- 真实原始/脱敏对照仅保存在受控本地 privacy_review；公开 privacy_review_candidates.csv 仅含sample_id、分层、类别、计数与复核状态，不含原文。",
        "- 本报告是规则诊断样本，不是随机概率样本，不声称真实准确率、全国准确率或隐私合规认证。",
        "- 正则不能可靠识别所有复杂姓名、无门牌私人地址、图片/附件、编码、拼音/拆分书写；此类记录需本地NER或人工审核，不下载模型、不全国推理。", "",
        "## 分层覆盖",
    ]
    lines.extend(f"- {name}: {count}" for name, count in sorted(sampling["strata_counts"].items()))
    lines.extend([
        "", "## 隐私风险",
        f"- 抽样中原始记录含独立高置信PII信号：{leaks['raw_records_with_high_confidence_pii']} 条。",
        f"- 脱敏后独立检测仍见原始高置信PII：{leaks['records_with_residual_high_confidence_pii']} 条；"
        f"元数据残留：{leaks['records_with_metadata_leakage']} 条；残留类别计数：{leaks['residual_high_confidence_pii_by_category']}。",
        f"- 原始/脱敏文本均有变化：{leaks['records_with_redaction_change']} 条。",
        f"- 同一标识重复出现但仅部分遮蔽：{leaks['records_with_repeated_identifier_residual']} 条（姓名传播补丁后为0；补丁前为1）。",
        "- 独立检测只覆盖常见格式；未命中不等于无PII。无标签姓名和复杂私人地址属于明确人工复核范围。", "",
        "## 过度脱敏与语义保真代理指标",
        f"- 公共设施术语出现后被遮蔽的复核信号：{fidelity['records_possible_overmask_review']} 条（含私人地址上下文时不等于误报）。",
        f"- 信号分类：{fidelity['possible_overmask_classification_counts']}；私人门牌/室/栋/单元细节继续遮蔽，编号公共地点保留REVIEW_REQUIRED。",
        f"- 部门术语保留率（记录级均值，仅有该词者）：{fidelity['department_terms_preserved_mean']}。",
        f"- 无检测到PII但文本改变：{fidelity['records_unexplained_change_without_detected_pii']} 条。",
        f"- 核心诉求词保留率（记录级均值，仅有该词者）：{fidelity['core_demand_terms_preserved_mean']}。",
        f"- 公共设施术语保留率（记录级均值，仅有该词者）：{fidelity['public_facility_terms_preserved_mean']}。",
        f"- 金额/日期/政策编号保留率（记录级均值，仅有该词者）：{fidelity['amount_date_policy_terms_preserved_mean']}。",
        "- 编号道路、社区名可能触发宽地址规则；在未确认公共/私人性质前不放宽PII保护。建议人工确认上下文后另行申请规则补丁。", "",
        "## 合成边界回归",
        f"- 合成用例 {metrics['synthetic_regression']['cases']} 个，通过 {metrics['synthetic_regression']['passed']}，失败 {metrics['synthetic_regression']['failed']}。",
        "- 合成用例仅使用虚构手机号、证件号、邮箱、姓名和地址；真实样本不进入公开回归文件。", "",
        "## Gate 结论",
        "- 已应用 lead 批准的姓名传播候选补丁 phase2-privacy-v0.2.0-candidate；先有合成失败证据，后修复同record重复姓名，未改Phase1或地址规则。",
        "- 公共术语保护仅生成 privacy_rule_patch_candidate.json 候选，未应用；不得为保真放宽PII保护。",
        "- 发布前应针对元数据、无标签姓名、复杂地址保留人工抽检与泄露扫描。",
    ])
    return "\n".join(lines) + "\n"


def write_public_candidate_metadata(controlled_csv: Path, public_csv: Path) -> int:
    """Project an existing controlled review CSV to value-free public metadata."""

    public_rows = []
    with controlled_csv.open("r", encoding="utf-8-sig", newline="") as handle:
        for row in csv.DictReader(handle):
            fidelity = json.loads(row.get("fidelity") or "{}")
            residual = json.loads(row.get("residual_high_confidence_pii_counts") or "{}")
            metadata = json.loads(row.get("metadata_leakage_counts") or "{}")
            classification = fidelity.get("overmask_classification", "not_applicable")
            if residual or metadata:
                status = "PII_REVIEW_REQUIRED"
            elif classification == "public_term_fully_masked_review":
                status = "PUBLIC_TERM_REVIEW_REQUIRED"
            elif classification == "ambiguous_numbered_public_site_review_required":
                status = "ADDRESS_CONTEXT_REVIEW_REQUIRED"
            elif classification == "private_detail_present_should_remain_masked":
                status = "PRIVATE_DETAIL_MASKED"
            else:
                status = "PASS_DIAGNOSTIC"
            public_rows.append({
                "sample_id": row.get("sample_id"), "stratum": row.get("stratum"),
                "categories": row.get("categories"), "flags": row.get("flags"),
                "raw_high_confidence_pii_counts": row.get("raw_high_confidence_pii_counts"),
                "residual_high_confidence_pii_counts": row.get("residual_high_confidence_pii_counts"),
                "metadata_leakage_counts": row.get("metadata_leakage_counts"),
                "public_facility_classification": classification, "review_status": status,
                "core_demand_terms_preserved_ratio": fidelity.get("core_demand_terms_preserved_ratio"),
                "public_facility_terms_preserved_ratio": fidelity.get("public_facility_preserved_ratio"),
                "amount_date_policy_terms_preserved_ratio": fidelity.get("amount_date_policy_terms_preserved_ratio"),
                "department_terms_preserved_ratio": fidelity.get("department_terms_preserved_ratio"),
            })
    if not public_rows:
        raise RuntimeError("受控样本元数据为空")
    with public_csv.open("w", encoding="utf-8-sig", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=list(public_rows[0]))
        writer.writeheader()
        writer.writerows(public_rows)
    return len(public_rows)


def _write_json_atomic(path: Path, value: Mapping[str, Any]) -> None:
    temporary = path.with_name(f".{path.name}.{uuid.uuid4().hex}.tmp")
    try:
        temporary.write_text(json.dumps(value, ensure_ascii=False, indent=2), encoding="utf-8")
        os.replace(temporary, path)
    finally:
        if temporary.exists():
            temporary.unlink()


@contextmanager
def _run_status(controlled_dir: Path, public_dir: Path, candidate_root: Path):
    """Publish a generation status so interrupted multi-file runs are visible."""

    generation = uuid.uuid4().hex
    started_at = datetime.now(timezone.utc).isoformat()
    manifest: dict[str, Any] | None = None

    def write(status: str, *, error_type: str | None = None) -> dict[str, Any]:
        payload = {
            "generation": generation,
            "snapshot_id": None if manifest is None else manifest.get("snapshot_id"),
            "manifest_sha256": None if manifest is None else manifest.get("manifest_sha256"),
            "status": status,
            "complete": status == "COMPLETED",
            "incomplete": status != "COMPLETED",
            "started_at_utc": started_at,
            "finished_at_utc": None if status == "RUNNING" else datetime.now(timezone.utc).isoformat(),
            "error_type": error_type,
        }
        for directory in (controlled_dir, public_dir):
            _write_json_atomic(directory / "RUN_STATUS.json", payload)
        return payload

    write("RUNNING")
    try:
        manifest = _candidate_manifest(candidate_root)
        write("RUNNING")
        yield {"generation": generation, "manifest": manifest}
    except Exception as exc:
        write("FAILED", error_type=type(exc).__name__)
        raise
    else:
        write("COMPLETED")


class _DiskBoundedSeen:
    """SQLite-backed exact dedupe keys with an 8 MiB cache, not a growing set."""

    def __init__(self, path: Path):
        self.path = path.resolve()
        if self.path.parent != path.parent.resolve() or self.path.name != ".review-seen.sqlite":
            raise ValueError("review去重数据库路径不安全")
        # The output lock serializes reviewers for this directory. Discard a
        # crashed run's temporary database so stale keys cannot bias a rerun.
        if self.path.exists():
            self.path.unlink()
        self.connection = sqlite3.connect(self.path)
        self.connection.execute("PRAGMA journal_mode=OFF")
        self.connection.execute("PRAGMA synchronous=OFF")
        self.connection.execute("PRAGMA temp_store=FILE")
        self.connection.execute("PRAGMA cache_size=-8192")
        self.connection.execute(
            "CREATE TABLE seen (message_id TEXT NOT NULL, content_hash TEXT NOT NULL, "
            "PRIMARY KEY (message_id, content_hash)) WITHOUT ROWID"
        )
        self.count = 0

    def __enter__(self) -> "_DiskBoundedSeen":
        return self

    def add(self, key: tuple[str, str]) -> bool:
        cursor = self.connection.execute("INSERT OR IGNORE INTO seen (message_id, content_hash) VALUES (?, ?)", key)
        added = cursor.rowcount == 1
        if added:
            self.count += 1
        return added

    def __exit__(self, exc_type, exc, traceback) -> None:
        self.connection.close()
        if self.path.exists():
            self.path.unlink()


def run_review(
    *, candidate_root: Path = DEFAULT_CANDIDATE, controlled_dir: Path = DEFAULT_CONTROLLED,
    public_dir: Path = DEFAULT_PUBLIC, minimum: int = MINIMUM_ROWS,
    batch_size: int = 1_000, seed: int = 20261201,
) -> dict[str, Any]:
    """Lock both output directories, then run the controlled review."""

    ensure_safe_output_dirs(controlled_dir, public_dir)
    ordered = sorted((controlled_dir.resolve(), public_dir.resolve()), key=str)
    with ExitStack() as stack:
        locked = {}
        for path in ordered:
            allow_controlled = path == controlled_dir.resolve()
            locked[path] = stack.enter_context(
                output_directory_lock(path, allow_controlled_privacy_review=allow_controlled)
            )
        locked_controlled = locked[controlled_dir.resolve()]
        locked_public = locked[public_dir.resolve()]
        with _run_status(locked_controlled, locked_public, candidate_root) as run:
            metrics = _run_review_locked(
                candidate_root=candidate_root, controlled_dir=locked_controlled,
                public_dir=locked_public, minimum=minimum, batch_size=batch_size, seed=seed,
                manifest=run["manifest"], generation=run["generation"],
            )
            metrics["run_status"] = {"generation": run["generation"], "status": "COMPLETED"}
            return metrics


def _run_review_locked(
    *, candidate_root: Path = DEFAULT_CANDIDATE, controlled_dir: Path = DEFAULT_CONTROLLED,
    public_dir: Path = DEFAULT_PUBLIC, minimum: int = MINIMUM_ROWS,
    batch_size: int = 1_000, seed: int = 20261201,
    manifest: dict[str, Any] | None = None, generation: str | None = None,
) -> dict[str, Any]:
    minimum = int(minimum)
    if minimum < 1 or minimum > sum(QUOTAS):
        raise ValueError("minimum必须位于预设分层样本上限内")
    ensure_safe_output_dirs(controlled_dir, public_dir)
    if manifest is None:
        manifest = _candidate_manifest(candidate_root)
    dataset = candidate_root / "snapshots" / manifest["snapshot_id"] / "datasets" / "standard_observations"
    files = sorted(dataset.glob("part-*.parquet"))
    selected: dict[str, list[tuple[dict[str, Any], list[str]]]] = {name: [] for name in STRATA}
    scanned = 0
    with _DiskBoundedSeen(controlled_dir / ".review-seen.sqlite") as seen:
        for rows in _read_batches(files, batch_size):
            for row in rows:
                scanned += 1
                key = (str(row.get("message_id") or ""), hashlib.sha256(_combined(row).encode("utf-8")).hexdigest())
                if not seen.add(key):
                    continue
                stratum = _primary_stratum(row)
                quota = QUOTAS[STRATA.index(stratum)]
                if len(selected[stratum]) >= quota:
                    continue
                # Deterministic priority avoids file-order bias within a stratum.
                priority = int(hashlib.sha256(f"{seed}:{key[0]}:{key[1]}".encode("utf-8")).hexdigest()[:12], 16)
                selected[stratum].append((row, _all_categories(row)))
                selected[stratum].sort(key=lambda item: int(hashlib.sha256(f"{seed}:{item[0].get('message_id')}:{_combined(item[0])}".encode("utf-8")).hexdigest()[:12], 16))
                selected[stratum] = selected[stratum][:quota]
            if sum(len(items) for items in selected.values()) >= sum(QUOTAS):
                break
    flattened = [item for name in STRATA for item in selected[name]]
    if len(flattened) < minimum:
        raise RuntimeError(f"样本不足：需要{minimum}，实际{len(flattened)}")

    aggregate = Counter()
    pii_categories = Counter()
    residual_categories = Counter()
    metadata_categories = Counter()
    overmask_classes = Counter()
    fidelity_ratios: dict[str, list[float]] = {"core": [], "public": [], "amount": [], "department": []}
    candidates_path = controlled_dir / "privacy_review_candidates.csv"
    fields = [
        "sample_id", "stratum", "categories", "message_id", "source_pointer", "source_row",
        "flags", "raw_high_confidence_pii_counts", "residual_high_confidence_pii_counts",
        "metadata_leakage_counts", "residual_details", "fidelity", "raw_title", "masked_title", "raw_content",
        "masked_content", "raw_reply", "masked_reply",
    ]
    with candidates_path.open("w", encoding="utf-8-sig", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=fields)
        writer.writeheader()
        for index, (row, categories) in enumerate(flattened):
            masked_row, flags = redact_record(row)
            raw_text = "\n".join(str(row.get(name) or "") for name in TEXT_COLUMNS)
            raw_findings = _independent_findings(raw_text)
            raw_pii = list(dict.fromkeys(value for _, value in raw_findings))
            serialised_masked = "\n".join(_string_values(masked_row))
            masked_text = "\n".join(str(masked_row.get(name) or "") for name in TEXT_COLUMNS)
            residual_counts: Counter[str] = Counter(category for category, value in raw_findings if value in serialised_masked)
            residual = dict(sorted(residual_counts.items()))
            metadata = metadata_leakage(row, masked_row)
            residual_details = []
            for category, value in raw_findings:
                if value not in serialised_masked:
                    continue
                residual_details.append({
                    "category": category, "value_length": len(value),
                    "raw_occurrences": raw_text.count(value), "masked_occurrences": masked_text.count(value),
                    "raw_fields": [name for name in TEXT_COLUMNS if value in str(row.get(name) or "")],
                    "masked_fields": [name for name in TEXT_COLUMNS if value in str(masked_row.get(name) or "")],
                })
            aggregate["records_with_repeated_identifier_residual"] += any(
                item["raw_occurrences"] > item["masked_occurrences"] for item in residual_details
            )
            pii_categories.update(category for category, _ in raw_findings)
            residual_categories.update(residual_counts)
            metadata_categories.update(metadata)
            fidelity = fidelity_metrics(raw_text, masked_text)
            aggregate["records_with_redaction_change"] += raw_text != masked_text
            aggregate["raw_records_with_high_confidence_pii"] += bool(raw_pii)
            aggregate["records_with_residual_high_confidence_pii"] += bool(residual)
            aggregate["records_with_metadata_leakage"] += bool(metadata)
            aggregate["records_possible_overmask_review"] += fidelity["possible_overmask_review"]
            overmask_classes[fidelity["overmask_classification"]] += 1
            aggregate["records_unexplained_change_without_detected_pii"] += fidelity["unexplained_change_without_detected_pii"]
            aggregate["records_with_core_terms"] += fidelity["core_demand_terms_preserved_ratio"] is not None
            aggregate["records_with_public_facility_terms"] += fidelity["public_facility_preserved_ratio"] is not None
            aggregate["records_with_amount_date_policy_terms"] += fidelity["amount_date_policy_terms_preserved_ratio"] is not None
            for short, key in (("core", "core_demand_terms_preserved_ratio"), ("public", "public_facility_preserved_ratio"), ("amount", "amount_date_policy_terms_preserved_ratio"), ("department", "department_terms_preserved_ratio")):
                if fidelity[key] is not None:
                    fidelity_ratios[short].append(float(fidelity[key]))
            writer.writerow({
                "sample_id": f"privacy-{index:05d}", "stratum": STRATA[STRATA.index(_primary_stratum(row))],
                "categories": "|".join(categories), "message_id": row.get("message_id"),
                "source_pointer": row.get("source_pointer"), "source_row": row.get("source_row"),
                "flags": "|".join(flags), "raw_high_confidence_pii_counts": json.dumps(aggregate_findings(raw_pii), ensure_ascii=False),
                "residual_high_confidence_pii_counts": json.dumps(residual, ensure_ascii=False),
                "metadata_leakage_counts": json.dumps(metadata, ensure_ascii=False),
                "residual_details": json.dumps(residual_details, ensure_ascii=False),
                "fidelity": json.dumps(fidelity, ensure_ascii=False),
                "raw_title": row.get("title"), "masked_title": masked_row.get("title"),
                "raw_content": row.get("content"), "masked_content": masked_row.get("content"),
                "raw_reply": row.get("reply"), "masked_reply": masked_row.get("reply"),
            })
    public_csv_path = public_dir / "privacy_review_candidates.csv"
    write_public_candidate_metadata(candidates_path, public_csv_path)
    synthetic = _synthetic_metrics()
    mean = lambda values: round(sum(values) / len(values), 6) if values else None
    metrics = {
        "generated_at_utc": datetime.now(timezone.utc).isoformat(),
        "generation": generation,
        "run_status": {"generation": generation, "status": "COMPLETED"},
        "source": manifest,
        "rules_version": rules_version(),
        "sampling": {
            "method": "deterministic_priority_stratified_heuristic_diagnostic",
            "seed": seed, "minimum_required": minimum, "scanned_rows": scanned,
            "selected_rows": len(flattened), "strata_counts": {name: len(items) for name, items in selected.items()},
            "batch_size": batch_size, "max_batch_rows": MAX_BATCH_ROWS, "max_batch_bytes": MAX_BATCH_BYTES,
            "workers": 1, "memory_budget_bytes": 1024**3,
            "peak_working_set_bytes_observed": _peak_working_set_bytes(),
            "limitations": ["启发式分层非随机概率样本", "公共/私人地址性质未人工判定", "复杂姓名和私人地址需本地NER或人工复核"],
        },
        "privacy": {
            **dict(sorted(aggregate.items())),
            "raw_high_confidence_pii_by_category": dict(sorted(pii_categories.items())),
            "residual_high_confidence_pii_by_category": dict(sorted(residual_categories.items())),
            "metadata_leakage_by_category": dict(sorted(metadata_categories.items())),
        },
        "semantic_fidelity": {
            **dict(sorted(aggregate.items())),
            "core_demand_terms_preserved_mean": mean(fidelity_ratios["core"]),
            "public_facility_terms_preserved_mean": mean(fidelity_ratios["public"]),
            "amount_date_policy_terms_preserved_mean": mean(fidelity_ratios["amount"]),
            "department_terms_preserved_mean": mean(fidelity_ratios["department"]),
            "possible_overmask_classification_counts": dict(sorted(overmask_classes.items())),
        },
        "synthetic_regression": synthetic,
        "controlled_artifacts": [candidates_path.name],
        "public_artifacts": ["RUN_STATUS.json", "privacy_preservation_metrics.json", "privacy_review_candidates.csv", "privacy_regression_cases.json", "privacy_rule_patch_candidate.json", "PRIVACY_AND_SEMANTIC_FIDELITY_REPORT.md"],
        "rule_patch": {
            "applied": True, "version": "phase2-privacy-v0.2.0-candidate",
            "files_changed": ["national-agent/src/national_agent/phase2/privacy.py", "national-agent/configs/privacy_rules.yaml", "national-agent/tests/test_phase2_privacy.py"],
            "scope": "仅同record传播明确姓名标签识别值；结构化常用词不传播；不跨记录、不改Phase1、不放宽地址",
            "prepatch_synthetic_failure_evidence": "privacy_review/name_propagation_prepatch_status.json",
        },
        "not_accuracy_claim": True,
    }
    public_text = json.dumps(metrics, ensure_ascii=False, indent=2)
    regression = json.dumps({"notice": "全部为独立合成回归，不含真实样本", "cases": synthetic_regression_cases()}, ensure_ascii=False, indent=2)
    patch_candidate = json.dumps(public_facility_patch_candidate(), ensure_ascii=False, indent=2)
    # Public outputs are generated exclusively from aggregate/synthetic objects.
    for directory in (controlled_dir, public_dir):
        for name in ("privacy_preservation_metrics.json", "privacy_regression_cases.json", "privacy_rule_patch_candidate.json", "PRIVACY_AND_SEMANTIC_FIDELITY_REPORT.md"):
            if name == "privacy_preservation_metrics.json":
                text = public_text
            elif name == "privacy_regression_cases.json":
                text = regression
            elif name == "privacy_rule_patch_candidate.json":
                text = patch_candidate
            else:
                text = _report(metrics)
            (directory / name).write_text(text, encoding="utf-8")
    return metrics


BASE_OVERLAY_COLUMNS = (
    "message_id", "content_hash", "title_masked", "content_masked", "city_code",
    "post_date", "ctype_raw", "schema_version", "cleaning_version", "classification_status",
)
OVERLAY_COLUMNS = BASE_OVERLAY_COLUMNS + (
    "reply_masked", "privacy_version", "classification_input_hash", "source_content_hash", "privacy_status",
)
OVERLAY_SOURCE_COLUMNS = BASE_OVERLAY_COLUMNS + ("title", "content", "reply", "is_current", "valid_for_text_analysis")


def classification_input_hash(row: Mapping[str, Any], masked_values: Mapping[str, str]) -> str:
    payload = {
        "masked_text": dict(masked_values),
        "city_code": row.get("city_code"), "post_date": row.get("post_date"),
        "ctype_raw": row.get("ctype_raw"), "schema_version": row.get("schema_version"),
        "cleaning_version": row.get("cleaning_version"), "privacy_version": rules_version(),
    }
    return hashlib.sha256(json.dumps(payload, ensure_ascii=False, sort_keys=True, default=str).encode("utf-8")).hexdigest()


_FREE_MEMORY_STATUS = None
_FREE_MEMORY_FUNCTION = None


def _free_memory_bytes() -> int | None:
    if os.name != "nt":
        return None
    global _FREE_MEMORY_STATUS, _FREE_MEMORY_FUNCTION
    try:
        from ctypes import wintypes

        # Called once per row by the replay audit guard; building the Structure and
        # DLL handle per call retained ~7 KiB per call (2.2 GiB over 300k calls) and
        # aborted the national resume finalize. Cache both once per process.
        if _FREE_MEMORY_FUNCTION is None:
            class memory_status(ctypes.Structure):
                _fields_ = [("dwLength", wintypes.DWORD), ("dwMemoryLoad", wintypes.DWORD),
                            ("ullTotalPhys", ctypes.c_ulonglong), ("ullAvailPhys", ctypes.c_ulonglong),
                            ("ullTotalPageFile", ctypes.c_ulonglong), ("ullAvailPageFile", ctypes.c_ulonglong),
                            ("ullTotalVirtual", ctypes.c_ulonglong), ("ullAvailVirtual", ctypes.c_ulonglong),
                            ("ullAvailExtendedVirtual", ctypes.c_ulonglong)]
            kernel32 = ctypes.WinDLL("kernel32", use_last_error=True)
            function = kernel32.GlobalMemoryStatusEx
            function.argtypes = [ctypes.POINTER(memory_status)]
            function.restype = wintypes.BOOL
            _FREE_MEMORY_STATUS = memory_status
            _FREE_MEMORY_FUNCTION = function
        status = _FREE_MEMORY_STATUS()
        status.dwLength = ctypes.sizeof(status)
        if _FREE_MEMORY_FUNCTION(ctypes.byref(status)):
            return int(status.ullAvailPhys)
    except (OSError, AttributeError, ctypes.ArgumentError):
        return None
    return None


def overlay_start_window_status(
    *, memory_floor_bytes: int = int(3.5 * 1024**3), disk_floor_bytes: int = 30 * 1024**3,
) -> dict[str, Any]:
    free_memory = _free_memory_bytes()
    free_disk = shutil.disk_usage(PROJECT_ROOT).free
    memory_ok = (os.name != "nt" and free_memory is None) or (free_memory is not None and free_memory >= memory_floor_bytes)
    return {
        "free_memory_bytes": free_memory, "free_disk_bytes": free_disk,
        "memory_requirement_bytes": memory_floor_bytes,
        "disk_requirement_bytes": disk_floor_bytes,
        "memory_ok": memory_ok,
        "disk_ok": free_disk >= disk_floor_bytes,
        "ready": memory_ok and free_disk >= disk_floor_bytes,
    }


def _sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for block in iter(lambda: handle.read(8 * 1024 * 1024), b""):
            digest.update(block)
    return digest.hexdigest()


def _overlay_schema(candidate_root: Path, snapshot_id: str) -> pa.Schema:
    source = candidate_root / "snapshots" / snapshot_id / "datasets" / "classification_input"
    files = sorted(source.glob("part-*.parquet"))
    if not files:
        raise RuntimeError("分类输入schema不存在")
    schema = pq.ParquetFile(files[0]).schema_arrow
    if tuple(schema.names) != BASE_OVERLAY_COLUMNS:
        raise RuntimeError("分类输入schema不是预期10字段")
    return pa.schema(list(schema) + [
        ("reply_masked", pa.string()),
        ("privacy_version", pa.string()),
        ("classification_input_hash", pa.string()),
        ("source_content_hash", pa.string()),
        ("privacy_status", pa.string()),
    ])


def _validate_overlay_target(target: Path) -> None:
    resolved = ensure_safe_output_path(target)
    forbidden = (PROJECT_ROOT / "_phase2_data_evidence").resolve()
    if (
        resolved == forbidden or resolved.is_relative_to(forbidden)
        or "_phase2_data_evidence" in resolved.parts or "state" in resolved.parts
        or resolved.is_relative_to(DEFAULT_CANDIDATE.resolve())
        or resolved == PROJECT_ROOT / "data" or resolved.is_relative_to(PROJECT_ROOT / "warehouse")
    ):
        raise ValueError("overlay不得写入受保护快照、CURRENT、state或证据目录")


def _reconcile_overlay_keys(
    source_dir: Path, overlay_dir: Path, staging_dir: Path,
    check_resources: Callable[[str], None] | None = None,
) -> dict[str, Any]:
    """Disk-bounded exact message_id/content_hash set reconciliation."""

    database = staging_dir / ".key_reconciliation.sqlite"
    resolved_database = database.resolve()
    if resolved_database.parent != staging_dir.resolve() or resolved_database.name != ".key_reconciliation.sqlite":
        raise ValueError("key reconciliation临时数据库路径不安全")
    connection = sqlite3.connect(resolved_database)
    counts: Counter[str] = Counter()
    try:
        connection.execute("PRAGMA journal_mode=OFF")
        connection.execute("PRAGMA synchronous=OFF")
        connection.execute("PRAGMA temp_store=FILE")
        connection.execute("PRAGMA cache_size=-8192")
        connection.execute("CREATE TABLE source_keys (message_id TEXT PRIMARY KEY, content_hash TEXT NOT NULL) WITHOUT ROWID")
        connection.execute("CREATE TABLE overlay_keys (message_id TEXT PRIMARY KEY, content_hash TEXT NOT NULL) WITHOUT ROWID")
        for table_name, directory in (("source_keys", source_dir), ("overlay_keys", overlay_dir)):
            for path in sorted(directory.glob("part-*.parquet")):
                if check_resources is not None:
                    check_resources("overlay_key_reconciliation_file")
                parquet = pq.ParquetFile(path)
                try:
                    for batch in parquet.iter_batches(
                        batch_size=1_000, columns=["message_id", "content_hash"], use_threads=False,
                    ):
                        if check_resources is not None:
                            check_resources("overlay_key_reconciliation_batch")
                        keys = [(str(row.get("message_id") or ""), str(row.get("content_hash") or "")) for row in batch.to_pylist()]
                        try:
                            connection.executemany(f"INSERT INTO {table_name} (message_id, content_hash) VALUES (?, ?)", keys)
                        except sqlite3.IntegrityError as exc:
                            raise RuntimeError("key reconciliation发现重复message_id，拒绝发布") from exc
                        counts[f"{table_name}_rows"] += len(keys)
                        del batch
                        gc.collect()
                finally:
                    parquet.close()
                connection.commit()
        if check_resources is not None:
            check_resources("overlay_key_reconciliation_query")
        counts["matched"] = connection.execute(
            "SELECT COUNT(*) FROM source_keys s JOIN overlay_keys o ON o.message_id=s.message_id "
            "WHERE o.content_hash=s.content_hash"
        ).fetchone()[0]
        counts["missing"] = connection.execute(
            "SELECT COUNT(*) FROM source_keys s LEFT JOIN overlay_keys o ON o.message_id=s.message_id "
            "WHERE o.message_id IS NULL"
        ).fetchone()[0]
        counts["extra"] = connection.execute(
            "SELECT COUNT(*) FROM overlay_keys o LEFT JOIN source_keys s ON s.message_id=o.message_id "
            "WHERE s.message_id IS NULL"
        ).fetchone()[0]
        counts["content_hash_mismatch"] = connection.execute(
            "SELECT COUNT(*) FROM source_keys s JOIN overlay_keys o ON o.message_id=s.message_id "
            "WHERE o.content_hash<>s.content_hash"
        ).fetchone()[0]
        database_bytes = resolved_database.stat().st_size
    finally:
        connection.close()
        if resolved_database.exists():
            resolved_database.unlink()
    result = {key: int(counts[key]) for key in (
        "source_keys_rows", "overlay_keys_rows", "matched", "missing", "extra", "content_hash_mismatch",
    )}
    result.update({
        "method": "sqlite_temp_table_message_id_primary_key",
        "max_sqlite_cache_bytes": 8 * 1024 * 1024,
        "temporary_database_bytes": database_bytes,
        "temporary_database_removed": not resolved_database.exists(),
        "all_zero": result["missing"] == 0 and result["extra"] == 0 and result["content_hash_mismatch"] == 0
        and result["matched"] == result["source_keys_rows"] == result["overlay_keys_rows"],
    })
    return result


def build_classification_overlay(
    *, candidate_root: Path = DEFAULT_CANDIDATE,
    output_dir: Path = DEFAULT_PUBLIC / "rc1_classification_overlay",
    batch_size: int = 1_000, require_start_window: bool = True,
    execution_window: dict[str, Any] | None = None, resume_staging: Path | None = None,
) -> dict[str, Any]:
    """Lock the overlay parent directory; never switch CURRENT."""

    _validate_overlay_target(output_dir)
    with output_directory_lock(output_dir.parent) as locked_parent:
        return _build_classification_overlay_locked(
            candidate_root=candidate_root, output_dir=locked_parent / output_dir.name,
            batch_size=batch_size, require_start_window=require_start_window,
            execution_window=execution_window, resume_staging=resume_staging,
        )


def _validate_shard_schema(actual: pa.Schema, expected: pa.Schema) -> None:
    if not actual.equals(expected):
        raise RuntimeError("overlay shard文件schema或行数不一致")


def _shard_part_path(root: Path, value: object) -> Path:
    relative = Path(str(value or ""))
    path = (root / relative).resolve()
    if relative.is_absolute() or ".." in relative.parts or not path.is_relative_to(root.resolve()):
        raise RuntimeError("overlay shard文件路径越界")
    return path


def _resume_staging_path(output_dir: Path, value: Path) -> Path:
    staging = Path(value).resolve()
    expected_parent = output_dir.parent.resolve()
    if staging.parent != expected_parent or not staging.name.startswith(f".{output_dir.name}.staging-"):
        raise RuntimeError("overlay resume staging路径越界或与输出目录不匹配")
    if not staging.is_dir():
        raise RuntimeError("overlay resume staging不存在")
    return staging


def _load_overlay_checkpoint(
    staging: Path, schema: pa.Schema, batch_size: int,
    check_resources: Callable[[str], None],
) -> tuple[list[dict[str, Any]], list[tuple[int, str, int | None]], int]:
    checkpoint_path = staging / "checkpoint_manifest.json"
    if not checkpoint_path.is_file():
        raise RuntimeError("overlay resume缺少checkpoint_manifest.json")
    checkpoint = json.loads(checkpoint_path.read_text(encoding="utf-8"))
    if checkpoint.get("formal_overlay") is not False:
        raise RuntimeError("overlay resume checkpoint不得声明为正式overlay")
    if checkpoint.get("resume_authorized") is not False:
        raise RuntimeError("overlay resume历史checkpoint授权位不得被改写")
    if Path(str(checkpoint.get("staging_path", ""))).resolve() != staging.resolve():
        raise RuntimeError("overlay resume checkpoint目录不匹配")
    records = checkpoint.get("files")
    completed = checkpoint.get("completed_task_keys")
    if not isinstance(records, list) or not isinstance(completed, list):
        raise RuntimeError("overlay resume checkpoint结构无效")
    output_files: list[dict[str, Any]] = []
    declared_paths: set[str] = set()
    rows_written = 0
    for record in records:
        if not isinstance(record, dict):
            raise RuntimeError("overlay resume checkpoint文件记录无效")
        relative = str(record.get("path", ""))
        path = _shard_part_path(staging, relative)
        if relative in declared_paths or not path.is_file():
            raise RuntimeError("overlay resume checkpoint文件缺失或重复")
        if path.stat().st_size != record.get("bytes") or _sha256_file(path) != record.get("sha256"):
            raise RuntimeError("overlay resume checkpoint文件字节数或哈希不一致")
        parquet = pq.ParquetFile(path)
        try:
            _validate_shard_schema(parquet.schema_arrow, schema)
            if parquet.metadata.num_rows != record.get("rows"):
                raise RuntimeError("overlay resume checkpoint文件schema或行数不一致")
            for batch in parquet.iter_batches(
                batch_size=batch_size,
                columns=["title_masked", "content_masked", "reply_masked", "ctype_raw", "privacy_version"],
                use_threads=False,
            ):
                check_resources("overlay_resume_checkpoint_scan")
                for row in batch.to_pylist():
                    if row.get("privacy_version") != rules_version():
                        raise RuntimeError("overlay resume checkpoint隐私规则版本不是当前版本")
                    if _persisted_column_findings(row):
                        raise RuntimeError("overlay resume checkpoint持久化PII复扫非零")
        finally:
            parquet.close()
        declared_paths.add(relative)
        output_files.append({"path": relative, "rows": record["rows"], "bytes": record["bytes"], "sha256": record["sha256"]})
        rows_written += record["rows"]
    actual_paths = {path.relative_to(staging).as_posix() for path in staging.glob("part-*.parquet") if path.is_file()}
    if declared_paths != actual_paths:
        raise RuntimeError("overlay resume checkpoint与实际part文件集合不一致")
    completed_keys: list[tuple[int, str, int | None]] = []
    for item in completed:
        if not isinstance(item, dict):
            raise RuntimeError("overlay resume checkpoint任务记录无效")
        source_index = item.get("source_index")
        source_file = item.get("source_file")
        source_row_group = item.get("source_row_group")
        if not isinstance(source_index, int) or isinstance(source_index, bool) or not isinstance(source_file, str):
            raise RuntimeError("overlay resume checkpoint任务键无效")
        if source_row_group is not None and (not isinstance(source_row_group, int) or isinstance(source_row_group, bool)):
            raise RuntimeError("overlay resume checkpoint row group无效")
        completed_keys.append((source_index, source_file, source_row_group))
    if len(completed_keys) != len(set(completed_keys)):
        raise RuntimeError("overlay resume checkpoint任务键重复")
    if rows_written != checkpoint.get("rows_written"):
        raise RuntimeError("overlay resume checkpoint行数不一致")
    return output_files, completed_keys, rows_written


OVERLAY_CHECKPOINT_FILENAME = "checkpoint_manifest.json"
RESUME_AUTHORIZATION_FILENAME = "resume_authorization.json"


def copy_overlay_checkpoint_for_resume(checkpoint_path: Path, staging: Path) -> dict[str, Any]:
    """Atomically place an authenticated checkpoint copy inside staging; the original stays untouched."""
    source = Path(checkpoint_path)
    target_dir = Path(staging)
    if not source.is_file():
        raise RuntimeError("overlay resume源checkpoint不存在")
    if not target_dir.is_dir():
        raise RuntimeError("overlay resume staging目录不存在")
    payload = source.read_bytes()
    digest = hashlib.sha256(payload).hexdigest()
    target = target_dir / OVERLAY_CHECKPOINT_FILENAME
    temporary = target_dir / f".{OVERLAY_CHECKPOINT_FILENAME}.{uuid.uuid4().hex}.tmp"
    temporary.write_bytes(payload)
    try:
        os.replace(temporary, target)
    finally:
        if temporary.exists():
            temporary.unlink()
    if _sha256_file(target) != digest or target.stat().st_size != len(payload):
        raise RuntimeError("overlay checkpoint复制后字节数或哈希不一致")
    if _sha256_file(source) != digest:
        raise RuntimeError("overlay checkpoint原始文件在复制后发生变化")
    return {"source": str(source), "target": str(target), "sha256": digest, "bytes": len(payload)}


def _parse_window_deadline(value: Any) -> datetime:
    if not value:
        raise RuntimeError("overlay resume授权需要执行窗口deadline")
    deadline = datetime.fromisoformat(str(value).replace("Z", "+00:00"))
    return deadline if deadline.tzinfo else deadline.replace(tzinfo=timezone.utc)


def authorize_overlay_resume(
    *, staging: Path, execution_window: Mapping[str, Any] | None, semantic_audit: Path,
    authorized_by: str,
) -> dict[str, Any]:
    """Bind a new execution window plus a passing semantic audit to one staging checkpoint.

    The historical checkpoint keeps ``resume_authorized=false``: authorization is a separate,
    auditable record written next to the copied checkpoint instead of a rewrite of history.
    """
    staging_dir = Path(staging).resolve()
    checkpoint = staging_dir / OVERLAY_CHECKPOINT_FILENAME
    if not checkpoint.is_file():
        raise RuntimeError("overlay resume授权需要staging内已复制的checkpoint")
    if not str(authorized_by or "").strip():
        raise RuntimeError("overlay resume授权必须记录授权来源")
    window = dict(execution_window or {})
    deadline = _parse_window_deadline(window.get("deadline"))
    if datetime.now(timezone.utc) >= deadline:
        raise RuntimeError("overlay resume授权窗口已过期")
    if not window.get("run_id"):
        raise RuntimeError("overlay resume授权需要执行窗口run_id")
    audit_path = Path(semantic_audit)
    if not audit_path.is_file():
        raise RuntimeError("overlay resume语义审计证据不存在")
    audit = json.loads(audit_path.read_text(encoding="utf-8"))
    if audit.get("status") != "PASS" or audit.get("partial_smoke_run") or audit.get("rules_version") != rules_version():
        raise RuntimeError("overlay resume语义审计未通过或规则版本已变化")
    record = {
        "schema_version": "1.0",
        "resume_authorized": True,
        "authorized_at_utc": datetime.now(timezone.utc).isoformat(),
        "authorized_by": str(authorized_by),
        "staging_path": str(staging_dir),
        "checkpoint_sha256": _sha256_file(checkpoint),
        "run_id": str(window["run_id"]),
        "started_at": window.get("started_at"),
        "deadline": window.get("deadline"),
        "finalization_reserve_seconds": window.get("finalization_reserve_seconds"),
        "semantic_audit_path": str(audit_path.resolve()),
        "semantic_audit_sha256": _sha256_file(audit_path),
        "semantic_audit_status": audit.get("status"),
        "rules_version": rules_version(),
    }
    _write_json_atomic(staging_dir / RESUME_AUTHORIZATION_FILENAME, record)
    return record


def _load_resume_authorization(staging: Path, config: Mapping[str, Any]) -> dict[str, Any]:
    path = staging / RESUME_AUTHORIZATION_FILENAME
    if not path.is_file():
        raise RuntimeError("overlay resume缺少独立授权记录")
    record = json.loads(path.read_text(encoding="utf-8"))
    if record.get("resume_authorized") is not True:
        raise RuntimeError("overlay resume授权记录未声明授权")
    if Path(str(record.get("staging_path", ""))).resolve() != staging.resolve():
        raise RuntimeError("overlay resume授权staging目录不匹配")
    if record.get("checkpoint_sha256") != _sha256_file(staging / OVERLAY_CHECKPOINT_FILENAME):
        raise RuntimeError("overlay resume授权绑定的checkpoint哈希不一致")
    for key in ("run_id", "deadline"):
        if str(record.get(key) or "") != str(config.get(key) or ""):
            raise RuntimeError(f"overlay resume授权与当前执行窗口{key}不一致")
    if _parse_window_deadline(record.get("deadline")) <= datetime.now(timezone.utc):
        raise RuntimeError("overlay resume授权窗口已过期")
    if record.get("rules_version") != rules_version():
        raise RuntimeError("overlay resume授权隐私规则版本已变化")
    audit_path = Path(str(record.get("semantic_audit_path", "")))
    if not audit_path.is_file() or _sha256_file(audit_path) != record.get("semantic_audit_sha256"):
        raise RuntimeError("overlay resume语义审计证据缺失或哈希不一致")
    audit = json.loads(audit_path.read_text(encoding="utf-8"))
    if audit.get("status") != "PASS" or audit.get("partial_smoke_run") or audit.get("rules_version") != rules_version():
        raise RuntimeError("overlay resume语义审计未通过")
    return record


def _replay_overlay_source_audit(
    source_tasks: list[tuple[int, Path, int | None]], batch_size: int,
    check_resources: Callable[[str], None],
) -> tuple[Counter[str], Counter[str]]:
    audit: Counter[str] = Counter()
    residual_categories: Counter[str] = Counter()
    for _, source_path, source_row_group in source_tasks:
        parquet = pq.ParquetFile(source_path)
        try:
            available = set(parquet.schema_arrow.names)
            columns = [name for name in OVERLAY_SOURCE_COLUMNS if name in available]
            for batch in parquet.iter_batches(
                batch_size=batch_size, columns=columns, use_threads=False,
                row_groups=[source_row_group] if source_row_group is not None else None,
            ):
                _check_memory_limit()
                if batch.nbytes > MAX_BATCH_BYTES:
                    raise RuntimeError(f"overlay输入批次超过内存上限：{batch.nbytes}>{MAX_BATCH_BYTES}，请减小batch-size")
                check_resources("overlay_resume_source_replay")
                for row in batch.to_pylist():
                    check_resources("overlay_resume_source_row", detailed=False, check_disks=False)
                    audit["source_rows_scanned"] += 1
                    if not row.get("is_current") or not row.get("valid_for_text_analysis"):
                        continue
                    raw_text = "\n".join(str(row.get(name) or "") for name in TEXT_COLUMNS)
                    raw_findings = _independent_findings(raw_text)
                    masked_row, _ = redact_record({name: row.get(name) for name in TEXT_COLUMNS})
                    output_row = {name: row.get(name) for name in OVERLAY_COLUMNS}
                    for name in TEXT_COLUMNS:
                        output_row[f"{name}_masked"] = masked_row.get(f"{name}_masked", "")
                    output_row.update({
                        "privacy_version": rules_version(),
                        "classification_input_hash": classification_input_hash(row, {name: output_row[f"{name}_masked"] for name in TEXT_COLUMNS}),
                        "source_content_hash": row.get("content_hash"),
                        "privacy_status": "deterministic_masked_pending_case_review",
                    })
                    serialised = "\n".join(_string_values(output_row))
                    residual: Counter[str] = Counter(
                        category for category, value in raw_findings if value in serialised
                    )
                    audit["records_with_residual_high_confidence_pii"] += bool(residual)
                    audit["records_with_repeated_name_residual"] += any(
                        category == "name" and value in serialised and raw_text.count(value) > serialised.count(value)
                        for category, value in raw_findings
                    )
                    if residual:
                        persisted_values = {value for _, value in _persisted_column_findings(output_row)}
                        persisted_texts = [str(output_row.get(name) or "") for name in PERSISTED_TEXT_COLUMNS]
                        non_text_texts = [
                            str(value) for name, value in output_row.items()
                            if name not in PERSISTED_TEXT_COLUMNS and isinstance(value, str)
                        ]
                        record_classes: set[str] = set()
                        for _, value in raw_findings:
                            if value not in serialised:
                                continue
                            cls = _join_residual_class(value, persisted_values, persisted_texts, non_text_texts)
                            audit[f"join_residual_values_{cls}"] += 1
                            record_classes.add(cls)
                        for cls in record_classes:
                            audit[f"join_residual_records_{cls}"] += 1
                    residual_categories.update(residual)
                del batch
        finally:
            parquet.close()
        gc.collect()
    return audit, residual_categories


def _build_classification_overlay_locked(
    *, candidate_root: Path = DEFAULT_CANDIDATE,
    output_dir: Path = DEFAULT_PUBLIC / "rc1_classification_overlay",
    batch_size: int = 1_000, require_start_window: bool = True,
    execution_window: dict[str, Any] | None = None,
    source_paths: Sequence[Path] | None = None, finalize: bool = True,
    source_row_group: int | None = None, resume_staging: Path | None = None,
) -> dict[str, Any]:
    """Build a separate masked classification overlay under the parent lock."""

    if not 1 <= batch_size <= MAX_BATCH_ROWS:
        raise ValueError("overlay batch不得超过10000")
    if resume_staging is not None and (source_paths is not None or not finalize or not (execution_window or {}).get("isolate_overlay_source_files")):
        raise ValueError("overlay resume仅支持完整全国source-file isolated构建")
    _validate_overlay_target(output_dir)
    if output_dir.exists():
        raise RuntimeError("overlay目标已存在，拒绝覆盖")
    config = execution_window or {}
    # mimalloc retains Parquet writer buffers, so its peak RSS grows across batches.
    pa.set_memory_pool(pa.system_memory_pool())
    deadline_value = config.get("deadline")
    deadline = datetime.fromisoformat(str(deadline_value).replace("Z", "+00:00")) if deadline_value else None
    if deadline is not None and deadline.tzinfo is None:
        deadline = deadline.replace(tzinfo=timezone.utc)
    memory_floor = int(config.get("memory_floor_bytes", int(3.5 * 1024**3)))
    disk_floor = int(config.get("disk_floor_bytes", 30 * 1024**3))
    run_started = datetime.fromisoformat(str(config["started_at"]).replace("Z", "+00:00")) if config.get("started_at") else None
    if run_started is not None and run_started.tzinfo is None:
        run_started = run_started.replace(tzinfo=timezone.utc)
    max_runtime_seconds = config.get("max_runtime_seconds")
    window = overlay_start_window_status(memory_floor_bytes=memory_floor, disk_floor_bytes=disk_floor)
    if require_start_window and not window["ready"]:
        raise RuntimeError("启动窗口条件不满足：配置的内存或磁盘保留线")
    manifest = _candidate_manifest(candidate_root)
    current_pointer_path = candidate_root / "CURRENT"
    current_pointer_before = current_pointer_path.read_text(encoding="utf-8").strip()
    schema = _overlay_schema(candidate_root, manifest["snapshot_id"])
    snapshot_dir = candidate_root / "snapshots" / manifest["snapshot_id"]
    standard_dir = snapshot_dir / "datasets" / "standard_observations"
    existing_input = snapshot_dir / "datasets" / "classification_input"
    all_input_files = sorted(existing_input.glob("part-*.parquet"))
    files = list(source_paths) if source_paths is not None else sorted(standard_dir.glob("part-*.parquet"))
    if source_paths is not None:
        input_by_name = {path.name: path for path in all_input_files}
        if source_row_group is None:
            expected_rows = sum(
                pq.ParquetFile(input_by_name[path.name]).metadata.num_rows if path.name in input_by_name else 0
                for path in source_paths
            )
        else:
            if len(source_paths) != 1:
                raise ValueError("row-group child requires exactly one source file")
            source_parquet = pq.ParquetFile(source_paths[0])
            try:
                expected_rows = sum(
                    sum(bool(row.get("is_current")) and bool(row.get("valid_for_text_analysis")) for row in batch.to_pylist())
                    for batch in source_parquet.iter_batches(
                        batch_size=10_000, row_groups=[source_row_group],
                        columns=["is_current", "valid_for_text_analysis"], use_threads=False,
                    )
                )
            finally:
                source_parquet.close()
    else:
        expected_rows = sum(pq.ParquetFile(path).metadata.num_rows for path in all_input_files)
    output_dir.parent.mkdir(parents=True, exist_ok=True)
    if resume_staging is not None:
        staging = _resume_staging_path(output_dir, resume_staging)
        _load_resume_authorization(staging, config)
    else:
        staging = output_dir.with_name(f".{output_dir.name}.staging-{datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%S%fZ')}")
        staging.mkdir(parents=True, exist_ok=False)

    last_detailed_check = 0.0

    def check_resources(phase: str, additional_bytes: int = 0, *, detailed: bool = True, check_disks: bool = True) -> None:
        nonlocal last_detailed_check
        current = datetime.now(timezone.utc)
        if deadline is not None and current >= deadline:
            raise RuntimeError("cutoff_reached_no_new_long_task")
        if run_started is not None and max_runtime_seconds is not None and (current - run_started).total_seconds() >= int(max_runtime_seconds):
            raise RuntimeError("configured_max_runtime_reached")
        for attempt in range(121):
            free_memory = _free_memory_bytes()
            if os.name == "nt" and free_memory is None:
                raise RuntimeError("memory_measurement_unavailable")
            if free_memory is None or free_memory >= memory_floor:
                break
            if attempt == 0:
                with (staging / "resource_monitor.jsonl").open("a", encoding="utf-8") as handle:
                    handle.write(json.dumps({
                        "phase": phase, "event": "memory_floor_wait",
                        "checked_at_utc": current.isoformat(),
                        "free_memory_bytes": free_memory,
                        "memory_floor_bytes": memory_floor,
                    }, ensure_ascii=False, sort_keys=True) + "\n")
            if attempt == 120 or (deadline is not None and datetime.now(timezone.utc) >= deadline):
                raise RuntimeError("available_memory_below_configured_floor")
            time.sleep(0.5)
        free_disk = shutil.disk_usage(staging).free if check_disks else 0
        free_temp = shutil.disk_usage(tempfile.gettempdir()).free if check_disks else 0
        if check_disks and free_disk - additional_bytes < disk_floor:
            raise RuntimeError("disk_reserve_would_be_breached_by_write")
        if check_disks and free_temp - additional_bytes < disk_floor:
            raise RuntimeError("temporary_volume_reserve_would_be_breached")
        if not detailed:
            return
        if current.timestamp() - last_detailed_check < 10:
            return
        last_detailed_check = current.timestamp()
        from national_agent.phase25.dedupe_hardening import (
            _gpu_memory_metrics, _process_memory_metrics, _process_tree_memory_metrics,
            _system_memory_metrics,
        )
        payload = {
            "phase": phase, "checked_at_utc": current.isoformat(),
            "free_memory_bytes": free_memory, "free_disk_bytes": free_disk,
            "temporary_volume_free_bytes": free_temp,
            "memory_floor_bytes": memory_floor, "disk_floor_bytes": disk_floor,
            "additional_write_bytes": additional_bytes,
            "peak_working_set_bytes": _peak_working_set_bytes(),
            "system_memory": _system_memory_metrics(),
            "process_memory": _process_memory_metrics(),
            "process_tree_memory": _process_tree_memory_metrics(),
            "gpu_memory": _gpu_memory_metrics(),
        }
        with (staging / "resource_monitor.jsonl").open("a", encoding="utf-8") as handle:
            handle.write(json.dumps(payload, ensure_ascii=False, sort_keys=True) + "\n")

    check_resources("overlay_start")
    pa.set_cpu_count(1)
    pa.set_io_thread_count(1)
    output_files: list[dict[str, Any]] = []
    audit: Counter[str] = Counter({"persisted_rows_scanned": 0})
    residual_categories: Counter[str] = Counter()
    rows_written = 0
    part_index = 0
    try:
        if config.get("isolate_overlay_source_files"):
            source_files = sorted(standard_dir.glob("part-*.parquet"))
            source_tasks: list[tuple[int, Path, int | None]] = []
            for source_index, source_path in enumerate(source_files):
                source_parquet = pq.ParquetFile(source_path)
                try:
                    row_groups = list(range(source_parquet.metadata.num_row_groups)) if source_parquet.metadata.num_rows > 100_000 else [None]
                finally:
                    source_parquet.close()
                source_tasks.extend((source_index, source_path, row_group) for row_group in row_groups)
            completed_sources: set[int] = set()
            completed_task_keys: list[tuple[int, str, int | None]] = []
            if resume_staging is not None:
                output_files, completed_task_keys, rows_written = _load_overlay_checkpoint(staging, schema, batch_size, check_resources)
                expected_task_keys = [(source_index, source_path.name, source_row_group) for source_index, source_path, source_row_group in source_tasks]
                if completed_task_keys != expected_task_keys[:len(completed_task_keys)]:
                    raise RuntimeError("overlay resume完成任务键必须构成源任务严格前缀")
                part_index = len(output_files)
                completed_sources.update(source_index for source_index, _, _ in completed_task_keys)
            for task_index, (source_index, source_path, source_row_group) in enumerate(source_tasks):
                if task_index < len(completed_task_keys):
                    continue
                check_resources("overlay_shard_start", check_disks=True)
                shard_output = staging / f"shard-{task_index:05d}"
                remaining = (deadline - datetime.now(timezone.utc)).total_seconds() if deadline is not None else 3600
                if remaining <= 0:
                    raise RuntimeError("cutoff_reached_before_overlay_shard")
                command = [sys.executable, "-s", "-X", "utf8", "-m", "national_agent.phase25.privacy_review",
                           "--overlay-child", "--overlay-source", str(source_path),
                           "--overlay-output", str(shard_output), "--batch-size", str(batch_size),
                           "--overlay-source-row-group", str(source_row_group) if source_row_group is not None else "-1",
                           "--overlay-child-window", json.dumps(config, ensure_ascii=False)]
                completed = subprocess.run(command, cwd=PROJECT_ROOT, capture_output=True, text=True,
                                           encoding="utf-8", errors="replace", timeout=remaining)
                if completed.returncode != 0:
                    raise RuntimeError(f"overlay shard failed: {source_path.name}: {completed.stderr[-1500:]}")
                shard = json.loads(completed.stdout.strip().splitlines()[-1])
                if shard["rows_written"] != shard["expected_rows"]:
                    raise RuntimeError("overlay shard行数不一致")
                peak = shard["resources"].get("peak_working_set_bytes")
                if not isinstance(peak, int) or isinstance(peak, bool) or not 0 <= peak <= 1024**3:
                    raise RuntimeError("overlay shard峰值工作集缺失或超过1GiB预算")
                shard_staging = Path(shard["output_path"]).resolve()
                if not shard_staging.is_relative_to(staging.resolve()) or not shard_staging.is_dir():
                    raise RuntimeError("overlay shard输出路径越界或缺失")
                shard_verified_rows = 0
                shard_parent_pii_records = 0
                for record in shard["files"]:
                    source_part = _shard_part_path(shard_staging, record.get("path"))
                    if not source_part.is_file() or source_part.stat().st_size != record.get("bytes") or _sha256_file(source_part) != record.get("sha256"):
                        raise RuntimeError("overlay shard文件字节数或哈希不一致")
                    parquet = pq.ParquetFile(source_part)
                    try:
                        _validate_shard_schema(parquet.schema_arrow, schema)
                        if parquet.metadata.num_rows != record.get("rows"):
                            raise RuntimeError("overlay shard文件schema或行数不一致")
                        for batch in parquet.iter_batches(
                            batch_size=batch_size,
                            columns=["title_masked", "content_masked", "reply_masked", "ctype_raw"],
                            use_threads=False,
                        ):
                            check_resources("overlay_parent_shard_scan")
                            for persisted_row in batch.to_pylist():
                                shard_parent_pii_records += bool(_persisted_column_findings(persisted_row))
                            shard_verified_rows += batch.num_rows
                    finally:
                        parquet.close()
                    relative = f"part-{part_index:05d}.parquet"
                    destination = staging / relative
                    check_resources("overlay_shard_collect", additional_bytes=record["bytes"] * 2)
                    source_part.replace(destination)
                    output_files.append({**record, "path": relative})
                    part_index += 1
                if shard_verified_rows != shard["rows_written"] or shard_parent_pii_records != 0:
                    raise RuntimeError("overlay父进程独立复扫行数或PII结果不一致")
                if shard["leak_scan"].get("persisted_rows_scanned") != shard_verified_rows:
                    raise RuntimeError(
                        "overlay子进程持久化扫描行数与父进程不一致："
                        f"child={shard['leak_scan'].get('persisted_rows_scanned')}, "
                        f"parent={shard_verified_rows}, file={source_path.name}, row_group={source_row_group}"
                    )
                rows_written += shard["rows_written"]
                audit["source_rows_scanned"] += shard["leak_scan"].get("source_rows_scanned", 0)
                audit["batches_written"] += shard["leak_scan"].get("batches_written", 0)
                for key, value in shard["leak_scan"].items():
                    if key not in {"source_rows_scanned", "batches_written", "residual_by_category"}:
                        audit[key] += value
                residual_categories.update(shard["leak_scan"].get("residual_by_category", {}))
                with (staging / "resource_monitor.jsonl").open("a", encoding="utf-8") as handle:
                    handle.write(json.dumps({"event": "overlay_shard_complete", "source_file": source_path.name,
                                             "rows_written": shard["rows_written"], "peak_working_set_bytes": peak,
                                             "source_index": source_index, "source_row_group": source_row_group,
                                             "checked_at_utc": datetime.now(timezone.utc).isoformat()}, sort_keys=True) + "\n")
                for path in sorted(shard_staging.glob("*.jsonl")):
                    with path.open("r", encoding="utf-8") as source_handle, (staging / "resource_monitor.jsonl").open("a", encoding="utf-8") as target_handle:
                        for line in source_handle:
                            payload = json.loads(line)
                            payload["source_file"] = source_path.name
                            target_handle.write(json.dumps(payload, ensure_ascii=False, sort_keys=True) + "\n")
                    path.unlink()
                for path in shard_staging.iterdir():
                    if path.name != "resource_monitor.jsonl" and not path.name.startswith("part-"):
                        path.unlink()
                shard_staging.rmdir()
                completed_sources.add(source_index)
                if len(completed_sources) % 10 == 0 or len(completed_sources) == len(source_files):
                    print(json.dumps({"event": "overlay_shard_progress", "source_files_completed": len(completed_sources),
                                      "source_files_total": len(source_files), "source_tasks_completed": task_index + 1,
                                      "source_tasks_total": len(source_tasks), "rows_written": rows_written,
                                      "expected_rows": expected_rows}, ensure_ascii=False), flush=True)
        else:
            for source_path in files:
                parquet = pq.ParquetFile(source_path)
                available = set(parquet.schema_arrow.names)
                columns = [name for name in OVERLAY_SOURCE_COLUMNS if name in available]
                for batch in parquet.iter_batches(
                    batch_size=batch_size, columns=columns, use_threads=False,
                    row_groups=[source_row_group] if source_row_group is not None else None,
                ):
                    _check_memory_limit()
                    if batch.nbytes > MAX_BATCH_BYTES:
                        raise RuntimeError(f"overlay输入批次超过内存上限：{batch.nbytes}>{MAX_BATCH_BYTES}，请减小batch-size")
                    check_resources("overlay_batch", additional_bytes=batch.nbytes * 4)
                    output_rows = []
                    output_rows_bytes = 0
                    for row in batch.to_pylist():
                        if not row.get("is_current") or not row.get("valid_for_text_analysis"):
                            continue
                        raw_text = "\n".join(str(row.get(name) or "") for name in TEXT_COLUMNS)
                        masked_row, _ = redact_record({name: row.get(name) for name in TEXT_COLUMNS})
                        output_row = {name: row.get(name) for name in OVERLAY_COLUMNS}
                        for name in TEXT_COLUMNS:
                            output_row[f"{name}_masked"] = masked_row.get(f"{name}_masked", "")
                        masked_values = {name: output_row[f"{name}_masked"] for name in TEXT_COLUMNS}
                        output_row.update({
                            "privacy_version": rules_version(),
                            "classification_input_hash": classification_input_hash(row, masked_values),
                            "source_content_hash": row.get("content_hash"),
                            "privacy_status": "deterministic_masked_pending_case_review",
                        })
                        output_rows.append(output_row)
                        output_rows_bytes += sum(len(value.encode("utf-8")) for value in _string_values(output_row))
                        if output_rows_bytes > MAX_BATCH_BYTES:
                            raise RuntimeError("overlay输出批次超过内存上限，请减小batch-size")
                        check_resources("overlay_row_expansion", additional_bytes=output_rows_bytes * 4, detailed=False, check_disks=False)
                        serialised = "\n".join(_string_values(output_row))
                        raw_findings = _independent_findings(raw_text)
                        residual: Counter[str] = Counter(
                            category for category, value in raw_findings if value in serialised
                        )
                        audit["records_with_residual_high_confidence_pii"] += bool(residual)
                        audit["records_with_repeated_name_residual"] += any(
                            category == "name" and value in serialised and raw_text.count(value) > serialised.count(value)
                            for category, value in raw_findings
                        )
                        if residual:
                            persisted_values = {value for _, value in _persisted_column_findings(output_row)}
                            persisted_texts = [str(output_row.get(name) or "") for name in PERSISTED_TEXT_COLUMNS]
                            non_text_texts = [
                                str(value) for name, value in output_row.items()
                                if name not in PERSISTED_TEXT_COLUMNS and isinstance(value, str)
                            ]
                            record_classes: set[str] = set()
                            for _, value in raw_findings:
                                if value not in serialised:
                                    continue
                                cls = _join_residual_class(value, persisted_values, persisted_texts, non_text_texts)
                                audit[f"join_residual_values_{cls}"] += 1
                                record_classes.add(cls)
                            for cls in record_classes:
                                audit[f"join_residual_records_{cls}"] += 1
                        residual_categories.update(residual)
                    if output_rows:
                        table = pa.Table.from_pylist(output_rows, schema=schema)
                        check_resources("overlay_write", additional_bytes=table.nbytes * 2)
                        relative = f"part-{part_index:05d}.parquet"
                        destination = staging / relative
                        pq.write_table(table, destination, compression="zstd")
                        output_files.append({
                            "path": relative, "rows": table.num_rows, "bytes": destination.stat().st_size,
                            "sha256": _sha256_file(destination),
                        })
                        rows_written += table.num_rows
                        part_index += 1
                        audit["batches_written"] += 1
                        del table
                        if audit["batches_written"] % 100 == 0:
                            print(json.dumps({"event": "overlay_progress", "rows_written": rows_written, "batches_written": audit["batches_written"], "expected_rows": expected_rows}, ensure_ascii=False), flush=True)
                    audit["source_rows_scanned"] += batch.num_rows
                    del batch, output_rows
                    gc.collect()
                parquet.close()
        if resume_staging is not None:
            audit, residual_categories = _replay_overlay_source_audit(source_tasks, batch_size, check_resources)
            audit["batches_written"] = len(output_files)
        if rows_written != expected_rows:
            raise RuntimeError(f"overlay行数不一致：预期{expected_rows}，实际{rows_written}")
        # Re-read persisted masked fields for a full independent leak scan.
        for record in ([] if config.get("isolate_overlay_source_files") and resume_staging is None else output_files):
            parquet = pq.ParquetFile(staging / record["path"])
            for batch in parquet.iter_batches(
                batch_size=batch_size, columns=["title_masked", "content_masked", "reply_masked", "ctype_raw"], use_threads=False,
            ):
                _check_memory_limit()
                check_resources("overlay_persisted_scan")
                for row in batch.to_pylist():
                    findings = _persisted_column_findings(row)
                    audit["persisted_records_with_independent_pii_signals"] += bool(findings)
                    for category, _ in findings:
                        audit[f"persisted_signal_{category}"] += 1
                audit["persisted_rows_scanned"] += batch.num_rows
                if audit["persisted_rows_scanned"] % 200_000 < batch.num_rows:
                    print(json.dumps({"event": "overlay_persisted_scan_progress", "rows_scanned": audit["persisted_rows_scanned"], "expected_rows": expected_rows}, ensure_ascii=False), flush=True)
            parquet.close()
        if not finalize:
            return {
                "status": "SHARD_BUILT_PENDING_PARENT_VERIFICATION", "rows_written": rows_written,
                "expected_rows": expected_rows, "files": output_files, "output_path": str(staging),
                "leak_scan": {**dict(sorted(audit.items())), "residual_by_category": dict(sorted(residual_categories.items()))},
                "resources": {"peak_working_set_bytes": _peak_working_set_bytes(), "batch_size": batch_size,
                              "monitor_log": "resource_monitor.jsonl"},
            }
        if deadline is not None:
            finalization_reserve = int(config.get("finalization_reserve_seconds", 1800))
            if (deadline - datetime.now(timezone.utc)).total_seconds() < finalization_reserve:
                raise RuntimeError("insufficient_finalization_reserve_before_key_reconciliation")
        check_resources("overlay_finalization_start")
        key_reconciliation = _reconcile_overlay_keys(
            existing_input, staging, staging,
            check_resources=lambda phase: check_resources(phase, check_disks=True),
        )
        if not key_reconciliation["all_zero"]:
            raise RuntimeError("overlay key reconciliation非零：missing/extra/content_hash_mismatch，拒绝发布")
        check_resources("overlay_finalization_after_key_reconciliation")
        gc.collect()
        current_pointer_after = current_pointer_path.read_text(encoding="utf-8").strip()
        if current_pointer_after != current_pointer_before:
            raise RuntimeError("CURRENT指针在overlay构建期间发生变化，拒绝验收")
        verification = {
            "schema_ok": tuple(schema.names) == OVERLAY_COLUMNS,
            "rows_ok": rows_written == expected_rows,
            "message_id_set_ok": key_reconciliation["missing"] == 0 and key_reconciliation["extra"] == 0,
            "content_hash_set_ok": key_reconciliation["content_hash_mismatch"] == 0,
            "persisted_per_column_zero": audit["persisted_records_with_independent_pii_signals"] == 0,
            "join_residual_single_column_detected_zero": audit["join_residual_values_single_column_detected"] == 0,
            "leak_scan_ok": _overlay_leak_scan_ok(audit),
            "current_pointer_unchanged": current_pointer_after == current_pointer_before,
        }
        verification["verified"] = all(verification.values())
        check_resources("overlay_before_publish")
        current_pointer_after = current_pointer_path.read_text(encoding="utf-8").strip()
        if current_pointer_after != current_pointer_before:
            raise RuntimeError("CURRENT指针在overlay最终发布前发生变化，拒绝验收")
        verification["current_pointer_unchanged"] = current_pointer_after == current_pointer_before
        verification["verified"] = all(verification.values())
        result = {
            "status": "BUILT_NOT_PUBLISHED",
            "handoff_status": "BUILT_VERIFIED" if verification["verified"] else "BLOCKED",
            "created_at_utc": datetime.now(timezone.utc).isoformat(),
            "source": manifest, "source_manifest_sha256": manifest["manifest_sha256"], "privacy_version": rules_version(),
            "source_filter": "is_current AND valid_for_text_analysis",
            "schema_columns": list(OVERLAY_COLUMNS), "rows_written": rows_written,
            "expected_rows": expected_rows, "files": output_files,
            "key_reconciliation": key_reconciliation,
            "verification": verification,
            "resources": {"start_window": window, "execution_window": config, "batch_size": batch_size, "workers": 1,
                          "use_threads": False, "peak_working_set_bytes": _peak_working_set_bytes(),
                          "memory_limit_bytes": 1024**3, "monitor_log": "resource_monitor.jsonl"},
            "leak_scan": {
                **dict(sorted(audit.items())),
                "residual_by_category": dict(sorted(residual_categories.items())),
                "raw_values_logged": False,
                "leak_scan_contract": (
                    "per_column_persisted_detection; join-concatenation residuals are recorded "
                    "in join_residual_* diagnostics and do not decide acceptance"
                ),
            },
            "current_pointer_changed": False,
            "publication_status": "NOT_PUBLISHED" if verification["verified"] else "REVIEW_REQUIRED",
        }
        (staging / "manifest.json").write_text(json.dumps(result, ensure_ascii=False, indent=2), encoding="utf-8")
        if not verification["verified"]:
            raise RuntimeError("overlay verification未通过，保留staging供诊断，拒绝占位正式目录")
        staging.replace(output_dir)
        return result
    except Exception:
        # Leave staging intact for diagnosis; never rename a partial overlay.
        raise


def main() -> None:
    parser = argparse.ArgumentParser(description="Gate 4 controlled privacy review")
    parser.add_argument("--overlay", action="store_true", help="build separate RC1 classification overlay")
    parser.add_argument("--overlay-output", type=Path, default=DEFAULT_PUBLIC / "rc1_classification_overlay")
    parser.add_argument("--batch-size", type=int, default=2_000, help="overlay rows per batch (1-10000)")
    parser.add_argument("--allow-outside-start-window", action="store_true", help="diagnostic only; not for full run")
    parser.add_argument("--execution-window", type=Path, help="JSON run_id/deadline/resource limits")
    parser.add_argument("--overlay-resume-staging", type=Path, help="resume a partial national overlay from an authenticated checkpoint")
    parser.add_argument("--copy-overlay-checkpoint", type=Path, help="atomically copy an authenticated checkpoint into the resume staging directory")
    parser.add_argument("--authorize-overlay-resume", action="store_true", help="record a separate resume authorization bound to the window and semantic audit")
    parser.add_argument("--semantic-audit", type=Path, help="OVERLAY_SEMANTIC_REPLAY_AUDIT.json required to authorize resume")
    parser.add_argument("--authorized-by", help="who authorized the overlay resume window")
    parser.add_argument("--overlay-child", action="store_true", help=argparse.SUPPRESS)
    parser.add_argument("--overlay-source", type=Path, help=argparse.SUPPRESS)
    parser.add_argument("--overlay-source-row-group", type=int, default=-1, help=argparse.SUPPRESS)
    parser.add_argument("--overlay-child-window", help=argparse.SUPPRESS)
    args = parser.parse_args()
    execution_window = (
        json.loads(args.execution_window.read_text(encoding="utf-8")) if args.execution_window
        else json.loads(args.overlay_child_window) if args.overlay_child else None
    )
    if args.overlay_child:
        if args.overlay_source is None or args.overlay_output is None or args.overlay_child_window is None:
            raise ValueError("overlay child requires source, output and execution window")
        child_window = dict(execution_window or {})
        child_window["isolate_overlay_source_files"] = False
        result = _build_classification_overlay_locked(
            output_dir=args.overlay_output, batch_size=args.batch_size,
            require_start_window=True, execution_window=child_window,
            source_paths=[args.overlay_source], finalize=False,
            source_row_group=args.overlay_source_row_group if args.overlay_source_row_group >= 0 else None,
        )
        print(json.dumps(result, ensure_ascii=False))
        return
    if args.copy_overlay_checkpoint is not None or args.authorize_overlay_resume:
        if args.overlay_resume_staging is None:
            raise ValueError("checkpoint复制与resume授权必须指定--overlay-resume-staging")
        outcome: dict[str, Any] = {}
        if args.copy_overlay_checkpoint is not None:
            outcome["checkpoint_copy"] = copy_overlay_checkpoint_for_resume(
                args.copy_overlay_checkpoint, args.overlay_resume_staging)
        if args.authorize_overlay_resume:
            outcome["authorization"] = authorize_overlay_resume(
                staging=args.overlay_resume_staging, execution_window=execution_window,
                semantic_audit=args.semantic_audit, authorized_by=args.authorized_by)
        print(json.dumps(outcome, ensure_ascii=False, indent=2))
        return
    if args.overlay:
        result = build_classification_overlay(
            output_dir=args.overlay_output, batch_size=args.batch_size,
            require_start_window=not args.allow_outside_start_window, execution_window=execution_window,
            resume_staging=args.overlay_resume_staging,
        )
        print(json.dumps({
            "status": result["status"], "rows": result["rows_written"],
            "files": len(result["files"]), "leak_scan": result["leak_scan"],
            "peak_working_set_bytes": result["resources"]["peak_working_set_bytes"],
        }, ensure_ascii=False))
        return
    metrics = run_review()
    print(json.dumps({
        "selected_rows": metrics["sampling"]["selected_rows"],
        "strata_counts": metrics["sampling"]["strata_counts"],
        "residual_records": metrics["privacy"]["records_with_residual_high_confidence_pii"],
        "metadata_leak_records": metrics["privacy"]["records_with_metadata_leakage"],
        "possible_overmask_records": metrics["privacy"]["records_possible_overmask_review"],
        "synthetic_failed": metrics["synthetic_regression"]["failed"],
    }, ensure_ascii=False))


if __name__ == "__main__":
    main()
