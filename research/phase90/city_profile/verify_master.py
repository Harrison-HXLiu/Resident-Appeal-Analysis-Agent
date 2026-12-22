"""Pure verification rules for the 289-city six-dimension master table.

Positive + negative unit tests live in repo/tests/test_phase9_verify_master.py.
Returns three-state status (READY / FAIL) with named checks and failure samples;
never silently drops or imputes values.
"""
from __future__ import annotations

import math
import re
from typing import Any

GROUP_COLS = (
    "city_size_group_4", "economic_group", "income_group",
    "industry_structure_group", "population_structure_group", "region_official",
)
GROUP_FOR_VALUE = (
    ("city_size_pop_wan", "city_size_group_4"),
    ("gdp_per_capita_yuan", "economic_group"),
    ("urban_income_yuan", "income_group"),
    ("second_industry_share", "industry_structure_group"),
    ("population_m_pct", "population_structure_group"),
)
VALUE_YEAR_PAIRS = (
    ("city_size_pop_wan", "city_size_caliber"),
    ("gdp_per_capita_yuan", "gdp_per_capita_year"),
    ("urban_income_yuan", "urban_income_year"),
    ("first_industry_value_yi", "industry_value_year"),
    ("second_industry_value_yi", "industry_value_year"),
    ("third_industry_value_yi", "industry_value_year"),
    ("first_industry_share", "industry_share_year"),
    ("second_industry_share", "industry_share_year"),
    ("third_industry_share", "industry_share_year"),
    ("permanent_pop_wan", "permanent_pop_year"),
    ("registered_pop_wan", "registered_pop_year"),
    ("pop_struct_perm_wan", "pop_struct_year"),
)
FORBIDDEN = (
    "SFT dev", "AI trial", "research_candidate", "PENDING_MANUAL", "受控内部访问",
    "研究候选系统", "技术标识", "Phase 8", "v3_r17", "v3_r16", "SAME_SOURCE",
    "甲方尚未批准", "未达甲方", "模拟数据", "模拟研究样稿",
)
SIZE_SEVEN_TO_FOUR = {
    "超大城市": "超大及特大城市",
    "特大城市": "超大及特大城市",
    "Ⅰ型大城市": "大城市",
    "I型大城市": "大城市",
    "Ⅱ型大城市": "大城市",
    "II型大城市": "大城市",
    "中等城市": "中等城市",
    "Ⅰ型小城市": "小城市",
    "I型小城市": "小城市",
    "Ⅱ型小城市": "小城市",
    "II型小城市": "小城市",
}


def to_f(v: Any) -> float | None:
    if v is None or isinstance(v, bool):
        return None
    s = str(v).strip()
    if not s or s.upper() in ("NAN", "NONE", "NULL", "UNKNOWN"):
        return None
    try:
        f = float(s.replace(",", ""))
    except ValueError:
        return None
    return f if math.isfinite(f) else None


def s_clean(v: Any) -> str:
    if v is None:
        return ""
    s = str(v).strip()
    return "" if s.upper() in ("NAN", "NONE", "NULL", "UNKNOWN") else s


def size_group_expected(pop: float | None) -> str:
    if pop is None:
        return ""
    if pop >= 500.0:
        return "超大及特大城市"
    if pop >= 100.0:
        return "大城市"
    if pop >= 50.0:
        return "中等城市"
    return "小城市"


def verify_master_rows(rows: list[dict], *, expected_cities: int = 289) -> dict[str, Any]:
    checks: list[dict[str, Any]] = []

    def add_check(cid: str, ok: bool, detail: str, failures: list | None = None):
        checks.append({
            "check_id": cid, "pass": bool(ok), "detail": detail,
            "failure_count": len(failures or []), "failure_samples": (failures or [])[:8],
        })

    cids = [s_clean(r.get("reporting_city_id")) for r in rows]
    add_check("city_count_and_unique_ids",
              len(rows) == expected_cities and len(set(cids)) == expected_cities and all(re.fullmatch(r"\d{6}", c) for c in cids),
              f"期望{expected_cities}个唯一6位城市代码，实际{len(rows)}行/去重{len(set(cids))}")

    # Region counts & province consistency
    reg_counts: dict[str, int] = {}
    for r in rows:
        rg = s_clean(r.get("region_official"))
        reg_counts[rg] = reg_counts.get(rg, 0) + 1
    add_check("region_official_valid_nbs_four",
              set(reg_counts.keys()) == {"东部", "中部", "西部", "东北"} and sum(reg_counts.values()) == len(rows),
              f"四大区域分布={reg_counts}")

    # Size group & 7->4 consistency
    size_bad, size_7_bad = [], []
    for r in rows:
        p = to_f(r.get("city_size_pop_wan"))
        g4 = s_clean(r.get("city_size_group_4"))
        exp = size_group_expected(p)
        if g4 != exp:
            size_bad.append({"cid": r.get("reporting_city_id"), "pop": p, "got": g4, "exp": exp})
        g7 = s_clean(r.get("city_size_group_2022"))
        if p is not None and g7 and g7 in SIZE_SEVEN_TO_FOUR and SIZE_SEVEN_TO_FOUR[g7] != g4:
            size_7_bad.append({"cid": r.get("reporting_city_id"), "g7": g7, "g4": g4})
    add_check("city_size_group4_thresholds", not size_bad, "规模四档与城区规模口径人口阈值完全一致", size_bad)
    add_check("city_size_4_vs_7_consistency", not size_7_bad, "规模四档与七档映射合并结果一致（在七档已给出城市上）", size_7_bad)

    # Group/value correspondence
    gv_bad = []
    for r in rows:
        for vcol, gcol in GROUP_FOR_VALUE:
            has_v = to_f(r.get(vcol)) is not None
            has_g = bool(s_clean(r.get(gcol)))
            if has_v != has_g:
                gv_bad.append({"cid": r.get("reporting_city_id"), "value_col": vcol, "group_col": gcol, "has_v": has_v, "has_g": has_g})
    add_check("group_present_iff_value_present", not gv_bad, "各维度分组非空当且仅当对应口径指标非缺失（缺失不插补、不强分组）", gv_bad)

    # Value/year pairing
    vy_bad = []
    for r in rows:
        for vcol, ycol in VALUE_YEAR_PAIRS:
            if to_f(r.get(vcol)) is not None and not s_clean(r.get(ycol)):
                vy_bad.append({"cid": r.get("reporting_city_id"), "value_col": vcol, "missing_year_col": ycol})
    add_check("nonnull_values_have_year_or_caliber", not vy_bad, "所有非空指标值均带统计年份（规模列带口径标注）", vy_bad)

    # GDP basis
    basis_bad = []
    for r in rows:
        if to_f(r.get("gdp_per_capita_yuan")) is not None:
            b = s_clean(r.get("gdp_per_capita_basis"))
            if b not in ("official_published", "derived_same_year_official", "derived_official_published_basis"):
                basis_bad.append({"cid": r.get("reporting_city_id"), "basis": b})
    add_check("gdp_per_capita_basis_explicit", not basis_bad, "人均GDP非空行均明确标注官方公布或同年官方值计算", basis_bad)

    # Industry triple & shares
    sh_sum_bad, iv_close_bad = [], []
    for r in rows:
        f, s, t = to_f(r.get("first_industry_share")), to_f(r.get("second_industry_share")), to_f(r.get("third_industry_share"))
        if None not in (f, s, t):
            if not (98.0 <= f + s + t <= 102.0):
                sh_sum_bad.append({"cid": r.get("reporting_city_id"), "sum": round(f + s + t, 4)})
        a, b, c = to_f(r.get("first_industry_value_yi")), to_f(r.get("second_industry_value_yi")), to_f(r.get("third_industry_value_yi"))
        present = [x is not None for x in (a, b, c)]
        if any(present) and not all(present):
            iv_close_bad.append({"cid": r.get("reporting_city_id"), "issue": "incomplete_value_triple"})
        elif all(present) and not (0 <= a <= b * 50 and a + b + c > 10):
            iv_close_bad.append({"cid": r.get("reporting_city_id"), "issue": "implausible_value_triple"})
    add_check("industry_share_sum_98_102", not sh_sum_bad, "三次产业占比三元组求和均在[98,102]区间", sh_sum_bad)
    add_check("industry_value_triple_complete_only", not iv_close_bad, "产业增加值绝对值只保存完整三元组（不保存孤立单产数值）", iv_close_bad)

    # M arithmetic & strict same-year pairing
    m_bad = []
    for r in rows:
        m = to_f(r.get("population_m_pct"))
        pm, pr, py = to_f(r.get("pop_struct_perm_wan")), to_f(r.get("pop_struct_reg_wan")), s_clean(r.get("pop_struct_year"))
        if m is not None:
            if pm is None or pr is None or pr <= 0 or not py:
                m_bad.append({"cid": r.get("reporting_city_id"), "issue": "M_without_paired_inputs"})
            elif abs(m - (pm - pr) / pr * 100.0) > 1e-6:
                m_bad.append({"cid": r.get("reporting_city_id"), "issue": "M_formula_mismatch", "m": m})
        elif pm is not None or pr is not None:
            m_bad.append({"cid": r.get("reporting_city_id"), "issue": "partial_paired_inputs_without_M"})
    add_check("population_m_same_year_paired_formula", not m_bad, "人口M全部满足同年配对输入且算术误差<1e-6", m_bad)

    # Resource city labels
    res_bad = []
    for r in rows:
        rc = s_clean(r.get("resource_city_2013"))
        rl = s_clean(r.get("resource_city_label"))
        if rc not in ("YES", "NOT_IN_2013_LIST") or (rl == "是") != (rc == "YES"):
            res_bad.append({"cid": r.get("reporting_city_id"), "rc": rc, "rl": rl})
    add_check("resource_city_2013_flags_consistent", not res_bad, "2013资源型名单标识与中文标签一致（独立重叠属性）", res_bad)

    # Forbidden strings in text/group columns
    forbi_hits = []
    text_cols = GROUP_COLS + ("city_name", "province", "city_size_caliber", "resource_city_type_2013", "industry_group_phase82")
    for r in rows:
        for c in text_cols:
            v = s_clean(r.get(c))
            for w in FORBIDDEN:
                if w in v:
                    forbi_hits.append({"cid": r.get("reporting_city_id"), "col": c, "word": w})
    add_check("no_forbidden_strings_in_master", not forbi_hits, "主表分组与口径文本无契约禁用词", forbi_hits)

    failed = [c["check_id"] for c in checks if not c["pass"]]
    return {
        "status": "READY" if not failed else "FAIL",
        "checks_total": len(checks), "checks_passed": len(checks) - len(failed),
        "failed_checks": failed, "checks": checks,
    }
