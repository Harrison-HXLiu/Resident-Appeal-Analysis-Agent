"""Shared six-dimension city grouping rules (pure Python stdlib only).

Single source of truth for assigning group columns on the city master table.
Imported by the master CSV builder, offline report builder and tests so that
API, master CSV and report never drift.

Active industry rule is ``p82_nonresource_q25_q75``: the 25%/75% linear-interpolation
quantiles of second-industry share among non-resource cities (2013 list) are used as
cutpoints and applied to all cities with a valid second-industry share; resource-city
membership remains an independent overlapping attribute. The sample-only 40%/60%
thresholds are never used.
"""
from __future__ import annotations

import math
from typing import Any, Iterable

RULES_VERSION = "city-grouping-v1"
RULES_MODE_DEFAULT = "p82_nonresource_q25_q75"
RULES_MODE_TERCILE_INDUSTRY = "tercile_second_share"

MASTER_SCHEMA_COLUMNS = [
    "reporting_city_id", "city_name", "province", "region_official",
    "city_size_pop_wan", "city_size_caliber", "city_size_group_4",
    "gdp_per_capita_yuan", "gdp_per_capita_year", "gdp_per_capita_basis", "economic_group",
    "urban_income_yuan", "urban_income_year", "income_group",
    "first_industry_value_yi", "second_industry_value_yi", "third_industry_value_yi", "industry_value_year",
    "first_industry_share", "second_industry_share", "third_industry_share",
    "industry_share_year", "industry_share_basis", "industry_structure_group",
    "permanent_pop_wan", "permanent_pop_year", "registered_pop_wan", "registered_pop_year",
    "population_m_pct", "pop_struct_perm_wan", "pop_struct_reg_wan", "pop_struct_year", "population_structure_group",
    "resource_city_2013", "resource_city_label", "resource_city_type_2013",
]

TIE_RULE = "并列值按同一数值比较切点，绝不跨组拆分"
QUANTILE_METHOD = (
    "线性插值分位数 Q(p)：对升序排列的有效数值序列 v（长度 n），取位置 pos=(n-1)*p，"
    "Q(p)=v[floor(pos)]+(pos-floor(pos))*(v[ceil(pos)]-v[floor(pos)])"
)

SIZE_GROUPS = ("超大及特大城市", "大城市", "中等城市", "小城市")
ECONOMIC_GROUPS = ("高经济发展水平", "中经济发展水平", "低经济发展水平")
INCOME_GROUPS = ("高收入水平城市", "中收入水平城市", "低收入水平城市")
INDUSTRY_GROUPS = ("生产制造型", "服务业主导型", "综合型")
POPULATION_GROUPS = ("人口集聚型", "人口基本平衡型", "人口外流型")
REGION_GROUPS = ("东部", "中部", "西部", "东北")

SIZE_SEVEN_TO_FOUR = {
    "超大城市": "超大及特大城市",
    "特大城市": "超大及特大城市",
    "Ⅰ型大城市": "大城市",
    "II型大城市": "大城市",
    "Ⅱ型大城市": "大城市",
    "中等城市": "中等城市",
    "Ⅰ型小城市": "小城市",
    "I型小城市": "小城市",
    "Ⅱ型小城市": "小城市",
    "II型小城市": "小城市",
}


def to_float(value: Any) -> float | None:
    """Convert a master-CSV cell to a finite float or None (never imputes)."""
    if value is None:
        return None
    if isinstance(value, bool):
        return None
    if isinstance(value, (int, float)):
        f = float(value)
        return f if math.isfinite(f) else None
    s = str(value).strip()
    if s == "" or s.upper() in {"NONE", "NULL", "NAN", "UNKNOWN", "NA", "N/A", "-"}:
        return None
    try:
        f = float(s.replace(",", ""))
    except (TypeError, ValueError):
        return None
    return f if math.isfinite(f) else None


def clean_year(value: Any) -> str:
    if value is None:
        return ""
    s = str(value).strip()
    if not s:
        return ""
    f = to_float(s)
    if f is not None and f.is_integer() and 1900 <= f <= 2100:
        return str(int(f))
    return s[:4] if len(s) >= 4 and s[:4].isdigit() else s


def linear_quantile(values: Iterable[float], q: float) -> float | None:
    s = sorted(float(v) for v in values if v is not None and math.isfinite(float(v)))
    if not s:
        return None
    if len(s) == 1:
        return float(s[0])
    pos = q * (len(s) - 1)
    lo = int(math.floor(pos))
    hi = int(math.ceil(pos))
    if lo == hi:
        return float(s[lo])
    return float(s[lo] + (pos - lo) * (s[hi] - s[lo]))


def tercile_cutpoints(values: Iterable[float]) -> tuple[float | None, float | None]:
    vals = [float(v) for v in values if v is not None and math.isfinite(float(v))]
    return linear_quantile(vals, 1.0 / 3.0), linear_quantile(vals, 2.0 / 3.0)


def city_size_group4_from_pop(pop_wan: float | None) -> str:
    if pop_wan is None:
        return ""
    if pop_wan >= 500.0:
        return "超大及特大城市"
    if pop_wan >= 100.0:
        return "大城市"
    if pop_wan >= 50.0:
        return "中等城市"
    return "小城市"


def assign_tercile_low_mid_high(v: float, cut1: float, cut2: float, low_label: str, mid_label: str, high_label: str) -> str:
    if v <= cut1:
        return low_label
    if v <= cut2:
        return mid_label
    return high_label


def _count_groups(rows: list[dict], col: str, order: Iterable[str]) -> dict[str, int]:
    out = {g: 0 for g in order}
    for r in rows:
        g = str(r.get(col) or "")
        if g in out:
            out[g] += 1
    return out


def compute_population_m_pct(row: dict) -> float | None:
    """Compute paired same-year M=(perm-reg)/reg*100, or fall back to valid population_m_pct."""
    perm = to_float(row.get("pop_struct_perm_wan"))
    reg = to_float(row.get("pop_struct_reg_wan"))
    yr = clean_year(row.get("pop_struct_year"))
    if perm is not None and reg is not None and reg > 0 and yr:
        return (perm - reg) / reg * 100.0
    return to_float(row.get("population_m_pct"))


def compute_industry_cutpoints(rows: list[dict], rules_mode: str = RULES_MODE_DEFAULT) -> dict[str, Any]:
    if rules_mode == RULES_MODE_TERCILE_INDUSTRY:
        vals = [to_float(r.get("second_industry_share")) for r in rows]
        vals = [v for v in vals if v is not None]
        c1, c2 = tercile_cutpoints(vals)
        return {"rules_mode": rules_mode, "cut1": c1, "cut2": c2, "base_sample": "全部具有第二产业占比的非缺失城市", "n_base": len(vals)}
    sec_nonres = [
        to_float(r.get("second_industry_share"))
        for r in rows
        if str(r.get("resource_city_2013") or "").strip() != "YES"
    ]
    sec_nonres = [v for v in sec_nonres if v is not None]
    q25 = linear_quantile(sec_nonres, 0.25)
    q75 = linear_quantile(sec_nonres, 0.75)
    return {
        "rules_mode": rules_mode,
        "q25": q25,
        "q75": q75,
        "base_sample": "未列入2013资源型城市名单（resource_city_2013 != YES）且具有第二产业占比的城市",
        "n_base": len(sec_nonres),
    }


def assign_groups_for_cities(
    rows: list[dict],
    rules_mode: str = RULES_MODE_DEFAULT,
) -> tuple[list[dict], dict]:
    """Assign all group columns on copies of ``rows`` and return (rows, metadata).

    Group columns written (empty string when input metric missing, never imputed):
    - ``city_size_group_4``
    - ``economic_group``
    - ``income_group``
    - ``industry_structure_group``
    - ``population_structure_group`` (and numeric ``population_m_pct``)
    ``region_official`` is preserved (verified separately against NBS mapping).
    """
    prepared = [dict(r) for r in rows]
    for r in prepared:
        r["reporting_city_id"] = str(r.get("reporting_city_id", "")).strip()
        m = compute_population_m_pct(r)
        r["population_m_pct"] = m

    eco_vals = [v for v in (to_float(r.get("gdp_per_capita_yuan")) for r in prepared) if v is not None]
    inc_vals = [v for v in (to_float(r.get("urban_income_yuan")) for r in prepared) if v is not None]
    eco_c1, eco_c2 = tercile_cutpoints(eco_vals)
    inc_c1, inc_c2 = tercile_cutpoints(inc_vals)
    ind_cp = compute_industry_cutpoints(prepared, rules_mode=rules_mode)

    for r in prepared:
        size_v = to_float(r.get("city_size_pop_wan"))
        r["city_size_group_4"] = city_size_group4_from_pop(size_v)

        eco_v = to_float(r.get("gdp_per_capita_yuan"))
        if eco_v is not None and eco_c1 is not None and eco_c2 is not None:
            r["economic_group"] = assign_tercile_low_mid_high(
                eco_v, eco_c1, eco_c2, "低经济发展水平", "中经济发展水平", "高经济发展水平"
            )
        else:
            r["economic_group"] = ""

        inc_v = to_float(r.get("urban_income_yuan"))
        if inc_v is not None and inc_c1 is not None and inc_c2 is not None:
            r["income_group"] = assign_tercile_low_mid_high(
                inc_v, inc_c1, inc_c2, "低收入水平城市", "中收入水平城市", "高收入水平城市"
            )
        else:
            r["income_group"] = ""

        sec_v = to_float(r.get("second_industry_share"))
        if sec_v is None:
            r["industry_structure_group"] = ""
        elif rules_mode == RULES_MODE_TERCILE_INDUSTRY:
            r["industry_structure_group"] = assign_tercile_low_mid_high(
                sec_v, float(ind_cp["cut1"]), float(ind_cp["cut2"]), "服务业主导型", "综合型", "生产制造型"
            )
        else:
            q25, q75 = float(ind_cp["q25"]), float(ind_cp["q75"])
            if sec_v >= q75:
                r["industry_structure_group"] = "生产制造型"
            elif sec_v <= q25:
                r["industry_structure_group"] = "服务业主导型"
            else:
                r["industry_structure_group"] = "综合型"

        m = r["population_m_pct"]
        if m is None:
            r["population_structure_group"] = ""
        elif m > 10.0:
            r["population_structure_group"] = "人口集聚型"
        elif m < -10.0:
            r["population_structure_group"] = "人口外流型"
        else:
            r["population_structure_group"] = "人口基本平衡型"

    # Alternative industry rule summary (for disclosure only; never overwrites active columns)
    alt_ind = compute_industry_cutpoints(prepared, rules_mode=RULES_MODE_TERCILE_INDUSTRY)
    alt_counts = {g: 0 for g in INDUSTRY_GROUPS}
    for r in prepared:
        sec_v = to_float(r.get("second_industry_share"))
        if sec_v is not None and alt_ind["cut1"] is not None:
            lbl = assign_tercile_low_mid_high(
                sec_v, float(alt_ind["cut1"]), float(alt_ind["cut2"]), "服务业主导型", "综合型", "生产制造型"
            )
            alt_counts[lbl] += 1

    metadata = {
        "rules_version": RULES_VERSION,
        "rules_mode": rules_mode,
        "tie_rule": TIE_RULE,
        "quantile_method": QUANTILE_METHOD,
        "cutpoints": {
            "city_size": {
                "boundaries_wan": [50.0, 100.0, 500.0],
                "rules_text": "城区规模代理人口<50万小城市；[50,100)万中等城市；[100,500)万大城市；>=500万超大及特大城市",
            },
            "economic": {"cut1": eco_c1, "cut2": eco_c2, "n_values": len(eco_vals), "unit": "元/人"},
            "income": {"cut1": inc_c1, "cut2": inc_c2, "n_values": len(inc_vals), "unit": "元"},
            "industry": {**ind_cp, "unit": "%"},
            "population": {"lower_pct": -10.0, "upper_pct": 10.0, "unit": "%"},
        },
        "group_counts": {
            "city_size": _count_groups(prepared, "city_size_group_4", SIZE_GROUPS),
            "economic": _count_groups(prepared, "economic_group", ECONOMIC_GROUPS),
            "income": _count_groups(prepared, "income_group", INCOME_GROUPS),
            "industry": _count_groups(prepared, "industry_structure_group", INDUSTRY_GROUPS),
            "population": _count_groups(prepared, "population_structure_group", POPULATION_GROUPS),
        },
        "rule_alternatives_summary": {
            "industry_active_rule": rules_mode,
            "industry_alternative_tercile": {
                "cut1": alt_ind["cut1"],
                "cut2": alt_ind["cut2"],
                "group_counts": alt_counts,
                "note": "对照口径（全样本二产占比三分位）仅用于敏感性说明，不替代当前主口径分组",
            },
            "not_used_sample_thresholds_note": "不采用40%/60%或第三产业60%的演示性阈值，正式报告统一使用项目执行的q25/q75分组规则",
        },
    }
    return prepared, metadata


def build_master_rows_from_v94_dicts(v94_rows: list[dict]) -> tuple[list[dict], dict]:
    """Map legacy V94 rows onto MASTER_SCHEMA_COLUMNS for pre-V1 testing/reuse.

    Strict calibers:
    - income uses urban_income_yuan only (never all_income or rural);
    - city size uses urban_resident_pop_2022_proxy (MOHURD 2022 urban+temporary proxy);
    - gdp_per_capita_yuan uses published value, else derived_same_year_official from
      same-year gdp_yi and permanent_pop_wan (basis explicitly marked);
    - population M pairs permanent/registered population ONLY when years match and
      registered > 0 (pop_struct_* fields populated only for same-year pairs).
    """
    mapped: list[dict] = []
    for r in v94_rows:
        size_pop = to_float(r.get("urban_resident_pop_2022_proxy"))
        gdp_pc = to_float(r.get("gdp_per_capita_yuan"))
        gdp_pc_year = clean_year(r.get("gdp_per_capita_yuan_year"))
        gdp_basis = "official_published" if gdp_pc is not None else ""
        if gdp_pc is None:
            gdp_yi = to_float(r.get("gdp_yi"))
            pop_w = to_float(r.get("permanent_pop_wan"))
            gy, py = clean_year(r.get("gdp_yi_year")), clean_year(r.get("permanent_pop_wan_year"))
            if gdp_yi is not None and pop_w and py and gy and gy == py:
                gdp_pc = gdp_yi / pop_w * 10000.0
                gdp_pc_year = gy
                gdp_basis = "derived_same_year_official"

        perm = to_float(r.get("permanent_pop_wan"))
        reg = to_float(r.get("registered_pop_wan"))
        py, ry = clean_year(r.get("permanent_pop_wan_year")), clean_year(r.get("registered_pop_wan_year"))
        paired_ok = perm is not None and reg is not None and reg > 0 and bool(py) and py == ry

        is_f = clean_year(r.get("first_industry_share_year"))
        is_s = clean_year(r.get("second_industry_share_year"))
        is_t = clean_year(r.get("third_industry_share_year"))
        ind_year = is_s or is_f or is_t
        shares_same_year = bool(is_f and is_s and is_t and is_f == is_s == is_t)
        gdp_yi_ind = to_float(r.get("gdp_yi"))
        gy_ind = clean_year(r.get("gdp_yi_year"))
        values_ok = gdp_yi_ind is not None and gy_ind and gy_ind == ind_year and shares_same_year

        f_sh = to_float(r.get("first_industry_share"))
        s_sh = to_float(r.get("second_industry_share"))
        t_sh = to_float(r.get("third_industry_share"))
        res = str(r.get("resource_city_2013") or "NOT_IN_2013_LIST").strip() or "NOT_IN_2013_LIST"

        mapped.append({
            "reporting_city_id": str(r.get("reporting_city_id") or "").strip().zfill(6),
            "city_name": str(r.get("city_name") or r.get("city_key") or "").strip(),
            "province": str(r.get("province") or "").strip(),
            "region_official": str(r.get("region_official") or "").strip(),
            "city_size_pop_wan": size_pop,
            "city_size_caliber": str(r.get("city_size_caliber") or "PROXY: 城区人口+城区暂住人口（2022住建部年鉴）").strip(),
            "gdp_per_capita_yuan": gdp_pc,
            "gdp_per_capita_year": gdp_pc_year,
            "gdp_per_capita_basis": gdp_basis,
            "urban_income_yuan": to_float(r.get("urban_income_yuan")),
            "urban_income_year": clean_year(r.get("urban_income_yuan_year")),
            "first_industry_value_yi": (gdp_yi_ind * f_sh / 100.0) if (values_ok and f_sh is not None) else None,
            "second_industry_value_yi": (gdp_yi_ind * s_sh / 100.0) if (values_ok and s_sh is not None) else None,
            "third_industry_value_yi": (gdp_yi_ind * t_sh / 100.0) if (values_ok and t_sh is not None) else None,
            "industry_value_year": ind_year if values_ok else "",
            "first_industry_share": f_sh,
            "second_industry_share": s_sh,
            "third_industry_share": t_sh,
            "industry_share_year": ind_year,
            "industry_share_basis": "official_statistical_bulletin_share",
            "permanent_pop_wan": perm,
            "permanent_pop_year": py,
            "registered_pop_wan": reg,
            "registered_pop_year": ry,
            "population_m_pct": ((perm - reg) / reg * 100.0) if paired_ok else None,
            "pop_struct_perm_wan": perm if paired_ok else None,
            "pop_struct_reg_wan": reg if paired_ok else None,
            "pop_struct_year": py if paired_ok else "",
            "resource_city_2013": res,
            "resource_city_label": "是（列入2013资源型城市名单）" if res == "YES" else "否（未列入2013年名单）",
            "resource_city_type_2013": str(r.get("resource_city_type_2013") or "").strip(),
        })
    annotated, meta = assign_groups_for_cities(mapped)
    out = []
    for r in annotated:
        out.append({col: r.get(col) for col in MASTER_SCHEMA_COLUMNS})
    return out, meta
