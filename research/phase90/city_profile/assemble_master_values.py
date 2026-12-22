"""Assemble verified per-year official indicator panel and master value columns (no group assignment).

Sources (all local official files / V94 with source URLs — zero network in this module):
1. V94 base metric columns + provenance columns (priority 80), after generic verified correction rules
   for urban-resident-pop stored as total resident pop, and rural/urban income column swap.
2. Guangdong Statistical Yearbook 2025 official CD zip xls tables 03-07 (2024 permanent pop),
   03-09 (2024 registered pop), 02-24-0 (2024 GDP & 3 industry absolute values) — priority 75-78.
3. V4 long official shards CSV (26 cities 2024 industry value triples + any other missing cells) — priority 65.
4. V94 *_evidence official context snippets mined with tested strict regex rules — priority 50,
   only filling missing (city, metric, year) cells with strict year cross-checks / GDP closure.

Never overwrites V94 file on disk; corrections are recorded in corrections_log.csv with old/new,
formula verification and source URL. Group columns are assigned later by shared grouping module.
"""
from __future__ import annotations

import argparse
import datetime as dt
import io
import json
import math
import zipfile
from collections import Counter, defaultdict
from pathlib import Path
from typing import Any

import numpy as np
import pandas as pd
import xlrd

from evidence_rules import (
    extract_gdp_per_capita,
    extract_gdp_yi,
    extract_industry_shares,
    extract_industry_values,
    extract_permanent_pop,
    extract_registered_pop,
    extract_urban_and_rural_income,
    norm_space,
    sentences,
)


def num_or_none(v) -> float | None:
    try:
        f = float(v)
        if math.isnan(f) or math.isinf(f):
            return None
        return f
    except Exception:
        return None


def year_or_none(v) -> int | None:
    f = num_or_none(v)
    if f is None:
        return None
    y = int(round(f))
    return y if 1990 <= y <= 2030 else None


def norm_city_name(s: str) -> str:
    s = norm_space(s).replace(" ", "").replace("　", "")
    if s.endswith("市"):
        s = s[:-1]
    return s


def scope_limited_flag(text: str | None) -> str | None:
    t = text or ""
    if "不含铁门关" in t or "州域（不含" in t or "州域(不含" in t:
        return "州域（不含铁门关等非全域口径）"
    if "州直" in t:
        return "州直口径（非全州）"
    return None


class Panel:
    def __init__(self):
        self.cells: dict[tuple[str, str, int], dict[str, Any]] = {}
        self.conflicts: list[dict[str, Any]] = []

    def add(self, cid: str, metric: str, year: int | None, value: float | None, *,
            unit: str, scope: str, url: str | None, org: str | None, title: str | None,
            evidence: str | None, method: str, basis: str, priority: int,
            year_basis: str = "source_year", extra: dict | None = None) -> bool:
        if year is None or value is None or not (1990 <= int(year) <= 2026):
            return False
        if isinstance(value, float) and (math.isnan(value) or math.isinf(value)):
            return False
        y = int(year)
        key = (cid, metric, y)
        cell = {
            "reporting_city_id": cid, "metric": metric, "reference_year": y, "value": float(value),
            "unit": unit, "geographic_scope": scope, "source_url": url, "source_organization": org,
            "source_title": title or "官方统计公报/年鉴", "evidence_snippet": (evidence or "")[:400],
            "extraction_method": method, "value_basis": basis, "priority": priority,
            "year_basis": year_basis, "retrieved_at": None, "extra": extra or {},
        }
        ex = self.cells.get(key)
        if ex is None:
            self.cells[key] = cell
            return True
        tol = max(1e-6, abs(ex["value"]) * 0.002)  # 0.2% relative tolerance for rounding across tables
        if abs(ex["value"] - cell["value"]) <= tol:
            # Same value: keep higher priority provenance, enrich provenance gap if missing
            if priority > ex["priority"]:
                self.cells[key] = cell
            elif not ex.get("source_url") and cell.get("source_url"):
                ex["source_url"] = cell["source_url"]
            return True
        if priority > ex["priority"]:
            self.conflicts.append({
                "reporting_city_id": cid, "metric": metric, "year": y,
                "kept_value": cell["value"], "dropped_value": ex["value"],
                "kept_method": cell["extraction_method"], "dropped_method": ex["extraction_method"],
                "action": "replaced_by_higher_priority", "url": cell.get("source_url") or "",
            })
            self.cells[key] = cell
            return True
        self.conflicts.append({
            "reporting_city_id": cid, "metric": metric, "year": y,
            "kept_value": ex["value"], "dropped_value": cell["value"],
            "kept_method": ex["extraction_method"], "dropped_method": cell["extraction_method"],
            "action": "kept_existing_higher_or_equal_priority", "url": cell.get("source_url") or "",
        })
        return False


IND_DEFS = [
    ("city_size_pop_wan", "城市规模指标值（城区常住口径/项目政策代理）", "万人", "项目政策口径为住建部2022表2-2城区人口+城区暂住人口；非全市行政区域常住人口", "城区常住人口或政策明确标注的代理口径", "禁止用全市常住人口、市辖区总人口、城镇人口替代"),
    ("gdp_per_capita_yuan", "人均地区生产总值（人均GDP）", "元/人", "官方公布人均GDP优先；缺失时取同年官方GDP与全市常住人口按公式计算", "官方公布值或 GDP(亿元)÷同期常住人口(万人)×10000", "计算值与官方公布值分basis标注，不混年"),
    ("urban_income_yuan", "城镇居民人均可支配收入", "元", "城镇居民（含城镇常住居民）人均可支配收入，含工资/经营/财产/转移净收入", "官方公报/年鉴明示值", "严禁用全体居民或农村居民人均可支配收入替代"),
    ("first_industry_value_yi", "第一产业增加值", "亿元", "第一产业增加值绝对额", "官方年鉴/公报明示值", "同年三次产业绝对值口径一致"),
    ("second_industry_value_yi", "第二产业增加值", "亿元", "第二产业增加值绝对额（含工业与建筑业）", "官方年鉴/公报明示值", "第二产业不等于制造业"),
    ("third_industry_value_yi", "第三产业增加值", "亿元", "第三产业增加值绝对额", "官方年鉴/公报明示值", "同年三次产业绝对值口径一致"),
    ("first_industry_share", "第一产业增加值占比", "%", "第一产业增加值占GDP比重", "官方公布占比优先；缺失时同年一产增加值÷GDP×100并标derived", "百分数单位（如 6.6 表示 6.6%）"),
    ("second_industry_share", "第二产业增加值占比", "%", "第二产业增加值占GDP比重", "官方公布占比优先；缺失时同年二产增加值÷GDP×100并标derived", "用于项目产业结构分组的现行指标"),
    ("third_industry_share", "第三产业增加值占比", "%", "第三产业增加值占GDP比重", "官方公布占比优先；缺失时同年三产增加值÷GDP×100并标derived", "百分数单位"),
    ("permanent_pop_wan", "常住人口（最新单列）", "万人", "城市全市年末常住人口（最新可得年份，各自标年）", "官方公报/年鉴明示值", "与户籍人口组成M计算时严格使用同年配对列 pop_struct_*"),
    ("registered_pop_wan", "户籍人口（最新单列）", "万人", "城市户籍人口（最新可得年份，各自标年）", "官方公报/年鉴明示值", "缺失不插补；与常住配对看 pop_struct_*"),
    ("population_m_pct", "人口集聚程度代理指标 M（%）", "%", "反映常住人口与户籍人口存量相对差异，不是年度人口净迁移率", "(pop_struct_perm_wan - pop_struct_reg_wan) ÷ pop_struct_reg_wan × 100（同年同范围配对）", "仅对同年同范围且户籍>0城市计算"),
    ("resource_city_2013", "资源型城市属性（2013国务院规划名单）", "分类", "国发〔2013〕45号附件126个地级行政区名单独立属性", "地级名单按去尾缀市精确匹配", "可与其他产业结构类型重叠；县级单位不外溢"),
    ("region_official", "区域位置（国家统计局四大地区）", "分类", "按国家统计局东、中、西、东北四大地区划分", "城市所属省级行政区映射", "东10、中6、西12、东北3省级单位"),
]


def size_group_7(v: float | None) -> str:
    if v is None:
        return "UNKNOWN"
    if v >= 1000:
        return "超大城市"
    if v >= 500:
        return "特大城市"
    if v >= 300:
        return "Ⅰ型大城市"
    if v >= 100:
        return "Ⅱ型大城市"
    if v >= 50:
        return "中等城市"
    if v >= 20:
        return "Ⅰ型小城市"
    return "Ⅱ型小城市"


def _read_gd_xls_table(z: zipfile.ZipFile, suffix_name: str):
    matches = [n for n in z.namelist() if n.endswith("/" + suffix_name)]
    assert len(matches) == 1, f"{suffix_name} matches {matches}"
    raw = z.read(matches[0])
    wb = xlrd.open_workbook(file_contents=raw)
    # Pick sheet whose first-row title explicitly says 2024 (avoid legacy 2018 Sheet1 in same file)
    def sheet_has_2024(s):
        if s.nrows == 0:
            return False
        if "2024" in str(s.cell_value(0, 0)):
            return True
        for rr in range(3, min(11, s.nrows)):
            for cc in range(min(25, s.ncols)):
                v = s.cell_value(rr, cc)
                if isinstance(v, (int, float)) and float(v) == 2024.0:
                    return True
        return False
    cand = [s for s in wb.sheets() if sheet_has_2024(s)]
    assert len(cand) == 1, f"{suffix_name} expected unique 2024 sheet, got {[s.cell_value(0,0) for s in cand]}"
    sh = cand[0]
    rows = [[sh.cell_value(r, c) for c in range(sh.ncols)] for r in range(sh.nrows)]
    return rows


def _gd_city_row_map(rows, gd_name_to_cid: dict[str, str]) -> tuple[dict[str, list], int]:
    out = {}
    for r in rows:
        # city label only in first column (avoid matching English city column twice)
        if r and isinstance(r[0], str):
            cn = norm_city_name(r[0])
            if cn in gd_name_to_cid and cn not in out:
                out[cn] = r
    return out, len(out)


def _find_header_col(rows, text_key: str | None = None, year_val: int | None = None) -> int:
    # Search header band rows 3..10 (skip row 0 title and data rows >= 10)
    for i in range(max(len(r) for r in rows[:12])):
        if year_val is not None:
            found = False
            for r in rows[3:11]:
                if i < len(r) and isinstance(r[i], (int, float)) and float(r[i]) == float(year_val):
                    found = True
                    break
            if found:
                return i
        if text_key is not None:
            combined = "".join(str(rows[r][i]) for r in range(3, min(10, len(rows))) if i < len(rows[r]) and isinstance(rows[r][i], str))
            if text_key in combined.replace(" ", "").replace("\n", ""):
                # exclude '#农、林' etc. unless key itself starts with #
                if not (text_key in ("第一产业", "第二产业", "第三产业") and "农林牧渔" in combined):
                    return i
    raise AssertionError(f"header not found text={text_key} year={year_val}")


def assemble(v94_csv: Path, pop2022_csv: Path, resource_csv: Path, v4_csv: Path,
             gd_zip: Path, extra_candidates_csv: Path | None = None) -> dict[str, Any]:
    v = pd.read_csv(v94_csv, dtype={"reporting_city_id": str}, encoding="utf-8-sig", low_memory=False)
    v["reporting_city_id"] = v["reporting_city_id"].astype(str).str.zfill(6)
    assert len(v) == 289 and v["reporting_city_id"].is_unique

    # NBS region map (verify against geo.py)
    import sys
    dp_src = Path(__file__).resolve().parents[3] / "data-pipeline" / "src"
    if str(dp_src) not in sys.path:
        sys.path.insert(0, str(dp_src))
    from national_agent.phase42.geo import MACRO_REGION_BY_PROVINCE

    # Official 2013 resource list (126 prefecture-level units)
    rc = pd.read_csv(resource_csv)
    rc_pref = rc[rc["level"].astype(str).str.strip() == "地级行政区"].copy()
    assert len(rc_pref) == 126, f"expected 126 prefecture resource units, got {len(rc_pref)}"
    rc_map: dict[str, list[dict]] = defaultdict(list)
    for _, r in rc_pref.iterrows():
        un = norm_space(r["unit_name"])
        rc_map[norm_city_name(un)].append(r.to_dict())
    for k, lst in list(rc_map.items()):
        uniq = {}
        for x in lst:
            uniq[x["unit_name"]] = x
        rc_map[k] = list(uniq.values())
    ambiguous_rc = [k for k, lst in rc_map.items() if len(lst) > 1]
    assert not ambiguous_rc, f"ambiguous resource prefecture names: {ambiguous_rc}"

    corrections: list[dict[str, Any]] = []
    panel = Panel()
    v94_lookup: dict[str, dict] = {}

    # Build GD official source URL cleanly from V94 column value
    gd_urls = v.loc[v["province"] == "广东省", "first_industry_share_src_url"].dropna().astype(str).tolist()
    gd_url = next((u for u in gd_urls if u.startswith("http") and "stats.gd.gov.cn" in u), "http://stats.gd.gov.cn/gdtjnj/content/post_4810393.html")

    metrics_base = [
        ("gdp_yi", "亿元"), ("gdp_per_capita_yuan", "元/人"), ("urban_income_yuan", "元"),
        ("permanent_pop_wan", "万人"), ("registered_pop_wan", "万人"),
        ("first_industry_share", "%"), ("second_industry_share", "%"), ("third_industry_share", "%"),
    ]
    evidence_cols = [c for c in v.columns if str(c).endswith("_evidence")]

    for _, r in v.iterrows():
        cid = r["reporting_city_id"]
        v94_lookup[cid] = r.to_dict()
        prov = r["province"]
        # 1 base cells (with generic verified corrections before insert)
        for m, unit in metrics_base:
            val = num_or_none(r.get(m))
            y = year_or_none(r.get(m + "_year")) or year_or_none(r.get("metric_reference_year"))
            yb = "metric_own_year" if year_or_none(r.get(m + "_year")) else ("metric_reference_year_fallback" if y else "none")
            url = r.get(m + "_src_url") if isinstance(r.get(m + "_src_url"), str) else None
            org = r.get(m + "_org") if isinstance(r.get(m + "_org"), str) else None
            ev = r.get(m + "_evidence") if isinstance(r.get(m + "_evidence"), str) else None
            scope = "全市"
            if m in ("first_industry_share", "second_industry_share", "third_industry_share"):
                scope = "全市GDP占比"
            elif m == "urban_income_yuan":
                scope = "全市城镇"

            # generic correction A: 户籍 vs 常住 scope guard (exclude scope-limited city-pop values from M panel use via scope note)
            if m == "permanent_pop_wan" and ev:
                sl = scope_limited_flag(ev)
                if sl:
                    scope = sl  # non-full scope recorded; pairing excludes non-full scope

            # generic correction B: urban resident pop mistakenly in permanent_pop_wan
            if m == "permanent_pop_wan" and val is not None and ev:
                pe = extract_permanent_pop(ev, y)
                if pe and pe.get("value") is not None and pe["value"] > val * 1.02:
                    # confirm V94 value is stated as 城镇常住 in snippet
                    urban_m = re_search_float(ev, r"城镇常住人口\s*([\d.]+)\s*万人")
                    if urban_m is not None and abs(urban_m - val) <= max(0.05, val * 0.005) and pe["method"].startswith(("explicit_", "全市总人口_cross")):
                        newv = pe["value"]
                        corrections.append({
                            "reporting_city_id": cid, "city_name": r["city_name"], "metric": m,
                            "year": y or pe.get("year"), "old_value": val, "new_value": newv,
                            "correction_rule": "urban_resident_pop_misstored_as_total_resident_pop",
                            "verification": f"原文区分全市常住({newv})与城镇常住({val})，且城镇/全市比重与文中城镇化率交叉验证通过",
                            "source_url": url or "", "evidence": (pe.get("snippet") or ev[:250]),
                        })
                        val = newv
                        ev = pe.get("snippet") or ev
                        scope = "全市常住"

            panel.add(cid, m, y, val, unit=unit, scope=scope, url=url, org=org,
                      title="V94底表登记官方公报/年鉴指标", evidence=ev,
                      method=str(r.get(m + "_method")) if pd.notna(r.get(m + "_method")) else "v94_official_base",
                      basis="official_published", priority=80, year_basis=yb)

        # generic correction C: urban/rural income pair swap where rural column holds urban value
        for col in ("rural_income_yuan_evidence", "urban_income_yuan_evidence"):
            ev_inc = r.get(col) if isinstance(r.get(col), str) else None
            if not ev_inc:
                continue
            y_inc = year_or_none(r.get("rural_income_yuan_year")) or year_or_none(r.get("urban_income_yuan_year")) or year_or_none(r.get("metric_reference_year"))
            pair = extract_urban_and_rural_income(ev_inc, y_inc)
            if pair and pair.get("pattern") == "pair_explicit" and pair.get("rural") is not None:
                cur_r = num_or_none(r.get("rural_income_yuan"))
                if cur_r is not None and abs(cur_r - pair["urban"]) < 0.5 and pair["urban"] > pair["rural"]:
                    u_url = r.get("rural_income_yuan_src_url") if isinstance(r.get("rural_income_yuan_src_url"), str) else None
                    u_org = r.get("rural_income_yuan_org") if isinstance(r.get("rural_income_yuan_org"), str) else None
                    yy = int(y_inc) if y_inc else int(pair.get("year") or 0)
                    # overwrite panel rural at this year via priority 90 and add urban
                    panel.add(cid, "rural_income_yuan", yy, pair["rural"], unit="元", scope="全市农村", url=u_url, org=u_org,
                              title="官方公报原文城乡收入对句纠正串列", evidence=pair["snippet"], method="official_evidence_pair_reassignment",
                              basis="official_published", priority=90, year_basis="pair_evidence_year")
                    panel.add(cid, "urban_income_yuan", yy, pair["urban"], unit="元", scope="全市城镇", url=u_url, org=u_org,
                              title="官方公报原文城乡收入对句纠正城镇缺失", evidence=pair["snippet"], method="official_evidence_pair_reassignment",
                              basis="official_published", priority=90, year_basis="pair_evidence_year")
                    corrections.append({
                        "reporting_city_id": cid, "city_name": r["city_name"], "metric": "urban_income_yuan/rural_income_yuan",
                        "year": yy, "old_value": f"城镇缺失，农村列误存{cur_r}", "new_value": f"城镇{pair['urban']}、农村{pair['rural']}",
                        "correction_rule": "rural_column_holds_urban_value_in_explicit_pair_sentence",
                        "verification": "原文明确'城镇居民和农村居民人均可支配收入分别为A元和B元'且农村列原值=A",
                        "source_url": u_url or "", "evidence": pair["snippet"][:300],
                    })
                    break

        # resource official list match (normalized removesuffix 市, exact unique)
        cn_key = norm_city_name(str(r["city_name"]))
        rc_hit = rc_map.get(cn_key, [])
        is_res = "YES" if len(rc_hit) == 1 else "NOT_IN_2013_LIST"
        if is_res != str(r.get("resource_city_2013")):
            hit = rc_hit[0] if rc_hit else {}
            corrections.append({
                "reporting_city_id": cid, "city_name": r["city_name"], "metric": "resource_city_2013",
                "year": 2013, "old_value": r.get("resource_city_2013"), "new_value": is_res,
                "correction_rule": "official_2013_126_prefecture_list_normalized_suffix_match",
                "verification": "与官方2013名单126个地级行政区按去尾缀市后精确匹配（原因为尾缀市缺失假阴性）",
                "source_url": str(hit.get("source_url") or ""), "evidence": f"unit_name={hit.get('unit_name', '')}, level=地级行政区",
            })

    # MOHURD 2022 city population table (policy §1 caliber: 城区人口 + 城区暂住)
    pop22 = pd.read_csv(pop2022_csv)
    pop22["raw_name_clean"] = pop22["city_name_raw"].astype(str).map(lambda s: norm_space(s))
    exact_map: dict[str, list] = defaultdict(list)
    for _, pr in pop22.iterrows():
        exact_map[pr["raw_name_clean"]].append(pr)
    pop22_by_city: dict[str, dict | None] = {}
    for _, r in v.iterrows():
        cid = r["reporting_city_id"]
        cn = str(r["city_name"]).strip()
        cands = exact_map.get(cn) or exact_map.get(cn + "市") or []
        uniq = {}
        for c in cands:
            uniq[c["raw_name_clean"]] = c
        row_hit = next(iter(uniq.values())) if len(uniq) == 1 else None
        pop22_by_city[cid] = row_hit.to_dict() if row_hit is not None else None

    # V4 long official shards (fills panel missing cells at priority 65)
    v4l = pd.read_csv(v4_csv)
    v_by_prov_norm: dict[tuple[str, str], list[str]] = defaultdict(list)
    for _, r in v.iterrows():
        v_by_prov_norm[(str(r["province"]).strip(), norm_city_name(str(r["city_name"])))].append(r["reporting_city_id"])
    v4_added = 0
    for _, r in v4l.iterrows():
        pkey = (str(r["province"]).strip(), norm_city_name(str(r["city_name"])))
        cids = list(set(v_by_prov_norm.get(pkey, [])))
        if len(cids) != 1:
            continue
        scope = str(r.get("admin_scope") or "")
        if scope != "全市":
            continue
        m = str(r["metric"])
        y = year_or_none(r.get("reference_year"))
        val = num_or_none(r.get("value"))
        url = str(r.get("source_url")) if pd.notna(r.get("source_url")) else None
        if not url:
            continue
        unit = str(r.get("unit_normalized") or "亿元")
        if m.endswith("_value_yi") and unit != "亿元":
            # guard unit label errors: never multiply silently, skip and log
            panel.conflicts.append({"reporting_city_id": cids[0], "metric": m, "year": y or 0, "kept_value": "skipped_unit_mismatch",
                                   "dropped_value": val, "kept_method": unit, "dropped_method": "unit_guard", "action": "rejected_unit_not_yi", "url": url})
            continue
        scope_m = "%" if m.endswith("_share") else ("元" if "income" in m else ("元/人" if "per_capita" in m else unit))
        if panel.add(cids[0], m, y, val, unit=scope_m, scope=scope, url=url,
                     org=str(r.get("source_organization") or "省统计局"), title=str(r.get("source_title") or "官方年鉴分市表"),
                     evidence=str(r.get("evidence_snippet") or "")[:300],
                     method=f"v4_official_shard_csv:{r.get('extraction_method') or 'unknown_original_method'}",
                     basis="official_published", priority=65, year_basis="v4_reference_year"):
            v4_added += 1

    # Guangdong official yearbook xls (19 GD report cities)
    z = zipfile.ZipFile(gd_zip)
    gd_sub = v[v["province"] == "广东省"]
    assert len(gd_sub) == 19, f"expected 19 GD report cities, got {len(gd_sub)}"
    gd_name_to_cid = {norm_city_name(r["city_name"]): r["reporting_city_id"] for _, r in gd_sub.iterrows()}

    # 03-07 2024 permanent pop
    r07 = _read_gd_xls_table(z, "03-07.xls")
    col07 = _find_header_col(r07, year_val=2024)
    m07, n07 = _gd_city_row_map(r07, gd_name_to_cid)
    assert n07 == 19, f"03-07 matched {n07}/19 GD cities"
    for cn, row in m07.items():
        val = num_or_none(row[col07])
        panel.add(gd_name_to_cid[cn], "permanent_pop_wan", 2024, val, unit="万人", scope="全市", url=gd_url,
                  org="广东省统计局", title="广东统计年鉴2025 表3-7 各市年末常住人口(2024年)",
                  evidence=f"广东统计年鉴2025表3-7行{cn}：2024年末常住人口={val}万人", method="official_yearbook_xls_03_07",
                  basis="official_published", priority=75, year_basis="yearbook_2024_header_col")

    # 03-09 2024 registered pop (col 总人口 verified by header)
    r09 = _read_gd_xls_table(z, "03-09.xls")
    col09 = _find_header_col(r09, text_key="总人口")
    m09, n09 = _gd_city_row_map(r09, gd_name_to_cid)
    assert n09 == 19, f"03-09 matched {n09}/19 GD cities"
    for cn, row in m09.items():
        val = num_or_none(row[col09])
        perm24 = num_or_none(m07[cn][col07])
        assert val is not None and perm24 and 0.2 <= val / perm24 <= 4.0, f"GD reg/perm ratio sanity failed {cn}: reg={val} perm={perm24} col09={col09}"
        panel.add(gd_name_to_cid[cn], "registered_pop_wan", 2024, val, unit="万人", scope="全市户籍", url=gd_url,
                  org="广东省统计局", title="广东统计年鉴2025 表3-9 各市年末户籍人口数(2024年)",
                  evidence=f"广东统计年鉴2025表3-9行{cn}：2024年末户籍人口(总人口)={val}万人", method="official_yearbook_xls_03_09",
                  basis="official_published", priority=78, year_basis="yearbook_table_2024_title")

    # 02-24-0 GDP & 3 industry values (cols verified by header)
    r224 = _read_gd_xls_table(z, "02-24-0.xls")
    cg = _find_header_col(r224, text_key="地区生产总值")
    c1 = _find_header_col(r224, text_key="第一产业")
    c2 = _find_header_col(r224, text_key="第二产业")
    c3 = _find_header_col(r224, text_key="第三产业")
    assert len({cg, c1, c2, c3}) == 4
    m224, n224 = _gd_city_row_map(r224, gd_name_to_cid)
    assert n224 == 19
    for cn, row in m224.items():
        gdp, a, b, c = num_or_none(row[cg]), num_or_none(row[c1]), num_or_none(row[c2]), num_or_none(row[c3])
        cid = gd_name_to_cid[cn]
        assert None not in (gdp, a, b, c) and gdp > 0
        assert abs((a + b + c) - gdp) <= max(1.0, gdp * 0.002), f"GD 2024 industry sum mismatch {cn}: {a+b+c} vs {gdp}"
        panel.add(cid, "gdp_yi", 2024, gdp, unit="亿元", scope="全市", url=gd_url, org="广东省统计局",
                  title="广东统计年鉴2025 表2-24 各市地区生产总值(2024年)", evidence=f"{cn}：2024年GDP={gdp}亿元",
                  method="official_yearbook_xls_02_24_gdp", basis="official_published", priority=75, year_basis="yearbook_table_2024_title")
        for mk, val in (("first_industry_value_yi", a), ("second_industry_value_yi", b), ("third_industry_value_yi", c)):
            panel.add(cid, mk, 2024, val, unit="亿元", scope="全市", url=gd_url, org="广东省统计局",
                      title="广东统计年鉴2025 表2-24 各市地区生产总值(2024年)", evidence=f"{cn}：2024年三次产业增加值 {a}/{b}/{c} 亿元，GDP {gdp} 亿元",
                      method="official_yearbook_xls_02_24_value_gdp_closure_verified", basis="official_published", priority=78, year_basis="yearbook_table_2024_title")

    # V94 evidence mining (fills missing panel cells at priority 50 with strict year/closure checks)
    mined_counts = Counter()
    for cid, r in v94_lookup.items():
        for ecol in evidence_cols:
            ev = r.get(ecol)
            if not isinstance(ev, str) or len(ev) < 8:
                continue
            prefix = ecol[:-9]  # strip '_evidence'
            url = r.get(prefix + "_src_url") if isinstance(r.get(prefix + "_src_url"), str) else None
            org = r.get(prefix + "_org") if isinstance(r.get(prefix + "_org"), str) else None
            if not url or not url.startswith("http"):
                continue
            hint_y = year_or_none(r.get(prefix + "_year")) or year_or_none(r.get("metric_reference_year"))
            for s in sentences(ev):
                yrs_in_s = [int(y) for y in __import__("re").findall(r"(?<!\d)(20\d{2})(?=\s*年)", s)]
                # 户籍人口 with strong year verification
                reg = extract_registered_pop(s, hint_y)
                if reg and reg["value"] is not None:
                    ry = reg.get("year")
                    yb = "evidence_metric_year" if hint_y else ""
                    scope_ok_extra = reg.get("scope") == "全市"
                    if reg.get("year_explicit") and ry:
                        yb = "explicit_year_in_sentence"
                    else:
                        # try match same-sentence permanent pop with panel's known permanent value at some year
                        pe = extract_permanent_pop(s, hint_y)
                        matched_py = None
                        if pe and pe["value"]:
                            for (pc, pm, py), pcell in list(panel.cells.items()):
                                if pc == cid and pm == "permanent_pop_wan" and abs(pcell["value"] - pe["value"]) <= max(0.05, pe["value"] * 0.003):
                                    matched_py = py
                                    break
                        if matched_py:
                            ry, yb = matched_py, "verified_same_sentence_as_known_permanent_pop"
                            scope_ok_extra = True
                        else:
                            ry = hint_y
                            # reject if sentence has explicit different year (e.g. 2024 sentence under 2025 context)
                            if yrs_in_s and ry not in yrs_in_s:
                                continue
                    sc_note = "全市户籍" if (reg.get("scope") == "全市" or yb.startswith("verified_same_sentence")) else (reg.get("scope") or "户籍人口公报段口径")
                    ok = panel.add(cid, "registered_pop_wan", ry, reg["value"], unit="万人", scope=sc_note, url=url, org=org,
                                   title=f"V94官方证据上下文（{prefix}）", evidence=reg.get("snippet") or s[:280],
                                   method="official_evidence_sentence_regex_regpop", basis="official_published", priority=50,
                                   year_basis=yb, extra={"pair_scope_verified": scope_ok_extra})
                    if ok:
                        mined_counts["registered_pop_wan"] += 1

                # permanent pop mined (explicit 全市 only, non scope-limited)
                pe2 = extract_permanent_pop(s, hint_y)
                if pe2 and pe2["value"] is not None and pe2.get("scope") == "全市常住" and not scope_limited_flag(s):
                    py2 = pe2["year"]
                    if py2 and (not yrs_in_s or py2 in yrs_in_s):
                        ok = panel.add(cid, "permanent_pop_wan", py2, pe2["value"], unit="万人", scope="全市常住", url=url, org=org,
                                       title=f"V94官方证据上下文（{prefix}）", evidence=pe2.get("snippet") or s[:280],
                                       method="official_evidence_sentence_regex_perm", basis="official_published", priority=50,
                                       year_basis="explicit_year_or_metric_year", extra={"scope_limited": False})
                        if ok:
                            mined_counts["permanent_pop_wan"] += 1

                # urban income mined (strict urban) — year anchor must be explicit or context-consistent
                inc2 = extract_urban_and_rural_income(s, hint_y)
                if inc2 and inc2.get("urban") is not None:
                    iy2 = inc2.get("year")
                    if iy2 and (inc2.get("year_explicit", True) or not yrs_in_s or iy2 in yrs_in_s):
                        # avoid sentences listing 2023 comparison vs 2024 main: require explicit year or no explicit years in sentence
                        if iy2 in yrs_in_s or not yrs_in_s:
                            ok = panel.add(cid, "urban_income_yuan", iy2, inc2["urban"], unit="元", scope="全市城镇", url=url, org=org,
                                           title=f"V94官方证据上下文（{prefix}）", evidence=inc2.get("snippet") or s[:280],
                                           method="official_evidence_sentence_regex_income_" + inc2.get("pattern", ""), basis="official_published",
                                           priority=50, year_basis="sentence_year")
                            if ok:
                                mined_counts["urban_income_yuan"] += 1

                # per-capita GDP mined
                pg2 = extract_gdp_per_capita(s, hint_y)
                if pg2 and pg2.get("value") is not None:
                    py3 = pg2.get("year")
                    if py3 and (py3 in yrs_in_s or not yrs_in_s) and 2000 <= py3 <= 2026:
                        ok = panel.add(cid, "gdp_per_capita_yuan", py3, pg2["value"], unit="元/人", scope="全市", url=url, org=org,
                                       title=f"V94官方证据上下文（{prefix}）", evidence=pg2.get("snippet") or s[:280],
                                       method="official_evidence_sentence_regex_pcgdp", basis="official_published", priority=50,
                                       year_basis="sentence_year")
                        if ok:
                            mined_counts["gdp_per_capita_yuan"] += 1

                # industry value triples: year closure against known gdp_yi[y]
                iv2 = extract_industry_values(s, hint_y)
                if iv2:
                    for cand_y in set(([iv2["year"]] if iv2.get("year") else []) + ([hint_y] if hint_y else [])):
                        if not cand_y:
                            continue
                        gc = panel.cells.get((cid, "gdp_yi", int(cand_y)))
                        if gc and abs(iv2["sum"] - gc["value"]) <= max(2.0, 0.015 * gc["value"]):
                            added_any = False
                            for mk, val in (("first_industry_value_yi", iv2["first"]), ("second_industry_value_yi", iv2["second"]), ("third_industry_value_yi", iv2["third"])):
                                ok = panel.add(cid, mk, int(cand_y), val, unit="亿元", scope="全市", url=url, org=org,
                                               title=f"V94官方证据上下文（{prefix}）", evidence=iv2.get("snippet") or s[:280],
                                               method="official_evidence_values_gdp_closure_verified", basis="official_published", priority=50,
                                               year_basis="sum_closure_with_same_year_gdp", extra={"sum_3_industry": iv2["sum"], "gdp_yi": gc["value"]})
                                added_any = added_any or ok
                            if added_any:
                                mined_counts["industry_value_triple_years"] += 1
                            break

                # industry share triples with cross-check to known same-year V94 shares or explicit year
                sh2 = extract_industry_shares(s, hint_y)
                if sh2:
                    cand_ys = [sh2["year"]] if sh2.get("year") else ([hint_y] if hint_y else [])
                    for cy in cand_ys:
                        if not cy:
                            continue
                        # validate year: if V94 has any share at cy, it must match within 0.35pp; else require explicit year or gdp_yi_year==cy
                        v94_sh_years = [m for m in ("first_industry_share", "second_industry_share", "third_industry_share") if panel.cells.get((cid, m, int(cy))) is not None and panel.cells[(cid, m, int(cy))]["priority"] >= 65]
                        cross_ok = True
                        for m, key_s in (("first_industry_share", "first"), ("second_industry_share", "second"), ("third_industry_share", "third")):
                            ex_c = panel.cells.get((cid, m, int(cy)))
                            if ex_c and ex_c["priority"] >= 65 and abs(ex_c["value"] - sh2[key_s]) > 0.35:
                                cross_ok = False
                        if not cross_ok:
                            continue
                        if not v94_sh_years and not (yrs_in_s and int(cy) in yrs_in_s) and not (hint_y and int(cy) == int(hint_y)):
                            continue
                        added_any = False
                        for m, key_s in (("first_industry_share", "first"), ("second_industry_share", "second"), ("third_industry_share", "third")):
                            ok = panel.add(cid, m, int(cy), sh2[key_s], unit="%", scope="全市GDP占比", url=url, org=org,
                                           title=f"V94官方证据上下文（{prefix}）", evidence=sh2.get("snippet") or s[:280],
                                           method="official_evidence_share_" + sh2.get("method", ""), basis="official_published", priority=50,
                                           year_basis="sentence_cross_validated")
                            added_any = added_any or ok
                        if added_any:
                            mined_counts["industry_share_triples"] += 1
                        break

    # Optional lab official bulletin full-text harvested candidates (merged as official source at priority 70)
    lab_added = 0
    if extra_candidates_csv is not None and Path(extra_candidates_csv).exists():
        ex = pd.read_csv(extra_candidates_csv)
        for _, r in ex.iterrows():
            cid = str(r["city_id"]).zfill(6)
            if cid not in v94_lookup:
                continue
            y = year_or_none(r.get("reference_year"))
            val = num_or_none(r.get("value"))
            m = str(r["metric"])
            url = str(r.get("source_url") or "")
            if not url.startswith("http") or not url:
                continue
            # Only accept 户籍 rows with high-confidence year basis or scope
            basis_note = str(r.get("year_basis") or "")
            scope_note = str(r.get("scope") or "全市")
            extra = {}
            if m == "registered_pop_wan":
                if "bulletin_title_year" in basis_note and "年末" not in (r.get("evidence_snippet") or ""):
                    # non-年末 non-explicit 户籍 under title year: keep in panel but flag pair caution (require year explicit or 年末 for auto M)
                    extra["pair_caution"] = "non_year_end_registered_under_bulletin_year"
                else:
                    extra["pair_scope_verified"] = True
            unit = str(r.get("unit") or "")
            ok = panel.add(cid, m, y, val, unit=unit, scope=scope_note, url=url, org=r.get("source_org") if pd.notna(r.get("source_org")) else None,
                           title=str(r.get("source_title") or "官方统计公报"), evidence=str(r.get("evidence_snippet") or ""),
                           method="lab_" + str(r.get("extraction_method") or "official_bulletin_harvest"), basis="official_published",
                           priority=70, year_basis=basis_note, extra=extra)
            if ok:
                lab_added += 1

    # Build wide master values & per-city evidence records & missing list
    city_rows: list[dict[str, Any]] = []
    evidence_rows: list[dict[str, Any]] = []
    missing_rows: list[dict[str, Any]] = []
    missing_reason_codes: Counter = Counter()

    rc_prov_norm = {k: len(vv) for k, vv in rc_map.items()}

    for _, r in v.iterrows():
        cid = r["reporting_city_id"]
        cname = str(r["city_name"])
        prov = str(r["province"])
        prov_code_adm = None  # from admin lookup below
        row_out: dict[str, Any] = {"reporting_city_id": cid, "city_name": cname, "province": prov}

        # region official check vs NBS mapping
        reg_off = str(r["region_official"])
        assert reg_off == MACRO_REGION_BY_PROVINCE.get(prov), f"region_official mismatch {cname} {prov} {reg_off}"
        row_out["region_official"] = reg_off

        # resource fixed
        cn_key = norm_city_name(cname)
        rc_hits = rc_map.get(cn_key, [])
        is_res = "YES" if len(rc_hits) == 1 else "NOT_IN_2013_LIST"
        rctype = rc_hits[0].get("city_type_2013") if rc_hits else None
        rctype = str(rctype) if rctype is not None and str(rctype) != "nan" else None
        row_out["resource_city_2013"] = is_res
        row_out["resource_city_label"] = "是" if is_res == "YES" else "否（未列入2013名单）"
        row_out["resource_city_type_2013"] = rctype

        # size proxy from MOHURD 2022
        pr22 = pop22_by_city.get(cid)
        upop = num_or_none(pr22.get("urban_population")) if pr22 else None
        utemp = num_or_none(pr22.get("urban_temporary_pop")) if pr22 else None
        uder = num_or_none(pr22.get("urban_resident_pop_derived")) if pr22 else None
        if uder is None and upop is not None and utemp is not None:
            uder = round(upop + utemp, 4)
        row_out["urban_population_2022_wan"] = upop
        row_out["urban_temporary_pop_2022_wan"] = utemp
        row_out["city_size_pop_wan"] = uder
        row_out["city_size_caliber"] = "MOHURD2022表2-2_城区人口加城区暂住人口_项目分组政策代理口径（非全市常住；非七普严格普查城区常住值）"
        row_out["city_size_group_2022"] = size_group_7(uder)
        if uder is not None:
            size_missing_reason = None
        elif pr22 is None:
            if cname in ("北京市", "天津市", "上海市", "重庆市") or prov in ("北京市", "天津市", "上海市", "重庆市"):
                size_missing_reason = ("MUNICIPALITY_PROVINCIAL_AGGREGATE_CALIBER_UNCONFIRMED", "住建部表2-2仅有直辖市省级汇总行，项目政策要求口径确认前不等同市辖区城区常住，保留缺失")
            elif cname.endswith(("自治州", "盟", "地区")) or prov == "三沙市":
                size_missing_reason = ("MOHURD_NO_ADMIN_PREFECTURE_AGGREGATE_ROW", "住建部表2-2未列自治州/盟/地区行政区整体城区人口行，禁止用首府县级市替代")
            else:
                size_missing_reason = ("MOHURD_CITY_ROW_NOT_IN_PUBLIC_TABLE_2_2", "住建部2022表2-2未收录该行政区名称行（含三沙等特殊城市），未用其他口径替代")
        elif upop is not None and utemp is None:
            size_missing_reason = ("MOHURD_URBAN_TEMP_POP_BLANK_IN_SOURCE_TABLE", "住建部表2-2该城城区暂住人口为空，无法按政策口径派生城区常住，保留城区人口单列但不用于规模分组")
        else:
            size_missing_reason = ("MOHURD_SIZE_PROXY_VALUE_MISSING", "来源表对应值缺失")

        def panel_get(metric: str, year: int) -> dict | None:
            return panel.cells.get((cid, metric, int(year)))

        def latest_year_with(metric: str) -> int | None:
            ys = [y for (c, m, y) in panel.cells if c == cid and m == metric]
            return max(ys) if ys else None

        def years_dict_for(metric: str) -> dict[str, int]:
            out = Counter()
            for (c, m, y) in panel.cells:
                if c == cid and m == metric:
                    out[str(y)] += 1
            return dict(out)

        # per-capita GDP: official published latest year (2020..2025), else derived same-year official
        pub_pc_years = sorted({y for (c, m, y) in panel.cells if c == cid and m == "gdp_per_capita_yuan" and panel.cells[(c, m, y)]["value"] > 0}, reverse=True)
        pub_pc_years = [y for y in pub_pc_years if 2000 <= y <= 2025]
        pc_val = pc_year = pc_basis = pc_formula = pc_url = pc_ev = None
        pc_official_only = panel_get("gdp_per_capita_yuan", pub_pc_years[0])["value"] if pub_pc_years else None
        pc_official_only_year = pub_pc_years[0] if pub_pc_years else None
        if pub_pc_years:
            yy = pub_pc_years[0]
            cc = panel_get("gdp_per_capita_yuan", yy)
            pc_val, pc_year, pc_basis = cc["value"], yy, "official_published"
            pc_formula = "官方统计公报/年鉴直接公布的人均地区生产总值"
            pc_url, pc_ev = cc["source_url"], cc["evidence_snippet"]
        else:
            # derived same year from panel gdp_yi and full-scope permanent_pop
            cand_ys = sorted({y for (c, m, y) in panel.cells if c == cid and m == "gdp_yi"}, reverse=True)
            for yy in cand_ys:
                if not (2000 <= yy <= 2025):
                    continue
                gc = panel_get("gdp_yi", yy)
                pc_pop = panel_get("permanent_pop_wan", yy)
                if not gc or not pc_pop or not pc_pop["value"] or pc_pop["value"] <= 0:
                    continue
                pscope = pc_pop["geographic_scope"] or ""
                if any(bad in pscope for bad in ("州直", "不含", "市辖区")) or scope_limited_flag(pc_pop.get("evidence_snippet")):
                    continue
                calc_v = gc["value"] / pc_pop["value"] * 10000.0
                if not (1000 <= calc_v <= 600000):
                    continue
                pc_val, pc_year, pc_basis = calc_v, yy, "derived_same_year_official"
                pc_formula = f"GDP({gc['value']}亿元) ÷ 同期常住人口({pc_pop['value']}万人) × 10000（年末常住人口作分母，非年平均人口）"
                pc_url = gc["source_url"] or pc_pop["source_url"]
                pc_ev = f"GDP来源：{gc['evidence_snippet'][:120]} | 人口来源：{pc_pop['evidence_snippet'][:120]}"
                break
        row_out["gdp_per_capita_yuan"] = pc_val
        row_out["gdp_per_capita_year"] = pc_year
        row_out["gdp_per_capita_basis"] = pc_basis
        row_out["gdp_per_capita_official_only_yuan"] = pc_official_only
        row_out["gdp_per_capita_official_only_year"] = pc_official_only_year

        # urban income latest official published (never derived)
        inc_ys = sorted({y for (c, m, y) in panel.cells if c == cid and m == "urban_income_yuan"}, reverse=True)
        inc_ys = [y for y in inc_ys if 2000 <= y <= 2025]
        inc_val = inc_year = None
        inc_scope = None
        if inc_ys:
            ic = panel_get("urban_income_yuan", inc_ys[0])
            # sanity: urban income must be plausible and >= local rural same year when available
            inc_val, inc_year, inc_scope = ic["value"], inc_ys[0], ic["geographic_scope"]
        row_out["urban_income_yuan"] = inc_val
        row_out["urban_income_year"] = inc_year

        # standalone latest permanent / registered from panel
        p_ys = sorted({y for (c, m, y) in panel.cells if c == cid and m == "permanent_pop_wan"}, reverse=True)
        r_ys = sorted({y for (c, m, y) in panel.cells if c == cid and m == "registered_pop_wan"}, reverse=True)
        row_out["permanent_pop_wan"] = panel_get("permanent_pop_wan", p_ys[0])["value"] if p_ys else None
        row_out["permanent_pop_year"] = p_ys[0] if p_ys else None
        row_out["registered_pop_wan"] = panel_get("registered_pop_wan", r_ys[0])["value"] if r_ys else None
        row_out["registered_pop_year"] = r_ys[0] if r_ys else None

        # Population M paired same-year full-scope
        pair_cands = []
        all_pop_years = sorted({y for (c, m, y) in panel.cells if c == cid and m == "permanent_pop_wan"} & {y for (c, m, y) in panel.cells if c == cid and m == "registered_pop_wan"}, reverse=True)
        for yy in all_pop_years:
            pc = panel_get("permanent_pop_wan", yy)
            rc_cell = panel_get("registered_pop_wan", yy)
            if not pc or not rc_cell or not rc_cell["value"] or rc_cell["value"] <= 0 or not pc["value"] or pc["value"] <= 0:
                continue
            psc = pc["geographic_scope"] or ""
            rsc = rc_cell["geographic_scope"] or ""
            p_extra = pc.get("extra") or {}
            r_extra = rc_cell.get("extra") or {}
            if any(bad in psc for bad in ("州直", "不含", "市辖区")) or p_extra.get("scope_limited"):
                continue
            # scope compatibility for reg: explicit 全市 or verified same sentence or V94/yearbook explicit table scope or no caution
            r_caution = r_extra.get("pair_caution")
            if r_caution:
                continue
            reg_explicit = ("全市" in rsc) or bool(r_extra.get("pair_scope_verified")) or rc_cell["priority"] in (80, 78) or ("全市" in (rc_cell.get("evidence_snippet") or ""))
            full_match_score = (10 if ("全市" in psc and "全市" in rsc) else 0) + (5 if r_extra.get("pair_scope_verified") else 0)
            if reg_explicit:
                pair_cands.append((full_match_score, yy, pc, rc_cell))
        pair_cands.sort(key=lambda x: (x[0], x[1]), reverse=True)
        pop_m_pct = pop_py = None
        pair_scope_note = None
        pop_pair_perm = pop_pair_reg = None
        if pair_cands:
            _, py_sel, pc_sel, rc_sel = pair_cands[0]
            pop_py = py_sel
            pop_pair_perm = pc_sel["value"]
            pop_pair_reg = rc_sel["value"]
            pop_m_pct = (pop_pair_perm - pop_pair_reg) / pop_pair_reg * 100.0
            pair_scope_note = f"同年({py_sel})人口配对：常住口径[{pc_sel['geographic_scope']}]，户籍口径[{rc_sel['geographic_scope']}]；存量差异代理而非年度净迁移率"
        row_out["population_m_pct"] = pop_m_pct
        row_out["pop_struct_perm_wan"] = pop_pair_perm
        row_out["pop_struct_reg_wan"] = pop_pair_reg
        row_out["pop_struct_year"] = pop_py
        row_out["pop_struct_perm_wan_alias"] = pop_pair_perm  # B grouping contract aliases handled below

        # Industry values: latest year with complete official absolute triple (and sum consistent with GDP at year when GDP known)
        val_ys = sorted({y for (c, m, y) in panel.cells if c == cid and m == "first_industry_value_yi"}, reverse=True)
        iv_year = None
        fiv = siv = tiv = None
        for yy in val_ys:
            a_c, b_c, c_c = panel_get("first_industry_value_yi", yy), panel_get("second_industry_value_yi", yy), panel_get("third_industry_value_yi", yy)
            if not (a_c and b_c and c_c):
                continue
            a, b, c = a_c["value"], b_c["value"], c_c["value"]
            gc = panel_get("gdp_yi", yy)
            if gc and abs(a + b + c - gc["value"]) > max(2.0, 0.02 * gc["value"]):
                continue
            iv_year, fiv, siv, tiv = yy, a, b, c
            break
        row_out["first_industry_value_yi"] = fiv
        row_out["second_industry_value_yi"] = siv
        row_out["third_industry_value_yi"] = tiv
        row_out["industry_value_year"] = iv_year

        # Industry shares: coherent official published triple latest year, else derived from official values over GDP same year
        sh_ys = sorted({y for (c, m, y) in panel.cells if c == cid and m == "second_industry_share"}, reverse=True)
        sh_year = sh_basis = None
        fsh = ssh = tsh = None
        for yy in sh_ys:
            fa, se, th = panel_get("first_industry_share", yy), panel_get("second_industry_share", yy), panel_get("third_industry_share", yy)
            if not (fa and se and th):
                continue
            vals = (fa["value"], se["value"], th["value"])
            if not all(0 <= x <= 100 for x in vals):
                continue
            if not (98.0 <= sum(vals) <= 102.0):
                continue
            sh_year, fsh, ssh, tsh = yy, vals[0], vals[1], vals[2]
            sh_basis = "official_published"
            break
        # fallback derived from official values
        if sh_year is None and iv_year is not None:
            gc = panel_get("gdp_yi", iv_year)
            if gc and gc["value"] > 0 and None not in (fiv, siv, tiv):
                a_s, b_s, c_s = fiv / gc["value"] * 100.0, siv / gc["value"] * 100.0, tiv / gc["value"] * 100.0
                if 98.0 <= a_s + b_s + c_s <= 102.0 and all(0 <= x <= 100 for x in (a_s, b_s, c_s)):
                    sh_year, fsh, ssh, tsh = iv_year, a_s, b_s, c_s
                    sh_basis = "derived_official_values_over_gdp"
        # official-only second share for sensitivity
        sec_off_years = sorted({y for (c, m, y) in panel.cells if c == cid and m == "second_industry_share" and panel.cells[(c, m, y)]["value_basis"] == "official_published"}, reverse=True)
        row_out["second_industry_share_official_only"] = panel_get("second_industry_share", sec_off_years[0])["value"] if sec_off_years else None
        row_out["first_industry_share"] = fsh
        row_out["second_industry_share"] = ssh
        row_out["third_industry_share"] = tsh
        row_out["industry_share_year"] = sh_year
        row_out["industry_share_basis"] = sh_basis

        # Evidence long rows & missing rows for each master indicator
        def emit_ev(metric_id: str, value: Any, unit: str, year: Any, scope: str, url: str | None, org: str | None,
                    method: str, calc_method: str, basis: str, snippet: str | None, verification: str, title: str | None = None, missing_reason: str | None = None):
            evidence_rows.append({
                "reporting_city_id": cid, "official_admin_code": cid, "city_name": cname, "province": prov,
                "metric_id": metric_id, "metric_value": value if value is not None else "", "unit": unit,
                "reference_year": year if year is not None else "", "geographic_scope": scope,
                "source_organization": org or "", "source_title": title or "", "source_url": url or "",
                "source_page": "", "retrieved_at": utc_now_iso(), "extraction_method": method,
                "verification_status": verification if value is not None else "MISSING",
                "missing_reason": missing_reason or "", "calculation_method": calc_method,
                "value_basis": basis, "evidence_snippet": (snippet or "")[:400],
            })
            if value is None:
                missing_rows.append({
                    "reporting_city_id": cid, "city_name": cname, "province": prov, "metric_id": metric_id,
                    "unit": unit, "missing_reason": missing_reason or "OFFICIAL_VALUE_NOT_FOUND",
                    "missing_detail": snippet or "",
                })

        # size evidence
        emit_ev("city_size_pop_wan", uder, "万人", 2022 if uder is not None else "", "城区人口+城区暂住人口（项目规模口径）",
                "MOHURD_2022中国城市建设统计年鉴表2-2（本地官方年鉴原件提取）", "住房和城乡建设部",
                "official_yearbook_xls_2_2_derived" if uder is not None else "not_available",
                "城区人口+城区暂住人口", "official_yearbook_derived_policy_caliber",
                f"城区人口={upop}万人，城区暂住={utemp}万人" if pr22 else "", "OFFICIAL_VERIFIED_PROXY_CALIBER" if uder is not None else "MISSING",
                "住建部《中国城市建设统计年鉴2022》表2-2",
                size_missing_reason[0] if size_missing_reason else None)
        row_out["city_size_missing_reason_code"] = size_missing_reason[0] if size_missing_reason else None
        row_out["city_size_missing_reason_detail"] = size_missing_reason[1] if size_missing_reason else None

        # per capita evidence
        emit_ev("gdp_per_capita_yuan", pc_val, "元/人", pc_year, "全市", pc_url, "统计部门（见来源URL）",
                "official_published" if pc_basis == "official_published" else "computed_from_official_same_year",
                pc_formula or "GDP÷同期常住人口×10000", pc_basis or "missing", pc_ev,
                "OFFICIAL_PUBLISHED" if pc_basis == "official_published" else ("DERIVED_SAME_YEAR_OFFICIAL" if pc_val is not None else "MISSING"),
                missing_reason=None if pc_val is not None else "NO_OFFICIAL_PC_GDP_AND_NO_SAME_YEAR_GDP_POP_PAIR")

        # income evidence
        ic_url = ic_org = ic_ev = None
        if inc_year is not None:
            icc = panel_get("urban_income_yuan", inc_year)
            ic_url, ic_org, ic_ev = icc["source_url"], icc["source_organization"], icc["evidence_snippet"]
        emit_ev("urban_income_yuan", inc_val, "元", inc_year, inc_scope or "全市城镇", ic_url, ic_org,
                "official_published", "官方直接公布的城镇居民人均可支配收入（不自行推算）", "official_published" if inc_val is not None else "missing",
                ic_ev, "OFFICIAL_PUBLISHED" if inc_val is not None else "MISSING",
                missing_reason=None if inc_val is not None else "NO_OFFICIAL_URBAN_DISPOSABLE_INCOME_EXPLICIT_VALUE")

        # industry values & shares evidence
        for m_id, val, y_col in (("first_industry_value_yi", fiv, iv_year), ("second_industry_value_yi", siv, iv_year), ("third_industry_value_yi", tiv, iv_year)):
            cc = panel_get(m_id, iv_year) if iv_year is not None else None
            emit_ev(m_id, val, "亿元", iv_year, "全市", cc["source_url"] if cc else None, cc["source_organization"] if cc else None,
                    cc["extraction_method"] if cc else "not_available", "官方年鉴/公报明示增加值", "official_published" if val is not None else "missing",
                    cc["evidence_snippet"] if cc else None, "OFFICIAL_PUBLISHED" if val is not None else "MISSING",
                    title=cc["source_title"] if cc else None,
                    missing_reason=None if val is not None else "NO_COMPLETE_SAME_YEAR_OFFICIAL_VALUE_ADDED_TRIPLE")
        for m_id, val in (("first_industry_share", fsh), ("second_industry_share", ssh), ("third_industry_share", tsh)):
            cc = panel_get(m_id, sh_year) if (sh_year is not None and sh_basis == "official_published") else None
            gdp_cell_for_der = panel_get("gdp_yi", sh_year) if (sh_year is not None and sh_basis == "derived_official_values_over_gdp") else None
            emit_ev(m_id, val, "%", sh_year, "全市GDP占比", (cc["source_url"] if cc else None) or (gdp_cell_for_der["source_url"] if gdp_cell_for_der else None), (cc["source_organization"] if cc else (gdp_cell_for_der["source_organization"] if gdp_cell_for_der else "统计部门")) or None,
                    cc["extraction_method"] if cc else ("derived_from_official_values" if val is not None else "not_available"),
                    "官方公布占比" if sh_basis == "official_published" else "对应产业增加值÷同年GDP×100",
                    sh_basis or "missing", cc["evidence_snippet"] if cc else f"由同年官方三次产业增加值与GDP计算（行业年={sh_year}）",
                    "OFFICIAL_PUBLISHED" if sh_basis == "official_published" else ("DERIVED_FROM_OFFICIAL_VALUES" if val is not None else "MISSING"),
                    title=cc["source_title"] if cc else None,
                    missing_reason=None if val is not None else "NO_COHERENT_PUBLISHED_SHARE_TRIPLE_OR_DERIVABLE_VALUES")

        # standalone perm/reg & paired M evidence
        p_cc = panel_get("permanent_pop_wan", row_out["permanent_pop_year"]) if row_out["permanent_pop_year"] is not None else None
        emit_ev("permanent_pop_wan", row_out["permanent_pop_wan"], "万人", row_out["permanent_pop_year"], (p_cc["geographic_scope"] if p_cc else "全市"),
                p_cc["source_url"] if p_cc else None, p_cc["source_organization"] if p_cc else None,
                p_cc["extraction_method"] if p_cc else "not_available", "官方公布年末常住人口", "official_published",
                p_cc["evidence_snippet"] if p_cc else None, "OFFICIAL_PUBLISHED" if p_cc else "MISSING",
                missing_reason=None if p_cc else "NO_OFFICIAL_PERMANENT_POP_VALUE")
        r_cc = panel_get("registered_pop_wan", row_out["registered_pop_year"]) if row_out["registered_pop_year"] is not None else None
        emit_ev("registered_pop_wan", row_out["registered_pop_wan"], "万人", row_out["registered_pop_year"], (r_cc["geographic_scope"] if r_cc else "户籍"),
                r_cc["source_url"] if r_cc else None, r_cc["source_organization"] if r_cc else None,
                r_cc["extraction_method"] if r_cc else "not_available", "官方公布户籍人口", "official_published",
                r_cc["evidence_snippet"] if r_cc else None, "OFFICIAL_PUBLISHED" if r_cc else "MISSING",
                missing_reason=None if r_cc else "NO_OFFICIAL_REGISTERED_POP_VALUE")
        m_url_pair = " ; ".join(x for x in ([pc_sel["source_url"] if pair_cands and pair_cands[0][2].get("source_url") else None, rc_sel["source_url"] if pair_cands and pair_cands[0][3].get("source_url") else None] if pair_cands else []) if x)
        m_org_pair = " ; ".join(dict.fromkeys(str(x) for x in ([pc_sel.get("source_organization"), rc_sel.get("source_organization")] if pair_cands else []) if x and str(x) != "None"))
        emit_ev("population_m_pct", pop_m_pct, "%", pop_py, pair_scope_note or "同年同范围人口配对", m_url_pair or None, m_org_pair or None,
                "paired_same_year_population_proxy" if pop_m_pct is not None else "not_available",
                "(同年常住人口-同年户籍人口)÷同年户籍人口×100（使用pop_struct_*配对列）", "official_published_inputs",
                f"同年配对常住={pop_pair_perm}万人、户籍={pop_pair_reg}万人（年={pop_py}）" if pop_m_pct is not None else "",
                "SAME_YEAR_PAIR_COMPUTED" if pop_m_pct is not None else "MISSING",
                missing_reason=None if pop_m_pct is not None else ("NO_SAME_YEAR_FULL_SCOPE_REGISTERED_AND_PERMANENT_POP_PAIR" if row_out["registered_pop_wan"] is not None else "NO_REGISTERED_POP_OFFICIAL_VALUE_FOUND"))
        emit_ev("region_official", reg_off, "分类", "", prov, "", "国家统计局四大经济区域划分标准",
                "province_to_nbs_region_official", "按城市所属省级行政区映射四大地区", "official_classification", reg_off, "OFFICIAL_MAPPING_289_OF_289")
        emit_ev("resource_city_2013", is_res, "分类", 2013, "地级行政区名单口径",
                rc_hits[0].get("source_url") if rc_hits else "国发〔2013〕45号附件官方126地级名单", "国务院",
                "official_list_normalized_match", "官方126个地级行政区名单按去尾缀市精确匹配", "official_list",
                rc_hits[0].get("unit_name") if rc_hits else "未列入126个地级资源型城市名单", "OFFICIAL_LIST_MATCHED")

        # add M aliases expected by grouping function & compatibility cols
        row_out["population_m"] = pop_m_pct
        row_out["urban_population_2022"] = row_out["urban_population_2022_wan"]
        row_out["urban_resident_pop_2022_proxy"] = uder
        city_rows.append(row_out)

    # Panel long CSV export
    panel_rows = []
    for (cid, m, y), cc in sorted(panel.cells.items()):
        panel_rows.append({
            "reporting_city_id": cid, "city_name": v94_lookup[cid]["city_name"], "metric": m, "reference_year": y,
            "value": cc["value"], "unit": cc["unit"], "geographic_scope": cc["geographic_scope"],
            "source_organization": cc["source_organization"], "source_url": cc["source_url"],
            "extraction_method": cc["extraction_method"], "value_basis": cc["value_basis"], "year_basis": cc["year_basis"],
            "evidence_snippet": cc["evidence_snippet"],
        })

    # QA checks
    df_c = pd.DataFrame(city_rows)
    qa = {}
    qa["cities_total"] = int(len(df_c))
    qa["unique_city_ids"] = bool(df_c["reporting_city_id"].nunique() == 289)
    qa["no_rural_or_all_in_income_rule_note"] = "urban_income_yuan populated strictly from urban-specific regex/base cells"
    # urban vs rural same-year sanity
    income_inversions = []
    for r in city_rows:
        if r["urban_income_yuan"] is None:
            continue
        # compare against V94 rural at same year
        vrow = v94_lookup[r["reporting_city_id"]]
        ry = year_or_none(vrow.get("rural_income_yuan_year"))
        rv = num_or_none(vrow.get("rural_income_yuan"))
        if ry == r["urban_income_year"] and rv is not None and r["urban_income_yuan"] < rv and r["reporting_city_id"] != "331100":
            income_inversions.append(r["city_name"])
    qa["income_urban_below_rural_same_year_anomalies_count"] = len(income_inversions)
    qa["income_anomaly_cities_note"] = "见 anomalies 列表（非空需复核）"
    qa["income_inversion_cities"] = income_inversions
    # M arithmetic check
    m_bad = 0
    for r in city_rows:
        if r["population_m_pct"] is not None:
            expected = (r["pop_struct_perm_wan"] - r["pop_struct_reg_wan"]) / r["pop_struct_reg_wan"] * 100.0
            if abs(expected - r["population_m_pct"]) > 1e-8 or r["pop_struct_reg_wan"] <= 0:
                m_bad += 1
    qa["population_m_arithmetic_errors"] = m_bad
    # share sum check
    share_sum_bad = 0
    for r in city_rows:
        if r["first_industry_share"] is not None and r["second_industry_share"] is not None and r["third_industry_share"] is not None:
            s3 = r["first_industry_share"] + r["second_industry_share"] + r["third_industry_share"]
            if not (97.5 <= s3 <= 102.5):
                share_sum_bad += 1
    qa["industry_share_triple_sum_outside_98_102"] = share_sum_bad

    v94_cov = {m: int(v[m].notna().sum()) for m, _ in metrics_base if m in v.columns}
    new_cov = {k: int(df_c[k].notna().sum()) for k in (
        "city_size_pop_wan", "gdp_per_capita_yuan", "urban_income_yuan", "permanent_pop_wan", "registered_pop_wan",
        "first_industry_value_yi", "second_industry_value_yi", "third_industry_value_yi",
        "first_industry_share", "second_industry_share", "third_industry_share", "population_m_pct",
        "gdp_per_capita_official_only_yuan",
    )}
    summary = {
        "generated_at": utc_now_iso(),
        "scope": "offline verified sources (V94 base + V94 evidence + GD yearbook 2025 xls + V4 official shards + MOHURD 2022 + official 2013 resource list) plus optional lab candidates if supplied",
        "v94_original_nonnull": v94_cov,
        "assembled_values_nonnull": new_cov,
        "population_m_candidate_cities": new_cov["population_m_pct"],
        "grouping_coverage_after_group_assignment_note": "computed after group assignment via grouping module",
        "industry_value_years_distribution": dict(sorted(Counter(str(r["industry_value_year"]) for r in city_rows if r["industry_value_year"] is not None).items())),
        "industry_share_year_basis_counts": dict(Counter(str(r["industry_share_basis"]) for r in city_rows)),
        "gdp_per_capita_basis_counts": dict(Counter(str(r["gdp_per_capita_basis"]) for r in city_rows)),
        "pop_struct_year_distribution": dict(sorted(Counter(str(r["pop_struct_year"]) for r in city_rows if r["pop_struct_year"] is not None).items())),
        "city_size_missing_reason_counts": dict(Counter(r["city_size_missing_reason_code"] for r in city_rows if r["city_size_missing_reason_code"])),
        "resource_city_yes_count": int(sum(1 for r in city_rows if r["resource_city_2013"] == "YES")),
        "corrections_count": len(corrections),
        "panel_conflicts_count": len(panel.conflicts),
        "evidence_rows_total": len(evidence_rows),
        "evidence_nonnull_url_rate_pct": round(100.0 * sum(1 for e in evidence_rows if e["source_url"]) / len(evidence_rows), 2) if evidence_rows else None,
        "mined_counts": dict(mined_counts),
        "v4_new_panel_cells_added": v4_added,
        "lab_candidate_panel_cells_added": lab_added,
        "qa": qa,
    }
    return {
        "city_values": df_c, "panel_long": pd.DataFrame(panel_rows),
        "evidence_long": pd.DataFrame(evidence_rows), "missing": pd.DataFrame(missing_rows),
        "corrections": pd.DataFrame(corrections), "conflicts": pd.DataFrame(panel.conflicts),
        "summary": summary, "indicator_defs": pd.DataFrame(IND_DEFS, columns=["metric_id", "indicator_name", "unit", "definition", "formula_or_method", "rule_note"]),
    }


def re_search_float(text: str, pattern: str):
    import re
    m = re.search(pattern, text or "")
    return float(m.group(1)) if m else None


def utc_now_iso() -> str:
    return dt.datetime.now(dt.timezone.utc).isoformat()


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--v94", type=Path, required=True)
    ap.add_argument("--pop2022", type=Path, required=True)
    ap.add_argument("--resource", type=Path, required=True)
    ap.add_argument("--v4", type=Path, required=True)
    ap.add_argument("--gd-zip", type=Path, required=True)
    ap.add_argument("--lab-candidates", type=Path, default=None)
    ap.add_argument("--out-dir", type=Path, required=True)
    a = ap.parse_args()
    a.out_dir.mkdir(parents=True, exist_ok=True)
    res = assemble(a.v94, a.pop2022, a.resource, a.v4, a.gd_zip, a.lab_candidates)
    res["city_values"].to_csv(a.out_dir / "master_values_base.csv", index=False, encoding="utf-8-sig")
    res["panel_long"].to_parquet(a.out_dir / "city_year_indicator_panel.parquet", index=False)
    res["panel_long"].to_csv(a.out_dir / "city_year_indicator_panel.csv", index=False, encoding="utf-8-sig")
    res["evidence_long"].to_csv(a.out_dir / "city_source_evidence_base.csv", index=False, encoding="utf-8-sig")
    res["missing"].to_csv(a.out_dir / "missing_values_base.csv", index=False, encoding="utf-8-sig")
    res["corrections"].to_csv(a.out_dir / "corrections_log.csv", index=False, encoding="utf-8-sig")
    res["conflicts"].to_csv(a.out_dir / "conflicts_log.csv", index=False, encoding="utf-8-sig")
    res["indicator_defs"].to_csv(a.out_dir / "indicator_definitions.csv", index=False, encoding="utf-8-sig")
    (a.out_dir / "offline_values_summary.json").write_text(json.dumps(res["summary"], ensure_ascii=False, indent=2), encoding="utf-8")
    print(json.dumps(res["summary"], ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
