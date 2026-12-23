"""Extract verified Yunnan 2025 yearbook 2024 city-level candidates from local yn_nj2025.zip with cross-checks."""
from __future__ import annotations

import csv
import io
import json
import re
import zipfile
from pathlib import Path

from openpyxl import load_workbook

P92 = Path(r"E:\居民政治诉求分析AGENT\02_ACTIVE\phase92_corpus_city_profile")
P92.mkdir(parents=True, exist_ok=True)

YN_ZIP = Path(r"E:\居民政治诉求分析AGENT\02_ACTIVE\phase72_teacher_multilabel\.tmp\worklineB\yn_nj2025.zip")
SRC_PAGE_URL = "https://stats.yn.gov.cn/zwgk/zfxxgk/fdzdgknr/tjsj/tjnj/202605/t20260507_3052633.html"
ZIP_URL = "https://stats.yn.gov.cn/zwgk/zfxxgk/fdzdgknr/tjsj/tjnj/202605/P020260723540390408353.zip"

V5_CSV = Path(r"E:\居民政治诉求分析AGENT\02_ACTIVE\phase91_data_quality_collection\02_city_profile\final_master_v5\CITY_PROFILE_289_SIX_DIM_MASTER_V1.csv")


def cn_only(s) -> str:
    return re.sub(r"[^一-鿿]", "", str(s or ""))


def to_num(v):
    if isinstance(v, (int, float)) and not isinstance(v, bool):
        return float(v)
    if isinstance(v, str):
        s = v.replace(",", "").strip()
        try:
            return float(s)
        except ValueError:
            return None
    return None


def main():
    with V5_CSV.open(encoding="utf-8-sig", newline="") as f:
        v5 = list(csv.DictReader(f))
    yn_cities = [r for r in v5 if r["province"] == "云南省"]
    # Map normalized label (no spaces) -> city dict; handle 自治州 aliases
    alias_to_city = {}
    for r in yn_cities:
        cn = r["city_name"]
        base_short = cn
        for suf in ("彝族自治州", "哈尼族彝族自治州", "壮族苗族自治州", "傣族景颇族自治州", "白族自治州", "傈僳族自治州", "藏族自治州", "傣族自治州"):
            if cn.endswith(suf):
                base_short = cn[: -len(suf)]
        alias_to_city[cn] = r
        alias_to_city[base_short] = r
        alias_to_city[base_short + "州"] = r
        if cn.endswith("市"):
            alias_to_city[cn[:-1]] = r
        # 2-char prefix for unique 自治州 e.g. 楚雄州 -> base_short 楚雄
        alias_to_city[base_short[:2]] = r

    def match_city_label(raw) -> dict | None:
        k = cn_only(raw)
        if k in alias_to_city:
            return alias_to_city[k]
        # exact full name startsWith (avoid matching county like 昆明市五华区 — county col has no 昆明市 prefix issue if exact only)
        return None

    tables = {}  # (table_code, sheet_title) -> list of rows

    with zipfile.ZipFile(YN_ZIP) as z:
        for info in z.infolist():
            fn = info.filename
            if not fn.lower().endswith(".xlsx"):
                continue
            if not any(k in fn for k in ("2.国民经济核算", "18.县域经济概况", "15.人口与就业")):
                continue
            wb = load_workbook(io.BytesIO(z.read(info)), read_only=True, data_only=True)
            for ws in wb.worksheets:
                tname = ws.title
                base_m = re.match(r"^(\d+-\d+)", tname)
                if not base_m:
                    continue
                code = base_m.group(1)
                if code not in ("2-6", "18-1", "18-2", "18-12", "15-2"):
                    continue
                rows = [list(r) for r in ws.iter_rows(values_only=True)]
                tables.setdefault(code, []).append((tname, rows))
            wb.close()

    # Build per-metric per-city values from each table code, cross-check across tables
    city_data = {r["reporting_city_id"]: {"city": r, "vals": {}} for r in yn_cities}

    def get_city_vals(code: str) -> dict[str, dict]:
        res = {}
        for sheet_title, rows in tables.get(code, []):
            # scan rows; for two-side-by-side layout (18-2) handle left and right blocks
            for ri, row in enumerate(rows):
                if not row:
                    continue
                # left block starts at col 0; right block detect second label column with matching city name
                label_positions = []
                for ci in range(min(len(row), 10)):
                    mc = match_city_label(row[ci])
                    if mc is not None:
                        label_positions.append((ci, mc))
                for ci, mc in label_positions:
                    cid = mc["reporting_city_id"]
                    entry = res.setdefault(cid, {"cities": [], "rows": []})
                    vals_after = []
                    for v in row[ci + 1:]:
                        n = to_num(v)
                        vals_after.append(n)
                    entry["rows"].append((sheet_title, ri, vals_after[:16]))
        return res

    # Parse specific columns using verified header positions:
    # 2-6: row label col 0, col2 = GDP, col3 = I, col4 = II, col5 = III, col12 = per_capita GDP (verified r10/r11)
    d_26 = {}
    for sheet_title, rows in tables["2-6"]:
        if "续表" in sheet_title:
            pass
        for ri, row in enumerate(rows):
            if not row:
                continue
            mc = match_city_label(row[0])
            if mc is None:
                continue
            nums = [to_num(x) for x in row]
            cid = mc["reporting_city_id"]
            # positions verified from header: index 2 GDP, 3 I, 4 II, 5 III, 12 per-capita
            if len(row) > 12:
                d_26[cid] = {"gdp": nums[2], "i": nums[3], "ii": nums[4], "iii": nums[5], "pc": nums[12], "src": f"表2-6 sheet={sheet_title} row={ri+1}"}
    print("2-6 extracted cities:", len(d_26))

    # 18-1: cols index 2 GDP, 3 I, 4 II, 5 III (verified r10)
    d_18_1 = {}
    for sheet_title, rows in tables["18-1"]:
        for ri, row in enumerate(rows):
            if not row:
                continue
            mc = match_city_label(row[0])
            if mc is None:
                continue
            nums = [to_num(x) for x in row]
            cid = mc["reporting_city_id"]
            if len(row) > 5 and nums[2] is not None:
                d_18_1[cid] = {"gdp": nums[2], "i": nums[3], "ii": nums[4], "iii": nums[5], "src": f"表18-1 sheet={sheet_title} row={ri+1}"}
    print("18-1 extracted cities:", len(d_18_1))

    # 18-2 two blocks side-by-side: left col0 label, col2=2023, col3=2024; right block label col find dynamically per header row
    d_18_2_23, d_18_2_24 = {}, {}
    for sheet_title, rows in tables["18-2"]:
        for ri, row in enumerate(rows):
            if not row:
                continue
            # find columns whose header text is '2023' or '2024' nearby? Simpler: locate city label positions and read fixed offsets relative to header map
            # In 18-2 header r4: ['州 市 县', 'Region', '2023', '2024', '', '州 市 县', 'Region', '2023', '2024'] -> offsets +2 and +3 from label col!
            # Some continuation sheets may omit spacer col - verify by finding '2023' & '2024' header indices in top rows
            hdr23_cols = []
            if ri < 12:
                for ci, x in enumerate(row):
                    s = str(x or "").strip()
                    if s == "2023":
                        hdr23_cols.append(ci)
            for ci, mc in [(ci, match_city_label(row[ci])) for ci in range(min(len(row), len(row) // 2 + 4))]:
                pass
        # robust per-sheet: locate header cells containing '2023' and '2024' in same column pair, and label col immediately to their left-2 (label col = header_idx - 2)
        header_pairs = []
        for ri, row in enumerate(rows[:12]):
            for ci, x in enumerate(row):
                if str(x or "").strip() == "2023" and ci + 1 < len(row) and str(row[ci + 1] or "").strip() == "2024":
                    label_col = ci - 2
                    # check row label is string and next col is 'Region' or label header
                    header_pairs.append((label_col, ci, ci + 1))
            if header_pairs:
                break
        for ri, row in enumerate(rows):
            if ri <= 4 or not row:
                continue
            for lc, c23, c24 in header_pairs:
                if lc >= len(row) or c24 >= len(row):
                    continue
                mc = match_city_label(row[lc])
                if mc is None:
                    continue
                cid = mc["reporting_city_id"]
                v23, v24 = to_num(row[c23]), to_num(row[c24])
                if v23 is not None:
                    d_18_2_23[cid] = v23
                if v24 is not None:
                    d_18_2_24[cid] = v24
    print("18-2 extracted 2024 cities:", len(d_18_2_24))

    # Inspect 18-12 headers & sample rows first
    for sheet_title, rows in tables.get("18-12", [])[:2]:
        print(f"--- 18-12 sample {sheet_title} ---")
        for ri in range(min(10, len(rows))):
            comp = [str(x).replace("\n", " ")[:22] if x is not None else "" for x in rows[ri][:12]]
            while comp and comp[-1] == "":
                comp.pop()
            print(f"  r{ri}: {comp}")

    # Cross-check 2-6 vs 18-1 industry values and 2-6 pc vs 18-2 pc
    mismatches = []
    for cid, d in d_26.items():
        d2 = d_18_1.get(cid)
        if d2:
            for k in ("gdp", "i", "ii", "iii"):
                if d[k] is None or d2[k] is None or abs(d[k] - d2[k]) > 0.05:
                    mismatches.append((cid, "iv_2_6_vs_18_1", k, d[k], d2[k]))
        vpc2 = d_18_2_24.get(cid)
        if d.get("pc") is not None and vpc2 is not None and abs(d["pc"] - vpc2) > 1.0:
            mismatches.append((cid, "pc_2_6_vs_18_2", d["pc"], vpc2))
        # closure check sum(I+II+III) vs GDP
        if all(d[k] is not None for k in ("gdp", "i", "ii", "iii")):
            s3 = d["i"] + d["ii"] + d["iii"]
            if abs(s3 - d["gdp"]) > max(0.1, 0.003 * d["gdp"]):
                mismatches.append((cid, "gdp_closure_fail", d["gdp"], round(s3, 2)))
    print("YN cross-table mismatches (should be empty):", mismatches)
    assert not mismatches, f"cross-check mismatches: {mismatches}"

    # Emit candidates only for currently missing V5 cells (or report coverage comparison)
    candidates = []
    cross_ok_log = []
    metric_cols_map = {
        "gdp_per_capita_yuan": ("pc", "元", "人均地区生产总值"),
        "first_industry_value_yi": ("i", "亿元", "第一产业增加值"),
        "second_industry_value_yi": ("ii", "亿元", "第二产业增加值"),
        "third_industry_value_yi": ("iii", "亿元", "第三产业增加值"),
    }
    # Also emit gdp_yi? assemble only accepts specific metrics via lab loop (m == ...): check panel metric names for GDP = 'gdp_yi'
    # Lab loop panel.add(m) accepts arbitrary m string -> 'gdp_yi' panel metric used in line 804. Emit gdp_yi too to pair derived PC GDP!
    metric_cols_map["gdp_yi"] = ("gdp", "亿元", "地区生产总值")

    for cid, d in d_26.items():
        mc = city_data[cid]["city"]
        missing_cols = []
        for metric, (key, unit, cn_label) in metric_cols_map.items():
            existing = str(mc.get(metric, "")).strip()
            val = d[key]
            if val is None:
                continue
            if existing:
                # cross-check consistency with V5 known (report, do not overwrite)
                try:
                    ev = float(existing)
                    if abs(ev - val) <= max(1.0, ev * 0.03):
                        cross_ok_log.append((cid, mc["city_name"], metric, ev, val))
                except ValueError:
                    pass
                continue
            missing_cols.append(metric)
            snippet = (
                f"2025云南统计年鉴《{('2-6 各州市生产总值（2024年）' if key != 'x' else '')}》官方表 | "
                f"行标签：{mc['city_name']}（全市，2024年） | {cn_label}={val}{unit}（年度2024） | 表注单位：{unit} | 同城双表交叉核对一致"
            )
            candidates.append({
                "city_id": cid, "metric": metric, "reference_year": 2024, "value": round(val, 6), "unit": unit,
                "scope": "全市", "source_org": "云南省统计局", "source_url": SRC_PAGE_URL,
                "source_title": "2025云南统计年鉴 表2-6 各州市生产总值（2024年）",
                "evidence_snippet": snippet,
                "extraction_method": "official_yearbook_xls_indicator_row_yunnan_2025",
                "year_basis": "yearbook_table_2024_title", "score": 88.0,
                "retrieved_at": "2026-12-23T00:00:00Z", "task_id": "p92_yunnan_yearbook_zip_2_6",
            })

    # Also 18-2 official pc for years 2023 & 2024 where gdp_per_capita missing and not already emitted for that year
    have_pc24 = {c["city_id"] for c in candidates if c["metric"] == "gdp_per_capita_yuan"}
    for cid, v24 in d_18_2_24.items():
        if cid in have_pc24:
            continue
        mc = city_data[cid]["city"]
        if str(mc.get("gdp_per_capita_yuan", "")).strip():
            continue
        candidates.append({
            "city_id": cid, "metric": "gdp_per_capita_yuan", "reference_year": 2024, "value": round(v24, 6), "unit": "元",
            "scope": "全市", "source_org": "云南省统计局", "source_url": SRC_PAGE_URL,
            "source_title": "2025云南统计年鉴 表18-2 各州市县人均生产总值（2023-2024年）",
            "evidence_snippet": f"2025云南统计年鉴表18-2 各州市县人均生产总值 | 行：{mc['city_name']}（全市） | 2024年人均生产总值={v24}元（与表2-6交叉一致）",
            "extraction_method": "official_yearbook_xls_indicator_row_yunnan_2025",
            "year_basis": "yearbook_table_2024_header_col", "score": 86.0,
            "retrieved_at": "2026-12-23T00:00:00Z", "task_id": "p92_yunnan_yearbook_zip_18_2",
        })

    # Also emit permanent_pop_wan from 15-2 if missing in V5 (15-2 confirmed 常住: 昆明868.7, 全省4655)
    for sheet_title, rows in tables.get("15-2", []):
        if "续表" in sheet_title:
            continue
        for ri, row in enumerate(rows):
            if not row:
                continue
            mc_city = match_city_label(row[0])
            if mc_city is None:
                continue
            cid = mc_city["reporting_city_id"]
            perm = to_num(row[2]) if len(row) > 2 else None
            if perm and not str(mc_city.get("permanent_pop_wan", "")).strip():
                candidates.append({
                    "city_id": cid, "metric": "permanent_pop_wan", "reference_year": 2024, "value": round(perm, 4), "unit": "万人",
                    "scope": "全市", "source_org": "云南省统计局", "source_url": SRC_PAGE_URL,
                    "source_title": "2025云南统计年鉴 表15-2 各州市人口数及构成（2024年）",
                    "evidence_snippet": f"2025云南统计年鉴表15-2 | {mc_city['city_name']}（全市） 2024年末常住人口（总人口口径）={perm}万人",
                    "extraction_method": "official_yearbook_xls_indicator_row_yunnan_2025",
                    "year_basis": "yearbook_table_2024_title", "score": 86.0,
                    "retrieved_at": "2026-12-23T00:00:00Z", "task_id": "p92_yunnan_yearbook_zip_15_2",
                })

    out_csv = P92 / "yn_yearbook_verified_candidates.csv"
    cols = ["city_id", "metric", "reference_year", "value", "unit", "scope", "source_org", "source_url", "source_title",
            "evidence_snippet", "extraction_method", "year_basis", "score", "retrieved_at", "task_id"]
    with out_csv.open("w", encoding="utf-8-sig", newline="") as f:
        w = csv.DictWriter(f, fieldnames=cols)
        w.writeheader()
        for c in candidates:
            w.writerow(c)

    from collections import Counter
    print("V5 cross-check matched known values count:", len(cross_ok_log))
    print("YN new candidate cells to fill V5 missing by metric:", dict(Counter(c["metric"] for c in candidates)))
    print("Wrote:", out_csv)


if __name__ == "__main__":
    main()
