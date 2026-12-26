"""Build Phase 10 six-dim V10 candidate (289) and extended 329 research base table from verified official specs.

Consumes data_ref/sixdim_v10/v10_verified_fills_spec.json produced by d12_build_verified_specs.py (errors == []).
Hard contract:
- 289 master keeps exact V8 52 columns, 289 rows, identical reporting_city_id order.
- Never overwrite any non-empty V8 OR non-empty V9 cell. Never change any V8/V9 non-empty group label.
- City size (规模) columns are NEVER touched (all size cells identical to V8/V9).
- New group labels assigned using frozen V8 cutpoints; frozen vs recomputed cutpoints compared in separate sensitivity output.
- Extended 329 = V10 289 + 40 non-289 recoverable prefecture units (reporting_city_id = official 6-digit adcode; companion flags CSV keeps EXT_ key).
- Never modifies V8/V9 production or online V8 files.
"""
from __future__ import annotations

import json
import math
import os
import re
import sys
import time

import numpy as np
import pandas as pd
import pyarrow
import pyarrow.parquet as pq

ROOT = r"E:\居民政治诉求分析AGENT"
WORK = os.path.join(ROOT, r"02_ACTIVE\phase10_2026_research")
REF = os.path.join(WORK, "data_ref")
sys.path.insert(0, REF)
import sixdim_grouping as SG  # noqa: E402

OUT_DIR = os.path.join(REF, "sixdim_v10")
os.makedirs(OUT_DIR, exist_ok=True)

v8 = pd.read_csv(os.path.join(REF, "v8_master_baseline.csv"), dtype={"reporting_city_id": str})
v9 = pd.read_csv(os.path.join(REF, "sixdim_v9_candidate", "city_master_v9_candidate.csv"), dtype={"reporting_city_id": str})
assert len(v8) == 289 and len(v9) == 289
v8_cols = list(v8.columns)
assert len(v8_cols) == 52 and list(v9.columns) == v8_cols
assert list(v8["reporting_city_id"]) == list(v9["reporting_city_id"])

s08 = json.load(open(os.path.join(WORK, "outputs", "s08_sixdim_official_audit.json"), encoding="utf-8"))
cp = s08["cutpoints_recomputed"]
eco_c1, eco_c2 = float(cp["economic"]["cut1"]), float(cp["economic"]["cut2"])
inc_c1, inc_c2 = float(cp["income"]["cut1"]), float(cp["income"]["cut2"])
ind_q25, ind_q75 = float(cp["industry"]["q25"]), float(cp["industry"]["q75"])


def lbl_eco(v, c1=eco_c1, c2=eco_c2):
    return SG.assign_tercile_low_mid_high(float(v), c1, c2, "低经济发展水平", "中经济发展水平", "高经济发展水平")


def lbl_inc(v, c1=inc_c1, c2=inc_c2):
    return SG.assign_tercile_low_mid_high(float(v), c1, c2, "低收入水平城市", "中收入水平城市", "高收入水平城市")


def lbl_ind(v, q25=ind_q25, q75=ind_q75):
    v = float(v)
    if v >= q75:
        return "生产制造型"
    if v <= q25:
        return "服务业主导型"
    return "综合型"


def lbl_m(m):
    m = float(m)
    if m > 10.0:
        return "人口集聚型"
    if m < -10.0:
        return "人口外流型"
    return "人口基本平衡型"


for chk_df, tag in ((v8, "V8"), (v9, "V9")):
    a = chk_df[chk_df["gdp_per_capita_yuan"].notna()]
    b = chk_df[chk_df["urban_income_yuan"].notna()]
    c = chk_df[chk_df["second_industry_share"].notna()]
    d = chk_df[chk_df["population_m_pct"].notna()]
    assert sum(lbl_eco(r["gdp_per_capita_yuan"]) != r["economic_group"] for _, r in a.iterrows()) == 0, tag
    assert sum(lbl_inc(r["urban_income_yuan"]) != r["income_group"] for _, r in b.iterrows()) == 0, tag
    assert sum(lbl_ind(r["second_industry_share"]) != r["industry_structure_group"] for _, r in c.iterrows()) == 0, tag
    assert sum(lbl_m(r["population_m_pct"]) != r["population_structure_group"] for _, r in d.iterrows()) == 0, tag


def is_empty_val(x):
    if x is None:
        return True
    if isinstance(x, (float, np.floating)) and np.isnan(x):
        return True
    if isinstance(x, str) and x.strip() in ("", "nan", "None"):
        return True
    return False


def cell_eq(a, b) -> bool:
    if is_empty_val(a) and is_empty_val(b):
        return True
    if isinstance(a, (int, float, np.floating, np.integer)) and isinstance(b, (int, float, np.floating, np.integer)):
        return abs(float(a) - float(b)) < 1e-6
    return str(a) == str(b)


spec = json.load(open(os.path.join(OUT_DIR, "v10_verified_fills_spec.json"), encoding="utf-8"))
assert spec.get("errors") == [], f"Spec errors must be empty, got {spec.get('errors')}"


def apply_field_to_row(df, idx, f, entry, evidence_rows, scope_tag):
    """Apply one verified field object to row idx of df (52-col master schema) if still empty; log evidence."""
    cid = str(df.loc[idx, "reporting_city_id"])
    cname = str(df.loc[idx, "city_name"])
    fld = f["field"]
    yr = int(f["stat_year"])
    basis = f["basis"]
    quote = f["quote_text"]
    url = f["source_url"]
    url2 = f.get("source_url_secondary", "") or ""
    filled = []
    gres = ""

    def set_if_empty(col, val):
        if col in df.columns and is_empty_val(df.at[idx, col]):
            df.at[idx, col] = val
            filled.append(col)
            return True
        return False

    if fld == "gdp_per_capita_yuan":
        val = f.get("value")
        if val is None and f.get("derive_kind") == "gdp_pc":
            val = float(f["gdp_yi"]) / float(f["perm_wan"]) * 10000.0
        if val is None:
            mts = re.findall(r"人均地区生产总值(?:为|达到|是)?\s*([0-9]+(?:\.[0-9]+)?)\s*元", quote)
            assert len(set(mts)) == 1 and mts, f"cannot uniquely parse gdp pc from quote: {quote}"
            val = float(mts[0])
        val = float(val)
        assert is_empty_val(df.at[idx, "gdp_per_capita_yuan"]), f"{cid} gdp_per_capita_yuan not empty"
        df.at[idx, "gdp_per_capita_yuan"] = round(val, 4)
        df.at[idx, "gdp_per_capita_year"] = yr
        df.at[idx, "gdp_per_capita_basis"] = basis
        filled.extend(["gdp_per_capita_yuan", "gdp_per_capita_year", "gdp_per_capita_basis"])
        if basis == "official_published" and set_if_empty("gdp_per_capita_official_only_yuan", round(val, 4)):
            set_if_empty("gdp_per_capita_official_only_year", yr)
        df.at[idx, "economic_group"] = lbl_eco(round(val, 4))
        filled.append("economic_group")
        gres = str(df.at[idx, "economic_group"])

    elif fld == "second_industry_share":
        ep = f.get("extra_params") or {}
        mode = ep.get("industry_value_mode")
        extra_shares = {}
        if mode == "published_triple_last":
            mt = re.search(r"调整为\s*([0-9.]+)\s*[:：∶]\s*([0-9.]+)\s*[:：∶]\s*([0-9.]+)", quote)
            assert mt, f"triple_last pattern not in quote: {quote}"
            f_s, s_s, t_s = (float(mt.group(1)), float(mt.group(2)), float(mt.group(3)))
            assert abs((f_s + s_s + t_s) - 100.0) <= 0.2, (f_s, s_s, t_s)
            val = s_s
            extra_shares = {"first_industry_share": f_s, "third_industry_share": t_s}
        elif basis == "derived_official_values_over_gdp":
            gdp_yi, f_yi, s_yi, t_yi = float(ep["gdp_yi"]), float(ep["f_yi"]), float(ep["s_yi"]), float(ep["t_yi"])
            cq = re.sub(r"\s+", "", quote)
            for x in (gdp_yi, f_yi, s_yi, t_yi):
                sx = str(x)
                sx_alt = sx.rstrip("0").rstrip(".") if "." in sx else sx
                assert sx in cq or sx_alt in cq, f"component {x} not in quote {cq[:120]}"
            assert abs((f_yi + s_yi + t_yi) - gdp_yi) <= max(1.0, 0.015 * gdp_yi), (f_yi + s_yi + t_yi, gdp_yi)
            val = s_yi / gdp_yi * 100.0
            extra_shares = {
                "first_industry_value_yi": f_yi, "second_industry_value_yi": s_yi, "third_industry_value_yi": t_yi,
                "industry_value_year": yr,
                "first_industry_share": round(f_yi / gdp_yi * 100.0, 6),
                "third_industry_share": round(t_yi / gdp_yi * 100.0, 6),
            }
        else:
            assert f.get("value") is not None, f"second_industry_share missing value and mode unsupported: {f}"
            val = float(f["value"])
            if mode == "published_triple_single":
                for mt in re.finditer(r"([0-9.]+)\s*[:：∶]\s*([0-9.]+)\s*[:：∶]\s*([0-9.]+)", quote):
                    f_s, s_s, t_s = float(mt.group(1)), float(mt.group(2)), float(mt.group(3))
                    if abs(s_s - val) < 1e-6 and abs((f_s + s_s + t_s) - 100.0) <= 0.2:
                        extra_shares = {"first_industry_share": f_s, "third_industry_share": t_s}
                        break
        assert is_empty_val(df.at[idx, "second_industry_share"]), f"{cid} second_industry_share not empty"
        val_w = round(float(val), 6)
        df.at[idx, "second_industry_share"] = val_w
        df.at[idx, "industry_share_year"] = yr
        df.at[idx, "industry_share_basis"] = basis
        filled.extend(["second_industry_share", "industry_share_year", "industry_share_basis"])
        for k, v in extra_shares.items():
            set_if_empty(k, v)
        df.at[idx, "industry_structure_group"] = lbl_ind(val_w)
        filled.append("industry_structure_group")
        gres = str(df.at[idx, "industry_structure_group"])

    elif fld == "urban_income_yuan":
        val = float(f["value"])
        assert is_empty_val(df.at[idx, "urban_income_yuan"]), f"{cid} urban_income_yuan not empty"
        df.at[idx, "urban_income_yuan"] = val
        df.at[idx, "urban_income_year"] = yr
        filled.extend(["urban_income_yuan", "urban_income_year"])
        df.at[idx, "income_group"] = lbl_inc(val)
        filled.append("income_group")
        gres = str(df.at[idx, "income_group"])

    elif fld in ("permanent_pop_wan", "registered_pop_wan"):
        val = float(f["value"])
        col = fld
        ycol = "permanent_pop_year" if fld == "permanent_pop_wan" else "registered_pop_year"
        assert is_empty_val(df.at[idx, col]), f"{cid} {col} not empty"
        df.at[idx, col] = val
        df.at[idx, ycol] = yr
        filled.extend([col, ycol])
        gres = "(single pop field; group only from paired M)"

    elif fld == "population_m_pct":
        pv, rv = float(f["perm_val"]), float(f["reg_val"])
        m = (pv - rv) / rv * 100.0
        assert abs(m - float(f.get("m_exact", m))) < 1e-6
        assert is_empty_val(df.at[idx, "population_m_pct"]), f"{cid} population_m_pct not empty"
        df.at[idx, "pop_struct_perm_wan"] = pv
        df.at[idx, "pop_struct_reg_wan"] = rv
        df.at[idx, "pop_struct_year"] = yr
        df.at[idx, "population_m_pct"] = round(m, 6)
        df.at[idx, "population_m"] = m
        filled.extend(["pop_struct_perm_wan", "pop_struct_reg_wan", "pop_struct_year", "population_m_pct", "population_m"])
        if set_if_empty("permanent_pop_wan", pv):
            set_if_empty("permanent_pop_year", yr)
        if set_if_empty("registered_pop_wan", rv):
            set_if_empty("registered_pop_year", yr)
        df.at[idx, "population_structure_group"] = lbl_m(m)
        filled.append("population_structure_group")
        gres = str(df.at[idx, "population_structure_group"])
        if url2:
            url = url + " ; " + url2
    else:
        raise ValueError(f"Unsupported field in spec: {fld}")

    smeta = entry.get("source_meta_info") or {}
    evidence_rows.append({
        "reporting_city_id": cid, "city_name": cname, "scope": scope_tag,
        "field": fld, "dimension": f"{fld}原缺补录",
        "filled_fields_json": json.dumps(filled, ensure_ascii=False),
        "stat_year": yr, "basis": basis, "year_basis": f.get("year_basis", ""),
        "value_written": df.at[idx, fld],
        "group_result": gres,
        "source_url": f.get("source_url", url), "source_url_secondary": url2 if fld != "population_m_pct" else (f.get("source_url_secondary", "") or ""),
        "source_title": f.get("source_title", entry.get("source_title", "")),
        "source_sha256": smeta.get("sha256", ""),
        "quote_text": quote if fld != "population_m_pct" else f"{f.get('quote_perm', '')} || {f.get('quote_reg', '')}",
        "quote_ref": f.get("quote_page_or_ref", ""),
        "scope_verified": entry.get("scope_verified", ""),
        "review_note": entry.get("review_note", ""),
        "review_method": "OFFLINE_CACHED_OFFICIAL_VERBATIM_OR_TABLE_OR_YEARBOOK_IMAGE_VERIFIED_PLUS_HARD_GATES",
    })


v10 = v9.copy().set_index("reporting_city_id", drop=False)
v10.index = v10.index.astype(str)
evidence_rows = []
applied_289 = set()

for e in spec["entries"]:
    if not e["in_289"]:
        continue
    cid = str(e["target_city_id"])
    assert cid in v10.index, cid
    for f in e["fields"]:
        key = (cid, f["field"])
        if key in applied_289:
            continue
        apply_field_to_row(v10, cid, f, e, evidence_rows, "OFFICIAL_289")
        applied_289.add(key)

v10 = v10.reset_index(drop=True)[v8_cols]
v10["reporting_city_id"] = v10["reporting_city_id"].astype(str)

# ---- Hard gates on 289 ----
SIZE_COLS = [
    "city_size_pop_wan", "city_size_caliber", "city_size_group_4", "city_size_group_2022",
    "urban_population_2022", "urban_population_2022_wan", "urban_temporary_pop_2022_wan",
    "urban_resident_pop_2022_proxy", "city_size_missing_reason_code", "city_size_missing_reason_detail",
]


def count_nonnull_changes(base_df, new_df):
    tot = 0
    by_col = {}
    for c in v8_cols:
        if c == "reporting_city_id":
            continue
        cnt = sum(1 for i in range(len(base_df)) if (not is_empty_val(base_df.iloc[i][c])) and (not cell_eq(base_df.iloc[i][c], new_df.iloc[i][c])))
        by_col[c] = cnt
        tot += cnt
    return tot, {k: v for k, v in by_col.items() if v}


ch_v8, ch_v8_cols = count_nonnull_changes(v8, v10)
ch_v9, ch_v9_cols = count_nonnull_changes(v9, v10)

grp_v8 = {g: int(sum(1 for i in range(len(v8)) if (not is_empty_val(v8.iloc[i][g])) and str(v8.iloc[i][g]) != str(v10.iloc[i][g]))) for g in ("city_size_group_4", "economic_group", "income_group", "industry_structure_group", "population_structure_group")}
grp_v9 = {g: int(sum(1 for i in range(len(v9)) if (not is_empty_val(v9.iloc[i][g])) and str(v9.iloc[i][g]) != str(v10.iloc[i][g]))) for g in ("city_size_group_4", "economic_group", "income_group", "industry_structure_group", "population_structure_group")}
size_changes = int(sum(1 for c in SIZE_COLS for i in range(len(v8)) if not cell_eq(v8.iloc[i][c], v10.iloc[i][c])))

self_eco_mm = sum(lbl_eco(r["gdp_per_capita_yuan"]) != r["economic_group"] for _, r in v10[v10["gdp_per_capita_yuan"].notna()].iterrows())
self_inc_mm = sum(lbl_inc(r["urban_income_yuan"]) != r["income_group"] for _, r in v10[v10["urban_income_yuan"].notna()].iterrows())
self_ind_mm = sum(lbl_ind(r["second_industry_share"]) != r["industry_structure_group"] for _, r in v10[v10["second_industry_share"].notna()].iterrows())
self_m_mm = sum(lbl_m(r["population_m_pct"]) != r["population_structure_group"] for _, r in v10[v10["population_m_pct"].notna()].iterrows())

pair_recalc_mm = 0
for _, r in v10[v10["pop_struct_perm_wan"].notna() & v10["pop_struct_reg_wan"].notna()].iterrows():
    rec_m = (float(r["pop_struct_perm_wan"]) - float(r["pop_struct_reg_wan"])) / float(r["pop_struct_reg_wan"]) * 100.0
    if abs(rec_m - float(r["population_m_pct"])) > 1e-4:
        pair_recalc_mm += 1

NBS_MAP = {
    "北京": "东部", "天津": "东部", "河北": "东部", "上海": "东部", "江苏": "东部", "浙江": "东部", "福建": "东部", "山东": "东部", "广东": "东部", "海南": "东部",
    "山西": "中部", "安徽": "中部", "江西": "中部", "河南": "中部", "湖北": "中部", "湖南": "中部",
    "内蒙古": "西部", "广西": "西部", "重庆": "西部", "四川": "西部", "贵州": "西部", "云南": "西部", "西藏": "西部", "陕西": "西部", "甘肃": "西部", "青海": "西部", "宁夏": "西部", "新疆": "西部",
    "辽宁": "东北", "吉林": "东北", "黑龙江": "东北",
}
nbs_mm = 0
for _, r in v10.iterrows():
    pr = str(r["province"])
    exp_reg = next((v for k, v in NBS_MAP.items() if pr.startswith(k)), None)
    if exp_reg != r["region_official"]:
        nbs_mm += 1


def stats_df(d):
    m_ok = d["population_m_pct"].notna()
    eco_ok = d["gdp_per_capita_yuan"].notna()
    inc_ok = d["urban_income_yuan"].notna()
    ind_ok = d["second_industry_share"].notna()
    sz_ok = d["city_size_group_4"].notna() & (d["city_size_group_4"].astype(str) != "")
    reg_ok = d["region_official"].notna() & (d["region_official"].astype(str) != "")
    all6 = m_ok & eco_ok & inc_ok & ind_ok & sz_ok & reg_ok
    return {
        "economic_missing": int((~eco_ok).sum()), "income_missing": int((~inc_ok).sum()),
        "industry_missing": int((~ind_ok).sum()), "population_m_missing": int((~m_ok).sum()),
        "city_size_missing_frozen42": int((~sz_ok).sum()), "region_missing": int((~reg_ok).sum()),
        "all_six_complete_cities": int(all6.sum()),
        "perm_single_missing": int(d["permanent_pop_wan"].isna().sum()),
        "reg_single_missing": int(d["registered_pop_wan"].isna().sum()),
        "population_m_group_counts": {str(k): int(v) for k, v in d.loc[m_ok, "population_structure_group"].value_counts().items()},
        "economic_group_counts": {str(k): int(v) for k, v in d.loc[eco_ok, "economic_group"].value_counts().items()},
        "income_group_counts": {str(k): int(v) for k, v in d.loc[inc_ok, "income_group"].value_counts().items()},
        "industry_group_counts": {str(k): int(v) for k, v in d.loc[ind_ok, "industry_structure_group"].value_counts().items()},
    }


# ---- Cutpoint sensitivity: frozen V8 cutpoints vs recomputed on V10 289 sample ----
eco_vals_v10 = [float(x) for x in v10["gdp_per_capita_yuan"].dropna()]
inc_vals_v10 = [float(x) for x in v10["urban_income_yuan"].dropna()]
eco_c1r, eco_c2r = SG.tercile_cutpoints(eco_vals_v10)
inc_c1r, inc_c2r = SG.tercile_cutpoints(inc_vals_v10)
v10_rows_dicts = v10.to_dict(orient="records")
ind_cp_r = SG.compute_industry_cutpoints(v10_rows_dicts)

sens_rows = []
sens_summary = {
    "frozen_cutpoints": {"economic": [eco_c1, eco_c2], "income": [inc_c1, inc_c2], "industry_nonres_q25_q75": [ind_q25, ind_q75], "population_pct": [-10.0, 10.0]},
    "recomputed_v10_cutpoints": {"economic": [eco_c1r, eco_c2r], "income": [inc_c1r, inc_c2r], "industry_nonres_q25_q75": [ind_cp_r["q25"], ind_cp_r["q75"]], "population_pct": [-10.0, 10.0]},
    "group_label_changes_when_recomputed": {},
}
for _, r in v10.iterrows():
    if pd.notna(r["gdp_per_capita_yuan"]):
        gf, gr = lbl_eco(r["gdp_per_capita_yuan"]), lbl_eco(r["gdp_per_capita_yuan"], eco_c1r, eco_c2r)
        sens_rows.append({"reporting_city_id": r["reporting_city_id"], "city_name": r["city_name"], "dimension": "economic", "metric_value": float(r["gdp_per_capita_yuan"]), "group_frozen_v8_cutpoints": gf, "group_recomputed_v10_cutpoints": gr, "label_changed": gf != gr})
    if pd.notna(r["urban_income_yuan"]):
        gf, gr = lbl_inc(r["urban_income_yuan"]), lbl_inc(r["urban_income_yuan"], inc_c1r, inc_c2r)
        sens_rows.append({"reporting_city_id": r["reporting_city_id"], "city_name": r["city_name"], "dimension": "income", "metric_value": float(r["urban_income_yuan"]), "group_frozen_v8_cutpoints": gf, "group_recomputed_v10_cutpoints": gr, "label_changed": gf != gr})
    if pd.notna(r["second_industry_share"]):
        gf, gr = lbl_ind(r["second_industry_share"]), lbl_ind(r["second_industry_share"], float(ind_cp_r["q25"]), float(ind_cp_r["q75"]))
        sens_rows.append({"reporting_city_id": r["reporting_city_id"], "city_name": r["city_name"], "dimension": "industry", "metric_value": float(r["second_industry_share"]), "group_frozen_v8_cutpoints": gf, "group_recomputed_v10_cutpoints": gr, "label_changed": gf != gr})
    if pd.notna(r["population_m_pct"]):
        gf, gr = lbl_m(r["population_m_pct"]), lbl_m(r["population_m_pct"])
        sens_rows.append({"reporting_city_id": r["reporting_city_id"], "city_name": r["city_name"], "dimension": "population", "metric_value": float(r["population_m_pct"]), "group_frozen_v8_cutpoints": gf, "group_recomputed_v10_cutpoints": gr, "label_changed": gf != gr})
sens_df = pd.DataFrame(sens_rows)
for dim in ("economic", "income", "industry", "population"):
    sub = sens_df[sens_df["dimension"] == dim]
    sens_summary["group_label_changes_when_recomputed"][dim] = {"n_evaluated": int(len(sub)), "n_changed": int(sub["label_changed"].sum())}

hard_gates = {
    "schema_exact_52_cols_and_289_row_order_identical_to_v8": list(v10.columns) == v8_cols and list(v10["reporting_city_id"]) == list(v8["reporting_city_id"]),
    "existing_v8_nonnull_cell_changes_total": ch_v8,
    "existing_v9_nonnull_cell_changes_total": ch_v9,
    "changed_v8_by_col_nonzero": ch_v8_cols,
    "changed_v9_by_col_nonzero": ch_v9_cols,
    "existing_v8_group_label_changes": grp_v8,
    "existing_v9_group_label_changes": grp_v9,
    "size_columns_cell_changes_vs_v8": size_changes,
    "frozen_cutpoint_self_consistency_mismatches": {"economic": int(self_eco_mm), "income": int(self_inc_mm), "industry": int(self_ind_mm), "population": int(self_m_mm)},
    "population_m_pair_recalc_mismatches_over_1e-4": pair_recalc_mm,
    "nbs_region_mismatches": nbs_mm,
}
hard_gates_all_zero = (
    hard_gates["schema_exact_52_cols_and_289_row_order_identical_to_v8"]
    and ch_v8 == 0 and ch_v9 == 0
    and all(v == 0 for v in grp_v8.values()) and all(v == 0 for v in grp_v9.values())
    and size_changes == 0
    and all(v == 0 for v in hard_gates["frozen_cutpoint_self_consistency_mismatches"].values())
    and pair_recalc_mm == 0 and nbs_mm == 0
)
hard_gates["hard_gates_all_zero"] = bool(hard_gates_all_zero)
assert hard_gates_all_zero, f"V10 HARD GATES FAILED: {hard_gates}"

# Save 289 V10 master + evidence + sensitivity
csv_289 = os.path.join(OUT_DIR, "city_master_v10_candidate.csv")
pq_289 = os.path.join(OUT_DIR, "city_master_v10_candidate.parquet")
v10.to_csv(csv_289, index=False, encoding="utf-8-sig")
pq.write_table(pyarrow.Table.from_pandas(v10, preserve_index=False), pq_289)

ev_df = pd.DataFrame(evidence_rows)
ev_csv = os.path.join(OUT_DIR, "sixdim_v10_fill_evidence.csv")
ev_pq = os.path.join(OUT_DIR, "sixdim_v10_fill_evidence.parquet")
ev_df.to_csv(ev_csv, index=False, encoding="utf-8-sig")
pq.write_table(pyarrow.Table.from_pandas(ev_df, preserve_index=False), ev_pq)

sens_csv = os.path.join(OUT_DIR, "sixdim_v10_cutpoint_sensitivity.csv")
sens_df.to_csv(sens_csv, index=False, encoding="utf-8-sig")

# ---- Extended 329 six-dim research base table ----
res_csv = pd.read_csv(os.path.join(ROOT, r"02_ACTIVE\phase71_empirical_research\k5_city\RESOURCE_CITY_OFFICIAL_LIST_2013.csv"), dtype=str)
res_diji = res_csv[res_csv["level"] == "地级行政区"].copy()
res_diji["unit_clean"] = res_diji["unit_name"].str.strip()
res_by_name = {r["unit_clean"]: r for _, r in res_diji.iterrows()}


def lookup_res(cname: str):
    cn = str(cname).strip()
    if cn in res_by_name:
        return res_by_name[cn]
    if cn.endswith("市") and cn[:-1] in res_by_name:
        return res_by_name[cn[:-1]]
    cand = [k for k in res_by_name if (k + "市") == cn]
    return res_by_name[cand[0]] if cand else None


PROV_MAP_2DIGIT = {
    "11": "北京市", "12": "天津市", "13": "河北省", "14": "山西省", "15": "内蒙古自治区",
    "21": "辽宁省", "22": "吉林省", "23": "黑龙江省",
    "31": "上海市", "32": "江苏省", "33": "浙江省", "34": "安徽省", "35": "福建省", "36": "江西省", "37": "山东省",
    "41": "河南省", "42": "湖北省", "43": "湖南省", "44": "广东省", "45": "广西壮族自治区", "46": "海南省",
    "50": "重庆市", "51": "四川省", "52": "贵州省", "53": "云南省", "54": "西藏自治区",
    "61": "陕西省", "62": "甘肃省", "63": "青海省", "64": "宁夏回族自治区", "65": "新疆维吾尔自治区",
}

reg = pd.read_csv(os.path.join(REF, "geo_candidates_v2", "geo_extended_registry_329_candidates.csv"), dtype=str)
assert len(reg) == 329 and reg["candidate_city_key"].nunique() == 329
reg_289 = reg[reg["in_official_289"] == "True"]
reg_ext = reg[reg["in_official_289"] == "False"]
assert len(reg_289) == 289 and len(reg_ext) == 40

ext329 = v10.copy()
ext329["reporting_city_id"] = ext329["reporting_city_id"].astype(str)

blank_template = {c: np.nan for c in v8_cols}
evidence_rows_ext = list(evidence_rows)

for _, rr in reg_ext.iterrows():
    ck = str(rr["candidate_city_key"])
    assert ck.startswith("EXT_")
    adcode = ck.split("_", 1)[1]
    assert adcode.isdigit() and len(adcode) == 6 and adcode not in set(ext329["reporting_city_id"])
    prow = PROV_MAP_2DIGIT[adcode[:2]]
    reg_off = next((v for k, v in NBS_MAP.items() if prow.startswith(k)), None)
    assert reg_off is not None, prow
    row_d = dict(blank_template)
    row_d["reporting_city_id"] = adcode
    row_d["city_name"] = str(rr["city_name"]).strip()
    row_d["province"] = prow
    row_d["region_official"] = reg_off
    rres = lookup_res(row_d["city_name"])
    if rres is not None:
        row_d["resource_city_2013"] = "YES"
        row_d["resource_city_label"] = "是（列入2013资源型城市名单）"
        row_d["resource_city_type_2013"] = str(rres["city_type_2013"]).strip()
    else:
        row_d["resource_city_2013"] = "NOT_IN_2013_LIST"
        row_d["resource_city_label"] = "否（未列入2013年名单）"
        row_d["resource_city_type_2013"] = ""
    row_d["city_size_caliber"] = ""
    row_d["city_size_group_4"] = ""
    row_d["economic_group"] = ""
    row_d["income_group"] = ""
    row_d["industry_structure_group"] = ""
    row_d["population_structure_group"] = ""
    row_d["industry_share_basis"] = ""
    row_d["gdp_per_capita_basis"] = ""
    row_d["master_version"] = "CITY-MASTER-EXT329-V10-CANDIDATE"
    ext329 = pd.concat([ext329, pd.DataFrame([row_d])], ignore_index=True)
    idx = ext329.index[ext329["reporting_city_id"] == adcode][0]
    matched_entries = [e for e in spec["entries"] if (not e["in_289"]) and str(e["target_city_id"]) == ck]
    for e in matched_entries:
        for f in e["fields"]:
            # Never overwrite if already filled by earlier entry for same EXT city
            target_col = f["field"]
            if not is_empty_val(ext329.at[idx, target_col]):
                continue
            apply_field_to_row(ext329, idx, f, e, evidence_rows_ext, "EXTENDED_329_NON_289")
    # If same-year official perm and reg singles exist and M still empty, pair them (documented as same-year official pair)
    if is_empty_val(ext329.at[idx, "population_m_pct"]):
        py, ry = ext329.at[idx, "permanent_pop_year"], ext329.at[idx, "registered_pop_year"]
        pv, rv = ext329.at[idx, "permanent_pop_wan"], ext329.at[idx, "registered_pop_wan"]
        if not is_empty_val(py) and not is_empty_val(ry) and int(float(py)) == int(float(ry)) and not is_empty_val(pv) and not is_empty_val(rv) and float(rv) > 0:
            pv_f, rv_f, yr_i = float(pv), float(rv), int(float(py))
            m = (pv_f - rv_f) / rv_f * 100.0
            ext329.at[idx, "pop_struct_perm_wan"] = pv_f
            ext329.at[idx, "pop_struct_reg_wan"] = rv_f
            ext329.at[idx, "pop_struct_year"] = yr_i
            ext329.at[idx, "population_m_pct"] = round(m, 6)
            ext329.at[idx, "population_m"] = m
            ext329.at[idx, "population_structure_group"] = lbl_m(m)
            evidence_rows_ext.append({
                "reporting_city_id": adcode, "city_name": row_d["city_name"], "scope": "EXTENDED_329_NON_289",
                "field": "population_m_pct", "dimension": "population_m_pct同页同年官方常住户籍单列派生配对",
                "filled_fields_json": json.dumps(["pop_struct_perm_wan", "pop_struct_reg_wan", "pop_struct_year", "population_m_pct", "population_m", "population_structure_group"], ensure_ascii=False),
                "stat_year": yr_i, "basis": "paired_same_year_official_derived_from_singles", "year_basis": "explicit_in_quote",
                "value_written": round(m, 6), "group_result": lbl_m(m),
                "source_url": "see permanent_pop_wan and registered_pop_wan rows for same city", "source_url_secondary": "",
                "source_title": "同年官方公报人口与户籍单列合并配对", "source_sha256": "",
                "quote_text": f"同年({yr_i})官方常住 {pv_f} 万人与户籍 {rv_f} 万人（两单列分别原句见同城证据行）",
                "quote_ref": "同城单列证据行合并", "scope_verified": "全市", "review_note": "同年官方单列配对；不覆盖已存在M值",
                "review_method": "SAME_YEAR_OFFICIAL_SINGLE_FIELDS_PAIR_RECALC",
            })

ext329 = ext329[v8_cols]
assert len(ext329) == 329 and ext329["reporting_city_id"].nunique() == 329

# Verify 289 subset inside ext329 equals V10 289 on every 52-col cell
ext329_289sub = ext329[ext329["reporting_city_id"].isin(set(v10["reporting_city_id"]))].reset_index(drop=True)
v10_by_order = v10.set_index("reporting_city_id").loc[list(ext329_289sub["reporting_city_id"])].reset_index(drop=False)
sub289_diff = sum(1 for c in v8_cols for i in range(289) if not cell_eq(ext329_289sub.iloc[i][c], v10_by_order.iloc[i][c]))
size_ext_nonnull = int(ext329.loc[~ext329["reporting_city_id"].isin(set(v10["reporting_city_id"])), "city_size_group_4"].replace("", np.nan).notna().sum())

# Companion flags CSV
flags_rows = []
v10_id_set = set(v10["reporting_city_id"])
for _, rr in reg.iterrows():
    ck = str(rr["candidate_city_key"])
    adcode = ck if ck in v10_id_set else ck.split("_", 1)[1]
    er = ext329[ext329["reporting_city_id"] == adcode].iloc[0]
    flags_rows.append({
        "reporting_city_id": adcode,
        "candidate_city_key": ck,
        "city_name": er["city_name"],
        "province": er["province"],
        "region_official": er["region_official"],
        "in_official_289": bool(rr["in_official_289"] == "True"),
        "city_scope_tier": str(rr["scope_tier"]),
        "identity_rows": int(float(rr["identity_rows"])),
        "v2_rep_rows": int(float(rr["v2_rep_rows"])),
        "v2_rep_2026_rows": int(float(rr["v2_rep_2026_rows"])),
        "sixdim_non_size_filled_metric_count": int(sum(er[c] is not None and pd.notna(er[c]) and str(er[c]) != "" for c in ("gdp_per_capita_yuan", "urban_income_yuan", "second_industry_share", "population_m_pct"))),
        "city_size_official_mohurd_present": bool(pd.notna(er["city_size_group_4"]) and str(er["city_size_group_4"]) != ""),
    })
flags_df = pd.DataFrame(flags_rows)
assert len(flags_df) == 329 and flags_df["reporting_city_id"].nunique() == 329

ext_csv = os.path.join(OUT_DIR, "city_master_ext329_sixdim_candidate.csv")
ext_pq = os.path.join(OUT_DIR, "city_master_ext329_sixdim_candidate.parquet")
flags_csv = os.path.join(OUT_DIR, "ext329_city_scope_flags.csv")
ext329.to_csv(ext_csv, index=False, encoding="utf-8-sig")
pq.write_table(pyarrow.Table.from_pandas(ext329, preserve_index=False), ext_pq)
flags_df.to_csv(flags_csv, index=False, encoding="utf-8-sig")

ev_ext_df = pd.DataFrame(evidence_rows_ext)
ev_ext_csv = os.path.join(OUT_DIR, "sixdim_v10_ext329_fill_evidence.csv")
ev_ext_df.to_csv(ev_ext_csv, index=False, encoding="utf-8-sig")

ext_ok = (sub289_diff == 0 and size_ext_nonnull == 0 and int(ext329["city_size_group_4"].replace("", np.nan).isna().sum()) == 42 + 40)
assert ext_ok, f"ext329 gates failed: sub289_diff={sub289_diff}, size_ext_nonnull={size_ext_nonnull}"

report = {
    "built_at_utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
    "version": "CITY-MASTER-V10-CANDIDATE-PHASE10-DEC26 (independent candidate; online V8 and V9 untouched)",
    "baseline_chain": "V8 (online frozen CITY-MASTER-V1-2f1ffdd041fe) -> V9 candidate -> V10 candidate (fills only cells empty in V9 AND V8)",
    "spec_source": os.path.join(OUT_DIR, "v10_verified_fills_spec.json"),
    "frozen_v8_cutpoints_used_for_new_labels": {
        "economic": [eco_c1, eco_c2], "income": [inc_c1, inc_c2], "industry_nonres_q25_q75": [ind_q25, ind_q75], "population_fixed_pct": [-10.0, 10.0],
    },
    "hard_gates": hard_gates,
    "hard_gates_all_zero": bool(hard_gates_all_zero),
    "before_v9_baseline": stats_df(v9),
    "after_v10_candidate": stats_df(v10),
    "delta_vs_v9": {
        "gdp_per_capita_newly_filled_cities": stats_df(v9)["economic_missing"] - stats_df(v10)["economic_missing"],
        "income_newly_filled_cities": stats_df(v9)["income_missing"] - stats_df(v10)["income_missing"],
        "industry_newly_filled_cities": stats_df(v9)["industry_missing"] - stats_df(v10)["industry_missing"],
        "population_m_newly_paired_cities": stats_df(v9)["population_m_missing"] - stats_df(v10)["population_m_missing"],
        "all_six_complete_cities_gain": stats_df(v10)["all_six_complete_cities"] - stats_df(v9)["all_six_complete_cities"],
        "v10_in_289_field_fills_total": len(evidence_rows),
        "v10_in_289_distinct_cities_filled": int(ev_df["reporting_city_id"].nunique()),
    },
    "cutpoint_sensitivity_summary": sens_summary,
    "extended_329_summary": {
        "rows_total": int(len(ext329)),
        "official_289_rows": 289,
        "extended_non_289_recoverable_units": 40,
        "extended_note": "40个非289恢复单位=48个缺失地级单位中有UNKNOWN可归属记录者（另5个已有UNKNOWN可归属单位已在289内），329=289+40；不采用错误的289+45口径。",
        "reporting_city_id_format": "全部329行均为官方6位行政区划代码（EXT_前缀已在reporting_city_id中去除，原EXT_键保留在ext329_city_scope_flags.csv）",
        "size_never_proxy_filled_ext_nonnull_count": size_ext_nonnull,
        "ext_289_subset_diff_vs_v10_289_cells": sub289_diff,
        "non_size_sixdim_metric_filled_counts": {
            "gdp_per_capita_nonnull": int(ext329["gdp_per_capita_yuan"].notna().sum()),
            "urban_income_nonnull": int(ext329["urban_income_yuan"].notna().sum()),
            "second_industry_share_nonnull": int(ext329["second_industry_share"].notna().sum()),
            "population_m_pct_nonnull": int(ext329["population_m_pct"].notna().sum()),
            "city_size_group_4_nonnull": int((ext329["city_size_group_4"].astype(str) != "").sum()),
        },
        "gate_pass": bool(ext_ok),
    },
    "explicitly_not_filled_and_why": [
        {"item": "城市规模（规模分组）全部缺口", "reason": "住建部2022表2-2城区人口官方口径固有缺口；严禁用全市常住或城镇人口冒充城区人口，V10与329扩展表中规模列保持原样（329扩展40城规模全部留空）。"},
        {"item": "人均GDP其余缺口、收入其余缺口、二产其余缺口", "reason": "仅填入已通过官方缓存原文逐字/表格单元格/年鉴原表图像核验的数值；不采用增速倒推、跨年均值或第三方转载未核值。"},
        {"item": "人口结构M其余缺口", "reason": "只采用同一年度官方常住人口与公安户籍总人口完整配对（非户籍常住人口、非跨年配对）；缺户籍总人口或缺同年的城市继续明确保留缺失。"},
    ],
    "files": {
        "master_289_csv": csv_289, "master_289_parquet": pq_289,
        "evidence_csv": ev_csv, "evidence_parquet": ev_pq,
        "cutpoint_sensitivity_csv": sens_csv,
        "master_ext329_csv": ext_csv, "master_ext329_parquet": ext_pq,
        "ext329_flags_csv": flags_csv, "ext329_evidence_csv": ev_ext_csv,
    },
}
with open(os.path.join(OUT_DIR, "sixdim_v10_hard_gate_report.json"), "w", encoding="utf-8") as f:
    json.dump(report, f, ensure_ascii=False, indent=2, default=str)

print("SIXDIM_V10_DONE", json.dumps({
    "hard_gates_all_zero": hard_gates_all_zero,
    "before_v9": report["before_v9_baseline"],
    "after_v10": report["after_v10_candidate"],
    "delta_vs_v9": report["delta_vs_v9"],
    "cutpoint_sensitivity": sens_summary["group_label_changes_when_recomputed"],
    "extended_329": report["extended_329_summary"],
}, ensure_ascii=False, indent=2), flush=True)
