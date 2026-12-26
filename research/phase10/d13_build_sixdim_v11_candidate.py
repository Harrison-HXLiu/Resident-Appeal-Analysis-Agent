"""Build independent V11 six-dim candidate (289 + 329) from V10 candidate via 12 image-verified same-year official M fills.

Does NOT touch V8/V9/V10 files or online V8/production. All V10 non-null cells unchanged (zero exceptions).
M = (常住万人 - 户籍万人) / 户籍万人 * 100 with SAME-YEAR official pairing and frozen lbl_m (-10, +10) domain cutpoints.
Local offline computation only (PulseWeave).
"""
import hashlib
import json
import time
from decimal import Decimal
from pathlib import Path

import numpy as np
import pandas as pd

WORK = Path(r"E:\居民政治诉求分析AGENT\02_ACTIVE\phase10_2026_research")
REF = WORK / "data_ref"
OUT_DIR = REF / "sixdim_v11"
OUT_DIR.mkdir(parents=True, exist_ok=True)

v10 = pd.read_csv(REF / "sixdim_v10" / "city_master_v10_candidate.csv", dtype={"reporting_city_id": str})
ext10 = pd.read_csv(REF / "sixdim_v10" / "city_master_ext329_sixdim_candidate.csv", dtype={"reporting_city_id": str})
v8 = pd.read_csv(REF / "v8_master_baseline.csv", dtype={"reporting_city_id": str})
v8_cols = list(v8.columns)
assert len(v8_cols) == 52 and list(v10.columns) == v8_cols and list(ext10.columns) == v8_cols
assert len(v10) == 289 and len(ext10) == 329 and list(v10["reporting_city_id"]) == list(v8["reporting_city_id"])

SHA_SD = "ebb63884b6fac67ad340e977bdfaa394cde8ffd6f95b5866956b390fb1c5529f"
SHA_XA_RES = "2e1c754a542e41d14c07ec1154bdd15c5b1674fe98df98c2bfe5123a93d0b36f"
SHA_XA_REG = "2bb113099744dc85cada5665a5b50e571ba22ff4cfa2d0e2643755576370e90a"
URL_SD = "http://tjj.shandong.gov.cn/tjnj/nj2024/zk/html/03-04.jpg"

# Values visually verified row-by-row from downloaded JPG sha256-verified images by main session (not human gold label).
SD_ROWS = [
    ("370200", "青岛市", "1037.15", "854.78"),
    ("370600", "烟台市", "703.22", "640.44"),
    ("370700", "潍坊市", "936.95", "915.33"),
    ("370800", "济宁市", "824.05", "888.41"),
    ("370900", "泰安市", "534.87", "562.96"),
    ("371300", "临沂市", "1094.38", "1198.83"),
    ("371400", "德州市", "553.63", "591.08"),
    ("371500", "聊城市", "585.93", "642.18"),
    ("371600", "滨州市", "390.41", "394.02"),
    ("371700", "菏泽市", "863.55", "1019.77"),
    ("370500", "东营市", "220.60", "197.98"),  # non-289 EXT329
]
XA_ROW = ("610100", "西安市", Decimal("13236300") / Decimal(10000), Decimal("10282203") / Decimal(10000))  # 2025 same-city same-year cross-table pair


def lbl_m(m: float) -> str:
    m = float(m)
    if m > 10.0:
        return "人口集聚型"
    if m < -10.0:
        return "人口外流型"
    return "人口基本平衡型"


def is_empty_val(x):
    if x is None:
        return True
    if isinstance(x, (float, np.floating)) and np.isnan(x):
        return True
    if isinstance(x, str) and x.strip() in ("", "nan", "None"):
        return True
    return False


fills_spec = []
for cid, cname, pv_s, rv_s in SD_ROWS:
    pv, rv = Decimal(pv_s), Decimal(rv_s)
    fills_spec.append({
        "cid": cid, "cname": cname, "in_289": cid not in ("370500",), "year": 2023,
        "pv_dec": pv, "rv_dec": rv, "pv_wan": float(pv), "rv_wan": float(rv),
        "raw_pv_quoted": f"{pv_s}万人", "raw_rv_quoted": f"({rv_s})万人（公安户籍统计）",
        "source_url": URL_SD, "source_url_secondary": "", "source_sha256": SHA_SD, "source_sha256_secondary": "",
        "basis": "official_yearbook_same_table_row_same_year_population_estimate_resident_and_public_security_registered_bracket",
        "quote_text": f"山东省统计年鉴2024 表3-4《各市人口数(2023年)》行 {cname}：年末总人口(万人) {pv_s}({rv_s})；表注：年末总人口根据人口抽样调查数据推算，括号内为公安户籍统计数字。",
        "source_locator": f"JPG sha256={SHA_SD} 行{cname}",
    })

pv_x, rv_x = XA_ROW[2], XA_ROW[3]
fills_spec.append({
    "cid": "610100", "cname": "西安市", "in_289": False, "year": 2025,
    "pv_dec": pv_x, "rv_dec": rv_x, "pv_wan": float(pv_x), "rv_wan": float(rv_x),
    "raw_pv_quoted": "1323.63万人（表4-6 2025列）", "raw_rv_quoted": "10282203人（表4-7 户籍总人口(人)，注：公安部门统计数）",
    "source_url": "http://tjj.shaanxi.gov.cn/ (陕西统计年鉴2026 表4-6 JPG sha256前缀2e1c754a)", "source_url_secondary": "陕西统计年鉴2026 表4-7 JPG sha256前缀2bb11309",
    "source_sha256": SHA_XA_RES, "source_sha256_secondary": SHA_XA_REG,
    "basis": "official_yearbook_same_year_cross_table_same_city_official_singles_pair",
    "quote_text": "陕西统计年鉴2026 表4-6《各市、县(市、区)常住人口》单位万人：西安市 2024=1316.76, 2025=1323.63；表4-7《各市、县(市、区)总户数和户籍人口数(2025)》户籍总人口(人)：西安市=10282203（注：本表数据为公安部门统计数）。同年2025同一城市全市口径配对。",
    "source_locator": "表4-6 JPG sha256=" + SHA_XA_RES + " ; 表4-7 JPG sha256=" + SHA_XA_REG,
})


def apply_m_fills(df: pd.DataFrame, scope_tag: str):
    evidence = []
    filled_cids = []
    skipped_already_nonnull = []
    for spec in fills_spec:
        cid = spec["cid"]
        sub = df.index[df["reporting_city_id"] == cid].tolist()
        if not sub:
            continue
        idx = sub[0]
        if not is_empty_val(df.at[idx, "population_m_pct"]):
            skipped_already_nonnull.append(cid)
            continue
        # Cross-check target paired M columns also empty to guarantee clean provenance
        assert is_empty_val(df.at[idx, "pop_struct_perm_wan"]) and is_empty_val(df.at[idx, "pop_struct_reg_wan"])
        pv, rv = spec["pv_dec"], spec["rv_dec"]
        assert rv > 0
        m_dec = (pv - rv) / rv * Decimal(100)
        m_f = float(m_dec)
        pv_f, rv_f = float(pv), float(rv)
        df.at[idx, "pop_struct_perm_wan"] = pv_f
        df.at[idx, "pop_struct_reg_wan"] = rv_f
        df.at[idx, "pop_struct_year"] = int(spec["year"])
        df.at[idx, "population_m_pct"] = round(m_f, 6)
        df.at[idx, "population_m"] = m_f
        df.at[idx, "population_structure_group"] = lbl_m(m_f)
        # set_if_empty only for single fields (never overwrite existing non-null single fields with another year)
        for col, val in (("permanent_pop_wan", pv_f), ("registered_pop_wan", rv_f)):
            if is_empty_val(df.at[idx, col]):
                df.at[idx, col] = val
        for ycol, val in (("permanent_pop_year", spec["year"]), ("registered_pop_year", spec["year"])):
            if is_empty_val(df.at[idx, ycol]):
                df.at[idx, ycol] = int(spec["year"])
        filled_cids.append(cid)
        evidence.append({
            "reporting_city_id": cid, "city_name": spec["cname"], "scope": scope_tag,
            "field": "population_m_pct", "dimension": "人口结构M同年官方常住户籍配对",
            "stat_year": spec["year"], "basis": spec["basis"],
            "pop_struct_perm_wan": pv_f, "pop_struct_reg_wan": rv_f, "m_exact_decimal": str(m_dec),
            "value_written": round(m_f, 6), "group_result": lbl_m(m_f),
            "raw_res_quoted": spec["raw_pv_quoted"], "raw_reg_quoted": spec["raw_rv_quoted"],
            "source_url": spec["source_url"], "source_url_secondary": spec["source_url_secondary"],
            "source_sha256": spec["source_sha256"], "source_sha256_secondary": spec["source_sha256_secondary"],
            "quote_text": spec["quote_text"], "source_locator": spec["source_locator"],
            "review_method": "MAIN_SESSION_IMAGE_VISUAL_ROW_READ_AND_PYTHON_DECIMAL_RECALC_AI_ASSISTED_NOT_HUMAN_GOLD",
            "single_field_policy": "permanent_pop_wan/registered_pop_wan 非空原值保持不动，M只用 pop_struct_perm_wan/pop_struct_reg_wan/pop_struct_year 同年配对列",
        })
    return evidence, filled_cids, skipped_already_nonnull


v11 = v10.copy()
ext11 = ext10.copy()
ev289, f289, s289 = apply_m_fills(v11, "OFFICIAL_289")
ev_ext, fext, sext = apply_m_fills(ext11, "EXT329_ALL_329")


def cell_eq(a, b):
    if is_empty_val(a) and is_empty_val(b):
        return True
    try:
        return abs(float(a) - float(b)) < 1e-9
    except (TypeError, ValueError):
        return str(a) == str(b)


def nonnull_changes(df_old, df_new):
    cnt = 0
    per_col = {}
    for c in df_old.columns:
        n = 0
        for i in range(len(df_old)):
            a = df_old.at[i, c]
            if not is_empty_val(a) and not cell_eq(a, df_new.at[i, c]):
                n += 1
        per_col[c] = n
        cnt += n
    return cnt, {k: v for k, v in per_col.items() if v}


ch_v10 = nonnull_changes(v10, v11)[0]
ch_ext10 = nonnull_changes(ext10, ext11)[0]
ch_v8, ch_v8_cols = nonnull_changes(v8, v11)

# ext329 289 subset equality with v11
sub11 = ext11[ext11["reporting_city_id"].isin(set(v11["reporting_city_id"]))].reset_index(drop=True)
sub10_ordered = sub11[["reporting_city_id"]].merge(v11, on="reporting_city_id", how="left")[v8_cols]
sub289_diff = sum(1 for c in v8_cols for i in range(289) if not cell_eq(sub11.at[i, c], sub10_ordered.at[i, c]))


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
        "city_size_missing_frozen": int((~sz_ok).sum()), "region_missing": int((~reg_ok).sum()),
        "all_six_complete_cities": int(all6.sum()),
        "population_m_group_counts": {str(k): int(v) for k, v in d.loc[m_ok, "population_structure_group"].value_counts().items()},
    }


st_v10_289, st_v11_289 = stats_df(v10), stats_df(v11)
st_ext10, st_ext11 = stats_df(ext10), stats_df(ext11)

self_m_mm = int(sum(lbl_m(r["population_m_pct"]) != r["population_structure_group"] for _, r in v11[v11["population_m_pct"].notna()].iterrows()))
self_m_mm_ext = int(sum(lbl_m(r["population_m_pct"]) != r["population_structure_group"] for _, r in ext11[ext11["population_m_pct"].notna()].iterrows()))
pair_recalc_mm = 0
for _, r in v11[v11["pop_struct_perm_wan"].notna() & v11["pop_struct_reg_wan"].notna()].iterrows():
    rec_m = (float(r["pop_struct_perm_wan"]) - float(r["pop_struct_reg_wan"])) / float(r["pop_struct_reg_wan"]) * 100.0
    if abs(rec_m - float(r["population_m_pct"])) > 1e-4:
        pair_recalc_mm += 1

size_col_changes = sum(1 for i in range(289) if not cell_eq(v8.at[i, "city_size_group_4"], v11.at[i, "city_size_group_4"]))

hard_gates = {
    "schema_exact_52_cols_and_289_row_order_identical_to_v8_v10": list(v11.columns) == v8_cols and list(v11["reporting_city_id"]) == list(v8["reporting_city_id"]) and list(ext11.columns) == v8_cols and len(ext11) == 329,
    "existing_v10_nonnull_cell_changes_289": ch_v10,
    "existing_v10_nonnull_cell_changes_ext329": ch_ext10,
    "existing_v8_nonnull_cell_changes_289": ch_v8,
    "existing_v8_nonnull_col_changes_detail": ch_v8_cols,
    "size_group_cells_changed_vs_v8_289": size_col_changes,
    "frozen_cutpoint_population_self_consistency_mismatches_289": self_m_mm,
    "frozen_cutpoint_population_self_consistency_mismatches_ext329": self_m_mm_ext,
    "population_m_pair_recalc_mismatches_over_1e-4": pair_recalc_mm,
    "ext329_289_subset_vs_289_table_cell_diff": sub289_diff,
    "expected_newly_filled_M_count_289_is_10": len(f289) == 10 and len(s289) == 0,
    "expected_newly_filled_M_count_ext329_is_12": len(fext) == 12 and len(sext) == 0,
}
hard_gates["hard_gates_all_zero"] = bool(
    hard_gates["schema_exact_52_cols_and_289_row_order_identical_to_v8_v10"]
    and ch_v10 == 0 and ch_ext10 == 0 and ch_v8 == 0 and size_col_changes == 0
    and self_m_mm == 0 and self_m_mm_ext == 0 and pair_recalc_mm == 0 and sub289_diff == 0
    and len(f289) == 10 and len(fext) == 12
)
assert hard_gates["hard_gates_all_zero"], f"V11 HARD GATES FAILED: {hard_gates}"

# Cutpoint sensitivity: frozen domain (-10,+10) vs exploratory tercile cutpoints recomputed on V11 M distribution
m_vals = [float(x) for x in v11["population_m_pct"].dropna()]
t1, t2 = float(np.percentile(m_vals, 100.0 / 3.0)), float(np.percentile(m_vals, 200.0 / 3.0))
sens_rows = []
for _, r in v11[v11["population_m_pct"].notna()].iterrows():
    mv = float(r["population_m_pct"])
    gf = lbl_m(mv)
    gt = "人口外流型" if mv < t1 else "人口集聚型" if mv >= t2 else "人口基本平衡型"
    sens_rows.append({"reporting_city_id": r["reporting_city_id"], "city_name": r["city_name"], "m_pct": mv, "frozen_domain_group": gf, "exploratory_tercile_group": gt, "label_differs": gf != gt})
sens_df = pd.DataFrame(sens_rows)

# Save outputs (all under new sixdim_v11 directory only)
v11.to_csv(OUT_DIR / "city_master_v11_candidate.csv", index=False, encoding="utf-8-sig")
v11.to_parquet(OUT_DIR / "city_master_v11_candidate.parquet", index=False)
ext11.to_csv(OUT_DIR / "city_master_ext329_sixdim_candidate.csv", index=False, encoding="utf-8-sig")
pd.DataFrame(ev289 + [e for e in ev_ext if e["reporting_city_id"] not in {x["reporting_city_id"] for x in ev289}]).to_csv(OUT_DIR / "v11_m_fill_evidence.csv", index=False, encoding="utf-8-sig")
sens_df.to_csv(OUT_DIR / "v11_m_cutpoint_sensitivity_compare.csv", index=False, encoding="utf-8-sig")
(OUT_DIR / "v11_verified_fills_spec.json").write_text(json.dumps({
    "version": "CITY-MASTER-V11-CANDIDATE", "derived_from_v10_sha256": hashlib.sha256((REF / "sixdim_v10" / "city_master_v10_candidate.csv").read_bytes()).hexdigest(),
    "built_at_utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
    "fills_count_unique_cities": 12, "fills_289_cities": f289, "fills_ext_only_cities": [c for c in fext if c not in f289],
    "evidence": ev_ext,
}, ensure_ascii=False, indent=2), encoding="utf-8")

report = {
    "master_version": "CITY-MASTER-V11-CANDIDATE",
    "status": "INDEPENDENT_OFFLINE_RESEARCH_CANDIDATE_ONLY_ONLINE_V8_AND_PRODUCTION_UNCHANGED",
    "built_at_utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
    "before_v10_289_baseline": st_v10_289,
    "after_v11_289_candidate": st_v11_289,
    "delta_vs_v10_289": {
        "population_m_newly_paired_cities": st_v10_289["population_m_missing"] - st_v11_289["population_m_missing"],
        "all_six_newly_complete_cities": st_v11_289["all_six_complete_cities"] - st_v10_289["all_six_complete_cities"],
    },
    "ext329_baseline_v10": st_ext10,
    "ext329_after_v11": st_ext11,
    "ext329_population_m_missing_delta": st_ext10["population_m_missing"] - st_ext11["population_m_missing"],
    "ext329_all_six_complete_delta": st_ext11["all_six_complete_cities"] - st_ext10["all_six_complete_cities"],
    "cutpoint_sensitivity": {
        "policy_note": "正式分组沿用 V8/V10 固定领域切点 M=(-10%, +10%)（固定规则非分位数，故重算领域切点不变）；另给探索性三分位切点对照展示若改用相对三分位时的标签漂移规模，绝不替换主底表冻结分组。",
        "frozen_domain_cutpoints_m_pct": [-10.0, 10.0],
        "exploratory_recomputed_tercile_cutpoints_m_pct": [round(t1, 4), round(t2, 4)],
        "label_differs_count_frozen_vs_exploratory_tercile": int(sens_df["label_differs"].sum()),
        "label_differs_total_evaluated": int(len(sens_df)),
    },
    "hard_gates": hard_gates,
    "hard_gates_all_zero": hard_gates["hard_gates_all_zero"],
    "verification_provenance": "12 候选先按 V10 M 空值过滤，再由主会话下载源 JPG 核对 SHA256 并用 Read 图像工具逐行目视核验原值、单位、年份与表注，Decimal 精确重算 M；未覆盖 V10 任何非空单元格。东营与西安虽在 329 扩展表，但不属于正式 289 名单。",
    "online_v8_and_production_untouched": True,
}
(OUT_DIR / "sixdim_v11_hard_gate_report.json").write_text(json.dumps(report, ensure_ascii=False, indent=2), encoding="utf-8")
print("V11_BUILD_OK", json.dumps({"delta_289": report["delta_vs_v10_289"], "v11_289": st_v11_289, "ext329_m_delta": report["ext329_population_m_missing_delta"], "hard_gates_all_zero": hard_gates["hard_gates_all_zero"], "tercile_diff_count": int(sens_df["label_differs"].sum())}, ensure_ascii=False))
