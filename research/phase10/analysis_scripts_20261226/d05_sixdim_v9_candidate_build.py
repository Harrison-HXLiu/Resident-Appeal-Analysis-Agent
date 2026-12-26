"""Build Phase 10 V9 six-dim candidate city master from manually snippet-verified official sources.

Hard contract:
- Output master keeps exact V8 52 columns, 289 rows, same reporting_city_id set (interface compatible).
- Never overwrite any non-empty V8 cell. Never change any V8 non-empty group label.
- Assign group labels to newly filled values using V8 frozen cutpoints (and fixed +/-10% M rule) so all rows in V9
  satisfy the frozen-V8-cutpoint rule (self-consistent and zero non-regression on existing V8 labels).
- Every filled value or pairing is logged with official .gov.cn URL and exact source sentence in evidence table.
- Never modifies V8 production files; outputs go to data_ref/sixdim_v9_candidate/ only.
"""
import csv
import json
import os
import sys
import time

import numpy as np
import pandas as pd
import pyarrow.parquet as pq

ROOT = r"E:\居民政治诉求分析AGENT"
WORK = os.path.join(ROOT, r"02_ACTIVE\phase10_2026_research")
REF = os.path.join(WORK, "data_ref")
sys.path.insert(0, REF)
import sixdim_grouping as SG  # noqa: E402

OUT_DIR = os.path.join(REF, "sixdim_v9_candidate")
os.makedirs(OUT_DIR, exist_ok=True)

v8 = pd.read_csv(os.path.join(REF, "v8_master_baseline.csv"), dtype={"reporting_city_id": str})
assert len(v8) == 289 and v8["reporting_city_id"].nunique() == 289
v8_cols = list(v8.columns)
assert len(v8_cols) == 52

s08 = json.load(open(os.path.join(WORK, "outputs", "s08_sixdim_official_audit.json"), encoding="utf-8"))
cp = s08["cutpoints_recomputed"]
eco_c1, eco_c2 = float(cp["economic"]["cut1"]), float(cp["economic"]["cut2"])
inc_c1, inc_c2 = float(cp["income"]["cut1"]), float(cp["income"]["cut2"])
ind_q25, ind_q75 = float(cp["industry"]["q25"]), float(cp["industry"]["q75"])

# Verify V8 frozen cutpoints reproduce V8 economic/income/industry labels on V8 non-empty rows (sanity check)
eco_chk = v8[v8["gdp_per_capita_yuan"].notna()]
eco_mismatch_v8 = int((eco_chk.apply(lambda r: SG.assign_tercile_low_mid_high(float(r["gdp_per_capita_yuan"]), eco_c1, eco_c2, "低经济发展水平", "中经济发展水平", "高经济发展水平"), axis=1) != eco_chk["economic_group"]).sum())
inc_chk = v8[v8["urban_income_yuan"].notna()]
inc_mismatch_v8 = int((inc_chk.apply(lambda r: SG.assign_tercile_low_mid_high(float(r["urban_income_yuan"]), inc_c1, inc_c2, "低收入水平城市", "中收入水平城市", "高收入水平城市"), axis=1) != inc_chk["income_group"]).sum())
ind_chk = v8[v8["second_industry_share"].notna()]


def v8_ind_label(v):
    if v >= ind_q75:
        return "生产制造型"
    if v <= ind_q25:
        return "服务业主导型"
    return "综合型"


ind_mismatch_v8 = int((ind_chk["second_industry_share"].astype(float).map(v8_ind_label) != ind_chk["industry_structure_group"]).sum())
m_chk = v8[v8["population_m_pct"].notna()]
m_mismatch_v8 = int((m_chk.apply(lambda r: ("人口集聚型" if float(r["population_m_pct"]) > 10 else ("人口外流型" if float(r["population_m_pct"]) < -10 else "人口基本平衡型")), axis=1) != m_chk["population_structure_group"]).sum())
assert eco_mismatch_v8 == 0 and inc_mismatch_v8 == 0 and ind_mismatch_v8 == 0 and m_mismatch_v8 == 0, (eco_mismatch_v8, inc_mismatch_v8, ind_mismatch_v8, m_mismatch_v8)

# Manually snippet-verified official entries (each checked against full official .gov.cn text/PDF sentence)
OFF_URLS = {
    "hld_2024_gb": "https://www.hld.gov.cn/zwgk/fdzdgknr/tjxx/gongbao/202505/t20250513_1206923.html",
    "jm_2025_yb": "http://tjj.jingmen.gov.cn/art/2026/2/9/art_11495_1205006.html",
    "ly_2023_gb": "https://tjj.jl.gov.cn/tjsj/tjgb/ndgb/202408/t20240802_3273603.html",
    "nj_2018_gb": "http://www.neijiang.gov.cn/njs/tjgb/201904/3f2badca7a454ebda10cbac4a54d8281.shtml",
    "wh_2019_gb": "https://tjj.wuhu.gov.cn/tjxx/tjgb/8225097.html",
    "zz_2019_gb": "http://stjj.zaozhuang.gov.cn/xwzx/tjgb/202004/t20200401_621697.html",
    "tl_2019_gb": "https://www.tl.gov.cn/openness/OpennessContent/show/115279.html",
    "aq_2019_gb": "https://tjj.anqing.gov.cn/tjsj/tjgb/2000251621.html",
    "xc_2019_gb": "https://tjj.xuancheng.gov.cn/Content/show/1110879.html",
    "tz_2025_gdppc": "https://www.zjtz.gov.cn/col/col1229200618/art/2026/art_1cae327c59ef46769c79b12b1d5b3697.html",
    "tz_2025_gb": "https://www.zjtz.gov.cn/col/col1229697771/art/2026/art_883523022a6843d68df265dec5a0a2f7.html",
    "bt_2025_gb": "https://tjj.baotou.gov.cn/tjyw/tjgb/202604/t20260424_896820.html",
    "sp_2025_gb": "https://tjj.jl.gov.cn/tjsj/tjgb/ndgb/202609/t20260908_3668990.html",
    "fx_2025_gb_pdf": "https://www.fuxin.gov.cn/khcs/file/2026-06-08/17808844916944028e4929d435946952019ea4fccdae221e.pdf",
    "nj_2022_inc_gb": "http://www.neijiang.gov.cn/njs/tjgb/202303/a123d5db597746e99ff9beaf4bc1c802.shtml",
    "sy_2025_pop": "https://tjj.sanya.gov.cn/tjjsite/hygq/202605/b343ff5194db4cad97e55a11fa617b7f.shtml",
}

# Population M pairings: list of (cid, perm, reg, year, perm_url, reg_url, perm_ev, reg_ev, review_note)
M_PAIRS = [
    ("211400", 231.8, 265.8, 2024, OFF_URLS["hld_2024_gb"], OFF_URLS["hld_2024_gb"],
     "根据5‰人口抽样调查推算，年末常住人口231.8万人", "从户籍看，年末全市总户数97.8万户，总人口265.8万人",
     "2024年公报同段官方值；此前候选池漏抽系原文写‘从户籍看…总人口’而非‘户籍人口’"),
    ("420800", 253.43, 277.07, 2025, OFF_URLS["jmf_gongbao_v8"] if "jmf_gongbao_v8" in OFF_URLS else "V8_BASELINE(permanent_pop_wan=253.43, year=2025)", OFF_URLS["jm_2025_yb"],
     "V8已有2025公报核定全市常住人口253.43万人", "2025年12月荆门统计月报表：一、户籍人口 万人 2024年279.31 2025年277.07（同比-0.80%核对吻合）",
     "2025年同年配对；交叉验证月报2024常住255.07与2024户籍279.31配对M=-8.68%同为人口基本平衡型"),
    ("220400", 94.38, 113.14, 2023, OFF_URLS["ly_2023_gb"], OFF_URLS["ly_2023_gb"],
     "年末全市常住人口为94.38万人，比上年末减少1.46万人", "年末全市户籍总人口为113.14万人，按户口所在地划分，全市城镇人口为55.49万人，乡村人口为57.65万人",
     "同出自2023年辽源市公报人口段（URL为吉林省统计局发布的2023年公报）"),
    ("511000", 369.9, 411.77, 2018, OFF_URLS["nj_2018_gb"], OFF_URLS["nj_2018_gb"],
     "全市常住人口369.90万人，常住人口城镇化率49.1%", "年末全市户籍总人口411.77万人，其中男性人口212.24万人，农业人口298.17万人",
     "2018年同年全市配对（年份较早，已显著标注年份2018）"),
    ("340200", 377.8, 389.84, 2019, OFF_URLS["wh_2019_gb"], OFF_URLS["wh_2019_gb"],
     "人口。年末，全市常住人口377.8万人，比上年增加3.0万人", "公安户籍人口389.84万人，比上年增加0.99万人",
     "2019年公报人口小节全市口径（2019年同年配对，年份已显著标注）"),
    ("370400", 393.3, 424.15, 2019, OFF_URLS["zz_2019_gb"], OFF_URLS["zz_2019_gb"],
     "常住人口393.3万人，城镇常住人口达到232.83万人", "年末公安户籍总人口424.15万人，其中男性222.00万人，女性202.15万人",
     "2019年公报综合人口段（2019年同年配对，年份已显著标注）"),
    ("340700", 164.1, 170.6, 2019, OFF_URLS["tl_2019_gb"], OFF_URLS["tl_2019_gb"],
     "常住人口164.1万人，增加1.2万人", "年末全市户籍人口170.6万人，比上年末减少0.2万人",
     "2019年公报综合段相邻两句全市口径（2019年同年配对）"),
    ("340800", 472.3, 528.58, 2019, OFF_URLS["aq_2019_gb"], OFF_URLS["aq_2019_gb"],
     "常住人口472.3万人，比上年增加3.2万人", "年末全市户籍人口528.58万人，比上年增加0.14万人",
     "2019年公报综合段相邻两句全市口径（2019年同年配对）"),
    ("341800", 266.1, 278.8, 2019, OFF_URLS["xc_2019_gb"], OFF_URLS["xc_2019_gb"],
     "常住人口266.1万人，比上年增加1.3万人", "年末全市户籍人口278.8万人，比上年减少0.1万人",
     "2019年公报综合段相邻两句全市口径（2019年同年配对）"),
]

# Non-population direct fills into originally-empty fields only: (cid, field, year_field, value, year, url, snippet, basis_col, basis_val, note)
DIRECT_FILLS = [
    ("331000", "gdp_per_capita_yuan", "gdp_per_capita_year", 103875.0, 2025, OFF_URLS["tz_2025_gdppc"],
     "2025年，台州GDP总量达到7005.87亿元，按常住人口计算，人均GDP为103875元，首破10万元大关，同比增长5.7%",
     "gdp_per_capita_basis", "official_published_candidate_v9", "台州市统计局官网官方发布文章公布人均GDP绝对额（2025公报未直接印该句绝对额）"),
    ("150200", "second_industry_share", "industry_share_year", 46.0, 2025, OFF_URLS["bt_2025_gb"],
     "三次产业增加值占地区生产总值的比重分别为3.2%、46.0%和50.8%（3.2+46.0+50.8=100.0）",
     "industry_share_basis", "official_published_candidate_v9", "2025公报官方直接公布二产占比46.0%"),
    ("220300", "second_industry_share", "industry_share_year", 19.8, 2025, OFF_URLS["sp_2025_gb"],
     "第三产业实现增加值296.8亿元，增长5.0%，三次产业占比为30.9:19.8:49.3（30.9+19.8+49.3=100.0）",
     "industry_share_basis", "official_published_candidate_v9", "2025公报（吉林省统计局官网）三次产业占比19.8%，替代先前候选2023值采用最新2025值"),
    ("210900", "urban_income_yuan", "urban_income_year", 37626.0, 2025, OFF_URLS["fx_2025_gb_pdf"],
     "全年全体居民人均可支配收入31409元，比上年增长5.0%，按常住地分，城镇居民人均可支配收入37626元，比上年增长4.2%（阜新市公报PDF官方附件全文核对）",
     None, None, "阜新市政府官网市公报PDF原文（2019-2025市公报页链接）；全体均值31409低于城镇均值37626，口径自洽"),
    ("511000", "urban_income_yuan", "urban_income_year", 43639.0, 2022, OFF_URLS["nj_2022_inc_gb"],
     "按常住地分，全年城镇居民人均可支配收入43639元，比上年增长4.5%",
     None, None, "内江市2022年统计公报官方直接公布值（公报后续年份只公布增速不公布绝对额，不采用增速倒推；年份2022已显著标注）"),
]

# Single permanent_pop_wan fills (only if V8 column originally NaN): official city-wide values verified above
PERM_SINGLE_CANDIDATES = [
    ("460200", 113.60, 2025, OFF_URLS["sy_2025_pop"], "2025年末三亚市常住人口113.60万人，比上年增加1.99万人", "三亚市统计局官网《2025年三亚市常住人口主要数据》专页"),
    ("331000", 676.0, 2025, OFF_URLS["tz_2025_gb"], "根据1%人口抽样调查数据推算，2025年末全市常住人口676.0万人，比上年末增加3.1万人", "台州市2025公报"),
    ("210900", 173.4, 2025, OFF_URLS["fx_2025_gb_pdf"], "placeholder_not_perm_skip", "",),
]
# Explicit clean list of (cid, perm_val, perm_yr, url, snippet, note) and separate reg single candidates
PERM_FILL_CANDS = [
    ("460200", 113.60, 2025, OFF_URLS["sy_2025_pop"], "2025年末三亚市常住人口113.60万人，比上年增加1.99万人", "三亚2025常住单列补录"),
    ("331000", 676.0, 2025, OFF_URLS["tz_2025_gb"], "根据1%人口抽样调查数据推算，2025年末全市常住人口676.0万人", "台州2025常住单列补录"),
]
REG_FILL_CANDS = [
    ("210900", 173.4, 2025, OFF_URLS["fx_2025_gb_pdf"], "年末全市户籍总人口173.4万人", "阜新2025户籍单列补录（若V8原空才补）"),
]

v9 = v8.copy().set_index("reporting_city_id", drop=False)
evidence_rows = []


def is_empty_val(x):
    if x is None:
        return True
    if isinstance(x, float) and np.isnan(x):
        return True
    if isinstance(x, str) and x.strip() in ("", "nan", "None"):
        return True
    return False


# 1. Apply M pairings (also fill pop_struct_* columns which were empty for these missing-M rows)
for cid, pv, rv, yr, purl, rurl, pev, rev, note in M_PAIRS:
    assert cid in v9.index, cid
    row = v9.loc[cid]
    assert is_empty_val(row["population_m_pct"]), f"M already non-empty for {cid}"
    M = (float(pv) - float(rv)) / float(rv) * 100.0
    grp = "人口集聚型" if M > 10 else ("人口外流型" if M < -10 else "人口基本平衡型")
    v9.loc[cid, "pop_struct_perm_wan"] = float(pv)
    v9.loc[cid, "pop_struct_reg_wan"] = float(rv)
    v9.loc[cid, "pop_struct_year"] = int(yr)
    v9.loc[cid, "population_m_pct"] = round(M, 4)
    # V8 population_m / population_m_pct relation: inspect V8 non-null rows to fill consistent
    v9.loc[cid, "population_structure_group"] = grp
    # fill single pop columns ONLY if originally empty and same values/year applicable:
    # single perm filled to paired year only if perm single was empty and (perm year matches) -> mark its year clearly
    filled_fields = ["pop_struct_perm_wan", "pop_struct_reg_wan", "pop_struct_year", "population_m_pct", "population_structure_group"]
    if is_empty_val(row["permanent_pop_wan"]):
        v9.loc[cid, "permanent_pop_wan"] = float(pv)
        v9.loc[cid, "permanent_pop_year"] = int(yr)
        filled_fields.extend(["permanent_pop_wan", "permanent_pop_year"])
    if is_empty_val(row["registered_pop_wan"]):
        v9.loc[cid, "registered_pop_wan"] = float(rv)
        v9.loc[cid, "registered_pop_year"] = int(yr)
        filled_fields.extend(["registered_pop_wan", "registered_pop_year"])
    # Set population_m consistent with V8 convention
    v8_pm_nonnull = v8[v8["population_m"].notna()]
    if len(v8_pm_nonnull):
        # check relation on V8 rows (population_m might be perm-reg absolute diff in 10k persons or M pct)
        r0 = v8_pm_nonnull.iloc[0]
        relation_is_pct = abs(float(r0["population_m"]) - float(r0["population_m_pct"])) < 1e-6 if pd.notna(r0["population_m_pct"]) else False
        v9.loc[cid, "population_m"] = round(M, 4) if relation_is_pct else round(float(pv) - float(rv), 4)
        filled_fields.append("population_m")
    evidence_rows.append({
        "reporting_city_id": cid, "city_name": row["city_name"], "dimension": "人口结构M同年配对补录",
        "filled_fields_json": json.dumps(filled_fields, ensure_ascii=False), "reference_year": yr,
        "values_summary": f"常住{pv}万人 - 户籍{rv}万人 -> M={M:.4f}% ({grp})",
        "group_result": grp, "source_url_perm": purl, "source_url_reg": rurl,
        "evidence_snippet_perm": pev, "evidence_snippet_reg": rev, "review_note": note,
        "review_method": "OFFICIAL_GOV_CN_TEXT_CHECKED_MANUAL_SNIPPET_AND_RULE",
    })

# 2. Direct metric fills (never overwrite non-empty)
for cid, field, yfield, val, yr, url, snip, bfield, bval, note in DIRECT_FILLS:
    assert cid in v9.index
    row = v9.loc[cid]
    assert is_empty_val(row[field]), f"refuse to overwrite non-empty {field} on {cid}"
    v9.loc[cid, field] = float(val)
    v9.loc[cid, yfield] = int(yr)
    filled_fields = [field, yfield]
    if bfield and is_empty_val(row[bfield]):
        v9.loc[cid, bfield] = bval
        filled_fields.append(bfield)
    if field == "gdp_per_capita_yuan":
        g = SG.assign_tercile_low_mid_high(val, eco_c1, eco_c2, "低经济发展水平", "中经济发展水平", "高经济发展水平")
        v9.loc[cid, "economic_group"] = g
        filled_fields.append("economic_group")
    elif field == "urban_income_yuan":
        g = SG.assign_tercile_low_mid_high(val, inc_c1, inc_c2, "低收入水平城市", "中收入水平城市", "高收入水平城市")
        v9.loc[cid, "income_group"] = g
        filled_fields.append("income_group")
    elif field == "second_industry_share":
        g = v8_ind_label(val)
        v9.loc[cid, "industry_structure_group"] = g
        filled_fields.append("industry_structure_group")
    gcol_map = {"gdp_per_capita_yuan": "economic_group", "urban_income_yuan": "income_group", "second_industry_share": "industry_structure_group"}
    evidence_rows.append({
        "reporting_city_id": cid, "city_name": row["city_name"], "dimension": f"{field}原缺补录",
        "filled_fields_json": json.dumps(filled_fields, ensure_ascii=False), "reference_year": yr,
        "values_summary": f"{field}={val}（{yr}年）", "group_result": str(v9.loc[cid, gcol_map[field]]),
        "source_url_perm": url, "source_url_reg": "", "evidence_snippet_perm": snip, "evidence_snippet_reg": "",
        "review_note": note, "review_method": "OFFICIAL_GOV_CN_TEXT_CHECKED_MANUAL_SNIPPET_AND_RULE",
    })

# 3. Extra single pop fills if still empty and not already set by pairing
for cid, pv, yr, url, snip, note in PERM_FILL_CANDS:
    if is_empty_val(v9.loc[cid, "permanent_pop_wan"]):
        v9.loc[cid, "permanent_pop_wan"] = float(pv)
        v9.loc[cid, "permanent_pop_year"] = int(yr)
        evidence_rows.append({
            "reporting_city_id": cid, "city_name": v9.loc[cid, "city_name"], "dimension": "permanent_pop_wan原缺单列补录",
            "filled_fields_json": json.dumps(["permanent_pop_wan", "permanent_pop_year"]), "reference_year": yr,
            "values_summary": f"permanent_pop_wan={pv}万人（{yr}年）", "group_result": "（单列字段不直接决定分组）",
            "source_url_perm": url, "source_url_reg": "", "evidence_snippet_perm": snip, "evidence_snippet_reg": "",
            "review_note": note, "review_method": "OFFICIAL_GOV_CN_TEXT_CHECKED_MANUAL_SNIPPET_AND_RULE",
        })
for cid, rv, yr, url, snip, note in REG_FILL_CANDS:
    if is_empty_val(v9.loc[cid, "registered_pop_wan"]):
        v9.loc[cid, "registered_pop_wan"] = float(rv)
        v9.loc[cid, "registered_pop_year"] = int(yr)
        evidence_rows.append({
            "reporting_city_id": cid, "city_name": v9.loc[cid, "city_name"], "dimension": "registered_pop_wan原缺单列补录",
            "filled_fields_json": json.dumps(["registered_pop_wan", "registered_pop_year"]), "reference_year": yr,
            "values_summary": f"registered_pop_wan={rv}万人（{yr}年）", "group_result": "（单列字段不直接决定分组）",
            "source_url_perm": url, "source_url_reg": "", "evidence_snippet_perm": snip, "evidence_snippet_reg": "",
            "review_note": note, "review_method": "OFFICIAL_GOV_CN_TEXT_CHECKED_MANUAL_SNIPPET_AND_RULE",
        })

v9 = v9.reset_index(drop=True)[v8_cols]
v9["reporting_city_id"] = v9["reporting_city_id"].astype(str)
ev_df = pd.DataFrame(evidence_rows)

# ---- Hard gates verification ----
v8s = v8.copy()
v8s["reporting_city_id"] = v8s["reporting_city_id"].astype(str)
assert list(v9["reporting_city_id"]) == list(v8s["reporting_city_id"]), "row order or city list changed"

changed_existing_nonnull = 0
changed_by_col = {}
for c in v8_cols:
    if c == "reporting_city_id":
        continue
    cnt = 0
    for i in range(len(v8s)):
        old_v = v8s.iloc[i][c]
        new_v = v9.iloc[i][c]
        old_nonempty = not is_empty_val(old_v)
        if old_nonempty:
            if isinstance(old_v, (float, np.floating)) and isinstance(new_v, (float, np.floating)):
                eq = abs(float(old_v) - float(new_v)) < 1e-9
            else:
                eq = str(old_v) == str(new_v) or (old_v == new_v)
            if not eq:
                cnt += 1
    changed_by_col[c] = cnt
    changed_existing_nonnull += cnt

# Group label changes on V8 non-empty groups
grp_change = {}
for gcol in ("city_size_group_4", "economic_group", "income_group", "industry_structure_group", "population_structure_group"):
    ch = 0
    for i in range(len(v8s)):
        ov = v8s.iloc[i][gcol]
        nv = v9.iloc[i][gcol]
        if not is_empty_val(ov) and str(ov) != str(nv):
            ch += 1
    grp_change[gcol] = ch

# Self-consistency of labels in V9 under frozen V8 rules across all non-empty group rows
self_eco_mm = 0
for _, r in v9[v9["gdp_per_capita_yuan"].notna()].iterrows():
    if SG.assign_tercile_low_mid_high(float(r["gdp_per_capita_yuan"]), eco_c1, eco_c2, "低经济发展水平", "中经济发展水平", "高经济发展水平") != r["economic_group"]:
        self_eco_mm += 1
self_inc_mm = 0
for _, r in v9[v9["urban_income_yuan"].notna()].iterrows():
    if SG.assign_tercile_low_mid_high(float(r["urban_income_yuan"]), inc_c1, inc_c2, "低收入水平城市", "中收入水平城市", "高收入水平城市") != r["income_group"]:
        self_inc_mm += 1
self_ind_mm = 0
for _, r in v9[v9["second_industry_share"].notna()].iterrows():
    if v8_ind_label(float(r["second_industry_share"])) != r["industry_structure_group"]:
        self_ind_mm += 1
self_m_mm = 0
for _, r in v9[v9["population_m_pct"].notna()].iterrows():
    mval = float(r["population_m_pct"])
    lbl = "人口集聚型" if mval > 10 else ("人口外流型" if mval < -10 else "人口基本平衡型")
    if lbl != r["population_structure_group"]:
        self_m_mm += 1
# M pairing numeric consistency (pop_struct_perm/reg recompute equals population_m_pct within rounding)
pair_recalc_mm = 0
for _, r in v9[v9["pop_struct_perm_wan"].notna() & v9["pop_struct_reg_wan"].notna()].iterrows():
    rec_m = (float(r["pop_struct_perm_wan"]) - float(r["pop_struct_reg_wan"])) / float(r["pop_struct_reg_wan"]) * 100.0
    if abs(rec_m - float(r["population_m_pct"])) > 0.01:
        pair_recalc_mm += 1

NBS_MAP = {
    "北京": "东部", "天津": "东部", "河北": "东部", "上海": "东部", "江苏": "东部", "浙江": "东部", "福建": "东部", "山东": "东部", "广东": "东部", "海南": "东部",
    "山西": "中部", "安徽": "中部", "江西": "中部", "河南": "中部", "湖北": "中部", "湖南": "中部",
    "内蒙古": "西部", "广西": "西部", "重庆": "西部", "四川": "西部", "贵州": "西部", "云南": "西部", "西藏": "西部", "陕西": "西部", "甘肃": "西部", "青海": "西部", "宁夏": "西部", "新疆": "西部",
    "辽宁": "东北", "吉林": "东北", "黑龙江": "东北",
}
nbs_mm = 0
for _, r in v9.iterrows():
    pr = str(r["province"])
    exp_reg = next((v for k, v in NBS_MAP.items() if pr.startswith(k)), None)
    if exp_reg != r["region_official"]:
        nbs_mm += 1

hard_gates = {
    "existing_v8_nonnull_cell_changes_total": changed_existing_nonnull,
    "existing_v8_group_label_changes": grp_change,
    "frozen_cutpoint_self_consistency_mismatches": {
        "economic": self_eco_mm, "income": self_inc_mm, "industry": self_ind_mm, "population": self_m_mm,
    },
    "population_m_pair_recalc_mismatches_over_0p01pct": pair_recalc_mm,
    "nbs_region_mismatches": nbs_mm,
    "v8_cutpoint_sanity_mismatches_before_fill": {"economic": eco_mismatch_v8, "income": inc_mismatch_v8, "industry": ind_mismatch_v8, "population": m_mismatch_v8},
}
hard_gates_all_zero = (
    changed_existing_nonnull == 0
    and all(v == 0 for v in grp_change.values())
    and self_eco_mm == 0 and self_inc_mm == 0 and self_ind_mm == 0 and self_m_mm == 0
    and pair_recalc_mm == 0 and nbs_mm == 0
)
assert hard_gates_all_zero, f"HARD GATES NOT ALL ZERO: {hard_gates}"

# Coverage summary before vs after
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


before_s = stats_df(v8s)
after_s = stats_df(v9)

# Save outputs (exact 52 cols, types consistent with V8 CSV)
csv_p = os.path.join(OUT_DIR, "city_master_v9_candidate.csv")
pq_p = os.path.join(OUT_DIR, "city_master_v9_candidate.parquet")
v9.to_csv(csv_p, index=False, encoding="utf-8-sig")
pq.write_table(__import__("pyarrow").Table.from_pandas(v9, preserve_index=False), pq_p)
ev_csv = os.path.join(OUT_DIR, "sixdim_v9_fill_evidence.csv")
ev_pq = os.path.join(OUT_DIR, "sixdim_v9_fill_evidence.parquet")
ev_df.to_csv(ev_csv, index=False, encoding="utf-8-sig")
pq.write_table(__import__("pyarrow").Table.from_pandas(ev_df, preserve_index=False), ev_pq)

report = {
    "built_at_utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
    "version": "CITY-MASTER-V9-CANDIDATE-PHASE10-DEC26 (independent candidate, V8 production untouched)",
    "v8_baseline": "CITY-MASTER-V1-2f1ffdd041fe (V8)",
    "frozen_v8_cutpoints_used_for_new_value_labels": {
        "economic": [eco_c1, eco_c2], "income": [inc_c1, inc_c2], "industry_nonres_q25_q75": [ind_q25, ind_q75],
        "population_fixed_pct": [-10.0, 10.0],
        "why_frozen": "冻结V8切点为新增补值打标可保证既有非空分组标签零回归（满足硬门禁）；V8原规则为动态样本分位，是否改回动态重算切点属甲方Q2决策项，未确认前V9候选以冻结切点自洽呈现。",
    },
    "hard_gates": hard_gates,
    "hard_gates_all_zero": hard_gates_all_zero,
    "before_v8": before_s,
    "after_v9_candidate": after_s,
    "delta_coverage": {
        "gdp_per_capita_newly_filled_cities": before_s["economic_missing"] - after_s["economic_missing"],
        "income_newly_filled_cities": before_s["income_missing"] - after_s["income_missing"],
        "industry_newly_filled_cities": before_s["industry_missing"] - after_s["industry_missing"],
        "population_m_newly_paired_cities": before_s["population_m_missing"] - after_s["population_m_missing"],
        "all_six_complete_cities_gain": after_s["all_six_complete_cities"] - before_s["all_six_complete_cities"],
        "evidence_rows_count": int(len(ev_df)),
    },
    "explicitly_not_filled_and_why": [
        {"item": "榆林市人口M配对（C类第3城）", "reason": "已实测核验榆林市政府2024年公报与2025年公报原文：两版公报均只公布常住人口（2024为361.65万人）而未公布户籍人口（2025公报全文0次提及‘户籍’）；2024户籍仅见于非政府转载指向《中国人口和就业统计年鉴2025》，未经官方年鉴原表核实，按纪律不拿转载值硬填，保留缺失列入正式年鉴渠道申请。"},
        {"item": "城市规模42城缺口", "reason": "属住建部2022表2-2固有口径限制与代理口径冻结纪律：严禁用全市常住或城镇人口冒充城区人口，V9保持V8原42城缺失与规模分组零改动。"},
        {"item": "人均GDP其余14城与收入其余14城/二产其余13城", "reason": "本轮对已缓存18,782份官方文件离线深挖716份公报并定向核查三亚/海口/包头/台州/阜新/成都等官方公报后，未在官方原文中取得满足同年/全市/直接公布口径且无冲突的新值（如三亚、海口官方公报正文为图片版或动态加载未取到可核文字原句；成都主站目录返回HTTP 412防护按纪律停采不重试；内江/萍乡后续公报只公布增速不公布绝对额，不以增速倒推）。保留缺失并附核查边界。"},
        {"item": "三沙市等特殊单位", "reason": "三沙等部分地级单位统计公报不公开或口径特殊，保留缺失不估算。"},
    ],
    "evidence_file": ev_csv,
    "master_csv": csv_p,
    "master_parquet": pq_p,
}
with open(os.path.join(OUT_DIR, "sixdim_v9_hard_gate_report.json"), "w", encoding="utf-8") as f:
    json.dump(report, f, ensure_ascii=False, indent=2)
print("SIXDIM_V9_DONE", json.dumps({"hard_gates_all_zero": hard_gates_all_zero, "before": before_s, "after": after_s, "delta": report["delta_coverage"]}, ensure_ascii=False, indent=2), flush=True)
