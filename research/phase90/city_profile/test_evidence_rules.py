from __future__ import annotations

from evidence_rules import (
    extract_gdp_per_capita,
    extract_industry_shares,
    extract_industry_values,
    extract_permanent_pop,
    extract_registered_pop,
    extract_urban_and_rural_income,
)


def test_gdp_per_capita_yuan_only_no_usd():
    s = "三次产业结构为5.6:35.4:59.0。按常住人口计算，全市人均地区生产总值为90769元（按年平均汇率折算为12708美元），比上年增长6.1%。"
    r = extract_gdp_per_capita(s, 2025)
    assert r and r["value"] == 90769 and r["unit"] == "元/人"


def test_income_pair_and_excludes_rural_only():
    pair = "全年全体居民人均可支配收入52979元，按常住地分，城镇居民和农村居民人均可支配收入分别为64895元和35119元，增长5.3%。"
    r = extract_urban_and_rural_income(pair, 2025)
    assert r and r["urban"] == 64895 and r["rural"] == 35119
    r_only = extract_urban_and_rural_income("农村居民人均可支配收入23473元，增长5.6%。", 2025)
    assert r_only is None
    r_all = extract_urban_and_rural_income("全市居民人均可支配收入35399元，增长5.2%。", 2025)
    assert r_all is None


def test_shares_not_growth_rates():
    s = "第一产业增加值529.04亿元，增长4.5%；第二产业增加值2766.17亿元，增长5.1%；第三产业增加值4710.37亿元，增长4.7%。第一产业增加值占地区生产总值比重为6.6%，第二产业增加值占地区生产总值比重为34.6%，第三产业增加值占地区生产总值比重为58.8%。"
    sh = extract_industry_shares(s, 2025)
    assert sh and (sh["first"], sh["second"], sh["third"]) == (6.6, 34.6, 58.8)
    # growth-only sentence must yield None
    assert extract_industry_shares("第一产业增长4.5%，第二产业增长5.1%，第三产业增长4.7%。", 2025) is None
    v = extract_industry_values(s, 2025)
    assert v and abs(v["sum"] - 8005.58) < 1e-6


def test_lishui_triple_and_values():
    s = "分产业看，第一、二、三产业增加值分别为128.8亿元、815.6亿元和1356.9亿元，分别增长4.6%、5.6%和7.0%。三次产业结构为5.6:35.4:59.0。"
    v = extract_industry_values(s, 2025)
    assert v and (v["first"], v["second"], v["third"]) == (128.8, 815.6, 1356.9)
    sh = extract_industry_shares(s, 2025)
    assert sh and (sh["first"], sh["second"], sh["third"]) == (5.6, 35.4, 59.0)


def test_pop_total_vs_urban_cross_check_and_reg():
    s_jc = "据2025年1%人口抽样调查，年末全市常住总人口为215.00万人，比上年末减少0.76万人，其中城镇常住人口146.79万人，占总人口比重为68.27%。年末全市户籍人口218.3万人。"
    p = extract_permanent_pop(s_jc, 2025)
    assert p and p["value"] == 215.0
    reg = extract_registered_pop(s_jc, 2025)
    assert reg and reg["value"] == 218.3 and reg["year"] == 2025

    s_cc = "年末全市总人口为910.50万人，跨市净流入6.42万人。其中，城镇常住人口629.65万人，占总人口比重（常住人口城镇化率）为69.15%。"
    pc = extract_permanent_pop(s_cc, 2025)
    assert pc and pc["value"] == 910.5
    # wrong ratio should reject total interpretation
    s_bad = s_cc.replace("69.15%", "50.00%")
    assert extract_permanent_pop(s_bad, 2025) is None


def test_municipality_pop_generic():
    s = "据2025年人口变动情况抽样调查，年末全市常住人口2480.3万人，比上年增加1.2万人。"
    r = extract_permanent_pop(s, 2025)
    assert r and r["value"] == 2480.3
