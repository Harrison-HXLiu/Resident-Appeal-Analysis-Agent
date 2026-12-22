from __future__ import annotations

from national_agent.phase42 import research


def test_master_row_six_chips_non_empty_with_years_and_basis():
    row = {
        "reporting_city_id": "370200", "city_name": "青岛市",
        "city_size_pop_wan": "1013.4", "city_size_group_4": "超大及特大城市",
        "gdp_per_capita_yuan": "138900", "gdp_per_capita_year": "2024", "gdp_per_capita_basis": "official_published",
        "urban_income_yuan": "68800", "urban_income_year": "2024",
        "second_industry_share": "35.1", "third_industry_share": "63.6", "industry_share_year": "2024",
        "industry_structure_group": "服务业主导型",
        "population_m_pct": "19.42", "pop_struct_year": "2024", "population_structure_group": "人口集聚型",
        "region_official": "东部", "resource_city_2013": "YES",
    }
    a = research.attributes(row)
    for k in ("城市规模", "人均GDP", "城镇人均可支配收入", "产业结构", "人口结构", "区域位置"):
        assert a[k], f"chip {k} must be non-empty"
    assert "超大及特大城市" in a["城市规模"] and "代理" in a["城市规模"]
    assert "138,900" in a["人均GDP"] and "2024" in a["人均GDP"] and "官方公布" in a["人均GDP"]
    assert "68,800" in a["城镇人均可支配收入"] and "城镇" in a["城镇人均可支配收入"]
    assert "35.1%" in a["产业结构"] and "2024" in a["产业结构"]
    assert "19.42%" in a["人口结构"] and "2024" in a["人口结构"]
    assert a["区域位置"] == "东部" and a["资源型城市"] == "2013 名单"

    derived = dict(row, gdp_per_capita_basis="derived_same_year_official")
    assert "同年官方值计算" in research.attributes(derived)["人均GDP"]


def test_missing_and_v94_fallback_never_emit_nan_or_none():
    v94 = {
        "reporting_city_id": "650100", "city_name": "测试市",
        "city_size_group_2022": "Ⅱ型大城市", "gdp_per_capita_yuan": "", "gdp_per_capita_year": "",
        "urban_income_yuan": "nan", "second_industry_share": "31.2", "second_industry_share_year": "2024",
        "third_industry_share": "", "region_official": "西部", "resource_city_2013": "NO",
        "population_m_pct": "", "population_m": "",
    }
    a = research.attributes(v94)
    assert a["城市规模"] == "Ⅱ型大城市（2022 代理）"
    assert a["人均GDP"] == "" and a["城镇人均可支配收入"] == "" and a["人口结构"] == ""
    assert "31.2%" in a["产业结构"]
    assert "资源型城市" not in a
    for v in a.values():
        assert "nan" not in v.lower() and "none" not in v.lower()
