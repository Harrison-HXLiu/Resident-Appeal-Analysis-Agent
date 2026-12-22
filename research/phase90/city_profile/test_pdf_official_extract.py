from __future__ import annotations

import re

from pdf_official_extract import clean_pdf_text, extract_official_pdf_candidates, extract_registered_pop_extended


def _synthetic_pages() -> list[str]:
    p1 = (
        "— 1 —\n"
        "2025 年测试市国民经济和社会发展统计公报\n"
        "测试市统计局\n"
        "全年全市实现地区生产总值（GDP）[2]3000.00 亿元，比上年增长5.0%。"
        "其中，第一产业增加值200.00 亿元，增长3.0%；第二产业增加\n值900.00亿元，增长4.5%；第三产业增加值1900.00 亿元，增长5.5%。\n"
        "年末常住人口500.0 万人，比上年末增加2.0万人。全市户籍总人\n口400.0万人。\n"
        "城镇居民人均可支配收\n入60000元，增长4.0%，农村居民人均可支配收入25000元。\n"
        "人均地区生\n产总值60000 元。\n"
    )
    filler = "全年坚持稳中求进工作总基调，扎实推进高质量发展，持续改善公共服务供给，社会大局保持和谐稳定。" * 32
    p2 = (
        "— 2 —\n"
        + filler + "\n"
        "补充说明：三次产业结构为6.7:30.0:63.3。\n"
        "分县（区）汇总：第一产业增加值100.0亿元，第二产业增加值200.0亿元，第三产业增加值300.0亿元。\n"
    )
    return [p1, p2]


def test_clean_pdf_text_joins_cjk_wraps_and_strips_page_numbers():
    t = clean_pdf_text(_synthetic_pages())
    assert "第二产业增加值900.00" in t
    assert "人均地区生产总值60000" in t
    assert "户籍总人口400.0" in t
    assert "— 2 —" not in t


def test_extract_official_pdf_candidates_closure_and_values():
    rows, meta = extract_official_pdf_candidates(
        _synthetic_pages(), url="https://tjj.example.gov.cn/2025.pdf",
        city_id="370999", city_name="测试市", task_id="test1", retrieved_at="2026-12-22T00:00:00Z",
    )
    assert meta["city_matches"] and meta["title_year"] == 2025
    by = {}
    for r in rows:
        by.setdefault((r["metric"], r["reference_year"]), r["value"])
    assert by[("gdp_yi", 2025)] == 3000.0
    assert by[("first_industry_value_yi", 2025)] == 200.0
    assert by[("second_industry_value_yi", 2025)] == 900.0
    assert by[("third_industry_value_yi", 2025)] == 1900.0
    # Non-closing district triple (100/200/300) must not overwrite citywide triple
    assert by[("first_industry_value_yi", 2025)] != 100.0
    assert by[("urban_income_yuan", 2025)] == 60000.0  # never rural 25000
    assert by[("gdp_per_capita_yuan", 2025)] == 60000.0
    assert by[("registered_pop_wan", 2025)] == 400.0
    assert by[("permanent_pop_wan", 2025)] == 500.0
    for r in rows:
        assert r["source_url"].startswith("https://")


def test_wrong_city_page_rejected():
    rows, meta = extract_official_pdf_candidates(
        ["2025 年另一个市国民经济和社会发展统计公报\n另一个市统计局\n全年地区生产总值100亿元。" * 20],
        url="https://tjj.example.gov.cn/other.pdf", city_id="110000", city_name="北京市",
        task_id="t2", retrieved_at="2026-12-22T00:00:00Z",
    )
    assert rows == [] and meta["city_matches"] is False


def test_household_count_never_mistaken_for_population():
    s = "年末户籍人口总户数155.5 万户，总人口426.2万人，其中，男性210.8万人。"
    r = extract_registered_pop_extended(s, 2025)
    assert r is not None and abs(r["value"] - 426.2) < 1e-6 and r["pattern"] == "households_then_total_pop"
    s2 = "户籍人口总户数85.0万户，无总人口数表述。"
    assert extract_registered_pop_extended(s2, 2025) is None
