from __future__ import annotations

from pathlib import Path

from official_bulletin_harvest import (
    city_matches_page,
    extract_candidates_from_text,
    html_to_text_and_title,
    load_rules,
)


def _html_doc(body_inner: str, title: str = "某市2024年国民经济和社会发展统计公报") -> bytes:
    return f"<html><head><meta charset='utf-8'><title>{title}</title></head><body><script>var x=1;</script><p>{body_inner}</p></body></html>".encode("utf-8")


def test_html_to_text_and_city_gate():
    raw = _html_doc("青州市2024年末全市常住人口为91.2万人，年末全市户籍人口为89.5万人。" + "统计内容。" * 400)
    text, title, kind = html_to_text_and_title(_html_doc("青州市2024年末全市常住人口为91.2万人，年末全市户籍人口为89.5万人。" + "统计内容。" * 400, "青州市2024年国民经济和社会发展统计公报"), "text/html; charset=utf-8", "http://tjj.example.gov.cn/a.html")
    assert kind == "html" and "青州市" in title and "var x" not in text
    assert city_matches_page(text, title, "青州市")
    assert not city_matches_page(text, title, "潍坊市")


def test_extraction_strict_values_and_years():
    rules = load_rules(Path(__file__).resolve().parents[3])
    body = (
        "全年实现地区生产总值2300.5亿元。第一产业增加值100.0亿元，第二产业增加值900.0亿元，第三产业增加值1300.5亿元。"
        "年末全市常住人口为253.9万人。年末全市户籍人口为268.5万人。"
        "全年城镇居民人均可支配收入为64895元，农村居民人均可支配收入为35119元。"
        "全市人均地区生产总值为90769元（按年平均汇率折算为12708美元）。"
        + "其他说明文字补充篇幅。" * 200
    )
    raw = _html_doc(body, "丽水市2025年国民经济和社会发展统计公报")
    text, title, _ = html_to_text_and_title(raw, "text/html", "http://tjj.example.gov.cn/ls.html")
    task = {"task_id": "t1", "url": "http://tjj.example.gov.cn/ls.html", "city_id": "331100", "city_name": "丽水市", "source_org_hint": "丽水市统计局"}
    cands = extract_candidates_from_text(text, title, task, rules, "2026-12-22T00:00:00+00:00")
    by = {(c["metric"], c["reference_year"]): c for c in cands}
    assert by[("registered_pop_wan", 2025)]["value"] == 268.5
    assert by[("permanent_pop_wan", 2025)]["value"] == 253.9
    assert by[("urban_income_yuan", 2025)]["value"] == 64895
    assert ("urban_income_yuan", 2025) in by and all(v["value"] != 35119 for (m, y), v in by.items() if m == "urban_income_yuan")
    assert by[("gdp_per_capita_yuan", 2025)]["value"] == 90769  # not USD 12708
    # industry values sum 2300.5 closes with GDP 2300.5 -> accepted at 2025
    assert by[("second_industry_value_yi", 2025)]["value"] == 900.0


def test_bad_year_industry_rejected():
    rules = load_rules(Path(__file__).resolve().parents[3])
    # p1+p2+p3 = 2000 but page GDP = 5000 -> closure fails, must NOT ingest values
    body = ("全年实现地区生产总值5000亿元。第一产业增加值100亿元，第二产业增加值900亿元，第三产业增加值1000亿元。"
            + "正文填充。" * 200)
    task = {"task_id": "t2", "url": "http://a.gov.cn/x.html", "city_id": "370700", "city_name": "潍坊市", "source_org_hint": None}
    cands = extract_candidates_from_text(body, "潍坊市2024年国民经济和社会发展统计公报", task, rules, "2026-12-22T00:00:00+00:00")
    assert not any(c["metric"].endswith("_industry_value_yi") for c in cands)
