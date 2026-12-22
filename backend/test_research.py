"""Run from repository root with python -m pytest backend/test_research.py."""
from types import SimpleNamespace
import sys
from pathlib import Path
import pytest
from fastapi import HTTPException
from backend.app.services import research as service


def test_plan_rejects_unknown_topic(monkeypatch):
    client = SimpleNamespace(get=lambda *_: {"data":{"cities":{}, "l1":{}, "l2":{}}})
    monkeypatch.setattr(service, "ask", lambda *_: '{"start":2017,"end":2025,"cities":[],"topics":["invented"]}')
    with pytest.raises(HTTPException):
        service.plan(client, "虚构主题")
    assert service.plan(client, "") == {"start":2017, "end":2025}


def test_cache_is_bound_to_release_and_question(monkeypatch, tmp_path):
    facts = {"release":"A","messages":123}
    monkeypatch.setattr(service, "ask", lambda *_: "123 条")
    assert service.generate(tmp_path, facts) == "123 条"
    monkeypatch.setattr(service, "ask", lambda *_: "9876 条")
    assert service.generate(tmp_path, facts) == "123 条"
    for data, q in [({"release":"B"}, ""), (facts, "专题")]:
        with pytest.raises(HTTPException):
            service.generate(tmp_path, data, q)


def test_masked_excerpts_stay_in_scope():
    base = dict(reporting_city_id="110000", quarter_effective="2025-Q2", v3_topic_l2_id="X")
    snippet = "请增设公共交通线路，方便居民出行。"
    rows = [dict(base, snippet=snippet+"13812345678"), dict(base, reporting_city_id="000000", snippet=snippet),
            dict(base, snippet=snippet)]
    client = SimpleNamespace(post=lambda *_: {"release_id":"A", "data":{"results":rows}})
    facts = dict(release="A", periods=["2025-Q2"], quarter=None, l2=[dict(name="交通", id="X")])
    assert [r["text"] for r in service.excerpts(client,"110000",facts)] == [snippet]


def test_aggregate_scope(monkeypatch):
    pl = pytest.importorskip("polars")
    sys.path.insert(0, str(Path(__file__).resolve().parents[1]/"data-pipeline/src"))
    from national_agent.phase42 import research as r
    monkeypatch.setattr(r, "profiles", lambda: {})
    store = SimpleNamespace(
        city=pl.DataFrame({r.CITY:["110000","120000"], "reporting_city_name":["甲","乙"]}),
        taxonomy=SimpleNamespace(l1_ids=["A"],l2_ids=["B"],l1_name=str,l2_name=str),
        cq=pl.DataFrame({r.CITY:["110000","110000","120000"],r.Q:["2025-Q1","2025-Q3","2025-Q1"],
             "messages":[12,8,6],"topic_ok_rows":[10,8,6],"observed_days":[5,3,2],"reply_date_present_rows":[2,1,0]}),
        cq_l2=pl.DataFrame({r.CITY:["110000","110000","120000"],r.Q:["2025-Q1","2025-Q3","2025-Q1"],
             "messages":[10,8,6],r.L1:["A"]*3,r.L2:["B"]*3}))
    year = r.facts(store,2025,2025,["110000"])
    assert (year["messages"],year["classified"],year["annual"][0]["quarters"]) == (20,18,2)
    assert r.facts(store,2025,2025,["110000"],quarter="2025-Q1")["messages"] == 12
    assert r.facts(store,2025,2025,topics=["A","B"])["matched"] == 24
    params = service.plan(None, "2025年上半年全国总报告")
    with pytest.raises(HTTPException):
        r.facts(store, **params)
    for name in ["cq", "cq_l2"]:
        frame = getattr(store, name)
        setattr(store, name, pl.concat([frame, frame.head(1).with_columns(pl.lit("2025-Q2").alias(r.Q))]))
    half = r.facts(store, **params)
    assert half["messages"] == 30 and half["classified"] == 26
    assert half["l1"][0]["details"][0]["count"] == 26
    assert half["reply_date_share"]["pct"] == 13.33
    with pytest.raises(HTTPException):
        r.facts(store,2024,2024)


def test_half_year_prompt(monkeypatch, tmp_path):
    calls = []
    def fake(prompt, data, limit):
        calls.append(data)
        assert "问计于民" in prompt and "结构特征" in prompt
        return "一、摘要\n关注住房。"
    monkeypatch.setattr(service, "ask", fake)
    assert "关注住房" in service.generate(tmp_path, {"half_year": True}, "2025年上半年全国总报告")
    assert len(calls) == 4
    assert "五、对策建议" in calls[-1]["已核对正文"]
    monkeypatch.setattr(service, "ask", lambda *args: "{}")
    result, omitted = service.repair_report("住房占99%。建议公开进度。", {"half_year": True}, "", 100)
    assert omitted and "建议公开进度" in result and "99%" not in result


def test_annual_change_and_constant_sample():
    pl = pytest.importorskip("polars")
    sys.path.insert(0, str(Path(__file__).resolve().parents[1]/"data-pipeline/src"))
    from national_agent.phase42 import research as r
    cq = pl.DataFrame({r.CITY:["110000"]*8+["120000"],
        r.Q:[f"{y}-Q{q}" for y in (2024,2025) for q in (1,2,3,4)]+["2025-Q1"],
        "topic_ok_rows":[10]*9, "observed_days":[85]*9})
    rows = cq.select(r.CITY,r.Q).with_columns(
        pl.Series(r.L1,["A"]*4+["B"]*4+["A"]),pl.Series(r.L2,["a"]*4+["b"]*4+["a"]),
        pl.lit(10).alias("messages"))
    store = SimpleNamespace(cq=cq,cq_l2=rows,
        taxonomy=SimpleNamespace(l2_name=str,l2_parent=str.upper,l1_name=str),
        cfg=SimpleNamespace(section=lambda _: {"min_messages_descriptive":30, "max_change_cards":4}))
    data = dict(periods=list(range(4)),days=340,classified=40,l2=[],l1=[{"id":"A"}],
        annual=[{"year":"2024"},{"year":"2025"}],start=2024,end=2025)
    r.annual_detail(store,data,"110000",rows.slice(4,4),2025)
    assert [x["diff_pp"] for x in data["changes"]] == [-100,100]
    r.add_trends(data,cq,rows,store.taxonomy)
    assert data["continuous_cities"] == 1
    assert data["annual"][1]["shares"]["A"] == 20
    assert data["annual"][1]["continuous_shares"]["A"] == 0
    data["periods"] = ["2025-Q1"]
    r.annual_detail(store,data,"110000",rows.slice(4,1),2025)
    assert not data["changes"] and data["comparison_note"]


def test_report_numeric_formats():
    facts = dict(start=2025, messages=1234567, l1=[dict(id="c55", pct=3.5)],
                 annual=[dict(year="2024", shares={"c55": 50.0})])
    assert not service.unverified_figures("2024—2025年，1,234,567条，3.50％和50%。", facts)
    assert service.unverified_figures("55%、5%、3.5个百分点、6倍", facts) == [
        "55%", "5%", "3.5个百分点", "6倍"]


def test_report_revision_uses_original_draft(monkeypatch, tmp_path):
    calls = []
    def ask(prompt, data, limit):
        calls.append(data)
        return "原有分析。\n增长了33%" if len(calls) == 1 else '{"1":"占比为3.50%"}'
    monkeypatch.setattr(service, "ask", ask)
    facts = {"l1": [{"pct": 3.5}]}
    assert service.generate(tmp_path, facts) == "原有分析。\n占比为3.50%"
    assert calls[1]["待修订段落"] == {"1": {"原段": "增长了33%", "未匹配": ["33%"]}}



def test_report_profile_figures_and_metadata():
    facts = {"attributes": {"产业结构": "二产 33.5%（2025）、三产 63.6%（2025）",
                            "城镇人均可支配收入": "71703.0元（2025）",
                            "城市规模": "特大（2022 代理）"}, "release": "build-9911"}
    assert not service.unverified_figures("2022年代理，2025年二产33.50%，三产63.6%，收入71,703元", facts)
    assert service.unverified_figures("9911条、71703%", facts) == ["9911条", "71703%"]



def test_no_unverified_paragraphs(monkeypatch, tmp_path):
    replies = iter(["有依据的段落。\n合计825条。", '{"1":"合计825条。"}'])
    monkeypatch.setattr(service, "ask", lambda *_: next(replies))
    result = service.generate(tmp_path, {"messages": 1029})
    assert "有依据的段落" in result and "825" not in result and "省略" in result
