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
    with pytest.raises(HTTPException):
        r.facts(store,2024,2024)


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
