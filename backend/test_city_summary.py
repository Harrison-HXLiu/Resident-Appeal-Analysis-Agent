import json
from fastapi import HTTPException
import pytest

from backend.app.services import city_summary as summary

FACTS = dict(scope=["甲"], start=2025, periods=["2025-Q1"], quarter="2025-Q1",
             classified=200, l2=[dict(name="甲事项", id="A", count=100, pct=50)])
ROWS = summary.evidence(FACTS, {"A": {"投诉": 40, "建议": 40}})
DRAFT = {"core": {"ids": ["E2"], "insight": "可进一步区分表达性质。"}}


def test_denominator_and_missing():
    assert "投诉占50.00%" in ROWS["E3"]["text"]
    assert "80/100" in ROWS["E3"]["source"]
    assert len(summary.evidence(FACTS, {"A": {"投诉": 79}})) == 2
    assert len(summary.evidence(FACTS, {"A": {"建议": 101}})) == 2
    assert summary.build(FACTS, {}, None)["calls"] == 0


@pytest.mark.parametrize("part", [
    {"ids": ["E4"], "insight": "甲"}, {"ids": ["E1"], "insight": "50%"},
    {"ids": ["E1", "E1"], "insight": "甲"}, {"ids": [], "insight": "甲"},
])
def test_block_incorrect_references(part):
    with pytest.raises(ValueError):
        summary.render({"core": part}, ROWS)


def test_review_retry_and_cache(tmp_path):
    answers = iter([DRAFT, {"pass": False, "issues": ["重写"]}, DRAFT, {"pass": True, "issues": []}])
    path = summary.cache_path(tmp_path/"test.txt", "110000")
    result = summary.generate(path, FACTS, ROWS, lambda *_: json.dumps(next(answers)))
    assert result["calls"] == 4 and result["status"] == "reviewed"
    assert summary.generate(path, FACTS, ROWS, None) == result
    assert summary.cache_path(tmp_path/"test.txt", "120000") != path


def test_fallback():
    def unavailable(*args):
        raise HTTPException(502)
    assert summary.build(FACTS, ROWS, unavailable)["status"] == "fallback"
    assert summary.build(FACTS, ROWS, lambda *_: "bad")["calls"] == 2


def test_scope():
    annual = dict(FACTS, quarter=None, reference={"甲事项": 40})
    assert "含本市" in summary.evidence(annual, {})["E3"]["text"]
    pack = {"part3_features": {"display": {"label": "可比城市等权", "items": [
        dict(l2_name="甲事项", city_share_pct=50, reference_share_pct=30)]}},
        "part5_changes": {"status": "UNAVAILABLE"}}
    assert "可比城市等权" in summary.evidence(FACTS, {}, pack)["E3"]["text"]



def test_no_cross_topic_gap_claim():
    rows = summary.evidence(dict(FACTS, quarter=None, reference={"甲事项": 40}), {})
    assert "高于" in rows["E3"]["text"]
    with pytest.raises(ValueError):
        summary.render({"core": {"ids": ["E3"], "insight": "乙事项的相对差距更大。"}}, rows)
