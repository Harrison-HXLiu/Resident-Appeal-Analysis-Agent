import json
from fastapi import HTTPException
import pytest

from backend.app.services import city_summary as summary

FACTS = dict(scope=["甲"], start=2025, periods=["2025-Q1"], quarter="2025-Q1",
             classified=200, l2=[dict(name="甲事项", id="A", count=100, pct=50)])
ROWS = summary.evidence(FACTS, {"A": {"投诉": 40, "建议": 40}})
DRAFT = {"summary": "甲事项中，投诉占50%，与建议相同。", "evidence_ids": ["E3"]}


def test_denominator_and_missing():
    assert "投诉占50.00%" in ROWS["E3"]["text"]
    assert "80/100" in ROWS["E3"]["source"]
    assert len(summary.evidence(FACTS, {"A": {"投诉": 79}})) == 2
    assert len(summary.evidence(FACTS, {"A": {"建议": 101}})) == 2
    assert summary.build(FACTS, {}, None)["calls"] == 0


@pytest.mark.parametrize("draft", [
    {"summary": "无来源", "evidence_ids": ["E4"]},
    {"summary": "投诉占51%", "evidence_ids": ["E3"]},
    {"summary": "投诉有50条", "evidence_ids": ["E3"]},
    {"summary": "投诉占50%", "evidence_ids": ["E1"]},
    {"summary": "", "evidence_ids": ["E3"]},
])
def test_block_incorrect_references(draft):
    with pytest.raises(ValueError):
        summary.render(draft, ROWS, "2025-Q1")


def test_review_retry_and_cache(tmp_path):
    writer = DRAFT
    answers = iter([writer, {"pass": False, "issues": ["重写"]}, writer, {"pass": True, "issues": []}])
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



def test_complete_narrative_and_independent_evidence():
    rows = dict(ROWS, E4=dict(topic="乙事项", text="乙事项中咨询占60.00%"))
    text = "甲事项投诉占50%，乙事项咨询占60％，两类治理需求不同。\n\n这不能说明居民负担更大。"
    draft = dict(summary=text, evidence_ids=["E3", "E4"])
    assert summary.render(draft, rows, "2025-Q1") == draft


def test_reviewer_rejects_misattribution():
    draft = dict(summary="甲事项有50%的留言属于咨询。", evidence_ids=["E3"])
    answers = iter([draft, {"pass": False, "issues": ["50%为投诉而非咨询"]}] * 2)
    result = summary.build(FACTS, ROWS, lambda *_: json.dumps(next(answers)))
    assert result["status"] == "fallback" and not result["summary"]



def test_quarter_labels_units_and_original_delta():
    assert summary.quantities("47个可比城市，50％") == summary.quantities("47 城，50.00%")
    assert summary.quantities("3.62和3.47个百分点") == {"3.62个百分点", "3.47个百分点"}
    rows = {"E1": {"text": "2024-Q4至2025-Q1，增加3.62个百分点"}}
    draft = dict(summary="较2024年第四季度增加3.62个百分点。", evidence_ids=["E1"])
    assert summary.render(draft, rows, "2025-Q1") == draft
    with pytest.raises(ValueError):
        summary.render(dict(draft, summary="增加3.61个百分点"), rows, "2025-Q1")
