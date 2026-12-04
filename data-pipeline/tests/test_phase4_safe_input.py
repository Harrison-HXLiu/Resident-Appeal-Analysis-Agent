from __future__ import annotations

import json
from pathlib import Path

import pytest

from national_agent.phase4.safe_input import (
    STATUS_FLAGGED,
    STATUS_OK,
    STATUS_QUARANTINED,
    build_safe_model_input,
    load_quarantine_registry,
    scan_rows,
)


def _row(**values: str) -> dict[str, str]:
    return dict(values)


def test_clean_row_passes_with_stable_hash() -> None:
    row = _row(title_masked="小区停水三天", content_masked="请尽快恢复供水，谢谢")
    first = build_safe_model_input("msg_1", row, "llm_annotation")
    second = build_safe_model_input("msg_1", row, "llm_annotation")
    assert first.status == STATUS_OK
    assert first.usable
    assert first.text == "小区停水三天\n请尽快恢复供水，谢谢"
    assert first.input_hash == second.input_hash
    assert len(first.input_hash) == 64
    assert first.privacy_version


def test_phone_split_across_fields_is_caught_at_assembly() -> None:
    row = _row(title_masked="请拨打电话138", content_masked="1234 5678咨询供水问题")
    result = build_safe_model_input("msg_2", row, "llm_annotation")
    assert result.status == STATUS_FLAGGED
    assert not result.usable
    assert result.text == ""
    assert "phone" in result.flags


def test_each_field_alone_clean_but_json_boundary_flagged() -> None:
    row = _row(title_masked="联系电话：0571", content_masked="88886666 工作日在线")
    result = build_safe_model_input("msg_3", row, "manual_review")
    assert result.status == STATUS_FLAGGED
    assert "landline" in result.flags
    assert result.text == ""

def test_quarantine_registry_fails_closed() -> None:
    row = _row(title_masked="干净文本", content_masked="无敏感内容")
    result = build_safe_model_input("msg_4", row, "llm_annotation", quarantine_ids={"msg_4"})
    assert result.status == STATUS_QUARANTINED
    assert result.text == ""


def test_unknown_purpose_and_field_rejected() -> None:
    row = _row(title_masked="x")
    with pytest.raises(ValueError):
        build_safe_model_input("msg_5", row, "unknown_purpose")
    with pytest.raises(ValueError):
        build_safe_model_input("msg_5", row, "llm_annotation", requested_fields=["reply_subject"])


def test_classification_purpose_accepted() -> None:
    row = _row(title_masked="路灯不亮", content_masked="请维修")
    result = build_safe_model_input("msg_cls", row, "classification")
    assert result.status == STATUS_OK
    assert result.usable
    assert result.text == "路灯不亮\n请维修"


def test_flagged_result_never_contains_text() -> None:
    row = _row(title_masked="身份证号码110101199001011234请核验")
    result = build_safe_model_input("msg_6", row, "llm_annotation")
    assert result.status == STATUS_FLAGGED
    assert "110101199001011234" not in result.text
    assert result.text == ""


def test_scan_rows_summary_counts() -> None:
    rows = [
        _row(message_id="msg_a", title_masked="物业收费问题", content_masked="希望核查公示"),
        _row(message_id="msg_b", title_masked="手机138", content_masked="1234 5678 联系我"),
        _row(message_id="msg_c", title_masked="已隔离", content_masked="内容"),
    ]
    summary = scan_rows(rows, "embedding", quarantine_ids={"msg_c"})
    assert summary["total"] == 3
    assert summary["ok"] == 1
    assert summary["flagged_count"] == 1
    assert summary["quarantined_count"] == 1
    assert summary["flagged"][0]["message_id"] == "msg_b"
    assert "phone" in summary["flagged"][0]["flags"]


def test_registry_loader_reads_ids_and_ignores_blank(tmp_path: Path) -> None:
    path = tmp_path / "registry.jsonl"
    path.write_text(
        json.dumps({"message_id": "msg_x"}) + "\n\n" + json.dumps({"message_id": "msg_y"}) + "\n",
        encoding="utf-8",
    )
    ids = load_quarantine_registry(path)
    assert ids == frozenset({"msg_x", "msg_y"})
    assert load_quarantine_registry(tmp_path / "missing.jsonl") == frozenset()


def test_registry_loader_accepts_json_id_array(tmp_path: Path) -> None:
    path = tmp_path / "quarantine_ids.json"
    path.write_text(json.dumps(["msg_a", "msg_b"]) + "\n", encoding="utf-8")
    assert load_quarantine_registry(path) == frozenset({"msg_a", "msg_b"})
    path.write_text("[]\n", encoding="utf-8")
    assert load_quarantine_registry(path) == frozenset()
