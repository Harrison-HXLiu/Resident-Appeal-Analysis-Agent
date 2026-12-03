from __future__ import annotations

import datetime as dt
import json
from pathlib import Path

import pytest

from national_agent.phase2.cleaning import (
    CORE_FIELDS,
    RULE_IDS,
    clean_field,
    clean_row,
    inspect_field,
    quality_impact,
)
from national_agent.phase2.standard import CORE_FIELDS as STANDARD_CORE_FIELDS
from national_agent.phase2.validity import (
    audit_date_from_config,
    derive_validity,
    validity_impact,
)


ROOT = Path(__file__).resolve().parents[1]


def test_core_fields_and_rule_ids_match_standard_contract() -> None:
    assert CORE_FIELDS == STANDARD_CORE_FIELDS
    config = json.loads((ROOT / "configs" / "rads_v1.json").read_text(encoding="utf-8"))
    configured = {rule["rule_id"] for rule in config["rules"]}
    assert RULE_IDS <= configured


def test_clean_field_normalizes_unicode_html_controls_and_blank_lines_without_truncation() -> None:
    raw = "  Ａ&amp;\x00B\u0085\n\n\nC  "
    result = inspect_field(raw, "content", {"max_length": 2})
    assert result["value"] == "A&B\n\nC"
    assert result["length_before"] > result["length_after"]
    assert result["length_after"] == len(result["value"])
    assert "html_cleaned" in result["flags"]
    assert "control_characters_removed" in result["flags"]
    assert "blank_lines_collapsed" in result["flags"]
    assert "length_limit_exceeded" in result["flags"]
    assert "RADS-TXT-010" in result["rule_ids"]


def test_clean_field_flags_encoding_damage_without_lossy_repair() -> None:
    raw = "cafÃ© text"
    result = inspect_field(raw, "content")
    assert result["value"] == raw
    assert "mojibake" in result["flags"]
    assert "RADS-TXT-008" in result["rule_ids"]
    replacement = inspect_field("bad\ufffdtext", "content")
    assert "encoding_replacement_character" in replacement["flags"]


@pytest.mark.parametrize(
    ("value", "semantic", "rule_id"),
    [
        (None, "null", "RADS-MISS-001"),
        ("", "empty", "RADS-MISS-002"),
        ("   ", "whitespace", "RADS-MISS-003"),
        ("N/A", "placeholder", "RADS-MISS-004"),
    ],
)
def test_missing_semantics_are_distinct(value: object, semantic: str, rule_id: str) -> None:
    result = inspect_field(value, "content")
    assert result["value"] is None
    assert result["missing_semantic"] == semantic
    assert rule_id in result["rule_ids"]


def test_date_cleaning_uses_config_audit_date_and_preserves_precision_status() -> None:
    rules = {
        "audit_date": "2026-12-01",
        "fields": [{"name": "post_date", "type": "date"}],
    }
    valid = inspect_field("2026-11-30", "post_date", rules)
    assert valid["value"] == dt.date(2026, 11, 30)
    assert valid["temporal"]["precision"] == "date"
    ambiguous = inspect_field("2026-11", "post_date", rules)
    assert ambiguous["value"] is None
    assert ambiguous["temporal"]["status"] == "ambiguous"
    future = inspect_field("2026-12-02", "post_date", rules)
    assert "future_post_date" in future["flags"]
    assert "RADS-DATE-005" in future["rule_ids"]


def test_derive_validity_supports_rads_core_fields_and_merges_flags() -> None:
    row = {
        "city_code": "320100",
        "city": "南京市",
        "post_date": dt.date(2026, 11, 30),
        "title": "[手机号]",
        "content": "脱敏正文",
        "reply_date": dt.date(2026, 12, 1),
        "reply": "脱敏回复",
        "dept": "某部门",
        "quality_flags": ["existing_flag"],
    }
    original_content = row["content"]
    result = derive_validity(row, "2026-12-01")
    assert result["valid_for_text_analysis"] is True
    assert result["valid_for_time_statistics"] is True
    assert result["valid_for_city_statistics"] is True
    assert result["valid_for_reply_statistics"] is True
    assert result["eligible_for_public_case"] is True
    assert row["quality_flags"] == sorted({"existing_flag", *result["quality_flags"]})
    assert row["content"] == original_content


def test_derive_validity_rejects_future_and_reply_before_message() -> None:
    row = {
        "city_code": "320100",
        "city": "南京市",
        "post_date": "2026-12-02",
        "content": "正文",
        "reply_date": "2026-12-01",
        "reply": "回复",
    }
    result = derive_validity(row, "2026-12-01")
    assert result["valid_for_time_statistics"] is False
    assert result["valid_for_reply_statistics"] is False
    assert result["eligible_for_public_case"] is False
    assert "future_message_date" in row["quality_flags"]
    assert "future_reply_date" not in row["quality_flags"]
    assert "reply_before_message" in row["quality_flags"]


def test_derive_validity_handles_ambiguous_missing_city_and_pii() -> None:
    row = {
        "city_code": "unknown",
        "city": "unknown",
        "post_date": "2026-11",
        "content": "联系电话13800138000",
        "quality_flags": ["pii_phone"],
    }
    result = derive_validity(row, "2026-12-01")
    assert result["valid_for_text_analysis"] is True
    assert result["valid_for_time_statistics"] is False
    assert result["valid_for_city_statistics"] is False
    assert result["valid_for_reply_statistics"] is False
    assert result["eligible_for_public_case"] is False
    assert "post_date_ambiguous" in row["quality_flags"]
    assert "unknown_city" in row["quality_flags"]


def test_city_statistics_use_internal_city_key_without_changing_official_code() -> None:
    row = {
        "post_date": "2026-11-30",
        "content": "正文",
        "city": "南京市",
        "city_code": "unknown",
        "internal_city_id": "city_internal_3201",
    }
    result = derive_validity(row, "2026-12-01")
    assert result["valid_for_city_statistics"] is True
    assert result["eligible_for_public_case"] is True
    assert row["city_code"] == "unknown"

    first_present_unknown = {
        "post_date": "2026-11-30",
        "content": "正文",
        "city": "南京市",
        "city_code": "unknown",
        "internal_city_id": "unknown",
        "source_city_code": "city_internal_3201",
    }
    assert derive_validity(first_present_unknown, "2026-12-01")["valid_for_city_statistics"] is False


@pytest.mark.parametrize(
    "flag",
    ["phone", "landline", "id_card", "email", "account", "name", "address", "long_number", "url", "pii_detected"],
)
def test_public_case_blocks_both_privacy_flag_vocabularies(flag: str) -> None:
    row = {
        "post_date": "2026-11-30",
        "content": "脱敏正文",
        "city_code": "320100",
        "city": "南京市",
        "quality_flags": [flag],
    }
    result = derive_validity(row, "2026-12-01")
    assert result["valid_for_text_analysis"] is True
    assert result["eligible_for_public_case"] is False


def test_audit_date_must_come_from_configuration() -> None:
    assert audit_date_from_config({"audit_date": "2026-12-01"}) == dt.date(2026, 12, 1)
    assert audit_date_from_config({"observation": {"audit_date": "2026-12-02"}}) == dt.date(2026, 12, 2)
    with pytest.raises(ValueError, match="configuration"):
        audit_date_from_config({})
    row = {"post_date": "2026-12-02", "content": "正文", "city_code": "320100", "city": "南京市"}
    assert derive_validity(row, audit_date_from_config({"audit_date": "2026-12-01"}))["valid_for_time_statistics"] is False


def test_clean_row_returns_copy_and_never_truncates_formal_text() -> None:
    row = {"content": "  Ａ  ", "title": None, "quality_flags": "old"}
    cleaned = clean_row(row, {"max_length": 0})
    assert cleaned["content"] == "A"
    assert cleaned["title"] is None
    assert cleaned["quality_flags"] == sorted({"old", "missing_title", "length_limit_exceeded", "whitespace_normalized"})
    assert row == {"content": "  Ａ  ", "title": None, "quality_flags": "old"}


def test_clean_row_preserves_complex_extensions_and_cleans_scalar_extensions() -> None:
    row = {"content": "正文", "embedding": [0.1, 0.2], "pii_flags": ["pii_phone"], "message_date": "2026-11-30"}
    rules = {
        "audit_date": "2026-12-01",
        "fields": [
            {"name": "embedding", "type": "list<float>"},
            {"name": "pii_flags", "type": "list<string>"},
            {"name": "message_date", "type": "date"},
        ],
    }
    cleaned = clean_row(row, rules)
    assert cleaned["embedding"] == [0.1, 0.2]
    assert cleaned["pii_flags"] == ["pii_phone"]
    assert cleaned["message_date"] == dt.date(2026, 11, 30)


def test_quality_impact_accepts_real_row_iterators_and_reports_counts_only() -> None:
    rows = iter(
        [
            {"content": "Ａ", "title": None},
            {"content": "bad\ufffdtext", "title": "ok"},
            {"content": "   ", "title": "ok"},
        ]
    )
    result = quality_impact(rows)
    assert result["rows"] == 3
    assert result["fields"]["content"]["present"] == 3
    assert result["fields"]["content"]["missing"] == 1
    assert result["fields"]["content"]["changed"] == 2
    assert result["flags"]["encoding_replacement_character"] == 1
    assert result["missing_semantics"]["whitespace"] == 1
    assert "RADS-TXT-009" in result["rule_ids"]


def test_validity_impact_reports_task_rates_without_record_content() -> None:
    rows = [
        {"post_date": "2026-11-30", "content": "正文", "city_code": "320100", "city": "南京市"},
        {"post_date": None, "content": None, "city_code": "unknown", "city": "unknown"},
    ]
    result = validity_impact(iter(rows), "2026-12-01")
    assert result["rows"] == 2
    assert result["counts"]["valid_for_text_analysis"] == 1
    assert result["rates"]["valid_for_time_statistics"] == 0.5
    assert result["counts"]["eligible_for_public_case"] == 1
