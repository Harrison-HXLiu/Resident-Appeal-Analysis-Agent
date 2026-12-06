from __future__ import annotations

import copy
import datetime as dt
from pathlib import Path

import pyarrow as pa
import pytest

from national_agent.phase2.standard import (
    CORE_FIELDS, STANDARD_ARROW_SCHEMA, STANDARD_VERSION, StandardError,
    build_public_projection, build_standard_record, build_standard_table,
    load_standard, map_phase1_row, validate_standard_record,
)

ROOT = Path(__file__).resolve().parents[1]


@pytest.fixture
def standard():
    return load_standard(ROOT)


@pytest.fixture
def row():
    return {
        "source_observation_id": "obs-1", "record_id": "record-1", "message_id": "msg-1",
        "source_file_id": "file-1", "source_pointer": "Sheet1!row:2", "source_row": 2,
        "platform_key": "suzhou", "platform_message_id": "A001",
        "original_link": "https://example.gov.cn/letter/1", "source_city_code": "320500",
        "source_city_name": "苏州市", "source_province_name": "江苏省",
        "message_date": dt.date(2026, 1, 2), "reply_date": dt.date(2026, 1, 3),
        "message_date_status": "valid", "reply_date_status": "valid",
        "message_date_precision": "date", "reply_date_precision": "date",
        "title": "物业问题电话13812345678", "body": "张某反映小区物业问题",
        "reply_body": "已处理", "department": "住建局", "raw_category": "投诉",
        "quality_flags": ["short_body"], "pii_flags": ["phone"],
        "identity_key_type": "original_link", "identity_key": "https://example.gov.cn/letter/1",
        "version_no": 2, "is_current": True, "content_hash": "a" * 64,
        "source_rank": 10, "source_order": 2, "source_file_sha256": "b" * 64,
        "source_role": "standalone", "raw_hash": "c" * 64,
    }


def test_load_standard_candidate(standard):
    assert standard["status"] == "candidate"
    assert standard["standard_version"] == STANDARD_VERSION
    assert standard["latest_prd_verified"] is False
    assert tuple(standard["core_fields"]) == CORE_FIELDS
    assert load_standard(ROOT, ROOT / "configs" / "rads_v1.json") == standard


def test_core_fields_are_prd_sixteen():
    assert CORE_FIELDS == ("source_id", "external_id", "source_url", "province", "city", "city_code", "post_date", "title", "content", "reply_date", "reply", "dept", "ctype_raw", "topic_l1", "topic_l2", "collected_at")


def test_mapping_masks_and_does_not_mutate(row, standard):
    original = copy.deepcopy(row)
    result = map_phase1_row(row, standard)
    assert row == original
    assert result["title"] == row["title"] and result["content"] == row["body"]
    assert "13812345678" not in result["title_masked"]
    assert result["title"] != result["title_masked"]
    assert result["source_id"] == "suzhou" and result["external_id"] == "A001"
    assert result["province"] == "江苏省" and result["city"] == "苏州市"
    assert result["post_date"] == dt.date(2026, 1, 2)


def test_public_projection_masks_raw_text(row, standard):
    projection = build_public_projection(row, standard)
    assert projection["title"] == projection["title_masked"]
    assert projection["content"] == projection["content_masked"]
    assert projection["reply"] == projection["reply_masked"]
    assert projection["dept"] == projection["department_masked"]
    assert "13812345678" not in projection["title"]
    assert set(CORE_FIELDS).issubset(projection)


def test_temporal_status_and_precision(row, standard):
    row["message_date"] = None
    row["message_date_status"] = "invalid"
    row["message_date_precision"] = "unknown"
    result = map_phase1_row(row, standard)
    assert result["post_date"] is None
    assert result["message_date_status"] == "invalid"
    assert result["message_date_precision"] == "unknown"
    row["message_date"] = "not-a-date"
    with pytest.raises(StandardError, match="RADS-MAP-002"):
        map_phase1_row(row, standard)


def test_identity_fallback_and_locator(row, standard):
    for key in ("source_observation_id", "record_id", "message_id", "source_pointer", "source_row"):
        row.pop(key)
    result = map_phase1_row(row, standard)
    assert len(result["observation_id"]) == 64
    assert result["source_row_locator"] == "unknown"
    assert result["message_id"] == result["observation_id"]


def test_identity_type_inference(row, standard):
    row.pop("identity_key_type")
    assert map_phase1_row(row, standard)["identity_key_type"] == "original_link"
    row.pop("original_link")
    assert map_phase1_row(row, standard)["identity_key_type"] == "platform_message_id"
    row.pop("platform_message_id")
    assert map_phase1_row(row, standard)["identity_key_type"] == "source_raw_hash"


def test_content_hash_fallback(row, standard):
    row.pop("content_hash")
    first = map_phase1_row(row, standard)["content_hash"]
    assert len(first) == 64 and first == map_phase1_row(row, standard)["content_hash"]


def test_mapping_status_partial(row, standard):
    assert map_phase1_row(row, standard)["mapping_status"] == "mapped"
    row["body"] = None
    assert map_phase1_row(row, standard)["mapping_status"] == "partial"


def test_quality_flags_merge(row, standard):
    assert map_phase1_row(row, standard)["quality_flags"] == ["pii_detected", "short_body"]
    row["admin_mismatch"] = True
    assert "admin_mismatch" in map_phase1_row(row, standard)["quality_flags"]


def test_classification_not_run(row, standard):
    result = map_phase1_row(row, standard)
    assert result["classification_status"] == "not_run"
    assert result["topic_l1"] is None and result["topic_l2"] is None and result["ctype"] is None


def test_unknown_times_remain_null(row, standard):
    result = map_phase1_row(row, standard)
    assert result["collected_at"] is None and result["ingested_at"] is None
    row["ingested_at"] = "2026-01-02T08:00:00+08:00"
    assert map_phase1_row(row, standard)["ingested_at"] == dt.datetime(2026, 1, 2, tzinfo=dt.timezone.utc)


def test_valid_for_candidate_only(row, standard):
    result = map_phase1_row(row, standard)
    assert result["valid_for"] == ["descriptive_statistics", "classification_input", "rag_input"]
    assert result["status"] == "candidate"


def test_arrow_table_stable_schema(row, standard):
    record = build_standard_record(row, standard)
    table = build_standard_table(iter([record]), standard)
    assert table.schema == STANDARD_ARROW_SCHEMA
    assert len(STANDARD_ARROW_SCHEMA.names) == len(set(STANDARD_ARROW_SCHEMA.names))
    assert table.num_rows == 1 and table.schema.names.count("collected_at") == 1
    assert table.schema.field("post_date").type == pa.date32()
    assert build_standard_table([], standard).schema == STANDARD_ARROW_SCHEMA


def test_validation_returns_errors(row, standard):
    record = map_phase1_row(row, standard)
    assert validate_standard_record(record, standard) == []
    bad = dict(record)
    bad.pop("source_id")
    bad["status"] = "approved"
    bad["topic_l1"] = "住房"
    assert len(validate_standard_record(bad, standard)) == 3


def test_invalid_standard_and_row(standard, row):
    with pytest.raises(StandardError, match="RADS-MAP-001"):
        map_phase1_row([], standard)
    with pytest.raises(StandardError, match="RADS-MAP-004"):
        map_phase1_row(row, dict(standard, status="approved"))


def test_source_geography_and_official_code(row, standard):
    row["official_admin_code"] = "320500"
    row["source_city_code"] = "internal-sz"
    row["record_province_name"] = "浙江省"
    row["record_city_name"] = "杭州市"
    row["resident_city_name"] = "南京市"
    result = map_phase1_row(row, standard)
    assert result["province"] == "江苏省" and result["city"] == "苏州市"
    assert result["record_province_name"] == "浙江省" and result["record_city_name"] == "杭州市"
    assert result["city_code"] == "320500" and result["internal_city_id"] == "internal-sz"
    assert result["resident_city_name"] == "南京市"
    row.pop("official_admin_code")
    assert map_phase1_row(row, standard)["city_code"] == "unknown"


def test_naive_collected_at_uses_shanghai(row, standard):
    row["collected_at"] = "2026-01-02T08:00:00"
    assert map_phase1_row(row, standard)["collected_at"] == dt.datetime(2026, 1, 2, tzinfo=dt.timezone.utc)


def test_extension_fields_are_unique():
    from national_agent.phase2.standard import EXTENSION_FIELDS
    assert len(EXTENSION_FIELDS) == len(set(EXTENSION_FIELDS))
    assert "duplicate_of_observation_id" in EXTENSION_FIELDS
    assert "source_province_name" in EXTENSION_FIELDS


def test_validity_extension_fields_are_preserved(row, standard):
    names = ["valid_for_text_analysis", "valid_for_time_statistics", "valid_for_city_statistics", "valid_for_reply_statistics", "eligible_for_public_case"]
    for name in names:
        row[name] = True
    result = map_phase1_row(row, standard)
    assert all(result[name] is True for name in names)
    assert all(name in STANDARD_ARROW_SCHEMA.names for name in names)


def test_include_masked_false_skips_redaction(row, standard, monkeypatch):
    import national_agent.phase2.standard as module
    calls = []
    def forbidden(*args, **kwargs):
        calls.append(1)
        raise AssertionError("redaction must be skipped")
    monkeypatch.setattr(module, "redact_text", forbidden)
    result = map_phase1_row(row, standard, include_masked=False)
    assert calls == []
    assert result["title"] == row["title"] and result["content"] == row["body"]
    assert result["title_masked"] is None and result["content_masked"] is None
    assert result["reply_masked"] is None and result["department_masked"] is None


def test_rules_have_required_metadata(standard):
    for rule in standard["rules"]:
        assert set(rule) == {"rule_id", "version", "object", "method", "exception", "test", "status"}
        assert rule["status"] == "candidate"
        assert Path(rule["test"].split("::", 1)[0]).name == "test_phase2_standard.py"
