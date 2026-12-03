from __future__ import annotations

import hashlib
import json
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from national_agent.phase2.contracts import (
    CLASSIFICATION_CANONICAL_FIELDS,
    CLASSIFICATION_CACHE_FIELDS,
    CLASSIFICATION_OUTPUT_FIELDS,
    classification_output_schema,
    INGEST_CANONICAL_FIELDS,
    INGEST_FIELDS,
    adapt_phase1_silver,
    compute_record_sha256,
    load_batch,
    load_classification_results,
    synthetic_ingest_row,
    validate_batch,
    validate_classification_results,
)

ROOT = Path(__file__).resolve().parents[1]
HANDOFF_DOCS = ROOT / "docs" / "integration"
HANDOFF_SCHEMAS = ROOT / "schemas"
HANDOFF_SYNTHETIC = ROOT / "examples" / "synthetic"


def write_jsonl(path: Path, rows: list[dict]) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text("".join(json.dumps(row, ensure_ascii=False) + "\n" for row in rows), encoding="utf-8")
    return path


def write_parquet(path: Path, rows: list[dict]) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    fields = []
    for name in INGEST_FIELDS:
        if name in {"count", "version_no"}:
            dtype = pa.int64()
        elif name == "synthetic":
            dtype = pa.bool_()
        else:
            dtype = pa.string()
        fields.append(pa.field(name, dtype))
    pq.write_table(pa.Table.from_pylist(rows, schema=pa.schema(fields)), path)
    return path


def current_source(**overrides):
    row = synthetic_ingest_row(record_id="demo_rec_001", message_id="demo_msg_001",
                               content_hash="a" * 64, version_no=1)
    row.update(overrides)
    return row


def classification_row(**overrides):
    source = current_source()
    row = {
        "message_id": source["message_id"], "content_hash": source["content_hash"],
        "topic_l1_id": "c01_housing", "topic_l2_id": None, "classification_status": "classified",
        "confidence": 0.82, "model_version": "demo-model-v1", "taxonomy_version": "demo-taxonomy-v1",
        "classified_at": "2026-02-01T00:00:00+00:00",
    }
    row.update(overrides)
    return row


GLOBAL_CACHE_CONTEXT = {
    "privacy_version": "privacy-v2",
    "schema_version": "classification-overlay-v1",
    "cleaning_version": "cleaning-v2",
}


def cache_fixture_rows():
    sources = [current_source(message_id=f"demo_msg_{number}", record_id=f"demo_rec_{number}",
                              content_hash=hashlib.sha256(f"source-{number}".encode()).hexdigest())
               for number in range(2)]
    rows = [classification_row(message_id=source["message_id"], content_hash=source["content_hash"],
                               source_content_hash=source["content_hash"],
                               classification_input_hash=hashlib.sha256(f"input-{number}".encode()).hexdigest(),
                               **GLOBAL_CACHE_CONTEXT)
            for number, source in enumerate(sources)]
    identities = [{field: row[field] for field in
                   ("message_id", "source_content_hash", "classification_input_hash")} for row in rows]
    return sources, rows, identities


@pytest.mark.parametrize("suffix", [".jsonl", ".parquet"])
def test_classification_cache_identity_accepts_multirow_batch_with_distinct_hashes(tmp_path, suffix):
    sources, rows, identities = cache_fixture_rows()
    identity_path = tmp_path / ("identity" + suffix)
    if suffix == ".jsonl":
        write_jsonl(identity_path, identities)
    else:
        pq.write_table(pa.Table.from_pylist(identities), identity_path)
    accepted = validate_classification_results(rows, {row["message_id"]: row for row in sources},
                                              reference_now="2026-02-02T00:00:00+00:00",
                                              expected_cache_context=GLOBAL_CACHE_CONTEXT,
                                              cache_identity_source=identity_path)
    assert accepted["valid"] is True
    assert accepted["accepted_row_count"] == 2
    assert all(accepted["accepted_rows"][index][field] == rows[index][field]
               for index in range(2) for field in CLASSIFICATION_CACHE_FIELDS)
    assert set(GLOBAL_CACHE_CONTEXT) == {"privacy_version", "schema_version", "cleaning_version"}
    assert set(CLASSIFICATION_OUTPUT_FIELDS) == set(classification_output_schema().names)


@pytest.mark.parametrize("field", ["source_content_hash", "classification_input_hash"])
def test_classification_cache_identity_rejects_per_message_tampering(tmp_path, field):
    _, rows, identities = cache_fixture_rows()
    sources = [current_source(message_id=row["message_id"], record_id=row["message_id"],
                              content_hash=row["content_hash"]) for row in rows]
    identity_path = write_jsonl(tmp_path / "identity.jsonl", identities)
    rows[1][field] = "f" * 64
    result = validate_classification_results(rows, {row["message_id"]: row for row in sources},
                                            reference_now="2026-02-02T00:00:00+00:00",
                                            expected_cache_context=GLOBAL_CACHE_CONTEXT,
                                            cache_identity_source=identity_path)
    assert result["valid"] is False
    assert result["accepted_row_count"] == 1
    assert result["error_counts"]["CACHE_IDENTITY_MISMATCH"] == 1
    assert result["checks"]["cache_identity_current"] is False


@pytest.mark.parametrize("field,value", [
    ("privacy_version", "privacy-v1"),
    ("schema_version", "classification-overlay-v0"),
    ("cleaning_version", "cleaning-v1"),
])
def test_classification_cache_identity_rejects_each_stale_global_dimension(tmp_path, field, value):
    sources, rows, identities = cache_fixture_rows()
    rows[0][field] = value
    identity_path = write_jsonl(tmp_path / "identity.jsonl", identities)
    result = validate_classification_results(rows, {row["message_id"]: row for row in sources},
                                            reference_now="2026-02-02T00:00:00+00:00",
                                            expected_cache_context=GLOBAL_CACHE_CONTEXT,
                                            cache_identity_source=identity_path)
    assert result["valid"] is False
    assert result["checks"]["cache_identity_current"] is False
    assert result["rejected_rows"][0]["rejection_reasons"] == ["CACHE_IDENTITY_MISMATCH"]
    assert result["stale"] == 1


def test_classification_cache_identity_rejects_legacy_and_bad_hash(tmp_path):
    sources, rows, identities = cache_fixture_rows()
    identity_path = write_jsonl(tmp_path / "identity.jsonl", identities)
    legacy = validate_classification_results([classification_row()], {sources[0]["message_id"]: sources[0]},
                                            reference_now="2026-02-02T00:00:00+00:00",
                                            cache_identity_source=identity_path)
    assert legacy["valid"] is False
    assert legacy["checks"]["cache_identity_current"] is False
    assert legacy["error_counts"]["MISSING_CACHE_IDENTITY"] == 5
    rows[0]["classification_input_hash"] = "not-a-sha256"
    bad_hash = validate_classification_results(rows, {row["message_id"]: row for row in sources},
                                              reference_now="2026-02-02T00:00:00+00:00",
                                              expected_cache_context=GLOBAL_CACHE_CONTEXT,
                                              cache_identity_source=identity_path)
    assert bad_hash["error_counts"]["INVALID_CACHE_IDENTITY"] == 1


def test_classification_cache_identity_rejects_unknown_dimension_and_message_field():
    with pytest.raises(ValueError, match="unsupported cache identity fields"):
        validate_classification_results([], {}, expected_cache_context={"model_version": "v1"})
    with pytest.raises(ValueError, match="unsupported cache identity fields"):
        validate_classification_results([], {}, expected_cache_context={"source_content_hash": "a" * 64})


def test_valid_jsonl_batch_contract(tmp_path):
    result = validate_batch(write_jsonl(tmp_path / "valid.jsonl", [synthetic_ingest_row()]))
    assert result["valid"] is True
    assert result["status"] == "VALID"
    assert result["record_count"] == 1
    assert result["batch_id"] == "demo-batch-001"
    assert len(result["file_sha256"]) == 64
    assert result["errors"] == []
    assert result["network_used"] is False


def test_valid_parquet_batch_contract(tmp_path):
    result = validate_batch(write_parquet(tmp_path / "valid.parquet", [synthetic_ingest_row()]))
    assert result["valid"] is True
    assert result["record_count"] == 1


def test_legacy_ingest_aliases_are_canonicalized(tmp_path):
    row = synthetic_ingest_row()
    legacy = dict(row)
    for canonical, alias in {"source_id": "source", "platform_id": "platform", "source_url": "url",
                             "post_date": "message_time", "content": "text", "reply": "reply_text",
                             "dept": "department", "ctype_raw": "category", "city_code": "internal_city_id"}.items():
        legacy[alias] = legacy.pop(canonical)
    path = write_jsonl(tmp_path / "legacy.jsonl", [legacy])
    assert validate_batch(path)["valid"] is True
    assert load_batch(path)[0]["content"] == row["content"]
    assert "text" not in load_batch(path)[0]


@pytest.mark.parametrize("field", ["source_id", "platform_id", "external_id", "source_url", "post_date", "content", "dept", "ctype_raw", "city", "collected_at", "batch_id", "coverage", "status", "count", "synthetic"])
def test_missing_core_field_is_reported(tmp_path, field):
    row = synthetic_ingest_row()
    row.pop(field)
    result = validate_batch(write_jsonl(tmp_path / "missing.jsonl", [row]))
    assert result["valid"] is False
    assert any(error["code"] == "MISSING_REQUIRED" and error["field"] == field for error in result["errors"])


def test_anomalies_and_duplicates_are_not_silently_dropped(tmp_path):
    first = synthetic_ingest_row()
    second = synthetic_ingest_row(external_id="demo-002", post_date="2026-01-05T00:00:00+08:00",
                                  reply_date="2026-01-04T00:00:00+08:00")
    result = validate_batch(write_jsonl(tmp_path / "anomaly.jsonl", [first, second, second]))
    assert result["valid"] is False
    assert result["record_count"] == 3
    assert result["duplicate_count"] == 1
    assert any(error["code"] == "REPLY_BEFORE_MESSAGE" for error in result["errors"])


def test_failed_batch_status_is_invalid(tmp_path):
    result = validate_batch(write_jsonl(tmp_path / "failed.jsonl", [synthetic_ingest_row(status="failed", coverage="partial")]))
    assert result["valid"] is False
    assert any(error["code"] == "NON_SUCCESS_BATCH_STATUS" for error in result["errors"])


def test_optional_record_sha256_tamper_is_detected_and_file_hash_is_separate(tmp_path):
    row = synthetic_ingest_row()
    row["sha256"] = compute_record_sha256(row)
    row["content"] = "内容被篡改"
    path = write_jsonl(tmp_path / "tampered.jsonl", [row])
    result = validate_batch(path)
    assert result["valid"] is False
    assert any(error["code"] == "SHA256_MISMATCH" for error in result["errors"])
    assert result["file_sha256"] != row["sha256"]


def test_invalid_utf8_and_corrupt_parquet_return_read_error(tmp_path):
    invalid = tmp_path / "invalid.jsonl"
    invalid.write_bytes(b"\xff\xfe\n")
    assert validate_batch(invalid)["status"] == "READ_ERROR"
    corrupt = tmp_path / "corrupt.parquet"
    corrupt.write_bytes(b"not parquet")
    assert validate_batch(corrupt)["status"] == "READ_ERROR"


def test_phase1_silver_is_adapted_without_mutation(tmp_path):
    original = {
        "record_id": "rec_1", "message_id": "msg_1", "source_observation_id": "obs_1",
        "source_file_id": "file_1", "platform_key": "demo", "source_city_code": "demo-city",
        "source_province_name": "演示省", "source_city_name": "演示城市", "message_date": "2026-01-02",
        "reply_date": "2026-01-03", "title": "标题", "body": "正文", "reply_body": "回复",
        "department": "部门", "raw_category": "咨询", "original_link": "https://example.invalid/1",
        "platform_message_id": "1", "content_hash": "a" * 64, "version_no": 1,
        "pipeline_version": "phase1-v1",
        "raw_extension_json": json.dumps({"external_id": "1", "source_url": "https://example.invalid/1",
                                          "ingested_at": "2026-01-04T00:00:00+00:00"}),
    }
    snapshot = json.dumps(original, sort_keys=True)
    adapted = adapt_phase1_silver(original)
    assert adapted["post_date"] == "2026-01-02"
    assert adapted["batch_id"] == "phase1:file_1"
    assert adapted["coverage"] == "unknown" and adapted["status"] == "partial"
    assert json.dumps(original, sort_keys=True) == snapshot
    result = validate_batch(write_jsonl(tmp_path / "phase1.jsonl", [original]))
    assert result["valid"] is True
    assert any(warning["code"] == "PHASE1_ADAPTED" for warning in result["warnings"])


def test_batch_and_classification_loaders(tmp_path):
    row = synthetic_ingest_row()
    jsonl = write_jsonl(tmp_path / "batch.jsonl", [row])
    parquet = write_parquet(tmp_path / "batch.parquet", [row])
    assert load_batch(jsonl) == [row]
    assert {key: load_batch(parquet)[0][key] for key in INGEST_CANONICAL_FIELDS} == {
        key: row[key] for key in INGEST_CANONICAL_FIELDS}
    prediction = classification_row()
    assert load_classification_results(write_jsonl(tmp_path / "classification.jsonl", [prediction])) == [prediction]
    with pytest.raises(ValueError):
        load_batch(tmp_path / "absent.jsonl")


def test_classification_valid_association_and_canonical_output():
    source = current_source()
    result = validate_classification_results([classification_row()], {source["message_id"]: source},
                                             reference_now="2026-02-02T00:00:00+00:00")
    assert result["valid"] is True
    assert result["matched"] == 1
    assert result["accepted_rows"][0]["topic_l1_id"] == "c01_housing"
    assert "label_id" not in result["accepted_rows"][0]
    assert "score" not in result["accepted_rows"][0]
    assert result["rejected_rows"] == []


def test_classification_hash_version_and_duplicate_checks():
    source = current_source()
    rows = [classification_row(content_hash="f" * 64, version_no=2), classification_row(version_no=2)]
    result = validate_classification_results(rows, {source["message_id"]: source},
                                             reference_now="2026-02-02T00:00:00+00:00")
    assert result["valid"] is False
    assert result["duplicates"] == 1
    assert result["stale"] >= 2
    assert len(result["rejected_rows"]) == 2
    assert any(error["code"] == "CONTENT_HASH_MISMATCH" for error in result["errors"])
    assert any(error["code"] == "VERSION_MISMATCH" for error in result["errors"])


def test_classification_expired_unmatched_and_bad_confidence():
    source = current_source()
    rows = [classification_row(classified_at="2025-01-01T00:00:00+00:00"),
            classification_row(message_id="missing", confidence=1.5)]
    result = validate_classification_results(rows, {source["message_id"]: source},
                                             reference_now="2026-02-02T00:00:00+00:00")
    assert result["valid"] is False
    assert result["expired"] == 1
    assert result["unmatched"] == 1
    assert any(error["code"] == "CLASSIFICATION_EXPIRED" for error in result["errors"])
    assert any(error["code"] == "CONFIDENCE_OUT_OF_RANGE" for error in result["errors"])


def test_unclassified_result_allows_null_topic_but_not_gold():
    source = current_source()
    valid = classification_row(topic_l1_id=None, classification_status="unclassified", confidence=0.0)
    assert validate_classification_results([valid], {source["message_id"]: source},
                                           reference_now="2026-02-02T00:00:00+00:00")["valid"] is True
    invalid = classification_row(topic_l1_id=None, classification_status="unclassified", confidence=0.0, is_gold=True)
    result = validate_classification_results([invalid], {source["message_id"]: source},
                                             reference_now="2026-02-02T00:00:00+00:00")
    assert result["valid"] is False
    assert any(error["code"] == "GOLD_NOT_PERMITTED" for error in result["errors"])


def test_classification_version_expectations():
    source = current_source()
    result = validate_classification_results([classification_row()], {source["message_id"]: source},
                                             reference_now="2026-02-02T00:00:00+00:00",
                                             expected_taxonomy_version="other", expected_model_version="other-model")
    assert result["valid"] is False
    assert any(error["code"] == "TAXONOMY_VERSION_MISMATCH" for error in result["errors"])
    assert any(error["code"] == "MODEL_VERSION_MISMATCH" for error in result["errors"])


def test_legacy_classification_aliases_become_canonical():
    source = current_source()
    legacy = classification_row()
    legacy["record_id"] = source["record_id"]
    legacy["label_id"] = legacy.pop("topic_l1_id")
    legacy["score"] = legacy.pop("confidence")
    legacy.pop("topic_l2_id")
    result = validate_classification_results([legacy], {source["message_id"]: source},
                                             reference_now="2026-02-02T00:00:00+00:00")
    assert result["valid"] is True
    assert result["accepted_rows"][0]["topic_l1_id"] == "c01_housing"
    assert result["accepted_rows"][0]["confidence"] == 0.82


def test_current_index_parquet_directory_and_safe_rejected_rows(tmp_path):
    source = current_source()
    dataset = tmp_path / "current_message_index"
    write_parquet(dataset / "part-00000.parquet", [source])
    secret = "不得出现在错误证据中的原文"
    rejected_input = classification_row(content_hash="f" * 64, content=secret, title=secret)
    result = validate_classification_results([rejected_input], dataset,
                                             reference_now="2026-02-02T00:00:00+00:00")
    assert result["valid"] is False
    assert result["matched"] == 1
    assert result["stale"] == 1
    assert "content" not in result["rejected_rows"][0]
    assert "title" not in result["rejected_rows"][0]
    assert secret not in json.dumps(result, ensure_ascii=False)


def test_handoff_documents_schemas_and_synthetic_batches_exist():
    for name in ("INGEST_CONTRACT.md", "CLASSIFICATION_CONTRACT.md", "STORAGE_AND_BACKEND_CONTRACT.md",
                 "DATA_PIPELINE_OPERATIONS.md"):
        assert (HANDOFF_DOCS / name).is_file(), name
    for name in ("ingest_batch.schema.json", "classification_result.schema.json"):
        assert (HANDOFF_SCHEMAS / name).is_file(), name
    for scenario in ("valid", "missing_fields", "anomalous", "failed"):
        assert (HANDOFF_SYNTHETIC / f"{scenario}.jsonl").is_file()
        assert (HANDOFF_SYNTHETIC / f"{scenario}.parquet").is_file()
    assert validate_batch(HANDOFF_SYNTHETIC / "valid.jsonl")["valid"] is True
    assert validate_batch(HANDOFF_SYNTHETIC / "valid.parquet")["valid"] is True
    for scenario in ("missing_fields", "anomalous", "failed"):
        assert validate_batch(HANDOFF_SYNTHETIC / f"{scenario}.jsonl")["valid"] is False
        assert validate_batch(HANDOFF_SYNTHETIC / f"{scenario}.parquet")["valid"] is False
