from __future__ import annotations

import csv
import datetime as dt
import json
import shutil
import sqlite3
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

import national_agent.phase25.quality_reconciliation as quality_module
from national_agent.phase2.processing import CLASSIFICATION_FIELDS, INDEX_FIELDS, VERSION_FIELDS
from national_agent.phase2.standard import build_standard_table, load_standard, map_phase1_row
from national_agent.phase25.quality_reconciliation import QualityReconciliationError, quarter_range, run_reconciliation

PROJECT_ROOT = Path(__file__).resolve().parents[1]
OUTPUT_FILES = {
    "dataset_quality_summary.json", "current_message_quality.json", "city_quarter_readiness.csv",
    "recent_quarter_coverage.csv", "department_count_reconciliation.json", "DATA_QUALITY_RECONCILIATION.md",
}


def _raw_rows(count: int = 205) -> list[dict]:
    rows = []
    for index in range(count):
        month = 7 + (index % 3)
        day = 1 + (index % 27)
        rows.append({
            "record_id": f"record-{index}", "message_id": f"message-{index}",
            "source_observation_id": f"observation-{index}", "source_file_id": "source-1",
            "platform_key": "synthetic-platform", "platform_message_id": f"external-{index}",
            "source_city_code": "synthetic-city", "source_city_name": "合成市",
            "source_province_name": "合成省", "official_admin_code": "110000" if index else None,
            "message_date": dt.date(2026, month, day), "reply_date": dt.date(2026, month, day) + dt.timedelta(days=2),
            "title": f"合成测试标题{index}", "body": f"这是完全合成的诉求正文{index}，不代表真实居民或真实事件。",
            "reply_body": "合成回复", "department": "部门甲" if index % 2 == 0 else "部门乙",
            "raw_category": "合成咨询", "content_hash": f"{index:064x}", "identity_key": f"identity-{index}",
            "identity_key_type": "source_raw_hash", "version_no": 1, "is_current": True,
            "pipeline_version": "phase1-v0.5", "mapping_version": "mapping-v0.2",
            "eligible_for_public_case": True, "collected_at": None,
            "original_link": f"https://example.invalid/letters/{index}",
        })
    rows.append({
        **rows[2], "record_id": "record-future", "message_id": "message-future",
        "source_observation_id": "observation-future", "content_hash": f"{205:064x}",
        "identity_key": "identity-future", "message_date": dt.date(2027, 7, 31),
        "reply_date": dt.date(2027, 8, 2), "official_admin_code": "110000",
    })
    rows.append({
        **rows[2], "record_id": "record-history", "message_id": "message-2",
        "source_observation_id": "observation-history", "content_hash": f"{206:064x}",
        "identity_key": "identity-2", "version_no": 0, "is_current": False,
        "message_date": dt.date(2024, 1, 1), "reply_date": dt.date(2024, 1, 3),
    })
    return rows


def _fixture(tmp_path: Path) -> tuple[Path, Path, Path]:
    snapshot = tmp_path / "snapshot"
    phase1 = tmp_path / "phase1"
    for name in ("standard_observations", "current_message_index", "classification_input", "history_versions"):
        (snapshot / "datasets" / name).mkdir(parents=True)
    standard = load_standard(PROJECT_ROOT)
    raw_rows = _raw_rows()
    standard_rows = [map_phase1_row(row, standard) for row in raw_rows]
    for index, row in enumerate(standard_rows):
        row["is_current"] = index < 206
        row["official_admin_code"] = raw_rows[index]["official_admin_code"]
        row["city_code"] = raw_rows[index]["official_admin_code"] or "unknown"
        row["valid_for_text_analysis"] = index != 1
        row["valid_for_time_statistics"] = index < 205
        row["valid_for_city_statistics"] = True
        row["valid_for_reply_statistics"] = index < 205
        row["eligible_for_public_case"] = True
        row["quality_flags"] = ["future_message_date"] if index == 205 else []
    pq.write_table(build_standard_table(standard_rows, standard), snapshot / "datasets" / "standard_observations" / "part.parquet")
    current_rows = [{field: row.get(field) for field in INDEX_FIELDS} for row in standard_rows if row["is_current"]]
    pq.write_table(pa.Table.from_pylist(current_rows), snapshot / "datasets" / "current_message_index" / "part.parquet")
    class_rows = [
        {field: row.get(field) for field in CLASSIFICATION_FIELDS}
        for index, row in enumerate(standard_rows) if row["is_current"] and index != 1
    ]
    pq.write_table(pa.Table.from_pylist(class_rows), snapshot / "datasets" / "classification_input" / "part.parquet")
    history_rows = [{field: row.get(field) for field in VERSION_FIELDS} for row in standard_rows]
    pq.write_table(pa.Table.from_pylist(history_rows), snapshot / "datasets" / "history_versions" / "part.parquet")
    manifest = {
        "snapshot_id": "synthetic-quality",
        "datasets": {
            "standard_observations": {"rows": len(standard_rows)},
            "current_message_index": {"rows": len(current_rows)},
            "classification_input": {"rows": len(class_rows)},
            "history_versions": {"rows": len(history_rows)},
        },
    }
    (snapshot / "manifest.json").write_text(json.dumps(manifest), encoding="utf-8")
    mapping = tmp_path / "official_mapping.csv"
    with mapping.open("w", encoding="utf-8", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=["internal_city_id", "official_admin_code"])
        writer.writeheader()
        writer.writerow({"internal_city_id": "synthetic-city", "official_admin_code": "110000"})
    (phase1 / "releases").mkdir(parents=True)
    (phase1 / "silver" / "messages").mkdir(parents=True)
    release_rows = [{key: row.get(key) for key in ("message_id", "department", "quality_flags", "is_current")} for row in raw_rows]
    pq.write_table(pa.Table.from_pylist(release_rows), phase1 / "releases" / "current_message_index.parquet")
    pq.write_table(pa.Table.from_pylist(release_rows), phase1 / "silver" / "messages" / "part.parquet")
    (phase1 / "gold_api" / "city_quarter").mkdir(parents=True)
    pq.write_table(pa.Table.from_pylist([{
        "quarter": "2026-Q3", "effective_records": 205, "classified_records": 0, "unclassified_records": 205,
    }]), phase1 / "gold_api" / "city_quarter" / "city_quarter.parquet")
    (phase1 / "gold_api" / "release.json").write_text(json.dumps({
        "observation_cutoff": {"as_of": "2026-11-30T23:59:59+08:00"},
        "max_non_future_message_date": "2026-11-30", "pipeline_version": "phase1-v0.3",
    }), encoding="utf-8")
    return snapshot, phase1, mapping


def _read_csv(path: Path) -> list[dict]:
    with path.open("r", encoding="utf-8-sig", newline="") as handle:
        return list(csv.DictReader(handle))


def test_empty_string_counts_exclude_nulls() -> None:
    batch = pa.record_batch([pa.array(["", "  ", "value", None], type=pa.string())], names=["value"])
    assert quality_module._empty_string_counts(batch, ["value"])["value"] == 2


def test_classification_membership_requires_classification_row() -> None:
    connection = sqlite3.connect(":memory:")
    connection.execute("CREATE TABLE batch_class (message_id TEXT PRIMARY KEY)")
    connection.execute("CREATE TABLE classification_input (message_id TEXT PRIMARY KEY, content_hash TEXT, quarter TEXT, city_code TEXT)")
    connection.execute("INSERT INTO classification_input VALUES ('known', NULL, NULL, NULL)")
    assert quality_module._classification_membership(connection, ["known", "missing"]) == {"known"}
    connection.close()


def test_reconciliation_writes_six_outputs_and_separates_business_denominators(tmp_path: Path) -> None:
    snapshot, phase1, mapping = _fixture(tmp_path)
    output = tmp_path / "quality"
    result = run_reconciliation(
        snapshot, output, project_root=tmp_path, phase1_warehouse=phase1,
        official_mapping_path=mapping, observation_cutoff="2026-12-01", batch_size=100,
    )
    assert result["rows"] == {
        "standard_observations": 207, "current_message_index": 206,
        "classification_input": 205, "history_versions": 207,
    }
    assert {Path(path).name for path in result["files"]} == OUTPUT_FILES
    assert all(Path(path).is_file() for path in result["files"])
    checkpoint = json.loads(Path(result["progress_files"][1]).read_text(encoding="utf-8"))
    assert checkpoint["event"] == "completed"
    assert checkpoint["formal_state_access"] == "NOT_OPENED"

    summary = json.loads((output / "dataset_quality_summary.json").read_text(encoding="utf-8"))
    assert summary["datasets"]["history_versions"]["fields"]["content_hash"]["applicability"] == "NOT_APPLICABLE"
    assert summary["datasets"]["history_versions"]["quality_flags"] == "NOT_APPLICABLE"
    assert summary["datasets"]["current_message_index"]["fields"]["dept"]["applicability"] == "NOT_APPLICABLE"
    assert summary["datasets"]["classification_input"]["version_no"]["status"] == "NOT_APPLICABLE"
    assert summary["datasets"]["classification_input"]["version_no"]["invalid_or_null_rows"] is None
    assert summary["datasets"]["classification_input"]["version_no"]["denominator"] is None
    assert summary["status"] == "REVIEW_REQUIRED"
    assert all(item["check"] != "multi_version_identity_groups" for item in summary["status_details"])
    assert summary["datasets"]["current_message_index"]["duplicates"]["duplicate_primary_key_rows"] == 0
    assert summary["datasets"]["classification_input"]["fields"]["message_id"]["missing_count"] == 0
    assert summary["datasets"]["classification_input"]["fields"]["message_id"]["missing_rate"] == 0.0
    run_status = json.loads((output / "RUN_STATUS.json").read_text(encoding="utf-8"))
    assert run_status["status"] == "COMPLETED"
    assert run_status["stale"] is False
    assert run_status["snapshot_manifest_sha256"]
    assert summary["key_linkage"]["current_missing_classification_input"]["count"] == 1
    assert summary["key_linkage"]["classification_content_hash_mismatch"]["count"] == 0

    current = json.loads((output / "current_message_quality.json").read_text(encoding="utf-8"))
    assert current["current_identity"]["rows"] == 206
    assert current["current_identity"]["in_classification_input"]["count"] == 205
    assert current["current_identity"]["valid_text"]["count"] == 205
    assert current["current_identity"]["official_map_valid"]["count"] == 205
    assert current["current_identity"]["eligible_for_city_comparison"]["count"] == 203
    assert current["formal_rule_audit"]["valid_for_city_statistics"]["true_without_official_map"] == 1
    assert current["formal_rule_audit"]["valid_for_city_statistics"]["allows_missing_official_code"] is True
    assert current["candidate_rules"]["status"] == "CANDIDATE_NOT_FORMAL"
    assert current["temporal"]["latest_message_date"] == "2027-07-31"
    assert current["temporal"]["latest_non_future_message_date"] == "2026-09-27"
    assert current["temporal"]["coverage_cutoff"] == "2026-11-30"
    assert current["temporal"]["collected_at_non_null"] == 0
    assert current["temporal"]["collected_at_max"] is None
    assert current["reply_duration"]["available_rows"] == 205
    assert current["historical_classification_gap"]["phase1_gold"]["unclassified_records"] == 205
    assert current["historical_classification_gap"]["phase2_current"] == 205
    assert current["historical_classification_gap"]["phase2_classification_input"] == 204
    assert current["historical_classification_gap"]["current_minus_phase1_gold_effective"] == 0

    recent = {row["quarter"]: row for row in _read_csv(output / "recent_quarter_coverage.csv")}
    assert list(recent) == quarter_range()
    assert int(recent["2026-Q3"]["raw_observations"]) == 205
    assert int(recent["2026-Q3"]["current_identities"]) == 205
    assert int(recent["2026-Q3"]["analyzable_candidate"]) == 203
    assert int(recent["2026-Q3"]["phase1_gold_unclassified_records"]) == 205
    assert int(recent["2026-Q4"]["future_dated_current"]) == 0

    city_rows = _read_csv(output / "city_quarter_readiness.csv")
    assert len(city_rows) == 16  # two source/official city keys across eight quarters
    assert any(row["readiness_status"] == "PARTIAL" for row in city_rows)

    departments = json.loads((output / "department_count_reconciliation.json").read_text(encoding="utf-8"))
    assert departments["prompt_reference"] == 33837
    assert departments["verified_phase1_current_distinct_nonempty"] == 2
    assert departments["counts"]["phase2_standard_current"]["distinct_nonempty_dept"] == 2
    assert departments["counts"]["phase2_current_message_index"]["applicability"] == "NOT_APPLICABLE"
    assert departments["set_reconciliation"]["current_raw_vs_standard"]["raw_only"] == 0

    markdown = (output / "DATA_QUALITY_RECONCILIATION.md").read_text(encoding="utf-8")
    assert "205" in markdown and "NOT_APPLICABLE" in markdown
    assert "这是完全合成的诉求正文" not in markdown
    assert not list(output.glob(".quality_keys_*.sqlite"))


def test_reconciliation_detects_duplicate_primary_keys_and_orphan_classification(tmp_path: Path) -> None:
    snapshot, phase1, mapping = _fixture(tmp_path)
    current_path = snapshot / "datasets" / "current_message_index" / "part.parquet"
    current_table = pq.read_table(current_path)
    current_table = pa.concat_tables([current_table, current_table.slice(0, 1)])
    pq.write_table(current_table, current_path)
    class_path = snapshot / "datasets" / "classification_input" / "part.parquet"
    class_table = pq.read_table(class_path)
    orphan = {field: None for field in class_table.column_names}
    orphan.update({"message_id": "orphan-message", "content_hash": "f" * 64, "classification_status": "not_run"})
    class_table = pa.concat_tables([class_table, pa.Table.from_pylist([orphan], schema=class_table.schema)])
    pq.write_table(class_table, class_path)
    manifest_path = snapshot / "manifest.json"
    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    manifest["datasets"]["current_message_index"]["rows"] = current_table.num_rows
    manifest["datasets"]["classification_input"]["rows"] = class_table.num_rows
    manifest_path.write_text(json.dumps(manifest), encoding="utf-8")

    output = tmp_path / "quality"
    run_reconciliation(snapshot, output, project_root=tmp_path, phase1_warehouse=phase1, official_mapping_path=mapping, observation_cutoff="2026-12-01", batch_size=100)
    summary = json.loads((output / "dataset_quality_summary.json").read_text(encoding="utf-8"))
    assert summary["datasets"]["current_message_index"]["duplicates"]["duplicate_primary_key_rows"] == 1
    assert summary["status"] == "FAIL"
    assert any(item["check"] == "primary_key_uniqueness_or_presence" for item in summary["status_details"])
    assert summary["datasets"]["classification_input"]["duplicates"]["duplicate_primary_key_rows"] == 0
    assert summary["key_linkage"]["classification_missing_current"]["count"] == 1
    assert summary["key_linkage"]["summary"]["status"] == "REVIEW_REQUIRED"


def test_invalid_version_no_affects_dataset_status(tmp_path: Path) -> None:
    snapshot, phase1, mapping = _fixture(tmp_path)
    history_path = snapshot / "datasets" / "history_versions" / "part.parquet"
    table = pq.read_table(history_path)
    rows = table.to_pylist()
    rows[0]["version_no"] = -1
    pq.write_table(pa.Table.from_pylist(rows, schema=table.schema), history_path)
    output = tmp_path / "quality"
    run_reconciliation(snapshot, output, project_root=tmp_path, phase1_warehouse=phase1, official_mapping_path=mapping, observation_cutoff="2026-12-01", batch_size=100)
    summary = json.loads((output / "dataset_quality_summary.json").read_text(encoding="utf-8"))
    assert summary["status"] == "REVIEW_REQUIRED"
    assert any(item["check"] == "invalid_version_no" and item["count"] == 1 for item in summary["status_details"])


def test_duplicate_current_identity_key_fails_status(tmp_path: Path) -> None:
    snapshot, phase1, mapping = _fixture(tmp_path)
    current_path = snapshot / "datasets" / "current_message_index" / "part.parquet"
    table = pq.read_table(current_path)
    rows = table.to_pylist()
    rows[1]["identity_key"] = rows[0]["identity_key"]
    pq.write_table(pa.Table.from_pylist(rows, schema=table.schema), current_path)
    output = tmp_path / "quality"
    run_reconciliation(snapshot, output, project_root=tmp_path, phase1_warehouse=phase1, official_mapping_path=mapping, observation_cutoff="2026-12-01", batch_size=100)
    summary = json.loads((output / "dataset_quality_summary.json").read_text(encoding="utf-8"))
    assert summary["status"] == "FAIL"
    assert any(item["check"] == "duplicate_identity_key" for item in summary["status_details"])


def test_history_multiple_current_rows_fail_status(tmp_path: Path) -> None:
    snapshot, phase1, mapping = _fixture(tmp_path)
    history_path = snapshot / "datasets" / "history_versions" / "part.parquet"
    table = pq.read_table(history_path)
    rows = table.to_pylist()
    for row in rows:
        if row["message_id"] == "message-2":
            row["is_current"] = True
    pq.write_table(pa.Table.from_pylist(rows, schema=table.schema), history_path)
    output = tmp_path / "quality"
    run_reconciliation(snapshot, output, project_root=tmp_path, phase1_warehouse=phase1, official_mapping_path=mapping, observation_cutoff="2026-12-01", batch_size=100)
    summary = json.loads((output / "dataset_quality_summary.json").read_text(encoding="utf-8"))
    assert summary["key_linkage"]["history_multiple_current_rows_per_message"]["count"] == 1
    assert summary["status"] == "FAIL"


def test_standard_multiple_current_rows_fail_status(tmp_path: Path) -> None:
    snapshot, phase1, mapping = _fixture(tmp_path)
    standard_path = snapshot / "datasets" / "standard_observations" / "part.parquet"
    table = pq.read_table(standard_path)
    rows = table.to_pylist()
    for row in rows:
        if row["message_id"] == "message-2":
            row["is_current"] = True
    pq.write_table(pa.Table.from_pylist(rows, schema=table.schema), standard_path)
    output = tmp_path / "quality"
    run_reconciliation(snapshot, output, project_root=tmp_path, phase1_warehouse=phase1, official_mapping_path=mapping, observation_cutoff="2026-12-01", batch_size=100)
    summary = json.loads((output / "dataset_quality_summary.json").read_text(encoding="utf-8"))
    assert summary["key_linkage"]["standard_multiple_current_rows_per_message"]["count"] == 1
    assert summary["status"] == "FAIL"


def test_reconciliation_resolves_candidate_current_pointer(tmp_path: Path) -> None:
    snapshot, phase1, mapping = _fixture(tmp_path)
    container = tmp_path / "candidate"
    target = container / "snapshots" / "synthetic-quality"
    shutil.copytree(snapshot, target)
    (container / "CURRENT").write_text("snapshots/synthetic-quality", encoding="utf-8")
    output = tmp_path / "quality"
    result = run_reconciliation(container, output, project_root=tmp_path, phase1_warehouse=phase1, official_mapping_path=mapping, observation_cutoff="2026-12-01", batch_size=100)
    assert result["rows"]["current_message_index"] == 206
    summary = json.loads((output / "dataset_quality_summary.json").read_text(encoding="utf-8"))
    assert summary["current_pointer"] == "snapshots/synthetic-quality"
    assert summary["snapshot_id"] == "synthetic-quality"


def test_concurrent_runs_same_output_are_serialized(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    snapshot, phase1, mapping = _fixture(tmp_path)
    output = tmp_path / "quality"
    original = quality_module._scan_standard
    guard = threading.Lock()
    active = 0
    max_active = 0

    def instrumented(*args, **kwargs):
        nonlocal active, max_active
        with guard:
            active += 1
            max_active = max(max_active, active)
        try:
            time.sleep(0.05)
            return original(*args, **kwargs)
        finally:
            with guard:
                active -= 1

    monkeypatch.setattr(quality_module, "_scan_standard", instrumented)
    with ThreadPoolExecutor(max_workers=2) as pool:
        futures = [
            pool.submit(
                run_reconciliation, snapshot, output, project_root=tmp_path,
                phase1_warehouse=phase1, official_mapping_path=mapping,
                observation_cutoff="2026-12-01", batch_size=100,
            )
            for _ in range(2)
        ]
        for future in futures:
            future.result(timeout=60)
    assert max_active == 1
    assert (output / ".phase25-output.lock").is_file()


def test_failed_run_marks_evidence_incomplete(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    snapshot, phase1, mapping = _fixture(tmp_path)
    output = tmp_path / "quality"

    def fail_scan(*args, **kwargs):
        raise RuntimeError("synthetic scan failure")

    monkeypatch.setattr(quality_module, "_scan_standard", fail_scan)
    with pytest.raises(RuntimeError, match="synthetic scan failure"):
        run_reconciliation(snapshot, output, project_root=tmp_path, phase1_warehouse=phase1, official_mapping_path=mapping, observation_cutoff="2026-12-01", batch_size=100)
    status = json.loads((output / "RUN_STATUS.json").read_text(encoding="utf-8"))
    assert status["status"] == "FAILED"
    assert status["stale"] is True
    assert status["incomplete"] is True
    assert status["error_type"] == "RuntimeError"
    assert (output / ".phase25-output.lock").is_file()


def test_quality_reconciliation_rejects_phase1_output(tmp_path: Path) -> None:
    snapshot, phase1, mapping = _fixture(tmp_path)
    with pytest.raises(ValueError, match="protected path"):
        run_reconciliation(
            snapshot, tmp_path / "_phase1_evidence" / "quality", project_root=tmp_path,
            phase1_warehouse=phase1, official_mapping_path=mapping,
            observation_cutoff="2026-12-01", batch_size=100,
        )
    assert not (tmp_path / "_phase1_evidence").exists()


def test_reconciliation_rejects_parallel_or_oversized_batches(tmp_path: Path) -> None:
    snapshot, phase1, mapping = _fixture(tmp_path)
    with pytest.raises(QualityReconciliationError):
        run_reconciliation(snapshot, tmp_path / "q1", project_root=tmp_path, phase1_warehouse=phase1, official_mapping_path=mapping, observation_cutoff="2026-12-01", workers=2)
    with pytest.raises(QualityReconciliationError):
        run_reconciliation(snapshot, tmp_path / "q2", project_root=tmp_path, phase1_warehouse=phase1, official_mapping_path=mapping, observation_cutoff="2026-12-01", batch_size=10001)


def test_quarter_range_is_inclusive() -> None:
    assert quarter_range("2025Q1", "2026Q4") == [
        "2025-Q1", "2025-Q2", "2025-Q3", "2025-Q4", "2026-Q1", "2026-Q2", "2026-Q3", "2026-Q4",
    ]
