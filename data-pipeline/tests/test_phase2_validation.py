from __future__ import annotations

from datetime import date, datetime, timezone
from pathlib import Path
import csv
import hashlib
import json

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

import national_agent.phase2.validation as validation_module
from national_agent.phase2 import contracts
from national_agent.phase2.processing import INDEX_FIELDS
from national_agent.phase2.snapshot import build_candidate_snapshot, publish_snapshot
from national_agent.phase2.standard import build_standard_table, load_standard, map_phase1_row
from national_agent.phase2.validation import benchmark_processing, measure_storage_metrics, snapshot_content_status, validate_release, validate_snapshot

PROJECT_ROOT = Path(__file__).resolve().parents[1]


def _raw_rows(count: int = 4) -> list[dict]:
    return [
        {
            "record_id": f"record-{index}", "message_id": f"message-{index}",
            "source_observation_id": f"observation-{index}", "source_file_id": "source-1",
            "platform_key": "synthetic-platform", "platform_message_id": f"external-{index}",
            "source_city_code": "synthetic-city", "source_city_name": "合成城市",
            "source_province_name": "合成省", "official_admin_code": "000000",
            "message_date": date(2026, 1, 2), "reply_date": None,
            "title": f"合成测试标题{index}", "body": f"这是完全合成的诉求正文{index}，不代表真实居民或真实事件。",
            "reply_body": None, "department": "合成部门", "raw_category": "合成咨询",
            "content_hash": f"{index:064x}", "identity_key": f"identity-{index}",
            "version_no": 1, "pipeline_version": "phase1-v0.5", "mapping_version": "mapping-v0.2",
            "eligible_for_public_case": True,
            "original_link": f"https://example.invalid/letters/{index}",
            "collected_at": datetime(2026, 1, 3, tzinfo=timezone.utc),
        }
        for index in range(count)
    ]


def _phase1(tmp_path: Path, rows: list[dict]) -> Path:
    warehouse = tmp_path / "phase1"
    messages = warehouse / "silver" / "messages"
    messages.mkdir(parents=True)
    pq.write_table(pa.Table.from_pylist(rows), messages / "messages.parquet")
    manifests = warehouse / "manifests"
    manifests.mkdir(parents=True)
    with (manifests / "source_file_registry.csv").open("w", encoding="utf-8", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=["source_file_id"])
        writer.writeheader()
        writer.writerow({"source_file_id": "source-1"})
    return warehouse


def _classifications(rows: list[dict]) -> list[dict]:
    classifications = []
    for row in rows:
        classification_base = {key: value for key, value in row.items() if key not in {"source_file_id", "source_observation_id"}}
        classifications.append({
            **classification_base, "content": row["body"], "label_id": "c01_housing", "label_name": "住房", "score": 0.8,
            "topic_l1_id": "c01_housing", "topic_l2_id": None, "confidence": 0.8,
            "score_type": "predicted_probability", "threshold": 0.35,
            "classification_status": "weak_labeled", "review_status": "pending_review",
            "model_version": "synthetic-model", "taxonomy_version": "phase1-candidate-0.1.0",
            "backend": "synthetic", "reason": "unit-test",
            "classified_at": datetime.now(timezone.utc).isoformat(),
            "classification_run_id": "synthetic-run", "weak_label_only": True, "is_gold": False,
        })
    return classifications


def _snapshot(tmp_path: Path, rows: list[dict], *, name: str = "candidate", classification_rows: list[dict] | None = None, history_rows: list[dict] | None = None, current_rows: list[dict] | None = None, incremental_sources: list[dict] | None = None) -> Path:
    standard = load_standard(PROJECT_ROOT)
    standard_rows = [map_phase1_row(row, standard) for row in rows]
    standard_path = tmp_path / name / "standard_observations.parquet"
    standard_path.parent.mkdir(parents=True, exist_ok=True)
    pq.write_table(build_standard_table(standard_rows, standard), standard_path)
    index_path = tmp_path / name / "current_message_index.parquet"
    pq.write_table(pa.Table.from_pylist(current_rows if current_rows is not None else rows), index_path)
    inputs = {"standard_observations": standard_path, "current_message_index": index_path}
    if classification_rows is not None:
        classification_path = tmp_path / name / "classification_input.parquet"
        pq.write_table(pa.Table.from_pylist(classification_rows), classification_path)
        inputs["classification_input"] = classification_path
    if history_rows is not None:
        history_path = tmp_path / name / "history_versions.parquet"
        pq.write_table(pa.Table.from_pylist(history_rows), history_path)
        inputs["history_versions"] = history_path
    root = tmp_path / f"{name}_root"
    snapshot_manifest = {
        "snapshot_id": name, "schema_version": "rads-v1.0-candidate",
        "pipeline_version": "phase1-v0.5", "taxonomy_version": "phase1-candidate-0.1.0",
        "source": {"kind": "synthetic-unit-test"},
    }
    if incremental_sources is not None:
        snapshot_manifest["incremental_sources"] = incremental_sources
    build_candidate_snapshot(
        input_paths=inputs, output_root=root,
        manifest=snapshot_manifest,
    )
    publish_snapshot(root, name)
    return root


def _release_evidence(tmp_path: Path, snapshot_id: str, *, release_status: str = "released") -> None:
    release_root = tmp_path / "phase2_releases"
    release_root.mkdir(parents=True, exist_ok=True)
    candidate_root = tmp_path / "candidate_root"
    manifest_path = candidate_root / "snapshots" / snapshot_id / "manifest.json"
    binding = {
        "candidate_root": str(candidate_root.resolve()),
        "manifest_sha256": hashlib.sha256(manifest_path.read_bytes()).hexdigest(),
    }
    drill = {
        "status": "PASS", "current_pointer": f"snapshots/{snapshot_id}",
        "operations": [{"operation": "rollback", "snapshot_id": "drill-002", "restored_snapshot_id": snapshot_id}],
        "final_verification": {"valid": True}, **binding,
    }
    manifest = {
        "release_status": release_status, "approval_status": "pending_approval" if release_status == "candidate" else "approved",
        "approved_for_production": release_status == "released",
        "current_snapshot_id": snapshot_id, "current_pointer": f"snapshots/{snapshot_id}",
        "rollback_drill": {"status": "PASS", "drill_snapshot_id": "drill-002", "restored_snapshot_id": snapshot_id},
        **binding,
    }
    (release_root / "release_drill_results.json").write_text(json.dumps(drill), encoding="utf-8")
    (release_root / "DATA_RELEASE_MANIFEST.json").write_text(json.dumps(manifest), encoding="utf-8")


def _standard_only_snapshot(tmp_path: Path, rows: list[dict], mutate=None) -> Path:
    standard = load_standard(PROJECT_ROOT)
    records = [map_phase1_row(row, standard) for row in rows]
    if mutate is not None:
        mutate(records)
    path = tmp_path / "candidate" / "standard_observations.parquet"
    path.parent.mkdir(parents=True)
    pq.write_table(build_standard_table(records, standard), path)
    root = tmp_path / "candidate_root"
    build_candidate_snapshot(input_paths={"standard_observations": path}, output_root=root, manifest={"snapshot_id": "candidate", "source": {"kind": "synthetic-unit-test"}})
    publish_snapshot(root, "candidate")
    return root


def test_valid_snapshot_checks_pass_but_unrun_items_remain_not_run(tmp_path: Path) -> None:
    rows = _raw_rows()
    phase1 = _phase1(tmp_path, rows)
    root = _snapshot(tmp_path, rows)
    result = validate_snapshot(root, phase1, tmp_path / "evidence")
    assert result["status"] == "NOT_RUN"
    for name in ("schema", "validity", "missingness", "mapping", "version", "traceability", "sensitive_scan", "snapshot_hashes", "current_pointer", "snapshot_manifest_verification"):
        assert result["checks"][name]["status"] == "PASS", (name, result["checks"][name])
    assert result["checks"]["release_rollback"]["status"] == "NOT_RUN"
    assert result["checks"]["classification_writeback"]["status"] == "NOT_RUN"
    assert result["candidate_rows"] == 8
    assert result["raw_text_in_evidence"] is False
    assert (tmp_path / "evidence" / "DATA_QUALITY_ACCEPTANCE.md").is_file()


def test_direct_snapshot_path_uses_correct_manifest_verifier_root(tmp_path: Path) -> None:
    rows = _raw_rows(1)
    phase1 = _phase1(tmp_path, rows)
    root = _snapshot(tmp_path, rows)
    result = validate_snapshot(root / "snapshots" / "candidate", phase1, tmp_path / "evidence")
    assert result["checks"]["snapshot_manifest_verification"]["status"] == "PASS"
    assert result["checks"]["snapshot_hashes"]["status"] == "PASS"
    assert result["checks"]["current_pointer"]["status"] == "PASS"
    assert result["candidate_root"] == str(root.resolve())
    assert result["acceptance_scope"] == "snapshot_content"


def test_pre_publish_snapshot_locates_candidate_root_and_keeps_not_run(tmp_path: Path) -> None:
    rows = _raw_rows(1)
    phase1 = _phase1(tmp_path, rows)
    standard = load_standard(PROJECT_ROOT)
    path = tmp_path / "candidate" / "standard_observations.parquet"
    path.parent.mkdir(parents=True)
    pq.write_table(build_standard_table([map_phase1_row(rows[0], standard)], standard), path)
    root = tmp_path / "candidate_root"
    build_candidate_snapshot(input_paths={"standard_observations": path}, output_root=root, manifest={"snapshot_id": "candidate", "source": {"kind": "synthetic-unit-test"}})
    result = validate_snapshot(root / "snapshots" / "candidate", phase1, tmp_path / "evidence")
    assert result["candidate_root"] == str(root.resolve())
    assert result["acceptance_scope"] == "snapshot_content_pre_publish"
    assert result["checks"]["current_pointer"]["status"] == "NOT_RUN"
    assert result["checks"]["current_pointer"]["reason"] == "pre_publish"
    assert result["checks"]["release_rollback"]["status"] == "NOT_RUN"
    assert result["status"] == "NOT_RUN"


def test_snapshot_hash_corruption_fails(tmp_path: Path) -> None:
    rows = _raw_rows(1)
    phase1 = _phase1(tmp_path, rows)
    root = _snapshot(tmp_path, rows)
    parquet = next((root / "snapshots" / "candidate").rglob("*.parquet"))
    parquet.write_bytes(parquet.read_bytes() + b"corruption")
    result = validate_snapshot(root, phase1, tmp_path / "evidence")
    assert result["status"] == "FAIL"
    assert result["checks"]["snapshot_hashes"]["status"] == "FAIL"
    assert result["checks"]["snapshot_manifest_verification"]["status"] == "FAIL"


def test_sensitive_patterns_fail_without_emitting_values(tmp_path: Path) -> None:
    rows = _raw_rows(1)
    rows[0]["body"] = "请联系13800138000反映合成测试问题"
    phase1 = _phase1(tmp_path, rows)
    root = _snapshot(tmp_path, rows)
    result = validate_snapshot(root, phase1, tmp_path / "evidence")
    assert result["checks"]["sensitive_scan"]["status"] == "FAIL"
    assert result["checks"]["sensitive_scan"]["rows_with_patterns"] == 1  # current-index raw representation
    assert result["checks"]["sensitive_scan"]["internal_raw_pattern_rows"] == 1  # L2 standard raw is informational
    assert "13800138000" not in (tmp_path / "evidence" / "validation.json").read_text(encoding="utf-8")


def test_l2_standard_raw_pii_is_informational_not_failure(tmp_path: Path) -> None:
    rows = _raw_rows(1)
    rows[0]["body"] = "请联系13800138000反映合成测试问题"
    phase1 = _phase1(tmp_path, rows)
    root = _standard_only_snapshot(tmp_path, rows)
    result = validate_snapshot(root, phase1, tmp_path / "evidence")
    check = result["checks"]["sensitive_scan"]
    assert check["status"] == "PASS"
    assert check["internal_raw_pattern_rows"] == 1
    assert check["rows_with_patterns"] == 0


def test_l2_standard_masked_pii_leak_still_fails(tmp_path: Path) -> None:
    rows = _raw_rows(1)
    phase1 = _phase1(tmp_path, rows)

    def leak(records: list[dict]) -> None:
        records[0]["content_masked"] = "请联系13800138000反映合成测试问题"

    root = _standard_only_snapshot(tmp_path, rows, mutate=leak)
    result = validate_snapshot(root, phase1, tmp_path / "evidence")
    assert result["checks"]["sensitive_scan"]["status"] == "FAIL"
    assert result["checks"]["sensitive_scan"]["rows_with_patterns"] == 1


def test_validity_uses_eligible_for_public_case(tmp_path: Path) -> None:
    rows = _raw_rows(1)
    rows[0]["eligible_for_public_case"] = False
    phase1 = _phase1(tmp_path, rows)
    root = _snapshot(tmp_path, rows)
    result = validate_snapshot(root, phase1, tmp_path / "evidence")
    check = result["checks"]["validity"]
    assert check["status"] == "PASS"
    assert check["eligible_for_public_case_false"] >= 1
    assert "valid_for_public_case_false" not in check


def test_missing_core_schema_field_fails(tmp_path: Path) -> None:
    rows = _raw_rows(1)
    phase1 = _phase1(tmp_path, rows)
    standard = load_standard(PROJECT_ROOT)
    table = build_standard_table([map_phase1_row(rows[0], standard)], standard).drop(["source_url"])
    path = tmp_path / "candidate" / "standard_observations.parquet"
    path.parent.mkdir(parents=True)
    pq.write_table(table, path)
    index_path = tmp_path / "candidate" / "current_message_index.parquet"
    pq.write_table(pa.Table.from_pylist(rows), index_path)
    root = tmp_path / "candidate_root"
    build_candidate_snapshot(input_paths={"standard_observations": path, "current_message_index": index_path}, output_root=root, manifest={"snapshot_id": "candidate", "schema_version": "rads-v1.0-candidate"})
    publish_snapshot(root, "candidate")
    result = validate_snapshot(root, phase1, tmp_path / "evidence")
    assert result["checks"]["schema"]["status"] == "FAIL"
    assert "source_url" in result["checks"]["schema"]["missing_by_file"]


def test_classification_contract_is_used_when_full_rows_and_index_exist(tmp_path: Path) -> None:
    rows = _raw_rows(2)
    phase1 = _phase1(tmp_path, rows)
    classifications = []
    for row in rows:
        classification_base = {key: value for key, value in row.items() if key not in {"source_file_id", "source_observation_id"}}
        classifications.append({
            **classification_base, "content": row["body"], "label_id": "c01_housing", "label_name": "住房", "score": 0.8,
            "topic_l1_id": "c01_housing", "topic_l2_id": None, "confidence": 0.8,
            "score_type": "predicted_probability", "threshold": 0.35,
            "classification_status": "weak_labeled", "review_status": "pending_review",
            "model_version": "synthetic-model", "taxonomy_version": "phase1-candidate-0.1.0",
            "backend": "synthetic", "reason": "unit-test",
            "classified_at": datetime.now(timezone.utc).isoformat(),
            "classification_run_id": "synthetic-run", "weak_label_only": True, "is_gold": False,
        })
    root = _snapshot(tmp_path, rows, classification_rows=classifications)
    result = validate_snapshot(root, phase1, tmp_path / "evidence")
    check = result["checks"]["classification_writeback"]
    assert check["contract_validator_used"] is True
    assert check["contract_rows"] == 2
    assert check["contract_invalid_rows"] == 0
    assert check["status"] == "PASS"
    assert result["checks"]["traceability"]["status"] == "PASS"


def test_history_versions_do_not_require_content_hash(tmp_path: Path) -> None:
    rows = _raw_rows(2)
    phase1 = _phase1(tmp_path, rows)
    history = []
    for row in rows:
        item = {key: value for key, value in row.items() if key != "content_hash"}
        item["is_current"] = True
        history.append(item)
    root = _snapshot(tmp_path, rows, history_rows=history)
    result = validate_snapshot(root, phase1, tmp_path / "evidence")
    assert result["checks"]["schema"]["status"] == "PASS"
    assert result["checks"]["traceability"]["status"] == "PASS"
    assert "content_hash" not in result["checks"]["traceability"]["missing_by_field"]


def test_validate_release_references_prior_without_rescan(tmp_path: Path) -> None:
    rows = _raw_rows(1)
    root = _snapshot(tmp_path, rows)
    _release_evidence(tmp_path, "candidate")
    prior = {"status": "PASS", "snapshot_dir": str(root / "snapshots" / "candidate"), "content_acceptance": {"status": "PASS"}}
    result = validate_release(root, "candidate", tmp_path / "release_evidence", prior)
    assert result["status"] == "PASS"
    assert result["acceptance_scope"] == "post_drill_release"
    assert result["row_rescan_performed"] is False
    assert result["prior_validation"]["status"] == "PASS"
    assert result["prior_validation"]["executed"] is False
    assert result["prior_validation"]["counted_as_new_pass"] is False
    assert result["new_pass_count"] == 4  # pointer, snapshot, rollback, manifest; prior binding excluded
    assert (tmp_path / "release_evidence" / "release_validation.json").is_file()


def test_validate_release_candidate_manifest_requires_review(tmp_path: Path) -> None:
    rows = _raw_rows(1)
    root = _snapshot(tmp_path, rows)
    _release_evidence(tmp_path, "candidate", release_status="candidate")
    result = validate_release(root, "candidate", tmp_path / "release_evidence")
    assert result["status"] == "REVIEW_REQUIRED"
    assert result["checks"]["release_manifest"]["status"] == "REVIEW_REQUIRED"
    assert result["checks"]["rollback_evidence"]["status"] == "PASS"


def test_validate_release_missing_drill_evidence_stays_not_run(tmp_path: Path) -> None:
    rows = _raw_rows(1)
    root = _snapshot(tmp_path, rows)
    result = validate_release(root, "candidate", tmp_path / "release_evidence")
    assert result["status"] == "NOT_RUN"
    assert result["checks"]["rollback_evidence"]["status"] == "NOT_RUN"
    assert result["checks"]["release_manifest"]["status"] == "NOT_RUN"


def test_validate_release_wrong_current_pointer_fails(tmp_path: Path) -> None:
    rows = _raw_rows(1)
    root = _snapshot(tmp_path, rows)
    (root / "CURRENT").write_text("snapshots/other", encoding="utf-8")
    result = validate_release(root, "candidate", tmp_path / "release_evidence")
    assert result["status"] == "FAIL"
    assert result["checks"]["current_pointer"]["status"] == "FAIL"


def test_benchmark_processing_compares_phase1_baseline(tmp_path: Path) -> None:
    def process() -> dict:
        return {"rows": 100}

    report = benchmark_processing(process, evidence_dir=tmp_path, baseline={"records_per_sec": 50})
    assert report["status"] == "MEASURED"
    assert report["rows_processed"] == 100
    assert report["records_per_sec"] > 0
    assert report["phase1_comparison"]["rps_ratio"] > 0
    assert report["accuracy_claimed"] is False
    assert report["gpu_used"] is False
    assert (tmp_path / "processing_benchmark.json").is_file()
    assert (tmp_path / "processing_benchmark.md").is_file()


def test_storage_metrics_do_not_write_storage_report(tmp_path: Path) -> None:
    root = tmp_path / "storage"
    root.mkdir()
    pq.write_table(pa.table({"value": [1, 2, 3]}), root / "part.parquet")
    (root / "note.txt").write_text("synthetic", encoding="utf-8")
    report = measure_storage_metrics(root, tmp_path / "evidence")
    assert report["status"] == "MEASURED"
    assert report["parquet_rows"] == 3
    assert report["files"] == 2
    assert (tmp_path / "evidence" / "storage_metrics.json").is_file()
    assert not (tmp_path / "evidence" / "storage_report.md").exists()


def test_partial_scan_never_marks_row_checks_pass(tmp_path: Path) -> None:
    rows = _raw_rows(4)
    phase1 = _phase1(tmp_path, rows)
    root = _snapshot(tmp_path, rows)
    result = validate_snapshot(root, phase1, tmp_path / "evidence", max_rows=1)
    assert result["partial_scan"] is True
    assert result["status"] == "REVIEW_REQUIRED"
    assert result["checks"]["sensitive_scan"]["status"] == "REVIEW_REQUIRED"
    assert result["checks"]["traceability"]["status"] == "REVIEW_REQUIRED"


def test_validation_separates_dataset_denominators_and_not_applicable_fields(tmp_path: Path) -> None:
    rows = _raw_rows(2)
    phase1 = _phase1(tmp_path, rows)
    classifications = [
        {
            "message_id": row["message_id"], "content_hash": row["content_hash"],
            "title_masked": "合成标题", "content_masked": "合成分类输入",
            "schema_version": "rads-v1.0-candidate",
            "cleaning_version": "rads-cleaning-1.0-candidate",
            "classification_status": "not_run",
        }
        for row in rows
    ]
    history = [
        {
            "source_observation_id": row["source_observation_id"],
            "message_id": row["message_id"], "identity_key": row["identity_key"],
            "version_no": 1, "is_current": True, "source_file_id": row["source_file_id"],
            "source_order": index,
        }
        for index, row in enumerate(rows)
    ]
    root = _snapshot(tmp_path, rows, classification_rows=classifications, history_rows=history)
    result = validate_snapshot(root, phase1, tmp_path / "evidence")

    mapping = result["checks"]["mapping"]
    assert mapping["count_scope"] == "cumulative_non_message_rows"
    assert mapping["unknown_city_rows"] == 4  # legacy cumulative includes two N/A rows in each pointer dataset
    assert mapping["by_dataset"]["history_versions"]["unknown_city_rows"] == 0
    assert mapping["by_dataset"]["history_versions"]["city_field_applicability"] == "NOT_APPLICABLE"
    assert mapping["by_dataset"]["classification_input"]["unknown_city_rows"] == 0
    assert mapping["by_dataset"]["classification_input"]["city_field_applicability"] == "NOT_APPLICABLE"
    assert mapping["by_dataset"]["current_message_index"]["city_rows_checked"] == 2

    classification = result["checks"]["classification_writeback"]
    assert classification["count_scope"] == "cumulative_non_message_rows"
    assert classification["not_run_rows"] == 4
    assert classification["by_dataset"]["standard_observations"]["not_run_rows"] == 2
    assert classification["by_dataset"]["current_message_index"]["not_run_rows"] == 0
    assert classification["by_dataset"]["current_message_index"]["classification_status_applicability"] == "NOT_APPLICABLE"
    assert classification["by_dataset"]["classification_input"]["not_run_rows"] == 2
    assert classification["by_dataset"]["history_versions"]["not_run_rows"] == 0
    assert classification["by_dataset"]["history_versions"]["classification_status_applicability"] == "NOT_APPLICABLE"

    missingness = result["checks"]["missingness"]
    assert missingness["count_scope"] == "cumulative_non_message_rows"
    standard_content = missingness["by_dataset"]["standard_observations"]["fields"]["content"]
    assert standard_content["applicability"] == "APPLICABLE"
    assert standard_content["missing_count"] == 0
    assert standard_content["missing_denominator"] == 2
    history_content = missingness["by_dataset"]["history_versions"]["fields"]["content"]
    assert history_content["applicability"] == "NOT_APPLICABLE"
    assert history_content["missing_count"] is None
    assert history_content["missing_denominator"] is None
    for name in ("standard_observations", "current_message_index", "classification_input", "history_versions"):
        assert missingness["by_dataset"][name]["rows_total"] == 2


def test_validation_uses_real_current_index_schema_for_dataset_counts(tmp_path: Path) -> None:
    rows = _raw_rows(2)
    phase1 = _phase1(tmp_path, rows)
    standard = load_standard(PROJECT_ROOT)
    current_rows = [
        {field: mapped.get(field) for field in INDEX_FIELDS}
        for mapped in (map_phase1_row(row, standard) for row in rows)
    ]
    assert len(current_rows[0]) == 43
    root = _snapshot(tmp_path, rows, current_rows=current_rows)
    result = validate_snapshot(root, phase1, tmp_path / "evidence")
    check = result["checks"]["classification_writeback"]["by_dataset"]["current_message_index"]
    assert check["classification_status_applicability"] == "APPLICABLE"
    assert check["classification_rows_checked"] == 2
    assert check["not_run_rows"] == 2
    assert result["checks"]["classification_writeback"]["not_run_rows"] == 4  # standard + current representations


def test_incremental_snapshot_traceability_accepts_registered_batch(tmp_path: Path) -> None:
    rows = _raw_rows(2)
    file_sha256 = "a" * 64
    for row in rows:
        row["source_file_id"] = "batch:batch-1"
        row["source_file_sha256"] = file_sha256
    phase1 = _phase1(tmp_path, rows)
    history = [
        {
            "source_observation_id": row["source_observation_id"], "message_id": row["message_id"],
            "identity_key": row["identity_key"], "version_no": 1, "is_current": True,
            "source_file_id": row["source_file_id"], "source_order": index,
        }
        for index, row in enumerate(rows)
    ]
    sources = [{"source_file_id": "batch:batch-1", "batch_id": "batch-1", "file_sha256": file_sha256, "records": 2}]
    root = _snapshot(tmp_path, rows, history_rows=history, incremental_sources=sources)
    result = validate_snapshot(root, phase1, tmp_path / "evidence")
    traceability = result["checks"]["traceability"]
    assert traceability["status"] == "PASS"
    assert traceability["incremental_sources_registered"] == 1
    assert traceability["incremental_batch_rows_accepted"] == 6
    assert traceability["incremental_batch_rows_hash_mismatch"] == 0
    assert traceability["incremental_batch_rows_hash_not_applicable"] == 2
    assert traceability["unregistered_source_file_rows"] == 0


def test_incremental_standard_and_current_require_matching_batch_hash(tmp_path: Path) -> None:
    rows = _raw_rows(2)
    for row in rows:
        row["source_file_id"] = "batch:batch-1"
        row["source_file_sha256"] = "a" * 64
    phase1 = _phase1(tmp_path, rows)
    history = [
        {
            "source_observation_id": row["source_observation_id"], "message_id": row["message_id"],
            "identity_key": row["identity_key"], "version_no": 1, "is_current": True,
            "source_file_id": row["source_file_id"], "source_order": index,
        }
        for index, row in enumerate(rows)
    ]
    sources = [{"source_file_id": "batch:batch-1", "batch_id": "batch-1", "file_sha256": "b" * 64, "records": 2}]
    root = _snapshot(tmp_path, rows, history_rows=history, incremental_sources=sources)
    result = validate_snapshot(root, phase1, tmp_path / "evidence")
    traceability = result["checks"]["traceability"]
    assert traceability["status"] == "FAIL"
    assert traceability["incremental_batch_rows_hash_mismatch"] == 4
    assert traceability["incremental_batch_rows_hash_not_applicable"] == 2
    assert traceability["incremental_batch_rows_accepted"] == 2
    assert traceability["unregistered_source_file_rows"] == 4


def test_duplicate_current_message_id_fails_validation(tmp_path: Path) -> None:
    rows = _raw_rows(2)
    phase1 = _phase1(tmp_path, rows)
    root = _snapshot(tmp_path, rows, current_rows=[rows[0], rows[0]])
    result = validate_snapshot(root, phase1, tmp_path / "evidence")
    assert result["status"] == "FAIL"
    check = result["checks"]["current_primary_key"]
    assert check["status"] == "FAIL"
    assert check["duplicate_message_id_rows"] == 1
    assert check["distinct_message_ids"] == 1


def test_duplicate_current_identity_key_fails_validation(tmp_path: Path) -> None:
    rows = _raw_rows(2)
    phase1 = _phase1(tmp_path, rows)
    current_rows = [dict(rows[0]), dict(rows[1])]
    current_rows[1]["identity_key"] = current_rows[0]["identity_key"]
    root = _snapshot(tmp_path, rows, current_rows=current_rows)
    result = validate_snapshot(root, phase1, tmp_path / "evidence")
    assert result["status"] == "FAIL"
    check = result["checks"]["current_identity_key"]
    assert check["status"] == "FAIL"
    assert check["duplicate_identity_key_rows"] == 1
    assert check["distinct_identity_keys"] == 1


def test_sensitive_pattern_counts_are_row_based_without_identity_sets(tmp_path: Path) -> None:
    rows = _raw_rows(2)
    rows[0]["body"] = "合成测试电话13800138000"
    phase1 = _phase1(tmp_path, rows)
    root = _snapshot(tmp_path, rows, current_rows=[rows[0], rows[0]])
    result = validate_snapshot(root, phase1, tmp_path / "evidence")
    assert result["checks"]["sensitive_scan"]["rows_with_patterns"] == 2


def test_duplicate_current_index_cannot_disable_classification_validation(tmp_path: Path) -> None:
    rows = _raw_rows(2)
    phase1 = _phase1(tmp_path, rows)
    root = _snapshot(tmp_path, rows, current_rows=[rows[0], rows[0]], classification_rows=_classifications(rows))
    result = validate_snapshot(root, phase1, tmp_path / "evidence")
    assert result["status"] == "FAIL"
    assert result["checks"]["classification_contract_index"]["status"] == "FAIL"
    assert result["checks"]["classification_contract_index"]["error"]["error_type"] == "ValueError"
    assert result["checks"]["classification_writeback"]["status"] == "FAIL"


def test_privacy_scanner_import_failure_blocks_pass(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    rows = _raw_rows(1)
    phase1 = _phase1(tmp_path, rows)
    root = _snapshot(tmp_path, rows)
    monkeypatch.setattr(validation_module, "_load_privacy_scanner", lambda: None)
    result = validate_snapshot(root, phase1, tmp_path / "evidence")
    assert result["status"] == "FAIL"
    assert result["checks"]["sensitive_scan"]["status"] == "FAIL"


def test_missing_source_registry_blocks_traceability_pass(tmp_path: Path) -> None:
    rows = _raw_rows(1)
    phase1 = _phase1(tmp_path, rows)
    (phase1 / "manifests" / "source_file_registry.csv").unlink()
    root = _snapshot(tmp_path, rows)
    result = validate_snapshot(root, phase1, tmp_path / "evidence")
    assert result["checks"]["traceability"]["status"] in {"FAIL", "REVIEW_REQUIRED"}
    assert result["status"] != "PASS"


def test_empty_source_registry_fails_traceability(tmp_path: Path) -> None:
    rows = _raw_rows(1)
    phase1 = _phase1(tmp_path, rows)
    (phase1 / "manifests" / "source_file_registry.csv").write_text("source_file_id\n", encoding="utf-8")
    root = _snapshot(tmp_path, rows)
    result = validate_snapshot(root, phase1, tmp_path / "evidence")
    assert result["checks"]["traceability"]["status"] == "FAIL"
    assert result["checks"]["traceability"]["source_registry_missing"] is True
    assert result["checks"]["traceability"]["unregistered_source_file_rows"] > 0


def test_missing_standard_validator_blocks_pass(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    rows = _raw_rows(1)
    phase1 = _phase1(tmp_path, rows)
    root = _snapshot(tmp_path, rows)
    monkeypatch.setattr(validation_module, "_load_standard", lambda root: None)
    result = validate_snapshot(root, phase1, tmp_path / "evidence")
    assert result["checks"]["validity"]["status"] == "REVIEW_REQUIRED"
    assert result["checks"]["schema"]["status"] in {"FAIL", "REVIEW_REQUIRED"}
    assert result["status"] != "PASS"


def test_taxonomy_parse_failure_blocks_pass(tmp_path: Path) -> None:
    rows = _raw_rows(1)
    phase1 = _phase1(tmp_path, rows)
    root = _snapshot(tmp_path, rows)
    taxonomy = tmp_path / "national-agent" / "configs" / "taxonomy.yaml"
    taxonomy.parent.mkdir(parents=True)
    taxonomy.write_text("labels: [", encoding="utf-8")
    result = validate_snapshot(root, phase1, tmp_path / "evidence", project_root=tmp_path)
    assert result["checks"]["taxonomy"]["status"] == "FAIL"
    assert result["checks"]["taxonomy"]["error_type"] is not None
    assert result["status"] == "FAIL"


def test_validation_rejects_evidence_inside_formal_paths(tmp_path: Path) -> None:
    rows = _raw_rows(1)
    phase1 = _phase1(tmp_path, rows)
    root = _snapshot(tmp_path, rows)
    snapshot = root / "snapshots" / "candidate"
    with pytest.raises(ValueError, match="protected formal path"):
        validate_snapshot(snapshot, phase1, snapshot / "evidence")
    with pytest.raises(ValueError, match="protected formal path"):
        validate_snapshot(snapshot, phase1, phase1 / "evidence")


def test_current_index_built_once_for_multiple_classification_batches(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    rows = _raw_rows(1)
    phase1 = _phase1(tmp_path, rows)
    classifications = _classifications(rows) * 4100
    root = _snapshot(tmp_path, rows, classification_rows=classifications)
    calls = {"load": 0, "validate": 0}

    class FakeIndex:
        def close(self) -> None:
            pass

    def fake_load(path):
        calls["load"] += 1
        return FakeIndex()

    def fake_validate(rows, current_index, **kwargs):
        calls["validate"] += 1
        count = sum(1 for _ in rows)
        return {"valid": True, "row_count": count, "accepted_row_count": count, "rejected_row_count": 0, "errors": []}

    monkeypatch.setattr(contracts, "_load_current_index", fake_load)
    monkeypatch.setattr(contracts, "validate_classification_results", fake_validate)
    result = validate_snapshot(root, phase1, tmp_path / "evidence")
    assert calls == {"load": 1, "validate": 1}
    assert result["checks"]["classification_writeback"]["contract_rows"] == 4100


def test_duplicate_classification_message_across_batches_fails(tmp_path: Path) -> None:
    rows = _raw_rows(4097)
    phase1 = _phase1(tmp_path, rows)
    classifications = _classifications(rows)
    classifications[-1]["message_id"] = classifications[0]["message_id"]
    root = _snapshot(tmp_path, rows, classification_rows=classifications)
    result = validate_snapshot(root, phase1, tmp_path / "evidence")
    assert result["checks"]["classification_writeback"]["status"] == "FAIL"
    assert result["checks"]["classification_writeback"]["contract_invalid_rows"] >= 1


def test_snapshot_content_status_excludes_post_release_not_run() -> None:
    result = {"checks": {
        "schema": {"status": "PASS"}, "mapping": {"status": "PASS"},
        "release_rollback": {"status": "NOT_RUN"}, "classification_writeback": {"status": "NOT_RUN"},
        "classification_contract_index": {"status": "NOT_RUN"},
    }}
    status = snapshot_content_status(result)
    assert status["status"] == "PASS"
    assert status["production_approved"] is False
    blocked = snapshot_content_status({"checks": {"schema": {"status": "PASS"}, "traceability": {"status": "NOT_RUN"}}})
    assert blocked["status"] == "BLOCKED"
    failed = snapshot_content_status({"checks": {"schema": {"status": "FAIL"}, "release_rollback": {"status": "NOT_RUN"}}})
    assert failed["status"] == "BLOCKED"


def test_release_rejects_failed_prior_validation(tmp_path: Path) -> None:
    rows = _raw_rows(1)
    root = _snapshot(tmp_path, rows)
    _release_evidence(tmp_path, "candidate")
    prior = {"status": "FAIL", "snapshot_dir": str(root / "snapshots" / "candidate")}
    result = validate_release(root, "candidate", tmp_path / "release_evidence", prior)
    assert result["status"] == "FAIL"
    assert result["checks"]["prior_content_acceptance"]["status"] == "FAIL"


def test_release_uses_in_memory_evidence_without_circular_files(tmp_path: Path) -> None:
    rows = _raw_rows(1)
    root = _snapshot(tmp_path, rows)
    snapshot = root / "snapshots" / "candidate"
    binding = {
        "candidate_root": str(root.resolve()),
        "manifest_sha256": hashlib.sha256((snapshot / "manifest.json").read_bytes()).hexdigest(),
    }
    prior = {"status": "PASS", "snapshot_dir": str(snapshot), "content_acceptance": {"status": "PASS"}}
    rollback = {"status": "PASS", "restored_snapshot_id": "candidate", **binding}
    manifest = {"release_status": "released", "current_snapshot_id": "candidate", **binding}
    result = validate_release(root, "candidate", tmp_path / "release_evidence", prior, release_manifest=manifest, rollback_evidence=rollback)
    assert result["status"] == "PASS"
    assert result["checks"]["rollback_evidence"]["candidate_root_match"] is True
    assert result["checks"]["release_manifest"]["manifest_sha256_match"] is True


def test_release_rejects_mismatched_evidence_binding(tmp_path: Path) -> None:
    rows = _raw_rows(1)
    root = _snapshot(tmp_path, rows)
    snapshot = root / "snapshots" / "candidate"
    prior = {"status": "PASS", "snapshot_dir": str(snapshot)}
    rollback = {"status": "PASS", "restored_snapshot_id": "candidate", "candidate_root": str(tmp_path / "other"), "manifest_sha256": "0" * 64}
    manifest = {"release_status": "released", "current_snapshot_id": "candidate", "candidate_root": str(root), "manifest_sha256": "0" * 64}
    result = validate_release(root, "candidate", tmp_path / "release_evidence", prior, release_manifest=manifest, rollback_evidence=rollback)
    assert result["status"] == "FAIL"
    assert result["checks"]["rollback_evidence"]["status"] == "FAIL"
    assert result["checks"]["release_manifest"]["status"] == "FAIL"


def test_release_records_prior_validation_sha256(tmp_path: Path) -> None:
    rows = _raw_rows(1)
    root = _snapshot(tmp_path, rows)
    _release_evidence(tmp_path, "candidate")
    prior_path = tmp_path / "prior.json"
    prior_path.write_text(json.dumps({"status": "PASS", "snapshot_dir": str(root / "snapshots" / "candidate")}), encoding="utf-8")
    result = validate_release(root, "candidate", tmp_path / "release_evidence", prior_path)
    assert result["prior_validation"]["sha256"] == hashlib.sha256(prior_path.read_bytes()).hexdigest()


def test_phase2_evidence_helpers_reject_formal_paths(tmp_path: Path) -> None:
    candidate = tmp_path / "candidate_root"
    candidate.mkdir()
    with pytest.raises(ValueError, match="protected formal path"):
        benchmark_processing(lambda: None, evidence_dir=PROJECT_ROOT / "national-agent" / "evidence")
    with pytest.raises(ValueError, match="protected formal path"):
        measure_storage_metrics(tmp_path, evidence_dir=PROJECT_ROOT / "warehouse" / "evidence")
    with pytest.raises(ValueError, match="protected formal path"):
        benchmark_processing(lambda: None, evidence_dir=PROJECT_ROOT / "data" / "evidence")
    with pytest.raises(ValueError, match="protected formal path"):
        benchmark_processing(lambda: None, evidence_dir=PROJECT_ROOT / "__MACOSX" / "evidence")
    with pytest.raises(ValueError, match="protected formal path"):
        validate_release(candidate, "candidate", candidate / "state" / "evidence")


def test_pre_publish_content_gate_allows_pointer_review_but_release_does_not(tmp_path: Path) -> None:
    rows = _raw_rows(1)
    phase1 = _phase1(tmp_path, rows)
    root = _snapshot(tmp_path, rows)
    prior_snapshot = root / "snapshots" / "prior"
    prior_snapshot.mkdir()
    (root / "CURRENT").write_text("snapshots/prior", encoding="utf-8")
    snapshot = root / "snapshots" / "candidate"
    result = validate_snapshot(snapshot, phase1, tmp_path / "evidence")
    assert result["checks"]["current_pointer"]["status"] == "REVIEW_REQUIRED"
    assert result["checks"]["validity"]["status"] == "PASS"
    gate = snapshot_content_status(result)
    assert gate["status"] == "REVIEW_REQUIRED", gate
    assert any(item["check"] == "current_pointer" for item in gate["allowed_reviews"])
    binding = {"candidate_root": str(root.resolve()), "manifest_sha256": hashlib.sha256((snapshot / "manifest.json").read_bytes()).hexdigest()}
    release = validate_release(
        root, "candidate", tmp_path / "release_evidence", result,
        release_manifest={"release_status": "released", "current_snapshot_id": "candidate", **binding},
        rollback_evidence={"status": "PASS", "restored_snapshot_id": "candidate", **binding},
    )
    assert release["checks"]["current_pointer"]["status"] == "FAIL"


def test_release_rejects_tampered_prior_validation_hash(tmp_path: Path) -> None:
    rows = _raw_rows(1)
    root = _snapshot(tmp_path, rows)
    snapshot = root / "snapshots" / "candidate"
    prior_path = tmp_path / "prior.json"
    prior_path.write_text(json.dumps({"status": "PASS", "snapshot_dir": str(snapshot)}), encoding="utf-8")
    binding = {"candidate_root": str(root.resolve()), "manifest_sha256": hashlib.sha256((snapshot / "manifest.json").read_bytes()).hexdigest()}
    manifest = {"release_status": "released", "current_snapshot_id": "candidate", "prior_validation_sha256": "0" * 64, **binding}
    rollback = {"status": "PASS", "restored_snapshot_id": "candidate", **binding}
    result = validate_release(root, "candidate", tmp_path / "release_evidence", prior_path, release_manifest=manifest, rollback_evidence=rollback)
    assert result["status"] == "FAIL"
    assert result["checks"]["prior_validation_hash_binding"]["status"] == "FAIL"


def test_release_requires_prior_hash_for_file_validation(tmp_path: Path) -> None:
    rows = _raw_rows(1)
    root = _snapshot(tmp_path, rows)
    snapshot = root / "snapshots" / "candidate"
    prior_path = tmp_path / "prior.json"
    prior_path.write_text(json.dumps({"status": "PASS", "snapshot_dir": str(snapshot)}), encoding="utf-8")
    binding = {"candidate_root": str(root.resolve()), "manifest_sha256": hashlib.sha256((snapshot / "manifest.json").read_bytes()).hexdigest()}
    manifest = {"release_status": "released", "current_snapshot_id": "candidate", **binding}
    rollback = {"status": "PASS", "restored_snapshot_id": "candidate", **binding}
    result = validate_release(root, "candidate", tmp_path / "release_evidence", prior_path, release_manifest=manifest, rollback_evidence=rollback)
    assert result["status"] == "FAIL"
    assert result["checks"]["prior_validation_hash_binding"]["status"] == "FAIL"


def test_production_approval_cannot_override_blocked_content(tmp_path: Path) -> None:
    rows = _raw_rows(1)
    root = _snapshot(tmp_path, rows)
    snapshot = root / "snapshots" / "candidate"
    binding = {"candidate_root": str(root.resolve()), "manifest_sha256": hashlib.sha256((snapshot / "manifest.json").read_bytes()).hexdigest()}
    prior = {"status": "FAIL", "production_approved": True, "snapshot_dir": str(snapshot), "checks": {"schema": {"status": "FAIL"}}}
    manifest = {"release_status": "released", "current_snapshot_id": "candidate", **binding}
    rollback = {"status": "PASS", "restored_snapshot_id": "candidate", **binding}
    result = validate_release(root, "candidate", tmp_path / "release_evidence", prior, release_manifest=manifest, rollback_evidence=rollback)
    assert result["status"] == "FAIL"
    assert result["checks"]["prior_content_acceptance"]["status"] == "FAIL"


def test_missing_snapshot_is_blocked_not_pass(tmp_path: Path) -> None:
    result = validate_snapshot(tmp_path / "missing", tmp_path / "phase1", tmp_path / "evidence")
    assert result["status"] == "BLOCKED"
    assert result["checks"]["snapshot_presence"]["status"] == "BLOCKED"
