from __future__ import annotations

import csv
from concurrent.futures import ThreadPoolExecutor
import hashlib
import json
import sys
import threading
from pathlib import Path

import polars as pl
import pyarrow as pa
import pytest

SRC = Path(__file__).resolve().parents[1] / "src"
if str(SRC) not in sys.path:
    sys.path.insert(0, str(SRC))

import national_agent.phase25.dedupe_hardening as dedupe_module  # noqa: E402
from national_agent.phase25.dedupe_hardening import (  # noqa: E402
    MAX_BATCH_ROWS,
    MATRIX_FIELDS,
    STAGE_ARTIFACTS,
    Checkpoint,
    ResourceGuard,
    SafeLog,
    SnapshotMismatchError,
    _add_pair,
    _analyze_d2,
    _artifact_hashes,
    _bucket_input_dataset,
    _build_file_matrix,
    _build_scenario_outputs,
    _bucket_index,
    _BucketWriters,
    _classify_pair,
    _collect_file_base_stats,
    _ensure_bucket_generation,
    _file_sha256,
    _consume_file_groups,
    _key_file_pair_count_expr,
    _null_safe_ne,
    _row_to_key,
    _run_key_bucket_pass,
    _snapshot_signature,
    _scenario_definitions,
    _tier_for_group,
    _tier_values,
    _update_scope_counters,
    _url_features,
    _url_scope_analysis,
    run,
)
from national_agent.phase25.safety import output_directory_lock  # noqa: E402


@pytest.fixture(autouse=True)
def _ignore_host_memory_pressure_in_unit_tests(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(
        "national_agent.phase25.dedupe_hardening._available_memory_bytes",
        lambda: 8 * 1024**3,
    )
    monkeypatch.setattr(
        "national_agent.phase25.dedupe_hardening._now_local",
        lambda: dedupe_module.datetime(2026, 12, 2, 3, 0, tzinfo=dedupe_module.ZoneInfo("Asia/Shanghai")),
    )


def test_deadline_gate_fires_at_cutoff() -> None:
    before = dedupe_module.datetime(2026, 12, 2, 7, 29, 59, tzinfo=dedupe_module.ZoneInfo("Asia/Shanghai"))
    at = dedupe_module.datetime(2026, 12, 2, 7, 30, 0, tzinfo=dedupe_module.ZoneInfo("Asia/Shanghai"))
    assert dedupe_module._deadline_reached(before) is False
    assert dedupe_module._deadline_reached(at) is True
    after = dedupe_module.datetime(2026, 12, 2, 7, 31, 0, tzinfo=dedupe_module.ZoneInfo("Asia/Shanghai"))
    assert dedupe_module._deadline_reached(after) is True


def test_resource_guard_blocks_after_cutoff(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(
        "national_agent.phase25.dedupe_hardening._available_memory_bytes",
        lambda: 8 * 1024**3,
    )
    monkeypatch.setattr(
        "national_agent.phase25.dedupe_hardening._now_local",
        lambda: dedupe_module.datetime(2026, 12, 2, 8, 0, tzinfo=dedupe_module.ZoneInfo("Asia/Shanghai")),
    )
    with pytest.raises(RuntimeError, match="cutoff_reached_no_new_long_task"):
        dedupe_module.ResourceGuard(tmp_path).check("unit_test_after_cutoff")


def _pair_row(**updates: object) -> dict:
    row = {
        "left_source_file_id": "sf_a",
        "right_source_file_id": "sf_b",
        "left_source_role": "crawler_data",
        "right_source_role": "crawler_data",
        "left_records": 10,
        "right_records": 10,
        "left_distinct_content": 10,
        "right_distinct_content": 10,
        "content_intersection": 10,
        "external_id_intersection": 0,
        "url_intersection": 0,
        "identity_intersection": 0,
        "title_body_intersection": 0,
        "body_intersection": 0,
        "content_date_consistent_groups": 10,
        "content_reply_consistent_groups": 10,
        "content_title_body_consistent_groups": 10,
        "identity_version_groups": 0,
        "identity_date_version_groups": 0,
        "identity_reply_version_groups": 0,
        "city_scope_conflict": "false",
        "platform_scope_conflict": "false",
        "mapping_evidence_edge": "false",
        "pair_origin": "hash_or_lineage_candidate",
    }
    row.update(updates)
    return row


def _group_row(**updates: object) -> dict:
    row = {
        "content_hash": "a" * 64,
        "candidate_records": 2,
        "source_file_ids": ["sf_a", "sf_b"],
        "source_roles": ["crawler_data", "summary_dataset"],
        "city_count": 1,
        "platform_count": 1,
        "city_quarter_count": 1,
        "city_unknown_records": 0,
        "platform_unknown_records": 0,
        "quarter_unknown_records": 0,
        "message_date_count": 1,
        "reply_date_count": 1,
        "reply_hash_count": 1,
        "title_hash_count": 1,
        "body_hash_count": 1,
        "title_body_hash_count": 1,
        "identity_key_type_count": 1,
        "external_id_distinct": 1,
        "external_id_file_pairs": 2,
        "url_distinct": 0,
        "url_file_pairs": 0,
    }
    row.update(updates)
    return row


def test_batch_limit_is_single_worker_contract() -> None:
    assert 0 < MAX_BATCH_ROWS <= 5000


def test_bucket_index_mod_semantics_consistent_16_to_64(monkeypatch: pytest.MonkeyPatch) -> None:
    values = ["0abcdef0123456789", "f123456789abcdef", "plain-key", "", "另一个键"]
    monkeypatch.setattr(dedupe_module, "BUCKET_COUNT", 16)
    old = [_bucket_index(value) for value in values]
    monkeypatch.setattr(dedupe_module, "BUCKET_COUNT", 64)
    new = [_bucket_index(value) for value in values]
    assert all(new_value % 16 == old_value for new_value, old_value in zip(new, old))


def test_hex_bucket_refinement_uses_all_64_buckets(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(dedupe_module, "BUCKET_COUNT", 64)
    values = [f"{primary:x}{secondary:x}" + "0" * 6 for primary in range(16) for secondary in (0, 4, 8, 12)]
    assert {_bucket_index(value) for value in values} == set(range(64))


def test_bucket_writers_bound_pending_rows_for_any_bucket_order(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(dedupe_module, "BUCKET_COUNT", 64)
    keys: dict[int, str] = {}
    for index in range(10000):
        key = f"bucket-key-{index}"
        keys.setdefault(_bucket_index(key), key)
        if len(keys) == 64:
            break
    assert len(keys) == 64
    assert _bucket_index(keys[63]) == 63
    assert pa.array([63], type=pa.int8()).to_pylist() == [63]
    schema = pa.schema([("key", pa.string()), ("value", pa.int64())])
    orders = [sorted(keys), sorted(keys, reverse=True), sorted(keys, key=lambda item: item % 2)]
    for order_index, order in enumerate(orders):
        writers = _BucketWriters(tmp_path / f"order-{order_index}", schema)
        max_pending = 0
        for bucket in order:
            batch = pa.RecordBatch.from_pydict({"key": [keys[bucket]] * 999, "value": list(range(999))}, schema=schema)
            writers.add(batch, "key")
            max_pending = max(max_pending, writers.pending_total_rows)
            assert writers.pending_total_rows <= 65536
        assert writers.pending_total_rows == 63936
        worst_batch = pa.RecordBatch.from_pydict({"key": [keys[63]] * 5000, "value": list(range(5000))}, schema=schema)
        writers.add(worst_batch, "key")
        max_pending = max(max_pending, writers.pending_total_rows)
        writers.close()
        assert max_pending <= 65536
        assert writers.pending_total_rows == 0


def test_bucket_writer_logical_output_hash_matches_large_buffer(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(dedupe_module, "BUCKET_COUNT", 64)
    keys: dict[int, str] = {}
    for index in range(10000):
        key = f"hash-key-{index}"
        keys.setdefault(_bucket_index(key), key)
        if len(keys) == 64:
            break
    ordered_keys = [keys[bucket] for bucket in sorted(keys)]
    schema = pa.schema([("key", pa.string()), ("value", pa.int64())])

    def produce(name: str, legacy_large_buffer: bool) -> str:
        directory = tmp_path / name
        writers = _BucketWriters(directory, schema)
        if legacy_large_buffer:
            writers.pending_limit_per_bucket = 50000
        for start in range(0, 70000, 1000):
            values = list(range(start, start + 1000))
            batch = pa.RecordBatch.from_pydict(
                {"key": [ordered_keys[value % 64] for value in values], "value": values},
                schema=schema,
            )
            writers.add(batch, "key")
        writers.close()
        frame = pl.concat([pl.read_parquet(path) for path in sorted(directory.glob("*.parquet"))]).sort(["key", "value"])
        assert frame.height == 70000
        payload = json.dumps(frame.to_dicts(), ensure_ascii=False, separators=(",", ":")).encode("utf-8")
        return hashlib.sha256(payload).hexdigest()

    assert produce("bounded", False) == produce("legacy-large", True)


def test_bucket_count_change_invalidates_bucket_stages(tmp_path: Path) -> None:
    work = tmp_path / "work"
    work.mkdir()
    (work / "stale-bucket.parquet").write_bytes(b"stale")
    checkpoint = Checkpoint(tmp_path / "checkpoint.json")
    checkpoint.state["bucket_count"] = 16
    checkpoint.state["completed_stages"] = ["dataset_reconciliation", "file_matrix", "url_scope", "d2_analysis", "final_outputs"]
    checkpoint.state["stage_artifact_hashes"] = {stage: {} for stage in STAGE_ARTIFACTS}
    checkpoint.save()
    assert _ensure_bucket_generation(tmp_path, checkpoint) is True
    assert checkpoint.state["bucket_count"] == 64
    assert checkpoint.state["bucket_index_version"] == 2
    assert checkpoint.state["completed_stages"] == ["url_scope"]
    assert not work.exists()
    assert set(checkpoint.state["stage_artifact_hashes"]) == {"url_scope"}


def test_file_matrix_stage_artifacts_match_actual_parquet_output(tmp_path: Path) -> None:
    output_dir = tmp_path / "output"
    output_dir.mkdir()
    for name in STAGE_ARTIFACTS["file_matrix"]:
        (output_dir / name).write_bytes(b"artifact")
    checkpoint = Checkpoint(tmp_path / "checkpoint.json")
    dedupe_module._record_stage_artifacts(output_dir, checkpoint, "file_matrix")
    assert "file_stats.parquet" in checkpoint.state["stage_artifact_hashes"]["file_matrix"]
    assert dedupe_module._stage_artifacts_valid(output_dir, checkpoint, "file_matrix") is True


def test_bucket_index_version_change_invalidates_stale_buckets(tmp_path: Path) -> None:
    work = tmp_path / "work"
    work.mkdir()
    (work / "stale.parquet").write_bytes(b"stale")
    checkpoint = Checkpoint(tmp_path / "checkpoint.json")
    checkpoint.state["bucket_count"] = 64
    checkpoint.state["bucket_index_version"] = 1
    checkpoint.state["completed_stages"] = ["file_matrix", "d2_analysis"]
    checkpoint.state["stage_artifact_hashes"] = {"file_matrix": {}, "d2_analysis": {}}
    checkpoint.save()
    assert _ensure_bucket_generation(tmp_path, checkpoint) is True
    assert checkpoint.state["bucket_index_version"] == 2
    assert checkpoint.state["completed_stages"] == []
    assert checkpoint.state["stage_artifact_hashes"] == {}
    assert not work.exists()


def test_resource_snapshot_records_process_memory(tmp_path: Path) -> None:
    snapshot = ResourceGuard(tmp_path).snapshot()
    metrics = snapshot["process_memory"]
    assert metrics
    assert metrics["private_bytes"] > 0
    assert metrics["peak_working_set_bytes"] > 0
    assert metrics["commit_bytes"] >= metrics["private_bytes"]


def test_output_entry_rejects_protected_warehouse_gold_path() -> None:
    project_root = Path(__file__).resolve().parents[2]
    with pytest.raises(ValueError, match="protected path"):
        run(output_dir=project_root / "warehouse" / "gold" / "q", stage="keys")


def _write_snapshot_fixture(root: Path, snapshot_id: str, payload: bytes = b"parquet-placeholder") -> Path:
    snapshot = root / snapshot_id
    input_dir = snapshot / "datasets" / "standard_observations"
    input_dir.mkdir(parents=True)
    input_path = input_dir / "part-00000.parquet"
    input_path.write_bytes(payload)
    manifest = {
        "snapshot_id": snapshot_id,
        "files": [{
            "path": "datasets/standard_observations/part-00000.parquet",
            "bytes": len(payload),
            "rows": 1,
            "sha256": _file_sha256(input_path),
        }],
    }
    (snapshot / "manifest.json").write_text(json.dumps(manifest), encoding="utf-8")
    return snapshot


def _write_completed_stage_fixture(output_dir: Path, checkpoint: Checkpoint, snapshot: Path) -> None:
    output_dir.mkdir(parents=True, exist_ok=True)
    checkpoint.state["snapshot_binding"] = _snapshot_signature(snapshot)
    checkpoint.state["bucket_count"] = dedupe_module.BUCKET_COUNT
    checkpoint.state["bucket_index_version"] = dedupe_module.BUCKET_INDEX_VERSION
    checkpoint.state["completed_stages"] = list(STAGE_ARTIFACTS)
    checkpoint.state["stage_artifact_hashes"] = {}
    for stage, names in STAGE_ARTIFACTS.items():
        for name in names:
            (output_dir / name).write_text(f"valid {stage} {name}\n", encoding="utf-8")
    for stage, names in STAGE_ARTIFACTS.items():
        checkpoint.state["stage_artifact_hashes"][stage] = _artifact_hashes(output_dir, names)
    checkpoint.save()
    signature = checkpoint.state["snapshot_binding"]
    (output_dir / "RUN_STATUS.json").write_text(
        json.dumps({
            "generation": "fixture-generation",
            "snapshot_id": signature["snapshot_id"],
            "manifest_sha256": signature["manifest_sha256"],
            "status": "COMPLETED",
        }),
        encoding="utf-8",
    )


def test_resume_rejects_different_snapshot_or_file_hash(tmp_path: Path) -> None:
    snapshot_a = _write_snapshot_fixture(tmp_path, "snapshot-a", b"a")
    output_dir = tmp_path / "output"
    output_dir.mkdir()
    checkpoint = Checkpoint(output_dir / "checkpoint.json")
    checkpoint.state["snapshot_binding"] = _snapshot_signature(snapshot_a)
    checkpoint.save()

    snapshot_b = _write_snapshot_fixture(tmp_path, "snapshot-b", b"b")
    with pytest.raises(SnapshotMismatchError, match="new_output_directory"):
        run(snapshot=snapshot_b, output_dir=output_dir, stage="keys")

    snapshot_c = _write_snapshot_fixture(tmp_path / "changed", "snapshot-a", b"changed-file-hash")
    with pytest.raises(SnapshotMismatchError, match="new_output_directory"):
        run(snapshot=snapshot_c, output_dir=output_dir, stage="keys")


def test_resume_detects_missing_key_part(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    snapshot = _write_snapshot_fixture(tmp_path, "snapshot-missing-part")
    output_dir = tmp_path / "output"
    keys_dir = output_dir / "keys"
    keys_dir.mkdir(parents=True)
    part_path = keys_dir / "part-00000.parquet"
    pl.DataFrame({"value": [1]}).write_parquet(part_path)
    stat = part_path.stat()
    checkpoint = Checkpoint(output_dir / "checkpoint.json")
    checkpoint.state["snapshot_binding"] = _snapshot_signature(snapshot)
    checkpoint.state["keys"] = {
        "status": "completed",
        "completed_files": ["part-00000.parquet"],
        "rows": 1,
        "parts": {
            "part-00000.parquet": {
                "input_file": "part-00000.parquet",
                "rows": 1,
                "bytes": stat.st_size,
                "mtime_ns": stat.st_mtime_ns,
            }
        },
    }
    checkpoint.save()
    (output_dir / "keys_summary.json").write_text(json.dumps({"input_files": 1, "rows": 1}), encoding="utf-8")
    part_path.unlink()
    called = threading.Event()

    def fake_extract(*args: object, **kwargs: object) -> dict[str, int]:
        called.set()
        return {"rows": 1}

    monkeypatch.setattr("national_agent.phase25.dedupe_hardening._extract_standard_keys", fake_extract)
    run(snapshot=snapshot, output_dir=output_dir, stage="keys")
    assert called.is_set()
    repaired = Checkpoint(output_dir / "checkpoint.json").state["keys"]
    assert repaired["status"] == "in_progress"
    assert repaired["completed_files"] == []
    assert repaired["parts"] == {}


def test_resume_detects_corrupt_intermediate_stage_artifact(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    snapshot = _write_snapshot_fixture(tmp_path, "snapshot-corrupt-matrix")
    output_dir = tmp_path / "output"
    checkpoint = Checkpoint(output_dir / "checkpoint.json")
    _write_completed_stage_fixture(output_dir, checkpoint, snapshot)
    (output_dir / "file_overlap_matrix.csv").write_text("truncated", encoding="utf-8")
    called = threading.Event()

    def fake_matrix(*args: object, **kwargs: object) -> dict[str, object]:
        called.set()
        (output_dir / "file_overlap_matrix.csv").write_text("valid file_matrix file_overlap_matrix.csv\n", encoding="utf-8")
        return {}

    monkeypatch.setattr("national_agent.phase25.dedupe_hardening._build_file_matrix", fake_matrix)
    monkeypatch.setattr(
        "national_agent.phase25.dedupe_hardening._write_final_outputs",
        lambda *args, **kwargs: {"status": "completed"},
    )
    run(snapshot=snapshot, output_dir=output_dir, stage="analysis")
    assert called.is_set()
    assert (output_dir / "file_overlap_matrix.csv").read_text(encoding="utf-8") == "valid file_matrix file_overlap_matrix.csv\n"


def test_resume_detects_corrupt_final_output(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    snapshot = _write_snapshot_fixture(tmp_path, "snapshot-corrupt-final")
    output_dir = tmp_path / "output"
    checkpoint = Checkpoint(output_dir / "checkpoint.json")
    _write_completed_stage_fixture(output_dir, checkpoint, snapshot)
    (output_dir / "dedupe_scenario_summary.csv").write_text("truncated", encoding="utf-8")
    called = threading.Event()

    def fake_final(*args: object, **kwargs: object) -> dict[str, str]:
        called.set()
        (output_dir / "dedupe_scenario_summary.csv").write_text("repaired scenario\n", encoding="utf-8")
        return {"status": "completed"}

    monkeypatch.setattr("national_agent.phase25.dedupe_hardening._write_final_outputs", fake_final)
    run(snapshot=snapshot, output_dir=output_dir, stage="analysis")
    assert called.is_set()
    assert (output_dir / "dedupe_scenario_summary.csv").read_text(encoding="utf-8") == "repaired scenario\n"
    status = json.loads((output_dir / "RUN_STATUS.json").read_text(encoding="utf-8"))
    assert status["status"] == "COMPLETED"


def test_new_generation_preserves_completed_analysis_stages(tmp_path: Path) -> None:
    output_dir = tmp_path / "output"
    output_dir.mkdir()
    matrix = output_dir / "file_overlap_matrix.csv"
    matrix.write_text("completed matrix\n", encoding="utf-8")
    tiers = output_dir / "dedupe_candidate_tiers.csv"
    tiers.write_text("completed tiers\n", encoding="utf-8")
    report = output_dir / "FILE_LINEAGE_REPORT.md"
    report.write_text("stale report", encoding="utf-8")
    checkpoint = Checkpoint(output_dir / "checkpoint.json")

    dedupe_module._start_run_generation(
        output_dir,
        checkpoint,
        {"snapshot_id": "synthetic", "manifest_sha256": "new"},
        resume=False,
    )

    assert matrix.read_text(encoding="utf-8") == "completed matrix\n"
    assert tiers.read_text(encoding="utf-8") == "completed tiers\n"
    assert not report.exists()


def test_new_generation_removes_stale_finals_and_failure_is_explicit(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    snapshot = _write_snapshot_fixture(tmp_path, "snapshot-generation")
    output_dir = tmp_path / "output"
    output_dir.mkdir()
    (output_dir / "FILE_LINEAGE_REPORT.md").write_text("old report", encoding="utf-8")
    (output_dir / "gate1_summary.json").write_text("{}", encoding="utf-8")

    def fail_extract(*args: object, **kwargs: object) -> dict[str, int]:
        raise RuntimeError("synthetic failure")

    monkeypatch.setattr("national_agent.phase25.dedupe_hardening._extract_standard_keys", fail_extract)
    with pytest.raises(RuntimeError, match="synthetic failure"):
        run(snapshot=snapshot, output_dir=output_dir, stage="keys")
    assert not (output_dir / "FILE_LINEAGE_REPORT.md").exists()
    assert not (output_dir / "gate1_summary.json").exists()
    status = json.loads((output_dir / "RUN_STATUS.json").read_text(encoding="utf-8"))
    assert status["status"] == "FAILED"
    assert status["generation"]
    assert status["snapshot_id"] == "snapshot-generation"
    assert status["stale_final_outputs"] == []


def test_failed_generation_marks_any_remaining_final_stale(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    snapshot = _write_snapshot_fixture(tmp_path, "snapshot-stale-final")
    output_dir = tmp_path / "output"

    def fail_after_partial_final(*args: object, **kwargs: object) -> dict[str, int]:
        (output_dir / "FILE_LINEAGE_REPORT.md").write_text("partial", encoding="utf-8")
        raise RuntimeError("synthetic partial failure")

    monkeypatch.setattr("national_agent.phase25.dedupe_hardening._extract_standard_keys", fail_after_partial_final)
    with pytest.raises(RuntimeError, match="synthetic partial failure"):
        run(snapshot=snapshot, output_dir=output_dir, stage="keys")
    status = json.loads((output_dir / "RUN_STATUS.json").read_text(encoding="utf-8"))
    assert status["status"] == "FAILED"
    assert status["stale_final_outputs"] == ["FILE_LINEAGE_REPORT.md"]


def test_run_holds_output_directory_lock_across_key_extraction(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    snapshot = _write_snapshot_fixture(tmp_path, "snapshot-lock")
    output_dir = tmp_path / "output"
    entered = threading.Event()
    release = threading.Event()

    def fake_extract(*args: object, **kwargs: object) -> dict[str, int]:
        entered.set()
        assert release.wait(timeout=5)
        return {"rows": 1}

    monkeypatch.setattr("national_agent.phase25.dedupe_hardening._extract_standard_keys", fake_extract)
    with ThreadPoolExecutor(max_workers=1) as pool:
        future = pool.submit(run, snapshot=snapshot, output_dir=output_dir, stage="keys")
        assert entered.wait(timeout=5)
        running_status = json.loads((output_dir / "RUN_STATUS.json").read_text(encoding="utf-8"))
        assert running_status["status"] == "RUNNING"
        assert running_status["generation"]
        with pytest.raises(TimeoutError):
            with output_directory_lock(output_dir, timeout=0.05):
                pass
        release.set()
        assert future.result(timeout=5)["status"] == "keys_completed"


def test_url_features_remove_tracking_but_never_emit_raw_url_or_id() -> None:
    left = _url_features("https://example.com/a/123?id=9001&utm_source=share")
    right = _url_features("https://example.com/a/123?id=9001&utm_campaign=other")
    assert left["url_hash"] == right["url_hash"]
    assert left["url_raw_hash"] != right["url_raw_hash"]
    assert left["url_host"] == "example.com"
    assert left["url_query_names"] == "id"
    assert left["url_id_param_names"] == "id"
    assert left["url_path_segment_count"] == 2
    assert left["url_normalization_changed"] is True
    serialized = json.dumps(left, ensure_ascii=False)
    assert "https://" not in serialized
    assert "9001" not in serialized
    assert "utm_source" not in serialized  # tracking parameters are removed before feature extraction


def test_row_to_key_hashes_text_and_discards_raw_columns() -> None:
    row = {
        "source_observation_id": "obs_1",
        "message_id": "msg_1",
        "source_file_id": "sf_a",
        "source_role": "crawler_data",
        "internal_city_id": "city_a",
        "city_code": "440100",
        "city": "广州市",
        "platform_id": "platform_a",
        "source_id": "platform_a",
        "external_id": "raw-external-id",
        "identity_key": "raw-identity-key",
        "identity_key_type": "platform_message_id",
        "raw_hash": "rawhash",
        "content_hash": "contenthash",
        "title": "敏感标题",
        "content": "敏感正文",
        "reply": "敏感回复",
        "message_date": __import__("datetime").date(2026, 1, 2),
        "reply_date": __import__("datetime").date(2026, 1, 3),
        "is_current": True,
        "version_no": 1,
        "source_order": 1,
        "source_rank": 1,
        "source_url": "https://example.com/a/1?id=22",
        "quality_flags": [],
    }
    key = _row_to_key(row)
    assert key["quarter"] == "2026-Q1"
    assert key["title_hash"] and key["body_hash"] and key["reply_hash"]
    assert key["title_body_hash"]
    for forbidden in ("title", "content", "reply", "source_url", "external_id", "identity_key"):
        assert forbidden not in key
    serialized = json.dumps(key, ensure_ascii=False, default=str)
    assert "敏感标题" not in serialized
    assert "敏感正文" not in serialized
    assert "敏感回复" not in serialized
    assert "raw-external-id" not in serialized
    assert "https://" not in serialized


def test_pair_classification_covers_required_lineage_classes() -> None:
    exact = _pair_row()
    _classify_pair(exact)
    assert exact["relationship"] == "exact_duplicate_export"

    raw_summary = _pair_row(right_source_role="summary_dataset")
    _classify_pair(raw_summary)
    assert raw_summary["relationship"] == "raw_summary"
    assert raw_summary["relationship_subtype"] == "exact_duplicate_export"

    historical = _pair_row(content_intersection=0, identity_intersection=2, identity_version_groups=2)
    _classify_pair(historical)
    assert historical["relationship"] == "historical_update"

    partial = _pair_row(content_intersection=4)
    _classify_pair(partial)
    assert partial["relationship"] == "partial_coverage"

    independent = _pair_row(content_intersection=0, pair_origin="independent_control")
    _classify_pair(independent)
    assert independent["relationship"] == "independent"

    unknown = _pair_row(content_intersection=0, mapping_evidence_edge="true")
    _classify_pair(unknown)
    assert unknown["relationship"] == "unknown"


def test_content_bucket_pair_counts_include_consistency() -> None:
    counter: dict[tuple[str, str], dict[str, int]] = {}
    _add_pair(counter, "sf_b", "sf_a", intersection=1)
    groups = pl.DataFrame(
        {
            "files": [["sf_a", "sf_b", "sf_c"]],
            "message_date_count": [1],
            "reply_hash_count": [2],
            "title_body_hash_count": [1],
        }
    )
    shared, starred = _consume_file_groups(groups, "content_hash", "content", counter)
    assert shared == 1
    assert starred == 0
    assert counter[("sf_a", "sf_b")]["intersection"] == 2
    assert counter[("sf_a", "sf_c")]["date_consistent"] == 1
    assert counter[("sf_b", "sf_c")]["reply_consistent"] == 0


def test_cross_file_key_pair_count_ignores_nulls() -> None:
    frame = pl.DataFrame(
        {
            "content_hash": ["c1", "c1", "c2", "c2"],
            "source_file_id": ["sf_a", "sf_b", "sf_a", "sf_b"],
            "external_id_hash": [None, None, "e1", "e1"],
        }
    )
    result = frame.group_by("content_hash").agg(
        _key_file_pair_count_expr("external_id_hash").alias("pairs"),
        pl.col("external_id_hash").drop_nulls().n_unique().alias("distinct"),
    ).sort("content_hash")
    assert result.to_dicts() == [
        {"content_hash": "c1", "pairs": 0, "distinct": 0},
        {"content_hash": "c2", "pairs": 2, "distinct": 1},
    ]


def test_d2_tiers_are_review_only_and_distinct() -> None:
    a = _tier_for_group(_group_row(), set(), set())
    assert a["tier"] == "A"
    assert a["auto_merge"] == "false"

    b = _tier_for_group(
        _group_row(external_id_distinct=2, external_id_file_pairs=2),
        set(),
        set(),
    )
    assert b["tier"] == "B"

    c = _tier_for_group(_group_row(city_count=2, city_quarter_count=2), set(), set())
    assert c["tier"] == "C"
    assert c["cross_scope"] == "true"

    u = _tier_for_group(
        _group_row(
            source_roles=["crawler_data", "crawler_data"],
            external_id_distinct=2,
            external_id_file_pairs=2,
        ),
        set(),
        set(),
    )
    assert u["tier"] == "U"


def test_d2_exact_evidence_requires_connected_full_file_coverage() -> None:
    partial = _tier_for_group(
        _group_row(
            source_file_ids=["sf_a", "sf_b", "sf_c"],
            source_roles=["crawler_data", "crawler_data", "crawler_data"],
            external_id_distinct=3,
            external_id_file_pairs=3,
        ),
        set(),
        {("sf_a", "sf_b")},
    )
    assert partial["exact_coverage_complete"] == "false"
    assert partial["insufficient_exact_coverage"] == "true"
    assert partial["tier"] == "U"

    connected = _tier_for_group(
        _group_row(
            source_file_ids=["sf_a", "sf_b", "sf_c"],
            source_roles=["crawler_data", "crawler_data", "crawler_data"],
            external_id_distinct=3,
            external_id_file_pairs=3,
        ),
        set(),
        {("sf_a", "sf_b"), ("sf_b", "sf_c")},
    )
    assert connected["exact_coverage_complete"] == "true"
    assert connected["tier"] == "A"


def test_d2_unknown_scope_blocks_same_scope_promotion() -> None:
    result = _tier_for_group(
        _group_row(city_unknown_records=1),
        set(),
        set(),
    )
    assert result["scope_known"] == "false"
    assert result["unknown_scope"] == "true"
    assert result["cross_scope"] == "true"
    assert result["tier"] == "C"


def test_null_safe_comparison_distinguishes_null_and_value() -> None:
    frame = pl.DataFrame(
        {
            "left": [None, None, "x", "x", "x"],
            "right": [None, "x", None, "x", "y"],
        }
    ).with_columns(_null_safe_ne("left", "right").alias("mismatch"))
    assert frame.get_column("mismatch").to_list() == [False, True, True, False, True]


def test_cumulative_scenario_definitions_and_tier_sums() -> None:
    scenarios = {row["scenario_id"]: row for row in _scenario_definitions()}
    assert scenarios["A_current"]["promoted_tiers"] == "A"
    assert scenarios["B_plus_D2_minus_A"]["promoted_tiers"] == "A|B"
    assert scenarios["C_plus_D2_minus_B"]["promoted_tiers"] == "A|B|C"
    counter = {
        "A": [10, 5, 5, 0, 0],
        "B": [20, 10, 10, 3, 2],
        "C": [30, 15, 15, 6, 3],
        "U": [40, 20, 20, 8, 4],
    }
    assert _tier_values(counter, ("A",))[2] == 5
    assert _tier_values(counter, ("A", "B"))[2] == 15
    assert _tier_values(counter, ("A", "B", "C"))[2] == 30
    assert _tier_values(counter, ())[2] == 0


def test_scope_counters_keep_cross_segment_records_separate() -> None:
    recs = pl.DataFrame(
        {
            "content_hash": ["c1", "c1", "c2", "c2"],
            "tier": ["A", "A", "B", "B"],
            "source_city_code": ["city_a", "city_b", "city_a", "city_a"],
            "quarter": ["2026-Q1", "2026-Q1", "2026-Q1", "2026-Q1"],
            "platform_id": ["p1", "p1", "p1", "p1"],
            "source_file_id": ["sf_a", "sf_b", "sf_a", "sf_a"],
            "city_count": [2, 2, 1, 1],
            "platform_count": [1, 1, 1, 1],
            "city_quarter_count": [2, 2, 1, 1],
            "source_file_count": [2, 2, 1, 1],
        }
    )
    national: dict[str, dict[str, list[int]]] = {}
    city_quarter: dict[str, dict[str, list[int]]] = {}
    _update_scope_counters(recs, "national", national)
    _update_scope_counters(recs, "city_quarter", city_quarter)
    assert national["ALL"]["A"] == [2, 1, 1, 2, 1]
    assert national["ALL"]["B"] == [2, 1, 1, 0, 0]
    assert city_quarter["city_a|2026-Q1"]["A"] == [1, 1, 0, 1, 1]
    assert city_quarter["city_b|2026-Q1"]["A"] == [1, 1, 0, 1, 1]


def test_collect_file_base_stats_initializes_per_file(tmp_path: Path) -> None:
    keys_dir = tmp_path / "keys"
    keys_dir.mkdir()
    pl.DataFrame(
        {
            "source_file_id": ["sf_a", "sf_a"],
            "source_role": ["crawler_data", "crawler_data"],
            "source_city_code": ["city_a", "city_a"],
            "platform_id": ["p1", "p1"],
            "message_date": [__import__("datetime").date(2026, 1, 1)] * 2,
            "quarter": ["2026-Q1", "2026-Q1"],
            "is_current": [True, False],
        }
    ).write_parquet(keys_dir / "part-00000.parquet")
    stats, dimensions = _collect_file_base_stats(tmp_path)
    assert stats["sf_a"]["observations"] == 2
    assert stats["sf_a"]["current_records"] == 1
    assert dimensions["d1_national"] == 1
    assert dimensions["d0_city_quarter"] == {"city_a|2026-Q1": 2}


def test_key_bucket_pass_content_counts_and_consistency(tmp_path: Path) -> None:
    keys_dir = tmp_path / "keys"
    keys_dir.mkdir()
    pl.DataFrame(
        {
            "content_hash": ["c1", "c1", "c2"],
            "source_file_id": ["sf_a", "sf_b", "sf_a"],
            "message_date": [__import__("datetime").date(2026, 1, 1)] * 3,
            "reply_hash": ["r1", "r1", "r2"],
            "title_body_hash": ["t1", "t1", "t2"],
            "body_hash": ["b1", "b1", "b2"],
        }
    ).write_parquet(keys_dir / "part-00000.parquet")
    counter, distinct, summary = _run_key_bucket_pass(
        tmp_path,
        "content_hash",
        "content",
        SafeLog(tmp_path / "run.log"),
        ResourceGuard(tmp_path),
    )
    assert counter[("sf_a", "sf_b")]["intersection"] == 1
    assert counter[("sf_a", "sf_b")]["date_consistent"] == 1
    assert counter[("sf_a", "sf_b")]["count_mismatch_groups"] == 0
    assert distinct == {"sf_a": 2, "sf_b": 1}
    assert summary["shared_groups"] == 1


def test_key_bucket_pass_identity_versions_and_date_span(tmp_path: Path) -> None:
    keys_dir = tmp_path / "keys"
    keys_dir.mkdir()
    pl.DataFrame(
        {
            "identity_key_hash": ["i1", "i1"],
            "source_file_id": ["sf_a", "sf_b"],
            "content_hash": ["c1", "c2"],
            "message_date": [__import__("datetime").date(2026, 1, 1), __import__("datetime").date(2026, 1, 11)],
            "reply_hash": ["r1", "r2"],
        }
    ).write_parquet(keys_dir / "part-00000.parquet")
    counter, _, summary = _run_key_bucket_pass(
        tmp_path,
        "identity_key_hash",
        "identity",
        SafeLog(tmp_path / "run.log"),
        ResourceGuard(tmp_path),
    )
    assert counter[("sf_a", "sf_b")]["version_groups"] == 1
    assert counter[("sf_a", "sf_b")]["date_version_groups"] == 1
    assert counter[("sf_a", "sf_b")]["reply_version_groups"] == 1
    assert counter[("sf_a", "sf_b")]["max_date_span_days"] == 10
    assert summary["shared_groups"] == 1


def test_bucket_input_dataset_current_filter_uses_record_batch_select(tmp_path: Path) -> None:
    input_dir = tmp_path / "input"
    input_dir.mkdir()
    pl.DataFrame(
        {
            "source_observation_id": ["obs_a", "obs_b"],
            "is_current": [True, False],
            "content_hash": ["h1", "h2"],
        }
    ).write_parquet(input_dir / "part-00000.parquet")
    work_dir = tmp_path / "work" / "buckets"
    _bucket_input_dataset(
        input_dir,
        ["source_observation_id", "content_hash"],
        "source_observation_id",
        work_dir,
        current_only=True,
    )
    frames = [pl.read_parquet(path) for path in sorted(work_dir.glob("bucket-*.parquet"))]
    combined = pl.concat(frames)
    assert combined.height == 1
    assert combined.get_column("source_observation_id").to_list() == ["obs_a"]
    assert "is_current" not in combined.columns


def test_url_scope_analysis_flags_cross_city_platform_without_raw_url(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    original_collect = pl.LazyFrame.collect
    collect_plans: list[tuple[str, bool, bool, str]] = []

    def monitored_collect(self: pl.LazyFrame, *args: object, **kwargs: object) -> pl.DataFrame:
        plan = self.explain()
        lowered = plan.lower()
        grouped = "group by" in lowered or "aggregate" in lowered
        raw_scan = "parquet scan" in lowered
        collect_plans.append((str(kwargs.get("engine")), grouped, raw_scan, plan.splitlines()[0] if plan else ""))
        return original_collect(self, *args, **kwargs)

    monkeypatch.setattr(pl.LazyFrame, "collect", monitored_collect)
    keys_dir = tmp_path / "keys"
    keys_dir.mkdir()
    pl.DataFrame(
        {
            "identity_key_hash": ["i1", "i1", "i2"],
            "identity_key_type": ["original_link"] * 3,
            "source_file_id": ["sf_a", "sf_b", "sf_a"],
            "source_city_code": ["city_a", "city_b", "city_a"],
            "platform_id": ["p1", "p2", "p1"],
            "content_hash": ["c1", "c1", "c2"],
            "title_body_hash": ["tb1", "tb1", "tb2"],
            "reply_hash": ["r1", "r1", "r2"],
            "message_date": [__import__("datetime").date(2026, 1, 1)] * 3,
            "url_raw_hash": ["raw1", "raw1", "raw2"],
            "url_hash": ["u1", "u1", "u2"],
            "url_host": ["example.com", "example.com", "example.com"],
            "url_path_shape_hash": ["path1", "path1", "path2"],
            "url_path_segment_count": [2, 2, 2],
            "url_query_names_hash": ["q1", "q1", "q2"],
            "url_query_names": ["id", "id", None],
            "url_id_param_names": ["id", "id", None],
            "url_id_value_hash": ["idv1", "idv1", None],
            "url_terminal_id_hash": ["term1", "term1", "term2"],
            "url_normalization_changed": [False, False, False],
        }
    ).write_parquet(keys_dir / "part-00000.parquet")
    evidence = tmp_path / "evidence"
    evidence.mkdir()
    (evidence / "dedupe_scope_checks.json").write_text(
        json.dumps({"original_link": {"scope_violation_groups": 1, "scope_violation_observations": 2}}),
        encoding="utf-8",
    )
    summary = _url_scope_analysis(
        tmp_path,
        evidence,
        Checkpoint(tmp_path / "checkpoint.json"),
        SafeLog(tmp_path / "run.log"),
        ResourceGuard(tmp_path),
    )
    assert summary["identity_groups"] == 2
    assert summary["scope_violation_groups"] == 1
    assert summary["scope_violation_observations"] == 2
    assert summary["cross_city_groups"] == 1
    assert summary["cross_platform_groups"] == 1
    assert summary["explicit_id_parameter_groups"] == 1
    assert collect_plans
    raw_collects = [item for item in collect_plans if item[2]]
    assert raw_collects, collect_plans
    assert all(engine == "streaming" for engine, _, _, _ in raw_collects), collect_plans
    assert all(grouped for _, grouped, _, _ in raw_collects), collect_plans
    text = (tmp_path / "url_scope_risk.csv").read_text(encoding="utf-8-sig")
    assert "https://" not in text
    assert "example.com" in text


def test_build_file_matrix_small_fixture_classifies_copy_and_update(tmp_path: Path) -> None:
    keys_dir = tmp_path / "keys"
    keys_dir.mkdir()
    pl.DataFrame(
        {
            "source_file_id": ["sf_a", "sf_b", "sf_a", "sf_c"],
            "source_role": ["crawler_data", "summary_dataset", "crawler_data", "crawler_data"],
            "source_city_code": ["city_a", "city_a", "city_a", "city_a"],
            "platform_id": ["p1", "p1", "p1", "p1"],
            "message_date": [__import__("datetime").date(2026, 1, 1)] * 4,
            "quarter": ["2026-Q1"] * 4,
            "is_current": [True] * 4,
            "external_id_hash": ["e1", "e1", None, None],
            "url_hash": ["u1", "u1", None, None],
            "title_body_hash": ["tb1", "tb1", "tb2", "tb3"],
            "body_hash": ["b1", "b1", "b2", "b3"],
            "reply_hash": ["r1", "r1", "r2", "r3"],
            "identity_key_hash": ["i1", "i1", "i2", "i2"],
            "content_hash": ["c1", "c1", "c2", "c3"],
        }
    ).write_parquet(keys_dir / "part-00000.parquet")
    evidence = tmp_path / "evidence"
    evidence.mkdir()
    (evidence / "source_lineage.csv").write_text(
        "source_file_id,related_file_id,evidence_type\nsf_a,sf_b,mapping_evidence_path\n",
        encoding="utf-8",
    )
    registry = tmp_path / "registry"
    registry.mkdir()
    with (registry / "source_file_registry.csv").open("w", encoding="utf-8", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=["source_file_id", "relative_path", "source_role", "city_code", "platform_key", "source_rank", "actual_records"])
        writer.writeheader()
        for file_id, role in (("sf_a", "crawler_data"), ("sf_b", "summary_dataset"), ("sf_c", "crawler_data")):
            writer.writerow({"source_file_id": file_id, "relative_path": f"data/{file_id}.csv", "source_role": role, "city_code": "city_a", "platform_key": "p1", "source_rank": 1, "actual_records": 1})
    (registry / "source_city_mapping.csv").write_text("source_file_id,review_status\n", encoding="utf-8")
    summary = _build_file_matrix(
        tmp_path,
        evidence,
        registry,
        Checkpoint(tmp_path / "checkpoint.json"),
        SafeLog(tmp_path / "run.log"),
        ResourceGuard(tmp_path),
    )
    with (tmp_path / "file_overlap_matrix.csv").open("r", encoding="utf-8-sig", newline="") as handle:
        rows = list(csv.DictReader(handle))
    by_pair = {tuple(sorted((row["left_source_file_id"], row["right_source_file_id"]))): row for row in rows}
    assert by_pair[("sf_a", "sf_b")]["relationship"] == "raw_summary"
    assert by_pair[("sf_a", "sf_b")]["content_jaccard"] == "0.5"
    assert by_pair[("sf_a", "sf_c")]["relationship"] == "historical_update"
    assert summary["relationship_counts"]["historical_update"] == 1


def test_analyze_d2_small_fixture_produces_tiers_and_scenarios(tmp_path: Path) -> None:
    keys_dir = tmp_path / "keys"
    keys_dir.mkdir()
    pl.DataFrame(
        {
            "content_hash": ["c1", "c1", "c2", "c2"],
            "source_file_id": ["sf_a", "sf_b", "sf_a", "sf_c"],
            "source_role": ["crawler_data", "summary_dataset", "crawler_data", "crawler_data"],
            "source_city_code": ["city_a", "city_a", "city_a", "city_b"],
            "platform_id": ["p1", "p1", "p1", "p1"],
            "quarter": ["2026-Q1"] * 4,
            "message_date": [__import__("datetime").date(2026, 1, 1)] * 4,
            "reply_date": [__import__("datetime").date(2026, 1, 2)] * 4,
            "reply_hash": ["r1", "r1", "r2", "r2"],
            "title_hash": ["t1", "t1", "t2", "t2"],
            "body_hash": ["b1", "b1", "b2", "b2"],
            "title_body_hash": ["tb1", "tb1", "tb2", "tb2"],
            "identity_key_type": ["source_raw_hash"] * 4,
            "external_id_hash": ["e1", "e1", None, None],
            "url_hash": [None] * 4,
            "is_current": [True] * 4,
        }
    ).write_parquet(keys_dir / "part-00000.parquet")
    with (tmp_path / "file_overlap_matrix.csv").open("w", encoding="utf-8", newline="") as handle:
        csv.DictWriter(handle, fieldnames=MATRIX_FIELDS).writeheader()
    evidence = tmp_path / "evidence"
    evidence.mkdir()
    (evidence / "source_lineage.csv").write_text("source_file_id,related_file_id,evidence_type\n", encoding="utf-8")
    (evidence / "dedupe_review_pairs.csv").write_text("candidate_stage,group_id,review_pair_id\n", encoding="utf-8")
    (evidence / "dedupe_analysis_summary.json").write_text("{}", encoding="utf-8")
    state = _analyze_d2(
        tmp_path,
        evidence,
        Checkpoint(tmp_path / "checkpoint.json"),
        SafeLog(tmp_path / "run.log"),
        ResourceGuard(tmp_path),
    )
    assert state["d2_candidate_groups"] == 2
    assert state["d2_candidate_records"] == 4
    assert state["tier_group_counts"] == {"A": 1, "C": 1}
    assert state["scope_counters"]["national"]["ALL"]["A"] == [2, 1, 1, 0, 0]
    assert state["scope_counters"]["national"]["ALL"]["C"] == [2, 1, 1, 2, 1]
    (tmp_path / "file_matrix_summary.json").write_text(
        json.dumps(
            {
                "dimensions": {
                    "d1_national": 4,
                    "d1_city_quarter": {"city_a|2026-Q1": 3, "city_b|2026-Q1": 1},
                    "d1_platform": {"p1": 4},
                    "d1_file": {"sf_a": 2, "sf_b": 1, "sf_c": 1},
                    "d0_city_quarter": {"city_a|2026-Q1": 3, "city_b|2026-Q1": 1},
                }
            }
        ),
        encoding="utf-8",
    )
    scenario_rows, city_rows = _build_scenario_outputs(tmp_path, state)
    national = {row["scenario_id"]: row for row in scenario_rows if row["scope"] == "national"}
    assert national["A_current"]["scenario_removed_records"] == 1
    assert national["B_plus_D2_minus_A"]["scenario_removed_records"] == 1
    assert national["C_plus_D2_minus_B"]["scenario_removed_records"] == 2
    assert len(city_rows) == 2


def test_checkpoint_and_safe_log_do_not_leak_arbitrary_strings(tmp_path: Path) -> None:
    secret = "raw-secret-that-must-not-appear"
    log = SafeLog(tmp_path / "run.log")
    log.event("test_event", raw_value=secret, count=3)
    log_text = (tmp_path / "run.log").read_text(encoding="utf-8")
    assert secret not in log_text
    assert '"count": 3' in log_text

    checkpoint_path = tmp_path / "checkpoint.json"
    checkpoint = Checkpoint(checkpoint_path)
    checkpoint.mark_stage("keys")
    reloaded = Checkpoint(checkpoint_path)
    assert reloaded.stage_done("keys")
    assert reloaded.state["version"] == 1


def test_no_resume_checkpoint_preserves_execution_window(tmp_path, monkeypatch):
    output = tmp_path / "dedupe"
    snapshot = tmp_path / "snapshot"
    snapshot.mkdir()
    window = {"run_id": "unit-window", "deadline": "2026-12-02T15:00:00+08:00"}
    monkeypatch.setattr(dedupe_module, "_bind_checkpoint_snapshot",
                        lambda *args, **kwargs: {"snapshot_id": "synthetic", "manifest_sha256": "a" * 64})
    monkeypatch.setattr(dedupe_module, "_ensure_bucket_generation", lambda *args: False)
    monkeypatch.setattr(dedupe_module, "_start_run_generation", lambda *args, **kwargs: "unit-generation")
    monkeypatch.setattr(dedupe_module, "_write_run_status", lambda *args, **kwargs: None)
    monkeypatch.setattr(dedupe_module, "_extract_standard_keys", lambda *args: {"rows": 0})
    result = dedupe_module._run_locked(snapshot=snapshot, output_dir=output,
                                       evidence_dir=tmp_path / "evidence", registry_dir=tmp_path / "registry",
                                       resume=False, stage="keys", execution_window=window)
    assert result["status"] == "keys_completed"
    checkpoint = json.loads((output / "checkpoint.json").read_text(encoding="utf-8"))
    assert checkpoint["execution_window"] == window
    assert checkpoint["completed_stages"] == []
    assert checkpoint["keys"] == {}


def test_write_csv_checks_estimated_large_write(tmp_path, monkeypatch):
    calls = []
    monkeypatch.setattr(ResourceGuard, "check_write", lambda self, phase, size: calls.append((phase, size)))
    rows = [{"value": "x" * 100} for _ in range(20)]
    dedupe_module._write_csv(tmp_path / "out.csv", rows, ["value"], guard=ResourceGuard(tmp_path))
    assert calls == [("write_csv", 20 * 512)]


def test_resource_guard_accepts_new_execution_window_after_old_cutoff(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(dedupe_module, "_available_memory_bytes", lambda: 8 * 1024**3)
    now = dedupe_module.datetime(2026, 12, 2, 8, 0, tzinfo=dedupe_module.ZoneInfo("Asia/Shanghai"))
    deadline = dedupe_module.datetime(2026, 12, 2, 9, 0, tzinfo=dedupe_module.ZoneInfo("Asia/Shanghai"))
    guard = ResourceGuard(tmp_path, now=now, deadline=deadline, memory_floor_bytes=1024**3)
    guard.check("new_window")
    assert (tmp_path / "resource_monitor.jsonl").is_file()
    assert guard.last["system_memory"]["available_commit_bytes"] is not None
    assert guard.last["process_tree_memory"]["process_count"] >= 1
    assert guard.last["process_tree_memory"]["commit_bytes"] >= 0
    assert guard.last["temporary_volume_free_bytes"] > 0
    assert dedupe_module._deadline_reached(deadline, deadline) is True


def test_resource_guard_rejects_write_crossing_configured_disk_floor(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(dedupe_module, "_available_memory_bytes", lambda: 8 * 1024**3)
    monkeypatch.setattr(dedupe_module.shutil, "disk_usage", lambda path: type("Disk", (), {"free": 1000})())
    guard = ResourceGuard(tmp_path, disk_floor_bytes=500, memory_floor_bytes=1024**3)
    with pytest.raises(RuntimeError, match="disk_reserve_would_be_breached_by_write"):
        guard.check_write("large_write", additional_bytes=501)
