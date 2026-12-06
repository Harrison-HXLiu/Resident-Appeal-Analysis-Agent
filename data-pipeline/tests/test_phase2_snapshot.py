from __future__ import annotations

import json
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from national_agent.phase2 import snapshot as snapshot_module
from national_agent.phase2.snapshot import (
    DATASET_NAMES,
    SnapshotError,
    build_candidate_snapshot,
    build_data_release_manifest,
    build_storage_report,
    current_snapshot,
    publish_snapshot,
    rollback_snapshot,
    verify_snapshot,
    write_backup_restore_plan,
)


def _write_inputs(root: Path, *, rows: int = 3) -> Path:
    input_dir = root / "staging" / "batch-001"
    for index, name in enumerate(DATASET_NAMES):
        table = pa.table({
            "record_id": [f"{name}-{i}" for i in range(rows)],
            "quarter": ["2026-Q2"] * rows,
            "value": list(range(index, index + rows)),
        })
        path = input_dir / name / "part-00000.parquet"
        if name == "standard_observations":
            path = input_dir / name / "quarter=2026-Q2" / "part-00000.parquet"
        path.parent.mkdir(parents=True, exist_ok=True)
        pq.write_table(table, path, compression="zstd")
    return input_dir


def _build(root: Path, snapshot_id: str, input_dir: Path) -> dict:
    return build_candidate_snapshot(
        output_root=root / "phase2_candidate",
        input_dir=input_dir,
        manifest={"snapshot_id": snapshot_id, "phase1_snapshot_id": "phase1-test-snapshot"},
    )


def test_build_verify_publish_and_rollback(tmp_path):
    input_dir = _write_inputs(tmp_path)
    root = tmp_path / "phase2_candidate"
    first = _build(tmp_path, "candidate-v1", input_dir)
    assert current_snapshot(root) is None
    assert first["published"] is False
    verification = verify_snapshot(root, "candidate-v1")
    assert verification["valid"] is True
    assert verification["counts"] == {"datasets": 4, "files": 4, "total_rows": 12, "total_bytes": verification["counts"]["total_bytes"]}
    assert first["manifest"]["source"]["phase1_mutated"] is False

    published = publish_snapshot(root, "candidate-v1")
    assert published["previous_snapshot_id"] is None
    assert current_snapshot(root) == "candidate-v1"
    assert (root / "CURRENT").read_text(encoding="utf-8").strip() == "snapshots/candidate-v1"

    _build(tmp_path, "candidate-v2", input_dir)
    publish_snapshot(root, "candidate-v2")
    assert current_snapshot(root) == "candidate-v2"
    rolled_back = rollback_snapshot(root, "candidate-v1")
    assert rolled_back["previous_snapshot_id"] == "candidate-v2"
    assert current_snapshot(root) == "candidate-v1"


def test_failed_build_preserves_current_and_removes_staging(tmp_path, monkeypatch):
    input_dir = _write_inputs(tmp_path)
    root = tmp_path / "phase2_candidate"
    _build(tmp_path, "candidate-v1", input_dir)
    publish_snapshot(root, "candidate-v1")
    pointer = (root / "CURRENT").read_bytes()

    original_copy = snapshot_module.shutil.copyfile
    calls = 0

    def fail_second_copy(source, destination):
        nonlocal calls
        calls += 1
        if calls == 2:
            raise OSError("simulated copy interruption")
        return original_copy(source, destination)

    monkeypatch.setattr(snapshot_module.shutil, "copyfile", fail_second_copy)
    with pytest.raises(OSError, match="simulated copy interruption"):
        _build(tmp_path, "candidate-v2", input_dir)
    assert (root / "CURRENT").read_bytes() == pointer
    assert current_snapshot(root) == "candidate-v1"
    assert verify_snapshot(root, "candidate-v1")["valid"] is True
    assert not list(root.glob(".staging-*"))


def test_pointer_failure_preserves_previous_snapshot(tmp_path, monkeypatch):
    input_dir = _write_inputs(tmp_path)
    root = tmp_path / "phase2_candidate"
    _build(tmp_path, "candidate-v1", input_dir)
    _build(tmp_path, "candidate-v2", input_dir)
    publish_snapshot(root, "candidate-v1")
    pointer = (root / "CURRENT").read_bytes()

    original_replace = snapshot_module.os.replace

    def fail_pointer(source, destination):
        if Path(destination) == root / "CURRENT":
            raise OSError("simulated pointer failure")
        return original_replace(source, destination)

    monkeypatch.setattr(snapshot_module.os, "replace", fail_pointer)
    with pytest.raises(OSError, match="simulated pointer failure"):
        publish_snapshot(root, "candidate-v2")
    assert (root / "CURRENT").read_bytes() == pointer
    assert current_snapshot(root) == "candidate-v1"


def test_corrupt_artifact_blocks_publish_and_rollback(tmp_path):
    input_dir = _write_inputs(tmp_path)
    root = tmp_path / "phase2_candidate"
    _build(tmp_path, "candidate-v1", input_dir)
    _build(tmp_path, "candidate-v2", input_dir)
    publish_snapshot(root, "candidate-v1")
    artifact = root / "snapshots" / "candidate-v2" / "datasets" / "current_message_index" / "part-00000.parquet"
    with artifact.open("r+b") as handle:
        first = handle.read(1)
        handle.seek(0)
        handle.write(bytes([first[0] ^ 0xFF]))
    with pytest.raises(SnapshotError, match="sha256 mismatch"):
        publish_snapshot(root, "candidate-v2")
    assert current_snapshot(root) == "candidate-v1"
    with pytest.raises(SnapshotError, match="sha256 mismatch"):
        rollback_snapshot(root, "candidate-v2")
    assert current_snapshot(root) == "candidate-v1"


def test_manifest_row_tamper_is_rejected(tmp_path):
    input_dir = _write_inputs(tmp_path)
    root = tmp_path / "phase2_candidate"
    _build(tmp_path, "candidate-v1", input_dir)
    manifest_path = root / "snapshots" / "candidate-v1" / "manifest.json"
    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    manifest["datasets"]["standard_observations"]["rows"] += 1
    manifest_path.write_text(json.dumps(manifest), encoding="utf-8")
    with pytest.raises(SnapshotError, match="aggregate mismatch"):
        verify_snapshot(root, "candidate-v1")


def test_storage_release_manifest_and_backup_plan(tmp_path):
    input_dir = _write_inputs(tmp_path)
    root = tmp_path / "phase2_candidate"
    _build(tmp_path, "candidate-v1", input_dir)
    publish_snapshot(root, "candidate-v1")
    snapshot_dir = root / "snapshots" / "candidate-v1"
    report_json = tmp_path / "storage_report.json"
    report_md = tmp_path / "storage_report.md"
    report = build_storage_report(snapshot_dir, report_json, report_md)
    assert report["totals"]["rows"] == 12
    assert set(report["datasets"]["current_message_index"]["compression"]) == {"ZSTD"}
    assert report["datasets"]["standard_observations"]["partition_count"] == 1
    assert report["datasets"]["standard_observations"]["partitions"][0]["partition"] == "quarter=2026-Q2"
    assert report["totals"]["disk"]["free_bytes"] > 0
    assert report["datasets"]["current_message_index"]["file_size_bytes"]["max"] > 0
    assert report["datasets"]["current_message_index"]["memory_read"]["sample_batch_rows"] == 3
    assert report_md.is_file()

    plan_json = tmp_path / "backup_restore_plan.json"
    write_backup_restore_plan(plan_json, "candidate-v1", root)
    assert plan_json.with_suffix(".md").is_file()
    release = build_data_release_manifest(
        root,
        tmp_path / "phase2_candidate_restore",
        storage_report=report_json,
        backup_restore_plan=plan_json,
        phase1_snapshot_id="phase1-test-snapshot",
    )
    assert release["status"] == "candidate"
    assert release["phase1_mutated"] is False
    assert release["counts"]["total_rows"] == 12
    assert release["storage_report"]["sha256"]
    assert release["backup_restore_plan"]["sha256"]


def test_explicit_snapshot_id_and_output_counts_are_preserved(tmp_path):
    input_dir = _write_inputs(tmp_path)
    result = build_candidate_snapshot(
        output_root=tmp_path / "phase2_candidate",
        input_dir=input_dir,
        manifest={
            "snapshot_id": "manifest-id",
            "output": {"standard_observations": 3, "current_message_index": 3},
            "counts": {"processed_records": 12},
        },
        snapshot_id="cli-id",
    )
    assert result["snapshot_id"] == "cli-id"
    assert result["manifest"]["output"] == {"standard_observations": 3, "current_message_index": 3}
    assert result["manifest"]["counts"]["processed_records"] == 12
    assert result["manifest"]["counts"]["datasets"] == 4
    assert verify_snapshot(tmp_path / "phase2_candidate", "cli-id")["valid"] is True


def test_staged_batch_manifest_is_loaded_when_manifest_omitted(tmp_path):
    input_dir = _write_inputs(tmp_path)
    (input_dir / "batch_manifest.json").write_text(json.dumps({
        "batch_id": "batch-001",
        "output": {"standard_observations": 3, "current_message_index": 3},
    }), encoding="utf-8")
    result = build_candidate_snapshot(input_dir=input_dir, output_root=tmp_path / "phase2_candidate")
    assert result["manifest"]["batch_id"] == "batch-001"
    assert result["manifest"]["output"]["standard_observations"] == 3
    assert result["snapshot_id"].startswith("phase2-")


def test_deterministic_snapshot_rebuild_is_idempotent(tmp_path):
    input_dir = _write_inputs(tmp_path)
    root = tmp_path / "phase2_candidate"
    first = build_candidate_snapshot(input_dir=input_dir, output_root=root)
    second = build_candidate_snapshot(input_dir=input_dir, output_root=root)
    assert first["snapshot_id"] == second["snapshot_id"]
    assert first["verification"]["manifest_sha256"] == second["verification"]["manifest_sha256"]


def test_mapping_inputs_and_phase1_write_guard(tmp_path):
    input_dir = _write_inputs(tmp_path)
    mapping = {name: input_dir / name for name in DATASET_NAMES}
    result = build_candidate_snapshot(mapping, tmp_path / "phase2_candidate", {"snapshot_id": "mapping-v1"})
    assert result["verification"]["counts"]["datasets"] == 4
    with pytest.raises(SnapshotError, match="must not write inside Phase 1"):
        build_candidate_snapshot(mapping, snapshot_module.PHASE1_ROOTS[0], {"snapshot_id": "bad"})
