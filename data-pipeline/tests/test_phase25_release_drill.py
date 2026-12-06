from __future__ import annotations

from contextlib import contextmanager
import importlib.util
import json
from pathlib import Path
import sys
from types import SimpleNamespace

PROJECT = Path(__file__).resolve().parents[1]
SCRIPTS = PROJECT / "scripts"
if str(SCRIPTS) not in sys.path:
    sys.path.insert(0, str(SCRIPTS))
SPEC = importlib.util.spec_from_file_location("phase25_release_drill", SCRIPTS / "phase2_release_drill.py")
assert SPEC and SPEC.loader
DRILL = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(DRILL)


def test_first_release_drill_completes_and_final_gate_holds_lock(tmp_path: Path, monkeypatch) -> None:
    candidate = tmp_path / "warehouse" / "phase2_candidate"
    evidence = tmp_path / "_phase2_data_evidence"
    paths = SimpleNamespace(
        project_root=tmp_path,
        warehouse=tmp_path / "warehouse",
        candidate_root=candidate,
        release_root=candidate,
        evidence=evidence,
        state_dir=evidence / "state",
        phase1_warehouse=tmp_path / "warehouse",
    )
    lock_state = {"active": False, "final_gate_observed_lock": False}

    @contextmanager
    def fake_lock(*_, **__):
        lock_state["active"] = True
        try:
            yield
        finally:
            lock_state["active"] = False

    def fake_build(*, input_dir, output_root, snapshot_id, manifest=None):
        directory = output_root / "snapshots" / snapshot_id
        directory.mkdir(parents=True, exist_ok=True)
        payload = {"snapshot_id": snapshot_id, "created_at": "2026-12-02T00:00:00+00:00", "files": [], **(manifest or {})}
        (directory / "manifest.json").write_text(json.dumps(payload), encoding="utf-8")
        return {"snapshot_dir": str(directory), "snapshot_id": snapshot_id}

    def fake_publish(_, snapshot_id):
        (candidate / "CURRENT").write_text(f"snapshots/{snapshot_id}", encoding="utf-8")
        return {"current_snapshot_id": snapshot_id, "published_at": "2026-12-02T00:00:00+00:00"}

    def fake_validate_snapshot(snapshot_dir, phase1_warehouse, evidence_dir, *, project_root):
        evidence_dir.mkdir(parents=True, exist_ok=True)
        payload = {
            "status": "NOT_RUN",
            "snapshot_dir": str(snapshot_dir),
            "candidate_root": str(candidate),
            "checks": {
                "schema": {"status": "PASS"},
                "quantity": {"status": "PASS"},
                "mapping": {"status": "REVIEW_REQUIRED"},
                "current_pointer": {"status": "NOT_RUN"},
                "release_rollback": {"status": "NOT_RUN"},
                "classification_writeback": {"status": "NOT_RUN"},
            },
        }
        (evidence_dir / "validation.json").write_text(json.dumps(payload), encoding="utf-8")
        return payload

    def fake_validate_release(candidate_root, snapshot_id, evidence_dir, prior_validation=None, *, release_manifest=None, rollback_evidence=None):
        assert lock_state["active"] is True
        assert (candidate / "CURRENT").read_text(encoding="utf-8").strip() == f"snapshots/{snapshot_id}"
        assert release_manifest and release_manifest["approved_for_production"] is False
        assert rollback_evidence and rollback_evidence["status"] == "PASS"
        lock_state["final_gate_observed_lock"] = True
        evidence_dir.mkdir(parents=True, exist_ok=True)
        payload = {
            "status": "REVIEW_REQUIRED",
            "checks": {
                "current_pointer": {"status": "PASS"},
                "snapshot_verification": {"status": "PASS"},
                "rollback_evidence": {"status": "PASS"},
                "release_manifest": {"status": "REVIEW_REQUIRED"},
                "prior_validation_binding": {"status": "PASS"},
                "prior_content_acceptance": {"status": "REVIEW_REQUIRED"},
            },
        }
        (evidence_dir / "release_validation.json").write_text(json.dumps(payload), encoding="utf-8")
        return payload

    monkeypatch.setattr(DRILL, "ROOT", tmp_path)
    monkeypatch.setattr(DRILL.Phase2Paths, "from_args", lambda *_: paths)
    monkeypatch.setattr(DRILL, "candidate_writer_lock", fake_lock)
    monkeypatch.setattr(DRILL, "build_candidate_snapshot", fake_build)
    monkeypatch.setattr(DRILL, "verify_snapshot", lambda *_: {"valid": True})
    monkeypatch.setattr(DRILL, "validate_snapshot", fake_validate_snapshot)
    monkeypatch.setattr(DRILL, "publish_snapshot", fake_publish)
    monkeypatch.setattr(DRILL, "rollback_snapshot", fake_publish)
    monkeypatch.setattr(DRILL, "_sync_state_after_pointer_change", lambda *_: {"sync": "test"})
    monkeypatch.setattr(DRILL, "rebuild_incremental_state", lambda *_: {"rebuilt": True})
    monkeypatch.setattr(DRILL, "prune_processed_batches_to_snapshot", lambda *_: {"pruned": True})
    monkeypatch.setattr(DRILL, "_state_snapshot_id", lambda _: None)
    monkeypatch.setattr(DRILL, "validate_release", fake_validate_release)
    monkeypatch.setattr(DRILL, "write_backup_restore_plan", lambda path, *_: Path(path).write_text("{}", encoding="utf-8"))
    monkeypatch.setattr(sys, "argv", ["phase2_release_drill.py", "--staging-dir", str(tmp_path / "staging")])

    assert DRILL.main() == 0
    assert lock_state["final_gate_observed_lock"] is True
    assert (candidate / "CURRENT").read_text(encoding="utf-8").strip() == "snapshots/rads-v1.0-candidate-001"
    manifest = json.loads((evidence / "release" / "DATA_RELEASE_MANIFEST.json").read_text(encoding="utf-8"))
    results = json.loads((evidence / "release" / "release_drill_results.json").read_text(encoding="utf-8"))
    assert manifest["validation_status"] == "REVIEW_REQUIRED"
    assert manifest["approved_for_production"] is False
    assert results["status"] == "REVIEW_REQUIRED"
    assert results["restored_snapshot_id"] == "rads-v1.0-candidate-001"


def test_recovery_does_not_overwrite_concurrent_pointer(tmp_path: Path, monkeypatch) -> None:
    candidate = tmp_path / "warehouse" / "phase2_candidate"
    evidence = tmp_path / "_phase2_data_evidence"
    candidate.mkdir(parents=True)
    (candidate / "CURRENT").write_text("snapshots/old", encoding="utf-8")
    paths = SimpleNamespace(
        project_root=tmp_path,
        warehouse=tmp_path / "warehouse",
        candidate_root=candidate,
        release_root=candidate,
        evidence=evidence,
        state_dir=evidence / "state",
        phase1_warehouse=tmp_path / "warehouse",
    )
    lock_state = {"acquires": 0}

    @contextmanager
    def fake_lock(*_, **__):
        lock_state["acquires"] += 1
        if lock_state["acquires"] == 2:
            (candidate / "CURRENT").write_text("snapshots/other-writer", encoding="utf-8")
        yield

    def fake_build(*, input_dir, output_root, snapshot_id, manifest=None):
        directory = output_root / "snapshots" / snapshot_id
        directory.mkdir(parents=True, exist_ok=True)
        (directory / "manifest.json").write_text(json.dumps({"snapshot_id": snapshot_id, "created_at": "2026-12-02T00:00:00+00:00", "files": []}), encoding="utf-8")
        return {"snapshot_dir": str(directory), "snapshot_id": snapshot_id}

    def fake_validate_snapshot(snapshot_dir, phase1_warehouse, evidence_dir, *, project_root):
        evidence_dir.mkdir(parents=True, exist_ok=True)
        payload = {"status": "NOT_RUN", "checks": {"mapping": {"status": "REVIEW_REQUIRED"}, "current_pointer": {"status": "NOT_RUN"}}}
        (evidence_dir / "validation.json").write_text(json.dumps(payload), encoding="utf-8")
        return payload

    def fake_publish(_, snapshot_id):
        (candidate / "CURRENT").write_text(f"snapshots/{snapshot_id}", encoding="utf-8")
        return {"current_snapshot_id": snapshot_id}

    def failing_sync(*_):
        raise RuntimeError("post-pointer failure")

    monkeypatch.setattr(DRILL, "ROOT", tmp_path)
    monkeypatch.setattr(DRILL.Phase2Paths, "from_args", lambda *_: paths)
    monkeypatch.setattr(DRILL, "candidate_writer_lock", fake_lock)
    monkeypatch.setattr(DRILL, "build_candidate_snapshot", fake_build)
    monkeypatch.setattr(DRILL, "verify_snapshot", lambda *_: {"valid": True})
    monkeypatch.setattr(DRILL, "validate_snapshot", fake_validate_snapshot)
    monkeypatch.setattr(DRILL, "publish_snapshot", fake_publish)
    monkeypatch.setattr(DRILL, "_sync_state_after_pointer_change", failing_sync)
    monkeypatch.setattr(DRILL, "_state_snapshot_id", lambda _: "old")
    monkeypatch.setattr(sys, "argv", ["phase2_release_drill.py", "--staging-dir", str(tmp_path / "staging"), "--reuse-existing-state"])

    try:
        DRILL.main()
    except RuntimeError as exc:
        assert str(exc) == "post-pointer failure"
    else:
        raise AssertionError("expected post-pointer failure")
    assert (candidate / "CURRENT").read_text(encoding="utf-8").strip() == "snapshots/other-writer"
    recovery = json.loads((evidence / "release" / "release_recovery.json").read_text(encoding="utf-8"))
    assert recovery["pointer_restored"] == "skipped_concurrent_change"
    assert recovery["state_restored"] == "skipped_concurrent_change"


def test_recovery_does_not_change_state_when_pointer_restore_fails(tmp_path: Path, monkeypatch) -> None:
    candidate = tmp_path / "warehouse" / "phase2_candidate"
    evidence = tmp_path / "_phase2_data_evidence"
    candidate.mkdir(parents=True)
    (candidate / "CURRENT").write_text("snapshots/old", encoding="utf-8")
    paths = SimpleNamespace(
        project_root=tmp_path, warehouse=tmp_path / "warehouse", candidate_root=candidate,
        release_root=candidate, evidence=evidence, state_dir=evidence / "state",
        phase1_warehouse=tmp_path / "warehouse",
    )
    sync_calls: list[str] = []

    @contextmanager
    def fake_lock(*_, **__):
        yield

    def fake_build(*, input_dir, output_root, snapshot_id, manifest=None):
        directory = output_root / "snapshots" / snapshot_id
        directory.mkdir(parents=True, exist_ok=True)
        return {"snapshot_dir": str(directory), "snapshot_id": snapshot_id}

    def fake_validate_snapshot(*_, **__):
        return {"status": "NOT_RUN", "checks": {"mapping": {"status": "REVIEW_REQUIRED"}, "current_pointer": {"status": "NOT_RUN"}}}

    def fake_publish(_, snapshot_id):
        (candidate / "CURRENT").write_text(f"snapshots/{snapshot_id}", encoding="utf-8")
        return {"current_snapshot_id": snapshot_id}

    def failing_sync(*_):
        sync_calls.append("sync")
        raise RuntimeError("post-pointer failure")

    def failing_restore(*_):
        raise OSError("pointer restore failed")

    monkeypatch.setattr(DRILL, "ROOT", tmp_path)
    monkeypatch.setattr(DRILL.Phase2Paths, "from_args", lambda *_: paths)
    monkeypatch.setattr(DRILL, "candidate_writer_lock", fake_lock)
    monkeypatch.setattr(DRILL, "build_candidate_snapshot", fake_build)
    monkeypatch.setattr(DRILL, "verify_snapshot", lambda *_: {"valid": True})
    monkeypatch.setattr(DRILL, "validate_snapshot", fake_validate_snapshot)
    monkeypatch.setattr(DRILL, "publish_snapshot", fake_publish)
    monkeypatch.setattr(DRILL, "_sync_state_after_pointer_change", failing_sync)
    monkeypatch.setattr(DRILL, "_restore_pointer", failing_restore)
    monkeypatch.setattr(DRILL, "_state_snapshot_id", lambda _: "old")
    monkeypatch.setattr(sys, "argv", ["phase2_release_drill.py", "--staging-dir", str(tmp_path / "staging"), "--reuse-existing-state"])

    try:
        DRILL.main()
    except RuntimeError as exc:
        assert str(exc) == "post-pointer failure"
    else:
        raise AssertionError("expected post-pointer failure")
    recovery = json.loads((evidence / "release" / "release_recovery.json").read_text(encoding="utf-8"))
    assert recovery["pointer_restored"] is False
    assert recovery["state_restored"] == "skipped_pointer_restore_failed"
    assert sync_calls == ["sync"]
