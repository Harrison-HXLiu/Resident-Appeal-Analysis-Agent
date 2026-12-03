from __future__ import annotations

import importlib.util
import json
from contextlib import contextmanager
from pathlib import Path
from types import SimpleNamespace

import pytest

PROJECT = Path(__file__).resolve().parents[1]
CLI = PROJECT / "scripts" / "data_cli.py"
SPEC = importlib.util.spec_from_file_location("phase25_data_cli", CLI)
assert SPEC and SPEC.loader
CLI_MODULE = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(CLI_MODULE)


def _manifest(root: Path, snapshot_id: str, hashes: dict[str, str]) -> None:
    directory = root / "snapshots" / snapshot_id
    directory.mkdir(parents=True)
    payload = {"datasets": {name: {"sha256": value} for name, value in hashes.items()}}
    (directory / "manifest.json").write_text(json.dumps(payload), encoding="utf-8")


def test_pointer_sync_reuses_state_only_for_identical_dataset_hashes(tmp_path: Path, monkeypatch) -> None:
    release = tmp_path / "candidate"
    state = tmp_path / "state"
    state.mkdir()
    (state / "current_index.sqlite").touch()
    _manifest(release, "old", {"standard_observations": "same", "current_message_index": "same-current"})
    _manifest(release, "new", {"standard_observations": "same", "current_message_index": "same-current"})
    paths = SimpleNamespace(release_root=release, state_dir=state)
    calls: list[tuple[str, str]] = []
    monkeypatch.setattr("national_agent.phase2.processing._state_snapshot_id", lambda _: "old")
    monkeypatch.setattr("national_agent.phase2.processing.set_state_snapshot_id", lambda _, snapshot_id: calls.append(("reuse", snapshot_id)) or {"snapshot_id": snapshot_id})
    monkeypatch.setattr("national_agent.phase2.processing.rebuild_incremental_state", lambda _, snapshot_dir: calls.append(("rebuild", snapshot_dir.name)) or {"rebuilt": True})

    result = CLI_MODULE._sync_state_after_pointer_change(paths, "new")

    assert result["sync"] == "reused_identical_content"
    assert result["dataset_count"] == 2
    assert calls == [("reuse", "new")]


def test_pointer_sync_rebuilds_when_content_or_manifest_is_different(tmp_path: Path, monkeypatch) -> None:
    release = tmp_path / "candidate"
    state = tmp_path / "state"
    state.mkdir()
    (state / "current_index.sqlite").touch()
    _manifest(release, "old", {"standard_observations": "old"})
    _manifest(release, "new", {"standard_observations": "new"})
    paths = SimpleNamespace(release_root=release, state_dir=state)
    calls: list[tuple[str, str]] = []
    monkeypatch.setattr("national_agent.phase2.processing._state_snapshot_id", lambda _: "old")
    monkeypatch.setattr("national_agent.phase2.processing.set_state_snapshot_id", lambda _, snapshot_id: calls.append(("reuse", snapshot_id)) or {})
    monkeypatch.setattr("national_agent.phase2.processing.rebuild_incremental_state", lambda _, snapshot_dir: calls.append(("rebuild", snapshot_dir.name)) or {"rebuilt": True})

    result = CLI_MODULE._sync_state_after_pointer_change(paths, "new")

    assert result["sync"] == "rebuilt_from_snapshot"
    assert calls == [("rebuild", "new")]


def test_pointer_sync_does_not_create_missing_state(tmp_path: Path) -> None:
    paths = SimpleNamespace(release_root=tmp_path / "candidate", state_dir=tmp_path / "state")
    result = CLI_MODULE._sync_state_after_pointer_change(paths, "new")
    assert result["sync"] == "not_present"


def test_pointer_sync_rebuilds_when_previous_manifest_is_missing(tmp_path: Path, monkeypatch) -> None:
    release = tmp_path / "candidate"
    state = tmp_path / "state"
    state.mkdir()
    (state / "current_index.sqlite").touch()
    _manifest(release, "new", {"standard_observations": "new"})
    paths = SimpleNamespace(release_root=release, state_dir=state)
    calls: list[str] = []
    monkeypatch.setattr("national_agent.phase2.processing._state_snapshot_id", lambda _: "missing-old")
    monkeypatch.setattr("national_agent.phase2.processing.set_state_snapshot_id", lambda *_: calls.append("reuse") or {})
    monkeypatch.setattr("national_agent.phase2.processing.rebuild_incremental_state", lambda _, snapshot_dir: calls.append("rebuild") or {"rebuilt": True})

    result = CLI_MODULE._sync_state_after_pointer_change(paths, "new")

    assert result["sync"] == "rebuilt_from_snapshot"
    assert calls == ["rebuild"]


@pytest.mark.parametrize("command", ["publish", "rollback"])
def test_pointer_change_and_state_sync_share_writer_lock(tmp_path: Path, monkeypatch, command: str) -> None:
    paths = SimpleNamespace(release_root=tmp_path / "candidate", state_dir=tmp_path / "state")
    lock_state = {"active": False, "sync_observed_lock": False}

    @contextmanager
    def fake_lock(_):
        lock_state["active"] = True
        try:
            yield _
        finally:
            lock_state["active"] = False

    def fake_pointer_change(root, snapshot_id):
        assert lock_state["active"] is True
        return {"current_snapshot_id": snapshot_id}

    def fake_sync(_, snapshot_id):
        assert lock_state["active"] is True
        lock_state["sync_observed_lock"] = True
        return {"sync": "test"}

    monkeypatch.setattr("national_agent.phase2.snapshot.candidate_writer_lock", fake_lock)
    monkeypatch.setattr(f"national_agent.phase2.snapshot.{command}_snapshot", fake_pointer_change)
    monkeypatch.setattr(CLI_MODULE, "_sync_state_after_pointer_change", fake_sync)
    monkeypatch.setattr("national_agent.phase2.processing.prune_processed_batches_to_snapshot", lambda _, __: {"pruned": True})

    result = CLI_MODULE._run(paths, SimpleNamespace(command=command, snapshot_id="new"))

    assert result["current_snapshot_id"] == "new"
    assert result["incremental_state"]["sync"] == "test"
    assert result["processed_batches_cleanup"]["pruned"] is True
    assert lock_state["sync_observed_lock"] is True
    assert lock_state["active"] is False


def test_publish_prunes_batches_not_in_target_lineage(tmp_path: Path, monkeypatch) -> None:
    paths = SimpleNamespace(release_root=tmp_path / "candidate", state_dir=tmp_path / "state")
    observed: dict[str, object] = {}

    @contextmanager
    def fake_lock(_):
        yield _

    def fake_prune(_, target):
        observed["target"] = target
        return {"pruned": True}

    monkeypatch.setattr("national_agent.phase2.snapshot.candidate_writer_lock", fake_lock)
    monkeypatch.setattr("national_agent.phase2.snapshot.publish_snapshot", lambda _, snapshot_id: {"current_snapshot_id": snapshot_id})
    monkeypatch.setattr(CLI_MODULE, "_sync_state_after_pointer_change", lambda *_: {"sync": "test"})
    monkeypatch.setattr("national_agent.phase2.processing.prune_processed_batches_to_snapshot", fake_prune)

    result = CLI_MODULE._run(paths, SimpleNamespace(command="publish", snapshot_id="branch-old"))

    assert result["processed_batches_cleanup"]["pruned"] is True
    assert observed["target"] == paths.release_root / "snapshots" / "branch-old"


@pytest.mark.parametrize("status", ["FAIL", "BLOCKED", "REVIEW_REQUIRED", "NOT_RUN"])
def test_quality_command_blocks_every_non_pass_status(tmp_path: Path, monkeypatch, status: str) -> None:
    paths = SimpleNamespace(phase1_warehouse=tmp_path / "phase1", evidence=tmp_path / "evidence")
    monkeypatch.setattr("national_agent.phase2.validation.validate_snapshot", lambda *_: {"status": status})

    result = CLI_MODULE._run(paths, SimpleNamespace(command="quality", snapshot=tmp_path / "snapshot"))

    assert result["exit_code"] == 3


def test_classification_export_cli_passes_paths_for_output_guard(tmp_path: Path, monkeypatch) -> None:
    paths = SimpleNamespace(phase1_warehouse=tmp_path / "phase1", evidence=tmp_path / "evidence", state_dir=tmp_path / "state")
    observed: dict[str, object] = {}

    def fake_export(snapshot, output, *, paths=None):
        observed["snapshot"] = snapshot
        observed["output"] = output
        observed["paths"] = paths
        return {"exported": True}

    monkeypatch.setattr("national_agent.phase2.processing.export_classification_input", fake_export)

    result = CLI_MODULE._run(
        paths,
        SimpleNamespace(command="export-classification-input", snapshot=tmp_path / "snapshot", output=tmp_path / "out.parquet"),
    )

    assert result["exported"] is True
    assert observed["paths"] is paths


def test_publish_state_sync_failure_rolls_back_pointer(tmp_path: Path, monkeypatch) -> None:
    release = tmp_path / "candidate"
    state = tmp_path / "state"
    release.mkdir()
    state.mkdir()
    pointer = release / "CURRENT"
    pointer.write_text("snapshots/old", encoding="utf-8")

    @contextmanager
    def fake_lock(_):
        yield _

    def fake_publish(_, snapshot_id):
        pointer.write_text(f"snapshots/{snapshot_id}", encoding="utf-8")
        return {"current_snapshot_id": snapshot_id}

    def fake_sync(_, snapshot_id):
        if snapshot_id == "new":
            raise RuntimeError("state rebuild failed")
        return {"sync": "restored"}

    monkeypatch.setattr("national_agent.phase2.snapshot.candidate_writer_lock", fake_lock)
    monkeypatch.setattr("national_agent.phase2.snapshot.publish_snapshot", fake_publish)
    monkeypatch.setattr("national_agent.phase2.processing._state_snapshot_id", lambda _: "old")
    monkeypatch.setattr(CLI_MODULE, "_sync_state_after_pointer_change", fake_sync)
    monkeypatch.setattr("national_agent.phase2.processing.prune_processed_batches_to_snapshot", lambda *_: {"pruned": True})

    with pytest.raises(RuntimeError, match="state rebuild failed"):
        CLI_MODULE._run(SimpleNamespace(release_root=release, state_dir=state), SimpleNamespace(command="publish", snapshot_id="new"))

    assert pointer.read_text(encoding="utf-8") == "snapshots/old"
    recovery = json.loads((state / "pointer_recovery.json").read_text(encoding="utf-8"))
    assert recovery["pointer_restored"] is True
    assert recovery["state_restored"] is True
    assert recovery["error_type"] == "RuntimeError"


def test_publish_pointer_restore_failure_does_not_sync_state(tmp_path: Path, monkeypatch) -> None:
    release = tmp_path / "candidate"
    state = tmp_path / "state"
    release.mkdir()
    state.mkdir()
    pointer = release / "CURRENT"
    pointer.write_text("snapshots/old", encoding="utf-8")
    sync_calls: list[str] = []

    @contextmanager
    def fake_lock(_):
        yield _

    def fake_publish(_, snapshot_id):
        pointer.write_text(f"snapshots/{snapshot_id}", encoding="utf-8")
        return {"current_snapshot_id": snapshot_id}

    def fake_sync(_, snapshot_id):
        sync_calls.append(snapshot_id)
        raise RuntimeError("state rebuild failed")

    def failing_restore(*_):
        raise OSError("pointer restore failed")

    monkeypatch.setattr("national_agent.phase2.snapshot.candidate_writer_lock", fake_lock)
    monkeypatch.setattr("national_agent.phase2.snapshot.publish_snapshot", fake_publish)
    monkeypatch.setattr("national_agent.phase2.processing._state_snapshot_id", lambda _: "old")
    monkeypatch.setattr(CLI_MODULE, "_sync_state_after_pointer_change", fake_sync)
    monkeypatch.setattr(CLI_MODULE, "_restore_pointer", failing_restore)

    with pytest.raises(RuntimeError, match="state rebuild failed"):
        CLI_MODULE._run(SimpleNamespace(release_root=release, state_dir=state), SimpleNamespace(command="publish", snapshot_id="new"))

    recovery = json.loads((state / "pointer_recovery.json").read_text(encoding="utf-8"))
    assert recovery["pointer_restored"] is False
    assert recovery["state_restored"] == "skipped_pointer_restore_failed"
    assert sync_calls == ["new"]


def test_publish_recovery_survives_evidence_write_failure(tmp_path: Path, monkeypatch) -> None:
    release = tmp_path / "candidate"
    state = tmp_path / "state"
    release.mkdir()
    state.mkdir()
    pointer = release / "CURRENT"
    pointer.write_text("snapshots/old", encoding="utf-8")
    sync_calls: list[str] = []

    @contextmanager
    def fake_lock(_):
        yield _

    def fake_publish(_, snapshot_id):
        pointer.write_text(f"snapshots/{snapshot_id}", encoding="utf-8")
        return {"current_snapshot_id": snapshot_id}

    def fake_sync(_, snapshot_id):
        sync_calls.append(snapshot_id)
        if snapshot_id == "new":
            raise RuntimeError("state rebuild failed")
        return {"sync": "restored"}

    def failing_evidence(*_):
        raise OSError("evidence disk failure")

    monkeypatch.setattr("national_agent.phase2.snapshot.candidate_writer_lock", fake_lock)
    monkeypatch.setattr("national_agent.phase2.snapshot.publish_snapshot", fake_publish)
    monkeypatch.setattr("national_agent.phase2.processing._state_snapshot_id", lambda _: "old")
    monkeypatch.setattr(CLI_MODULE, "_sync_state_after_pointer_change", fake_sync)
    monkeypatch.setattr(CLI_MODULE, "write_json_atomic", failing_evidence)
    monkeypatch.setattr("national_agent.phase2.processing.prune_processed_batches_to_snapshot", lambda *_: {"pruned": True})

    with pytest.raises(RuntimeError, match="state rebuild failed"):
        CLI_MODULE._run(SimpleNamespace(release_root=release, state_dir=state), SimpleNamespace(command="publish", snapshot_id="new"))

    assert pointer.read_text(encoding="utf-8") == "snapshots/old"
    assert sync_calls == ["new", "old"]


def test_publish_failure_without_old_state_quarantines_new_state(tmp_path: Path, monkeypatch) -> None:
    release = tmp_path / "candidate"
    state = tmp_path / "state"
    release.mkdir()
    state.mkdir()

    @contextmanager
    def fake_lock(_):
        yield _

    def fake_publish(_, snapshot_id):
        (release / "CURRENT").write_text(f"snapshots/{snapshot_id}", encoding="utf-8")
        return {"current_snapshot_id": snapshot_id}

    def fake_sync(*_):
        (state / "current_index.sqlite").write_bytes(b"new-unbound-state")
        raise RuntimeError("sync failed")

    monkeypatch.setattr("national_agent.phase2.snapshot.candidate_writer_lock", fake_lock)
    monkeypatch.setattr("national_agent.phase2.snapshot.publish_snapshot", fake_publish)
    monkeypatch.setattr("national_agent.phase2.processing._state_snapshot_id", lambda _: None)
    monkeypatch.setattr(CLI_MODULE, "_sync_state_after_pointer_change", fake_sync)

    with pytest.raises(RuntimeError, match="sync failed"):
        CLI_MODULE._run(SimpleNamespace(release_root=release, state_dir=state), SimpleNamespace(command="publish", snapshot_id="new"))

    assert not (release / "CURRENT").exists()
    assert not (state / "current_index.sqlite").exists()
    quarantined = list(state.glob("current_index.sqlite.unbound-recovery-*"))
    assert len(quarantined) == 1
    recovery = json.loads((state / "pointer_recovery.json").read_text(encoding="utf-8"))
    assert recovery["state_restored"] == "quarantined_unbound"
