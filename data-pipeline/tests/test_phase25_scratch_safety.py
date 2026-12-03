from __future__ import annotations

import json
import os
import subprocess
from pathlib import Path

import pytest

from national_agent.phase25.scratch_safety import UnsafeCleanupError, safe_remove_scratch_dir

RUN_ID = "phase26-recovery-v2-test"


def _layout(tmp_path: Path) -> tuple[Path, Path, Path]:
    scratch = tmp_path / "scratch"
    project = tmp_path / "project"
    target = scratch / "job"
    target.mkdir(parents=True)
    project.mkdir()
    (target / "data.bin").write_bytes(b"payload")
    (target / ".owner.json").write_text(json.dumps({"run_id": RUN_ID}), encoding="utf-8")
    return scratch, project, target


def test_removes_owned_scratch_directory(tmp_path: Path) -> None:
    scratch, project, target = _layout(tmp_path)
    removed = safe_remove_scratch_dir(target, scratch_root=scratch, project_root=project, expected_run_id=RUN_ID)
    assert removed == target.resolve()
    assert not target.exists()


def test_rejects_directory_outside_scratch_root(tmp_path: Path) -> None:
    scratch, project, _target = _layout(tmp_path)
    outsider = project / "other"
    outsider.mkdir()
    (outsider / ".owner.json").write_text(json.dumps({"run_id": RUN_ID}), encoding="utf-8")
    with pytest.raises(UnsafeCleanupError):
        safe_remove_scratch_dir(outsider, scratch_root=scratch, project_root=project, expected_run_id=RUN_ID)


def test_rejects_scratch_root_itself(tmp_path: Path) -> None:
    scratch, project, _target = _layout(tmp_path)
    (scratch / ".owner.json").write_text(json.dumps({"run_id": RUN_ID}), encoding="utf-8")
    with pytest.raises(UnsafeCleanupError):
        safe_remove_scratch_dir(scratch, scratch_root=scratch, project_root=project, expected_run_id=RUN_ID)


def test_rejects_missing_ownership_marker(tmp_path: Path) -> None:
    scratch, project, target = _layout(tmp_path)
    (target / ".owner.json").unlink()
    with pytest.raises(UnsafeCleanupError):
        safe_remove_scratch_dir(target, scratch_root=scratch, project_root=project, expected_run_id=RUN_ID)


def test_rejects_ownership_marker_from_another_run(tmp_path: Path) -> None:
    scratch, project, target = _layout(tmp_path)
    (target / ".owner.json").write_text(json.dumps({"run_id": "someone-else"}), encoding="utf-8")
    with pytest.raises(UnsafeCleanupError):
        safe_remove_scratch_dir(target, scratch_root=scratch, project_root=project, expected_run_id=RUN_ID)


def test_rejects_project_root_even_inside_scratch(tmp_path: Path) -> None:
    scratch, project, target = _layout(tmp_path)
    nested_project = target / "project_root"
    nested_project.mkdir()
    (nested_project / ".owner.json").write_text(json.dumps({"run_id": RUN_ID}), encoding="utf-8")
    with pytest.raises(UnsafeCleanupError):
        safe_remove_scratch_dir(nested_project, scratch_root=scratch, project_root=nested_project, expected_run_id=RUN_ID)


def test_rejects_tree_containing_symlink(tmp_path: Path) -> None:
    scratch, project, target = _layout(tmp_path)
    outside = tmp_path / "outside"
    outside.mkdir()
    (outside / "keep.txt").write_text("keep", encoding="utf-8")
    link = target / "linkdir"
    try:
        os.symlink(outside, link, target_is_directory=True)
    except (OSError, NotImplementedError):
        made = subprocess.run(["cmd", "/c", "mklink", "/J", str(link), str(outside)], capture_output=True)
        if made.returncode != 0:
            pytest.skip("neither symlink nor junction creation permitted on this host")
    with pytest.raises(UnsafeCleanupError):
        safe_remove_scratch_dir(target, scratch_root=scratch, project_root=project, expected_run_id=RUN_ID)
    assert (outside / "keep.txt").read_text(encoding="utf-8") == "keep"
