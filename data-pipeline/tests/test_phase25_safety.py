from __future__ import annotations

from pathlib import Path

import pytest

from national_agent.phase25.safety import ensure_safe_output_path, output_directory_lock


@pytest.mark.parametrize(
    "relative",
    [
        "warehouse/gold/quality",
        "warehouse/phase2_candidate/snapshots/rads-v1.0-candidate-001",
        "_phase1_evidence/new-output",
        "_phase2_data_evidence/state/current_index.sqlite",
        "data/new-output",
        "national-agent/src/national_agent/phase25/new-output",
        "national-agent",
        "_phase25_overnight/privacy_review/controlled",
    ],
)
def test_protected_output_paths_are_rejected(tmp_path: Path, relative: str) -> None:
    with pytest.raises(ValueError, match="protected path"):
        ensure_safe_output_path(tmp_path / relative, project_root=tmp_path)


def test_phase25_output_path_is_allowed(tmp_path: Path) -> None:
    target = tmp_path / "_phase25_overnight" / "quality"
    assert ensure_safe_output_path(target, project_root=tmp_path) == target.resolve()


def test_output_directory_lock_is_reentrant(tmp_path: Path) -> None:
    target = tmp_path / "_phase25_overnight" / "dedupe"
    with output_directory_lock(target, project_root=tmp_path):
        with output_directory_lock(target, project_root=tmp_path):
            assert (target / ".phase25-output.lock").is_file()
    assert (target / ".phase25-output.lock").is_file()


def test_controlled_privacy_review_requires_explicit_internal_allowance(tmp_path: Path) -> None:
    target = tmp_path / "_phase25_overnight" / "privacy_review" / "controlled"
    with pytest.raises(ValueError, match="protected path"):
        ensure_safe_output_path(target, project_root=tmp_path)
    assert ensure_safe_output_path(
        target,
        project_root=tmp_path,
        allow_controlled_privacy_review=True,
    ) == target.resolve()
    with output_directory_lock(
        target,
        project_root=tmp_path,
        allow_controlled_privacy_review=True,
    ):
        assert (target / ".phase25-output.lock").is_file()
