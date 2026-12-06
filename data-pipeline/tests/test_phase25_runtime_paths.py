from __future__ import annotations

from pathlib import Path

import pytest

from national_agent.phase2.runtime import Phase2Paths


def test_default_phase2_paths_remain_supported(tmp_path: Path) -> None:
    paths = Phase2Paths.from_args(tmp_path)
    assert paths.warehouse == (tmp_path / "warehouse").resolve()
    assert paths.evidence == (tmp_path / "_phase2_data_evidence").resolve()


@pytest.mark.parametrize(
    "keyword,relative",
    [
        ("warehouse", "data/warehouse"),
        ("warehouse", "warehouse/gold"),
        ("warehouse", "national-agent"),
        ("evidence", "data/evidence"),
        ("evidence", "_phase1_evidence/evidence"),
        ("evidence", "national-agent/evidence"),
        ("evidence", "warehouse/phase2_candidate/evidence"),
    ],
)
def test_phase2_paths_reject_protected_destinations(tmp_path: Path, keyword: str, relative: str) -> None:
    with pytest.raises(ValueError, match="protected|must not reuse|separate"):
        Phase2Paths.from_args(tmp_path, **{keyword: tmp_path / relative})


def test_phase2_warehouse_and_evidence_must_be_separate(tmp_path: Path) -> None:
    with pytest.raises(ValueError, match="separate"):
        Phase2Paths.from_args(tmp_path, warehouse=tmp_path / "work", evidence=tmp_path / "work" / "evidence")
