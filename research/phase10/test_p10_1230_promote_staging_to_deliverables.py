# -*- coding: utf-8 -*-
"""Tests for atomic deliverables promotion (dry-run read-only, real swap on temp target, double lock, rollback, rehearsal block)."""
from pathlib import Path

import pytest

import p10_1230_promote_staging_to_deliverables as PM  # noqa: E402

WORK = Path(r"E:\居民政治诉求分析AGENT\02_ACTIVE\phase10_2026_research")
REAL_DELIV = WORK / "deliverables"
REH_E_DELIV = Path(r"E:\居民政治诉求分析AGENT\staging_rehearsal_1230_20261226E\deliverables")
FORMAL_STG_DELIV = Path(r"E:\居民政治诉求分析AGENT\staging_formalmode_verify_1230\deliverables")


def _tree_shas(root: Path) -> dict[str, str]:
    out = {}
    for p in sorted(root.rglob("*")):
        if p.is_file():
            out[p.relative_to(root).as_posix()] = PM.sha256_file(p)
    return out


def _approval_kw(st: Path, tg: Path) -> dict:
    return {
        "approved_staging_manifest_sha256": PM.sha256_file(st / "交付文件清单与SHA256.csv"),
        "expected_target_tree_sha256": PM.compute_target_tree_sha256(tg),
    }


def test_dry_run_on_real_target_is_strictly_read_only_and_flags_rehearsal(tmp_path):
    before = _tree_shas(REAL_DELIV)
    rpt = tmp_path / "dry_plan.json"
    res = PM.promote(REH_E_DELIV, REAL_DELIV, tmp_path / "unused_bk", rpt, execute=False, real_target_expected=REAL_DELIV)
    after = _tree_shas(REAL_DELIV)
    assert before == after, "dry-run must NOT change real deliverables in any byte"
    assert res["mode"] == "DRY_RUN_READ_ONLY" and res["executed"] is False and res["staging_acceptance_ok"] is True
    assert res["rehearsal_watermark_present"] is True and len(res["rehearsal_watermark_files"]) >= 1
    assert rpt.is_file()


def test_execution_hard_refuses_rehearsal_watermarked_staging_before_backup(tmp_path):
    fake_target = tmp_path / "fake_target_guard"
    fake_target.mkdir()
    (fake_target / "orig.txt").write_text("original intact", encoding="utf-8")
    bk = tmp_path / "bk_should_not_exist"
    with pytest.raises(RuntimeError) as exc:
        PM.promote(REH_E_DELIV, fake_target, bk, tmp_path / "r_guard.json",
                   execute=True, allow_real_target=False, real_target_expected=str(REAL_DELIV),
                   **_approval_kw(REH_E_DELIV, fake_target))
    assert "rehearsal watermark" in str(exc.value)
    assert not bk.exists(), "rehearsal watermark refusal must happen before creating backup dir"
    assert (fake_target / "orig.txt").read_text(encoding="utf-8") == "original intact"


def test_formal_staging_passes_watermark_precheck_clean():
    assert FORMAL_STG_DELIV.is_dir(), "formal-mode staging build must exist before running execution tests"
    assert PM.find_rehearsal_watermarks(FORMAL_STG_DELIV) == []


def test_execute_into_temp_target_swaps_exact_mirror_and_keeps_backup(tmp_path):
    fake_target = tmp_path / "fake_deliverables"
    fake_target.mkdir()
    (fake_target / "stale_old_file.txt").write_text("old stuff to be backed up and removed from active target", encoding="utf-8")
    bk = tmp_path / "bk_dir"
    rpt = tmp_path / "promote_res.json"
    res = PM.promote(FORMAL_STG_DELIV, fake_target, bk, rpt, execute=True, allow_real_target=False,
                     real_target_expected=str(REAL_DELIV), **_approval_kw(FORMAL_STG_DELIV, fake_target))
    assert res["post_swap_acceptance_all_pass"] is True and res["pre_swap_acceptance_all_pass"] is True
    assert not (fake_target / "stale_old_file.txt").exists()
    assert (bk / "stale_old_file.txt").is_file()
    assert Path(res["previous_target_retained_at_for_manual_review"]).is_dir()
    assert _tree_shas(fake_target).keys() == _tree_shas(FORMAL_STG_DELIV).keys()


def test_double_lock_refuses_real_target_without_override(tmp_path):
    guard_target = tmp_path / "protected_deliverables"
    guard_target.mkdir()
    (guard_target / "keep.txt").write_text("untouched", encoding="utf-8")
    with pytest.raises(PermissionError):
        PM.promote(FORMAL_STG_DELIV, guard_target, tmp_path / "bk2", tmp_path / "r2.json",
                   execute=True, allow_real_target=False, real_target_expected=str(guard_target))
    assert (guard_target / "keep.txt").read_text(encoding="utf-8") == "untouched"
    assert not (tmp_path / "bk2").exists()


def test_post_swap_failure_triggers_automatic_rollback(tmp_path, monkeypatch):
    fake_target = tmp_path / "fake_deliv_rb"
    fake_target.mkdir()
    (fake_target / "original_sentinel.txt").write_text("ORIGINAL_VERSION_SENTINEL", encoding="utf-8")
    before = _tree_shas(fake_target)

    orig_acc = PM.VER.run_full_acceptance
    calls = {"n": 0}

    def flaky_acc(d, **kw):
        calls["n"] += 1
        if calls["n"] == 3:
            raise RuntimeError("simulated post-swap acceptance failure")
        return orig_acc(d, **kw)

    monkeypatch.setattr(PM.VER, "run_full_acceptance", flaky_acc)
    with pytest.raises(RuntimeError):
        PM.promote(FORMAL_STG_DELIV, fake_target, tmp_path / "bk_rb", tmp_path / "r_rb.json",
                   execute=True, allow_real_target=False, real_target_expected=str(REAL_DELIV),
                   **_approval_kw(FORMAL_STG_DELIV, fake_target))
    after = _tree_shas(fake_target)
    assert before == after, "rollback must restore exact pre-promotion target content"
