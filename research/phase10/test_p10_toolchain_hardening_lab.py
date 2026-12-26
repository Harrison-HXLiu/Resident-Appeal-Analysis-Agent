# -*- coding: utf-8 -*-
"""Comprehensive synthetic negative & positive hardening tests for Phase 10 month-end toolchain (lab isolated).

No network SSH, no paid API calls, no writes outside tmp_path (under lab pytest_basetemp).
"""
from __future__ import annotations

import json
import os
import time
from pathlib import Path

import pytest

import p10_1230_promote_staging_to_deliverables as PM
import p10_1230_staging_pipeline as SP
import p10_1230_pull_snapshot_inputs as PS
import p10_1230_cross_format_qa as XQ

REL = "/data/releases/20261226T100000Z"


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

def _tree_bytes(root: Path) -> dict[str, bytes]:
    return {p.relative_to(root).as_posix(): p.read_bytes() for p in sorted(root.rglob("*")) if p.is_file()}


def _make_staging(tmp_path: Path, name: str = "stg") -> Path:
    st = tmp_path / name
    st.mkdir(parents=True, exist_ok=True)
    (st / "a.txt").write_text("fresh approved staging content", encoding="utf-8")
    (st / "交付文件清单与SHA256.csv").write_text(
        "相对路径,文件类别,大小_字节,SHA256\n" +
        f"a.txt,其他附件,29,{PM.sha256_file(st / 'a.txt')}\n",
        encoding="utf-8-sig",
    )
    return st


def _approval_kw(st: Path, tg: Path) -> dict:
    return {
        "approved_staging_manifest_sha256": PM.sha256_file(st / "交付文件清单与SHA256.csv"),
        "expected_target_tree_sha256": PM.compute_target_tree_sha256(tg),
    }


@pytest.fixture
def fake_acc_env(monkeypatch):
    """Patch rehearsal watermarks off and provide controllable acceptance function."""
    monkeypatch.setattr(PM, "find_rehearsal_watermarks", lambda s: [])
    ctrl = {"mode": "all_true", "calls": []}

    def fake_run_full_acceptance(d, unified_kpis=None, kpi_targets=None):
        ctrl["calls"].append(str(Path(d).resolve()))
        mode = ctrl["mode"]
        if mode == "all_true":
            ok = True
        elif mode == "all_false":
            ok = False
        else:
            # mode is tuple ("false_when_name_contains", substr) or ("false_at_exact", path)
            kind, val = mode
            if kind == "false_when_name_contains":
                ok = val not in Path(d).name
            else:
                ok = Path(d).resolve() != Path(val).resolve()
        return {"all_acceptance_gates_pass": ok, "manifest_verification": {"manifest_rows": 1}}

    monkeypatch.setattr(PM.VER, "run_full_acceptance", fake_run_full_acceptance)
    return ctrl


def _valid_pack_dict() -> dict:
    return {
        "release_dir": REL,
        "frozen_created_at_utc": "2026-12-26T10:00:30Z",
        "frozen_manifest_used": {"manifest_path": f"{REL}/manifest.json", "sha256": "abc"},
        "cross_consistency_checks_passed": [{"name": "rel_eq", "pass": True}],
        "pack": {
            "release_dir": REL,
            "collected_at_utc": "2026-12-26T10:00:00Z",
            "manifest_latest": {"release_dir": REL},
        },
        "acc": {"release_dir": REL, "manifest_built_at_utc": "2026-12-26T09:59:50Z"},
    }


def _write_pack_with_sidecar(d: Path, pobj: dict) -> Path:
    d.mkdir(parents=True, exist_ok=True)
    pp = d / "p10_unified_frozen_pack.json"
    pp.write_text(json.dumps(pobj, ensure_ascii=False), encoding="utf-8")
    (Path(str(pp) + ".sha256")).write_text(f"{PS.sha256_file(pp)}  {pp.name}\n", encoding="ascii")
    return pp


def _write_ledgers(d: Path, daily_rows: int = 1, snap_rows: int = 1) -> Path:
    d.mkdir(parents=True, exist_ok=True)
    (d / "daily_summary.csv").write_text("day,cnt\n" + "".join(f"2026-12-{20+i},10\n" for i in range(daily_rows)), encoding="utf-8")
    (d / "ledger_snapshots_latest.csv").write_text("slot,cnt\n" + "".join(f"slot{i},5\n" for i in range(snap_rows)), encoding="utf-8")
    return d


# ---------------------------------------------------------------------------
# C. Promotion negative cases
# ---------------------------------------------------------------------------

@pytest.mark.parametrize("bad_gate", [False, None, "MISSING"])
def test_run_acceptance_or_raise_strict_is_true(monkeypatch, tmp_path, bad_gate):
    if bad_gate == "MISSING":
        ret = {"manifest_verification": {"manifest_rows": 1}}
    else:
        ret = {"all_acceptance_gates_pass": bad_gate}
    monkeypatch.setattr(PM.VER, "run_full_acceptance", lambda *a, **kw: ret)
    with pytest.raises(RuntimeError):
        PM._run_acceptance_or_raise(tmp_path)
    monkeypatch.setattr(PM.VER, "run_full_acceptance", lambda *a, **kw: (_ for _ in ()).throw(RuntimeError("boom")))
    with pytest.raises(RuntimeError):
        PM._run_acceptance_or_raise(tmp_path)


def test_staging_validation_acceptance_false_raises_and_cli_returns_1(tmp_path, monkeypatch, capsys, fake_acc_env):
    fake_acc_env["mode"] = "all_false"
    st = _make_staging(tmp_path)
    tg = tmp_path / "tg"
    tg.mkdir()
    (tg / "orig.txt").write_bytes(b"ORIGINAL")
    before = _tree_bytes(tg)
    kw = _approval_kw(st, tg)
    bk = tmp_path / "bk"

    with pytest.raises(RuntimeError):
        PM.promote(st, tg, bk, tmp_path / "r" / "promote.json", execute=True, **kw)
    assert not bk.exists(), "staging acceptance False must halt before backup"
    assert _tree_bytes(tg) == before

    rc = PM.main([
        "--staging-deliverables", str(st), "--target-deliverables", str(tg),
        "--report-out", str(tmp_path / "cli" / "promote.json"), "--backup-dir", str(bk),
        "--execute-after-approval", "--approved-staging-manifest-sha256", kw["approved_staging_manifest_sha256"],
        "--expected-target-tree-sha256", kw["expected_target_tree_sha256"],
    ])
    cap = capsys.readouterr()
    assert rc == 1
    assert "PROMOTE_RESULT" not in cap.out
    assert "PROMOTE_FAILED" in cap.err
    assert _tree_bytes(tg) == before


def test_pre_swap_next_acceptance_false_halts_before_swap(tmp_path, fake_acc_env, capsys):
    st = _make_staging(tmp_path)
    tg = tmp_path / "tg"
    tg.mkdir()
    (tg / "orig.txt").write_bytes(b"ORIGINAL_PRE_SWAP")
    before = _tree_bytes(tg)
    fake_acc_env["mode"] = ("false_when_name_contains", "_next_")
    bk = tmp_path / "bk"
    kw = _approval_kw(st, tg)

    with pytest.raises(RuntimeError):
        PM.promote(st, tg, bk, tmp_path / "r1" / "promote.json", execute=True, **kw)
    assert _tree_bytes(tg) == before, "pre-swap nxt acceptance False must leave target untouched"

    rc = PM.main([
        "--staging-deliverables", str(st), "--target-deliverables", str(tg),
        "--report-out", str(tmp_path / "r2" / "promote.json"), "--backup-dir", str(tmp_path / "bk2"),
        "--execute-after-approval", "--approved-staging-manifest-sha256", kw["approved_staging_manifest_sha256"],
        "--expected-target-tree-sha256", kw["expected_target_tree_sha256"],
    ])
    cap = capsys.readouterr()
    assert rc == 1 and "PROMOTE_RESULT" not in cap.out and "PROMOTE_FAILED" in cap.err
    assert _tree_bytes(tg) == before


def test_post_swap_acceptance_false_triggers_auto_rollback_and_cli_exit_1(tmp_path, monkeypatch, fake_acc_env, capsys):
    st = _make_staging(tmp_path)
    tg = tmp_path / "tg"
    tg.mkdir()
    (tg / "orig.txt").write_bytes(b"ORIGINAL_POST_SWAP")
    before = _tree_bytes(tg)
    kw = _approval_kw(st, tg)

    # Direct promote raises RuntimeError and auto-rolls back to exact original bytes
    def false_on_target(d, unified_kpis=None, kpi_targets=None):
        return {"all_acceptance_gates_pass": Path(d).resolve() != tg.resolve(),
                "manifest_verification": {"manifest_rows": 1}}
    monkeypatch.setattr(PM.VER, "run_full_acceptance", false_on_target)
    with pytest.raises(RuntimeError):
        PM.promote(st, tg, tmp_path / "bk", tmp_path / "r1" / "promote.json", execute=True, **kw)
    assert _tree_bytes(tg) == before, "post-swap False must rollback exact original target bytes"

    # CLI main returns 1 and prints no PROMOTE_RESULT
    fake_acc_env["mode"] = ("false_at_exact", str(tg))
    rc = PM.main([
        "--staging-deliverables", str(st), "--target-deliverables", str(tg),
        "--report-out", str(tmp_path / "r2" / "promote.json"), "--backup-dir", str(tmp_path / "bk2"),
        "--execute-after-approval", "--approved-staging-manifest-sha256", kw["approved_staging_manifest_sha256"],
        "--expected-target-tree-sha256", kw["expected_target_tree_sha256"],
    ])
    cap = capsys.readouterr()
    assert rc == 1 and "PROMOTE_RESULT" not in cap.out and "PROMOTE_FAILED" in cap.err
    assert _tree_bytes(tg) == before


def test_approval_manifest_hash_mismatch_refuses_before_backup(tmp_path, fake_acc_env):
    st = _make_staging(tmp_path)
    tg = tmp_path / "tg"
    tg.mkdir()
    (tg / "orig.txt").write_bytes(b"KEEP_ME")
    before = _tree_bytes(tg)
    bk = tmp_path / "bk_approval_bad"
    with pytest.raises(RuntimeError) as ei:
        PM.promote(st, tg, bk, tmp_path / "r" / "p.json", execute=True,
                   approved_staging_manifest_sha256="0" * 64,
                   expected_target_tree_sha256=PM.compute_target_tree_sha256(tg))
    assert "approval snapshot hash mismatch" in str(ei.value)
    assert not bk.exists(), "backup dir must NOT be created on approval hash mismatch"
    assert _tree_bytes(tg) == before
    assert fake_acc_env["calls"] == [], "staging acceptance need not run on bad approval snapshot hash"


def test_target_version_conflict_refuses_before_backup_or_swap(tmp_path, fake_acc_env):
    st = _make_staging(tmp_path)
    tg = tmp_path / "tg"
    tg.mkdir()
    (tg / "orig.txt").write_bytes(b"V1")
    expected_old = PM.compute_target_tree_sha256(tg)
    # Concurrent change after dry-run approval snapshot
    (tg / "orig.txt").write_bytes(b"V2_CONCURRENT_CHANGE")
    concurrent_bytes = _tree_bytes(tg)
    bk = tmp_path / "bk_conflict"
    with pytest.raises(RuntimeError) as ei:
        PM.promote(st, tg, bk, tmp_path / "r" / "p.json", execute=True,
                   approved_staging_manifest_sha256=PM.sha256_file(st / "交付文件清单与SHA256.csv"),
                   expected_target_tree_sha256=expected_old)
    assert "target version conflict" in str(ei.value)
    assert not bk.exists()
    assert _tree_bytes(tg) == concurrent_bytes


def test_missing_required_approval_hashes_execute_raises_valueerror(tmp_path, fake_acc_env):
    st = _make_staging(tmp_path)
    tg = tmp_path / "tg"
    tg.mkdir()
    (tg / "orig.txt").write_bytes(b"KEEP")
    before = _tree_bytes(tg)
    kw = _approval_kw(st, tg)
    bk1 = tmp_path / "bk_missing_app"
    with pytest.raises(ValueError):
        PM.promote(st, tg, bk1, tmp_path / "r1" / "p.json", execute=True,
                   approved_staging_manifest_sha256=None,
                   expected_target_tree_sha256=kw["expected_target_tree_sha256"])
    assert not bk1.exists()
    bk2 = tmp_path / "bk_missing_tgt"
    with pytest.raises(ValueError):
        PM.promote(st, tg, bk2, tmp_path / "r2" / "p.json", execute=True,
                   approved_staging_manifest_sha256=kw["approved_staging_manifest_sha256"],
                   expected_target_tree_sha256=None)
    assert not bk2.exists()
    assert _tree_bytes(tg) == before


def test_backup_copytree_exception_aborts_and_leaves_target_untouched(tmp_path, monkeypatch, fake_acc_env):
    st = _make_staging(tmp_path)
    tg = tmp_path / "tg"
    tg.mkdir()
    (tg / "orig.txt").write_bytes(b"KEEP_BACKUP_FAIL")
    before = _tree_bytes(tg)

    def bad_copytree(*a, **kw):
        raise OSError("disk full simulated")

    monkeypatch.setattr(PM.shutil, "copytree", bad_copytree)
    bk = tmp_path / "bk_fail"
    with pytest.raises(RuntimeError) as ei:
        PM.promote(st, tg, bk, tmp_path / "r" / "p.json", execute=True, **_approval_kw(st, tg))
    assert "backup" in str(ei.value).lower()
    assert _tree_bytes(tg) == before


def test_backup_tree_hash_mismatch_aborts_before_swap(tmp_path, monkeypatch, fake_acc_env):
    st = _make_staging(tmp_path)
    tg = tmp_path / "tg"
    tg.mkdir()
    (tg / "orig.txt").write_bytes(b"KEEP_BACKUP_MISMATCH")
    before = _tree_bytes(tg)
    real_copytree = PM.shutil.copytree

    def corrupt_copytree(src, dst, **kw):
        res = real_copytree(src, dst, **kw)
        (Path(dst) / "corrupted_backup_extra.txt").write_text("corrupt", encoding="utf-8")
        return res

    monkeypatch.setattr(PM.shutil, "copytree", corrupt_copytree)
    bk = tmp_path / "bk_corrupt"
    with pytest.raises(RuntimeError):
        PM.promote(st, tg, bk, tmp_path / "r" / "p.json", execute=True, **_approval_kw(st, tg))
    assert _tree_bytes(tg) == before


def test_second_rename_exception_auto_rolls_back_target(tmp_path, fake_acc_env, monkeypatch):
    """Crash during os.rename(nxt, tg) after tg->old_hold: automatic rollback restores tg."""
    st = _make_staging(tmp_path)
    tg = tmp_path / "tg"
    tg.mkdir()
    (tg / "orig.txt").write_bytes(b"ORIGINAL_RENAME_CRASH")
    before = _tree_bytes(tg)
    real_rename = os.rename
    state = {"failed_once": False}

    def flaky_rename(src, dst):
        if "_next_" in Path(src).name and Path(dst).resolve() == tg.resolve() and not state["failed_once"]:
            state["failed_once"] = True
            raise OSError("simulated crash on second rename")
        return real_rename(src, dst)

    monkeypatch.setattr(PM.os, "rename", flaky_rename)
    with pytest.raises(RuntimeError):
        PM.promote(st, tg, tmp_path / "bk", tmp_path / "r" / "promote.json", execute=True, **_approval_kw(st, tg))
    assert state["failed_once"] is True
    assert _tree_bytes(tg) == before
    j = json.loads((tmp_path / "r" / "promotion_journal.json").read_text(encoding="utf-8"))
    assert j["state"] == "ROLLED_BACK"


def _hard_kill_after_target_renamed(tmp_path, fake_acc_env, monkeypatch):
    st = _make_staging(tmp_path)
    tg = tmp_path / "tg"
    tg.mkdir()
    (tg / "orig.txt").write_bytes(b"ORIGINAL_HARD_KILL")
    before = _tree_bytes(tg)
    real_rename = os.rename

    def kill_on_second(src, dst):
        if "_next_" in Path(src).name and Path(dst).resolve() == tg.resolve():
            # Simulate SIGKILL/power loss (BaseException not caught by promote's Exception rollback)
            raise KeyboardInterrupt("simulated hard process kill")
        return real_rename(src, dst)

    monkeypatch.setattr(PM.os, "rename", kill_on_second)
    with pytest.raises(KeyboardInterrupt):
        PM.promote(st, tg, tmp_path / "bk" , tmp_path / "r" / "promote.json", execute=True, **_approval_kw(st, tg))
    monkeypatch.setattr(PM.os, "rename", real_rename)
    assert not tg.exists(), "hard kill left target renamed to old_hold"
    jpath = tmp_path / "r" / "promotion_journal.json"
    j = json.loads(jpath.read_text(encoding="utf-8"))
    assert j["state"] == "RENAMED_TARGET_TO_OLD"
    assert Path(j["old_hold"]).is_dir()
    return st, tg, jpath, before


def test_hard_kill_interrupted_journal_direct_recovery(tmp_path, fake_acc_env, monkeypatch):
    st, tg, jpath, before = _hard_kill_after_target_renamed(tmp_path, fake_acc_env, monkeypatch)
    res = PM.recover_interrupted_promotion(tg, jpath)
    assert res["recovered"] is True and res["restored_matches_pre_target"] is True
    assert _tree_bytes(tg) == before


def test_hard_kill_cli_recover_and_unfinished_promote_auto_restore_then_refuse(tmp_path, fake_acc_env, monkeypatch, capsys):
    st, tg, jpath, before = _hard_kill_after_target_renamed(tmp_path, fake_acc_env, monkeypatch)
    # Unfinished journal: promote auto-restores old target then refuses to re-promote
    with pytest.raises(RuntimeError) as ei:
        PM.promote(st, tg, tmp_path / "bk_retry", tmp_path / "r" / "promote2.json", execute=True, **_approval_kw(st, tg))
    assert "unfinished promotion journal" in str(ei.value)
    assert _tree_bytes(tg) == before

    # Recreate hard kill and exercise CLI --recover-interrupted
    st2, tg2, jpath2, before2 = _hard_kill_after_target_renamed(tmp_path / "second", fake_acc_env, monkeypatch)
    # _hard_kill uses inner tmp_path names; invoke CLI recovery
    rc = PM.main(["--recover-interrupted", str(jpath2), "--target", str(tg2)])
    cap = capsys.readouterr()
    assert rc == 0 and "RECOVER_RESULT" in cap.out
    assert _tree_bytes(tg2) == before2


def test_recover_interrupted_swapped_next_failed_acceptance_restores_old(tmp_path, monkeypatch):
    tg = tmp_path / "tg"
    old_hold = tmp_path / "tg_old_hold"
    tg.mkdir()
    old_hold.mkdir()
    (tg / "new.txt").write_text("broken new target", encoding="utf-8")
    (old_hold / "old.txt").write_text("good old target", encoding="utf-8")
    jpath = tmp_path / "promotion_journal.json"
    jpath.write_text(json.dumps({"state": "SWAPPED_TO_NEXT", "target": str(tg), "old_hold": str(old_hold)}), encoding="utf-8")
    monkeypatch.setattr(PM.VER, "run_full_acceptance", lambda *a, **kw: {"all_acceptance_gates_pass": False})
    res = PM.recover_interrupted_promotion(tg, jpath)
    assert res["recovered"] is True and res["action"] == "restored_old_target_after_failed_postswap_acceptance"
    assert (tg / "old.txt").read_text(encoding="utf-8") == "good old target"


def test_watermark_and_double_lock_still_enforced(tmp_path, monkeypatch, fake_acc_env):
    st = _make_staging(tmp_path)
    monkeypatch.setattr(PM, "find_rehearsal_watermarks", lambda s: ["bad.md"])
    tg = tmp_path / "tg"
    tg.mkdir()
    with pytest.raises(RuntimeError) as ei:
        PM.promote(st, tg, tmp_path / "bk", tmp_path / "r" / "p.json", execute=True, **_approval_kw(st, tg))
    assert "rehearsal watermark" in str(ei.value)
    monkeypatch.setattr(PM, "find_rehearsal_watermarks", lambda s: [])
    # Double lock
    with pytest.raises(PermissionError):
        PM.promote(st, tg, tmp_path / "bk2", tmp_path / "r2" / "p.json", execute=True,
                   real_target_expected=str(tg), allow_real_target=False, **_approval_kw(st, tg))


# ---------------------------------------------------------------------------
# B. Staging formal-day gates, hardlink policy, AST audit, input tree invariance
# ---------------------------------------------------------------------------

@pytest.fixture
def formal_fixture(tmp_path):
    work = tmp_path / "work"
    for sub in ("data_ref", "deliverables", "outputs", "scripts"):
        (work / sub).mkdir(parents=True)
    (work / "data_ref" / "frozen_stats.json").write_text(json.dumps({"acc": {"release_dir": "OLD_REL"}, "cutoff_utc": "2020-01-01T00:00:00Z", "hist": {"n": 1}}), encoding="utf-8")
    (work / "deliverables" / "real.txt").write_text("real sealed deliverable", encoding="utf-8")
    pdir = tmp_path / "pull"
    pp = _write_pack_with_sidecar(pdir, _valid_pack_dict())
    ldir = _write_ledgers(pdir / "ledger_exports")
    return {"work": work, "pack_json": pp, "pack_dir": pdir, "ledger_dir": ldir, "stage": tmp_path / "stage_out"}


def test_formal_staging_missing_pack_json_never_falls_back(formal_fixture):
    f = formal_fixture
    with pytest.raises((ValueError, RuntimeError)):
        SP.run_staging_pipeline(f["work"], f["stage"], pack_json=None, ledger_dir=f["ledger_dir"], rehearsal=False)


def test_formal_staging_acc_missing_or_release_mismatch_raises(formal_fixture):
    f = formal_fixture
    for bad in ("missing_acc", "rel_mismatch", "null_built"):
        pobj = _valid_pack_dict()
        if bad == "missing_acc":
            pobj.pop("acc")
        elif bad == "rel_mismatch":
            pobj["acc"]["release_dir"] = "/data/releases/OTHER"
        else:
            pobj["acc"]["manifest_built_at_utc"] = None
        pp = _write_pack_with_sidecar(f["pack_dir"] / bad, pobj)
        with pytest.raises((ValueError, RuntimeError)):
            SP.run_staging_pipeline(f["work"], Path(str(f["stage"]) + "_" + bad), pack_json=pp,
                                    ledger_dir=f["ledger_dir"], rehearsal=False)


def test_formal_staging_cross_checks_false_or_not_all_pass_raises(formal_fixture):
    f = formal_fixture
    for idx, val in enumerate((False, None, [{"name": "x", "pass": True}, {"name": "y", "pass": False}], [])):
        pobj = _valid_pack_dict()
        pobj["cross_consistency_checks_passed"] = val
        pp = _write_pack_with_sidecar(f["pack_dir"] / f"cc_{idx}", pobj)
        with pytest.raises((ValueError, RuntimeError)):
            SP.run_staging_pipeline(f["work"], Path(f"{f['stage']}_cc{idx}"), pack_json=pp,
                                    ledger_dir=f["ledger_dir"], rehearsal=False)


def test_formal_staging_missing_cutoff_never_inherits_old_cutoff(formal_fixture):
    f = formal_fixture
    pobj = _valid_pack_dict()
    pobj["pack"].pop("collected_at_utc")
    pobj.pop("frozen_created_at_utc", None)
    pp = _write_pack_with_sidecar(f["pack_dir"] / "nocut", pobj)
    with pytest.raises(ValueError) as ei:
        SP.run_staging_pipeline(f["work"], f["stage"], pack_json=pp, ledger_dir=f["ledger_dir"], rehearsal=False)
    assert "collected_at_utc" in str(ei.value)


def test_formal_staging_missing_or_empty_critical_ledger_raises(formal_fixture):
    f = formal_fixture
    # Missing one critical CSV
    l1 = _write_ledgers(f["pack_dir"] / "led_missing")
    (l1 / "ledger_snapshots_latest.csv").unlink()
    with pytest.raises(RuntimeError):
        SP.run_staging_pipeline(f["work"], Path(str(f["stage"]) + "_l1"), pack_json=f["pack_json"], ledger_dir=l1, rehearsal=False)
    # Zero data rows (header only)
    l2 = _write_ledgers(f["pack_dir"] / "led_header_only", daily_rows=0, snap_rows=1)
    with pytest.raises(RuntimeError):
        SP.run_staging_pipeline(f["work"], Path(str(f["stage"]) + "_l2"), pack_json=f["pack_json"], ledger_dir=l2, rehearsal=False)
    # None ledger_dir
    with pytest.raises(RuntimeError):
        SP.run_staging_pipeline(f["work"], Path(str(f["stage"]) + "_l3"), pack_json=f["pack_json"], ledger_dir=None, rehearsal=False)


def test_formal_staging_bundle_manifest_sha_mismatch_raises(formal_fixture):
    f = formal_fixture
    bundle = {
        "release_dir": REL,
        "files": {"p10_unified_frozen_pack.json": {"sha256": "f" * 64, "size_bytes": 1}},
    }
    (f["pack_dir"] / "bundle_manifest.json").write_text(json.dumps(bundle), encoding="utf-8")
    with pytest.raises(RuntimeError) as ei:
        SP.run_staging_pipeline(f["work"], f["stage"], pack_json=f["pack_json"], ledger_dir=f["ledger_dir"], rehearsal=False)
    assert "bundle" in str(ei.value).lower()


def test_formal_staging_precheck_positive_and_bindings(formal_fixture):
    f = formal_fixture
    pre = SP.validate_formal_staging_inputs(f["work"], f["pack_json"], f["ledger_dir"])
    assert pre["release_dir"] == REL and pre["collected_at_utc"] == "2026-12-26T10:00:00Z"
    assert pre["pack_sidecar_verified"] is True


def test_mirror_hardlink_only_parquet_and_fresh_jsons_excluded(tmp_path):
    src = tmp_path / "ref_real"
    dst = tmp_path / "ref_stage"
    src.mkdir()
    (src / "big.parquet").write_bytes(b"PARQUET_BYTES" * 100)
    (src / "meta.json").write_text('{"k": 1}', encoding="utf-8")
    (src / "table.csv").write_text("a,b\n1,2\n", encoding="utf-8")
    (src / "book.xlsx").write_bytes(b"fake xlsx")
    (src / "readme.md").write_text("notes", encoding="utf-8")
    for fn in SP.FRESH_SNAPSHOT_JSON_NAMES:
        (src / fn).write_text('{"fresh": true}', encoding="utf-8")

    info = SP.mirror_data_ref_for_staging(src, dst)
    assert info["hardlinked_parquet_files"] == 1
    assert os.stat(src / "big.parquet").st_ino == os.stat(dst / "big.parquet").st_ino
    for fn in ("meta.json", "table.csv", "book.xlsx", "readme.md"):
        assert (dst / fn).is_file(), fn
        assert os.stat(src / fn).st_ino != os.stat(dst / fn).st_ino, f"{fn} must NOT be hardlinked"
    for fn in SP.FRESH_SNAPSHOT_JSON_NAMES:
        assert not (dst / fn).exists(), f"fresh snapshot {fn} must be newly written, never mirrored"
    # Mutating staged copy cannot touch original inode
    (dst / "meta.json").write_text('{"k": 999}', encoding="utf-8")
    assert (src / "meta.json").read_text(encoding="utf-8") == '{"k": 1}'


def test_input_tree_hash_invariance_guard_catches_mutation(tmp_path, monkeypatch):
    work = tmp_path / "work"
    (work / "deliverables").mkdir(parents=True)
    (work / "data_ref").mkdir()
    (work / "deliverables" / "f.txt").write_text("original", encoding="utf-8")
    (work / "data_ref" / "top.json").write_text('{"a":1}', encoding="utf-8")

    def mutating_impl(**kw):
        (work / "deliverables" / "f.txt").write_text("TAMPERED", encoding="utf-8")
        return {"all_acceptance_gates_pass": True}

    monkeypatch.setattr(SP, "_run_staging_pipeline_impl", mutating_impl)
    with pytest.raises(RuntimeError) as ei:
        SP.run_staging_pipeline(work, tmp_path / "st", rehearsal=True)
    assert "invariance" in str(ei.value).lower()


def test_ast_audit_raises_on_real_deliverables_literal_and_allows_scripts(tmp_path):
    real_work = tmp_path / "real_work"
    rw_deliv = str(real_work / "deliverables")
    sdir = tmp_path / "stage" / "scripts"
    sdir.mkdir(parents=True)
    # Allowed real scripts path literal
    (sdir / "good.py").write_text(f"import sys\nsys.path.insert(0, {str(real_work / 'scripts')!r})\n", encoding="utf-8")
    assert SP.audit_staged_scripts_no_real_write_paths(sdir, tmp_path / "stage", real_work)["passed"] is True
    # Forbidden real deliverables literal
    (sdir / "bad.py").write_text(f"DELIV = {rw_deliv!r}\n", encoding="utf-8")
    with pytest.raises(RuntimeError) as ei:
        SP.audit_staged_scripts_no_real_write_paths(sdir, tmp_path / "stage", real_work)
    assert "bad.py" in str(ei.value)
    # Forbidden bare real_work literal
    (sdir / "bad.py").write_text(f"WORK = {str(real_work)!r}\n", encoding="utf-8")
    with pytest.raises(RuntimeError):
        SP.audit_staged_scripts_no_real_write_paths(sdir, tmp_path / "stage", real_work)


def test_patch_shadow_script_removes_real_work_literal_on_real_s07():
    work = Path(r"E:\居民政治诉求分析AGENT\02_ACTIVE\phase10_2026_research")
    src = (work / "scripts" / "s07_charts.py").read_text(encoding="utf-8")
    patched = SP.patch_shadow_script(src, Path(r"E:\居民政治诉求分析AGENT\99_SCRATCH\toolchain_fix_lab\_dummy_stage"), work)
    assert str(work) + "'\n" not in patched
    tree = SP.ast.parse(patched)
    lits = [n.value for n in SP.ast.walk(tree) if isinstance(n, SP.ast.Constant) and isinstance(n.value, str)]
    assert str(work) not in lits


# ---------------------------------------------------------------------------
# A. Puller formal-day negative/positive tests (mock fetch_verified, zero SSH)
# ---------------------------------------------------------------------------

def _install_fake_fetch(monkeypatch, pobj: dict, missing=(), empty=()):
    pack_bytes = json.dumps(pobj, ensure_ascii=False).encode("utf-8")

    def fake_fetch(remote_path: str, local_path: Path):
        fn = remote_path.rsplit("/", 1)[-1]
        if fn == "p10_unified_frozen_pack.json":
            raw = pack_bytes
        else:
            if fn in missing:
                raise RuntimeError(f"simulated remote download failure for {fn}")
            if fn in empty:
                raw = b"day,cnt\n"
            else:
                raw = b"day,cnt\n2026-12-26,100\n"
        local_path.parent.mkdir(parents=True, exist_ok=True)
        local_path.write_bytes(raw)
        return {"remote": remote_path, "local": str(local_path), "sha256": PS.sha256_bytes(raw), "size_bytes": len(raw)}

    monkeypatch.setattr(PS, "fetch_verified", fake_fetch)
    monkeypatch.setattr(PS, "run_remote", lambda *a, **kw: (_ for _ in ()).throw(AssertionError("no SSH allowed in unit test")))


def test_pull_formal_missing_critical_ledger_no_pull_verified_ok(tmp_path, monkeypatch, capsys):
    _install_fake_fetch(monkeypatch, _valid_pack_dict(), missing=("daily_summary.csv",))
    out = tmp_path / "pull_missing_daily"
    rc = PS.main(["--out-dir", str(out), "--formal-day", "--min-pack-collected-after-utc", "2026-12-26T00:00:00Z"])
    cap = capsys.readouterr()
    assert rc == 1 and "PULL_VERIFIED_OK" not in cap.out and "PULL_FAILED" in cap.err
    assert not (out / "bundle_manifest.json").exists()

    # Empty header-only critical CSV also rejected
    _install_fake_fetch(monkeypatch, _valid_pack_dict(), empty=("ledger_snapshots_latest.csv",))
    with pytest.raises(RuntimeError):
        PS.pull_snapshot_inputs(tmp_path / "pull_empty_snap", formal_day=True, min_pack_collected_after_utc="2026-12-26T00:00:00Z")


def test_pull_formal_pack_release_mismatch_and_stale_cutoff_raise(tmp_path, monkeypatch):
    bad_rel = _valid_pack_dict()
    bad_rel["acc"]["release_dir"] = "/data/releases/WRONG_REL"
    _install_fake_fetch(monkeypatch, bad_rel)
    with pytest.raises(RuntimeError):
        PS.pull_snapshot_inputs(tmp_path / "p_rel", formal_day=True, min_pack_collected_after_utc="2026-12-26T00:00:00Z")

    _install_fake_fetch(monkeypatch, _valid_pack_dict())
    with pytest.raises(RuntimeError) as ei:
        PS.pull_snapshot_inputs(tmp_path / "p_stale", formal_day=True, min_pack_collected_after_utc="2026-12-27T00:00:00Z")
    assert "stale" in str(ei.value)

    # Formal-day without orchestrator or cutoff is refused
    with pytest.raises(ValueError):
        PS.pull_snapshot_inputs(tmp_path / "p_nocut", formal_day=True)


def test_pull_formal_positive_writes_and_verifies_bundle_manifest(tmp_path, monkeypatch, capsys):
    _install_fake_fetch(monkeypatch, _valid_pack_dict())
    out = tmp_path / "p_ok"
    rc = PS.main(["--out-dir", str(out), "--formal-day", "--min-pack-collected-after-utc", "2026-12-26T09:00:00Z"])
    cap = capsys.readouterr()
    assert rc == 0 and "PULL_VERIFIED_OK" in cap.out
    bpath = out / "bundle_manifest.json"
    spath = out / "bundle_manifest.json.sha256"
    assert bpath.is_file() and spath.is_file()
    assert spath.read_text().split()[0] == PS.sha256_file(bpath)
    bdoc = json.loads(bpath.read_text(encoding="utf-8"))
    assert bdoc["release_dir"] == REL and bdoc["collected_at_utc"] == "2026-12-26T10:00:00Z"
    assert bdoc["manifest_built_at_utc"] == "2026-12-26T09:59:50Z"
    for rel, ent in bdoc["files"].items():
        assert ent["sha256"] == PS.sha256_file(out / rel)
    # Staged pipeline formal precheck accepts this bundle (verifies bundle hash)
    work = tmp_path / "w"
    (work / "data_ref").mkdir(parents=True)
    (work / "deliverables").mkdir()
    pre = SP.validate_formal_staging_inputs(work, out / "p10_unified_frozen_pack.json", out / "ledger_exports")
    assert pre["bundle_manifest_verified"] is True and pre["pack_sidecar_verified"] is True


# ---------------------------------------------------------------------------
# D. Cross-format metric fact correspondence, tabular facts, PDF layout, charts
# ---------------------------------------------------------------------------

FACT = {"metric": "六维全齐城市数", "value": 106, "denominator": 289, "period": "2026", "data_version": "V10"}


def test_build_fact_rows_and_fact_correspondence_positive_and_negatives(tmp_path):
    rows = XQ.build_fact_rows_from_snapshot([FACT])
    assert rows[0]["metric"] == FACT["metric"] and "106" in rows[0]["value_variants"]

    pos_txt = "经核验，六维全齐城市数为106城，统计分母289城（2026年 V10 独立候选口径）。"
    r_pos = XQ.verify_facts_across_formats(tmp_path, [FACT], extra_texts={"SYNTH:pos": pos_txt})
    assert r_pos["all_pass"] is True
    assert r_pos["facts"][0]["present_with_metric_denominator_period_version"] is True

    # Bare 106 far away from metric label must FAIL
    far_txt = "六维全齐城市数见专题章节。" + ("此处为背景说明 filler 文字，与指标无直接邻近关系。" * 20) + "其他数字：106，分母289，2026，V10。"
    r_far = XQ.verify_facts_across_formats(tmp_path, [FACT], extra_texts={"SYNTH:far": far_txt})
    assert r_far["all_pass"] is False

    # Partial numbers 10,600 / 106,000 must NOT match value 106
    partial_txt = "六维全齐城市数相关行合计10,600条，抽样框106,000行，分母289城，2026年V10版本。"
    r_part = XQ.verify_facts_across_formats(tmp_path, [FACT], extra_texts={"SYNTH:partial": partial_txt})
    assert r_part["all_pass"] is False

    # Wrong denominator / wrong period / missing version all fail
    for bad_txt in (
        "六维全齐城市数为106城，分母288城，2026年V10",
        "六维全齐城市数为106城，分母289城，2025年V10",
        "六维全齐城市数为106城，分母289城，2026年V9",
    ):
        assert XQ.verify_facts_across_formats(tmp_path, [FACT], extra_texts={"SYNTH:b": bad_txt})["all_pass"] is False


def test_verify_facts_across_formats_reads_real_docx(tmp_path):
    import docx
    doc = docx.Document()
    doc.add_paragraph("六维全齐城市数为106城，分母289城，2026年V10候选口径核验通过。")
    doc.save(str(tmp_path / "测试报告.docx"))
    res = XQ.verify_facts_across_formats(tmp_path, [FACT])
    assert res["all_pass"] is True
    assert res["present_with_metric_denominator_period_version"]["DOCX:测试报告"]["六维全齐城市数"] is True


def test_verify_tabular_facts_xlsx_and_csv(tmp_path):
    import openpyxl
    wb = openpyxl.Workbook()
    ws = wb.active
    ws.title = "V10指标表"
    ws.append(["指标", "数值", "分母", "统计年份", "数据版本"])
    ws.append(["六维全齐城市数", 106, 289, 2026, "V10"])
    wb.save(str(tmp_path / "附表A.xlsx"))

    tspec = [{
        "sheet_or_csv_substr": "附表A", "metric_col_substr": "指标", "value_col_substr": "数值",
        "denominator_col_substr": "分母", "period_col_substr": "统计年份", "data_version_col_substr": "数据版本",
        "facts": [FACT],
    }]
    assert XQ.verify_tabular_facts(tmp_path, tspec)["all_pass"] is True

    # CSV under 数据附表_CSV
    cdir = tmp_path / "数据附表_CSV"
    cdir.mkdir()
    (cdir / "指标表.csv").write_text("指标,数值,分母,统计年份,数据版本\n六维全齐城市数,106,289,2026,V10\n", encoding="utf-8-sig")
    cspec = [{"sheet_or_csv_substr": "指标表.csv", "metric_col_substr": "指标", "value_col_substr": "数值",
              "denominator_col_substr": "分母", "facts": [FACT]}]
    assert XQ.verify_tabular_facts(tmp_path, cspec)["all_pass"] is True

    bad = [dict(tspec[0], facts=[dict(FACT, value=105)])]
    assert XQ.verify_tabular_facts(tmp_path, bad)["all_pass"] is False
    bad_den = [dict(tspec[0], facts=[dict(FACT, denominator=290)])]
    assert XQ.verify_tabular_facts(tmp_path, bad_den)["all_pass"] is False


def test_pdf_visual_layout_checks(tmp_path):
    import fitz
    p_norm = tmp_path / "normal.pdf"
    doc = fitz.open()
    body = ("居民诉求数据质量核验报告正文。六维全齐城市数为106城，统计分母289城。" * 8 + "\n") * 4
    for _ in range(2):
        pg = doc.new_page(width=595, height=842)
        pg.insert_textbox(fitz.Rect(50, 50, 540, 780), body, fontsize=11)
    doc.save(str(p_norm))
    doc.close()
    r_norm = XQ.check_pdf_visual_layout(p_norm)
    assert r_norm["all_pass"] is True, r_norm

    p_blank = tmp_path / "blank.pdf"
    d2 = fitz.open()
    d2.new_page()
    d2.save(str(p_blank))
    d2.close()
    r_blank = XQ.check_pdf_visual_layout(p_blank)
    assert r_blank["all_pass"] is False and r_blank["blank_pages"] == [1]

    p_over = tmp_path / "overflow.pdf"
    d3 = fitz.open()
    pg3 = d3.new_page(width=595, height=842)
    pg3.insert_text((50, 50), "Normal header text for overflow page verification.")
    pg3.insert_text((591, 120), "OVERFLOW_LINE_TEXT_EXTENDING_OUTSIDE_RIGHT_PAGE_BOUNDARY")
    d3.save(str(p_over))
    d3.close()
    r_over = XQ.check_pdf_visual_layout(p_over)
    assert r_over["all_pass"] is False and r_over["overflow_block_count"] >= 1 and 1 in r_over["overflow_pages"]


def test_verify_charts_fresh(tmp_path):
    cdir = tmp_path / "charts"
    cdir.mkdir()
    now = time.time()
    good = cdir / "fig01_ok.png"
    good.write_bytes(b"x" * (12 * 1024))
    os.utime(str(good), (now, now))
    assert XQ.verify_charts_fresh(cdir, now)["all_fresh"] is True

    stale = cdir / "fig02_stale.png"
    stale.write_bytes(b"y" * (12 * 1024))
    os.utime(str(stale), (now - 600, now - 600))
    r_stale = XQ.verify_charts_fresh(cdir, now, required_chart_files=["fig01_ok.png", "fig02_stale.png"])
    assert r_stale["all_fresh"] is False and r_stale["problems"][0]["file"] == "fig02_stale.png"
    assert XQ.verify_charts_fresh(cdir, now, required_chart_files=["missing.png"])["all_fresh"] is False

    tiny = cdir / "tiny.png"
    tiny.write_bytes(b"small")
    assert XQ.verify_charts_fresh(cdir, now, required_chart_files=["tiny.png"])["all_fresh"] is False
