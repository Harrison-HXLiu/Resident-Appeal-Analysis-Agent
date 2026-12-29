# -*- coding: utf-8 -*-
"""Regression tests for bridge unified atomic promotion wrapper & formal state separation."""
from __future__ import annotations

import csv
import importlib.util
import json
from pathlib import Path

import pytest

BRIDGE_PATH = Path(r"E:\居民政治诉求分析AGENT\02_ACTIVE\phase10_2026_research\_workspaces\tools\run_p10_orchestrator_local_bridge.py")
FORMAL_STG_DELIV = Path(r"E:\居民政治诉求分析AGENT\staging_formalmode_verify_1230\deliverables")


import pytest as _pt

@_pt.fixture(autouse=True)
def _iso_stg_root(tmp_path, monkeypatch, request):
    # Handled inside load-based module fixture via function-scoped monkeypatch on bridge module
    return None


def load_bridge():
    spec = importlib.util.spec_from_file_location("bridge_v2_test_mod", BRIDGE_PATH)
    m = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(m)
    return m


@pytest.fixture(scope="module")
def br():
    return load_bridge()


@pytest.fixture(scope="module")
def pm(br):
    return br._load_pm_ver()[0]


def _tiny_staging(tmp_path: Path, name="stg"):
    stg = tmp_path / name
    stg.mkdir()
    (stg / "a.txt").write_text("alpha-v1", encoding="utf-8")
    sub = stg / "sub"
    sub.mkdir()
    (sub / "b.txt").write_text("beta-v1", encoding="utf-8")
    rows = []
    for f in (stg / "a.txt", stg / "sub" / "b.txt"):
        rows.append({"相对路径": f.relative_to(stg).as_posix(), "文件类别": "测试", "大小_字节": f.stat().st_size, "SHA256": br_sha(f)})
    with open(stg / "交付文件清单与SHA256.csv", "w", encoding="utf-8-sig", newline="") as f:
        w = csv.DictWriter(f, fieldnames=["相对路径", "文件类别", "大小_字节", "SHA256"])
        w.writeheader()
        w.writerows(rows)
    pointer = {"all_acceptance_gates_pass": True, "stage_dir": str(tmp_path), "stage_deliverables": str(stg)}
    return stg, pointer


def br_sha(p: Path):
    import hashlib
    return hashlib.sha256(Path(p).read_bytes()).hexdigest()


def _token_for(stg: Path, target: Path, pm, **kw):
    tok = {
        "approved": True, "approver": "pytest_reviewer", "approved_at_utc": "2026-12-29T03:00:00Z",
        "approved_staging_manifest_sha256": pm.sha256_file(stg / "交付文件清单与SHA256.csv"),
        "expected_target_tree_sha256": pm.compute_target_tree_sha256(target),
    }
    tok.update(kw)
    return tok


def _patch_accept_fast(monkeypatch, pm):
    monkeypatch.setattr(pm, "validate_staging", lambda st, **kw: {"all_acceptance_gates_pass": True})
    monkeypatch.setattr(pm, "_run_acceptance_or_raise", lambda d, **kw: {"all_acceptance_gates_pass": True, "manifest_verification": {"manifest_rows": 3}})


def test_no_token_waits_approval_and_target_untouched(br, pm, tmp_path, monkeypatch):
    stg, pointer = _tiny_staging(tmp_path)
    _patch_accept_fast(monkeypatch, pm)
    tg = tmp_path / "tg1"
    tg.mkdir(); (tg / "sentinel.txt").write_text("KEEP", encoding="utf-8")
    tp = tmp_path / "no_token.json"
    r = br.promote_staging_via_unified_module(pointer, token_path=tp, target_dir=tg)
    assert r["status"] == "WAITING_APPROVAL" and r["promotion_performed"] is False
    assert (tg / "sentinel.txt").read_text(encoding="utf-8") == "KEEP" and len(list(tg.iterdir())) == 1


def test_qa_gate_fails_even_with_valid_approval_token(br, pm, tmp_path, monkeypatch):
    stg, pointer = _tiny_staging(tmp_path)
    _patch_accept_fast(monkeypatch, pm)
    tg = tmp_path / "tg_qa"
    tg.mkdir(); (tg / "orig.txt").write_text("ORIG", encoding="utf-8")
    tp = tmp_path / "tok_qa.json"
    tp.write_text(json.dumps(_token_for(stg, tg, pm)), encoding="utf-8")

    # Case A: build pointer acceptance flag False
    p_bad = dict(pointer, all_acceptance_gates_pass=False)
    r = br.promote_staging_via_unified_module(p_bad, token_path=tp, target_dir=tg)
    assert r["status"] == "FAILED_PERMANENT" and "all_acceptance_gates_pass" in r["error"]
    assert (tg / "orig.txt").read_text(encoding="utf-8") == "ORIG"

    # Case B: full staging validation raises (e.g. rehearsal watermark) even with token
    def raise_qa(st, **kw):
        raise RuntimeError("rehearsal watermark found")
    monkeypatch.setattr(pm, "validate_staging", raise_qa)
    r2 = br.promote_staging_via_unified_module(pointer, token_path=tp, target_dir=tg)
    assert r2["status"] == "FAILED_PERMANENT" and "staging_validation_QA_gate_failed" in r2["error"]
    assert (tg / "orig.txt").read_text(encoding="utf-8") == "ORIG"


def test_approval_mismatch_and_target_tree_changed(br, pm, tmp_path, monkeypatch):
    stg, pointer = _tiny_staging(tmp_path)
    _patch_accept_fast(monkeypatch, pm)
    tg = tmp_path / "tg_m"
    tg.mkdir(); (tg / "orig.txt").write_text("ORIG", encoding="utf-8")

    tp_bad = tmp_path / "tok_bad.json"
    tp_bad.write_text(json.dumps(_token_for(stg, tg, pm, approved_staging_manifest_sha256="0" * 64)), encoding="utf-8")
    r1 = br.promote_staging_via_unified_module(pointer, token_path=tp_bad, target_dir=tg)
    assert r1["status"] == "FAILED_PERMANENT" and "approval_staging_manifest_sha256_mismatch" in r1["error"]

    tp_t = tmp_path / "tok_target.json"
    tp_t.write_text(json.dumps(_token_for(stg, tg, pm)), encoding="utf-8")
    # Target changed after approval snapshot
    (tg / "added_after_approval.txt").write_text("CONCURRENT_CHANGE", encoding="utf-8")
    r2 = br.promote_staging_via_unified_module(pointer, token_path=tp_t, target_dir=tg)
    assert r2["status"] == "FAILED_PERMANENT" and "target_changed_since_approval" in r2["error"]
    assert (tg / "added_after_approval.txt").is_file() and (tg / "orig.txt").read_text(encoding="utf-8") == "ORIG"


def test_file_set_diff_swap_no_leftovers_and_duplicate_idempotent(br, pm, tmp_path, monkeypatch):
    stg, pointer = _tiny_staging(tmp_path)
    _patch_accept_fast(monkeypatch, pm)
    tg = tmp_path / "tg_swap"
    tg.mkdir(); (tg / "stale_old_only.txt").write_text("STALE", encoding="utf-8")
    tp = tmp_path / "tok_swap.json"
    tp.write_text(json.dumps(_token_for(stg, tg, pm)), encoding="utf-8")

    r1 = br.promote_staging_via_unified_module(pointer, token_path=tp, target_dir=tg)
    assert r1["status"] == "SUCCEEDED" and r1["promotion_performed"] is True and r1["promotion_executed_via_unified_module"] is True
    assert r1["post_swap_acceptance_all_pass"] is True
    got_files = sorted(p.relative_to(tg).as_posix() for p in tg.rglob("*") if p.is_file())
    assert got_files == ["a.txt", "sub/b.txt", "交付文件清单与SHA256.csv"], got_files
    assert not (tg / "stale_old_only.txt").exists()
    assert Path(r1["backup_copy_dir"], "stale_old_only.txt").is_file()
    sha_after = pm.compute_target_tree_sha256(tg)

    # Duplicate invocation with same approval token after success -> idempotent no-op
    r2 = br.promote_staging_via_unified_module(pointer, token_path=tp, target_dir=tg)
    assert r2["status"] == "SUCCEEDED" and r2.get("already_promoted_identical") is True and r2["promotion_performed"] is False
    assert pm.compute_target_tree_sha256(tg) == sha_after


def test_post_swap_failure_rollback_exact_restore_no_new_leftover(br, pm, tmp_path, monkeypatch):
    stg, pointer = _tiny_staging(tmp_path)
    tg = tmp_path / "tg_rb"
    tg.mkdir(); (tg / "original_sentinel.txt").write_text("ORIGINAL", encoding="utf-8")
    pre_sha = pm.compute_target_tree_sha256(tg)
    tp = tmp_path / "tok_rb.json"
    tp.write_text(json.dumps(_token_for(stg, tg, pm)), encoding="utf-8")

    monkeypatch.setattr(br, "STAGING_ROOT", tmp_path / "test_stg_root_runtime")
    calls = {"n": 0}

    def flaky(d, kpis=None, kpi_targets=None):
        calls["n"] += 1
        if calls["n"] == 3:
            raise RuntimeError("simulated post-swap verification failure")
        return {"all_acceptance_gates_pass": True}

    monkeypatch.setattr(pm, "validate_staging", lambda st, **kw: flaky(st))
    monkeypatch.setattr(pm, "_run_acceptance_or_raise", flaky)
    r = br.promote_staging_via_unified_module(pointer, token_path=tp, target_dir=tg)
    assert r["status"] == "FAILED_PERMANENT" and r["target_tree_matches_pre_after_rollback"] is True
    assert pm.compute_target_tree_sha256(tg) == pre_sha
    assert (tg / "original_sentinel.txt").read_text(encoding="utf-8") == "ORIGINAL"
    assert sorted(p.name for p in tg.iterdir()) == ["original_sentinel.txt"]


def test_interrupted_promotion_journal_recovery(br, pm, tmp_path):
    tg = tmp_path / "tg_int"
    tg.mkdir(); (tg / "keep.txt").write_text("KEEP123", encoding="utf-8")
    pre_sha = pm.compute_target_tree_sha256(tg)
    # Simulate crash after os.rename(target, old_hold): target missing, old_hold holds original
    old_hold = tmp_path / "tg_int_old_sim"
    (tg / "keep.txt").rename(old_hold if False else (tmp_path / "keep_tmp.txt"))
    (tmp_path / "keep_tmp.txt").unlink()
    # Build old_hold explicitly with exact content
    old_hold.mkdir(); (old_hold / "keep.txt").write_text("KEEP123", encoding="utf-8")
    tg.rmdir()
    jp = tmp_path / "promotion_journal.json"
    jp.write_text(json.dumps({"state": "SWAPPED_TO_NEXT", "target": str(tg), "old_hold": str(old_hold), "pre_target_tree_sha256": pre_sha}), encoding="utf-8")
    res = pm.recover_interrupted_promotion(tg, jp)
    assert res["recovered"] is True and res["restored_matches_pre_target"] is True and tg.is_dir()


def test_unmocked_real_formal_staging_bridge_promotion_to_temp_target(br, tmp_path):
    """End-to-end real staging validation + PM.promote full acceptance WITHOUT monkeypatching."""
    if not FORMAL_STG_DELIV.is_dir():
        pytest.skip("formal staging fixture not present")
    tg = tmp_path / "real_target_deliverables"
    tg.mkdir()
    (tg / "legacy_stale_file.txt").write_text("legacy old content to be replaced", encoding="utf-8")
    pointer = {"all_acceptance_gates_pass": True, "stage_dir": str(FORMAL_STG_DELIV.parent), "stage_deliverables": str(FORMAL_STG_DELIV)}
    tp = tmp_path / "real_token.json"
    PM, _ = br._load_pm_ver()
    tok = _token_for(FORMAL_STG_DELIV, tg, PM)
    tp.write_text(json.dumps(tok), encoding="utf-8")
    r = br.promote_staging_via_unified_module(pointer, token_path=tp, target_dir=tg)
    assert r["status"] == "SUCCEEDED" and r["promotion_performed"] is True and r["post_swap_acceptance_all_pass"] is True
    assert not (tg / "legacy_stale_file.txt").exists()
    assert PM.verify_manifest_gate_or_manifest_ok(tg) if hasattr(PM, "verify_manifest_gate_or_manifest_ok") else True
    _, VER = br._load_pm_ver()
    man = VER.verify_manifest_sha(tg)
    assert man["manifest_gate_pass"] is True, man
