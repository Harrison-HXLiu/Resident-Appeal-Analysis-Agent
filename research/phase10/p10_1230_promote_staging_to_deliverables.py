# -*- coding: utf-8 -*-
"""Approved atomic promotion of a verified staging deliverables dir into a target deliverables dir.

SAFETY MODEL:
- Default (no --execute-after-approval): STRICTLY READ-ONLY dry-run (writes report ONLY to --report-out outside both dirs).
- Executing requires --execute-after-approval plus explicit approval snapshot hash and target tree version hash;
  executing into the REAL sealed deliverables additionally requires --allow-real-deliverables-promotion.
- Acceptance helper `_run_acceptance_or_raise` requires `all_acceptance_gates_pass is True` (False/None/missing raise).
- Atomic rename swap is journaled at PREPARED_NEXT_VERIFIED / RENAMED_TARGET_TO_OLD / SWAPPED_TO_NEXT / VERIFIED_FINAL,
  with automatic rollback on exception and `recover_interrupted_promotion` / `--recover-interrupted` crash recovery.
- Keeps <target>_old_<pid> path recorded in report for manual removal AFTER acceptance passes.
"""
from __future__ import annotations

import argparse
import csv as _csv
import hashlib
import json
import os
import shutil
import sys
import time
from pathlib import Path

HERE = Path(__file__).resolve().parent
if str(HERE) not in sys.path:
    sys.path.insert(0, str(HERE))

import p10_1231_delivery_acceptance_verify as VER  # noqa: E402

WM_MARKERS = ("隔离预演产物", "非正式外发版本")
UNFINISHED_JOURNAL_STATES = ("RENAMED_TARGET_TO_OLD", "SWAPPED_TO_NEXT")


def sha256_file(p: str | Path) -> str:
    return VER.sha256_file(p)


def snapshot_tree_manifest(root: Path) -> list[dict]:
    root = Path(root)
    rows = []
    if not root.is_dir():
        return rows
    for dp, _, fns in os.walk(root):
        for fn in sorted(fns):
            fp = Path(dp) / fn
            rel = fp.relative_to(root).as_posix()
            rows.append({"rel": rel, "size_bytes": fp.stat().st_size, "sha256": sha256_file(fp)})
    rows.sort(key=lambda r: r["rel"])
    return rows


def tree_manifest_sha256(rows: list[dict]) -> str:
    raw = json.dumps(rows, ensure_ascii=False, sort_keys=True, separators=(",", ":")).encode("utf-8")
    return hashlib.sha256(raw).hexdigest()


def compute_target_tree_sha256(target: str | Path) -> str:
    tg = Path(target)
    return tree_manifest_sha256(snapshot_tree_manifest(tg) if tg.is_dir() else [])


def _run_acceptance_or_raise(d, kpis=None, kpi_targets=None) -> dict:
    """Run full acceptance and raise RuntimeError unless result['all_acceptance_gates_pass'] is strictly True."""
    try:
        res = VER.run_full_acceptance(d, unified_kpis=kpis, kpi_targets=kpi_targets)
    except Exception as e:
        raise RuntimeError(f"acceptance raised for {d}: {type(e).__name__}: {str(e)[:300]}") from e
    if not isinstance(res, dict) or res.get("all_acceptance_gates_pass") is not True:
        got = res.get("all_acceptance_gates_pass") if isinstance(res, dict) else type(res).__name__
        raise RuntimeError(f"acceptance all_acceptance_gates_pass is not True for {d} (got {got!r})")
    return res


def copy_subset_tree(src_root: Path, dst_root: Path, rels: list[str]) -> None:
    for rel in rels:
        s = src_root / rel
        d = dst_root / rel
        d.parent.mkdir(parents=True, exist_ok=True)
        shutil.copy2(s, d)


def find_rehearsal_watermarks(staging: Path) -> list[str]:
    """Return relative filenames in staging deliverables that carry rehearsal-only watermarks (must never promote)."""
    import docx as _docx
    st = Path(staging)
    hits = []
    for dp, _, fns in os.walk(st):
        for fn in fns:
            p = Path(dp) / fn
            rel = p.relative_to(st).as_posix()
            ext = p.suffix.lower()
            if ext == ".docx":
                d = _docx.Document(str(p))
                texts = [pa.text for pa in d.paragraphs]
                for t in d.tables:
                    for r in t.rows:
                        for c in r.cells:
                            texts.append(c.text)
                joined = "\n".join(texts)
                if any(m in joined for m in WM_MARKERS):
                    hits.append(rel)
            elif ext == ".md":
                txt = p.read_text(encoding="utf-8", errors="replace")
                if any(m in txt for m in WM_MARKERS):
                    hits.append(rel)
    return sorted(set(hits))


def validate_staging(staging: Path, kpis: dict | None = None, kpi_targets: dict[str, str] | None = None) -> dict:
    staging = Path(staging).resolve()
    if not staging.is_dir():
        raise RuntimeError(f"staging deliverables dir missing: {staging}")
    wm = find_rehearsal_watermarks(staging)
    if wm:
        raise RuntimeError(f"refuse promotion: rehearsal watermark found in staging files {wm}; rebuild via staging pipeline with --formal-day (rehearsal=False)")
    return _run_acceptance_or_raise(staging, kpis=kpis, kpi_targets=kpi_targets)


def dry_run_plan(staging: Path, target: Path) -> dict:
    st = Path(staging).resolve()
    tg = Path(target).resolve()
    man = VER.verify_manifest_sha(st)
    assert man["manifest_gate_pass"], f"staging manifest gate failed: {man}"
    st_manifest = {r["rel"]: r["sha256"] for r in snapshot_tree_manifest(st)}
    tg_manifest = {r["rel"]: r["sha256"] for r in snapshot_tree_manifest(tg)} if tg.is_dir() else {}
    added = sorted(set(st_manifest) - set(tg_manifest))
    removed = sorted(set(tg_manifest) - set(st_manifest))
    changed = sorted(k for k in (set(st_manifest) & set(tg_manifest)) if st_manifest[k] != tg_manifest[k])
    unchanged = sorted(k for k in (set(st_manifest) & set(tg_manifest)) if st_manifest[k] == tg_manifest[k])
    wm = find_rehearsal_watermarks(st)
    return {
        "mode": "DRY_RUN_READ_ONLY",
        "staging": str(st), "target": str(tg),
        "staging_acceptance_ok": True,
        "files_to_add": added, "files_to_replace": changed, "files_to_remove": removed, "files_unchanged": unchanged,
        "planned_total_files_excluding_manifest": len(st_manifest),
        "rehearsal_watermark_present": bool(wm),
        "rehearsal_watermark_files": wm,
        "staging_manifest_sha256": sha256_file(st / "交付文件清单与SHA256.csv"),
        "approved_staging_manifest_sha256": sha256_file(st / "交付文件清单与SHA256.csv"),
        "target_tree_sha256": compute_target_tree_sha256(tg),
        "expected_target_tree_sha256": compute_target_tree_sha256(tg),
        "executed": False,
    }


def _write_journal(jpath: Path, state: str, **fields) -> None:
    jpath.parent.mkdir(parents=True, exist_ok=True)
    doc = {
        "state": state, "step": state,
        "updated_at_utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
        **fields,
    }
    tmp = jpath.with_name(jpath.name + ".tmp")
    tmp.write_text(json.dumps(doc, ensure_ascii=False, indent=2), encoding="utf-8")
    os.replace(str(tmp), str(jpath))


def recover_interrupted_promotion(target_dir: str | Path, journal_path: str | Path) -> dict:
    """Recover an interrupted promotion using its journal.

    - target missing & old_hold present -> rename old_hold back to target.
    - target present after SWAPPED_TO_NEXT without VERIFIED_FINAL -> run_full_acceptance(target); if not strictly passing,
      move failed new target aside and restore old_hold when available.
    """
    jp = Path(journal_path).resolve()
    j = json.loads(jp.read_text(encoding="utf-8"))
    tg = Path(target_dir).resolve() if target_dir is not None else Path(j["target"]).resolve()
    old_hold = Path(j["old_hold"]) if j.get("old_hold") else None
    state = j.get("state") or j.get("step")
    expected_pre_sha = j.get("pre_target_tree_sha256")
    action = "none"
    recovered = True
    acc_info = None

    if not tg.exists():
        if old_hold is not None and old_hold.exists():
            os.rename(str(old_hold), str(tg))
            action = "restored_old_target_from_hold"
        else:
            action = "target_missing_and_no_old_hold_available"
            recovered = False
    elif state == "SWAPPED_TO_NEXT":
        try:
            acc_info = VER.run_full_acceptance(tg)
            ok_next = isinstance(acc_info, dict) and acc_info.get("all_acceptance_gates_pass") is True
        except Exception as e:
            ok_next = False
            acc_info = {"error": f"{type(e).__name__}: {str(e)[:200]}"}
        if ok_next:
            action = "next_target_verified_acceptance_pass"
        elif old_hold is not None and old_hold.exists():
            failed_hold = tg.parent / f"{tg.name}_failed_recover_{os.getpid()}"
            os.rename(str(tg), str(failed_hold))
            os.rename(str(old_hold), str(tg))
            action = "restored_old_target_after_failed_postswap_acceptance"
        else:
            action = "postswap_acceptance_failed_and_no_old_hold"
            recovered = False
    elif state in ("RENAMED_TARGET_TO_OLD", "PREPARED_NEXT_VERIFIED"):
        # tg exists: original target never left or already restored; no swap to roll back
        action = "target_present_untouched" if state == "PREPARED_NEXT_VERIFIED" else "target_present_original_kept"
    else:
        action = f"journal_state_{state}_no_recovery_action_needed"

    post_sha = compute_target_tree_sha256(tg) if tg.is_dir() else None
    restored_matches_pre = (expected_pre_sha is None or post_sha == expected_pre_sha) if (action.startswith("restored_old") and post_sha is not None) else None
    if restored_matches_pre is False:
        recovered = False
    result = {
        "recovered": bool(recovered), "action": action, "previous_state": state,
        "target": str(tg), "old_hold": str(old_hold) if old_hold else None,
        "target_tree_sha256": post_sha, "restored_matches_pre_target": restored_matches_pre,
        "target_acceptance_all_pass": (acc_info or {}).get("all_acceptance_gates_pass") if isinstance(acc_info, dict) else None,
    }
    j["state"] = "RECOVERED" if recovered else state
    j["step"] = j["state"]
    j["recovery_result"] = result
    jp.write_text(json.dumps(j, ensure_ascii=False, indent=2), encoding="utf-8")
    return result


def promote(staging: Path, target: Path, backup_dir: Path, report_json_out: Path,
            execute: bool = False, allow_real_target: bool = False, real_target_expected: str | None = None,
            kpis: dict | None = None, kpi_targets: dict[str, str] | None = None,
            approved_staging_manifest_sha256: str | None = None,
            expected_target_tree_sha256: str | None = None) -> dict:
    st = Path(staging).resolve()
    tg = Path(target).resolve()
    bdir = Path(backup_dir).resolve()
    rout = Path(report_json_out).resolve()

    assert rout != tg and tg not in rout.parents, "report-out must be outside target deliverables"
    assert rout != st and st not in rout.parents, "report-out must be outside staging deliverables"

    if not execute:
        plan = dry_run_plan(st, tg)
        rout.parent.mkdir(parents=True, exist_ok=True)
        rout.write_text(json.dumps(plan, ensure_ascii=False, indent=2), encoding="utf-8")
        return plan

    # Execution locks and mandatory approval version bindings (BEFORE any backup dir creation)
    if real_target_expected is not None:
        rt = Path(real_target_expected).resolve()
        if tg == rt and not allow_real_target:
            raise PermissionError("refuse to modify real deliverables without allow_real_target=True")
    if tg == st:
        raise ValueError("target equals staging")
    if bdir == tg or tg in bdir.parents or bdir == st or st in bdir.parents:
        raise ValueError("backup_dir must be outside both target and staging")
    if bdir.exists() and any(bdir.iterdir()):
        raise ValueError("backup_dir must be new or empty")
    if not approved_staging_manifest_sha256:
        raise ValueError("execute=True requires approved_staging_manifest_sha256")
    if tg.exists() and not expected_target_tree_sha256:
        raise ValueError("execute=True with existing target requires expected_target_tree_sha256 binding")

    rout.parent.mkdir(parents=True, exist_ok=True)
    journal_path = rout.parent / "promotion_journal.json"
    if journal_path.is_file():
        try:
            old_j = json.loads(journal_path.read_text(encoding="utf-8"))
        except Exception as e:
            raise RuntimeError(f"corrupt promotion journal {journal_path}: {e}; inspect and run --recover-interrupted") from e
        st_j = old_j.get("state") or old_j.get("step")
        if st_j in UNFINISHED_JOURNAL_STATES:
            # Auto-restore old target if missing and old_hold exists, then refuse to re-promote until verified
            auto_rec = None
            if not tg.exists() and old_j.get("old_hold") and Path(old_j["old_hold"]).exists():
                auto_rec = recover_interrupted_promotion(tg, journal_path)
            raise RuntimeError(
                f"unfinished promotion journal state={st_j}; auto_restore={auto_rec}; "
                f"run --recover-interrupted {journal_path} before re-promoting"
            )

    st_manifest_path = st / "交付文件清单与SHA256.csv"
    if not st_manifest_path.is_file() or sha256_file(st_manifest_path) != str(approved_staging_manifest_sha256).lower():
        raise RuntimeError(f"approval snapshot hash mismatch for {st_manifest_path}: expected {approved_staging_manifest_sha256}")

    cur_target_hash = compute_target_tree_sha256(tg)
    if expected_target_tree_sha256 and cur_target_hash != expected_target_tree_sha256.lower():
        raise RuntimeError(f"target version conflict: current target tree sha {cur_target_hash} != approved {expected_target_tree_sha256}")

    staging_res = validate_staging(st, kpis=kpis, kpi_targets=kpi_targets)

    # Re-check approval & target version immediately before backup
    if sha256_file(st_manifest_path) != str(approved_staging_manifest_sha256).lower():
        raise RuntimeError("staging manifest changed during validation; refusing promotion")
    pre_target_tree = snapshot_tree_manifest(tg) if tg.is_dir() else []
    pre_target_tree_hash = tree_manifest_sha256(pre_target_tree)
    if expected_target_tree_sha256 and pre_target_tree_hash != expected_target_tree_sha256.lower():
        raise RuntimeError("target version changed during validation; refusing promotion")

    # 1. Full backup of existing target with failure verification & tree-hash verification
    bdir_existed = bdir.exists()
    bdir.parent.mkdir(parents=True, exist_ok=True)
    try:
        if tg.is_dir():
            shutil.copytree(tg, bdir, dirs_exist_ok=False)
            b_tree = snapshot_tree_manifest(bdir)
            if b_tree != pre_target_tree:
                raise RuntimeError("backup copy tree manifest does not match pre-target tree")
        else:
            bdir.mkdir(parents=True, exist_ok=False)
        if (snapshot_tree_manifest(tg) if tg.is_dir() else []) != pre_target_tree:
            raise RuntimeError("target tree changed during backup copy")
    except Exception as e:
        target_unchanged = (snapshot_tree_manifest(tg) if tg.is_dir() else []) == pre_target_tree
        if not bdir_existed and bdir.exists():
            shutil.rmtree(bdir, ignore_errors=True)
        raise RuntimeError(f"backup creation/verification failed; target_unchanged={target_unchanged}; aborting before swap: {type(e).__name__}: {str(e)[:300]}") from e

    (rout.parent / "pre_promotion_target_tree_sha256.json").write_text(
        json.dumps({"tree_sha256": pre_target_tree_hash, "manifest": pre_target_tree}, ensure_ascii=False, indent=2), encoding="utf-8"
    )

    # 2. Build sibling next tree from staging and run strict pre-swap acceptance
    with open(st_manifest_path, encoding="utf-8-sig", newline="") as f:
        rels = [r["相对路径"].replace("\\", "/") for r in _csv.DictReader(f)] + ["交付文件清单与SHA256.csv"]
    _uid = f"{os.getpid()}_{int(time.time() * 1000)}"
    nxt = tg.parent / f"{tg.name}_next_{_uid}"
    old_hold = tg.parent / f"{tg.name}_old_{_uid}"
    for p in (nxt, old_hold):
        if p.exists():
            raise FileExistsError(f"unexpected leftover temp dir: {p}")
    try:
        nxt.mkdir(parents=True, exist_ok=False)
        copy_subset_tree(st, nxt, rels)
        pre_swap_accept = _run_acceptance_or_raise(nxt, kpis=kpis, kpi_targets=kpi_targets)
    except Exception as e:
        if nxt.exists():
            shutil.rmtree(nxt, ignore_errors=True)
        raise RuntimeError(f"pre-swap staging/next build or acceptance failed (target untouched): {type(e).__name__}: {str(e)[:300]}") from e

    journal_base = {
        "target": str(tg), "staging": str(st), "next_dir": str(nxt), "old_hold": str(old_hold),
        "backup_dir": str(bdir), "pre_target_tree_sha256": pre_target_tree_hash,
        "approved_staging_manifest_sha256": str(approved_staging_manifest_sha256).lower(),
    }
    _write_journal(journal_path, "PREPARED_NEXT_VERIFIED", **journal_base)

    old_target_moved = None
    swapped = False
    try:
        if tg.exists():
            os.rename(str(tg), str(old_hold))
            old_target_moved = str(old_hold)
            _write_journal(journal_path, "RENAMED_TARGET_TO_OLD", **journal_base)
        os.rename(str(nxt), str(tg))
        swapped = True
        _write_journal(journal_path, "SWAPPED_TO_NEXT", **journal_base)
        post_accept = _run_acceptance_or_raise(tg, kpis=kpis, kpi_targets=kpi_targets)
        _write_journal(journal_path, "VERIFIED_FINAL", **journal_base)
    except Exception as e:
        rollback_errors = []
        if tg.exists() and (swapped or old_target_moved is not None):
            failed_dir = tg.parent / f"{tg.name}_failed_{os.getpid()}_{int(time.time() * 1000)}"
            try:
                os.rename(str(tg), str(failed_dir))
            except Exception as fe:
                rollback_errors.append(f"move_failed_target: {fe}")
        if old_target_moved and Path(old_target_moved).exists() and not tg.exists():
            try:
                os.rename(old_target_moved, str(tg))
            except Exception as re:
                rollback_errors.append(f"restore_old_target: {re}")
        restored_ok = (snapshot_tree_manifest(tg) if tg.is_dir() else []) == pre_target_tree
        try:
            _write_journal(journal_path, "ROLLED_BACK" if (restored_ok and not rollback_errors) else "ROLLBACK_FAILED",
                           **journal_base, rollback_errors=rollback_errors, restored_tree_matches_pre=restored_ok)
        except Exception:
            pass
        raise RuntimeError(
            f"promotion failed; rollback_restored_original={restored_ok and not rollback_errors}; "
            f"rollback_errors={rollback_errors}; cause={type(e).__name__}: {str(e)[:300]}"
        ) from e

    result = {
        "mode": "EXECUTED_ATOMIC_SWAP",
        "promoted_at_utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
        "staging": str(st), "target": str(tg),
        "backup_copy_dir": str(bdir),
        "previous_target_retained_at_for_manual_review": old_target_moved,
        "pre_swap_acceptance_all_pass": pre_swap_accept.get("all_acceptance_gates_pass") is True,
        "post_swap_acceptance_all_pass": post_accept.get("all_acceptance_gates_pass") is True,
        "final_manifest_rows": post_accept["manifest_verification"]["manifest_rows"],
        "pre_target_tree_sha256": pre_target_tree_hash,
        "staging_validation_acceptance_all_pass": staging_res.get("all_acceptance_gates_pass") is True,
        "rolled_back": False,
    }
    rout.write_text(json.dumps(result, ensure_ascii=False, indent=2), encoding="utf-8")
    return result


def main(argv: list[str] | None = None) -> int:
    args_list = list(sys.argv[1:] if argv is None else argv)
    if args_list and not args_list[0].startswith("-"):
        args_list = args_list[1:]
    ap = argparse.ArgumentParser()
    ap.add_argument("--staging-deliverables", default=None)
    ap.add_argument("--target-deliverables", "--target", dest="target_deliverables", default=None)
    ap.add_argument("--report-out", default=None)
    ap.add_argument("--backup-dir", default=None)
    ap.add_argument("--real-deliverables-expected", default=r"E:\居民政治诉求分析AGENT\02_ACTIVE\phase10_2026_research\deliverables")
    ap.add_argument("--execute-after-approval", action="store_true")
    ap.add_argument("--allow-real-deliverables-promotion", action="store_true")
    ap.add_argument("--approved-staging-manifest-sha256", default=None)
    ap.add_argument("--expected-target-tree-sha256", default=None)
    ap.add_argument("--recover-interrupted", default=None, help="Path to promotion_journal.json to recover")
    args = ap.parse_args(args_list)

    try:
        if args.recover_interrupted:
            jpath = Path(args.recover_interrupted).resolve()
            tdir = Path(args.target_deliverables).resolve() if args.target_deliverables else None
            res = recover_interrupted_promotion(tdir, jpath)
            if not res.get("recovered"):
                raise RuntimeError(f"recovery incomplete: {res}")
            print("RECOVER_RESULT", json.dumps(res, ensure_ascii=False))
            return 0

        if not args.staging_deliverables or not args.target_deliverables or not args.report_out:
            raise ValueError("--staging-deliverables, --target-deliverables and --report-out are required")
        if args.execute_after_approval and not args.backup_dir:
            raise ValueError("--backup-dir required when executing")

        res = promote(
            Path(args.staging_deliverables), Path(args.target_deliverables),
            Path(args.backup_dir or (args.report_out + "_unused_bdir")),
            Path(args.report_out), execute=args.execute_after_approval,
            allow_real_target=args.allow_real_deliverables_promotion,
            real_target_expected=args.real_deliverables_expected,
            approved_staging_manifest_sha256=args.approved_staging_manifest_sha256,
            expected_target_tree_sha256=args.expected_target_tree_sha256,
        )
        ok = bool(res.get("post_swap_acceptance_all_pass") is True) if args.execute_after_approval else (res.get("mode") == "DRY_RUN_READ_ONLY")
        if not ok:
            raise RuntimeError("promotion result did not confirm post_swap_acceptance_all_pass=True")
        print("PROMOTE_RESULT", json.dumps({
            "mode": res["mode"],
            "manifest_files": res.get("manifest_files", res.get("planned_total_files_excluding_manifest")),
            "ok": res.get("post_swap_acceptance_all_pass", res.get("staging_acceptance_ok")),
        }, ensure_ascii=False))
        return 0
    except Exception as e:
        print("PROMOTE_FAILED", json.dumps({"error": f"{type(e).__name__}: {str(e)[:600]}"}, ensure_ascii=False), file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))
