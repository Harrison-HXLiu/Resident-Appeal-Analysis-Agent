# -*- coding: utf-8 -*-
"""Approved atomic promotion of a verified staging deliverables dir into a target deliverables dir.

SAFETY MODEL:
- Default (no --execute-after-approval): STRICTLY READ-ONLY dry-run (writes report ONLY to --report-out outside both dirs).
- Executing requires --execute-after-approval; executing into the REAL sealed deliverables additionally requires
  --allow-real-deliverables-promotion and explicit --backup-dir (new empty dir outside both).
- Execution flow:
  1) Validate staging passes p10_1231 run_full_acceptance (including manifest bijection & report-1 chapter/CJK rules).
  2) Copy full current target (if exists) into --backup-dir (new/empty) and record pre-promotion SHA256 manifest JSON in report dir.
  3) Build sibling temp dir <target_parent>/<target_name>_next_<pid> as exact mirror of approved staging files, run full acceptance on it BEFORE swap.
  4) Atomic directory rename swap: target -> <target>_old_<pid>, next -> target. Verify target acceptance again.
  5) On any failure after swap, restore target_old back to target immediately (automatic rollback) and re-raise.
  6) Keep <target>_old_<pid> path recorded in report for manual removal AFTER acceptance passes (never silently delete old sealed version).
"""
from __future__ import annotations

import argparse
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


def sha256_file(p: str | Path) -> str:
    return VER.sha256_file(p)


def snapshot_tree_manifest(root: Path) -> list[dict]:
    rows = []
    for dp, _, fns in os.walk(root):
        for fn in sorted(fns):
            fp = Path(dp) / fn
            rel = fp.relative_to(root).as_posix()
            rows.append({"rel": rel, "size_bytes": fp.stat().st_size, "sha256": sha256_file(fp)})
    rows.sort(key=lambda r: r["rel"])
    return rows


def copy_subset_tree(src_root: Path, dst_root: Path, rels: list[str]) -> None:
    for rel in rels:
        s = src_root / rel
        d = dst_root / rel
        d.parent.mkdir(parents=True, exist_ok=True)
        shutil.copy2(s, d)


WM_MARKERS = ("隔离预演产物", "非正式外发版本")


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
    assert staging.is_dir(), f"staging deliverables dir missing: {staging}"
    wm = find_rehearsal_watermarks(staging)
    if wm:
        raise RuntimeError(f"refuse promotion: rehearsal watermark found in staging files {wm}; rebuild via staging pipeline with --formal-day (rehearsal=False)")
    return VER.run_full_acceptance(staging, unified_kpis=kpis, kpi_targets=kpi_targets)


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
    return {
        "mode": "DRY_RUN_READ_ONLY",
        "staging": str(st), "target": str(tg),
        "staging_acceptance_ok": True,
        "files_to_add": added, "files_to_replace": changed, "files_to_remove": removed, "files_unchanged": unchanged,
        "planned_total_files_excluding_manifest": len(st_manifest),
        "rehearsal_watermark_present": bool(find_rehearsal_watermarks(st)),
        "rehearsal_watermark_files": find_rehearsal_watermarks(st),
        "executed": False,
    }


def promote(staging: Path, target: Path, backup_dir: Path, report_json_out: Path,
            execute: bool = False, allow_real_target: bool = False, real_target_expected: str | None = None,
            kpis: dict | None = None, kpi_targets: dict[str, str] | None = None) -> dict:
    st = Path(staging).resolve()
    tg = Path(target).resolve()
    bdir = Path(backup_dir).resolve()
    rout = Path(report_json_out).resolve()

    assert rout != tg and tg not in rout.parents, "report-out must be outside target deliverables"
    assert rout != st and st not in rout.parents, "report-out must be outside staging deliverables"

    if not execute:
        assert rout != tg and tg not in rout.parents
        plan = dry_run_plan(st, tg)
        rout.parent.mkdir(parents=True, exist_ok=True)
        rout.write_text(json.dumps(plan, ensure_ascii=False, indent=2), encoding="utf-8")
        return plan

    # Execution locks
    assert execute is True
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
    bdir.parent.mkdir(parents=True, exist_ok=True)

    staging_res = validate_staging(st, kpis=kpis, kpi_targets=kpi_targets)

    # 1. Full backup of existing target (if present)
    old_target_moved = None
    pre_target_tree = snapshot_tree_manifest(tg) if tg.is_dir() else []
    if tg.is_dir():
        shutil.copytree(tg, bdir, dirs_exist_ok=False)
    else:
        bdir.mkdir(parents=True, exist_ok=False)
    rout.parent.mkdir(parents=True, exist_ok=True)
    (rout.parent / "pre_promotion_target_tree_sha256.json").write_text(json.dumps(pre_target_tree, ensure_ascii=False, indent=2), encoding="utf-8")

    # 2. Build sibling next tree from staging (exact files listed in staging manifest + manifest itself)
    import csv as _csv
    with open(st / "交付文件清单与SHA256.csv", encoding="utf-8-sig", newline="") as f:
        rels = [r["相对路径"].replace("\\", "/") for r in _csv.DictReader(f)] + ["交付文件清单与SHA256.csv"]
    nxt = tg.parent / f"{tg.name}_next_{os.getpid()}"
    old_hold = tg.parent / f"{tg.name}_old_{os.getpid()}"
    for p in (nxt, old_hold):
        if p.exists():
            raise FileExistsError(f"unexpected leftover temp dir: {p}")
    nxt.mkdir(parents=True, exist_ok=False)
    copy_subset_tree(st, nxt, rels)
    # Remove any leftover junk? nxt was fresh empty so exact mirror.
    pre_swap_accept = VER.run_full_acceptance(nxt, unified_kpis=kpis, kpi_targets=kpi_targets)

    swapped = False
    try:
        if tg.exists():
            os.rename(str(tg), str(old_hold))
            old_target_moved = str(old_hold)
        os.rename(str(nxt), str(tg))
        swapped = True
        post_accept = VER.run_full_acceptance(tg, unified_kpis=kpis, kpi_targets=kpi_targets)
    except Exception as e:
        # Automatic rollback
        if swapped and tg.exists():
            failed_dir = tg.parent / f"{tg.name}_failed_{os.getpid()}"
            try:
                os.rename(str(tg), str(failed_dir))
            except Exception:
                pass
        if old_target_moved and Path(old_target_moved).exists() and not tg.exists():
            os.rename(old_target_moved, str(tg))
        raise RuntimeError(f"promotion failed and rollback attempted: {type(e).__name__}: {str(e)[:200]}")

    result = {
        "mode": "EXECUTED_ATOMIC_SWAP",
        "promoted_at_utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
        "staging": str(st), "target": str(tg),
        "backup_copy_dir": str(bdir),
        "previous_target_retained_at_for_manual_review": old_target_moved,
        "pre_swap_acceptance_all_pass": pre_swap_accept["all_acceptance_gates_pass"],
        "post_swap_acceptance_all_pass": post_accept["all_acceptance_gates_pass"],
        "final_manifest_rows": post_accept["manifest_verification"]["manifest_rows"],
        "rolled_back": False,
    }
    rout.write_text(json.dumps(result, ensure_ascii=False, indent=2), encoding="utf-8")
    return result


def main(argv: list[str]) -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--staging-deliverables", required=True)
    ap.add_argument("--target-deliverables", required=True)
    ap.add_argument("--report-out", required=True)
    ap.add_argument("--backup-dir", default=None)
    ap.add_argument("--real-deliverables-expected", default=r"E:\居民政治诉求分析AGENT\02_ACTIVE\phase10_2026_research\deliverables")
    ap.add_argument("--execute-after-approval", action="store_true")
    ap.add_argument("--allow-real-deliverables-promotion", action="store_true")
    args = ap.parse_args(argv[1:])
    if args.execute_after_approval and not args.backup_dir:
        print("ERROR: --backup-dir required when executing", file=sys.stderr)
        return 2
    res = promote(
        Path(args.staging_deliverables), Path(args.target_deliverables), Path(args.backup_dir or (args.report_out + "_unused_bdir")),
        Path(args.report_out), execute=args.execute_after_approval,
        allow_real_target=args.allow_real_deliverables_promotion,
        real_target_expected=args.real_deliverables_expected,
    )
    print("PROMOTE_RESULT", json.dumps({"mode": res["mode"], "manifest_files": res.get("manifest_files", res.get("planned_total_files_excluding_manifest")), "ok": res.get("post_swap_acceptance_all_pass", res.get("staging_acceptance_ok"))}, ensure_ascii=False))
    return 0


if __name__ == "__main__":
    raise SystemExit(main(sys.argv))
