# -*- coding: utf-8 -*-
"""Pull single-unified-snapshot pack and fresh ledger export CSVs from AutoDL for 12-30 staging build.

- Default mode is STRICTLY READ-ONLY on AutoDL (downloads existing pack + latest ledger CSVs via base64 + sha256 verify).
- With --run-orchestrator, first runs p10_run_frozen_snapshot_orchestrator.py on AutoDL (freezes a fresh release_dir and
  writes p10_unified_frozen_pack.json on AutoDL; never touches Tencent or local sealed deliverables) then downloads it.
- With --formal-day, enforces fresh-cutoff/consistency/release binding, critical non-empty ledger CSVs, and writes a
  SHA256-verified local snapshot bundle manifest (bundle_manifest.json + .sha256 sidecar).
- Local output directory must be NEW/empty (never overwrite sealed data_ref inputs).
"""
from __future__ import annotations

import argparse
import base64
import csv
import hashlib
import json
import sys
import time
from datetime import datetime
from pathlib import Path

HERE = Path(__file__).resolve().parent
if str(HERE) not in sys.path:
    sys.path.insert(0, str(HERE))

from rads_ssh import run_remote  # noqa: E402

AUTO_UNIFIED = "/ssd/rads_phase91/online_crawl/p10_unified_frozen_pack.json"
LEDGER_DIR = "/ssd/rads_phase91/online_crawl/phase10_ledger_exports"
LEDGER_FILES = ("daily_summary.csv", "ledger_snapshots_latest.csv", "source_interval_contrib_intervals.csv", "healing_events_latest.csv")
CRITICAL_LEDGER_FILES = ("daily_summary.csv", "ledger_snapshots_latest.csv")


def sha256_bytes(b: bytes) -> str:
    return hashlib.sha256(b).hexdigest()


def sha256_file(p: str | Path) -> str:
    h = hashlib.sha256()
    with open(p, "rb") as f:
        for chunk in iter(lambda: f.read(4 * 1024 * 1024), b""):
            h.update(chunk)
    return h.hexdigest()


def cross_consistency_ok(val) -> bool:
    """True iff cross_consistency_checks_passed is bool True or a non-empty list of dicts all marked pass."""
    if val is True:
        return True
    if isinstance(val, list) and len(val) > 0 and all(isinstance(x, dict) for x in val):
        return all(bool(x.get("pass")) for x in val)
    return False


def _parse_utc(s: str) -> datetime:
    txt = str(s).strip()
    if txt.endswith("Z"):
        txt = txt[:-1] + "+00:00"
    dt = datetime.fromisoformat(txt)
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=None)
    return dt


def _not_older(actual: str, cutoff: str) -> bool:
    try:
        a = _parse_utc(actual)
        b = _parse_utc(cutoff)
        if (a.tzinfo is None) != (b.tzinfo is None):
            return str(actual) >= str(cutoff)
        return a >= b
    except Exception:
        return str(actual) >= str(cutoff)


def effective_release_dir(pk: dict) -> str | None:
    acc = pk.get("acc") if isinstance(pk.get("acc"), dict) else {}
    pack = pk.get("pack") if isinstance(pk.get("pack"), dict) else {}
    ml = pack.get("manifest_latest") if isinstance(pack.get("manifest_latest"), dict) else {}
    return pk.get("release_dir") or acc.get("release_dir") or ml.get("release_dir")


def csv_data_row_count(path: str | Path) -> int:
    """Validate CSV has a non-empty header row; return number of non-blank data rows."""
    p = Path(path)
    if not p.is_file() or p.stat().st_size == 0:
        raise RuntimeError(f"CSV missing or zero bytes: {p}")
    with open(p, encoding="utf-8-sig", newline="") as f:
        rdr = csv.reader(f)
        try:
            header = next(rdr)
        except StopIteration:
            raise RuntimeError(f"CSV has no header row: {p}")
        if not header or not any(str(h).strip() for h in header):
            raise RuntimeError(f"CSV header row empty: {p}")
        n = 0
        for row in rdr:
            if row and any(str(c).strip() for c in row):
                n += 1
    return n


def validate_pack_formal(pk: dict, min_pack_collected_after_utc: str | None = None,
                         min_pack_built_after_utc: str | None = None) -> dict:
    if not isinstance(pk, dict):
        raise RuntimeError("unified pack root must be a JSON object")
    acc = pk.get("acc")
    pack = pk.get("pack")
    if not isinstance(acc, dict) or not acc:
        raise RuntimeError("formal pack missing non-empty dict 'acc'")
    if not isinstance(pack, dict) or not pack:
        raise RuntimeError("formal pack missing non-empty dict 'pack'")
    rel = effective_release_dir(pk)
    if not rel:
        raise RuntimeError("formal pack missing non-empty release_dir")
    if pk.get("release_dir") is not None and pk["release_dir"] != rel:
        raise RuntimeError(f"pack release_dir mismatch: {pk.get('release_dir')} != {rel}")
    acc_rel = acc.get("release_dir")
    if not acc_rel or acc_rel != rel:
        raise RuntimeError(f"acc.release_dir mismatch: {acc_rel} != {rel}")
    ml_rel = (pack.get("manifest_latest") or {}).get("release_dir") if isinstance(pack.get("manifest_latest"), dict) else None
    if ml_rel is not None and ml_rel != rel:
        raise RuntimeError(f"pack.manifest_latest.release_dir mismatch: {ml_rel} != {rel}")
    fmu = pk.get("frozen_manifest_used")
    if not fmu:
        raise RuntimeError("formal pack missing non-empty frozen_manifest_used")
    if not cross_consistency_ok(pk.get("cross_consistency_checks_passed")):
        raise RuntimeError(f"cross_consistency_checks_passed not truthy/all-pass: {pk.get('cross_consistency_checks_passed')!r}")
    built_at = acc.get("manifest_built_at_utc")
    if not built_at:
        raise RuntimeError("formal pack missing acc.manifest_built_at_utc")
    collected = pack.get("collected_at_utc") or pk.get("collected_at_utc") or pk.get("frozen_created_at_utc")
    if not collected:
        raise RuntimeError("formal pack missing collected_at_utc")
    if min_pack_collected_after_utc and not _not_older(collected, min_pack_collected_after_utc):
        raise RuntimeError(f"stale pack collected_at_utc {collected} older than cutoff {min_pack_collected_after_utc}")
    if min_pack_built_after_utc and not _not_older(built_at, min_pack_built_after_utc):
        raise RuntimeError(f"stale acc manifest_built_at_utc {built_at} older than cutoff {min_pack_built_after_utc}")
    return {
        "release_dir": rel,
        "collected_at_utc": collected,
        "frozen_created_at_utc": pk.get("frozen_created_at_utc"),
        "manifest_built_at_utc": built_at,
    }


def write_bundle_manifest(out_dir: Path, downloaded_files: list[dict], meta: dict) -> dict:
    """Write bundle_manifest.json + .sha256 sidecar and verify sidecar immediately."""
    out_dir = Path(out_dir)
    entries = {}
    for f in downloaded_files:
        lp = Path(f["local"])
        rel = lp.relative_to(out_dir).as_posix()
        entries[rel] = {"sha256": sha256_file(lp), "size_bytes": lp.stat().st_size}
    doc = {
        "schema": "p10_snapshot_bundle_manifest/v1",
        "written_at_utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
        "release_dir": meta.get("release_dir"),
        "collected_at_utc": meta.get("collected_at_utc"),
        "frozen_created_at_utc": meta.get("frozen_created_at_utc"),
        "manifest_built_at_utc": meta.get("manifest_built_at_utc"),
        "files": entries,
    }
    bpath = out_dir / "bundle_manifest.json"
    raw = json.dumps(doc, ensure_ascii=False, indent=2, sort_keys=True).encode("utf-8")
    bpath.write_bytes(raw)
    bsha = sha256_bytes(raw)
    spath = out_dir / "bundle_manifest.json.sha256"
    spath.write_text(f"{bsha}  bundle_manifest.json\n", encoding="ascii")
    # Verify sidecar sha against on-disk manifest bytes
    side_token = spath.read_text(encoding="ascii").strip().split()[0].lower()
    actual_sha = sha256_file(bpath)
    if side_token != actual_sha:
        raise RuntimeError(f"bundle_manifest.json.sha256 verification failed: {side_token} != {actual_sha}")
    return doc


def fetch_verified(remote_path: str, local_path: Path) -> dict:
    rc1, out_sha, err = run_remote(f"sha256sum {remote_path}", timeout=60)
    if rc1 != 0:
        raise RuntimeError(f"remote sha256sum failed for {remote_path}: {err[:200]}")
    exp_sha = out_sha.strip().split()[0].lower()
    rc2, b64, err2 = run_remote(f"base64 -w0 {remote_path}", timeout=300)
    if rc2 != 0 or not b64.strip():
        raise RuntimeError(f"remote base64 failed for {remote_path}: {err2[:200]}")
    raw = base64.b64decode(b64.strip())
    got_sha = sha256_bytes(raw)
    assert got_sha == exp_sha, f"sha256 mismatch after download {remote_path}: {got_sha} != {exp_sha}"
    local_path.parent.mkdir(parents=True, exist_ok=True)
    local_path.write_bytes(raw)
    return {"remote": remote_path, "local": str(local_path), "sha256": got_sha, "size_bytes": len(raw)}


def pull_snapshot_inputs(out_dir: str | Path, run_orchestrator: bool = False, formal_day: bool = False,
                         min_pack_collected_after_utc: str | None = None,
                         min_pack_built_after_utc: str | None = None) -> dict:
    out_dir = Path(out_dir).resolve()
    assert "deliverables" not in [p.lower() for p in out_dir.parts], "snapshot inputs must not be placed in deliverables"
    if formal_day and not run_orchestrator and not min_pack_collected_after_utc:
        raise ValueError("formal-day requires run_orchestrator=True or an explicit min_pack_collected_after_utc freshness cutoff")
    if out_dir.exists() and any(out_dir.iterdir()):
        raise ValueError(f"out-dir must be new or empty: {out_dir}")
    out_dir.mkdir(parents=True, exist_ok=True)

    orch_info = None
    if run_orchestrator:
        t0 = time.time()
        rc, out, err = run_remote("/root/autodl-tmp/rads/venv/bin/python -u /ssd/rads_phase91/deep_code/p10_run_frozen_snapshot_orchestrator.py", timeout=2700)
        if rc != 0:
            raise RuntimeError(f"remote orchestrator failed rc={rc}: {err[-600:]}\n{out[-600:]}")
        orch_info = {"rc": rc, "elapsed_s": round(time.time() - t0, 1), "stdout_tail": out[-800:]}

    pack_p = out_dir / "p10_unified_frozen_pack.json"
    files = [fetch_verified(AUTO_UNIFIED, pack_p)]
    ldir = out_dir / "ledger_exports"
    skipped = {}
    for fn in LEDGER_FILES:
        try:
            files.append(fetch_verified(f"{LEDGER_DIR}/{fn}", ldir / fn))
        except Exception as e:
            skipped[fn] = f"{type(e).__name__}: {str(e)[:200]}"
            print(f"ledger optional file skip {fn}: {type(e).__name__} {str(e)[:120]}", file=sys.stderr)

    pk = json.loads(pack_p.read_text(encoding="utf-8"))
    formal_meta = None
    if formal_day:
        formal_meta = validate_pack_formal(pk, min_pack_collected_after_utc, min_pack_built_after_utc)
        for fn in CRITICAL_LEDGER_FILES:
            cp = ldir / fn
            if fn in skipped or not cp.is_file():
                raise RuntimeError(f"formal-day critical ledger CSV download failed or missing: {fn} ({skipped.get(fn, '')})")
            nrows = csv_data_row_count(cp)
            if nrows < 1:
                raise RuntimeError(f"formal-day critical ledger CSV has 0 data rows: {fn}")
        # Verify critical pack sha sidecar and write bundle manifest with sidecar verification
        pack_sha = sha256_file(pack_p)
        (out_dir / "p10_unified_frozen_pack.json.sha256").write_text(f"{pack_sha}  p10_unified_frozen_pack.json\n", encoding="ascii")
        write_bundle_manifest(out_dir, files, formal_meta)

    summary = {
        "pulled_at_local_utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
        "formal_day": bool(formal_day),
        "orchestrator_run": orch_info,
        "files": files,
        "ledger_skipped": skipped,
        "pack_collected_at_utc": (pk.get("pack") or {}).get("collected_at_utc") or pk.get("collected_at_utc"),
        "cross_consistency_checks_passed": pk.get("cross_consistency_checks_passed"),
        "pack_release_dir": effective_release_dir(pk) if isinstance(pk, dict) else None,
        "online_pool_fresh": (pk.get("pack") or {}).get("online_pool_fresh") if isinstance(pk, dict) else None,
        "bundle_manifest_sha256": sha256_file(out_dir / "bundle_manifest.json") if (out_dir / "bundle_manifest.json").is_file() else None,
    }
    (out_dir / "pull_verification_summary.json").write_text(json.dumps(summary, ensure_ascii=False, indent=2), encoding="utf-8")
    return summary


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--out-dir", required=True)
    ap.add_argument("--run-orchestrator", action="store_true")
    ap.add_argument("--formal-day", action="store_true")
    ap.add_argument("--min-pack-collected-after-utc", default=None,
                    help="Require pack collected_at_utc >= this UTC ISO timestamp in formal-day mode")
    ap.add_argument("--min-pack-built-after-utc", default=None,
                    help="Optionally require acc manifest_built_at_utc >= this UTC ISO timestamp")
    args_list = list(sys.argv[1:] if argv is None else argv)
    if args_list and not args_list[0].startswith("-"):
        args_list = args_list[1:]
    args = ap.parse_args(args_list)
    try:
        summary = pull_snapshot_inputs(
            args.out_dir, run_orchestrator=args.run_orchestrator, formal_day=args.formal_day,
            min_pack_collected_after_utc=args.min_pack_collected_after_utc,
            min_pack_built_after_utc=args.min_pack_built_after_utc,
        )
    except Exception as e:
        print("PULL_FAILED", json.dumps({"error": f"{type(e).__name__}: {str(e)[:500]}"}, ensure_ascii=False), file=sys.stderr)
        return 1
    print("PULL_VERIFIED_OK", json.dumps({
        "out_dir": str(Path(args.out_dir).resolve()), "n_files": len(summary["files"]),
        "pack_cutoff": summary["pack_collected_at_utc"], "cross_ok": summary["cross_consistency_checks_passed"],
        "formal_day": summary["formal_day"],
    }, ensure_ascii=False))
    return 0


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))
