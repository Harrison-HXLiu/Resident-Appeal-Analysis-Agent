# -*- coding: utf-8 -*-
"""Pull single-unified-snapshot pack and fresh ledger export CSVs from AutoDL for 12-30 staging build.

- Default mode is STRICTLY READ-ONLY on AutoDL (downloads existing pack + latest ledger CSVs via base64 + sha256 verify).
- With --run-orchestrator, first runs p10_run_frozen_snapshot_orchestrator.py on AutoDL (freezes a fresh release_dir and
  writes p10_unified_frozen_pack.json on AutoDL; never touches Tencent or local sealed deliverables) then downloads it.
- Local output directory must be NEW/empty (never overwrite sealed data_ref inputs).
"""
from __future__ import annotations

import argparse
import base64
import hashlib
import json
import sys
import time
from pathlib import Path

HERE = Path(__file__).resolve().parent
if str(HERE) not in sys.path:
    sys.path.insert(0, str(HERE))

from rads_ssh import run_remote  # noqa: E402

AUTO_UNIFIED = "/ssd/rads_phase91/online_crawl/p10_unified_frozen_pack.json"
LEDGER_DIR = "/ssd/rads_phase91/online_crawl/phase10_ledger_exports"
LEDGER_FILES = ("daily_summary.csv", "ledger_snapshots_latest.csv", "source_interval_contrib_intervals.csv", "healing_events_latest.csv")


def sha256_bytes(b: bytes) -> str:
    return hashlib.sha256(b).hexdigest()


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


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--out-dir", required=True)
    ap.add_argument("--run-orchestrator", action="store_true")
    args = ap.parse_args()
    out_dir = Path(args.out_dir).resolve()
    assert "deliverables" not in [p.lower() for p in out_dir.parts], "snapshot inputs must not be placed in deliverables"
    if out_dir.exists() and any(out_dir.iterdir()):
        raise ValueError(f"out-dir must be new or empty: {out_dir}")
    out_dir.mkdir(parents=True, exist_ok=True)

    orch_info = None
    if args.run_orchestrator:
        t0 = time.time()
        rc, out, err = run_remote("/root/autodl-tmp/rads/venv/bin/python -u /ssd/rads_phase91/deep_code/p10_run_frozen_snapshot_orchestrator.py", timeout=900)
        if rc != 0:
            raise RuntimeError(f"remote orchestrator failed rc={rc}: {err[-600:]}\n{out[-600:]}")
        orch_info = {"rc": rc, "elapsed_s": round(time.time() - t0, 1), "stdout_tail": out[-800:]}

    pack_p = out_dir / "p10_unified_frozen_pack.json"
    files = [fetch_verified(AUTO_UNIFIED, pack_p)]
    ldir = out_dir / "ledger_exports"
    for fn in LEDGER_FILES:
        try:
            files.append(fetch_verified(f"{LEDGER_DIR}/{fn}", ldir / fn))
        except Exception as e:
            print(f"ledger optional file skip {fn}: {type(e).__name__} {str(e)[:120]}")

    pk = json.loads(pack_p.read_text(encoding="utf-8"))
    summary = {
        "pulled_at_local_utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
        "orchestrator_run": orch_info,
        "files": files,
        "pack_collected_at_utc": (pk.get("pack") or {}).get("collected_at_utc") or pk.get("collected_at_utc"),
        "cross_consistency_checks_passed": pk.get("cross_consistency_checks_passed"),
        "pack_release_dir": pk.get("release_dir"),
        "online_pool_fresh": (pk.get("pack") or {}).get("online_pool_fresh"),
    }
    (out_dir / "pull_verification_summary.json").write_text(json.dumps(summary, ensure_ascii=False, indent=2), encoding="utf-8")
    print("PULL_VERIFIED_OK", json.dumps({"out_dir": str(out_dir), "n_files": len(files), "pack_cutoff": summary["pack_collected_at_utc"], "cross_ok": summary["cross_consistency_checks_passed"]}, ensure_ascii=False))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
