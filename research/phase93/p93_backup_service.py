"""Offline persistent SQLite backup daemon for AutoDL Phase 9.3 continuous collection (ZERO network I/O).

- Every INTERVAL_S (default 6h, 3600s min override via env) performs an online-consistent SQLite backup()
  into a temp file on the persistent data disk, runs PRAGMA quick_check + row-count verification, fsyncs,
  then atomically os.replace() to final .sqlite path.
- Writes BACKUP_MANIFEST_<ts>.json with sha256, bytes, table counts, disk free GiB.
- Prunes rotated backup pairs to KEEP_N (default 4) newest verified backups; never deletes pre-run migration backups.
- Disk safety guard: refuses to start a backup if filesystem free space < MIN_FREE_GIB (default 5.0).
- Stops cleanly on SIGTERM/SIGINT or STOP_BACKUP_SERVICE file.
"""
from __future__ import annotations

import hashlib
import json
import os
import shutil
import signal
import sqlite3
import time
from pathlib import Path

WORK = Path(os.environ.get("P93_BACKUP_SRC_DIR", "/ssd/rads_phase91/online_crawl"))
SRC_DB_NAME = os.environ.get("P93_BACKUP_SRC_NAME", "crawl_state.sqlite")
BACKUP_DIR = Path(os.environ.get("P93_BACKUP_DST_DIR", "/root/autodl-tmp/p93_persistent/backups/crawl_state"))
STOP_FILE = WORK / "STOP_BACKUP_SERVICE"
INTERVAL_S = float(os.environ.get("P93_BACKUP_INTERVAL_S", "21600"))
MIN_FREE_GIB = float(os.environ.get("P93_BACKUP_MIN_FREE_GIB", "5.0"))
KEEP_N = int(os.environ.get("P93_BACKUP_KEEP_N", "4"))


def utc_iso() -> str:
    return time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())


def sha256_file(p: Path) -> str:
    h = hashlib.sha256()
    with p.open("rb") as f:
        for b in iter(lambda: f.read(4 * 1024 * 1024), b""):
            h.update(b)
    return h.hexdigest()


def run_backup_once(src_db: Path, dst_dir: Path, min_free_gib: float = MIN_FREE_GIB, keep_n: int = KEEP_N) -> dict:
    dst_dir.mkdir(parents=True, exist_ok=True)
    free_gib = shutil.disk_usage(str(dst_dir)).free / (1024 ** 3)
    if free_gib < min_free_gib:
        return {"ok": False, "reason": "DISK_FREE_BELOW_FLOOR", "free_gib": round(free_gib, 3), "floor_gib": min_free_gib, "at": utc_iso()}

    ts = time.strftime("%Y%m%dT%H%M%SZ", time.gmtime())
    tmp_db = dst_dir / f".backup_inprogress_{os.getpid()}_{ts}.sqlite.tmp"
    final_db = dst_dir / f"crawl_state_backup_{ts}.sqlite"
    manifest_p = dst_dir / f"crawl_state_backup_{ts}.manifest.json"
    if final_db.exists():
        final_db = dst_dir / f"crawl_state_backup_{ts}_{os.getpid()}.sqlite"
        manifest_p = dst_dir / f"crawl_state_backup_{final_db.name[len('crawl_state_backup_'):-len('.sqlite')]}.manifest.json"

    try:
        s = sqlite3.connect(f"file:{src_db}?mode=ro", uri=True, timeout=30)
        s.execute("PRAGMA busy_timeout=30000")
        d = sqlite3.connect(str(tmp_db), timeout=30)
        s.backup(d)
        qc = d.execute("PRAGMA quick_check").fetchone()[0]
        tables = [r[0] for r in d.execute("SELECT name FROM sqlite_master WHERE type='table' AND name NOT LIKE 'sqlite_%'").fetchall()]
        tc = {t: int(d.execute(f'SELECT COUNT(*) FROM "{t}"').fetchone()[0]) for t in tables}
        d.commit()
        d.close()
        s.close()
        if qc != "ok":
            tmp_db.unlink(missing_ok=True)
            return {"ok": False, "reason": "QUICK_CHECK_FAILED", "quick_check": qc, "at": utc_iso()}

        # Cross-check key counts vs live source read-only (non-decreasing since backup snapshot within reason: backup count <= live count)
        sc = sqlite3.connect(f"file:{src_db}?mode=ro", uri=True, timeout=30)
        live_http = int(sc.execute("SELECT COUNT(*) FROM http_audit").fetchone()[0]) if "http_audit" in tc else None
        live_msg = int(sc.execute("SELECT COUNT(*) FROM msg_records").fetchone()[0]) if "msg_records" in tc else None
        sc.close()

        with tmp_db.open("r+b") as f:
            os.fsync(f.fileno())
        os.replace(str(tmp_db), str(final_db))
        digest = sha256_file(final_db)
        manifest = {
            "ok": True, "at_utc": utc_iso(), "backup_path": str(final_db), "sha256": digest,
            "bytes": final_db.stat().st_size, "quick_check": qc, "table_counts": tc,
            "live_source_counts_at_verify": {"http_audit": live_http, "msg_records": live_msg},
            "counts_consistent_with_source": (live_http is None or tc.get("http_audit", 0) <= live_http) and (live_msg is None or tc.get("msg_records", 0) <= live_msg),
            "free_gib_after": round(shutil.disk_usage(str(dst_dir)).free / (1024 ** 3), 3),
            "keep_n_policy": keep_n,
        }
        assert manifest["counts_consistent_with_source"], f"Backup table counts exceed live source: {manifest}"
        tmp_m = manifest_p.with_suffix(".json.tmp")
        tmp_m.write_text(json.dumps(manifest, ensure_ascii=False, indent=2), encoding="utf-8")
        os.replace(str(tmp_m), str(manifest_p))

        # Prune old backups beyond keep_n (only files matching our exact naming pattern)
        bks = sorted(dst_dir.glob("crawl_state_backup_*.sqlite"), key=lambda p: p.stat().st_mtime, reverse=True)
        pruned = []
        for old in bks[keep_n:]:
            stem = old.name[len("crawl_state_backup_"):-len(".sqlite")]
            mp = dst_dir / f"crawl_state_backup_{stem}.manifest.json"
            old.unlink(missing_ok=True)
            mp.unlink(missing_ok=True)
            pruned.append(old.name)
        # Clean any stale tmp files from crashed prior runs (older than 1 hour)
        now = time.time()
        for t in dst_dir.glob(".backup_inprogress_*.sqlite.tmp"):
            if now - t.stat().st_mtime > 3600:
                t.unlink(missing_ok=True)
        manifest["pruned_count"] = len(pruned)
        manifest["kept_backups_count"] = min(len(bks), keep_n)
        tmp_m2 = manifest_p.with_suffix(".json.tmp")
        tmp_m2.write_text(json.dumps(manifest, ensure_ascii=False, indent=2), encoding="utf-8")
        os.replace(str(tmp_m2), str(manifest_p))
        return manifest
    except Exception as e:
        tmp_db.unlink(missing_ok=True)
        return {"ok": False, "reason": "EXCEPTION", "error": f"{type(e).__name__}: {str(e)[:200]}", "at": utc_iso()}


def main() -> None:
    try:
        os.nice(19)
    except Exception:
        pass
    import sys
    if "--once" in sys.argv:
        res = run_backup_once(WORK / SRC_DB_NAME, BACKUP_DIR)
        print("BACKUP_ONCE_RESULT:" + json.dumps(res, ensure_ascii=False), flush=True)
        raise SystemExit(0 if res.get("ok") else 1)

    stop_flag = {"stop": False}

    def on_term(signum, frame):
        stop_flag["stop"] = True

    signal.signal(signal.SIGTERM, on_term)
    signal.signal(signal.SIGINT, on_term)

    hb_file = WORK / "BACKUP_SERVICE_HEARTBEAT.json"
    last_res = None
    last_run_mono = 0.0
    while not stop_flag["stop"] and not STOP_FILE.exists():
        if last_run_mono == 0.0 or (time.monotonic() - last_run_mono) >= INTERVAL_S:
            last_res = run_backup_once(WORK / SRC_DB_NAME, BACKUP_DIR)
            last_run_mono = time.monotonic()
        hb = {"at": utc_iso(), "state": "RUNNING", "last_backup_result": last_res, "interval_s": INTERVAL_S, "keep_n": KEEP_N}
        tmp = hb_file.with_suffix(".json.tmp")
        tmp.write_text(json.dumps(hb, ensure_ascii=False, indent=2), encoding="utf-8")
        os.replace(str(tmp), str(hb_file))
        end = time.monotonic() + min(60.0, INTERVAL_S)
        while not stop_flag["stop"] and not STOP_FILE.exists() and time.monotonic() < end:
            time.sleep(1.0)


if __name__ == "__main__":
    main()
