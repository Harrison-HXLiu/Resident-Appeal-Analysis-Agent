"""Phase 9.4 persistent SQLite backup daemon + restore drills + independent copy + internal autonomous watchdog.

- Every 6h: online-consistent SQLite backup() to persistent data disk, PRAGMA quick_check + counts,
  THEN a real restore drill: copy into isolated scratch dir, open read-write, run PRAGMA integrity_check
  and verify every table's row count equals manifest, close & delete scratch copy.
- Maintains an independent verified backup copy in a separate directory tree on the same data disk
  (/root/autodl-tmp/rads/backups_p94_independent/), keeping newest 2 dated copies + latest pointer copy.
- Every 60s: autonomous internal watchdog over the 6 supervisord programs:
  * If a program is not RUNNING/STARTING (STOPPED, EXITED, FATAL, BACKOFF) and its operator STOP flag file
    does NOT exist: attempts `supervisorctl start <name>` (with `clear` for FATAL) under a 5-minute cooldown.
  * If collector is RUNNING per supervisor but its HEARTBEAT.json mtime is stale > 15 minutes: issues graceful
    `supervisorctl restart p93-official-collector` under a 30-minute cooldown (no SIGKILL, state stays in SQLite).
  * Never runs outside AutoDL server; never depends on Qoder or a Windows terminal.
- ZERO network I/O itself. Disk free floor <5 GiB prevents backup writes. Retains newest 4 scheduled backups.
"""
from __future__ import annotations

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
INDEPENDENT_DIR = Path(os.environ.get("P93_BACKUP_INDEP_DIR", "/root/autodl-tmp/rads/backups_p94_independent"))
STOP_FILE = WORK / "STOP_BACKUP_SERVICE"
INTERVAL_S = float(os.environ.get("P93_BACKUP_INTERVAL_S", "21600"))
MIN_FREE_GIB = float(os.environ.get("P93_BACKUP_MIN_FREE_GIB", "5.0"))
KEEP_N = int(os.environ.get("P93_BACKUP_KEEP_N", "4"))
KEEP_INDEP_N = 2

SUP_CONF = os.environ.get("P94_SUPERVISOR_CONF", "/root/autodl-tmp/p93_persistent/supervisor/supervisord.conf")
WATCHDOG_STATE_FILE = WORK / "p94_watchdog_state.json"
WATCHDOG_LOG_FILE = WORK / "AUTONOMOUS_WATCHDOG_LOG.jsonl"

PROGRAM_STOP_FILES = {
    "p93-official-collector": str(WORK / "STOP"),
    "p93-msg-snapshot-exporter": str(WORK / "msg_snapshots/STOP_EXPORTER"),
    "p93-reply-refresh-scheduler": str(WORK / "STOP_REPLY_REFRESH_SCHEDULER"),
    "p93-run-status-reporter": str(WORK / "STOP_RUN_STATUS_REPORTER"),
    "p93-authorized-drop-worker": "/ssd/rads_phase90/drop_service/STOP_DROP_WORKER",
    "p93-backup-service": str(WORK / "STOP_BACKUP_SERVICE"),
}

WATCHDOG_START_COOLDOWN_S = 300.0
WATCHDOG_RESTART_COOLDOWN_S = 1800.0
COLLECTOR_HEARTBEAT_STALE_S = 900.0


def utc_iso(ts: float | None = None) -> str:
    return time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(ts if ts is not None else time.time()))


def sha256_file(p: Path) -> str:
    import hashlib
    h = hashlib.sha256()
    with p.open("rb") as f:
        for b in iter(lambda: f.read(4 * 1024 * 1024), b""):
            h.update(b)
    return h.hexdigest()


def _verify_table_counts(db_path: Path, expected_tc: dict) -> tuple[bool, dict]:
    con = sqlite3.connect(f"file:{db_path}?mode=ro", uri=True, timeout=20)
    actual = {}
    for t in expected_tc:
        try:
            actual[t] = int(con.execute(f'SELECT COUNT(*) FROM "{t}"').fetchone()[0])
        except Exception:
            actual[t] = -1
    con.close()
    ok = all(int(expected_tc[t]) == actual.get(t) for t in expected_tc)
    return ok, actual


def run_restore_drill(backup_sqlite: Path, expected_tc: dict) -> dict:
    """Copy backup to isolated scratch dir, open as restored DB, integrity_check + table row-count equality, clean up."""
    drill_dir = backup_sqlite.parent / f"_restore_drill_scratch_{os.getpid()}"
    if drill_dir.exists():
        shutil.rmtree(str(drill_dir), ignore_errors=True)
    drill_dir.mkdir(parents=True, exist_ok=True)
    scratch_db = drill_dir / "restored_test.sqlite"
    t0 = time.time()
    try:
        shutil.copy2(str(backup_sqlite), str(scratch_db))
        # Open read-write on scratch copy to simulate real restored database open + journal replay capability
        con = sqlite3.connect(str(scratch_db), timeout=20)
        ic = con.execute("PRAGMA integrity_check").fetchone()[0]
        q_sample = con.execute("SELECT COUNT(*) FROM queue").fetchone()[0] if "queue" in expected_tc else None
        con.close()
        counts_ok, actual = _verify_table_counts(scratch_db, expected_tc)
        ok = (ic == "ok" and counts_ok and (q_sample is None or int(q_sample) == int(expected_tc.get("queue", q_sample))))
        return {
            "performed": True, "passed": bool(ok), "integrity_check": ic, "counts_verified_equal": bool(counts_ok),
            "tables_checked": len(expected_tc), "elapsed_s": round(time.time() - t0, 2),
            "scratch_cleaned_up": True,
        }
    except Exception as e:
        return {"performed": True, "passed": False, "error": f"{type(e).__name__}: {str(e)[:200]}", "scratch_cleaned_up": True}
    finally:
        shutil.rmtree(str(drill_dir), ignore_errors=True)


def _sync_independent_copy(final_db: Path, manifest: dict, indep_dir: Path = INDEPENDENT_DIR) -> dict:
    indep_dir.mkdir(parents=True, exist_ok=True)
    ts_part = final_db.name
    dst_dated = indep_dir / ts_part
    tmp_d = indep_dir / f".{ts_part}.tmp"
    shutil.copy2(str(final_db), str(tmp_d))
    with tmp_d.open("r+b") as f:
        os.fsync(f.fileno())
    os.replace(str(tmp_d), str(dst_dated))
    # Write dated manifest & latest verified copies
    (indep_dir / f"{dst_dated.stem}.manifest.json").write_text(json.dumps(manifest, ensure_ascii=False, indent=2), encoding="utf-8")
    latest_db = indep_dir / "latest_verified_crawl_state.sqlite"
    tmp_l = indep_dir / ".latest_verified_crawl_state.sqlite.tmp"
    shutil.copy2(str(final_db), str(tmp_l))
    os.replace(str(tmp_l), str(latest_db))
    (indep_dir / "latest_verified_manifest.json").write_text(json.dumps(manifest, ensure_ascii=False, indent=2), encoding="utf-8")
    # Prune to newest KEEP_INDEP_N dated copies
    dated = sorted(indep_dir.glob("crawl_state_backup_*.sqlite"), key=lambda p: p.stat().st_mtime, reverse=True)
    for old in dated[KEEP_INDEP_N:]:
        stem = old.stem
        old.unlink(missing_ok=True)
        (indep_dir / f"{stem}.manifest.json").unlink(missing_ok=True)
    # Verify independent latest copy quick check & counts
    ok, _ = _verify_table_counts(latest_db, manifest["table_counts"])
    return {"dir": str(indep_dir), "latest_copy": str(latest_db), "dated_copies_kept": min(len(dated), KEEP_INDEP_N), "independent_copy_counts_verified": ok}


CROSS_DEVICE_DIR_DEFAULT = Path("/root/p95_cross_device_backup")


def _sync_cross_device_copy(final_db: Path, manifest: dict, cross_dir: Path) -> dict:
    """Cross-filesystem independent backup copy (requires st_dev different from source and >=15 GiB free on target)."""
    cross_dir = Path(cross_dir)
    dev_src = os.stat(final_db).st_dev
    anc = cross_dir
    while not anc.exists() and anc != anc.parent:
        anc = anc.parent
    dev_anc = os.stat(anc).st_dev
    if dev_src == dev_anc:
        return {"cross_device_verified": False, "reason": f"same_device_st_dev={dev_anc}", "dir": str(cross_dir)}
    cross_dir.mkdir(parents=True, exist_ok=True)
    dev_dst = os.stat(cross_dir).st_dev
    if dev_src == dev_dst:
        return {"cross_device_verified": False, "reason": f"same_device_st_dev={dev_dst}", "dir": str(cross_dir)}
    import shutil as _sh
    free_dst = _sh.disk_usage(str(cross_dir)).free
    if free_dst < 15 * 1024**3:
        return {"cross_device_verified": False, "reason": "target_filesystem_free_below_15GiB_protection", "free_bytes": free_dst}
    ts_part = str(manifest.get("at_utc") or utc_iso()).replace(":", "").replace("-", "").replace("Z", "Z")
    if not ts_part.startswith("crawl_state_backup"):
        ts_part = f"crawl_state_backup_{ts_part}.sqlite"
    else:
        ts_part = f"{ts_part}.sqlite"
    dst_dated = cross_dir / ts_part
    tmp_d = cross_dir / f".{ts_part}.tmp"
    _sh.copy2(str(final_db), str(tmp_d))
    os.replace(str(tmp_d), str(dst_dated))
    ok_cnt, _ = _verify_table_counts(dst_dated, manifest.get("table_counts") or {})
    latest_db = cross_dir / "latest_cross_device_verified.sqlite"
    tmp_l = cross_dir / ".latest_cross.sqlite.tmp"
    _sh.copy2(str(dst_dated), str(tmp_l))
    os.replace(str(tmp_l), str(latest_db))
    # Code/config snapshot archive (no resident raw data, code & config files only)
    code_tgz = cross_dir / "latest_code_and_config_snapshot.tar.gz"
    code_tmp = cross_dir / ".code_snapshot.tar.gz.tmp"
    try:
        import tarfile
        code_sources = [
            (Path("/ssd/rads_phase91/deep_code"), "*.py"),
            (Path("/root/autodl-tmp/p93_persistent/supervisor"), "*.conf"),
            (Path("/root/autodl-tmp/p93_persistent/supervisor"), "*.sh"),
            (Path("/etc"), "autodl.sh"),
        ]
        with tarfile.open(str(code_tmp), "w:gz") as tf:
            for ddir, pat in code_sources:
                if ddir.is_dir():
                    for fp in sorted(ddir.glob(pat)):
                        if fp.is_file() and fp.stat().st_size < 2 * 1024 * 1024:
                            tf.add(str(fp), arcname=f"{ddir.name}/{fp.name}")
            sh_sup = Path("/root/autodl-tmp/p93_persistent/supervisor/start_p93_supervisor.sh")
            if sh_sup.is_file():
                pass
        os.replace(str(code_tmp), str(code_tgz))
    except Exception:
        code_tgz.unlink(missing_ok=True)
        code_tmp.unlink(missing_ok=True)
    # Keep only newest 2 dated cross-device DB copies + latest symlink-like copy + code archive
    dated = sorted(cross_dir.glob("crawl_state_backup_*.sqlite"), key=lambda p: p.stat().st_mtime, reverse=True)
    for old in dated[2:]:
        old.unlink(missing_ok=True)
    m_out = dict(manifest)
    m_out["cross_device_verified"] = ok_cnt and dev_src != dev_dst
    (cross_dir / "cross_device_backup_manifest.json").write_text(json.dumps(m_out, ensure_ascii=False, indent=2), encoding="utf-8")
    return {
        "cross_device_verified": bool(ok_cnt and dev_src != dev_dst),
        "src_st_dev": dev_src, "dst_st_dev": dev_dst, "dir": str(cross_dir),
        "latest_copy": str(latest_db), "dated_copies_kept": min(len(dated), 2),
        "table_counts_verified": bool(ok_cnt), "free_space_bytes_after": _sh.disk_usage(str(cross_dir)).free,
        "code_config_archive": str(code_tgz) if code_tgz.is_file() else None,
    }


def run_backup_once(src_db: Path, dst_dir: Path, min_free_gib: float = MIN_FREE_GIB, keep_n: int = KEEP_N,
                    indep_dir: Path | None = None, cross_device_dir: Path | None = None) -> dict:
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
        try:
            d.execute('PRAGMA journal_mode=DELETE')
        except Exception:
            pass
        d.close()
        s.close()
        if qc != "ok":
            tmp_db.unlink(missing_ok=True)
            return {"ok": False, "reason": "QUICK_CHECK_FAILED", "quick_check": qc, "at": utc_iso()}

        with tmp_db.open("r+b") as f:
            os.fsync(f.fileno())
        os.replace(str(tmp_db), str(final_db))
        digest = sha256_file(final_db)

        # Real restore drill BEFORE publishing verified manifest
        drill = run_restore_drill(final_db, tc)
        manifest = {
            "ok": bool(drill.get("passed")), "at_utc": utc_iso(), "backup_path": str(final_db), "sha256": digest,
            "bytes": final_db.stat().st_size, "quick_check": qc, "table_counts": tc,
            "restore_drill": drill,
            "free_gib_after": round(shutil.disk_usage(str(dst_dir)).free / (1024 ** 3), 3),
            "keep_n_policy": keep_n,
        }
        if manifest["ok"] and indep_dir is not None:
            manifest["independent_copy"] = _sync_independent_copy(final_db, manifest, indep_dir)
            manifest["independent_copy_verified"] = bool(manifest["independent_copy"].get("independent_copy_counts_verified"))
            if not manifest["independent_copy_verified"]:
                manifest["ok"] = False
        if manifest["ok"] and cross_device_dir is not None:
            manifest["cross_device_copy"] = _sync_cross_device_copy(final_db, manifest, cross_device_dir)
            manifest["cross_device_copy_verified"] = bool(manifest["cross_device_copy"].get("cross_device_verified"))

        tmp_m = manifest_p.with_suffix(".json.tmp")
        tmp_m.write_text(json.dumps(manifest, ensure_ascii=False, indent=2), encoding="utf-8")
        os.replace(str(tmp_m), str(manifest_p))

        # Prune rotated backups beyond keep_n (only verified pruning when backup ok; still keep newest N regardless)
        bks = sorted(dst_dir.glob("crawl_state_backup_*.sqlite"), key=lambda p: p.stat().st_mtime, reverse=True)
        for old in bks[keep_n:]:
            stem = old.name[len("crawl_state_backup_"):-len(".sqlite")]
            mp = dst_dir / f"crawl_state_backup_{stem}.manifest.json"
            old.unlink(missing_ok=True)
            mp.unlink(missing_ok=True)
        now = time.time()
        for t in dst_dir.glob(".backup_inprogress_*.sqlite.tmp"):
            if now - t.stat().st_mtime > 3600:
                t.unlink(missing_ok=True)
        manifest["kept_backups_count"] = min(len(bks), keep_n)
        tmp_m2 = manifest_p.with_suffix(".json.tmp")
        tmp_m2.write_text(json.dumps(manifest, ensure_ascii=False, indent=2), encoding="utf-8")
        os.replace(str(tmp_m2), str(manifest_p))
        return manifest
    except Exception as e:
        tmp_db.unlink(missing_ok=True)
        return {"ok": False, "reason": "EXCEPTION", "error": f"{type(e).__name__}: {str(e)[:200]}", "at": utc_iso()}


def parse_supervisor_status(text: str) -> dict:
    import re
    out = {}
    for ln in (text or "").splitlines():
        parts = ln.split()
        if len(parts) >= 2:
            m = re.search(r"pid (\d+)", ln)
            out[parts[0]] = {"state": parts[1], "pid": int(m.group(1)) if m else None, "raw": ln.strip()}
    return out


def decide_watchdog_actions(status_map: dict, heartbeat_age_s: float | None, stop_flags: set[str],
                            state: dict, now: float,
                            start_cooldown: float = WATCHDOG_START_COOLDOWN_S,
                            restart_cooldown: float = WATCHDOG_RESTART_COOLDOWN_S,
                            stale_s: float = COLLECTOR_HEARTBEAT_STALE_S) -> list[dict]:
    """Pure deterministic watchdog decision function (unit-testable, zero subprocess execution here)."""
    actions = []
    last_start = state.get("last_start_attempt_epoch", {})
    last_restart = state.get("last_restart_attempt_epoch", {})
    for prog, flag_path in PROGRAM_STOP_FILES.items():
        st = (status_map.get(prog) or {}).get("state") or "MISSING"
        if prog == "p93-backup-service":
            continue  # never stop/restart ourselves from inside
        if st in ("STOPPED", "EXITED", "FATAL", "BACKOFF", "MISSING"):
            if flag_path in stop_flags:
                continue
            ls = float(last_start.get(prog) or 0.0)
            if (now - ls) >= start_cooldown:
                actions.append({"action": "START_PROGRAM", "program": prog, "observed_state": st})
                last_start[prog] = now
        elif st == "RUNNING" and prog == "p93-official-collector":
            if heartbeat_age_s is not None and heartbeat_age_s > stale_s:
                lr = float(last_restart.get(prog) or 0.0)
                if (now - lr) >= restart_cooldown:
                    actions.append({"action": "RESTART_STALLED_COLLECTOR", "program": prog, "heartbeat_age_s": round(heartbeat_age_s, 1)})
                    last_restart[prog] = now
    state["last_start_attempt_epoch"] = last_start
    state["last_restart_attempt_epoch"] = last_restart
    return actions


def _default_runner(args: list[str]) -> tuple[int, str]:
    import subprocess
    p = subprocess.run(args, stdin=subprocess.DEVNULL, capture_output=True, text=True, timeout=30)
    return int(p.returncode), p.stdout or ""


def watchdog_tick(runner=None, now: float | None = None, work: Path = WORK) -> dict:
    now = float(now if now is not None else time.time())
    runner = runner or _default_runner
    sctl = ["/root/miniconda3/bin/supervisorctl", "-c", SUP_CONF]
    rc, out = runner(sctl + ["status"])
    smap = parse_supervisor_status(out)

    stop_flags = set()
    for prog, fp in PROGRAM_STOP_FILES.items():
        if Path(fp).exists():
            stop_flags.add(fp)

    hb_file = work / "HEARTBEAT.json"
    hb_age = (now - hb_file.stat().st_mtime) if hb_file.is_file() else None

    state_p = work / "p94_watchdog_state.json"
    log_p = work / "AUTONOMOUS_WATCHDOG_LOG.jsonl"
    state = {}
    if state_p.is_file():
        try:
            state = json.loads(state_p.read_text(encoding="utf-8"))
        except Exception:
            state = {}
    actions = decide_watchdog_actions(smap, hb_age, stop_flags, state, now)

    executed = []
    for a in actions:
        prog = a["program"]
        if a["action"] == "START_PROGRAM":
            if a.get("observed_state") == "FATAL":
                runner(sctl + ["clear", prog])
            rc_s, out_s = runner(sctl + ["start", prog])
            executed.append(dict(a, rc=rc_s, result=out_s.strip()[:160]))
        elif a["action"] == "RESTART_STALLED_COLLECTOR":
            rc_s, out_s = runner(sctl + ["restart", prog])
            executed.append(dict(a, rc=rc_s, result=out_s.strip()[:160]))

    tmp_s = state_p.with_suffix(".json.tmp")
    tmp_s.write_text(json.dumps(state, ensure_ascii=False, indent=2), encoding="utf-8")
    os.replace(str(tmp_s), str(state_p))

    if executed:
        lines = []
        if log_p.is_file():
            lines = log_p.read_text(encoding="utf-8", errors="replace").splitlines()[-1999:]
        for ex in executed:
            lines.append(json.dumps({"at": utc_iso(now), **ex}, ensure_ascii=False))
        t_l = log_p.with_suffix(".jsonl.tmp")
        t_l.write_text("\n".join(lines) + "\n", encoding="utf-8")
        os.replace(str(t_l), str(log_p))

    running_n = sum(1 for v in smap.values() if v["state"] == "RUNNING")
    return {"at": utc_iso(now), "programs_in_supervisor": len(smap), "running_programs": running_n,
            "heartbeat_age_s": round(hb_age, 1) if hb_age is not None else None,
            "stop_flags_present": sorted(stop_flags), "actions_taken": executed, "all_6_running": running_n == 6}


def main() -> None:
    try:
        os.nice(19)
    except Exception:
        pass
    import sys
    if "--once" in sys.argv:
        res = run_backup_once(WORK / SRC_DB_NAME, BACKUP_DIR, indep_dir=INDEPENDENT_DIR, cross_device_dir=CROSS_DEVICE_DIR_DEFAULT)
        wd = watchdog_tick()
        print("BACKUP_ONCE_RESULT:" + json.dumps({"backup_ok": res.get("ok"), "drill": res.get("restore_drill"), "indep_ok": res.get("independent_copy_verified"), "cross_device_ok": res.get("cross_device_copy_verified"), "watchdog": wd}, ensure_ascii=False), flush=True)
        raise SystemExit(0 if res.get("ok") else 1)

    stop_flag = {"stop": False}

    def on_term(signum, frame):
        stop_flag["stop"] = True

    signal.signal(signal.SIGTERM, on_term)
    signal.signal(signal.SIGINT, on_term)

    hb_file = WORK / "BACKUP_SERVICE_HEARTBEAT.json"
    last_res = None
    last_backup_mono = 0.0
    last_wd_mono = 0.0
    wd_last = None

    while not stop_flag["stop"] and not STOP_FILE.exists():
        now_m = time.monotonic()
        try:
            if last_backup_mono == 0.0 or (now_m - last_backup_mono) >= INTERVAL_S:
                last_res = run_backup_once(WORK / SRC_DB_NAME, BACKUP_DIR, indep_dir=INDEPENDENT_DIR, cross_device_dir=CROSS_DEVICE_DIR_DEFAULT)
                last_backup_mono = time.monotonic()
                now_m = last_backup_mono
            if last_wd_mono == 0.0 or (now_m - last_wd_mono) >= 60.0:
                wd_last = watchdog_tick()
                last_wd_mono = time.monotonic()
        except Exception as e:
            wd_last = {"error": f"{type(e).__name__}: {str(e)[:150]}"}
        hb = {
            "at": utc_iso(), "state": "RUNNING", "last_backup_result": last_res,
            "interval_s": INTERVAL_S, "keep_n": KEEP_N, "independent_backup_dir": str(INDEPENDENT_DIR),
            "autonomous_watchdog": wd_last,
        }
        tmp = hb_file.with_suffix(".json.tmp")
        tmp.write_text(json.dumps(hb, ensure_ascii=False, indent=2), encoding="utf-8")
        os.replace(str(tmp), str(hb_file))
        time.sleep(2.0)


if __name__ == "__main__":
    main()
