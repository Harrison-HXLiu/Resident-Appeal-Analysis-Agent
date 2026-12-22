"""Server-side resilient supervisor for People.cn collection cycles.

Each cycle child runs at most ``cycle_seconds`` then exports and validates a masked
snapshot before exiting cleanly; supervisor restarts the next cycle from SQLite state.
- Survives SSH disconnect (launch via setsid nohup on server).
- Respects STOP file in runtime dir (graceful child stop then supervisor exit).
- Heartbeat JSON written atomically every ``heartbeat_s`` seconds.
- Rapid-crash guard: >=4 consecutive child failures lasting <60s -> 30min backoff.
- CPU niceness (os.nice(15)) in child so collection never competes with priority work.
"""
from __future__ import annotations

import argparse
import datetime as dt
import json
import os
import signal
import subprocess
import sys
import time
from pathlib import Path


def utc_iso() -> str:
    return dt.datetime.now(dt.timezone.utc).isoformat()


def write_atomic(path: Path, data: dict) -> None:
    tmp = path.with_suffix(".tmp")
    tmp.write_text(json.dumps(data, ensure_ascii=False, indent=2), encoding="utf-8")
    os.replace(tmp, path)


def find_latest_valid_snapshot(runtime: Path) -> dict | None:
    ex = runtime / "exports"
    if not ex.exists():
        return None
    snaps = sorted(ex.glob("snapshot_*"), reverse=True)
    for s in snaps[:5]:
        v = s / "VALIDATION.json"
        m = s / "MANIFEST_SHA256.json"
        if v.exists() and m.exists():
            try:
                vd = json.loads(v.read_text(encoding="utf-8"))
                md = json.loads(m.read_text(encoding="utf-8"))
                return {"dir": str(s), "validation_status": vd.get("status"), "rows": md.get("total_rows"),
                        "manifest_sha256": __import__("hashlib").sha256(m.read_bytes()).hexdigest()}
            except Exception:
                continue
    return None


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--runtime", type=Path, required=True)
    ap.add_argument("--config", type=Path, required=True)
    ap.add_argument("--cycle-seconds", type=float, default=1800.0)
    ap.add_argument("--heartbeat-s", type=float, default=15.0)
    ap.add_argument("--code-root", type=Path, default=Path(__file__).resolve().parents[2])
    a = ap.parse_args()

    runtime = a.runtime.resolve()
    (runtime / "logs").mkdir(parents=True, exist_ok=True)
    (runtime / "control").mkdir(parents=True, exist_ok=True)
    hb_path = runtime / "control" / "heartbeat.json"
    log_path = runtime / "logs" / "daemon_cycles.log"
    stop_file = runtime / "STOP"
    pid_file = runtime / "control" / "supervisor.pid"
    pid_file.write_text(str(os.getpid()), encoding="utf-8")

    cycle_no = 0
    rapid_fail = 0
    child: subprocess.Popen | None = None
    child_started = 0.0
    stop_flag = {"stop": False}

    def on_sig(signum, frame):
        stop_flag["stop"] = True

    signal.signal(signal.SIGTERM, on_sig)
    signal.signal(signal.SIGINT, on_sig)

    def preexec():
        try:
            os.nice(15)
        except Exception:
            pass

    env = dict(os.environ)
    env["PYTHONNOUSERSITE"] = "1"
    env["PYTHONIOENCODING"] = "utf-8"
    env["LC_ALL"] = "C.UTF-8"
    env["PYTHONPATH"] = str(a.code_root) + (os.pathsep + env["PYTHONPATH"] if env.get("PYTHONPATH") else "")

    try:
        while not stop_flag["stop"] and not stop_file.exists():
            if log_path.exists() and log_path.stat().st_size > 100 * 1024 * 1024:
                log_path.replace(log_path.with_suffix(".1.log"))
            cycle_no += 1
            cycle_start = time.time()
            with open(log_path, "a", encoding="utf-8") as lf:
                lf.write(f"\n=== CYCLE {cycle_no} START {utc_iso()} ===\n")
                lf.flush()
                child = subprocess.Popen(
                    [sys.executable, "-s", "-X", "utf8", "-m", "collection.phase9.daemon_main",
                     "--runtime", str(runtime), "--config", str(a.config),
                     "--max-runtime-s", str(a.cycle_seconds)],
                    cwd=str(a.code_root), env=env, stdin=subprocess.DEVNULL,
                    stdout=lf, stderr=lf, preexec_fn=preexec,
                    start_new_session=True,
                )
                child_started = time.time()
                write_atomic(hb_path, {"supervisor_pid": os.getpid(), "child_pid": child.pid, "cycle_no": cycle_no, "state": "RUNNING", "at": utc_iso()})
                last_hb = time.time()
                while child.poll() is None:
                    time.sleep(2.0)
                    if stop_file.exists() or stop_flag["stop"]:
                        # Give child up to 30s to stop gracefully; SIGTERM to process group if needed
                        child.send_signal(signal.SIGTERM)
                        t_give = time.time()
                        while child.poll() is None and time.time() - t_give < 30:
                            time.sleep(1.0)
                        if child.poll() is None:
                            child.kill()
                        break
                    if time.time() - last_hb >= a.heartbeat_s:
                        write_atomic(hb_path, {
                            "supervisor_pid": os.getpid(), "child_pid": child.pid, "cycle_no": cycle_no,
                            "state": "RUNNING", "child_uptime_s": round(time.time() - child_started, 1),
                            "latest_snapshot": find_latest_valid_snapshot(runtime), "at": utc_iso(),
                        })
                        last_hb = time.time()
            rc = child.returncode if child is not None else -1
            dur = time.time() - cycle_start
            if dur < 60 and rc not in (0, -15):
                rapid_fail += 1
            else:
                rapid_fail = 0
            snap = find_latest_valid_snapshot(runtime)
            write_atomic(hb_path, {
                "supervisor_pid": os.getpid(), "cycle_no": cycle_no, "state": "CYCLE_ENDED",
                "last_cycle_exit_code": rc, "last_cycle_duration_s": round(dur, 1),
                "rapid_fail_count": rapid_fail, "latest_snapshot": snap, "at": utc_iso(),
            })
            if stop_flag["stop"] or stop_file.exists():
                break
            backoff = 1800.0 if rapid_fail >= 4 else (30.0 if rc != 0 else 5.0)
            t_end = time.time() + backoff
            while time.time() < t_end and not stop_file.exists() and not stop_flag["stop"]:
                time.sleep(2.0)
    finally:
        if child is not None and child.poll() is None:
            child.terminate()
        write_atomic(hb_path, {"supervisor_pid": os.getpid(), "state": "STOPPED", "cycle_no": cycle_no, "at": utc_iso()})


if __name__ == "__main__":
    main()
