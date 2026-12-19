#!/usr/bin/env python3
"""Phase 8.2 — persistent AutoDL-side monitor/supervisor.

Runs detached in screen; checks every 90s:
- national scan progress/heartbeat/process/stall; recovers only when no scan process and incomplete
- finalize/export/validate/full-build/attr/rebuild job waiters; re-submits a dead waiter once (lock/rc/cooldown)
- concise append-only status.log + state.json + heartbeat.json
Never restarts a live scan and never duplicates running jobs.
"""
from __future__ import annotations

import fcntl
import json
import os
import subprocess
import sys
import time
from pathlib import Path

RAD = Path("/root/autodl-tmp/rads")
JOBS = RAD / "control/jobs"
LOGS = RAD / "logs/jobs"
CODE = RAD / "code/phase82"
BASE = RAD / "outputs/phase82/national_rescan_v2_2026"
FULL = RAD / "outputs/phase82/full_build"
ATTR = RAD / "outputs/phase82/attr_batch_full_v1"
BENCH = RAD / "outputs/phase82/attr_batch_bench/ATTR_BATCH_BENCH_V1.json"
MON = RAD / "control/persist_monitor"
STATE = MON / "state.json"
LOG = MON / "status.log"
HEART = MON / "heartbeat.json"
LOCK = MON / "monitor.lock"
INTERVAL = 90

WAITERS = {
    "p82_full_finalize": "bash /root/autodl-tmp/rads/code/phase82/run_p82_full_finalize.sh",
    "p82_full_report": "bash /root/autodl-tmp/rads/code/phase82/run_p82_full_report.sh",
    "p82_full_briefs": "bash /root/autodl-tmp/rads/code/phase82/run_p82_full_briefs.sh",
    "p82_full_demo_briefs": "bash /root/autodl-tmp/rads/code/phase82/run_p82_full_demo_briefs.sh",
    "p82_full_pdf_report": "bash /root/autodl-tmp/rads/code/phase82/run_p82_full_pdf_report.sh",
    "p82_full_candidate_export": "bash /root/autodl-tmp/rads/code/phase82/run_p82_full_candidate_export.sh",
    "p82_full_validate_final": "bash /root/autodl-tmp/rads/code/phase82/run_p82_full_validate_final.sh",
    "p82_full_build": "bash /root/autodl-tmp/rads/code/phase82/run_p82_full_build_on_autodl.sh",
    "p82_attr_bench": "bash /root/autodl-tmp/rads/code/phase82/run_p82_attr_bench_after_scan.sh",
    "p82_attr_full_auto": "bash /root/autodl-tmp/rads/code/phase82/run_p82_attr_full_auto_after_bench.sh",
    "p82_full_rebuild_auto": "bash /root/autodl-tmp/rads/code/phase82/run_p82_full_rebuild_auto.sh",
    "p82_full_report_refresh_auto": "bash /root/autodl-tmp/rads/code/phase82/run_p82_full_report_refresh_auto.sh",
}
SCAN_CMD = "bash /root/autodl-tmp/rads/code/phase82/run_p82_full_scan.sh"


def read_json(p: Path):
    try:
        return json.loads(p.read_text(encoding="utf-8"))
    except Exception:
        return None


def pid_alive(pid: int | None) -> bool:
    if not pid:
        return False
    try:
        os.kill(int(pid), 0)
        return True
    except Exception:
        return False


def job_state(name: str) -> dict:
    meta = read_json(JOBS / f"{name}.json") or {}
    rcfile = JOBS / f"{name}.rc"
    rc = rcfile.read_text().strip() if rcfile.exists() else None
    alive = pid_alive(meta.get("pid"))
    if alive:
        st = "RUNNING"
    elif rc is not None:
        st = "DONE" if rc == "0" else f"FAILED(rc={rc})"
    elif meta:
        st = "STOPPED_NO_RC"
    else:
        st = "NOT_SUBMITTED"
    return {"state": st, "pid": meta.get("pid"), "rc": rc, "log": meta.get("log")}


def submit_job(name: str, cmd: str):
    try:
        r = subprocess.run([sys.executable, str(RAD / "code/phase81/jobctl.py"), "submit", name] + cmd.split(),
                           capture_output=True, text=True, timeout=60)
        return {"ok": r.returncode == 0, "out": (r.stdout or "")[-300:], "err": (r.stderr or "")[-300:]}
    except Exception as e:
        return {"ok": False, "out": "", "err": str(e)}


def ensure_waiter(name: str, state: dict, now: float, log: list):
    js = job_state(name)
    if js["state"] == "RUNNING":
        return js
    if js["state"] == "DONE":
        return js
    # do not respawn waiters whose dependency is not ready yet unless truly dead
    rc = js.get("rc")
    last = state["attempts"].get(name, 0)
    if now - last < 900:
        return js
    if rc is not None and rc != "0":
        state["alerts"].append(f"{time.strftime('%F %T')} {name} exited {js['state']}; retry resumable")
        bad = JOBS / f"{name}.rc"
        if bad.exists():
            bad.rename(JOBS / f"{name}.rc.failed_{int(now)}")
    elif js["state"] in ("STOPPED_NO_RC", "NOT_SUBMITTED"):
        state["alerts"].append(f"{time.strftime('%F %T')} {name} {js['state']}; resubmit waiter")
    else:
        return js
    res = submit_job(name, WAITERS[name])
    state["attempts"][name] = now
    log.append(f"RECOVER {name} -> ok={res['ok']} {res.get('out','')[-120:]}")
    return job_state(name)


def main():
    MON.mkdir(parents=True, exist_ok=True)
    lf = open(LOCK, "a+")
    try:
        fcntl.flock(lf.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
    except OSError:
        print("MONITOR_ALREADY_RUNNING"); return 0
    state = read_json(STATE) or {"attempts": {}, "alerts": [], "last_progress": None, "last_progress_ts": 0, "cycles": 0}
    state.setdefault("attempts", {})
    state.setdefault("alerts", [])
    last_sig = None
    last_change = time.time()
    if state.get("last_progress"):
        last_sig = state["last_progress"]
        last_change = float(state.get("last_progress_ts") or time.time())
    last_line = ""
    while True:
        now = time.time()
        lines = []
        try:
            prog = read_json(BASE / "FULL_SCAN_PROGRESS_V1.json") or {}
            sig = (prog.get("n_shards_done"), prog.get("rows_done"), prog.get("updated_at"))
            if sig != last_sig:
                last_sig = sig
                last_change = now
            scan_job = job_state("p82_full_scan")
            scan_alive = scan_job["state"] == "RUNNING"
            scan_done = (prog.get("status") == "DONE" and int(prog.get("rows_done") or 0) == 1992550
                         and int(prog.get("n_shards_done") or 0) == 1002 and (JOBS / "p82_full_scan.rc").exists()
                         and (JOBS / "p82_full_scan.rc").read_text().strip() == "0")
            stale_s = int(now - last_change)
            # stall / abnormal detection
            if not scan_done:
                if not scan_alive and stale_s > 600:
                    state["alerts"].append(f"{time.strftime('%F %T')} SCAN_PROCESS_MISSING rows={prog.get('rows_done')} rc={scan_job.get('rc')}")
                    last_try = state["attempts"].get("p82_full_scan", 0)
                    if now - last_try > 1800:
                        bad = JOBS / "p82_full_scan.rc"
                        if bad.exists() and bad.read_text().strip() != "0":
                            bad.rename(JOBS / f"p82_full_scan.rc.failed_{int(now)}")
                        res = submit_job("p82_full_scan", SCAN_CMD)
                        state["attempts"]["p82_full_scan"] = now
                        lines.append(f"RECOVER_SCAN ok={res['ok']} {res.get('out','')[-100:]}")
                elif scan_alive and stale_s > 1800:
                    state["alerts"].append(f"{time.strftime('%F %T')} SCAN_STALLED stale_s={stale_s} rows={prog.get('rows_done')}")
            else:
                state["alerts"] = [a for a in state["alerts"] if "SCAN_" not in a][-20:]
            # waiters supervision after scan starts or always (waiter scripts themselves wait on rc)
            waiter_states = {}
            if scan_done or scan_alive:
                for name in WAITERS:
                    if name == "p82_full_report_refresh_auto" and not (FULL / "FULL_BUILD_DONE.json").exists():
                        waiter_states[name] = job_state(name)["state"]
                        continue
                    waiter_states[name] = ensure_waiter(name, state, now, lines)["state"]
            # markers
            markers = {
                "full_build_done": (FULL / "FULL_BUILD_DONE.json").exists(),
                "report_refresh_done": (FULL / "FULL_REPORT_REFRESH_DONE.json").exists(),
                "bench_done": BENCH.exists(),
                "attr_manifest": (ATTR / "ATTR_BATCH_FULL_MANIFEST_V1.json").exists(),
                "attr_full_tiles": len(list(ATTR.glob("tile_c*_t*.parquet"))) if ATTR.exists() else 0,
                "full_build_v2_done": (FULL / "FULL_BUILD_V2_DONE.json").exists(),
            }
            if markers["full_build_v2_done"]:
                stage = "ALL_AUTODL_COMPUTE_DONE"
            elif markers["full_build_done"]:
                stage = "FULL_BUILD_READY"
            elif scan_done:
                stage = "FINALIZING_OR_EXPORTING"
            elif scan_alive:
                stage = "SCANNING"
            else:
                stage = "SCAN_WAITING_OR_ALERT"
            # compact status line
            eta = prog.get("est_total_hours_at_current_rate")
            row = {
                "ts": time.strftime("%F %T"), "stage": stage,
                "scan": {"status": prog.get("status"), "shards": prog.get("n_shards_done"), "rows": prog.get("rows_done"),
                         "pct": prog.get("pct_done"), "speed": prog.get("samples_per_s"), "eta_h": eta,
                         "updated_at": prog.get("updated_at"), "alive": scan_alive, "stale_s": stale_s, "done": scan_done},
                "markers": markers, "jobs": waiter_states,
                "alerts_tail": state["alerts"][-3:], "cycles": state["cycles"],
            }
            line = json.dumps(row, ensure_ascii=False)
            with open(LOG, "a", encoding="utf-8") as f:
                f.write(line + "\n")
            state.update({"cycles": state["cycles"] + 1, "last_progress": list(sig) if isinstance(sig, tuple) else sig,
                          "last_progress_ts": last_change, "last_status": row, "updated_at": time.strftime("%F %T")})
            STATE.write_text(json.dumps(state, ensure_ascii=False, indent=2), encoding="utf-8")
            HEART.write_text(json.dumps({"pid": os.getpid(), "ts": row["ts"], "stage": stage, "cycles": state["cycles"]}, ensure_ascii=False), encoding="utf-8")
            if lines:
                with open(LOG, "a", encoding="utf-8") as f:
                    for ln in lines:
                        f.write(json.dumps({"ts": time.strftime("%F %T"), "recovery": ln}, ensure_ascii=False) + "\n")
            print(line, flush=True)
        except Exception as e:
            err = {"ts": time.strftime("%F %T"), "monitor_error": repr(e)}
            print(json.dumps(err, ensure_ascii=False), flush=True)
            try:
                with open(LOG, "a", encoding="utf-8") as f:
                    f.write(json.dumps(err, ensure_ascii=False) + "\n")
            except Exception:
                pass
        time.sleep(INTERVAL)


if __name__ == "__main__":
    raise SystemExit(main())
