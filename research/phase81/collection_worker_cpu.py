#!/usr/bin/env python3
"""Standalone CPU collection worker (standby-ready) for RADS Phase 8.1 on AutoDL.
Runs the Phase 8.0 monthly update pipeline in a poll loop on CPU only:
- offline drop files only (synthetic / authorized offline files); zero online adapters enabled;
- resource guards: data-disk free floor, child process nice 15, bounded subprocess timeout;
- heartbeat / cycle log / state files; graceful stop via STOP file or SIGTERM.
No network collection is performed by this worker."""
from __future__ import annotations

import argparse
import json
import os
import shutil
import signal
import subprocess
import time
from datetime import datetime, timezone
from pathlib import Path


def now() -> str:
    return datetime.now(timezone.utc).isoformat()


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--repo", default="/root/autodl-tmp/rads/code/rads_repo")
    ap.add_argument("--runtime", default="/root/autodl-tmp/rads/collection_worker/runtime")
    ap.add_argument("--drop-root", default="/root/autodl-tmp/rads/collection_worker/drop")
    ap.add_argument("--work-root", default="/root/autodl-tmp/rads/collection_worker")
    ap.add_argument("--poll-seconds", type=int, default=60)
    ap.add_argument("--max-cycles", type=int, default=0)
    ap.add_argument("--disk-floor-gib", type=float, default=8.0)
    ap.add_argument("--max-run-seconds", type=int, default=300)
    ap.add_argument("--python", default="/root/autodl-tmp/rads/venv/bin/python")
    args = ap.parse_args()
    runtime = Path(args.runtime)
    drop = Path(args.drop_root)
    work = Path(args.work_root)
    runtime.mkdir(parents=True, exist_ok=True)
    drop.mkdir(parents=True, exist_ok=True)
    work.mkdir(parents=True, exist_ok=True)
    stop_flag = work / "STOP"
    state_path = work / "worker_state.json"
    hb_path = work / "worker_heartbeat.json"
    cyc_path = work / "worker_cycles.jsonl"

    def write_json(path: Path, obj: dict) -> None:
        tmp = path.with_suffix(path.suffix + ".tmp")
        tmp.write_text(json.dumps(obj, ensure_ascii=False, indent=2), encoding="utf-8")
        os.replace(tmp, path)

    signal.signal(signal.SIGTERM, lambda *_: stop_flag.write_text("SIGTERM", encoding="utf-8"))
    start = time.time()
    write_json(state_path, {
        "worker": "autodl_cpu_collection_worker", "pid": os.getpid(), "started_at": now(),
        "repo": args.repo, "runtime": str(runtime), "drop_root": str(drop),
        "mode": "OFFLINE_DROP_ONLY_NO_ONLINE_ADAPTERS",
        "poll_seconds": args.poll_seconds, "disk_floor_gib": args.disk_floor_gib, "child_nice": 15,
        "online_adapters_enabled": 0, "authorized_online_sources": 0,
        "note": "Only files present under drop_root are processed by the Phase 8.0 monthly pipeline (synthetic/authorized offline files); no network collectors are enabled; GPU not used.",
    })
    cycle = 0
    last_drop_sig = None
    while True:
        if stop_flag.exists():
            break
        cycle += 1
        try:
            free_gib = shutil.disk_usage("/root/autodl-tmp").free / 2**30
        except Exception:
            free_gib = 0.0
        drop_files = sorted(str(p.relative_to(drop)).replace("\\", "/") for p in drop.rglob("*") if p.is_file())
        sig = [{"path": rel, "size": (drop / rel).stat().st_size, "mtime": int((drop / rel).stat().st_mtime)} for rel in drop_files]
        if free_gib < args.disk_floor_gib:
            rec = {"cycle": cycle, "ts": now(), "action": "SKIP_DISK_FLOOR", "free_gib": round(free_gib, 2)}
        elif sig == last_drop_sig and cycle > 1:
            rec = {"cycle": cycle, "ts": now(), "action": "IDLE_UNCHANGED_DROP", "drop_files": len(drop_files), "free_gib": round(free_gib, 2)}
        else:
            cmd = ["nice", "-n", "15", args.python, str(Path(args.repo) / "scripts" / "collection_cli.py"), "run-monthly",
                   "--runtime", str(runtime), "--drop-root", str(drop)]
            t0 = time.time()
            try:
                pr = subprocess.run(cmd, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True, timeout=args.max_run_seconds,
                                    env={**os.environ, "PYTHONIOENCODING": "utf-8", "PYTHONDONTWRITEBYTECODE": "1"})
                rc = pr.returncode
                out = pr.stdout[-1200:]
            except subprocess.TimeoutExpired:
                rc = -9
                out = "TIMEOUT"
            last_status = last_run = last_release = None
            stats = None
            pstate_path = runtime / "pipeline_state.json"
            if pstate_path.exists():
                try:
                    ps = json.loads(pstate_path.read_text(encoding="utf-8"))
                    last_status = ps.get("last_run_status")
                    last_run = ps.get("last_run")
                    last_release = ps.get("last_release")
                    if ps.get("runs"):
                        stats = ps["runs"][-1].get("stats")
                except Exception:
                    pass
            rec = {"cycle": cycle, "ts": now(), "action": "RUN_MONTHLY", "rc": rc, "status": last_status, "run_id": last_run,
                   "last_release": last_release, "stats": stats, "elapsed_s": round(time.time() - t0, 2),
                   "free_gib": round(free_gib, 2), "stdout_tail": out[-500:]}
            last_drop_sig = sig
        with cyc_path.open("a", encoding="utf-8") as f:
            f.write(json.dumps(rec, ensure_ascii=False) + "\n")
        write_json(hb_path, {"ts": now(), "cycle": cycle, "pid": os.getpid(), "last_action": rec.get("action"),
                             "last_status": rec.get("status"), "free_gib": round(free_gib, 2), "uptime_s": round(time.time() - start, 1)})
        print(json.dumps({k: rec.get(k) for k in ("cycle", "action", "rc", "status", "run_id", "stats", "elapsed_s")}, ensure_ascii=False), flush=True)
        if args.max_cycles and cycle >= args.max_cycles:
            break
        for _ in range(max(1, args.poll_seconds // 5)):
            if stop_flag.exists():
                break
            time.sleep(5)
    write_json(hb_path, {"ts": now(), "cycle": cycle, "pid": os.getpid(), "last_action": "STOPPED", "uptime_s": round(time.time() - start, 1)})
    print("WORKER_STOPPED", cycle, flush=True)


if __name__ == "__main__":
    main()
