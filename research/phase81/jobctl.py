#!/usr/bin/env python3
"""Detached job manager for AutoDL (tmux-equivalent): submit/list/status/logs.
Jobs survive SSH disconnect; rc + log + pid state stored under /root/autodl-tmp/rads/control/jobs.
"""
from __future__ import annotations

import argparse
import json
import os
import subprocess
import sys
import time
from pathlib import Path

RAD = Path(os.environ.get("RAD_ROOT", "/root/autodl-tmp/rads"))
JOBS = RAD / "control/jobs"
LOGS = RAD / "logs/jobs"
ENV = "/root/rads_env.sh"


def pid_alive(pid: int) -> bool:
    try:
        os.kill(pid, 0)
        return True
    except OSError:
        return False


def load_meta(name: str):
    p = JOBS / f"{name}.json"
    return json.load(open(p, encoding="utf-8")) if p.exists() else None


def save_meta(name: str, meta: dict):
    JOBS.mkdir(parents=True, exist_ok=True)
    tmp = JOBS / f"{name}.json.tmp"
    json.dump(meta, open(tmp, "w", encoding="utf-8"), ensure_ascii=False, indent=2)
    os.replace(tmp, JOBS / f"{name}.json")


def cmd_submit(args):
    name = args.name
    JOBS.mkdir(parents=True, exist_ok=True)
    LOGS.mkdir(parents=True, exist_ok=True)
    old = load_meta(name)
    if old and old.get("pid") and pid_alive(old["pid"]):
        print(f"ALREADY_RUNNING name={name} pid={old['pid']}")
        return 2
    log = LOGS / f"{name}.log"
    rcfile = JOBS / f"{name}.rc"
    script = JOBS / f"{name}.cmd.sh"
    cmd = " ".join(args.cmd) if args.cmd and args.cmd[0] != "--" else " ".join(args.cmd[1:])
    body = f"""#!/bin/bash
source {ENV}
export HF_HUB_OFFLINE=1
export PYTORCH_CUDA_ALLOC_CONF=expandable_segments:True
{cmd}
rc=$?
echo $rc > '{rcfile}.tmp' && mv '{rcfile}.tmp' '{rcfile}'
exit $rc
"""
    script.write_text(body, encoding="utf-8")
    os.chmod(script, 0o700)
    with open(log, "ab") as lf:
        lf.write(f"\n===== JOB {name} START {time.strftime('%Y-%m-%d %H:%M:%S')} =====\n".encode())
        lf.flush()
        p = subprocess.Popen(["bash", str(script)], stdin=subprocess.DEVNULL, stdout=lf, stderr=subprocess.STDOUT,
                             start_new_session=True, close_fds=True)
    meta = {"name": name, "pid": p.pid, "cmd": cmd, "log": str(log), "rcfile": str(rcfile), "script": str(script),
            "submitted_at": time.strftime("%Y-%m-%d %H:%M:%S")}
    save_meta(name, meta)
    print(f"SUBMITTED name={name} pid={p.pid} log={log}")
    return 0


def cmd_status(args):
    for name in ([args.name] if args.name else sorted(p.stem for p in JOBS.glob("*.json"))):
        m = load_meta(name)
        if not m:
            print(f"{name}: NOT_FOUND"); continue
        alive = pid_alive(m["pid"]) if m.get("pid") else False
        rcfile = Path(m.get("rcfile", JOBS / f"{name}.rc"))
        rc = rcfile.read_text().strip() if rcfile.exists() else None
        status = "RUNNING" if alive else ("EXITED rc=" + str(rc) if rc is not None else "STOPPED_NO_RC")
        print(f"{name}: {status} pid={m.get('pid')} started={m.get('submitted_at')} cmd={m.get('cmd')}")
        if args.tail:
            log = Path(m["log"])
            if log.exists():
                lines = log.read_text(encoding="utf-8", errors="replace").splitlines()[-args.tail:]
                for l in lines:
                    print("  |", l)
    return 0


def main():
    ap = argparse.ArgumentParser()
    sub = ap.add_subparsers(dest="action", required=True)
    s = sub.add_parser("submit"); s.add_argument("name"); s.add_argument("cmd", nargs=argparse.REMAINDER)
    s = sub.add_parser("status"); s.add_argument("name", nargs="?"); s.add_argument("--tail", type=int, default=0)
    args = ap.parse_args()
    if args.action == "submit":
        sys.exit(cmd_submit(args))
    if args.action == "status":
        sys.exit(cmd_status(args))


if __name__ == "__main__":
    main()
