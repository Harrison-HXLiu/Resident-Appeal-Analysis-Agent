# -*- coding: utf-8 -*-
"""Idempotent background git push synchronizer with Windows mutex. Exits once remote HEAD == local HEAD."""
import ctypes
import json
import subprocess
import time
from pathlib import Path

m = ctypes.windll.kernel32.CreateMutexW(None, False, "Local\\RADS_P10_GitPushSync_Mutex_v1")
if ctypes.windll.kernel32.GetLastError() == 183:
    raise SystemExit(0)

REPO = r"E:\居民政治诉求分析AGENT\02_ACTIVE\phase91_data_quality_collection\repo"
BRANCH = "research/phase10-2026-data-supplement"
ST_P = Path(r"E:\居民政治诉求分析AGENT\02_ACTIVE\phase10_2026_research\outputs\持续强化台账\git_push_sync_status.json")
NO_WIN = getattr(subprocess, "CREATE_NO_WINDOW", 0x08000000)


def run(args, timeout=120):
    return subprocess.run(args, capture_output=True, text=True, timeout=timeout, creationflags=NO_WIN)


for attempt in range(1, 13):
    local_head = run(["git", "-C", REPO, "rev-parse", "HEAD"], 30).stdout.strip()
    ls = run(["git", "-C", REPO, "ls-remote", "origin", BRANCH], 60)
    remote_head = (ls.stdout.split()[0] if ls.returncode == 0 and ls.stdout.strip() else None)
    if remote_head == local_head and remote_head:
        ST_P.write_text(json.dumps({"state": "SYNCED_AND_EXITED", "attempt": attempt, "local_head": local_head, "remote_head": remote_head, "ts_utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())}, ensure_ascii=False, indent=2), encoding="utf-8")
        break
    p = run(["git", "-C", REPO, "push", "origin", BRANCH], 120)
    time.sleep(8)
    ls2 = run(["git", "-C", REPO, "ls-remote", "origin", BRANCH], 60)
    remote_after = (ls2.stdout.split()[0] if ls2.returncode == 0 and ls2.stdout.strip() else None)
    in_sync = bool(remote_after == local_head and remote_after)
    ST_P.write_text(json.dumps({"state": "SYNCED_AND_EXITED" if in_sync else "RETRY_SCHEDULED", "attempt": attempt, "push_rc": p.returncode, "local_head": local_head, "remote_head_after": remote_after, "ts_utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())}, ensure_ascii=False, indent=2), encoding="utf-8")
    if in_sync:
        break
    if attempt < 12:
        time.sleep(300)
