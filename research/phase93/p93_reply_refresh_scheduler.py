"""Daemon scheduler for periodic reply refresh (ZERO network I/O; writes SQLite queue rows only)."""
from __future__ import annotations

import json
import os
import signal
import sqlite3
import sys
import time
from pathlib import Path

sys.path.insert(0, "/ssd/rads_phase91/deep_code")
import p93_reply_refresh as RR  # noqa: E402

WORK = Path("/ssd/rads_phase91/online_crawl")
STOP_FILE = WORK / "STOP_REPLY_REFRESH_SCHEDULER"
INTERVAL_S = 600.0


def main() -> None:
    try:
        os.nice(19)
    except Exception:
        pass
    stop_flag = {"stop": False}

    def on_term(signum, frame):
        stop_flag["stop"] = True

    signal.signal(signal.SIGTERM, on_term)
    signal.signal(signal.SIGINT, on_term)
    WORK.mkdir(parents=True, exist_ok=True)
    db_path = WORK / "crawl_state.sqlite"

    while not stop_flag["stop"] and not STOP_FILE.exists():
        res = {}
        try:
            con = sqlite3.connect(str(db_path), timeout=30)
            con.execute("PRAGMA journal_mode=WAL")
            con.execute("PRAGMA busy_timeout=30000")
            res = RR.enqueue_due_reply_refreshes(con, now=time.time())
            con.close()
            hb = {"at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()), "state": "RUNNING", "last_cycle": res}
            tmp = WORK / "REPLY_REFRESH_HEARTBEAT.json.tmp"
            tmp.write_text(json.dumps(hb, ensure_ascii=False, indent=2), encoding="utf-8")
            os.replace(str(tmp), str(WORK / "REPLY_REFRESH_HEARTBEAT.json"))
        except Exception as e:
            (WORK / "REPLY_REFRESH_ERROR.txt").write_text(f"{time.strftime('%Y-%m-%dT%H:%M:%SZ', time.gmtime())} {type(e).__name__}: {str(e)[:200]}", encoding="utf-8")
        end = time.monotonic() + INTERVAL_S
        while not stop_flag["stop"] and not STOP_FILE.exists() and time.monotonic() < end:
            time.sleep(1.0)


if __name__ == "__main__":
    main()
