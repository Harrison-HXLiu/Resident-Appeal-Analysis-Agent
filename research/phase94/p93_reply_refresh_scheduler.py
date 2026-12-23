"""Phase 9.4 scheduler daemon (replaces Phase 9.3 scheduler at same path so supervisord config is unchanged).

Runs every 20s (pure offline SQLite queue manager, ZERO network I/O):
- reply refresh cooldown/backoff/version state machine (reply refresh queue jobs completed & new due enqueued)
- boundary-limited forward incremental msg_list chains (replaces 6h page-1-only revisit blind spot)
- 3-band fair category-separated queue balance (reply_enrich / new_msg / 120s-sliced history_backfill vs stats_material)
- bounded one-off recovery probes (Jingdezhen network timeout retry, Linzhi https upgrade probe)
"""
from __future__ import annotations

import json
import os
import signal
import sqlite3
import sys
import time
from pathlib import Path

sys.path.insert(0, "/ssd/rads_phase91/deep_code")
sys.path.insert(0, "/ssd/rads_phase92_code")
sys.path.insert(0, "/home/ubuntu/rads_phase90_code_v2/data-pipeline/src")

import p92_message_collector as MSG_MOD  # noqa: E402  (module import only; build_list_task_spec is pure)
import p94_scheduler_core as S  # noqa: E402

WORK = Path("/ssd/rads_phase91/online_crawl")
STOP_FILE = WORK / "STOP_REPLY_REFRESH_SCHEDULER"
LOOP_S = 20.0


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
    last_prune = 0.0

    while not stop_flag["stop"] and not STOP_FILE.exists():
        t0 = time.time()
        try:
            con = sqlite3.connect(str(db_path), timeout=30)
            con.execute("PRAGMA journal_mode=WAL")
            con.execute("PRAGMA busy_timeout=30000")
            S.ensure_schema(con)

            r_fin = S.process_finished_reply_jobs(con, t0)
            r_front = S.process_frontier_jobs(con, MSG_MOD.build_list_task_spec, t0)
            r_rep_enq = S.enqueue_due_reply_refreshes_v4(con, t0)
            r_plan = S.plan_new_frontier_chains(con, MSG_MOD.build_list_task_spec, t0)
            r_one = S.seed_oneoff_repairs_once(con, MSG_MOD.build_list_task_spec, t0)
            r_bal = S.maintain_band_balance(con, t0)
            if t0 - last_prune > 3600.0:
                S.prune_scheduler_tables(con, t0)
                con.commit()
                last_prune = t0

            counters = {r[0]: int(r[1]) for r in con.execute("SELECT k, v FROM p94_scheduler_counters").fetchall()}
            con.close()

            hb = {
                "at": S.utc_iso(t0), "state": "RUNNING", "loop_s": LOOP_S,
                "finished_reply_jobs": r_fin, "frontier_progress": r_front,
                "reply_enqueued": r_rep_enq, "frontier_planned": r_plan,
                "oneoff": r_one, "band_balance": r_bal, "counters": counters,
            }
            tmp = WORK / "REPLY_REFRESH_HEARTBEAT.json.tmp"
            tmp.write_text(json.dumps(hb, ensure_ascii=False, indent=2), encoding="utf-8")
            os.replace(str(tmp), str(WORK / "REPLY_REFRESH_HEARTBEAT.json"))
        except Exception as e:
            import traceback
            (WORK / "REPLY_REFRESH_ERROR.txt").write_text(
                f"{S.utc_iso()} {type(e).__name__}: {str(e)[:300]}\n{traceback.format_exc()[-1200:]}", encoding="utf-8"
            )
        dt_s = time.time() - t0
        end = time.monotonic() + max(1.0, LOOP_S - dt_s)
        while not stop_flag["stop"] and not STOP_FILE.exists() and time.monotonic() < end:
            time.sleep(0.5)


if __name__ == "__main__":
    main()
