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

for _p in (
    "/home/ubuntu/rads_phase90_code_v2/data-pipeline/src",
    "/root/autodl-tmp/p93_persistent/home_ubuntu/rads_phase90_code_v2/data-pipeline/src",
    "/ssd/rads_phase92_code",
    "/root/autodl-tmp/p93_persistent/ssd/rads_phase92_code",
    "/ssd/rads_phase91/deep_code",
):
    import os as _os
    if _os.path.isdir(_p) and _p not in sys.path:
        sys.path.insert(0, _p)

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
    last_ds_prep = 0.0
    ds_prep_last_result = None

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
            try:
                import p95_source_expansion as _SX
                r_sx_full = _SX.tick(con, t0, MSG_MOD.build_list_task_spec)
                _SX.write_status_file(WORK, r_sx_full)
                r_sx = {"counts_by_status": r_sx_full.get("counts_by_status"), "verified_enrolled_count": r_sx_full.get("verified_enrolled_count")}
            except Exception as _ex_sx:
                r_sx = {"error": f"{type(_ex_sx).__name__}: {str(_ex_sx)[:180]}"}
            r_bal = S.maintain_band_balance(con, t0)
            r_ledger = None
            r_heal = None
            try:
                import p10_source_health_and_ledger as _HL
                r_ledger = _HL.run_ledger_tick(con, t0)
                r_heal = _HL.run_self_healing_checks(con, t0)
            except Exception as _ex_hl:
                r_heal = {"error": f"{type(_ex_hl).__name__}: {str(_ex_hl)[:180]}"}
            r_ds_prep = None
            if t0 - last_ds_prep >= 1800.0:
                try:
                    import p10_ds_consumption_prep as _DS
                    snap_root = Path("/root/autodl-tmp/p93_persistent/phase9_final_snapshot_20261223T181727Z")
                    prep_root = Path("/root/autodl-tmp/p93_persistent/phase10_runtime/p10_consumption_prep/batches")
                    st_path = Path("/root/autodl-tmp/p93_persistent/phase10_runtime/p10_consumption_prep_state.json")
                    prep_root.parent.mkdir(parents=True, exist_ok=True)
                    today_bj_s = time.strftime("%Y-%m-%d", time.gmtime(t0 + 8 * 3600))
                    _raw_ds = _DS.package_new_online_candidates_once(
                        str(db_path), str(st_path), str(prep_root),
                        batch_size=100, today_bj=today_bj_s, max_rows=4000, snapshot_root=str(snap_root),
                    ) or {}
                    r_ds_prep = {k: v for k, v in _raw_ds.items() if not isinstance(v, (list, dict)) or len(str(v)) < 200}
                    try:
                        import p10_online_cross_source_bridge as _OB
                        _br = _OB.build_bridge(str(db_path), "/root/autodl-tmp/p93_persistent/phase10_runtime/p10_online_cross_source_bridge")
                        r_ds_prep["online_bridge_label_primaries"] = _br.get("online_distinct_label_primary_targets_after_bridge")
                        r_ds_prep["online_bridge_dups_mapped"] = _br.get("cross_source_or_multilink_duplicate_rows_in_bridge")
                    except Exception as _ex_br:
                        r_ds_prep["online_bridge_error"] = f"{type(_ex_br).__name__}: {str(_ex_br)[:120]}"
                    ds_prep_last_result = r_ds_prep
                    last_ds_prep = t0
                except Exception as _ex_ds:
                    ds_prep_last_result = {"error": f"{type(_ex_ds).__name__}: {str(_ex_ds)[:180]}"}
                    last_ds_prep = t0
                r_ds_prep = ds_prep_last_result
            else:
                r_ds_prep = ds_prep_last_result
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
                "oneoff": r_one, "band_balance": r_bal, "source_expansion": r_sx, "ledger": r_ledger, "self_healing": r_heal, "ds_consumption_prep": r_ds_prep, "counters": counters,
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
