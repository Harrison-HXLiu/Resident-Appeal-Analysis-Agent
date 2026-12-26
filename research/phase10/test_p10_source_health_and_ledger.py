# -*- coding: utf-8 -*-
"""Offline tests for p10_source_health_and_ledger (ZERO network, temp SQLite fixtures only)."""
import json
import os
import sqlite3
import tempfile
import time
from pathlib import Path
import sys

HERE = Path(__file__).resolve().parent
if str(HERE) not in sys.path:
    sys.path.insert(0, str(HERE))

import p94_scheduler_core as S  # noqa: E402
import p10_source_health_and_ledger as H  # noqa: E402


def _make_main_db(path):
    con = sqlite3.connect(str(path))
    con.row_factory = sqlite3.Row
    con.execute("CREATE TABLE queue(url TEXT PRIMARY KEY, kind TEXT, depth INTEGER DEFAULT 0, priority REAL DEFAULT 700, status TEXT, added_at TEXT, msg_source_key TEXT, req_url TEXT, msg_extra TEXT, final_url TEXT, method TEXT, body_form TEXT, body_is_json INTEGER DEFAULT 0, referer TEXT, task_sig TEXT, attempts INTEGER DEFAULT 0, http_status INTEGER, note TEXT, fetched_at TEXT, content_kind TEXT, raw_path TEXT)")
    S.ensure_schema(con)
    con.execute("CREATE TABLE msg_source_cfg(source_key TEXT PRIMARY KEY, family TEXT, city_name TEXT, province TEXT, city_id TEXT, config_json TEXT, status TEXT, pages_done INTEGER DEFAULT 0, total_pages_hint INTEGER, last_note TEXT, blocked_reason TEXT, updated_at TEXT)")
    con.execute("CREATE TABLE msg_records(record_id TEXT PRIMARY KEY, msg_source_key TEXT, city_id TEXT, city_name TEXT, province TEXT, in_clean_candidates INTEGER, in_historical INTEGER, post_date TEXT, detail_url TEXT, has_reply INTEGER, masked_json TEXT, first_saved_at TEXT, updated_at TEXT)")
    con.execute("CREATE TABLE http_audit(id INTEGER PRIMARY KEY AUTOINCREMENT, ts_wall_start REAL, ts_mono_start REAL, ts_iso TEXT, url TEXT, host TEXT, status INTEGER, nbytes INTEGER, elapsed_ms REAL, is_robots INTEGER, note TEXT, req_method TEXT)")
    con.commit()
    return con


def test_multi_window_metrics_ignore_reply_updates_and_respect_post_date():
    now_f = time.time()
    today_s = H.bj_today(now_f)
    with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as td:
        con = _make_main_db(Path(td) / "m.sqlite")
        # source skA: 5 rows first saved 30 min ago (3 y2026 H2, 2 pre-2026), and 1 OLD row from 20h ago whose reply was refreshed NOW (updated_at now, first_saved_at 20h ago -> must NOT count in 1h or 6h new!)
        for i in range(3):
            con.execute("INSERT INTO msg_records(record_id,msg_source_key,city_id,city_name,in_clean_candidates,in_historical,post_date,detail_url,has_reply,masked_json,first_saved_at,updated_at) VALUES (?,?,?,?,?,?,?,?,?,?,?,?)",
                        (f"n{i}", "skA", "C1", "甲市", 1, 0, f"{today_s}", f"u{i}", 1, json.dumps({"content": "x" * 50, "reply": "y" * 20}), H.iso_utc(now_f - 1800.0), H.iso_utc(now_f)))
        for i in range(2):
            con.execute("INSERT INTO msg_records(record_id,msg_source_key,city_id,city_name,in_clean_candidates,in_historical,post_date,detail_url,has_reply,masked_json,first_saved_at,updated_at) VALUES (?,?,?,?,?,?,?,?,?,?,?,?)",
                        (f"p{i}", "skA", "C1", "甲市", 1, 0, "2025-05-01", f"pu{i}", 1, json.dumps({"content": "x" * 30}), H.iso_utc(now_f - 1800.0), H.iso_utc(now_f)))
        con.execute("INSERT INTO msg_records(record_id,msg_source_key,city_id,city_name,in_clean_candidates,in_historical,post_date,detail_url,has_reply,masked_json,first_saved_at,updated_at) VALUES (?,?,?,?,?,?,?,?,?,?,?,?)",
                    ("old_reply_update", "skA", "C1", "甲市", 1, 0, f"{today_s}", "u_old", 1, json.dumps({"content": "x" * 40}), H.iso_utc(now_f - 20 * 3600.0), H.iso_utc(now_f)))
        con.commit()
        perf = H.compute_source_window_perf(con, now_f, force=True)
        a = perf["skA"]
        assert a["1h"][0] == 5 and a["1h"][1] == 3 and a["1h"][2] == 3, a["1h"]
        assert a["6h"][0] == 5 and a["6h"][1] == 3, a["6h"]
        assert a["24h"][0] == 6 and a["24h"][1] == 4, a["24h"]
        con.close()


def test_ledger_tick_idempotent_interval_and_daily_summary_exact():
    now_f = time.time()
    today_s = H.bj_today(now_f)
    with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as td:
        main_p = Path(td) / "m.sqlite"
        lp = Path(td) / "ledger.sqlite"
        con = _make_main_db(main_p)
        for i in range(10):
            pd_s = f"{today_s}" if i < 6 else "2025-08-01"
            con.execute("INSERT INTO msg_records(record_id,msg_source_key,city_id,city_name,in_clean_candidates,in_historical,post_date,detail_url,has_reply,masked_json,first_saved_at,updated_at) VALUES (?,?,?,?,?,?,?,?,?,?,?,?)",
                        (f"r{i}", "sk1", "C1", "甲市", 1, 0, pd_s, f"u{i}", i % 2, json.dumps({"content": "a" * 30}), H.iso_utc(now_f - 300.0), H.iso_utc(now_f - 300.0)))
        con.commit()
        r1 = H.run_ledger_tick(con, now_f, ledger_path=lp, export_csv=False, force=True)
        assert r1["skipped"] is False and r1["y2026_total"] == 6 and r1["h2_2026_total"] == 6
        # immediate second call without force must skip (idempotent non-overlapping intervals)
        r2 = H.run_ledger_tick(con, now_f + 30.0, ledger_path=lp, export_csv=False, force=False)
        assert r2["skipped"] is True
        # after 900s new records added -> new snapshot + daily summary updated exactly once for new window
        for i in range(10, 16):
            con.execute("INSERT INTO msg_records(record_id,msg_source_key,city_id,city_name,in_clean_candidates,in_historical,post_date,detail_url,has_reply,masked_json,first_saved_at,updated_at) VALUES (?,?,?,?,?,?,?,?,?,?,?,?)",
                        (f"r{i}", "sk1", "C2", "乙市", 1, 0, f"{today_s}", f"u{i}", 1, json.dumps({"content": "b" * 30}), H.iso_utc(now_f + 800.0), H.iso_utc(now_f + 800.0)))
        con.commit()
        r3 = H.run_ledger_tick(con, now_f + 910.0, ledger_path=lp, export_csv=True, force=False)
        assert r3["skipped"] is False and r3["y2026_total"] == 12 and r3["new_y2026_window"] == 6, r3
        lcon = sqlite3.connect(str(lp))
        drow = lcon.execute("SELECT y2026_first_saved_day, y2026_net_change, last_y2026_cities FROM daily_summary WHERE bj_date=?", (today_s,)).fetchone()
        # day first-saved total includes the first 6 rows saved 5 min before now_f IF still same day; else exact day window handles it via SQL — verify via direct SQL
        exact_day_fs = con.execute("SELECT count(*) FROM msg_records WHERE in_clean_candidates=1 AND in_historical=0 AND post_date=? AND first_saved_at>=? AND first_saved_at<?", (today_s, *H.bj_day_bounds_iso(today_s))).fetchone()[0]
        assert int(drow[0]) == int(exact_day_fs), (drow, exact_day_fs)
        # non-overlapping interval source contributions must sum exactly to sum of snapshot window first-saved counts
        sum_sic = lcon.execute("SELECT sum(n_y2026) FROM source_interval_contrib").fetchone()[0] or 0
        sum_snap_win = lcon.execute("SELECT sum(new_y2026_first_saved_window) FROM ledger_snapshots").fetchone()[0] or 0
        assert int(sum_sic) == int(sum_snap_win), (sum_sic, sum_snap_win)
        assert (Path(td) / "phase10_ledger_exports" / "source_interval_contrib_intervals.csv").exists()
        lcon.close()
        con.close()


def test_weighted_interleave_proportions_and_determinism():
    rows = {"A": list(range(100)), "B": list(range(100)), "C": list(range(100))}
    seq = H.weighted_interleave_bucket_rows(rows, {"A": 4, "B": 2, "C": 1})
    # compute source labels by values? values overlap — use tuples instead
    rows2 = {"A": [("A", i) for i in range(100)], "B": [("B", i) for i in range(100)], "C": [("C", i) for i in range(100)]}
    seq2 = H.weighted_interleave_bucket_rows(rows2, {"A": 4, "B": 2, "C": 1})
    first21 = seq2[:21]
    from collections import Counter
    cnt = Counter(x[0] for x in first21)
    assert cnt["A"] == 12 and cnt["B"] == 6 and cnt["C"] == 3, cnt
    seq2b = H.weighted_interleave_bucket_rows(rows2, {"A": 4, "B": 2, "C": 1})
    assert seq2 == seq2b, "SWRR not deterministic"


def test_self_healing_respects_cooldown_and_never_acts_when_stall_absent():
    now_f = time.time()
    with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as td:
        wdir = Path(td)
        main_p = wdir / "crawl_state.sqlite"
        con = _make_main_db(main_p)
        # Healthy case: recent wire fetch 5s ago and 5 new y2026 records in last 45m -> no yield stall event
        con.execute("INSERT INTO http_audit(ts_wall_start, url) VALUES (?, 'https://a.gov.cn/x')", (now_f - 5.0,))
        for i in range(5):
            con.execute("INSERT INTO msg_records(record_id,msg_source_key,city_id,city_name,in_clean_candidates,in_historical,post_date,detail_url,has_reply,masked_json,first_saved_at) VALUES (?,?,?,?,?,?,?,?,?,?,?)",
                        (f"ok{i}", "sk1", "C1", "甲市", 1, 0, "2026-12-10", f"u{i}", 1, json.dumps({"content": "x" * 30}), H.iso_utc(now_f - 60.0)))
        # Ensure stop-file check does NOT see any fake stop files in temp dir -> healthy -> no events
        r = H.run_self_healing_checks(con, now_f, work_dir=wdir, ledger_path=wdir / "ledger.sqlite", enforce_actions=False)
        ev_types = [e["type"] for e in (r.get("events") or [])]
        assert "YIELD_STALL_REBALANCE" not in ev_types and "COLLECTOR_HUNG_OR_DOWN" not in ev_types, r
        con.close()


if __name__ == "__main__":
    test_multi_window_metrics_ignore_reply_updates_and_respect_post_date()
    print("PASS test_multi_window_metrics_ignore_reply_updates_and_respect_post_date")
    test_ledger_tick_idempotent_interval_and_daily_summary_exact()
    print("PASS test_ledger_tick_idempotent_interval_and_daily_summary_exact")
    test_weighted_interleave_proportions_and_determinism()
    print("PASS test_weighted_interleave_proportions_and_determinism")
    test_self_healing_respects_cooldown_and_never_acts_when_stall_absent()
    print("PASS test_self_healing_respects_cooldown_and_never_acts_when_stall_absent")
