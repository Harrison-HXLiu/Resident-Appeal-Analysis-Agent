# -*- coding: utf-8 -*-
import sqlite3
import time
import p94_scheduler_core as S


def test_chain_next_due_delay_prioritizes_recent_h2_and_stops_120s_rewalk():
    assert S.INTERVAL_EXHAUSTED_NEW_S == 4 * 3600.0
    assert S.INTERVAL_WEAK_NEW_S == 2 * 3600.0
    assert S._chain_next_due_delay("s_q4", "PAGINATING", 500, 0, True, {"s_q4"}) == 1200.0
    assert S._chain_next_due_delay("s_ex", "EXHAUSTED_PAGES_DONE", 500, 0, True, set()) == 4 * 3600.0
    assert S._chain_next_due_delay("s_cur", "PAGINATING", 500, 0, True, set()) == 2 * 3600.0
    assert S._chain_next_due_delay("s_new", "PAGINATING", 500, 0, False, set()) > 0


def test_h2_refresh_source_set_requires_3_h2_landings_in_24h():
    con = sqlite3.connect(":memory:")
    con.execute("CREATE TABLE msg_records (msg_source_key TEXT, first_saved_at TEXT, in_clean_candidates INTEGER, in_historical INTEGER, post_date TEXT)")
    now = time.time()
    cut_now = S.utc_iso(now)
    cut_old = S.utc_iso(now - 25 * 3600)
    for _ in range(3):
        con.execute("INSERT INTO msg_records VALUES (?, ?, 1, 0, ?)", ("s_h2", cut_now, "2026-08-01"))
        con.execute("INSERT INTO msg_records VALUES (?, ?, 1, 0, ?)", ("s_h1", cut_now, "2026-03-01"))
    for _ in range(4):
        con.execute("INSERT INTO msg_records VALUES (?, ?, 1, 0, ?)", ("s_oldh2", cut_old, "2026-08-01"))
    got = S._h2_refresh_source_set(con, now)
    assert got == {"s_h2"}, got
    con.close()
