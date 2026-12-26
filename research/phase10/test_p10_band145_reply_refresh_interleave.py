# -*- coding: utf-8 -*-
"""Offline test: Band 145 bounded reply-refresh interleave prevents starvation without exceeding 10% (ZERO network)."""
import sqlite3
import types
import sys
from pathlib import Path

HERE = Path(__file__).resolve().parent
if str(HERE) not in sys.path:
    sys.path.insert(0, str(HERE))

import official_global_collector_lab as GC  # noqa: E402


def test_band145_reply_refresh_bounded_interleave():
    assert GC.MIN_INTERVAL_S == 12.65
    con = sqlite3.connect(":memory:")
    con.row_factory = sqlite3.Row
    con.execute("CREATE TABLE queue(url TEXT PRIMARY KEY, kind TEXT, priority REAL, status TEXT, added_at TEXT, msg_source_key TEXT)")
    con.execute("CREATE TABLE p94_band_members(queue_url TEXT PRIMARY KEY, band_no INTEGER, category TEXT, assigned_epoch REAL)")
    for i in range(60):
        u = f"https://d{i % 4}.gov.cn/detail/{i}"
        con.execute("INSERT INTO queue VALUES (?,?,?,?,?,?)", (u, "msg_detail", 725.0, "PENDING", f"d{i:04d}", f"sd{i % 4}"))
        con.execute("INSERT INTO p94_band_members VALUES (?,145,'prio_2026_detail',1.0)", (u,))
    for i in range(40):
        u = f"https://r{i % 3}.gov.cn/refresh/{i}"
        con.execute("INSERT INTO queue VALUES (?,?,?,?,?,?)", (u, "msg_reply_refresh", 725.0, "PENDING", f"r{i:04d}", f"sr{i % 3}"))
        con.execute("INSERT INTO p94_band_members VALUES (?,145,'reply_enrich',1.0)", (u,))
    con.commit()

    fake = types.SimpleNamespace(db=types.SimpleNamespace(con=con), _sched_turn=100, _band_last_picked={}, https_hosts=set())
    kinds = []
    for _ in range(400):
        row = GC.GlobalCollector._next_task_row(fake)
        if int(float(row["priority"]) // 5.0) == 145:
            kinds.append(row["kind"])
        if len(kinds) >= 200:
            break
    assert len(kinds) == 200
    rr_cnt = sum(1 for k in kinds if k == "msg_reply_refresh")
    assert 18 <= rr_cnt <= 22, f"expected ~10% reply refresh share (20/200), got {rr_cnt}"
    assert all(a != "msg_reply_refresh" or b != "msg_reply_refresh" for a, b in zip(kinds, kinds[1:])), "consecutive reply refresh picks observed"

    # When no reply refresh PENDING, every band 145 pick is msg_detail and no crash
    con.execute("UPDATE queue SET status='DONE_MSG_DETAIL' WHERE kind='msg_reply_refresh'")
    con.commit()
    fake2 = types.SimpleNamespace(db=types.SimpleNamespace(con=con), _sched_turn=500, _band_last_picked={}, https_hosts=set())
    kinds2 = []
    for _ in range(300):
        r = GC.GlobalCollector._next_task_row(fake2)
        if int(float(r["priority"]) // 5.0) == 145:
            kinds2.append(r["kind"])
        if len(kinds2) >= 30:
            break
    assert len(kinds2) == 30 and all(k == "msg_detail" for k in kinds2), kinds2
    con.close()


if __name__ == "__main__":
    test_band145_reply_refresh_bounded_interleave()
    print("PASS test_band145_reply_refresh_bounded_interleave")
