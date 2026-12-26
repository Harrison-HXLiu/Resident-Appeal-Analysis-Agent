# -*- coding: utf-8 -*-
import sqlite3, time
import p94_scheduler_core as S


def test_cityid_backfill_only_null_records_and_respects_interval(tmp_path):
    con = sqlite3.connect(":memory:")
    con.row_factory = sqlite3.Row
    S.ensure_schema(con)
    con.execute("CREATE TABLE msg_source_cfg (source_key TEXT PRIMARY KEY, city_id TEXT)")
    con.execute("CREATE TABLE msg_records (record_id TEXT PRIMARY KEY, msg_source_key TEXT, city_id TEXT)")
    con.executemany("INSERT INTO msg_source_cfg VALUES (?,?)", [("s1", "210300"), ("s2", "")])
    con.executemany("INSERT INTO msg_records VALUES (?,?,?)", [("r1", "s1", None), ("r2", "s1", "999999"), ("r3", "s2", None)])
    now = time.time()
    n = S._backfill_missing_record_city_id(con, now, force=True)
    assert n == 1
    vals = dict(con.execute("SELECT record_id, city_id FROM msg_records").fetchall())
    assert vals == {"r1": "210300", "r2": "999999", "r3": None}
    con.execute("INSERT INTO msg_records VALUES ('r4', 's1', NULL)")
    assert S._backfill_missing_record_city_id(con, now + 10.0) == 0
    assert S._backfill_missing_record_city_id(con, now + 310.0) == 1
    con.close()
