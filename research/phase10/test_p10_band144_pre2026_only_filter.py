# -*- coding: utf-8 -*-
"""Offline tests: Band 144 excludes pre-2026-only list producers (>=20 clean 6h, 0 2026) and favors proven 2026 lists. ZERO network."""
import json
import sqlite3
import sys
import time
from pathlib import Path

HERE = Path(__file__).resolve().parent
if str(HERE) not in sys.path:
    sys.path.insert(0, str(HERE))

import p94_scheduler_core as S  # noqa: E402


def test_band144_excludes_pre2026_only_lists_and_boosts_proven_2026_lists():
    con = sqlite3.connect(":memory:")
    con.row_factory = sqlite3.Row
    now_ts = time.time()
    now_iso = S.utc_iso(now_ts)
    con.execute("CREATE TABLE host_block(host TEXT PRIMARY KEY, blocked_until_epoch REAL, reason TEXT, created_at TEXT)")
    con.execute("CREATE TABLE queue(url TEXT PRIMARY KEY, kind TEXT, depth INTEGER DEFAULT 0, priority REAL DEFAULT 700, status TEXT, added_at TEXT, msg_source_key TEXT, req_url TEXT, msg_extra TEXT, final_url TEXT, method TEXT, body_form TEXT, body_is_json INTEGER DEFAULT 0, referer TEXT, task_sig TEXT, attempts INTEGER DEFAULT 0, http_status INTEGER, note TEXT, fetched_at TEXT, content_kind TEXT, raw_path TEXT)")
    S.ensure_schema(con)
    con.execute("CREATE TABLE msg_source_cfg(source_key TEXT PRIMARY KEY, family TEXT, city_name TEXT, province TEXT, city_id TEXT, config_json TEXT, status TEXT)")
    con.execute("CREATE TABLE msg_records(record_id TEXT PRIMARY KEY, msg_source_key TEXT, city_id TEXT, city_name TEXT, province TEXT, in_clean_candidates INTEGER, in_historical INTEGER, post_date TEXT, detail_url TEXT, has_reply INTEGER, masked_json TEXT, first_saved_at TEXT)")

    # A: pre-2026-only producer with 25 pre-2026 clean first-saved rows in last 2h and nonzero new_clean in list notes
    con.execute("INSERT INTO msg_source_cfg(source_key,family,city_name,province,city_id,config_json,status) VALUES (?,?,?,?,?,?,?)",
                ('pre_only', 'igi', '某市', '某省', '100001', json.dumps({"priority_2026_source": True}), 'PAGINATING'))
    for i in range(25):
        con.execute("INSERT INTO msg_records(record_id,msg_source_key,in_clean_candidates,in_historical,post_date,first_saved_at) VALUES (?,?,1,0,?,?)",
                    (f"pr{i}", "pre_only", "2025-05-10", now_iso))
    pre_urls = []
    for i in range(4):
        u = f"https://pre.gov.cn/l{i}"
        pre_urls.append(u)
        con.execute("INSERT INTO queue(url,kind,status,priority,added_at,msg_source_key,msg_extra,note,fetched_at) VALUES (?,?,?,?,?,?,?,?,?)",
                    (u, "msg_list", "PENDING" if i < 3 else "DONE_MSG_LIST", 700.0, f"p{i}", "pre_only", json.dumps({"page": i + 1, "p94_cat": "history_backfill"}), json.dumps({"new_clean": 2, "detail_enqueued": 0}) if i == 3 else None, now_iso if i == 3 else None))

    # B: proven 2026 producer with 15 H2-2026 clean first-saved rows in last 6h
    con.execute("INSERT INTO msg_source_cfg(source_key,family,city_name,province,city_id,config_json,status) VALUES ('good26','json_mapped','乙市','乙省','100002','{}','PAGINATING')")
    for i in range(15):
        con.execute("INSERT INTO msg_records(record_id,msg_source_key,in_clean_candidates,in_historical,post_date,first_saved_at) VALUES (?,?,1,0,?,?)",
                    (f"g{i}", "good26", "2026-10-05", now_iso))
    good_urls = []
    for i in range(4):
        u = f"https://good.gov.cn/l{i}"
        good_urls.append(u)
        con.execute("INSERT INTO queue(url,kind,status,priority,added_at,msg_source_key,msg_extra) VALUES (?,?,?,?,?,?,?)",
                    (u, "msg_list", "PENDING", 700.0, f"g{i}", "good26", json.dumps({"page": i + 1})))

    # C: small-sample pre-2026 source (only 3 pre-2026 rows < 20 threshold) must NOT be zeroed by new filter (keeps 722)
    con.execute("INSERT INTO msg_source_cfg(source_key,family,city_name,province,city_id,config_json,status) VALUES (?,?,?,?,?,?,?)",
                ('small_pre', 'json_mapped', '丙市', '丙省', '100003', json.dumps({"priority_2026_source": True}), 'PAGINATING'))
    for i in range(3):
        con.execute("INSERT INTO msg_records(record_id,msg_source_key,in_clean_candidates,in_historical,post_date,first_saved_at) VALUES (?,?,1,0,?,?)",
                    (f"s{i}", "small_pre", "2025-03-01", now_iso))
    small_url = "https://small.gov.cn/l0"
    con.execute("INSERT INTO queue(url,kind,status,priority,added_at,msg_source_key,msg_extra) VALUES (?,?,?,?,?,?,?)",
                (small_url, "msg_list", "PENDING", 700.0, "s0", "small_pre", json.dumps({"page": 1})))
    con.commit()

    S.maintain_band_balance(con, now=now_ts)

    prio_pre = con.execute("SELECT COUNT(*) FROM queue WHERE msg_source_key='pre_only' AND kind='msg_list' AND priority>=720.0").fetchone()[0]
    tag_pre = con.execute("SELECT COUNT(*) FROM p94_band_members m JOIN queue q ON q.url=m.queue_url WHERE m.category='prio_2026_list' AND q.msg_source_key='pre_only'").fetchone()[0]
    assert prio_pre == 0 and tag_pre == 0, f"pre-2026-only source leaked into Band 144: prio={prio_pre} tag={tag_pre}"

    good_rows = con.execute("SELECT url, priority FROM queue WHERE msg_source_key='good26' AND kind='msg_list' AND status='PENDING'").fetchall()
    assert len(good_rows) >= 3 and all(abs(float(r[1]) - 724.5) < 1e-6 for r in good_rows), f"proven Q4-2026 lists should be 724.5: {good_rows}"

    small_p = con.execute("SELECT priority FROM queue WHERE url=?", (small_url,)).fetchone()[0]
    assert abs(float(small_p) - 722.0) < 1e-6, f"small-sample source should keep exploration 722, got {small_p}"
    con.close()
