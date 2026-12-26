# -*- coding: utf-8 -*-
"""Offline test: list pages with nc=0 on list but detail_enqueued>0 keep frontier chain running (no 1h UNCERTAIN cooldown)."""
import json
import sqlite3
import sys
import time
from pathlib import Path

HERE = Path(__file__).resolve().parent
if str(HERE) not in sys.path:
    sys.path.insert(0, str(HERE))

import p94_scheduler_core as S  # noqa: E402
import p92_message_collector as M  # noqa: E402


def _mk():
    con = sqlite3.connect(":memory:")
    con.row_factory = sqlite3.Row
    S.ensure_schema(con)
    con.execute("CREATE TABLE msg_source_cfg(source_key TEXT PRIMARY KEY, family TEXT, city_name TEXT, province TEXT, city_id TEXT, config_json TEXT, status TEXT, total_pages_hint INTEGER)")
    con.execute("CREATE TABLE queue(url TEXT PRIMARY KEY, kind TEXT, depth INTEGER DEFAULT 0, priority REAL DEFAULT 715, status TEXT, added_at TEXT, msg_source_key TEXT, req_url TEXT, msg_extra TEXT, method TEXT, body_form TEXT, body_is_json INTEGER DEFAULT 0, referer TEXT, note TEXT, http_status INTEGER, attempts INTEGER DEFAULT 0, task_sig TEXT)")
    con.execute("CREATE TABLE msg_records(record_id TEXT PRIMARY KEY, msg_source_key TEXT, in_clean_candidates INTEGER, province TEXT)")
    return con


def test_detail_driven_pages_do_not_trigger_uncertain_cooldown():
    con = _mk()
    sk = "dglike"
    cfg = {"family": "json_mapped", "list_url": "https://dg.gov.cn/api/list.do", "method": "POST", "body_template": {"page": "{PAGE}"}}
    con.execute("INSERT INTO msg_source_cfg(source_key,family,config_json,status,total_pages_hint) VALUES (?,?,?,?,?)",
                (sk, "json_mapped", json.dumps(cfg), "PAGINATING", 2000))
    con.execute("INSERT INTO p94_source_cycle_state(source_key,next_new_due_epoch) VALUES (?,?)", (sk, time.time() + 3600))
    now = time.time()
    # Simulate sequential pages 1..5 completing with nc=0 on list, skipped=10, detail_enqueued=10
    for pg in range(1, 6):
        rows = con.execute("SELECT url FROM p94_frontier_jobs j JOIN queue q ON q.url=j.queue_url WHERE j.page_num=? AND j.source_key=? LIMIT 1", (pg, sk)).fetchall() if pg > 1 else []
        if not rows:
            # enqueue via chain start simulation for page 1
            if pg == 1:
                ch_id = "ch_dg1"
                u = f"https://dg.gov.cn/api/list.do?__p92q=chain_p{pg}"
                con.execute("INSERT OR REPLACE INTO queue(url,kind,status,msg_source_key,msg_extra,note) VALUES (?,?, 'DONE_MSG_LIST', ?,?,?)",
                            (u, "msg_list", sk, json.dumps({"page": pg}), json.dumps({"new_clean": 0, "updated_existing": 0, "hist_dup": 0, "skipped_tiny_or_nodate": 10, "detail_enqueued": 10, "items_on_page": 10})))
                con.execute("INSERT INTO p94_frontier_chains(chain_id,source_key,started_epoch,next_page_to_enqueue,pages_enqueued,pages_completed,total_new_clean,status,start_page,last_page_done,uncertain_streak) VALUES (?,?,?,2,1,0,0,'RUNNING',1,0,0)",
                            (ch_id, sk, now))
                con.execute("INSERT INTO p94_frontier_jobs(queue_url,chain_id,source_key,page_num,enqueued_epoch) VALUES (?,?,?,?,?)", (u, ch_id, sk, pg, now))
                con.commit()
        else:
            u = rows[0][0]
            con.execute("UPDATE queue SET status='DONE_MSG_LIST', note=? WHERE url=?",
                        (json.dumps({"new_clean": 0, "updated_existing": 0, "hist_dup": 0, "skipped_tiny_or_nodate": 10, "detail_enqueued": 10, "items_on_page": 10}), u))
            con.commit()
        S.process_frontier_jobs(con, M.build_list_task_spec, now + pg * 3)

    ch = con.execute("SELECT status, last_page_done, stopped_reason FROM p94_frontier_chains WHERE chain_id='ch_dg1'").fetchone()
    assert ch[0] == "RUNNING", f"detail-driven chain must stay RUNNING past 5 list-skip pages, got {tuple(ch)}"
    assert int(ch[1]) >= 5, tuple(ch)
    con.close()
