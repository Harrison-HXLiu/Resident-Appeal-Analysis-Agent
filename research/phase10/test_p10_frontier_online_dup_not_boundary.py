# -*- coding: utf-8 -*-
"""Offline tests: updated_existing (already-collected online items) on page 1 must NOT stop frontier chain at page 1.

Pure online-dup pages advance to unfetched pages; genuine hist_dup boundary still stops cleanly; 32-page zero-new cap bounds waste.
"""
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


def _mk_con():
    con = sqlite3.connect(":memory:")
    con.row_factory = sqlite3.Row
    S.ensure_schema(con)
    con.execute("CREATE TABLE msg_source_cfg(source_key TEXT PRIMARY KEY, family TEXT, city_name TEXT, province TEXT, city_id TEXT, config_json TEXT, status TEXT, total_pages_hint INTEGER, updated_at TEXT)")
    con.execute("CREATE TABLE queue(url TEXT PRIMARY KEY, kind TEXT, depth INTEGER DEFAULT 0, priority REAL DEFAULT 700, status TEXT, added_at TEXT, msg_source_key TEXT, req_url TEXT, msg_extra TEXT, final_url TEXT, method TEXT, body_form TEXT, body_is_json INTEGER DEFAULT 0, referer TEXT, task_sig TEXT, attempts INTEGER DEFAULT 0, http_status INTEGER, note TEXT, fetched_at TEXT, content_kind TEXT, raw_path TEXT)")
    con.execute("CREATE TABLE msg_records(record_id TEXT PRIMARY KEY, msg_source_key TEXT, in_clean_candidates INTEGER, post_date TEXT, city_id TEXT, province TEXT)")
    return con


def _seed_source(con, sk="s1", tp_hint=20):
    cfg = {"family": "html_static_list", "list_url": f"https://{sk}.gov.cn/list.html", "city_name": "某市", "province": "某省", "city_id": "100001"}
    con.execute("INSERT INTO msg_source_cfg(source_key,family,city_name,province,city_id,config_json,status,total_pages_hint) VALUES (?,?,?,?,?,?,?,?)",
                (sk, "html_static_list", "某市", "某省", "100001", json.dumps(cfg), "PAGINATING", tp_hint))
    con.commit()


def _done_frontier_page(con, sk, page, note_dict, now):
    chain_id = f"ch_{sk}_fixed"
    u_q = f"https://{sk}.gov.cn/list.html?p={page}&__p92q=t{page}_{int(now)}"
    mex = {"page": page, "chain_id": chain_id, "p94_cat": "new_msg"}
    con.execute("INSERT OR REPLACE INTO queue(url,kind,status,priority,added_at,msg_source_key,msg_extra,note) VALUES (?,?, 'DONE_MSG_LIST', 715.0, ?, ?, ?, ?)",
                (u_q, "msg_list", str(now), sk, json.dumps(mex), json.dumps(note_dict)))
    con.execute("INSERT OR REPLACE INTO p94_frontier_chains(chain_id, source_key, started_epoch, next_page_to_enqueue, pages_enqueued, pages_completed, total_new_clean, status, start_page, last_page_done, uncertain_streak) VALUES (?,?,?,?,?,?,0,'RUNNING',?, ?, 0)",
                (chain_id, sk, now, page + 1, page, page - 1, page, page - 1))
    con.execute("INSERT OR REPLACE INTO p94_frontier_jobs(queue_url, chain_id, source_key, page_num, enqueued_epoch) VALUES (?,?,?,?,?)",
                (u_q, chain_id, sk, page, now))
    con.commit()


def test_page1_updated_existing_does_not_stop_chain_and_advances_to_new_pages():
    con = _mk_con()
    _seed_source(con, "s1", tp_hint=20)
    now = time.time()
    # Page 1 all already collected online (updated_existing=20, new_clean=0)
    _done_frontier_page(con, "s1", 1, {"new_clean": 0, "updated_existing": 20, "hist_dup": 0, "page_hist_dup": 0, "skipped_tiny_or_nodate": 0, "page_pii_quar": 0, "items_on_page": 20, "repeat_page": False}, now)
    r = S.process_frontier_jobs(con, M.build_list_task_spec, now)
    ch = con.execute("SELECT status, last_page_done FROM p94_frontier_chains WHERE source_key='s1'").fetchone()
    assert ch[0] == "RUNNING", f"chain must stay RUNNING past online-dup page 1, got {tuple(ch)}"
    assert r["next_pages_enqueued"] >= 1
    # Simulate page 2 now returns real new 2026 rows; cursor/walk counter resets on new_clean
    u_next = con.execute("SELECT j.queue_url FROM p94_frontier_jobs j JOIN queue q ON q.url=j.queue_url WHERE j.source_key='s1' AND q.status='PENDING'").fetchone()[0]
    con.execute("UPDATE queue SET status='DONE_MSG_LIST', note=? WHERE url=?",
                (json.dumps({"new_clean": 15, "updated_existing": 5, "hist_dup": 0, "page_hist_dup": 0, "skipped_tiny_or_nodate": 0, "page_pii_quar": 0, "items_on_page": 20, "repeat_page": False}), u_next))
    con.commit()
    S.process_frontier_jobs(con, M.build_list_task_spec, now + 5)
    assert S.get_meta(con, "p94_zero_new_walk_s1") == "0"
    ch2 = con.execute("SELECT status, total_new_clean FROM p94_frontier_chains WHERE source_key='s1'").fetchone()
    assert ch2[0] == "RUNNING" and ch2[1] == 15, tuple(ch2)
    con.close()


def test_genuine_hist_dup_page_still_stops_as_boundary():
    con = _mk_con()
    _seed_source(con, "s2", tp_hint=100)
    now = time.time()
    _done_frontier_page(con, "s2", 1, {"new_clean": 0, "updated_existing": 0, "hist_dup": 20, "page_hist_dup": 20, "skipped_tiny_or_nodate": 0, "page_pii_quar": 0, "items_on_page": 20, "repeat_page": False}, now)
    S.process_frontier_jobs(con, M.build_list_task_spec, now)
    ch = con.execute("SELECT status, stopped_reason FROM p94_frontier_chains WHERE source_key='s2'").fetchone()
    assert ch[0] == "DONE" and str(ch[1]).startswith("BOUNDARY"), tuple(ch)
    con.close()
