# -*- coding: utf-8 -*-
import json, time
import p94_scheduler_core as S
import p92_message_collector as M
from test_p10_frontier_online_dup_not_boundary import _mk_con, _seed_source


def _done_at_page(con, sk, page, note_dict, now):
    chain_id = f"ch_{sk}_cur"
    u_q = f"https://{sk}.gov.cn/list.html?p={page}&__p92q=cur{page}_{int(now*1000)}"
    mex = {"page": page, "chain_id": chain_id, "p94_cat": "new_msg"}
    con.execute("INSERT OR REPLACE INTO queue(url,kind,status,priority,added_at,msg_source_key,msg_extra,note) VALUES (?,?, 'DONE_MSG_LIST', 715.0, ?, ?, ?, ?)",
                (u_q, "msg_list", str(now), sk, json.dumps(mex), json.dumps(note_dict)))
    con.execute("INSERT OR REPLACE INTO p94_frontier_chains(chain_id, source_key, started_epoch, next_page_to_enqueue, pages_enqueued, pages_completed, total_new_clean, status, start_page, last_page_done, uncertain_streak) VALUES (?,?,?,?,?,?,0,'RUNNING',?,?,0)",
                (chain_id, sk, now, page + 1, page, 0, page, page - 1))
    con.execute("INSERT OR REPLACE INTO p94_frontier_jobs(queue_url, chain_id, source_key, page_num, enqueued_epoch) VALUES (?,?,?,?,?)",
                (u_q, chain_id, sk, page, now))
    con.commit()


def test_inline_empty_detail_done_pages_walk_past_page3_to_unfetched_frontier():
    con = _mk_con()
    _seed_source(con, "s_gz", tp_hint=100)
    now = time.time()
    _done_at_page(con, "s_gz", 3, {"new_clean": 0, "updated_existing": 0, "hist_dup": 0, "page_hist_dup": 0, "skipped_tiny_or_nodate": 10, "detail_enqueued": 0, "page_pii_quar": 0, "items_on_page": 10, "repeat_page": False}, now)
    r = S.process_frontier_jobs(con, M.build_list_task_spec, now)
    ch = con.execute("SELECT status, last_page_done FROM p94_frontier_chains WHERE source_key='s_gz'").fetchone()
    assert r["completed_pages_processed"] == 1, r
    assert ch[0] == "RUNNING" and r["next_pages_enqueued"] >= 1, tuple(ch)
    con.close()


def test_page_hist_dup_still_stops_slow_walk():
    con = _mk_con()
    _seed_source(con, "s_hd", tp_hint=100)
    now = time.time()
    _done_at_page(con, "s_hd", 3, {"new_clean": 0, "updated_existing": 0, "hist_dup": 0, "page_hist_dup": 8, "skipped_tiny_or_nodate": 2, "detail_enqueued": 0, "page_pii_quar": 0, "items_on_page": 10, "repeat_page": False}, now)
    S.process_frontier_jobs(con, M.build_list_task_spec, now)
    ch = con.execute("SELECT status, stopped_reason FROM p94_frontier_chains WHERE source_key='s_hd'").fetchone()
    assert ch[0] == "DONE", tuple(ch)
    con.close()


def test_h2_refresh_source_respects_cursor_start_page_and_resets_walk_counter():
    con = _mk_con()
    _seed_source(con, "s_h2c", tp_hint=100)
    now = time.time()
    for i in range(4):
        con.execute("INSERT INTO msg_records(record_id, msg_source_key, in_clean_candidates, post_date, city_id, province) VALUES (?, ?, 1, '2026-08-01', '100001', '某省')", (f"r{i}", "s_h2c"))
    cols_cyc = [r[1] for r in con.execute("PRAGMA table_info(p94_source_cycle_state)")]
    if not cols_cyc:
        con.execute("CREATE TABLE p94_source_cycle_state(source_key TEXT PRIMARY KEY, next_new_due_epoch REAL, net_error_streak INTEGER DEFAULT 0, cycles_completed INTEGER DEFAULT 0)")
    con.execute("INSERT OR REPLACE INTO p95_frontier_resume_cursor(source_key, resume_page, saved_epoch) VALUES (?, 4, ?)", ("s_h2c", now))
    con.execute("INSERT OR REPLACE INTO p94_source_cycle_state(source_key, next_new_due_epoch, net_error_streak, cycles_completed) VALUES (?, ?, 0, 0)", ("s_h2c", now - 1))
    con.commit()
    S.set_meta(con, "p94_zero_new_walk_s_h2c", "31")
    res = S.plan_new_frontier_chains(con, M.build_list_task_spec, now)
    assert res["started_chains"] == 1, res
    ch = con.execute("SELECT start_page FROM p94_frontier_chains WHERE source_key='s_h2c' AND status='RUNNING'").fetchone()
    assert int(ch[0]) == 4, tuple(ch)
    assert S.get_meta(con, "p94_zero_new_walk_s_h2c") == "0"
    con.close()
