# -*- coding: utf-8 -*-
"""Wave-2 offline tests: Band 145 mixed quota, reply refresh v4 2026 filter, Band 144 priority tiers, pre-2026 stop. ZERO network."""
import json
import sqlite3
import sys
import time
import types
from pathlib import Path

HERE = Path(__file__).resolve().parent
if str(HERE) not in sys.path:
    sys.path.insert(0, str(HERE))

import p92_message_collector as M  # noqa: E402
import p94_scheduler_core as S  # noqa: E402


def _make_db():
    con = sqlite3.connect(":memory:")
    con.row_factory = sqlite3.Row
    con.execute("CREATE TABLE host_block(host TEXT PRIMARY KEY, blocked_until_epoch REAL, reason TEXT, created_at TEXT)")
    con.execute("CREATE TABLE queue(url TEXT PRIMARY KEY, kind TEXT, depth INTEGER DEFAULT 0, priority REAL DEFAULT 700, status TEXT, added_at TEXT, msg_source_key TEXT, req_url TEXT, msg_extra TEXT, final_url TEXT, method TEXT, body_form TEXT, body_is_json INTEGER DEFAULT 0, referer TEXT, task_sig TEXT, attempts INTEGER DEFAULT 0, http_status INTEGER, note TEXT, fetched_at TEXT, content_kind TEXT, raw_path TEXT)")
    S.ensure_schema(con)
    con.execute("CREATE TABLE msg_source_cfg(source_key TEXT PRIMARY KEY, family TEXT, city_name TEXT, province TEXT, city_id TEXT, config_json TEXT, status TEXT)")
    con.execute("CREATE TABLE msg_records(record_id TEXT PRIMARY KEY, msg_source_key TEXT, city_id TEXT, city_name TEXT, province TEXT, in_clean_candidates INTEGER, in_historical INTEGER, post_date TEXT, detail_url TEXT, has_reply INTEGER, masked_json TEXT, first_saved_at TEXT)")
    return con


def test_band145_mixed_quota_with_reply_refresh_present():
    con = _make_db()
    con.execute("INSERT INTO msg_source_cfg(source_key,family,city_name,province,city_id,config_json,status) VALUES (?,?,?,?,?,?,?)",
                ("d2026", "json_mapped", "某市", "某省", "100010", json.dumps({"priority_2026_source": True}), "PAGINATING"))
    for i in range(60):
        con.execute("INSERT INTO queue(url,kind,priority,status,added_at,msg_source_key,msg_extra) VALUES (?,?,725.0,'PENDING',?,?,?)",
                    (f"https://r.gov.cn/rr{i}", "msg_reply_refresh", f"{i:04d}", "d2026", json.dumps({"fallback": {"post_date": "2025-11-01"}})))
    h2_urls = []
    for i in range(60):
        u = f"https://d.gov.cn/d{i}"
        h2_urls.append(u)
        ex = json.dumps({"fallback": {"post_date": "2026-10-15"}})
        con.execute("INSERT INTO queue(url,kind,priority,status,added_at,msg_source_key,req_url,msg_extra) VALUES (?,?,700.0,'PENDING',?,?,?,?)",
                    (u, "msg_detail", f"{i:04d}", "d2026", u, ex))
    for i in range(30):
        ex = json.dumps({"fallback": {"post_date": "2025-05-01"}})
        con.execute("INSERT INTO queue(url,kind,priority,status,added_at,msg_source_key,req_url,msg_extra) VALUES (?,?,700.0,'PENDING',?,?,?,?)",
                    (f"https://d.gov.cn/pre{i}", "msg_detail", f"pre{i:03d}", "d2026", f"https://d.gov.cn/pre{i}", ex))
    con.commit()

    S.maintain_band_balance(con, now=1798260000.0)
    b145_rows = con.execute(
        "SELECT q.url, q.kind FROM p94_band_members m JOIN queue q ON q.url=m.queue_url WHERE q.status='PENDING' AND m.band_no=145"
    ).fetchall()
    b145_u = {r[0] for r in b145_rows}
    n_rr = sum(1 for r in b145_rows if r[1] == "msg_reply_refresh")
    n_det = sum(1 for r in b145_rows if r[1] == "msg_detail")
    assert n_rr <= 40, f"reply refresh share must be capped at 40, got {n_rr}"
    assert n_det >= 50 and set(h2_urls).issubset(b145_u), f"2026 details must fill remaining band 145 slots: n_det={n_det}"
    assert not any(u.startswith("https://d.gov.cn/pre") for u in b145_u), "pre-2026 detail leaked into band 145 mixed pool"


def test_reply_refresh_v4_filters_2026_nonempty_body_and_per_src_cap():
    con = _make_db()
    con.execute("ALTER TABLE msg_records ADD COLUMN source_url TEXT")
    con.execute("ALTER TABLE msg_records ADD COLUMN detail_enriched INTEGER DEFAULT 1")
    con.execute("ALTER TABLE msg_records ADD COLUMN updated_at TEXT")
    for sk in ("sA", "sB"):
        con.execute("INSERT INTO msg_source_cfg(source_key,family,city_name,province,city_id,config_json,status) VALUES (?,?,?,?,?,?,?)",
                    (sk, "json_mapped", "某市", "某省", "100020", "{}", "PAGINATING"))
    now_ts = time.time()
    old_iso = S.utc_iso(now_ts - 48 * 3600.0)

    def put_rec(rid, sk, url, pd_s, body_s):
        mj = json.dumps({"content": body_s, "content_masked": body_s})
        con.execute("INSERT INTO msg_records(record_id,msg_source_key,city_id,city_name,province,in_clean_candidates,in_historical,post_date,detail_url,has_reply,masked_json,first_saved_at) VALUES (?,?,?,?,?,1,0,?,?,0,?,?)",
                    (rid, sk, "100020", "某市", "某省", pd_s, url, mj, old_iso))
        con.execute("INSERT INTO queue(url,kind,status,priority,req_url,msg_extra) VALUES (?,?,?,?,?,?)",
                    (url, "msg_detail", "DONE_MSG_DETAIL", 700.0, url, "{}"))

    put_rec("r_pre", "sA", "https://a.gov.cn/d_pre", "2025-12-11", "2025 letter text body")
    put_rec("r_empty", "sA", "https://a.gov.cn/d_empty", "2026-11-01", "")
    put_rec("r_goodA", "sA", "https://a.gov.cn/d_goodA", "2026-11-10", "2026 letter body A")
    put_rec("r_goodB", "sB", "https://b.gov.cn/d_goodB", "2026-11-11", "2026 letter body B")
    con.commit()
    res = S.enqueue_due_reply_refreshes_v4(con, now_ts, max_enq=10)
    assert res["enqueued"] == 2, f"expected only 2 eligible 2026 non-empty-body records, got {res}"
    enq_urls = {r[0] for r in con.execute("SELECT url FROM queue WHERE kind='msg_reply_refresh' AND status='PENDING'").fetchall()}
    assert not any("d_pre" in u or "d_empty" in u for u in enq_urls), "pre2026 or empty-body record leaked into reply refresh"

    for i in range(12):
        put_rec(f"rA_{i}", "sA", f"https://a.gov.cn/dA_{i}", "2026-11-12", "good body text")
    for i in range(5):
        put_rec(f"rB_{i}", "sB", f"https://b.gov.cn/dB_{i}", "2026-11-12", "good body text")
    con.commit()
    S.enqueue_due_reply_refreshes_v4(con, now_ts + 10.0, max_enq=10)
    cnt_sA_new = con.execute("SELECT COUNT(*) FROM queue WHERE kind='msg_reply_refresh' AND status='PENDING' AND msg_source_key='sA'").fetchone()[0]
    assert cnt_sA_new <= 6, f"per-source refresh cap failed: sA has {cnt_sA_new}"


def test_band144_priority_tiers_zero_yield_filter_and_frontier_720():
    import official_global_collector_lab as GC
    con = _make_db()
    con.execute("INSERT INTO msg_source_cfg(source_key,family,city_name,province,city_id,config_json,status) VALUES (?,?,?,?,?,?,?)",
                ("szs", "sz_hdjlpt", "深圳市", "广东省", "440300", json.dumps({"priority_new_msg": True}), "PAGINATING"))
    con.execute("INSERT INTO msg_source_cfg(source_key,family,city_name,province,city_id,config_json,status) VALUES (?,?,?,?,?,?,?)",
                ("lowy", "json_mapped", "白市", "甘省", "620100", json.dumps({"priority_2026_source": True}), "PAGINATING"))
    con.execute("INSERT INTO msg_source_cfg(source_key,family,city_name,province,city_id,config_json,status) VALUES (?,?,?,?,?,?,?)",
                ("skf", "json_mapped", "前市", "前省", "100099", "{}", "PAGINATING"))
    for i in range(12):
        con.execute("INSERT INTO msg_records(record_id,msg_source_key,in_clean_candidates,in_historical,post_date) VALUES (?,?,1,0,?)",
                    (f"lr{i}", "lowy", "2026-03-01"))
    for i in range(4):
        u = f"https://low.gov.cn/done{i}"
        con.execute("INSERT INTO queue(url,kind,status,priority,added_at,msg_source_key,note,fetched_at) VALUES (?,?, 'DONE_MSG_LIST',700.0,?, ?,?,?)",
                    (u, "msg_list", f"{i}", "lowy", json.dumps({"new_clean": 0, "page": i + 1}), f"2026-12-26T02:0{i}:00Z"))

    sz_urls = []
    for i in range(4):
        u = f"https://sz.gov.cn/l{i}"
        sz_urls.append(u)
        con.execute("INSERT INTO queue(url,kind,priority,status,added_at,msg_source_key,msg_extra,req_url) VALUES (?, 'msg_list',700.0,'PENDING',?,?,?,?)",
                    (u, f"s{i}", "szs", json.dumps({"page": i + 1}), u))
    low_urls = []
    for i in range(4):
        u = f"https://low.gov.cn/l{i}"
        low_urls.append(u)
        con.execute("INSERT INTO queue(url,kind,priority,status,added_at,msg_source_key,msg_extra,req_url) VALUES (?, 'msg_list',700.0,'PENDING',?,?,?,?)",
                    (u, f"lp{i}", "lowy", json.dumps({"page": i + 5}), u))
    con.execute("INSERT INTO queue(url,kind,priority,status,added_at,msg_source_key,msg_extra,req_url) VALUES ('https://f.gov.cn/front1','msg_list',700.0,'PENDING','f1','skf','{}','https://f.gov.cn/front1')")
    con.execute("INSERT INTO p94_frontier_jobs(queue_url,chain_id,source_key,page_num,enqueued_epoch) VALUES ('https://f.gov.cn/front1','c1','skf',1,1.0)")
    con.commit()

    S.maintain_band_balance(con, now=1798260000.0)
    for u in sz_urls:
        r = con.execute("SELECT q.priority, m.category FROM queue q LEFT JOIN p94_band_members m ON m.queue_url=q.url WHERE q.url=?", (u,)).fetchone()
        assert r is not None and float(r[0]) == 724.0 and r[1] == "prio_2026_list", f"sz_hdjlpt list tier wrong for {u}: {r}"
    for u in low_urls:
        r = con.execute("SELECT q.priority, m.category FROM queue q LEFT JOIN p94_band_members m ON m.queue_url=q.url WHERE q.url=?", (u,)).fetchone()
        assert r[1] != "prio_2026_list" and float(r[0]) not in (722.0, 723.0, 724.0), f"zero-yield source leaked into prio_2026_list: {u} {r}"
    assert float(con.execute("SELECT priority FROM queue WHERE url='https://f.gov.cn/front1'").fetchone()[0]) == 720.0

    con.execute("DELETE FROM p94_band_members")
    con.execute("DELETE FROM queue")
    con.execute("INSERT INTO queue(url,kind,priority,status,added_at) VALUES ('https://other.gov.cn/b145','msg_detail',725.0,'PENDING','0')")
    con.execute("INSERT INTO p94_band_members VALUES ('https://other.gov.cn/b145',145,'x',1.0)")
    con.execute("INSERT INTO queue(url,kind,priority,status,added_at) VALUES ('https://other.gov.cn/b143','msg_detail',715.0,'PENDING','0')")
    con.execute("INSERT INTO p94_band_members VALUES ('https://other.gov.cn/b143',143,'x',1.0)")
    con.execute("INSERT INTO queue(url,kind,priority,status,added_at,msg_source_key) VALUES ('https://sz.gov.cn/p724','msg_list',724.0,'PENDING','9999','szs')")
    con.execute("INSERT INTO p94_band_members VALUES ('https://sz.gov.cn/p724',144,'prio_2026_list',1.0)")
    con.execute("INSERT INTO queue(url,kind,priority,status,added_at,msg_source_key) VALUES ('https://low.gov.cn/p722','msg_list',722.0,'PENDING','1111','other')")
    con.execute("INSERT INTO p94_band_members VALUES ('https://low.gov.cn/p722',144,'prio_2026_list',1.0)")
    con.commit()
    fake = types.SimpleNamespace(db=types.SimpleNamespace(con=con), _sched_turn=0, _band_last_picked={}, https_hosts=set())
    first_list_pick = None
    for _ in range(12):
        r = GC.GlobalCollector._next_task_row(fake)
        if r["url"] in ("https://sz.gov.cn/p724", "https://low.gov.cn/p722"):
            first_list_pick = r["url"]
            break
    assert first_list_pick == "https://sz.gov.cn/p724", f"expected 724 tier first in band 144, got {first_list_pick}"


def test_should_stop_past_2026_rules():
    items_pre = [{"post_date": "2025-06-01"}, {"post_date": "2025-05-30"}, {"post_date": "2025-05-20"}, {"post_date": "2025-05-11"}]
    u_desc = "https://a.gov.cn/IGI/nbhd/openGovmsgbox.do?orderby=submitTime_desc&pageIndex=9"
    assert M.should_stop_past_2026({}, u_desc, items_pre, False) is True
    assert M.should_stop_past_2026({}, u_desc, items_pre + [{"post_date": "2026-01-02"}], False) is False
    assert M.should_stop_past_2026({}, "https://a.gov.cn/plain_list?page=9", items_pre, False) is False
    assert M.should_stop_past_2026({"allow_pre2026_detail": True}, u_desc, items_pre, False) is False
    assert M.should_stop_past_2026({"stop_at_pre2026_page": True}, "https://a.gov.cn/custom", items_pre, False) is True
    assert M.should_stop_past_2026({}, "https://a.gov.cn/x?orderType=2&pageNum=9", items_pre, False) is True
