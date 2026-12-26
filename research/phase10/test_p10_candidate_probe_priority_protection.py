# -*- coding: utf-8 -*-
"""Offline test: native CANDIDATE_QUEUED list tasks not stuck at HOLD 700; bounded <=60 fair quota. ZERO network."""
import sqlite3
import sys
import time
from pathlib import Path

HERE = Path(__file__).resolve().parent
if str(HERE) not in sys.path:
    sys.path.insert(0, str(HERE))

import p94_scheduler_core as S  # noqa: E402


def test_candidate_queued_list_protected_from_hold700_bounded_and_excludes_noncandidates():
    con = sqlite3.connect(":memory:")
    con.row_factory = sqlite3.Row
    con.execute("CREATE TABLE host_block(host TEXT PRIMARY KEY, blocked_until_epoch REAL, reason TEXT, created_at TEXT)")
    con.execute("CREATE TABLE queue(url TEXT PRIMARY KEY, kind TEXT, depth INTEGER DEFAULT 0, priority REAL DEFAULT 700, status TEXT, added_at TEXT, msg_source_key TEXT, req_url TEXT, msg_extra TEXT, final_url TEXT, method TEXT, body_form TEXT, body_is_json INTEGER DEFAULT 0, referer TEXT, task_sig TEXT, attempts INTEGER DEFAULT 0, http_status INTEGER, note TEXT, fetched_at TEXT, content_kind TEXT, raw_path TEXT)")
    S.ensure_schema(con)
    con.execute("CREATE TABLE msg_source_cfg(source_key TEXT PRIMARY KEY, family TEXT, city_name TEXT, province TEXT, city_id TEXT, config_json TEXT, status TEXT)")
    con.execute("CREATE TABLE msg_records(record_id TEXT PRIMARY KEY, msg_source_key TEXT, city_id TEXT, city_name TEXT, province TEXT, in_clean_candidates INTEGER, in_historical INTEGER, post_date TEXT, detail_url TEXT, has_reply INTEGER, masked_json TEXT, first_saved_at TEXT)")
    con.execute("CREATE TABLE p95_source_candidates(source_key TEXT PRIMARY KEY, status TEXT, first_enqueued_epoch REAL, last_eval_epoch REAL)")

    # 80 CANDIDATE_QUEUED sources each with 1 pending list at priority 700
    for i in range(80):
        sk = f"cand_{i:03d}"
        con.execute("INSERT INTO p95_source_candidates VALUES (?,?,?,?)", (sk, "CANDIDATE_QUEUED", 1798200000.0 + i, 1798200000.0 + i))
        con.execute("INSERT INTO msg_source_cfg(source_key,status,config_json) VALUES (?,?,?)", (sk, "CANDIDATE_PROBE", "{}"))
        con.execute("INSERT INTO queue(url,kind,status,priority,added_at,msg_source_key) VALUES (?,?,?,?,?,?)",
                    (f"https://c{i:03d}.gov.cn/list", "msg_list", "PENDING", 700.0, f"2026-12-26T00:{i//60:02d}:{i%60:02d}", sk))

    # Rejected candidate source must never be lifted
    con.execute("INSERT INTO p95_source_candidates VALUES ('rej_sk','REJECTED_NO_DATA',1.0,1.0)")
    con.execute("INSERT INTO queue(url,kind,status,priority,added_at,msg_source_key) VALUES ('https://rej.gov.cn/l','msg_list','PENDING',700.0,'1','rej_sk')")

    # Non-candidate PAGINATING source at 700 stays 700 (not part of candidate conveyor)
    con.execute("INSERT INTO msg_source_cfg(source_key,status,config_json) VALUES ('norm_src','PAGINATING','{}')")
    for i in range(5):
        con.execute("INSERT INTO queue(url,kind,status,priority,added_at,msg_source_key) VALUES (?,?,?,?,?,?)",
                    (f"https://norm.gov.cn/l{i}", "msg_list", "PENDING", 700.0, f"n{i}", "norm_src"))
    con.execute("UPDATE queue SET msg_extra='{\"p94_cat\": \"new_msg\"}' WHERE msg_source_key='norm_src'")
    con.commit()

    S.maintain_band_balance(con, now=time.time())

    lifted_cand = con.execute("SELECT COUNT(*) FROM queue q JOIN p95_source_candidates c ON c.source_key=q.msg_source_key WHERE q.kind='msg_list' AND q.status='PENDING' AND c.status='CANDIDATE_QUEUED' AND q.priority=715.0").fetchone()[0]
    assert 0 < lifted_cand <= 60, f"expected bounded 1..60 candidate lists lifted to 715, got {lifted_cand}"
    assert lifted_cand == 60, f"expected full conveyor quota 60 when 80 candidates exist, got {lifted_cand}"

    rej_p = con.execute("SELECT priority FROM queue WHERE url='https://rej.gov.cn/l'").fetchone()[0]
    assert float(rej_p) < 715.0, f"rejected candidate must stay below 715, got {rej_p}"

    norm_715 = con.execute("SELECT COUNT(*) FROM queue WHERE msg_source_key='norm_src' AND priority>=715.0").fetchone()[0]
    assert norm_715 == 0, f"non-candidate HOLD lists must not be lifted by conveyor: {norm_715}"

    # Fair rotation by last_eval_epoch: after simulating conveyor items done, next tick lifts next batch of unevaluated sources
    con.execute("UPDATE queue SET status='DONE_MSG_LIST' WHERE status='PENDING' AND priority=715.0")
    con.commit()
    S.maintain_band_balance(con, now=time.time() + 30)
    lifted_second = {r[0] for r in con.execute("SELECT q.msg_source_key FROM queue q JOIN p95_source_candidates c ON c.source_key=q.msg_source_key WHERE q.kind='msg_list' AND q.status='PENDING' AND q.priority=715.0 AND c.status='CANDIDATE_QUEUED'").fetchall()}
    # Candidates 0..59 were lifted first (last_eval_epoch smallest), so second batch should be among candidates 60..79 primarily
    idxs_second = sorted(int(s.split('_')[1]) for s in lifted_second)
    assert all(i >= 60 for i in idxs_second), f"expected next batch (idx>=60) after first batch drained, got {idxs_second[:10]}"
    con.close()


def test_p10pc_hub_and_js_small_conveyor_bounds_and_ignores_untagged():
    import json as _j
    con = sqlite3.connect(":memory:")
    con.row_factory = sqlite3.Row
    con.execute("CREATE TABLE host_block(host TEXT PRIMARY KEY, blocked_until_epoch REAL, reason TEXT, created_at TEXT)")
    con.execute("CREATE TABLE queue(url TEXT PRIMARY KEY, kind TEXT, depth INTEGER DEFAULT 0, priority REAL DEFAULT 700, status TEXT, added_at TEXT, msg_source_key TEXT, req_url TEXT, msg_extra TEXT, final_url TEXT, method TEXT, body_form TEXT, body_is_json INTEGER DEFAULT 0, referer TEXT, task_sig TEXT, attempts INTEGER DEFAULT 0, http_status INTEGER, note TEXT, fetched_at TEXT, content_kind TEXT, raw_path TEXT)")
    S.ensure_schema(con)
    con.execute("CREATE TABLE msg_source_cfg(source_key TEXT PRIMARY KEY, family TEXT, city_name TEXT, province TEXT, city_id TEXT, config_json TEXT, status TEXT)")
    con.execute("CREATE TABLE msg_records(record_id TEXT PRIMARY KEY, msg_source_key TEXT, city_id TEXT, city_name TEXT, province TEXT, in_clean_candidates INTEGER, in_historical INTEGER, post_date TEXT, detail_url TEXT, has_reply INTEGER, masked_json TEXT, first_saved_at TEXT)")
    con.execute("CREATE TABLE p95_source_candidates(source_key TEXT PRIMARY KEY, status TEXT, first_enqueued_epoch REAL, last_eval_epoch REAL)")

    for i in range(12):
        con.execute("INSERT INTO queue(url,kind,status,priority,added_at,msg_extra) VALUES (?,?,?,?,?,?)",
                    (f"https://h{i}.gov.cn/hd", "bulletin_article", "PENDING", 705.0, f"{i:03d}", _j.dumps({"p10pc_hub": True})))
    for i in range(6):
        reason = "js_shell" if i < 2 else "cached_html_script"
        con.execute("INSERT INTO queue(url,kind,status,priority,added_at,msg_extra) VALUES (?,?,?,?,?,?)",
                    (f"https://h{i}.gov.cn/s{i}.js", "bulletin_article", "PENDING", 705.0, f"j{i:03d}", _j.dumps({"p10pc_static_js": True, "reason": reason})))
    for i in range(5):
        con.execute("INSERT INTO queue(url,kind,status,priority,added_at,msg_extra) VALUES (?,?,?,?,?,?)",
                    (f"https://old{i}.gov.cn/p", "bulletin_article", "PENDING", 700.0, f"o{i:03d}", "{}"))
    con.commit()

    S.maintain_band_balance(con, now=time.time())

    n_hub_715 = con.execute("SELECT COUNT(*) FROM queue WHERE kind='bulletin_article' AND priority=715.0 AND COALESCE(json_extract(msg_extra,'$.p10pc_hub'),0)=1").fetchone()[0]
    n_js_715 = con.execute("SELECT COUNT(*) FROM queue WHERE kind='bulletin_article' AND priority=715.0 AND COALESCE(json_extract(msg_extra,'$.p10pc_static_js'),0)=1").fetchone()[0]
    n_old_715 = con.execute("SELECT COUNT(*) FROM queue WHERE kind='bulletin_article' AND priority>=715.0 AND msg_extra='{}'").fetchone()[0]
    n_js_shell_715 = con.execute("SELECT COUNT(*) FROM queue WHERE kind='bulletin_article' AND priority=715.0 AND json_extract(msg_extra,'$.reason')='js_shell'").fetchone()[0]
    assert 10 <= n_hub_715 <= 12, n_hub_715
    assert 4 <= n_js_715 <= 6, n_js_715
    assert n_old_715 == 0, n_old_715
    assert n_js_shell_715 >= 2, "js_shell reason must be prioritized first"
    # The 10 oldest hub items (added_at 000..009) must all be lifted by conveyor to >=715
    for i in range(10):
        p_i = con.execute("SELECT priority FROM queue WHERE url=?", (f"https://h{i}.gov.cn/hd",)).fetchone()[0]
        assert float(p_i) >= 715.0, f"oldest hub {i} not lifted: {p_i}"
    con.close()
