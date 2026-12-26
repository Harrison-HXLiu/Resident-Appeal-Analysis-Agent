# -*- coding: utf-8 -*-
"""Offline test: bare shared POST req_url in msg_records.detail_url must NOT exclude fresh POST 2026 details from Band 145 pool."""
import json
import sqlite3
import sys
import time
from pathlib import Path

HERE = Path(__file__).resolve().parent
if str(HERE) not in sys.path:
    sys.path.insert(0, str(HERE))

import p94_scheduler_core as S  # noqa: E402


def test_fresh_post_2026_details_included_despite_bare_api_row_in_records():
    con = sqlite3.connect(":memory:")
    con.row_factory = sqlite3.Row
    now = time.time()
    now_iso = S.utc_iso(now)
    con.execute("CREATE TABLE host_block(host TEXT PRIMARY KEY, blocked_until_epoch REAL, reason TEXT, created_at TEXT)")
    con.execute("CREATE TABLE meta(k TEXT PRIMARY KEY, v TEXT)")
    con.execute("CREATE TABLE queue(url TEXT PRIMARY KEY, kind TEXT, depth INTEGER DEFAULT 0, priority REAL DEFAULT 700, status TEXT, added_at TEXT, msg_source_key TEXT, req_url TEXT, msg_extra TEXT, final_url TEXT, method TEXT, body_form TEXT, body_is_json INTEGER DEFAULT 0, referer TEXT, task_sig TEXT, attempts INTEGER DEFAULT 0, http_status INTEGER, note TEXT, fetched_at TEXT, content_kind TEXT, raw_path TEXT)")
    S.ensure_schema(con)
    con.execute("CREATE TABLE msg_source_cfg(source_key TEXT PRIMARY KEY, family TEXT, city_name TEXT, province TEXT, city_id TEXT, config_json TEXT, status TEXT)")
    con.execute("CREATE TABLE msg_records(record_id TEXT PRIMARY KEY, msg_source_key TEXT, city_id TEXT, city_name TEXT, province TEXT, in_clean_candidates INTEGER, in_historical INTEGER, post_date TEXT, detail_url TEXT, has_reply INTEGER, masked_json TEXT, first_saved_at TEXT, reply_date TEXT)")

    sk = "dgpost_src"
    api_url = "https://dgpost.gov.cn/order/detailApi.do"
    con.execute("INSERT INTO msg_source_cfg(source_key,family,city_name,province,city_id,config_json,status) VALUES (?,?,?,?,?,?,?)",
                (sk, "json_mapped", "东莞市", "广东省", "441900", json.dumps({"family": "json_mapped", "list_url": api_url}), "PAGINATING"))

    # One legacy anomaly row in msg_records whose detail_url is bare POST API URL (caused false exclusion before fix)
    con.execute("INSERT INTO msg_records(record_id,msg_source_key,detail_url,in_clean_candidates,in_historical,post_date,has_reply,masked_json) VALUES (?,?,?,?,?,?,?,?)",
                ("rec_bare", sk, api_url, 0, 0, "2026-10-08", 1, json.dumps({"reply_date": "2026-10-10"})))

    # 5 fresh un-enriched 2026 POST detail tasks with item-specific fallback.detail_url and detail_key_url
    fresh_urls = []
    for i in range(5):
        uq = f"{api_url}?__p92q=task{i}"
        fresh_urls.append(uq)
        ext_id = f"CODE{100+i}"
        mex = {
            "fallback": {"post_date": f"2026-12-1{i}", "external_id": ext_id, "detail_url": f"https://dgpost.gov.cn/view.html?code={ext_id}"},
            "detail_key_url": f"{api_url}?__dk={ext_id}",
            "page": 1,
        }
        con.execute("INSERT INTO queue(url,kind,status,priority,added_at,msg_source_key,req_url,method,body_form,msg_extra) VALUES (?,?,?,?,?,?,?,?,?,?)",
                    (uq, "msg_detail", "PENDING", 700.0, f"{now-100+i:.6f}", sk, api_url, "POST", json.dumps({"code": ext_id}), json.dumps(mex)))

    # 1 already-enriched detail task whose fallback.detail_url matches an existing clean enriched msg_records.detail_url -> must NOT be fresh
    done_url = f"{api_url}?__p92q=already_done_task"
    con.execute("INSERT INTO msg_records(record_id,msg_source_key,detail_url,in_clean_candidates,in_historical,post_date,has_reply,masked_json) VALUES (?,?,?,?,?,?,?,?)",
                ("rec_done", sk, f"https://dgpost.gov.cn/view.html?code=DONE999", 1, 0, "2026-12-05", 1, json.dumps({"reply_date": "2026-12-08"})))
    mex_done = {"fallback": {"post_date": "2026-12-05", "external_id": "DONE999", "detail_url": "https://dgpost.gov.cn/view.html?code=DONE999"}, "detail_key_url": f"{api_url}?__dk=DONE999"}
    con.execute("INSERT INTO queue(url,kind,status,priority,added_at,msg_source_key,req_url,method,body_form,msg_extra) VALUES (?,?,?,?,?,?,?,?,?,?)",
                (done_url, "msg_detail", "PENDING", 700.0, f"{now-50:.6f}", sk, api_url, "POST", json.dumps({"code": "DONE999"}), json.dumps(mex_done)))
    con.commit()

    S.maintain_band_balance(con, now=now)

    tagged_145 = {r[0] for r in con.execute("SELECT queue_url FROM p94_band_members WHERE band_no=145 AND category='prio_2026_detail'").fetchall()}
    prio_now = {u: con.execute("SELECT priority FROM queue WHERE url=?", (u,)).fetchone()[0] for u in fresh_urls + [done_url]}
    n_fresh_promoted_or_tagged = sum(1 for u in fresh_urls if u in tagged_145 or float(prio_now[u]) >= 720.0)
    assert n_fresh_promoted_or_tagged >= 3, f"expected fresh POST 2026 details in Band 145 pool/prio, got promoted={n_fresh_promoted_or_tagged} tag_cnt={len(tagged_145)} prios={prio_now}"
    # Already-enriched item must NOT be freshly promoted to >=720 or tagged prio_2026_detail for re-fetch
    assert done_url not in tagged_145, f"already-enriched item should not be in fresh prio_2026_detail tags: {prio_now}"
    con.close()
