# -*- coding: utf-8 -*-
"""Offline test: meta pause_list_promotion_<sk>='1' zeroes _list_tier_priority (no Band 144 tag/promotion) without touching other sources."""
import json
import sqlite3
import sys
import time
from pathlib import Path

HERE = Path(__file__).resolve().parent
if str(HERE) not in sys.path:
    sys.path.insert(0, str(HERE))

import p94_scheduler_core as S  # noqa: E402


def test_meta_pause_list_promotion_excludes_target_only():
    con = sqlite3.connect(":memory:")
    con.row_factory = sqlite3.Row
    now = time.time()
    now_iso = S.utc_iso(now)
    con.execute("CREATE TABLE host_block(host TEXT PRIMARY KEY, blocked_until_epoch REAL, reason TEXT, created_at TEXT)")
    con.execute("CREATE TABLE meta(k TEXT PRIMARY KEY, v TEXT)")
    con.execute("CREATE TABLE queue(url TEXT PRIMARY KEY, kind TEXT, depth INTEGER DEFAULT 0, priority REAL DEFAULT 700, status TEXT, added_at TEXT, msg_source_key TEXT, req_url TEXT, msg_extra TEXT, final_url TEXT, method TEXT, body_form TEXT, body_is_json INTEGER DEFAULT 0, referer TEXT, task_sig TEXT, attempts INTEGER DEFAULT 0, http_status INTEGER, note TEXT, fetched_at TEXT, content_kind TEXT, raw_path TEXT)")
    S.ensure_schema(con)
    con.execute("CREATE TABLE msg_source_cfg(source_key TEXT PRIMARY KEY, family TEXT, city_name TEXT, province TEXT, city_id TEXT, config_json TEXT, status TEXT)")
    con.execute("CREATE TABLE msg_records(record_id TEXT PRIMARY KEY, msg_source_key TEXT, city_id TEXT, city_name TEXT, province TEXT, in_clean_candidates INTEGER, in_historical INTEGER, post_date TEXT, detail_url TEXT, has_reply INTEGER, masked_json TEXT, first_saved_at TEXT)")

    for sk, dom in (("paused_src", "paused.gov.cn"), ("active_src", "active.gov.cn")):
        con.execute("INSERT INTO msg_source_cfg(source_key,family,city_name,province,city_id,config_json,status) VALUES (?,?,?,?,?,?,?)",
                    (sk, "json_mapped", "某市", "某省", "100001", json.dumps({"priority_new_msg": True}), "PAGINATING"))
        u = f"https://{dom}/list1"
        con.execute("INSERT INTO queue(url,kind,status,priority,added_at,msg_source_key,msg_extra) VALUES (?,?,?,?,?,?,?)",
                    (u, "msg_list", "PENDING", 700.0, "p1", sk, json.dumps({"page": 1, "p94_cat": "new_msg"})))

    con.execute("INSERT INTO meta(k,v) VALUES ('pause_list_promotion_paused_src','1')")
    con.commit()

    S.maintain_band_balance(con, now=now)

    p_paused = con.execute("SELECT priority FROM queue WHERE msg_source_key='paused_src' AND kind='msg_list'").fetchone()[0]
    p_active = con.execute("SELECT priority FROM queue WHERE msg_source_key='active_src' AND kind='msg_list'").fetchone()[0]
    # paused_src must NOT be lifted to 724 prio_2026_list tier (stays <720 or demoted 700); active_src should be lifted >=720
    assert float(p_paused) < 720.0, f"paused source list must not be promoted by scheduler, got {p_paused}"
    assert float(p_active) >= 720.0, f"unpaused source list should keep normal promotion, got {p_active}"

    # Removing pause key restores promotion on next maintain tick
    con.execute("DELETE FROM meta WHERE k='pause_list_promotion_paused_src'")
    con.commit()
    S.maintain_band_balance(con, now=now + 10)
    p_after = con.execute("SELECT priority FROM queue WHERE msg_source_key='paused_src' AND kind='msg_list'").fetchone()[0]
    assert float(p_after) >= 720.0, f"resumed source should promote again after meta key removed, got {p_after}"
    con.close()
