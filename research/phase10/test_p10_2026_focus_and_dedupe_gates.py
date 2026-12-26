# -*- coding: utf-8 -*-
"""Offline tests for Phase 10 (12-26) 2026-focus scheduler/collector gates and s03 re-audit helpers. ZERO network."""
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
import p10_cleanup_pre2026_backlog as C  # noqa: E402


def test_date_loose_and_pre2026_consistent():
    cases = [
        ("2025-12-31", "2025-12-31", True),
        ("2026-01-01", "2026-01-01", False),
        ("2026/7/5", "2026-07-05", False),
        ("2024年12月1日", "2024-12-01", True),
        ("20251130", "2025-11-30", True),
        ("20261225", "2026-12-25", False),
        ("1767196800", "2026-01-01", False),          # 2026-01-01 00:00:00 Asia/Shanghai
        ("1735660799", "2024-12-31", True),          # 2024-12-31 23:59:59 Asia/Shanghai
        ("1767196800000", "2026-01-01", False),
        (1672531200, "2023-01-01", True),            # 2023-01-01 00:00:00 Asia/Shanghai
        ("", "", False),
        (None, "", False),
        ("None", "", False),
        ("nan", "", False),
        ("abc", "", False),
        ("2026-02-30", "", False),                   # invalid calendar date -> fail open (never false-cancel)
        ("2025-02-30", "", False),
        (12345, "", False),                          # small int not epoch -> unknown -> keep
    ]
    for val, exp_d, exp_pre in cases:
        assert M.parse_date_loose_ymd(val) == exp_d, (val, M.parse_date_loose_ymd(val), exp_d)
        assert S.parse_date_loose_ymd_s(val) == exp_d, (val, S.parse_date_loose_ymd_s(val), exp_d)
        assert M.is_pre2026_date_str(val) is exp_pre, (val, exp_pre)
        assert S.is_pre2026_date_str_s(val) is exp_pre, (val, exp_pre)


def test_sql_clause_and_python_filter_agree_on_explicit_strings():
    con = sqlite3.connect(":memory:")
    con.execute("CREATE TABLE queue(url TEXT PRIMARY KEY, msg_extra TEXT)")
    vals = ["2025-03-04", "2022/05/06", "2023年1月2日", "20241231", "2026-08-01", "20260101", "", None, "1767196800", "1735660799"]
    for i, v in enumerate(vals):
        ex = json.dumps({"fallback": {"post_date": v}}) if v is not None else "{}"
        con.execute("INSERT INTO queue VALUES (?,?)", (f"u{i}", ex))
    sql_kept = {r[0] for r in con.execute(f"SELECT url FROM queue q WHERE 1=1 {S._detail_2026_sql_clause('q.msg_extra')}").fetchall()}
    py_kept = {u for (u,) in con.execute("SELECT url, msg_extra FROM queue").fetchall() for u in [u[0]]} if False else {
        f"u{i}" for i, v in enumerate(vals) if S._keep_detail_row_2026(("u", "s", "", "", json.dumps({"fallback": {"post_date": v}}) if v is not None else "{}"))
    }
    for i, v in enumerate(vals):
        if S.is_pre2026_date_str_s(v):
            assert f"u{i}" not in py_kept, f"Python filter failed to exclude pre2026 {v}"
        else:
            assert f"u{i}" in py_kept, f"Python filter wrongly excluded {v}"
    # SQL must exclude all explicit YYYY- or YYYYMMDD pre-2026 strings itself
    assert "u0" not in sql_kept and "u1" not in sql_kept and "u2" not in sql_kept and "u3" not in sql_kept
    assert "u4" in sql_kept and "u5" in sql_kept and "u8" in sql_kept and "u9" in sql_kept  # u9 epoch left to Python layer


def _make_db():
    con = sqlite3.connect(":memory:")
    con.row_factory = sqlite3.Row
    con.execute("CREATE TABLE queue(url TEXT PRIMARY KEY, kind TEXT, depth INTEGER DEFAULT 0, priority REAL DEFAULT 700, status TEXT, added_at TEXT, msg_source_key TEXT, req_url TEXT, msg_extra TEXT, final_url TEXT, method TEXT, body_form TEXT, body_is_json INTEGER DEFAULT 0, referer TEXT, task_sig TEXT, attempts INTEGER DEFAULT 0, http_status INTEGER, note TEXT, fetched_at TEXT, content_kind TEXT, raw_path TEXT)")
    S.ensure_schema(con)
    con.execute("CREATE TABLE msg_source_cfg(source_key TEXT PRIMARY KEY, family TEXT, city_name TEXT, province TEXT, city_id TEXT, config_json TEXT, status TEXT)")
    con.execute("CREATE TABLE msg_records(record_id TEXT PRIMARY KEY, msg_source_key TEXT, city_id TEXT, city_name TEXT, province TEXT, in_clean_candidates INTEGER, in_historical INTEGER, post_date TEXT, detail_url TEXT, has_reply INTEGER, masked_json TEXT, first_saved_at TEXT)")
    return con


def test_maintain_band_balance_excludes_pre2026_and_stopped_and_promotes_2026_lists():
    con = _make_db()
    con.execute("INSERT INTO msg_source_cfg(source_key,family,city_name,province,city_id,config_json,status) VALUES (?,?,?,?,?,?,?)",
                ("act2026", "json_mapped", "甲市", "甲省", "100001", json.dumps({"priority_2026_source": True}), "PAGINATING"))
    con.execute("INSERT INTO msg_source_cfg(source_key,family,city_name,province,city_id,config_json,status) VALUES (?,?,?,?,?,?,?)",
                ("stopped_src", "igi", "乙市", "乙省", "100002", "{}", "STOPPED_PARSER_MISMATCH"))
    con.execute("INSERT INTO msg_source_cfg(source_key,family,city_name,province,city_id,config_json,status) VALUES (?,?,?,?,?,?,?)",
                ("prod_src", "json_mapped", "丙市", "丙省", "100003", "{}", "PAGINATING"))
    # prod_src has >=10 verified 2026 clean records (15 H2)
    for i in range(15):
        con.execute("INSERT INTO msg_records(record_id,msg_source_key,in_clean_candidates,in_historical,post_date) VALUES (?,?,?,?,?)",
                    (f"r{i}", "prod_src", 1, 0, f"2026-11-{i+1:02d}"))

    # 40 pre-2026 ISO details + 5 epoch-ms pre-2026 details for act2026
    for i in range(40):
        ex = json.dumps({"fallback": {"post_date": f"2025-03-{i+1:02d}"}})
        con.execute("INSERT INTO queue(url,kind,priority,status,added_at,msg_source_key,req_url,msg_extra) VALUES (?,?,?,?,?,?,?,?)",
                    (f"https://a.gov.cn/pre{i}", "msg_detail", 700.0, "PENDING", f"00{i:03d}", "act2026", f"https://a.gov.cn/pre{i}", ex))
    for i in range(5):
        ex = json.dumps({"fallback": {"post_date": str(1672531200000 + i * 86400000)}})
        con.execute("INSERT INTO queue(url,kind,priority,status,added_at,msg_source_key,req_url,msg_extra) VALUES (?,?,?,?,?,?,?,?)",
                    (f"https://a.gov.cn/ept{i}", "msg_detail", 700.0, "PENDING", f"ept{i:03d}", "act2026", f"https://a.gov.cn/ept{i}", ex))
    # stopped source details
    for i in range(10):
        ex = json.dumps({"fallback": {"post_date": "2026-08-01"}})
        con.execute("INSERT INTO queue(url,kind,priority,status,added_at,msg_source_key,req_url,msg_extra) VALUES (?,?,?,?,?,?,?,?)",
                    (f"https://s.gov.cn/d{i}", "msg_detail", 700.0, "PENDING", f"s{i:03d}", "stopped_src", f"https://s.gov.cn/d{i}", ex))
    # 12 H2 2026 details for act2026 (not in msg_records -> tier 0 / prio_src_sel)
    h2_urls = []
    for i in range(12):
        u = f"https://a.gov.cn/h2_{i}"
        h2_urls.append(u)
        ex = json.dumps({"fallback": {"post_date": f"2026-12-{i+1:02d}"}})
        con.execute("INSERT INTO queue(url,kind,priority,status,added_at,msg_source_key,req_url,msg_extra) VALUES (?,?,?,?,?,?,?,?)",
                    (u, "msg_detail", 700.0, "PENDING", f"h2{i:03d}", "act2026", u, ex))

    # prod_src PENDING msg_list pages stuck at HOLD=700 (history_backfill)
    list_urls = []
    for i in range(10):
        u = f"https://p.gov.cn/list_{i}"
        list_urls.append(u)
        ex = json.dumps({"page": i + 1, "p94_cat": "history_backfill"})
        con.execute("INSERT INTO queue(url,kind,priority,status,added_at,msg_source_key,req_url,msg_extra) VALUES (?,?,?,?,?,?,?,?)",
                    (u, "msg_list", 700.0, "PENDING", f"L{i:03d}", "prod_src", u, ex))
    con.commit()

    res = S.maintain_band_balance(con, now=1767000000.0)
    b145 = {r[0] for r in con.execute("SELECT url FROM queue WHERE status='PENDING' AND priority >= 725 AND priority < 730").fetchall()}
    assert not any("/pre" in u or "/ept" in u for u in b145), f"pre-2026 details leaked into band 145: {b145}"
    assert not any(u.startswith("https://s.gov.cn/") for u in b145), "stopped source details leaked into band 145"
    assert set(h2_urls).issubset(b145), f"H2 2026 details missing from band 145: expected {set(h2_urls)}, got {sorted(b145)[:30]}"
    tagged_b144 = {r[0] for r in con.execute("SELECT queue_url FROM p94_band_members WHERE band_no=144 AND category='prio_2026_list'").fetchall()}
    assert set(list_urls).issubset(tagged_b144), f"2026 list pages not promoted/tagged into band 144: {tagged_b144}"
    assert all(float(con.execute("SELECT priority FROM queue WHERE url=?", (u,)).fetchone()[0]) == 722.0 for u in list_urls)
    assert res is not None


def test_collector_run_task_zero_network_gates():
    con = sqlite3.connect(":memory:")
    con.row_factory = sqlite3.Row
    con.execute("CREATE TABLE queue(url TEXT PRIMARY KEY, kind TEXT, status TEXT, note TEXT, fetched_at TEXT)")
    con.execute("CREATE TABLE msg_source_cfg(source_key TEXT PRIMARY KEY, status TEXT, config_json TEXT)")

    class FakeGC:
        def __init__(self):
            self.db = types.SimpleNamespace(con=con)

        def heartbeat(self, *a, **k):
            return None

        def check_robots_allowed(self, url):
            raise InterruptedError("reached_rate_gate")

        def get_with_redirects(self, *a, **k):
            raise AssertionError("network fetch must never be called in zero-network gate test")

    gc = FakeGC()

    def run_case(u, kind, src_status, pd_val):
        con.execute("INSERT OR REPLACE INTO msg_source_cfg(source_key,status,config_json) VALUES (?,?,?)",
                    ("sk1", src_status, json.dumps({})))
        con.execute("INSERT OR REPLACE INTO queue(url,kind,status) VALUES (?,?,'PENDING')", (u, kind))
        ex = json.dumps({"fallback": {"post_date": pd_val}}) if pd_val is not None else "{}"
        row = {"url": u, "msg_source_key": "sk1", "kind": kind, "req_url": u, "method": "GET", "body_form": None,
               "body_is_json": 0, "referer": "", "msg_extra": ex, "priority": 700.0}
        fake_self = types.SimpleNamespace(con=con)
        r = M.MessageExtension.run_task(fake_self, gc, row)
        st = con.execute("SELECT status FROM queue WHERE url=?", (u,)).fetchone()[0]
        return r, st

    r, st = run_case("https://x.gov.cn/d1", "msg_detail", "STOPPED_PARSER_MISMATCH", "2026-08-01")
    assert r is True and st == "SKIPPED_SOURCE_STOPPED", (r, st)

    r, st = run_case("https://x.gov.cn/d2", "msg_detail", "PAGINATING", "2024-06-01")
    assert r is True and st == "CANCELLED_PRE2026_DETAIL", (r, st)

    # epoch pre-2026 detail also zero-network blocked
    r, st = run_case("https://x.gov.cn/d3", "msg_detail", "PAGINATING", "1672531200")
    assert r is True and st == "CANCELLED_PRE2026_DETAIL", (r, st)

    # msg_reply_refresh for pre-2026 record must PASS gate and reach robots/rate gate (InterruptedError -> resets PENDING, returns False)
    r, st = run_case("https://x.gov.cn/d4", "msg_reply_refresh", "PAGINATING", "2024-06-01")
    assert r is False and st == "PENDING", (r, st)

    # msg_list for pre-2026 date must NOT be blocked by detail gate
    r, st = run_case("https://x.gov.cn/l1", "msg_list", "PAGINATING", "2024-06-01")
    assert r is False and st == "PENDING", (r, st)

    # 2026 detail passes gate
    r, st = run_case("https://x.gov.cn/d5", "msg_detail", "PAGINATING", "2026-11-01")
    assert r is False and st == "PENDING", (r, st)


def test_cleanup_script_dry_run_and_apply(tmp_path):
    dbp = tmp_path / "c.sqlite"
    con = sqlite3.connect(str(dbp))
    con.row_factory = sqlite3.Row
    con.execute("CREATE TABLE queue(url TEXT PRIMARY KEY, kind TEXT, priority REAL DEFAULT 700, status TEXT, added_at TEXT, msg_source_key TEXT, msg_extra TEXT, note TEXT, fetched_at TEXT)")
    con.execute("CREATE TABLE msg_source_cfg(source_key TEXT PRIMARY KEY, status TEXT, config_json TEXT DEFAULT '{}')")
    con.execute("CREATE TABLE msg_records(record_id TEXT PRIMARY KEY, detail_url TEXT, has_reply INTEGER)")
    con.execute("CREATE TABLE p94_band_members(queue_url TEXT PRIMARY KEY, band_no INTEGER, category TEXT, assigned_epoch REAL)")
    con.execute("CREATE TABLE p94_task_category(queue_url TEXT PRIMARY KEY, category TEXT, assigned_epoch REAL)")
    con.execute("INSERT INTO msg_source_cfg VALUES ('st_src','STOPPED_HTTP_500','{}'), ('ok_src','PAGINATING','{}')")
    con.execute("INSERT INTO msg_records VALUES ('r1','https://ok.gov.cn/d100',1)")
    rows = [
        ("https://ok.gov.cn/d1", "msg_detail", "ok_src", json.dumps({"fallback": {"post_date": "2023-01-01"}})),       # pre2026 -> cancel
        ("https://ok.gov.cn/d2", "msg_reply_refresh", "ok_src", json.dumps({"fallback": {"post_date": "2023-01-01"}})), # refresh -> KEEP
        ("https://ok.gov.cn/d3", "msg_detail", "st_src", json.dumps({"fallback": {"post_date": "2026-05-01"}})),        # stopped -> cancel
        ("https://ok.gov.cn/d4", "msg_detail", "ok_src", json.dumps({"fallback": {"post_date": "2026-05-01", "detail_url": "https://ok.gov.cn/d100", "body": "x"*30, "reply": "y"*20}})),  # already complete -> cancel
        ("https://ok.gov.cn/d5", "msg_detail", "ok_src", json.dumps({"fallback": {"post_date": "2026-05-01", "detail_url": "https://ok.gov.cn/d101", "body": "x"*30, "reply": "y"*20}})),  # not in records -> KEEP
    ]
    for i, (u, k, sk, ex) in enumerate(rows):
        con.execute("INSERT INTO queue(url,kind,priority,status,added_at,msg_source_key,msg_extra) VALUES (?,?,700.0,'PENDING',?,?,?)", (u, k, f"{i}", sk, ex))
        con.execute("INSERT INTO p94_band_members VALUES (?,145,'prio_2026_detail',1.0)", (u,))
    con.commit()
    con.close()

    dry = C.run_cleanup(str(dbp), apply=False)
    assert dry["counts"].get("CANCELLED_PRE2026_DETAIL", 0) == 1, dry
    assert dry["counts"].get("SKIPPED_SOURCE_STOPPED", 0) == 1, dry
    assert dry["counts"].get("CANCELLED_ALREADY_COMPLETE", 0) == 1, dry
    con = sqlite3.connect(str(dbp))
    assert con.execute("SELECT COUNT(*) FROM queue WHERE status='PENDING'").fetchone()[0] == 5, "dry run must not mutate rows"
    con.close()

    app = C.run_cleanup(str(dbp), apply=True)
    assert app["counts"] == dry["counts"]
    con = sqlite3.connect(str(dbp))
    kept = {r[0] for r in con.execute("SELECT url FROM queue WHERE status='PENDING'").fetchall()}
    assert kept == {"https://ok.gov.cn/d2", "https://ok.gov.cn/d5"}, kept
    assert con.execute("SELECT COUNT(*) FROM p94_band_members").fetchone()[0] == 2, "band members of cancelled rows must be removed"
    con.close()
