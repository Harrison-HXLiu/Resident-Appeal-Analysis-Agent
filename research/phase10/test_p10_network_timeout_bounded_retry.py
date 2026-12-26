# -*- coding: utf-8 -*-
"""Offline tests: page-1 transient network timeout bounded backoff without killing source (ZERO network)."""
import json
import sqlite3
import types
import sys
from pathlib import Path

HERE = Path(__file__).resolve().parent
if str(HERE) not in sys.path:
    sys.path.insert(0, str(HERE))

import p92_message_collector as M  # noqa: E402
import official_global_collector_lab as GC  # noqa: E402


def _setup(src_status="PAGINATING"):
    assert GC.MIN_INTERVAL_S == 12.65
    con = sqlite3.connect(":memory:")
    con.row_factory = sqlite3.Row
    con.execute(
        "CREATE TABLE queue(url TEXT PRIMARY KEY, kind TEXT, status TEXT, priority REAL, msg_extra TEXT, note TEXT, fetched_at TEXT, msg_source_key TEXT, http_status INTEGER, final_url TEXT, raw_path TEXT)"
    )
    con.execute(
        "CREATE TABLE msg_source_cfg(source_key TEXT PRIMARY KEY, status TEXT, config_json TEXT, last_note TEXT, updated_at TEXT, last_list_epoch REAL)"
    )
    con.execute("INSERT INTO msg_source_cfg VALUES ('sk_net','PAGINATING',?,'','','0')", (json.dumps({"family": "igi"}),))
    # sibling PENDING list that must NEVER be cancelled by a page-1 network timeout
    con.execute("INSERT INTO queue(url,kind,status,priority,msg_source_key) VALUES ('u_sib','msg_list','PENDING',715.0,'sk_net')")
    u1 = "https://a.gov.cn/IGI/list?pageIndex=1"
    con.execute("INSERT INTO queue(url,kind,status,priority,msg_extra,msg_source_key) VALUES (?,?,?,?,?,?)",
                (u1, "msg_list", "PENDING", 720.0, json.dumps({"page": 1}), "sk_net"))

    class FakeGC:
        db = types.SimpleNamespace(con=con)
        calls = 0

        def heartbeat(self, *a, **k):
            return None

        def check_robots_allowed(self, url):
            return True, "ok"

        def get_with_redirects(self, *a, **k):
            FakeGC.calls += 1
            return {"status": 0, "body": b"", "headers": {}, "final_url": a[0] if a else u1, "note": "ReadTimeout simulated"}

    import tempfile
    mroot = Path(tempfile.mkdtemp(dir="/tmp"))
    (mroot / "raw").mkdir(parents=True, exist_ok=True)
    ext = types.SimpleNamespace(con=con, msg_root=mroot)
    ext.set_source_status = types.MethodType(M.MessageExtension.set_source_status, ext)
    return con, ext, FakeGC(), u1


def _row(con, u):
    r = con.execute("SELECT * FROM queue WHERE url=?", (u,)).fetchone()
    return {
        "url": r["url"], "msg_source_key": r["msg_source_key"], "kind": r["kind"], "req_url": r["url"],
        "method": "GET", "body_form": None, "body_is_json": 0, "referer": "", "msg_extra": r["msg_extra"],
        "priority": r["priority"], "status": r["status"],
    }


def test_page1_timeout_bounded_retry_keeps_source_and_siblings():
    con, ext, gc, u1 = _setup()
    # Attempt 1 -> net_retry_count 1, PENDING at priority 705, source PAGINATING, sibling untouched
    r1 = M.MessageExtension.run_task(ext, gc, _row(con, u1))
    st1, pr1, mex1 = con.execute("SELECT status, priority, msg_extra FROM queue WHERE url=?", (u1,)).fetchone()
    sst1 = con.execute("SELECT status FROM msg_source_cfg WHERE source_key='sk_net'").fetchone()[0]
    assert r1 is True and st1 == "PENDING" and float(pr1) == 705.0 and json.loads(mex1)["net_retry_count"] == 1, (r1, st1, pr1, mex1)
    assert sst1 == "PAGINATING"
    assert con.execute("SELECT status FROM queue WHERE url='u_sib'").fetchone()[0] == "PENDING", "sibling PENDING list was wrongly cancelled!"

    # Attempt 2 -> net_retry_count 2
    M.MessageExtension.run_task(ext, gc, _row(con, u1))
    st2, mex2 = con.execute("SELECT status, msg_extra FROM queue WHERE url=?", (u1,)).fetchone()
    assert st2 == "PENDING" and json.loads(mex2)["net_retry_count"] == 2

    # Attempt 3 -> SKIPPED_NETWORK_MAX_RETRY, source STILL PAGINATING, sibling STILL PENDING
    M.MessageExtension.run_task(ext, gc, _row(con, u1))
    st3 = con.execute("SELECT status FROM queue WHERE url=?", (u1,)).fetchone()[0]
    sst3 = con.execute("SELECT status FROM msg_source_cfg WHERE source_key='sk_net'").fetchone()[0]
    sib3 = con.execute("SELECT status FROM queue WHERE url='u_sib'").fetchone()[0]
    assert st3 == "SKIPPED_NETWORK_MAX_RETRY" and sst3 == "PAGINATING" and sib3 == "PENDING", (st3, sst3, sib3)
    assert gc.calls == 3, f"expected exactly 3 fetch attempts total, got {gc.calls}"


def test_http404_page1_still_stops_source_unchanged():
    con, ext, gc, u1 = _setup()

    def get404(*a, **k):
        return {"status": 404, "body": b"not found", "headers": {}, "final_url": u1, "note": "HTTP 404"}

    gc.get_with_redirects = get404
    M.MessageExtension.run_task(ext, gc, _row(con, u1))
    sst = con.execute("SELECT status FROM msg_source_cfg WHERE source_key='sk_net'").fetchone()[0]
    assert sst == "STOPPED_HTTP_404", f"HTTP 404 permanent stop behavior must remain unchanged, got {sst}"


if __name__ == "__main__":
    test_page1_timeout_bounded_retry_keeps_source_and_siblings()
    print("PASS test_page1_timeout_bounded_retry_keeps_source_and_siblings")
    test_http404_page1_still_stops_source_unchanged()
    print("PASS test_http404_page1_still_stops_source_unchanged")
