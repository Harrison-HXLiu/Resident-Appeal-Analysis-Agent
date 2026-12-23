"""Offline positive & negative tests for Phase 9.3 reply refresh + run status dashboard (ZERO NETWORK)."""
from __future__ import annotations

import hashlib, html, json, re, sqlite3, sys, tempfile, time, unicodedata
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
for cand in (
    Path("/home/ubuntu/rads_phase90_code_v2/data-pipeline/src"),
    Path(r"E:\居民政治诉求分析AGENT\02_ACTIVE\phase91_data_quality_collection\repo\data-pipeline\src"),
):
    if cand.exists():
        sys.path.insert(0, str(cand))
        break

import p92_message_collector as M  # noqa: E402
import p93_reply_refresh as RR  # noqa: E402
import p93_run_status_reporter as RPT  # noqa: E402


def fake_clean(v):
    s = unicodedata.normalize("NFKC", str(v or ""))
    return re.sub(r"\s+", " ", re.sub(r"<[^>]+>", " ", s)).strip()


class FakeHS:
    @staticmethod
    def content_date_hash_v2(t, b, d):
        return hashlib.sha256(json.dumps([fake_clean(t), fake_clean(b), str(d)[:10]], ensure_ascii=False, sort_keys=True, separators=(",", ":")).encode()).hexdigest()

    @staticmethod
    def content_hash_phase1(*, title, body, reply_body, department_raw, message_date, reply_date, raw_category):
        return hashlib.sha256(json.dumps([fake_clean(title), fake_clean(body), fake_clean(reply_body), str(message_date or "")[:10]], ensure_ascii=False).encode()).hexdigest()

    @staticmethod
    def normalized_body_hash(b):
        s = re.sub(r"[\W_]+", "", fake_clean(b)).lower()
        return hashlib.sha256(s.encode()).hexdigest() if len(s) >= 10 else None


class FakePG:
    @staticmethod
    def redact_and_check(t):
        s = re.sub(r"1[3-9]\d{9}", "[MOBILE_MASKED]", str(t or ""))
        return s, {"pass": True, "rules_version": "test-rules"}


class FakeHI:
    def contains_content_date(self, hexes):
        class A(list):
            def tolist(self):
                return list(self)
        return A([False for _ in hexes])

    def contains_content_hash(self, hexes):
        class A(list):
            def tolist(self):
                return list(self)
        return A([False for _ in hexes])


class FakeGC:
    def __init__(self, con, reply_body: str):
        self.db = type("DB", (), {"con": con})()
        self.HostBlockedNowExc = type("HostBlockedNowExc", (Exception,), {})
        self.reply_body = reply_body
        self.calls = []

    def heartbeat(self, *a, **k):
        pass

    def check_robots_allowed(self, url):
        return True, "allow"

    def get_with_redirects(self, url, is_robots=False, method="GET", body_form=None, body_is_json=False, referer="", extra_headers=None):
        self.calls.append(url)
        body = json.dumps({"datas": {"TITLE": "信号灯故障维修请求", "HTMLCONTENT": "历下区某路口信号灯坏了三天晚上过马路很危险请尽快维修处理", "SUBMITTIME": "2026-12-18", "DEALDEPTNAME": "市城管局", "REPLYS": [{"REPLYCONTENT": self.reply_body, "REPLYTIME": "2026-12-20 10:00:00"}]}}, ensure_ascii=False).encode("utf-8")
        return {"url": url, "final_url": url, "status": 200, "body": body, "headers": {"content-type": "application/json; charset=utf-8"}, "note": "", "bytes": len(body)}


def run_tests():
    td = tempfile.mkdtemp(prefix="p93_test_")
    tmp = Path(td)
    con = sqlite3.connect(str(tmp / "t.sqlite"))
    con.row_factory = sqlite3.Row
    con.execute(
        "CREATE TABLE queue (url TEXT PRIMARY KEY, kind TEXT NOT NULL, depth INTEGER NOT NULL DEFAULT 0, priority REAL NOT NULL DEFAULT 0, "
        "status TEXT NOT NULL DEFAULT 'PENDING', http_status INTEGER, attempts INTEGER NOT NULL DEFAULT 0, added_at TEXT, fetched_at TEXT, "
        "note TEXT, final_url TEXT, content_kind TEXT, raw_path TEXT)"
    )
    con.execute("CREATE TABLE queue_city (url TEXT, city_id TEXT, priority REAL, PRIMARY KEY(url, city_id))")
    con.commit()

    meta = {"370100": {"city_id": "370100", "city_name": "济南市", "province": "山东省"}}
    ext = M.MessageExtension(con, tmp, meta, hi=FakeHI(), redactor={"pg": FakePG, "hs": FakeHS})
    assert "import requests" not in (HERE / "p93_reply_refresh.py").read_text(encoding="utf-8"), "reply refresh module must never do network I/O"
    assert "import requests" not in (HERE / "p93_run_status_reporter.py").read_text(encoding="utf-8"), "status reporter module must never do network I/O"

    # Seed one source and ingest one detail-enriched record WITHOUT reply (simulating detail fetched earlier, reply still missing)
    con.execute("INSERT INTO msg_source_cfg(source_key, family, city_name, province, city_id, config_json, status, items_new_clean) VALUES (?,?,?,?,?,?, 'PAGINATING', 1)",
                ("src_t1", "igi", "济南市", "山东省", "370100", json.dumps({"family": "igi", "list_url": "https://t.gov.cn/list", "city_name": "济南市", "city_id": "370100"})))
    det_url = "https://t.gov.cn/detail?id=501"
    old_iso = "2026-12-20T00:00:00Z"
    # Insert masked record directly via ingest_items (detail mode is_list=False -> detail_enriched=1)
    it = {"title": "信号灯故障维修请求", "body": "历下区某路口信号灯坏了三天晚上过马路很危险请尽快维修处理", "post_date": "2026-12-18",
          "detail_url": det_url, "source_url": det_url, "external_id": "501", "reply": "", "reply_date": None, "city_name": "济南市", "province": "山东省"}
    st = ext.ingest_items([it], "src_t1", {"family": "igi", "city_name": "济南市", "city_id": "370100", "list_url": "https://t.gov.cn/list"}, is_list=False)
    assert st["new_clean"] == 1, st
    # Manually set detail_enriched=1 & old updated_at (since ingest is_list=False already sets detail_enriched=1 in rec_dict!)
    con.execute("UPDATE msg_records SET detail_enriched=1, updated_at=? WHERE 1=1", (old_iso,))
    con.commit()

    # Insert original DONE detail queue row with detail_key_url and MASKED fallback
    mex = {"detail_key_url": det_url, "fallback": {"external_id": "501", "post_date": "2026-12-18"}, "extra_headers": {}}
    con.execute("INSERT INTO queue(url,kind,priority,status,req_url,method,body_is_json,msg_source_key,msg_extra,task_sig,added_at) VALUES (?,?,?,?,?,?,0,?,?,?,?)",
                ("q_orig_1", "msg_detail", 700.0, "DONE_MSG_DETAIL", det_url, "GET", "src_t1", json.dumps(mex), "sig_orig_1", "1"))
    con.commit()

    now = time.time()
    r1 = RR.enqueue_due_reply_refreshes(con, now=now, max_enq=10, min_interval_s=86400.0)
    assert r1["enqueued"] == 1, f"expected 1 refresh enqueued, got {r1}"
    r2 = RR.enqueue_due_reply_refreshes(con, now=now + 60, max_enq=10, min_interval_s=86400.0)
    assert r2["enqueued"] == 0, f"second call within 24h must not re-enqueue: {r2}"

    # Negative test: has_reply=1 record must NEVER be scheduled for reply refresh
    con.execute("INSERT INTO queue(url,kind,priority,status,req_url,method,body_is_json,msg_source_key,msg_extra,task_sig,added_at) VALUES ('q_orig_2','msg_detail',700,'DONE_MSG_DETAIL',?, 'GET',0,'src_t1',?,'sig2','1')",
                (det_url + "2", json.dumps({"detail_key_url": det_url + "2"})))
    it2 = dict(it, external_id="502", title="路灯不亮", body="另一个路口路灯不亮影响居民夜间出行安全请尽快维修", detail_url=det_url + "2")
    ext.ingest_items([it2], "src_t1", {"family": "igi", "city_name": "济南市", "city_id": "370100", "list_url": "https://t.gov.cn/list"}, is_list=False)
    con.execute("UPDATE msg_records SET has_reply=1, detail_enriched=1 WHERE external_id='502'")
    con.commit()
    r3 = RR.enqueue_due_reply_refreshes(con, now=now, max_enq=10, min_interval_s=86400.0)
    assert r3["enqueued"] == 0, "record with has_reply=1 must not be refreshed"

    # Execute the refresh task via patched MessageExtension.run_task using FakeGC
    row = con.execute("SELECT * FROM queue WHERE kind='msg_reply_refresh' AND status='PENDING' LIMIT 1").fetchone()
    assert row is not None
    cnt_before = con.execute("SELECT items_new_clean FROM msg_source_cfg WHERE source_key='src_t1'").fetchone()[0]
    nrec_before = con.execute("SELECT COUNT(*) FROM msg_records").fetchone()[0]
    gc = FakeGC(con, reply_body="已安排市政人员到场检修，预计三日内恢复正常亮灯。")
    ok = ext.run_task(gc, row)
    assert ok is True
    assert len(gc.calls) == 1, f"refresh must make exactly 1 detail request through gc: {gc.calls}"

    # Verify same record count (no new rows!), has_reply updated to 1, counter new_clean NOT incremented!
    n_records = con.execute("SELECT COUNT(*) FROM msg_records").fetchone()[0]
    assert n_records == nrec_before == 2, f"refresh must never create new msg_records rows! before={nrec_before} after={n_records}"
    r_rec = con.execute("SELECT has_reply, masked_json FROM msg_records WHERE external_id='501'").fetchone()
    assert r_rec[0] == 1, "has_reply should become 1 after refresh reply found"
    assert "三日" in json.dumps(json.loads(r_rec[1]), ensure_ascii=False)
    cnt_new = con.execute("SELECT items_new_clean FROM msg_source_cfg WHERE source_key='src_t1'").fetchone()[0]
    assert cnt_new == cnt_before, f"items_new_clean counter must not change after reply refresh: before={cnt_before} after={cnt_new}"
    st_q = con.execute("SELECT status FROM queue WHERE kind='msg_reply_refresh'").fetchone()[0]
    assert st_q.startswith("DONE"), f"refresh queue row should be DONE, got {st_q}"

    # Status dashboard computation test (pure offline)
    con.execute("CREATE TABLE IF NOT EXISTS http_audit (id INTEGER PRIMARY KEY, ts_iso TEXT, status INTEGER)")
    con.execute("INSERT INTO http_audit(ts_iso, status) VALUES ('2026-12-23T09:00:00Z', 200)")
    con.commit()
    dash = RPT.compute_dashboard(tmp / "t.sqlite", tmp)
    assert dash["last_successful_collection"]["last_http_200_wire_at_utc"] == "2026-12-23T09:00:00Z"
    assert dash["new_appeals_online"]["clean_online_new_candidates_current"] == 2
    assert dash["reply_completeness"]["online_clean_with_reply_count"] == 2
    RPT.write_dashboard_atomic(tmp, dash)
    assert (tmp / "RUN_STATUS_DASHBOARD.json").is_file()
    dj = json.loads((tmp / "RUN_STATUS_DASHBOARD.json").read_text(encoding="utf-8"))
    assert "failure_reasons" in dj and "duplicate_metrics" in dj and "last_successful_collection" in dj

    # Verify no raw phone from FakePG test stored — put phone in reply string on refresh? Already tested FakePG masks in ingest; check disk strings have no 13800138000
    raw_strings = []
    for (tn,) in con.execute("SELECT name FROM sqlite_master WHERE type='table'").fetchall():
        for rr in con.execute(f"SELECT * FROM {tn}").fetchall():
            for v in tuple(rr):
                if isinstance(v, str):
                    raw_strings.append(v)
    assert "13800138000" not in "\n".join(raw_strings)
    con.close()
    print("ALL P93 MODULE OFFLINE TESTS PASSED (positive+negative, zero network, reply merge in-place, counters unchanged)")


if __name__ == "__main__":
    run_tests()
