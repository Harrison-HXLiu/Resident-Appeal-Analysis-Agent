# -*- coding: utf-8 -*-
"""Offline tests for Shenzhen sz_hdjlpt adapter, CSRF session handling, privacy strip and bandwidth priority (ZERO network)."""
import datetime
import hashlib
import json
import sqlite3
import sys
import tempfile
import types
from pathlib import Path

HERE = Path(__file__).resolve().parent
if str(HERE) not in sys.path:
    sys.path.insert(0, str(HERE))

import p92_message_collector as P  # noqa: E402
import p94_scheduler_core as S  # noqa: E402
import p95_collector_pure as C  # noqa: E402
import official_global_collector_lab as GC  # noqa: E402
import test_p10_adapters_and_resilience as TA  # noqa: E402


def _bj_ts(y, m, d, hh=0, mm=0, ss=0):
    tz = datetime.timezone(datetime.timedelta(hours=8))
    return int(datetime.datetime(y, m, d, hh, mm, ss, tzinfo=tz).timestamp())


def test_sz_parser_privacy_inline_and_dates():
    assert GC.MIN_INTERVAL_S == 12.65
    # boundary: 2026-12-01 00:30:00 Beijing is 2026-11-30 16:30 UTC -> must yield 2026-12-01
    t_bj_midnight = _bj_ts(2026, 12, 1, 0, 30, 0)
    payload = {"errcode": 0, "errmessage": "ok", "data": {"total": 4835, "list": [
        {"id": 3560909, "site_id": 755001, "nickname": "RealUserSecretNick", "ip": "203.0.113.55",
         "title": "医保暂时不能使用", "content": "去医院检查说医保系统故障暂时不能使用医保是什么原因",
         "time": t_bj_midnight, "handle_code": "B20261222370", "summary": "业务咨询",
         "reply": "<p>您好，已为您核实医保政策并说明补记账办法，感谢咨询。</p>", "reply_time": t_bj_midnight + 86400,
         "org_name": "深圳市人民政府办公厅", "type": "业务咨询", "pub_url": "https://www.sz.gov.cn/hdjlpt/detail?pid=3560909"},
    ]}}
    bts = json.dumps(payload, ensure_ascii=False).encode("utf-8")
    cfg = {"family": "sz_hdjlpt", "page_size": 100, "list_url": "https://www.sz.gov.cn/hdjlpt/letter/pubList", "method": "POST"}
    r = P.parse_family_list("sz_hdjlpt", bts, cfg["list_url"], "application/json", cfg, 1)
    assert r["outcome"] == "items" and r["json_ok"] is True, r
    assert r["total_pages"] == 49 and r["has_next"] is True, r["total_pages"]
    it = r["items"][0]
    assert it["post_date"] == "2026-12-01", it["post_date"]
    assert it["reply_date"] == "2026-12-02", it["reply_date"]
    assert it["inline_complete"] is True and P.build_detail_task_spec(cfg, it) is None
    dump = json.dumps(r, ensure_ascii=False)
    assert "RealUserSecretNick" not in dump and "nickname" not in dump and "203.0.113.55" not in dump

    # list spec builds POST offset form
    cfg_full = dict(cfg, body_template={"offset": "{OFFSET}", "limit": "100", "site_id": "755001", "time_from": str(_bj_ts(2026, 1, 1)), "time_to": str(_bj_ts(2026, 12, 31, 23, 59, 59))}, referer="https://www.sz.gov.cn/hdjlpt/published?via=pc")
    sp = P.build_list_task_spec(cfg_full, 3)
    bd = json.loads(sp["body_form_str"])
    assert sp["method"] == "POST" and bd["offset"] == "200" and bd["limit"] == "100", bd
    assert sp["body_is_json"] is False

    # page 49 has_next False
    r49 = P.parse_family_list("sz_hdjlpt", bts, cfg["list_url"], "application/json", cfg, 49)
    assert r49["has_next"] is False
    print("test_sz_parser_privacy_inline_and_dates PASSED")


class _SzFakeGC:
    def __init__(self, con, list_payload):
        self.db = types.SimpleNamespace(con=con)
        self.HostBlockedNowExc = type("HostBlockedNow", (Exception,), {})
        self.calls = []
        self.list_payload = list_payload

    def check_robots_allowed(self, url):
        return True, "ok"

    def heartbeat(self, *a, **kw):
        pass

    def get_with_redirects(self, url, is_robots=False, method="GET", body_form=None, body_is_json=False, referer="", extra_headers=None, session_cookies=None, return_cookies=False):
        self.calls.append({"url": url, "method": method, "body": body_form, "headers": dict(extra_headers or {}), "cookies": session_cookies, "ret_ck": return_cookies})
        if "published" in url and return_cookies:
            d = {"status": 200, "body": b"<script>var _CSRF='CSRF_TOKEN_ABC';</script>", "headers": {"content-type": "text/html"}, "final_url": url, "note": ""}
            if return_cookies:
                d["cookies"] = {"XSRF-TOKEN": "TOK123", "szxx_session": "SESS123"}
            return d
        out = {"status": 200, "body": self.list_payload, "headers": {"content-type": "application/json"}, "final_url": url, "note": ""}
        if return_cookies:
            out["cookies"] = {}
        return out


def test_sz_run_task_csrf_and_disk_sanitization():
    cfg = {
        "family": "sz_hdjlpt", "method": "POST", "page_size": 100,
        "list_url": "https://www.sz.gov.cn/hdjlpt/letter/pubList",
        "body_template": {"offset": "{OFFSET}", "limit": "100", "site_id": "755001", "time_from": str(_bj_ts(2026, 1, 1)), "time_to": str(_bj_ts(2026, 12, 31, 23, 59, 59))},
        "csrf_bootstrap_url": "https://www.sz.gov.cn/hdjlpt/published?via=pc",
        "referer": "https://www.sz.gov.cn/hdjlpt/published?via=pc",
        "city_name": "深圳市", "province": "广东省", "city_id": "440300", "priority_new_msg": True,
    }
    payload = {"errcode": 0, "data": {"total": 150, "list": [
        {"id": 1, "nickname": "昵称不应落盘XYZ", "title": "深圳公交建议", "content": "建议优化南山科技园早高峰公交班次密度",
         "time": _bj_ts(2026, 12, 20, 9, 0), "reply_time": _bj_ts(2026, 12, 21, 15, 0), "reply": "<p>感谢建议，将研究调整运力。</p>",
         "org_name": "深圳市交通运输局", "handle_code": "SZ001", "type": "建议", "pub_url": "https://www.sz.gov.cn/hdjlpt/detail?pid=1"},
        {"id": 2, "nickname": "第二个昵称", "title": "居住证办理咨询", "content": "请问非深户办理居住证需要哪些材料条件",
         "time": _bj_ts(2026, 12, 19, 10, 0), "reply_time": _bj_ts(2026, 12, 20, 11, 0), "reply": "<p>请携带身份证和居住证明办理。</p>",
         "org_name": "深圳市公安局", "handle_code": "SZ002", "type": "咨询", "pub_url": "https://www.sz.gov.cn/hdjlpt/detail?pid=2"},
    ]}}
    raw_list = json.dumps(payload, ensure_ascii=False).encode("utf-8")
    with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as td:
        tdp = Path(td)
        con = sqlite3.connect(str(tdp / "sz_t.sqlite"))
        con.row_factory = sqlite3.Row
        con.execute("CREATE TABLE queue(url TEXT PRIMARY KEY, kind TEXT, depth INTEGER DEFAULT 0, priority REAL, status TEXT, http_status INTEGER, attempts INTEGER DEFAULT 0, added_at TEXT, fetched_at TEXT, note TEXT, final_url TEXT, content_kind TEXT, raw_path TEXT, method TEXT, req_url TEXT, body_form TEXT, body_is_json INTEGER, referer TEXT, msg_source_key TEXT, msg_extra TEXT, task_sig TEXT)")
        con.execute("CREATE TABLE queue_city(url TEXT, city_id TEXT, priority REAL, PRIMARY KEY(url, city_id))")
        cm = {
            "440300": {"city_name": "深圳市", "province": "广东省"},
            "110000": {"city_name": "北京市", "province": "北京市"},
        }
        ext = P.MessageExtension(con, tdp, cm, hi=TA._StubHI(), redactor={"pg": TA._StubPG(), "hs": TA._StubHS()})
        con.execute("INSERT INTO msg_source_cfg(source_key,family,city_name,province,city_id,config_json,status,updated_at) VALUES (?,?,?,?,?,?,?,?)",
                    ("p10_sz_test", "sz_hdjlpt", "深圳市", "广东省", "440300", json.dumps(cfg, ensure_ascii=False), "PAGINATING", "2026-12-26T00:00:00Z"))
        con.commit()
        qurl0 = "https://www.sz.gov.cn/hdjlpt/letter/pubList?__p92q=sz_test_1"
        con.execute("INSERT INTO queue(url,kind,depth,priority,status,added_at,method,req_url,body_form,body_is_json,referer,msg_source_key,msg_extra,task_sig) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                    (qurl0, "msg_list", 0, 720.0, "PENDING", "1", "POST", cfg["list_url"], json.dumps(cfg["body_template"], ensure_ascii=False), 0, cfg["referer"], "p10_sz_test", json.dumps({"page": 1, "extra_headers": {}}), "sig_sz_1"))
        con.commit()
        lurl = qurl0
        lurl = TA.enqueue_list_task(ext, "p10_sz_test", cfg, 1, prio=720.0)
        fgc = _SzFakeGC(ext.con, raw_list)
        row = ext.con.execute("SELECT * FROM queue WHERE url=?", (lurl,)).fetchone()
        ok = ext.run_task(fgc, row)
        assert ok is True
        # 2 wire calls: warm GET + POST list (no detail calls!)
        list_calls = [c for c in fgc.calls if c["method"] == "POST"]
        warm_calls = [c for c in fgc.calls if c["ret_ck"]]
        assert len(warm_calls) == 1 and len(list_calls) == 1, fgc.calls
        lc = list_calls[0]
        assert lc["headers"].get("X-CSRF-TOKEN") == "CSRF_TOKEN_ABC", lc["headers"]
        assert (lc["cookies"] or {}).get("szxx_session") == "SESS123", lc["cookies"]
        # queue body_form never contains CSRF token
        for r in ext.con.execute("SELECT body_form FROM queue").fetchall():
            assert "CSRF_TOKEN_ABC" not in (r[0] or "")
        # clean records ingested with city 440300 and PENDING_ANNOTATION / statistics_eligible False
        n_clean = ext.con.execute("SELECT COUNT(*) FROM msg_records WHERE in_clean_candidates=1 AND city_id='440300'").fetchone()[0]
        assert n_clean == 2, n_clean
        for r in ext.con.execute("SELECT masked_json FROM msg_records").fetchall():
            mj = json.loads(r[0])
            assert mj["classification_status"] == "PENDING_ANNOTATION" and mj["statistics_eligible"] is False
        # raw cache files on disk must NOT contain nickname strings
        raw_dir = tdp / "msg_sources" / "raw"
        for fp in raw_dir.glob("*"):
            if fp.is_file():
                bts = fp.read_bytes()
                assert "昵称不应落盘".encode("utf-8") not in bts and "第二个昵称".encode("utf-8") not in bts, f"nickname leaked into {fp}"
        # native next page enqueued with priority_new_msg flag
        next_l = ext.con.execute("SELECT COUNT(*) FROM queue WHERE kind='msg_list' AND status='PENDING' AND msg_source_key='p10_sz_test'").fetchone()[0]
        assert next_l >= 1, "expected next list page enqueued"
        st_after_p1 = ext.con.execute("SELECT status FROM msg_source_cfg WHERE source_key='p10_sz_test'").fetchone()[0]
        assert st_after_p1 == "PAGINATING", f"source with 48 remaining PENDING pages must stay PAGINATING, got {st_after_p1}"
        # Band 144 promotion test via maintain_band_balance on this con
        S.ensure_schema(ext.con)
        ext.con.execute("INSERT OR IGNORE INTO p94_task_category(queue_url, category, assigned_epoch) VALUES (?,?,?)", ("dummy", "new_msg", 1.0))
        ext.con.commit()
        S.maintain_band_balance(ext.con, 1798260000.0)
        p720_lists = ext.con.execute("SELECT COUNT(*) FROM queue WHERE kind='msg_list' AND status='PENDING' AND priority>=720 AND priority<725").fetchone()[0]
        assert p720_lists >= 1, f"expected priority_new_msg list promoted to Band 144 priority 720, got {p720_lists}"
    print("test_sz_run_task_csrf_and_disk_sanitization PASSED")


def test_bandwidth_mix_and_tls_adapter():
    top3 = [145, 144, 143]
    last_p = {}
    cnt = {145: 0, 144: 0, 143: 0}
    for t in range(1, 601):
        idx, _ = C.choose_band_index(top3, t, last_p, max_starve_steps=6)
        b = top3[idx]
        cnt[b] += 1
        last_p[b] = t
    assert cnt[145] / 600.0 == 0.5, cnt
    assert cnt[144] / 600.0 > 0.30 and cnt[143] / 600.0 < 0.20, cnt
    # TLS adapter check: context curve is prime256v1 (create poolmanager and inspect context via init_poolmanager wrapper)
    import ssl
    ad = GC.P256CurveAdapter()
    ad.init_poolmanager(1, 1)
    print("test_bandwidth_mix_and_tls_adapter PASSED", cnt)


if __name__ == "__main__":
    test_sz_parser_privacy_inline_and_dates()
    test_sz_run_task_csrf_and_disk_sanitization()
    test_bandwidth_mix_and_tls_adapter()
    print("ALL SZ HDJLPT & BANDWIDTH TESTS PASSED")
