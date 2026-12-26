# -*- coding: utf-8 -*-
"""Phase 10 offline unit tests for new adapters & deep-page resilience (ZERO network I/O)."""
from __future__ import annotations

import hashlib
import json
import os
import sqlite3
import sys
import tempfile
import time
from pathlib import Path

HERE = Path(__file__).resolve().parent
REPO = HERE.parents[1]
for p in (str(HERE), str(REPO), str(REPO / "data-pipeline" / "src")):
    if p not in sys.path:
        sys.path.insert(0, p)

import p92_message_collector as P  # noqa: E402


class _StubPG:
    @staticmethod
    def redact_and_check(txt):
        import re
        t = re.sub(r"1[3-9]\d{9}", "[手机号]", txt or "")
        return t, {"pass": True, "rules_version": "test-stub-1"}


class _StubHS:
    @staticmethod
    def content_date_hash_v2(title, body, pd_s):
        return hashlib.sha256(f"{title}|{body}|{pd_s}".encode()).hexdigest()

    @staticmethod
    def content_hash_phase1(title, body, reply_body=None, department_raw=None, message_date=None, reply_date=None, raw_category=None):
        return hashlib.sha256(f"{title}|{body}|{reply_body}|{department_raw}|{message_date}".encode()).hexdigest()

    @staticmethod
    def normalized_body_hash(body):
        return hashlib.sha256(("".join(ch for ch in (body or "") if ch.isalnum()))[:80].encode()).hexdigest() if body and len(body) >= 40 else None


class _StubHI:
    def contains_content_date(self, lst):
        class R(list):
            def tolist(self):
                return list(self)
        return R([False] * len(lst))

    def contains_content_hash(self, lst):
        class R(list):
            def tolist(self):
                return list(self)
        return R([False] * len(lst))


_LAST_CON = None


class FakeGC:
    def __init__(self, responses, robots_ok=True):
        self.responses = list(responses)
        self.robots_ok = robots_ok
        self.calls = []
        self.HostBlockedNowExc = type("HostBlockedNow", (Exception,), {})
        import types
        self.db = types.SimpleNamespace(con=_LAST_CON)

    class _DB:
        def __init__(self):
            self.con = None

    def check_robots_allowed(self, url):
        return self.robots_ok, "ok" if self.robots_ok else "robots_disallow_all"

    def heartbeat(self, *a, **kw):
        pass

    def get_with_redirects(self, url, is_robots=False, method="GET", body_form=None, body_is_json=False, referer="", extra_headers=None):
        self.calls.append((method, url, body_form))
        item = self.responses.pop(0)
        if callable(item):
            item = item(url, method, body_form)
        return {
            "status": item.get("status", 200), "body": item.get("body", b""),
            "headers": {"content-type": item.get("ct", "text/html; charset=utf-8")},
            "final_url": url, "note": item.get("note", ""), "truncated": False,
        }


def make_ext(tmp: Path, sk: str, cfg: dict, status="PAGINATING"):
    global _LAST_CON
    con = sqlite3.connect(str(tmp / "t.sqlite"))
    _LAST_CON = con
    con.row_factory = sqlite3.Row
    con.execute(
        "CREATE TABLE queue(url TEXT PRIMARY KEY, kind TEXT, depth INTEGER DEFAULT 0, priority REAL, status TEXT, http_status INTEGER, attempts INTEGER DEFAULT 0, added_at TEXT, fetched_at TEXT, note TEXT, final_url TEXT, content_kind TEXT, raw_path TEXT, method TEXT, req_url TEXT, body_form TEXT, body_is_json INTEGER, referer TEXT, msg_source_key TEXT, msg_extra TEXT, task_sig TEXT)"
    )
    city_meta = {
        "110000": {"city_name": "北京市", "province": "北京市"},
        "310000": {"city_name": "上海市", "province": "上海市"},
        "500000": {"city_name": "重庆市", "province": "重庆市"},
        "460200": {"city_name": "三亚市", "province": "海南省"},
        "120000": {"city_name": "天津市", "province": "天津市"},
    }
    con.execute("CREATE TABLE IF NOT EXISTS queue_city(url TEXT, city_id TEXT, priority REAL, PRIMARY KEY(url, city_id))")
    ext = P.MessageExtension(con, tmp, city_meta, hi=_StubHI(), redactor={"pg": _StubPG(), "hs": _StubHS()})
    con.execute(
        "INSERT INTO msg_source_cfg(source_key,family,city_name,province,city_id,config_json,status,updated_at) VALUES (?,?,?,?,?,?,?,?)",
        (sk, cfg["family"], cfg.get("city_name"), cfg.get("province"), cfg.get("city_id"), json.dumps(cfg, ensure_ascii=False), status, "2026-12-25T00:00:00Z"),
    )
    con.commit()
    return ext


def fetch_queue_row(con, kind="msg_list", latest=True):
    q = "SELECT * FROM queue WHERE kind=? ORDER BY added_at DESC, rowid DESC LIMIT 1" if latest else "SELECT * FROM queue WHERE kind=? LIMIT 1"
    return con.execute(q, (kind,)).fetchone()


def enqueue_list_task(ext, sk, cfg, page, prio=715.0):
    spec = P.build_list_task_spec(cfg, page)
    qurl = f"{spec['req_url']}{'&' if '?' in spec['req_url'] else '?'}__p92q=test{sk}{page}{prio}"
    mex = {"page": page, "p94_cat": "history_backfill", "extra_headers": spec.get("extra_headers") or {}}
    ext.con.execute(
        "INSERT OR REPLACE INTO queue(url,kind,depth,priority,status,added_at,method,req_url,body_form,body_is_json,referer,msg_source_key,msg_extra,task_sig) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
        (qurl, "msg_list", 0, prio, "PENDING", f"{1000+page}.{int(prio)}", spec["method"], spec["req_url"], spec["body_form_str"], 1 if spec["body_is_json"] else 0, spec.get("referer"), sk, json.dumps(mex), hashlib.sha1(qurl.encode()).hexdigest()),
    )
    ext.con.commit()
    return qurl


def run_one(ext, gc):
    row = ext.con.execute("SELECT * FROM queue WHERE status='PENDING' ORDER BY priority DESC, added_at ASC LIMIT 1").fetchone()
    assert row is not None, "no PENDING row to run"
    return ext.run_task(gc, row)


def test_beijing_hdjl_end_to_end():
    cfg = {
        "family": "beijing_hdjl", "method": "POST", "page_size": 20, "params_in_query": True,
        "list_url": "https://www.beijing.gov.cn/hudong/hdjl/sindex/bjah-index-hdjl!letterListJson.action",
        "body_template": {"keyword": "", "letterType": "0", "page.pageNo": "{PAGE}", "page.pageSize": "20", "orgtitleLength": "26"},
        "city_name": "北京市", "province": "北京市", "city_id": "110000",
        "referer": "https://www.beijing.gov.cn/hudong/hdjl/sindex/hdjl-xjxd.html",
    }
    sp = P.build_list_task_spec(cfg, 2)
    assert sp["method"] == "POST" and "page.pageNo=2" in sp["req_url"] and "page.pageSize=20" in sp["req_url"], sp

    raw_js = (
        "var data={list:["
        "{originalId:'1001', letterType:'1', letterTypeName:'咨询', letterTitle:'北京道路咨询标题一', showLetterTitle:'北京道路咨询标题一', writeDate:'2026-12-20', replyDate:'2026-12-22', orgNames:'北京市交通局', showOrgNames:'北京市交通委'},"
        "{originalId:'1002', letterType:'2', letterTypeName:'建议', letterTitle:'北京地铁建议标题二', showLetterTitle:'北京地铁建议标题二', writeDate:'2026-12-21', replyDate:'2026-12-23', orgNames:'北京市交通委', showOrgNames:'北京市交通委'},"
        "{originalId:'1003', letterType:'3', letterTypeName:'投诉', letterTitle:'北京噪音投诉标题三', showLetterTitle:'北京噪音投诉标题三', writeDate:'2026-12-22', replyDate:'2026-12-24', orgNames:'北京生态环境局', showOrgNames:'北京市生态环境局'}"
        "]};"
    )
    r = P.parse_family_list("beijing_hdjl", raw_js.encode("gbk"), cfg["list_url"], "text/plain", cfg, 1)
    assert r["outcome"] == "items" and len(r["items"]) == 3, r
    assert "consultDetail.flow?originalId=1001" in r["items"][0]["detail_url"], r["items"][0]
    assert "suggesDetail.flow?originalId=1002" in r["items"][1]["detail_url"]
    assert "complainDetail.flow?originalId=1003" in r["items"][2]["detail_url"]
    assert r["items"][0]["external_id"] == "1_1001" and r["items"][0]["post_date"] == "2026-12-20"

    det_html = (
        "<html><body>"
        "<div class='row clearfix my-5 o-border p-2'><strong>问题</strong><div class='text-format'>这是一段北京市居民诉求正文内容，长度充分满足门禁。</div></div>"
        "<div class='row clearfix my-5 o-border p-2'><strong>北京市交通委员会</strong><div class='text-format'>尊敬的市民您好，您反映的问题已收悉并办理完毕，现答复如下。</div></div>"
        "</body></html>"
    ).encode("utf-8")
    d = P.parse_family_detail("beijing_hdjl", det_html, r["items"][0]["detail_url"], "text/html", cfg, {"post_date": "2026-12-20", "reply_date": "2026-12-22", "external_id": "1_1001"})
    assert "北京市居民诉求正文内容" in d["body"] and "收悉并办理完毕" in d["reply"] and d["dept"] == "北京市交通委员会", d

    with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as td:
        ext = make_ext(Path(td), "p10_bj_test", cfg)
        lurl = enqueue_list_task(ext, "p10_bj_test", cfg, 1)
        ext.run_task(FakeGC([{"body": raw_js.encode("gbk"), "ct": "application/javascript"}]), ext.con.execute("SELECT * FROM queue WHERE url=?", (lurl,)).fetchone())
        pend_det = ext.con.execute("SELECT COUNT(*) FROM queue WHERE kind='msg_detail' AND status='PENDING'").fetchone()[0]
        assert pend_det == 3, pend_det
        assert ext.con.execute("SELECT COUNT(*) FROM msg_records").fetchone()[0] == 0
        dgc = FakeGC([{"body": det_html, "ct": "text/html"} for _ in range(3)])
        for _ in range(3):
            run_one(ext, dgc)
        n = ext.con.execute("SELECT COUNT(*) FROM msg_records WHERE in_clean_candidates=1 AND city_id='110000' AND has_reply=1 AND post_date='2026-12-20'").fetchone()[0]
        assert n == 1, ext.con.execute("SELECT city_id, post_date, masked_json FROM msg_records").fetchall()
        mj = json.loads(ext.con.execute("SELECT masked_json FROM msg_records LIMIT 1").fetchone()[0])
        assert mj["classification_status"] == "PENDING_ANNOTATION" and mj["statistics_eligible"] is False
    print("test_beijing_hdjl_end_to_end PASSED")


def test_shanghai_detail_id_map_and_tj_cq_onclick():
    cfg_sh = {
        "family": "html_mapped", "method": "GET",
        "list_url": "https://service.shanghai.gov.cn/zmhd12345/web/index.aspx",
        "page_url_template": "https://service.shanghai.gov.cn/zmhd12345/web/index.aspx",
        "link_xpath": "//a[contains(@href,'detail.aspx')]", "link_regex": r"detail\.aspx\?id=",
        "detail_id_map": {"title": "appTitle", "post_date": "appStartTime", "body": "appContent", "dept": "appStruName", "reply_date": "appCreateTime", "reply": "appReply"},
        "city_name": "上海市", "province": "上海市", "city_id": "310000",
    }
    sh_list_html = (
        "<html><body><table><tr>"
        "<td><a href='https://service.shanghai.gov.cn/zmhd12345/web/detail.aspx?id=ABC123'>上海绿化养护问题咨询</a></td>"
        "<td>上海市绿化市容局</td><td>2026-12-20</td><td>2026-12-22</td></tr></table></body></html>"
    ).encode("utf-8")
    rl = P.parse_family_list("html_mapped", sh_list_html, cfg_sh["list_url"], "text/html", cfg_sh, 1)
    assert rl["outcome"] == "items" and len(rl["items"]) == 1 and rl["items"][0]["post_date"] == "2026-12-20", rl
    sh_det_html = (
        "<html><body>"
        "<li id='appTitle'>上海绿化养护问题咨询</li>"
        "<li id='appStartTime'>2026-12-20 09:30</li>"
        "<li id='appContent'>反映小区周边道路绿化养护不到位，希望有关部门尽快核查处理。</li>"
        "<li id='appStruName'>上海市绿化和市容管理局</li>"
        "<li id='appCreateTime'>2026-12-22 15:00</li>"
        "<li id='appReply'>您好，您的诉求已转交属地管理部门核实处理，感谢您的监督。</li>"
        "</body></html>"
    ).encode("utf-8")
    with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as td:
        ext = make_ext(Path(td), "p10_sh_test", cfg_sh)
        lurl = enqueue_list_task(ext, "p10_sh_test", cfg_sh, 1)
        ext.run_task(FakeGC([{"body": sh_list_html}]), ext.con.execute("SELECT * FROM queue WHERE url=?", (lurl,)).fetchone())
        dgc = FakeGC([{"body": sh_det_html}])
        run_one(ext, dgc)
        row = ext.con.execute("SELECT city_id, has_reply, post_date, masked_json FROM msg_records").fetchone()
        assert row and row[0] == "310000" and row[1] == 1 and row[2] == "2026-12-20", row
        mj = json.loads(row[3])
        assert "绿化养护不到位" in mj["content_masked"] and "感谢您的监督" in mj["reply_masked"], mj

    # Chongqing liuyanzhaiyao via default LABEL_ALIASES (no explicit map needed) + explicit map
    cfg_cq = {"family": "html_mapped", "list_url": "https://www.cq.gov.cn/hdjl/cqhlwdc/lyxd1/", "city_name": "重庆市", "province": "重庆市", "city_id": "500000"}
    cq_html = (
        "<html><body><ul>"
        "<li>留言标题</li><li>重庆路灯不亮问题</li>"
        "<li>留言时间</li><li>2026-12-19</li>"
        "<li>留言摘要</li><li>渝中区某路段路灯连续多日不亮，影响居民夜间出行安全，请尽快维修。</li>"
        "<li>答复单位</li><li>重庆市城市管理局</li>"
        "<li>答复日期</li><li>2026-12-21</li>"
        "<li>答复内容</li><li>已安排维修人员现场检修并恢复照明，感谢市民关注。</li>"
        "</ul></body></html>"
    ).encode("utf-8")
    dcq = P.parse_family_detail("html_mapped", cq_html, "https://www.cq.gov.cn/x.html", "text/html", cfg_cq, {"external_id": "cq1"})
    assert "路灯连续多日不亮" in dcq.get("body", "") and "恢复照明" in dcq.get("reply", "") and dcq.get("post_date") == "2026-12-19", dcq

    # Tianjin onclick jumpToDetail + PAGE0 template
    cfg_tj = {
        "family": "html_mapped", "list_url": "https://www.tj.gov.cn/zmhd/wmfkxd/",
        "first_page_url": "https://www.tj.gov.cn/zmhd/wmfkxd/",
        "page_url_template": "https://www.tj.gov.cn/zmhd/wmfkxd/index_{PAGE0}.html",
        "row_xpath": "//div[contains(@class,'list-item')]", "prefer_onclick": True,
        "link_onclick_regex": r"jumpToDetail\('([^']+)'\)",
        "city_name": "天津市", "province": "天津市",
    }
    sp2 = P.build_list_task_spec(cfg_tj, 2)
    assert sp2["req_url"].endswith("index_1.html"), sp2
    tj_html = (
        "<html><body><div class='list-item'>"
        "<a href='javascript:;' onclick=\"jumpToDetail('/zmhd/wmfkxd/detail/777.html')\" title='天津供热温度不达标咨询'></a>"
        "<span class='list-item-date'>2026-12-18</span></div></body></html>"
    ).encode("utf-8")
    rtj = P.parse_family_list("html_mapped", tj_html, cfg_tj["list_url"], "text/html", cfg_tj, 1)
    assert len(rtj["items"]) == 1 and rtj["items"][0]["detail_url"] == "https://www.tj.gov.cn/zmhd/wmfkxd/detail/777.html", rtj

    # empty body returns empty not parse_error
    re_ = P.parse_family_list("html_mapped", b"   ", "https://www.example.gov.cn/", "text/html", cfg_tj, 3)
    assert re_["outcome"] == "empty", re_
    print("test_shanghai_detail_id_map_and_tj_cq_onclick PASSED")


def test_sanya_and_tianjin_json_mapped():
    cfg_sy = {
        "family": "json_mapped", "method": "GET", "page_size": 10,
        "list_url": "https://www.sanya.gov.cn/api/g/sygov/viewOrdersInfo",
        "body_template": {"keyword": "", "no": "", "deptId": "12345", "page": "{PAGE}", "pageSize": 10, "wpType": ""},
        "rows_paths": ["data.wpInfos"], "total_pages_path": "totalPage",
        "field_map": {"title": "note", "body": "summary", "external_id": "wpid", "post_date": "starttime", "category": "wpType"},
        "detail_url_template": "https://www.sanya.gov.cn/api/g/sygov/viewOrderNoOpenDetail?no={EXT_ID}",
        "detail_root_paths": ["data"],
        "detail_field_map": {
            "title": "wpInfo.note", "body": "wpInfo.summary", "post_date": "wpInfo.starttime", "category": "wpInfo.wpType",
            "reply": "wpHandleLogs.message", "reply_date": "wpHandleLogs.operatetime", "dept": "wpHandleLogs.dept",
        },
        "city_name": "三亚市", "province": "海南省", "city_id": "460200",
    }
    sy_list = json.dumps({"totalPage": 50, "data": {"wpInfos": [
        {"wpid": "SY001", "note": "三亚酒店噪声投诉", "starttime": "2026-12-20 10:00:00"},
        {"wpid": "SY002", "note": "三亚公交班次建议", "starttime": "2026-12-19 11:00:00"},
        {"wpid": "SY003", "note": "三亚小区停车问题", "starttime": "2026-12-18 12:00:00"},
    ]}}, ensure_ascii=False).encode("utf-8")
    rsy = P.parse_family_list("json_mapped", sy_list, cfg_sy["list_url"], "application/json", cfg_sy, 1)
    assert rsy["outcome"] == "items" and rsy["total_pages"] == 50 and len(rsy["items"]) == 3, rsy
    assert rsy["items"][0]["post_date"] == "2026-12-20" and rsy["items"][0]["external_id"] == "SY001", rsy["items"][0]
    dspec = P.build_detail_task_spec(cfg_sy, rsy["items"][0])
    assert dspec["req_url"] == "https://www.sanya.gov.cn/api/g/sygov/viewOrderNoOpenDetail?no=SY001", dspec

    sy_det = json.dumps({"data": {
        "wpInfo": {"wpid": "SY001", "note": "三亚酒店噪声投诉", "summary": "某酒店夜间施工噪声扰民持续多日，请求相关部门处理。", "starttime": "2026-12-20 10:00:00", "wpType": "投诉"},
        "wpHandleLogs": [{"operatetime": "2026-12-21 16:00:00", "dept": "三亚市综合行政执法局", "message": "已现场核查并责令施工方停止夜间违规施工。"}],
    }}, ensure_ascii=False).encode("utf-8")
    dsy = P.parse_family_detail("json_mapped", sy_det, dspec["req_url"], "application/json", cfg_sy, {"external_id": "SY001", "post_date": "2026-12-20"})
    assert "夜间施工噪声扰民" in dsy["body"] and "责令施工方" in dsy["reply"] and dsy["dept"] == "三亚市综合行政执法局" and dsy["reply_date"] == "2026-12-21", dsy

    with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as td:
        ext = make_ext(Path(td), "p10_sy_test", cfg_sy)
        lurl = enqueue_list_task(ext, "p10_sy_test", cfg_sy, 1)
        ext.run_task(FakeGC([{"body": sy_list, "ct": "application/json"}]), ext.con.execute("SELECT * FROM queue WHERE url=?", (lurl,)).fetchone())
        dgc = FakeGC([{"body": sy_det, "ct": "application/json"} for _ in range(3)])
        for _ in range(3):
            run_one(ext, dgc)
        cnt = ext.con.execute("SELECT COUNT(*) FROM msg_records WHERE in_clean_candidates=1 AND city_id='460200' AND has_reply=1").fetchone()[0]
        assert cnt == 3, ext.con.execute("SELECT COUNT(*), city_id, has_reply FROM msg_records GROUP BY city_id, has_reply").fetchall()

    # Tianjin list with ms epoch date + external_id list
    cfg_tj = {
        "family": "json_mapped", "method": "GET", "page_size": 10,
        "list_url": "https://jyhpt.tj.gov.cn/IGI/wzxxweb/publicList",
        "body_template": {"currPage": "{PAGE}", "pageSize": 10},
        "rows_paths": ["datas.ldata"],
        "field_map": {"external_id": ["unid", "xfjunid"], "body": "pubContent", "reply": "pubDfContent", "post_date": "gksj"},
        "detail_url_template": "https://jyhpt.tj.gov.cn/IGI/wzxxweb/publicItem?id={EXT_ID}",
        "detail_root_paths": ["datas"],
        "detail_field_map": {"body": "pubContent", "reply": "pubDfContent", "post_date": "gksj"},
        "city_name": "天津市", "province": "天津市", "city_id": "120000",
    }
    tj_list = json.dumps({"statusCode": 200, "datas": {"ldata": [
        {"xfjunid": "XF999", "pubContent": "天津老旧小区加装电梯政策咨询，请主管部门予以解答说明。", "pubDfContent": "您好，加装电梯补贴政策如下所述。", "gksj": 1797907200000},
    ]}}, ensure_ascii=False).encode("utf-8")
    rtj = P.parse_family_list("json_mapped", tj_list, cfg_tj["list_url"], "application/json", cfg_tj, 1)
    assert len(rtj["items"]) == 1 and rtj["items"][0]["external_id"] == "XF999" and rtj["items"][0]["post_date"], rtj
    assert rtj["items"][0]["inline_complete"] is True and P.build_detail_task_spec(cfg_tj, rtj["items"][0]) is None
    cfg_tj_force = dict(cfg_tj, force_detail_even_if_inline=True)
    djt = P.build_detail_task_spec(cfg_tj_force, rtj["items"][0])
    assert djt["req_url"] == "https://jyhpt.tj.gov.cn/IGI/wzxxweb/publicItem?id=XF999", djt
    print("test_sanya_and_tianjin_json_mapped PASSED")


def test_resilience_and_redlines():
    cfg = {
        "family": "json_mapped", "method": "GET", "page_size": 10,
        "list_url": "https://www.sanya.gov.cn/api/g/sygov/viewOrdersInfo",
        "body_template": {"page": "{PAGE}", "pageSize": 10},
        "rows_paths": ["data.wpInfos"], "field_map": {"body": "summary", "post_date": "starttime", "external_id": "wpid"},
        "city_name": "三亚市", "province": "海南省", "city_id": "460200",
    }

    # 1. HTTP 504 on page 5 preserves PAGINATING and does not cancel sibling PENDING list
    with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as td:
        ext = make_ext(Path(td), "s1", cfg, status="PAGINATING")
        q5 = enqueue_list_task(ext, "s1", cfg, 5)
        q6 = enqueue_list_task(ext, "s1", cfg, 6)
        ext.run_task(FakeGC([{"status": 504, "body": b"Gateway Timeout"}]), ext.con.execute("SELECT * FROM queue WHERE url=?", (q5,)).fetchone())
        st = ext.con.execute("SELECT status FROM msg_source_cfg WHERE source_key='s1'").fetchone()[0]
        q5st = ext.con.execute("SELECT status FROM queue WHERE url=?", (q5,)).fetchone()[0]
        q6st = ext.con.execute("SELECT status FROM queue WHERE url=?", (q6,)).fetchone()[0]
        assert st == "PAGINATING" and q5st == "HTTP_504" and q6st == "PENDING", (st, q5st, q6st)

    # 2. HTTP 502 on page 3 preserves PAGINATING
    with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as td:
        ext = make_ext(Path(td), "s1", cfg, status="PAGINATING")
        q3 = enqueue_list_task(ext, "s1", cfg, 3)
        ext.run_task(FakeGC([{"status": 502, "body": b"Bad Gateway"}]), ext.con.execute("SELECT * FROM queue WHERE url=?", (q3,)).fetchone())
        assert ext.con.execute("SELECT status FROM msg_source_cfg WHERE source_key='s1'").fetchone()[0] == "PAGINATING"

    # 3. HTTP 404 on page 4 -> EXHAUSTED_PAGES_DONE (frontier-eligible) without cancelling PENDING frontier list
    with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as td:
        ext = make_ext(Path(td), "s1", cfg, status="PAGINATING")
        q4 = enqueue_list_task(ext, "s1", cfg, 4)
        qf = enqueue_list_task(ext, "s1", cfg, 1, prio=720.0)
        ext.run_task(FakeGC([{"status": 404, "body": b"Not Found"}]), ext.con.execute("SELECT * FROM queue WHERE url=?", (q4,)).fetchone())
        st = ext.con.execute("SELECT status FROM msg_source_cfg WHERE source_key='s1'").fetchone()[0]
        q4st = ext.con.execute("SELECT status FROM queue WHERE url=?", (q4,)).fetchone()[0]
        qfst = ext.con.execute("SELECT status FROM queue WHERE url=?", (qf,)).fetchone()[0]
        assert st == "EXHAUSTED_PAGES_DONE" and q4st == "DONE_MSG_LIST_EXHAUSTED" and qfst == "PENDING", (st, q4st, qfst)

    # 4. parse_error on page 3 preserves PAGINATING (no sibling cancellation)
    with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as td:
        ext = make_ext(Path(td), "s1", cfg, status="PAGINATING")
        q3 = enqueue_list_task(ext, "s1", cfg, 3)
        q7 = enqueue_list_task(ext, "s1", cfg, 7)
        ext.run_task(FakeGC([{"status": 200, "body": b"<html><body>system maintenance plain text</body></html>"}]), ext.con.execute("SELECT * FROM queue WHERE url=?", (q3,)).fetchone())
        st = ext.con.execute("SELECT status FROM msg_source_cfg WHERE source_key='s1'").fetchone()[0]
        q3st = ext.con.execute("SELECT status FROM queue WHERE url=?", (q3,)).fetchone()[0]
        q7st = ext.con.execute("SELECT status FROM queue WHERE url=?", (q7,)).fetchone()[0]
        assert st == "PAGINATING" and q3st == "PARSER_MISMATCH_PAGE_SKIP" and q7st == "PENDING", (st, q3st, q7st)

    # 5. NEGATIVE: page 1 parse_error still stops source (strict page-1 config gate preserved)
    with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as td:
        ext = make_ext(Path(td), "s1", cfg, status="PAGINATING")
        q1 = enqueue_list_task(ext, "s1", cfg, 1)
        ext.run_task(FakeGC([{"status": 200, "body": b"<html><body>broken structure page one</body></html>"}]), ext.con.execute("SELECT * FROM queue WHERE url=?", (q1,)).fetchone())
        assert ext.con.execute("SELECT status FROM msg_source_cfg WHERE source_key='s1'").fetchone()[0] == "STOPPED_PARSER_MISMATCH"

    # 6. RED LINE: WAF/captcha HTML on 200 still marks BLOCKED_REFUSED and cancels pending
    with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as td:
        ext = make_ext(Path(td), "s1", cfg, status="PAGINATING")
        q1 = enqueue_list_task(ext, "s1", cfg, 1)
        waf_html = "<html><body>安全验证 请输入验证码 滑块验证</body></html>".encode("utf-8")
        ext.run_task(FakeGC([{"status": 200, "body": waf_html}]), ext.con.execute("SELECT * FROM queue WHERE url=?", (q1,)).fetchone())
        row = ext.con.execute("SELECT status FROM msg_source_cfg WHERE source_key='s1'").fetchone()[0]
        qst = ext.con.execute("SELECT status FROM queue WHERE url=?", (q1,)).fetchone()[0]
        assert row == "BLOCKED_REFUSED" and qst == "BLOCKED_SOURCE_WAF", (row, qst)

    # 7. RED LINE: robots disallow on list still marks BLOCKED_REFUSED without fetching body
    with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as td:
        ext = make_ext(Path(td), "s1", cfg, status="PAGINATING")
        q1 = enqueue_list_task(ext, "s1", cfg, 1)
        fgc = FakeGC([{"status": 200, "body": b"{}"}], robots_ok=False)
        ext.run_task(fgc, ext.con.execute("SELECT * FROM queue WHERE url=?", (q1,)).fetchone())
        assert len(fgc.calls) == 0, "must not fetch when robots disallowed"
        assert ext.con.execute("SELECT status FROM msg_source_cfg WHERE source_key='s1'").fetchone()[0] == "BLOCKED_REFUSED"

    print("test_resilience_and_redlines PASSED")

def test_cand_details_not_starved_by_old_backlog():
    import p94_scheduler_core as S
    with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as td:
        con = sqlite3.connect(str(Path(td) / "b145.sqlite"))
        con.execute("CREATE TABLE queue(url TEXT PRIMARY KEY, kind TEXT, depth INTEGER, priority REAL, status TEXT, added_at TEXT, http_status INTEGER, note TEXT, final_url TEXT, msg_source_key TEXT, req_url TEXT, msg_extra TEXT)")
        S.ensure_schema(con)
        con.execute("CREATE TABLE msg_source_cfg(source_key TEXT PRIMARY KEY, family TEXT, city_name TEXT, province TEXT, city_id TEXT, config_json TEXT, status TEXT)")
        con.execute("CREATE TABLE msg_records(record_id TEXT PRIMARY KEY, msg_source_key TEXT, city_id TEXT, city_name TEXT, province TEXT, in_clean_candidates INTEGER, in_historical INTEGER, post_date TEXT, detail_url TEXT, has_reply INTEGER, masked_json TEXT, first_saved_at TEXT)")
        # 7500 old non-candidate PENDING msg_detail rows with early added_at
        for i in range(7500):
            u = f"https://www.old{i%50}.gov.cn/d?id={i}"
            con.execute("INSERT INTO queue(url,kind,depth,priority,status,added_at,msg_source_key,req_url,msg_extra) VALUES (?,?,?,?,?,?,?,?,?)",
                        (u, "msg_detail", 0, 700.0, "PENDING", f"2026-12-23T00:{i//60:02d}:{i%60:02d}", f"old_sk{i%50}", u, "{}"))
        # candidate source in CANDIDATE_DETAIL_PROBE with NEW added_at (would be beyond LIMIT 6000)
        con.execute("INSERT INTO msg_source_cfg(source_key,status,province,config_json) VALUES (?,?,?,?)", ("cand_x", "CANDIDATE_PROBE", "北京市", "{}"))
        import p95_source_expansion as _SX
        _SX.ensure_expansion_tables(con)
        con.execute("INSERT INTO p95_source_candidates(source_key,config_json,status) VALUES (?,?,?)", ("cand_x", "{}", "CANDIDATE_DETAIL_PROBE"))
        for j in range(6):
            u = f"https://www.beijing.gov.cn/detail?id={j}"
            con.execute("INSERT INTO queue(url,kind,depth,priority,status,added_at,msg_source_key,req_url,msg_extra) VALUES (?,?,?,?,?,?,?,?,?)",
                        (u, "msg_detail", 0, 715.0, "PENDING", f"2026-12-25T15:00:0{j}", "cand_x", u, "{}"))
        con.commit()
        # ensure no msg_reply_refresh PENDING so need_reply_slots > 0
        r = S.maintain_band_balance(con, time.time())
        b145_urls = {x[0] for x in con.execute("SELECT queue_url FROM p94_band_members WHERE band_no=145").fetchall()}
        cand_in_145 = con.execute("SELECT COUNT(*) FROM queue WHERE msg_source_key='cand_x' AND status='PENDING' AND url IN (%s)" % ",".join("?"*len(b145_urls)), list(b145_urls)).fetchone()[0] if b145_urls else 0
        assert cand_in_145 == 6, f"expected all 6 candidate details in Band 145, got {cand_in_145}, r={r}"
        con.close()
    print("test_cand_details_not_starved_by_old_backlog PASSED")

def test_publish_date_separation_and_wmfkxd_xpath():
    # tjsj submit vs gksj publish separation
    cfg_tj = {
        "family": "json_mapped", "method": "GET", "page_size": 10,
        "list_url": "https://jyhpt.tj.gov.cn/IGI/wzxxweb/publicList",
        "body_template": {"currPage": "{PAGE}", "pageSize": 10},
        "rows_paths": ["datas.ldata"], "total_pages_path": "datas.totalPages",
        "field_map": {"external_id": ["unid", "xfjunid"], "body": "pubContent", "reply": "pubDfContent", "post_date": "tjsj", "publish_date": "gksj"},
        "post_date_caliber": "SUBMIT_TIME_TJSJ_FIELD",
        "detail_url_template": "https://jyhpt.tj.gov.cn/IGI/wzxxweb/publicItem?id={EXT_ID}",
        "detail_root_paths": ["datas"],
        "detail_field_map": {"body": "pubContent", "reply": "pubDfContent", "post_date": ["tjsj"], "publish_date": "gksj", "reply_date": ["hfsj", "dfsj"]},
        "city_name": "天津市", "province": "天津市", "city_id": "120000",
    }
    # tjsj 1794758400000 (ms) -> epoch 1794758400; gksj 1795363200000 -> 7 days later
    import datetime as _dt
    exp_tjsj = _dt.datetime.utcfromtimestamp(1794758400 + 8 * 3600).strftime("%Y-%m-%d")
    exp_gksj = _dt.datetime.utcfromtimestamp(1795363200 + 8 * 3600).strftime("%Y-%m-%d")
    assert exp_gksj > exp_tjsj
    assert P.parse_date_iso(1794758400000) == "2026-11-16" and P.parse_date_iso("20261116") == "2026-11-16"
    payload = {"statusCode": 200, "datas": {"totalPages": 999, "ldata": [
        {"unid": "205112", "pubContent": "天津市民反映小区周边道路井盖破损存在安全隐患问题", "pubDfContent": "已安排养护单位现场更换新井盖并恢复路面。", "tjsj": 1794758400000, "gksj": 1795363200000}
    ]}}
    r = P.parse_family_list("json_mapped", json.dumps(payload).encode(), cfg_tj["list_url"], "application/json", cfg_tj, 1)
    it = r["items"][0]
    assert it["post_date"] == exp_tjsj and it["publish_date"] == exp_gksj and r["total_pages"] == 999, it

    with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as td:
        ext = make_ext(Path(td), "p10_tj_cal", cfg_tj)
        lurl = enqueue_list_task(ext, "p10_tj_cal", cfg_tj, 1)
        ext.run_task(FakeGC([{"body": json.dumps(payload).encode(), "ct": "application/json"}]), ext.con.execute("SELECT * FROM queue WHERE url=?", (lurl,)).fetchone())
        row = ext.con.execute("SELECT post_date, masked_json FROM msg_records").fetchone()
        assert row[0] == exp_tjsj, row
        mj = json.loads(row[1])
        assert mj["publish_date"] == exp_gksj and mj["post_date_caliber"] == "SUBMIT_TIME_TJSJ_FIELD", mj

    # wmfkxd detail: two <p>, meta PubTime, reply dept prefix
    cfg_w = {
        "family": "html_mapped", "list_url": "https://www.tj.gov.cn/zmhd/wmfkxd/",
        "detail_xpath_map": {
            "body": "(//div[@id='zoom']//p[not(contains(.,'回复：')) and not(contains(.,'答复：')) and string-length(normalize-space(.))>=4])[1]",
            "reply": "(//div[@id='zoom']//p[contains(.,'回复：') or contains(.,'答复：')])[last()]",
        },
        "detail_meta_map": {"publish_date": "PubTime"},
        "dept_from_reply_regex": r"^\s*([^：:]{2,30}?)(?:回复|答复)\s*[：:]",
        "publish_date_is_post_date_substitute": True,
        "post_date_caliber": "PUBLISH_DATE_ONLY_WMFKXD_NOT_TRUE_MESSAGE_DATE",
        "detail_label_map": {"标题": "title"},
    }
    html_w = (
        "<html><head><meta name='PubTime' content='2026-12-25 17:24:53'><title>优化通行_留言选登_天津政务网</title></head>"
        "<body><div id='zoom' class='xw-txt'><div class='trs_editor_view'>"
        "<p>友谊南路与珠江道交口信号灯时长不合理，早晚高峰拥堵严重，建议优化配时。</p>"
        "<p>武清区政府回复：您好，已通知交管部门现场勘查并调整信号灯配时方案。</p>"
        "</div></div></body></html>"
    ).encode("utf-8")
    dw = P.parse_family_detail("html_mapped", html_w, "https://www.tj.gov.cn/x.html", "text/html", cfg_w, {"post_date": "2026-12-25", "external_id": "w1"})
    assert "早晚高峰拥堵严重" in dw["body"], dw
    assert "武清区政府回复" in dw["reply"] and dw["dept"] == "武清区政府", dw
    assert dw["publish_date"] == "2026-12-25" and dw["post_date_caliber"] == "PUBLISH_DATE_ONLY_WMFKXD_NOT_TRUE_MESSAGE_DATE", dw
    print("test_publish_date_separation_and_wmfkxd_xpath PASSED")

def test_priority_2026_source_detail_quota():
    import p94_scheduler_core as S
    import p95_source_expansion as _SX
    with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as td:
        con = sqlite3.connect(str(Path(td) / "pq.sqlite"))
        con.execute("CREATE TABLE queue(url TEXT PRIMARY KEY, kind TEXT, depth INTEGER, priority REAL, status TEXT, added_at TEXT, msg_source_key TEXT, req_url TEXT, msg_extra TEXT, final_url TEXT)")
        S.ensure_schema(con)
        con.execute("CREATE TABLE msg_source_cfg(source_key TEXT PRIMARY KEY, family TEXT, city_name TEXT, province TEXT, city_id TEXT, config_json TEXT, status TEXT)")
        con.execute("CREATE TABLE msg_records(record_id TEXT PRIMARY KEY, msg_source_key TEXT, city_id TEXT, city_name TEXT, province TEXT, in_clean_candidates INTEGER, in_historical INTEGER, post_date TEXT, detail_url TEXT, has_reply INTEGER, masked_json TEXT, first_saved_at TEXT)")
        _SX.ensure_expansion_tables(con)
        # priority source with 200 non-ingested tier-2 details (no msg_records rows -> tier 2) and newest added_at
        con.execute("INSERT INTO msg_source_cfg(source_key,status,province,config_json) VALUES (?,?,?,?)", ("p10_bj_prio", "PAGINATING", "北京市", json.dumps({"priority_2026_source": True})))
        for i in range(200):
            u = f"https://www.beijing.gov.cn/d/{i}"
            con.execute("INSERT INTO queue(url,kind,depth,priority,status,added_at,msg_source_key,req_url,msg_extra) VALUES (?,?,?,?,?,?,?,?,?)",
                        (u, "msg_detail", 0, 700.0, "PENDING", f"2026-12-25T16:00:{i%60:02d}.{i:03d}", "p10_bj_prio", u, "{}"))
        # ordinary source with 500 tier-0 records (reply_date present, no body)
        con.execute("INSERT INTO msg_source_cfg(source_key,status,province,config_json) VALUES (?,?,?,?)", ("ord_src", "PAGINATING", "河南省", "{}"))
        for i in range(500):
            du = f"https://www.ord.gov.cn/d/{i}"
            con.execute("INSERT INTO msg_records(record_id,msg_source_key,city_id,in_clean_candidates,in_historical,detail_url,has_reply,masked_json) VALUES (?,?,?,?,?,?,?,?)",
                        (f"r{i}", "ord_src", "410100", 1, 0, du, 0, json.dumps({"reply_date": "2026-12-01"})))
            con.execute("INSERT INTO queue(url,kind,depth,priority,status,added_at,msg_source_key,req_url,msg_extra) VALUES (?,?,?,?,?,?,?,?,?)",
                        (f"oq{i}", "msg_detail", 0, 700.0, "PENDING", f"2026-12-20T00:{i//60:02d}:{i%60:02d}", "ord_src", du, json.dumps({"detail_key_url": du})))
        con.commit()
        r = S.maintain_band_balance(con, time.time())
        b145 = {x[0] for x in con.execute("SELECT queue_url FROM p94_band_members WHERE band_no=145").fetchall()}
        n_prio = con.execute("SELECT COUNT(*) FROM queue WHERE msg_source_key='p10_bj_prio' AND url IN (%s)" % ",".join("?"*len(b145)), list(b145)).fetchone()[0]
        assert n_prio >= 60, f"expected at least 60 priority detail slots, got {n_prio}"
        assert 300 <= len(b145) <= S.BAND145_POOL_PEND_TARGET, len(b145)
        # all b145 PENDING rows must be msg_detail or msg_reply_refresh at 725
        kinds = con.execute("SELECT DISTINCT kind, priority FROM queue WHERE status='PENDING' AND priority>=725 AND priority<730").fetchall()
        assert all(k[0] in ("msg_detail", "msg_reply_refresh") for k in kinds), kinds
        con.close()
    print("test_priority_2026_source_detail_quota PASSED")


if __name__ == "__main__":
    test_beijing_hdjl_end_to_end()
    test_shanghai_detail_id_map_and_tj_cq_onclick()
    test_sanya_and_tianjin_json_mapped()
    test_resilience_and_redlines()
    test_cand_details_not_starved_by_old_backlog()
    test_publish_date_separation_and_wmfkxd_xpath()
    test_priority_2026_source_detail_quota()
    print("ALL P10 OFFLINE TESTS PASSED")
