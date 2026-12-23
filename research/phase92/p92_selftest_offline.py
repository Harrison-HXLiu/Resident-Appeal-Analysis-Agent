"""Offline positive+negative self-tests for p92_message_collector (ZERO NETWORK, temp dirs only)."""
from __future__ import annotations

import hashlib
import html
import json
import os
import re
import sqlite3
import sys
import tempfile
import unicodedata
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
for _cand_src in (HERE.parents[1] / "data-pipeline" / "src", HERE.parent / "repo" / "data-pipeline" / "src", Path("/home/ubuntu/rads_phase90_code_v2/data-pipeline/src")):
    if _cand_src.exists():
        sys.path.insert(0, str(_cand_src))
        break

import p92_message_collector as M  # noqa: E402


def fake_clean_text(v):
    if v is None:
        return ""
    s = unicodedata.normalize("NFKC", str(v))
    s = re.sub(r"<[^>]+>", " ", s)
    s = html.unescape(s)
    s = re.sub(r"\s+", " ", s).strip()
    return s


class FakeHS:
    @staticmethod
    def content_date_hash_v2(title, body, message_date):
        return hashlib.sha256(json.dumps([fake_clean_text(title), fake_clean_text(body), str(message_date)[:10]], ensure_ascii=False, sort_keys=True, separators=(",", ":")).encode()).hexdigest()

    @staticmethod
    def content_hash_phase1(*, title, body, reply_body, department_raw, message_date, reply_date, raw_category):
        payload = {"title": fake_clean_text(title), "body": fake_clean_text(body), "reply_body": fake_clean_text(reply_body),
                   "department": re.sub(r"\s+", "", department_raw) if department_raw else None,
                   "message_date": message_date[:10] if message_date else None, "reply_date": reply_date[:10] if reply_date else None,
                   "raw_category": fake_clean_text(raw_category)}
        return hashlib.sha256(json.dumps(payload, ensure_ascii=False, sort_keys=True, separators=(",", ":")).encode()).hexdigest()

    @staticmethod
    def normalized_body_hash(body):
        s = re.sub(r"[\W_]+", "", unicodedata.normalize("NFKC", body or "")).lower()
        return hashlib.sha256(s.encode()).hexdigest() if len(s) >= 40 else None


class FakePG:
    @staticmethod
    def redact_and_check(text):
        s = str(text or "")
        s2 = re.sub(r"1[3-9]\d{9}", "[MOBILE_MASKED]", s)
        s2 = re.sub(r"\d{17}[\dXx]", "[IDCARD_MASKED]", s2)
        ok = "TRIGGER_RESIDUAL_PII" not in s2
        return s2, {"pass": ok, "rules_version": "phase2-privacy-v0.2.2-test"}


class FakeHI:
    def __init__(self):
        self.cd_set = set()
        self.ch_set = set()

    def contains_content_date(self, hexes):
        vals = list(hexes)
        class Arr(list):
            def tolist(self_inner):
                return list(self_inner)
        return Arr([h in self.cd_set for h in vals])

    def contains_content_hash(self, hexes):
        vals = list(hexes)
        class Arr(list):
            def tolist(self_inner):
                return list(self_inner)
        return Arr([h in self.ch_set for h in vals])


class HostBlockedNowFake(Exception):
    pass


class FakeDB:
    def __init__(self, con):
        self.con = con


class FakeGC:
    def __init__(self, con):
        self.db = FakeDB(con)
        self.HostBlockedNowExc = HostBlockedNowFake
        self.routes = {}  # (method, url_contains, body_contains) -> (status, headers, body_bytes) or Exception
        self.calls = []
        self.robots_disallow = set()
        self.heartbeats = []

    def heartbeat(self, state, **kw):
        self.heartbeats.append(state)

    def check_robots_allowed(self, url):
        for pat in self.robots_disallow:
            if pat in url:
                return False, "robots_rules_disallow"
        return True, "robots_rules_allow"

    def get_with_redirects(self, url, is_robots=False, method="GET", body_form=None, body_is_json=False, referer="", extra_headers=None):
        self.calls.append({"url": url, "method": method, "body": body_form, "referer": referer})
        bf_str = json.dumps(body_form, ensure_ascii=False, sort_keys=True) if body_form is not None else ""
        hay = url + " " + bf_str
        for (m, u_sub, b_sub), val in sorted(self.routes.items(), key=lambda kv: (-len(kv[0][1]), -len(kv[0][2]))):
            if m == method and u_sub in url and (not b_sub or b_sub in hay):
                if isinstance(val, Exception):
                    raise val
                if isinstance(val, tuple):
                    st, hd, bd = val
                    return {"url": url, "final_url": url, "status": st, "body": bd, "headers": hd, "note": "", "bytes": len(bd)}
                return val
        return {"url": url, "final_url": url, "status": 404, "body": b"", "headers": {}, "note": "unrouted in test", "bytes": 0}


def ok_json(obj, url="https://t.example.gov.cn/api"):
    b = json.dumps(obj, ensure_ascii=False).encode("utf-8")
    return (200, {"content-type": "application/json; charset=utf-8"}, b)


def ok_html(html_s, url="https://t.example.gov.cn/page"):
    return (200, {"content-type": "text/html; charset=utf-8"}, html_s.encode("utf-8"))


def make_con(tmp: Path) -> sqlite3.Connection:
    con = sqlite3.connect(str(tmp / "test.sqlite"))
    con.row_factory = sqlite3.Row
    con.execute(
        """CREATE TABLE queue (
            url TEXT PRIMARY KEY, kind TEXT NOT NULL, depth INTEGER NOT NULL DEFAULT 0,
            priority REAL NOT NULL DEFAULT 0, status TEXT NOT NULL DEFAULT 'PENDING',
            http_status INTEGER, attempts INTEGER NOT NULL DEFAULT 0,
            added_at TEXT, fetched_at TEXT, note TEXT, final_url TEXT, content_kind TEXT, raw_path TEXT
        )"""
    )
    con.execute("CREATE TABLE queue_city (url TEXT, city_id TEXT, priority REAL, PRIMARY KEY(url, city_id))")
    con.commit()
    return con


def all_disk_strings(con: sqlite3.Connection) -> str:
    parts = []
    for (tname,) in con.execute("SELECT name FROM sqlite_master WHERE type='table'").fetchall():
        rows = con.execute(f"SELECT * FROM {tname}").fetchall()
        for r in rows:
            for v in tuple(r):
                if isinstance(v, str):
                    parts.append(v)
    return "\n".join(parts)


def run_all() -> None:
    # Verify module source itself never imports requests / opens sockets directly
    mod_src = (HERE / "p92_message_collector.py").read_text(encoding="utf-8")
    assert "import requests" not in mod_src and "urllib.request" not in mod_src, "module must never do HTTP itself"

    import shutil
    td = tempfile.mkdtemp(prefix="p92_selftest_")
    tmp = Path(td)
    con = None
    try:
            con = make_con(tmp)
            hi = FakeHI()
            city_meta = {
                "450100": {"city_id": "450100", "city_name": "南宁市", "province": "广西壮族自治区"},
                "370100": {"city_id": "370100", "city_name": "济南市", "province": "山东省"},
                "650100": {"city_id": "650100", "city_name": "乌鲁木齐市", "province": "新疆维吾尔自治区"},
            }
            city_meta.pop("650100")  # test non-289 city handling (乌鲁木齐 not in 289)
            ext = M.MessageExtension(con, tmp, city_meta, hi=hi, redactor={"pg": FakePG, "hs": FakeHS})
            gc = FakeGC(con)

            # 1. IGI source lifecycle: list inline body capture + detail reply enrichment without double count + cross-source dedupe
            igi_cfg = {
                "family": "igi", "method": "GET", "list_url": "https://www.nanning.gov.cn/IGI/nbhd/openGovmsgbox.do",
                "body_template": {"method": "listGovmsgboxs", "siteId": 8, "appId": 1, "resultType": "json", "pageIndex": "{PAGE}", "pageSize": 20},
                "body_is_json": False, "city_name": "南宁市", "province": "广西壮族自治区", "city_id": "450100", "referer": "https://www.nanning.gov.cn/",
            }
            seeds = [{"source_key": "igi_nn", **igi_cfg}]
            r = ext.load_seeds(seeds)
            assert r["probes_enqueued"] == 1, r

            long_body = "小区夜间施工噪音严重扰民已经持续两个星期希望有关部门尽快调查处理并给出明确回复"
            long_body2 = "人民路路口信号灯故障好几天了早晚高峰交通拥堵严重请市政部门安排人员维修恢复正常通行秩序"
            ts1 = 1767225600000  # 2026-01-02
            ts2 = 1767312000000
            p1_json = {"datas": {"data": [
                {"METADATAID": 101, "TITLE": "噪音扰民投诉", "HTMLCONTENT": long_body + "电话13800138000", "SUBMITTIME": ts1},
                {"METADATAID": 102, "TITLE": "信号灯故障", "HTMLCONTENT": long_body2, "SUBMITTIME": ts2},
                {"METADATAID": 103, "TITLE": "已在历史库中的留言", "HTMLCONTENT": "这条留言内容已经在历史458万条索引里面存在不应该再作为新增", "SUBMITTIME": ts1},
            ], "pageInfo": {"totalPages": 2, "totalResults": 5}}}
            # compute hist hash for item 103 so FakeHI flags it on list
            h103 = FakeHS.content_date_hash_v2("已在历史库中的留言", "这条留言内容已经在历史458万条索引里面存在不应该再作为新增", M.parse_date_iso(ts1))
            hi.cd_set.add(h103)

            for pg, body_txt in ((1, None), (2, long_body2 + "不同页第二条新的诉求内容")):
                pass

            # route matching by body form: run list page 1 first
            gc.routes[("GET", "openGovmsgbox.do", "pageIndex=1")] = ok_json(p1_json)
            # detail routes
            d101 = {"datas": {"TITLE": "噪音扰民投诉", "HTMLCONTENT": long_body + "电话13800138000", "SUBMITTIME": ts1,
                              "REPLYS": [{"REPLYCONTENT": "已安排城管部门现场核查并责令停工整改，感谢监督。", "REPLYTIME": ts1 + 86400000, "REPLYDEPT": "南宁市城管局"}]}}
            d102 = {"datas": {"TITLE": "信号灯故障", "HTMLCONTENT": long_body2, "SUBMITTIME": ts2,
                              "REPLYS": [{"REPLYCONTENT": "市政维修队已完成信号灯检修并恢复正常。", "REPLYTIME": ts2 + 86400000}]}}
            gc.routes[("GET", "metadataId=101", "")] = ok_json(d101)
            gc.routes[("GET", "metadataId=102", "")] = ok_json(d102)
            p2_json = {"datas": {"data": [
                {"METADATAID": 104, "TITLE": "道路积水反映", "HTMLCONTENT": "暴雨之后友爱南路下穿通道积水严重车辆无法通行存在很大安全隐患需要尽快抽水排涝", "SUBMITTIME": ts2},
                # item 105 initially truncated body not in hi.cd_set, detail full body WILL be added to hi.cd_set before detail fetch
                {"METADATAID": 105, "TITLE": "公积金咨询", "HTMLCONTENT": "请问公积金异地转移接续业务现在需要准备哪些材料", "SUBMITTIME": ts1},
            ], "pageInfo": {"totalPages": 2, "totalResults": 5}}}
            gc.routes[("GET", "openGovmsgbox.do", "pageIndex=2")] = ok_json(p2_json)

            # Execute pending tasks until drained (simulate single process loop via run_task)
            steps = 0
            while steps < 30:
                rrow = con.execute("SELECT * FROM queue WHERE status='PENDING' ORDER BY priority DESC, added_at ASC LIMIT 1").fetchone()
                if rrow is None:
                    break
                steps += 1
                # Before detail 105 is executed, mark its detail hash as historical
                if rrow["kind"] == "msg_detail" and "metadataId=105" in (rrow["req_url"] or ""):
                    det_title = "公积金咨询"
                    det_body = "请问公积金异地转移接续业务现在需要准备哪些材料"  # detail HTMLCONTENT below
                    full_d105 = {"datas": {"TITLE": det_title, "HTMLCONTENT": det_body, "SUBMITTIME": ts1,
                                           "REPLYS": [{"REPLYCONTENT": "公积金中心回复：可线上办理。", "REPLYTIME": ts1 + 3600000}]}}
                    gc.routes[("GET", "metadataId=105", "")] = ok_json(full_d105)
                    # add BOTH possible detail cd hashes into historical set to simulate historical match on detail
                    for t_t, b_b, d_d in ((det_title, det_body, M.parse_date_iso(ts1)), ("公积金咨询", "请问公积金异地转移接续业务现在需要准备哪些材料", "2026-01-02")):
                        hi.cd_set.add(FakeHS.content_date_hash_v2(t_t, b_b, d_d))
                    pd105 = M.parse_date_iso(ts1)
                    print("DEBUG d105 cd candidates:", pd105, [x for x in hi.cd_set])
                ext.run_task(gc, rrow)

            rows_all = con.execute("SELECT record_id, detail_url, in_clean_candidates, in_historical, masked_json FROM msg_records").fetchall()
            print("STEP count:", steps, "msg_records count:", len(rows_all))
            for r0 in rows_all:
                print("  REC:", r0["detail_url"][-40:], r0["in_clean_candidates"], r0["in_historical"], json.loads(r0["masked_json"])["candidate_tier"])

            # Assertions on lifecycle
            non_hist_clean = [json.loads(r0["masked_json"]) for r0 in rows_all if r0["in_clean_candidates"] == 1 and r0["in_historical"] == 0]
            # Expect 101, 102, 104 new; 103 historical on list never inserted; 105 inserted at list then excluded at detail
            urls_clean = [d["source_url"] for d in non_hist_clean]
            assert not any("metadataId=103" in u for u in urls_clean), "historical item 103 leaked into clean candidates"
            assert not any("metadataId=105" in u for u in urls_clean), "historical-at-detail item 105 was not excluded from clean candidates!"
            assert len(non_hist_clean) == 3, f"expected 3 new clean canonical items, got {len(non_hist_clean)}: {urls_clean}"

            # Check reply enrichment on 101 and 102
            by_id = {d["external_id"]: d for d in non_hist_clean}
            assert "已安排城管部门" in by_id["101"]["reply_masked"], by_id["101"]["reply_masked"]
            assert by_id["101"]["response_efficiency_days"] == 1
            assert by_id["101"]["classification_status"] == "PENDING_ANNOTATION"
            assert by_id["101"]["statistics_eligible"] is False
            assert all(d["reporting_city_id"] == "450100" for d in non_hist_clean)

            # Disk string privacy scan: raw phone 13800138000 must NEVER appear anywhere in SQLite strings
            sqlite_blob = all_disk_strings(con)
            assert "13800138000" not in sqlite_blob, "RAW PHONE LEAKED INTO SQLITE ON DISK!"

            # 2. Cross-source duplicate: second source submits identical item 101 -> per-source view keeps both, unified dedupes to 1
            igi_cfg2 = dict(igi_cfg, city_name="乌鲁木齐市", province="新疆维吾尔自治区", city_id=None)
            seeds2 = [{"source_key": "igi_cross", **igi_cfg2, "list_url": "https://www.example2.gov.cn/IGI/nbhd/openGovmsgbox.do"}]
            ext.load_seeds(seeds2)
            gc.routes[("GET", "https://www.example2.gov.cn/IGI/nbhd/openGovmsgbox.do", "pageIndex=1")] = ok_json({"datas": {"data": [
                {"METADATAID": 999, "TITLE": "噪音扰民投诉", "HTMLCONTENT": long_body + "电话13800138000", "SUBMITTIME": ts1}
            ], "pageInfo": {"totalPages": 1, "totalResults": 1}}})
            # run its page1 only then cancel its page2? totalPages=1 -> enq_next_list False (has_next False). details for 999 also enqueued:
            for rrow in con.execute("SELECT * FROM queue WHERE status='PENDING' AND msg_source_key='igi_cross'").fetchall():
                if rrow["kind"] == "msg_list":
                    ext.run_task(gc, rrow)
            # delete/cancel cross detail task to test list-only duplicate cleanly
            con.execute("UPDATE queue SET status='SKIPPED_TEST' WHERE msg_source_key='igi_cross' AND kind='msg_detail'")
            con.commit()

            exp_dir = tmp / "export1"
            summary = ext.export_snapshots(exp_dir)
            print("CROSS SUMMARY per_source:", {k: v["clean_new_rows"] for k, v in summary["per_source_summary"].items()}, "src_status:", summary["source_status_counts"])
            print("ALL MEMBERS IDS:", [(r["msg_source_key"], r["external_id"]) for r in __import__("pyarrow.parquet", fromlist=["read_table"]).read_table(exp_dir / "unified_candidates_all_clean_members.parquet").to_pylist()])
            assert summary["clean_rows_total_all_sources"] == 4, summary["clean_rows_total_all_sources"]
            assert summary["unified_canonical_deduped_rows"] == 3, summary["unified_canonical_deduped_rows"]
            assert summary["cross_source_duplicate_rows_removed_in_unified"] == 1
            # non-289 city (乌鲁木齐市) preserved with city_name and city_id None
            assert summary["per_source_summary"]["igi_cross"]["clean_new_rows"] == 1

            import pyarrow.parquet as pq
            t_uni = pq.read_table(exp_dir / "unified_candidates_canonical_deduped.parquet").to_pylist()
            t_mem = pq.read_table(exp_dir / "cross_source_dedupe_membership.parquet").to_pylist()
            assert len(t_uni) == 3 and len(t_mem) == 4
            assert all(r["classification_status"] == "PENDING_ANNOTATION" and r["statistics_eligible"] is False for r in t_uni)
            pq_bytes = (exp_dir / "unified_candidates_all_clean_members.parquet").read_bytes()
            assert b"13800138000" not in pq_bytes, "RAW PHONE LEAKED INTO PARQUET!"

            # 3. PII residual quarantine negative test
            items_bad = [{"external_id": "bad1", "detail_url": "https://www.nanning.gov.cn/d/bad1", "title": "含残留隐私标记",
                          "body": "这段正文包含TRIGGER_RESIDUAL_PII无法完全脱敏因此必须隔离不能进入干净候选数据集", "post_date": "2026-02-03"}]
            st_bad = ext.ingest_items(items_bad, "igi_nn", igi_cfg, is_list=False)
            assert st_bad["pii_quar"] == 1 and st_bad["new_clean"] == 0, st_bad
            summary2 = ext.export_snapshots(tmp / "export2")
            assert summary2["clean_rows_total_all_sources"] == 4, "quarantine row entered clean export!"
            assert summary2["privacy_and_label_guarantees"]["residual_pii_quarantine_rows_excluded_from_clean"] >= 1

            # 4. Refusal negative tests: HTTP 403 HostBlockedNow, WAF 200 page, login JSON refusal, robots disallow on list
            for tag, route_val, route_status_desc in [
                ("s403", HostBlockedNowFake("HTTP 403 from host"), "403"),
                ("swaf", ok_html("<html><body>安全验证 滑块验证 请完成验证</body></html>"), "waf"),
                ("slogin", ok_json({"code": 401, "message": "请先登录后查看"}), "login"),
            ]:
                fam = "igi" if tag != "slogin" else "frontmail"
                if fam == "frontmail":
                    s_cfg = {"family": "frontmail", "method": "POST", "list_url": f"https://refuse-{tag}.gov.cn/api/mailList",
                             "body_template": {"pageNum": "{PAGE}", "pageSize": 20, "params": {}}, "body_is_json": True,
                             "city_name": "拉萨市", "province": "西藏自治区", "city_id": "540100"}
                else:
                    s_cfg = dict(igi_cfg, list_url=f"https://refuse-{tag}.gov.cn/IGI/nbhd/openGovmsgbox.do")
                ext.load_seeds([{"source_key": tag, **s_cfg}])
                gc.routes[(s_cfg["method"], f"refuse-{tag}.gov.cn", "")] = route_val
                # add another fake page 2 pending task to verify cancellation of ALL PENDING tasks on refusal
                ext.enqueue_msg_task(tag, "msg_list", M.build_list_task_spec(s_cfg, 2), 2, M.PRIORITY_LIST, {"page": 2}, s_cfg.get("city_id"), cycle_tag="pretend")
                calls_before = len(gc.calls)
                rrow = con.execute("SELECT * FROM queue WHERE msg_source_key=? AND status='PENDING' ORDER BY priority DESC LIMIT 1", (tag,)).fetchone()
                ext.run_task(gc, rrow)
                st_now = ext.get_source_cfg(tag)[1]
                assert st_now == "BLOCKED_REFUSED", f"{tag} expected BLOCKED_REFUSED got {st_now}"
                # try to enqueue new tasks and run remaining tasks -> ZERO new wire calls
                assert ext.enqueue_msg_task(tag, "msg_list", M.build_list_task_spec(s_cfg, 3), 3, M.PRIORITY_LIST, {"page": 3}, None) is False
                calls_after_block = len(gc.calls)
                for rem in con.execute("SELECT * FROM queue WHERE msg_source_key=? AND status='PENDING'", (tag,)).fetchall():
                    ext.run_task(gc, rem)
                assert len(gc.calls) == calls_after_block, f"{tag} issued requests AFTER permanent block!"
                # re-seeding must not revive it
                ext.load_seeds([{"source_key": tag, **s_cfg}])
                assert ext.get_source_cfg(tag)[1] == "BLOCKED_REFUSED"

            # 5. Robots disallow on list -> SKIPPED_ROBOTS, zero wire fetch, permanent block
            ext.load_seeds([{"source_key": "srobots", **dict(igi_cfg, list_url="https://robots-block.gov.cn/IGI/nbhd/openGovmsgbox.do")}])
            gc.robots_disallow.add("robots-block.gov.cn")
            rrow = con.execute("SELECT * FROM queue WHERE msg_source_key='srobots' AND status='PENDING' LIMIT 1").fetchone()
            calls_b = len(gc.calls)
            ext.run_task(gc, rrow)
            assert len(gc.calls) == calls_b, "wire HTTP issued despite robots disallow!"
            assert ext.get_source_cfg("srobots")[1] == "BLOCKED_REFUSED"

            # 6. Repeat page pagination loop guard
            ext.load_seeds([{"source_key": "srepeat", **dict(igi_cfg, list_url="https://repeat.gov.cn/IGI/nbhd/openGovmsgbox.do")}])
            pg_ids = [{"METADATAID": 501, "TITLE": "重复页测试标题", "HTMLCONTENT": "这是一条用来测试翻页接口忽略页码参数始终返回第一页数据的正文内容", "SUBMITTIME": ts2}]
            gc.routes[("GET", "repeat.gov.cn", "")] = ok_json({"datas": {"data": pg_ids, "pageInfo": {"totalPages": 50}}})
            for _ in range(3):
                rrow = con.execute("SELECT * FROM queue WHERE msg_source_key='srepeat' AND status='PENDING' AND kind='msg_list' ORDER BY added_at ASC LIMIT 1").fetchone()
                if not rrow:
                    break
                ext.run_task(gc, rrow)
            assert ext.get_source_cfg("srepeat")[1] == "EXHAUSTED_PAGES_DONE", ext.get_source_cfg("srepeat")[1]
            pending_lists_repeat = con.execute("SELECT COUNT(*) FROM queue WHERE msg_source_key='srepeat' AND status='PENDING' AND kind='msg_list'").fetchone()[0]
            assert pending_lists_repeat == 0

            # 7. Static HTML families parser unit checks (武汉, 沈阳, 长春, 广州 table_t)
            wh_html = '<html><body><ul class="lxgs"><li><a href="./t20250101_12345.shtml">路灯坏了</a></li></ul></body></html>'
            wp = M.parse_family_list("wuhan_lxgs", wh_html.encode(), "https://www.wuhan.gov.cn/hdjl/lxgs/index.shtml", "text/html", {}, 1)
            assert wp["outcome"] == "items" and "t20250101_12345.shtml" in wp["items"][0]["detail_url"]
            wh_det = ('<div class="content-bar"><span>来信时间：</span><div class="content">2025-01-02</div></div>'
                      '<div class="content-bar"><span>回复时间：</span><div class="content">2025-01-05</div></div>'
                      '<div class="content-bar"><span>信件名称：</span><div class="content">路灯维修</div></div>'
                      '<div class="content-bar"><span>信件内容：</span><div class="content">解放大道某段路灯连续三晚不亮请检修</div></div>'
                      '<div class="content-bar"><span>回复部门：</span><div class="content">武汉市城管局</div></div>'
                      '<div class="content-bar"><span>回复内容：</span><div class="content">已安排维修完毕恢复正常亮灯</div></div>')
            wd = M.parse_family_detail("wuhan_lxgs", wh_det.encode(), "https://www.wuhan.gov.cn/x.shtml", "text/html", {}, None)
            assert wd["body"] == "解放大道某段路灯连续三晚不亮请检修" and wd["reply"] == "已安排维修完毕恢复正常亮灯" and wd["post_date"] == "2025-01-02", wd

            gz_det = ('<table class="table_t"><tr><th>留言时间</th><td>2025-03-01</th><th>答复时间</th><td>2025-03-03</td></tr>'
                      '<tr><th>事项主题</th><td>河道垃圾</td></tr><tr><th>事项内容</th><td>珠江支流岸边堆放大量生活垃圾气味难闻</td></tr>'
                      '<tr><th>回复单位</th><td>广州市水务局</td></tr><tr><th>回复情况</th><td>已组织保洁队伍清理完毕并加强巡查</td></tr></table>')
            gd = M.parse_family_detail("gz12345", gz_det.encode(), "https://www.gz.gov.cn/case", "text/html", {}, None)
            assert gd["body"] == "珠江支流岸边堆放大量生活垃圾气味难闻" and gd["reply"] == "已组织保洁队伍清理完毕并加强巡查", gd

            # 8. nanjing inline never creates detail tasks
            nj_items = M.parse_family_list("nanjing_443", json.dumps({"code": 200, "total": 1, "rows": [{"xfjbh": "X1", "xfrq": "2026-01-05", "gkbt": "公交班次", "gkxfnr": "建议增加早高峰公交班次方便通勤", "gkdfnr": "已采纳优化班次", "hfdw": "交通局", "bjsj": "2026-01-07", "nrflmc": "建议"}]}).encode(), "https://szxx.nanjing.gov.cn/prod-api/wsxf/algk/listPage?year=2026&pageNum=1&pageSize=100", "application/json", {"page_size": 100}, 1)
            assert nj_items["outcome"] == "items" and nj_items["items"][0]["inline_complete"] is True
            assert M.build_detail_task_spec({"family": "nanjing_443"}, nj_items["items"][0]) is None

    finally:
        if con is not None:
            con.close()
        shutil.rmtree(td, ignore_errors=True)
    print("ALL P92 OFFLINE SELF-TESTS PASSED (positive + negative, zero raw PII on disk, zero network)")


if __name__ == "__main__":
    run_all()
