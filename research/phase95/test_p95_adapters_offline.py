# -*- coding: utf-8 -*-
"""Offline synthetic unit tests for P9.5 config-driven adapters (zero network, zero resident text)."""
import json
import sys
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))

import p92_message_collector as P


def test_json_mapped_longnan_style():
    cfg = {
        "family": "json_mapped", "method": "GET", "page_size": 14,
        "list_url": "https://www.longnan.gov.cn/site/label/8888?labelName=messageBoardPageList",
        "body_template": {"labelName": "messageBoardPageList", "pageIndex": "{PAGE}", "pageSize": 14, "siteId": 4448177},
        "rows_paths": ["page.data"], "total_pages_path": "page.pageCount",
    }
    spec = P.build_list_task_spec(cfg, 2)
    assert spec["method"] == "GET" and "labelName=messageBoardPageList" in spec["req_url"], spec
    assert "pageIndex=2" in spec["req_url"], spec

    payload = {
        "page": {
            "pageCount": 5,
            "data": [
                {
                    "title": "合成道路咨询标题一", "messageBoardContent": "<p>合成诉求正文内容不少于十个字符用于测试</p>",
                    "addDate": "2026-12-01", "replyDate": "2026-12-05", "className": "咨询",
                    "receiveUnitName": "某合成单位", "docNum": "LN001",
                    "replyVOList": [{"replyContent": "<p>合成办理答复正文内容完整且有效</p>", "receiveName": "合成答复单位"}],
                },
                {
                    "title": "合成缺回复正文记录", "messageBoardContent": "第二条合成诉求正文长度满足入库要求",
                    "addDate": "2026/12/03", "docNum": "LN002", "replyVOList": [],
                },
            ],
        }
    }
    r = P.parse_family_list("json_mapped", json.dumps(payload).encode(), "https://www.longnan.gov.cn/site/label/8888", "application/json", cfg, 2)
    assert r["outcome"] == "items" and r["json_ok"] is True and r["total_pages"] == 5 and r["has_next"] is True, r
    assert len(r["items"]) == 2
    it0, it1 = r["items"]
    assert it0["body"].startswith("合成诉求正文") and "<p>" not in it0["body"], it0
    assert it0["reply"] and "合成办理答复" in it0["reply"] and it0["reply_date"] == "2026-12-05", it0
    assert it0["external_id"] == "LN001" and it0["inline_complete"] is True, it0
    assert it1["post_date"] == "2026-12-03" and it1["reply"] == "" and it1["inline_complete"] is False, it1
    # detail spec for it1 without detail_url returns None -> no fake detail task
    assert P.build_detail_task_spec(cfg, it1) is None
    print("json_mapped longnan-style PASSED")


def test_json_mapped_anyang_style_post_and_post_detail():
    cfg = {
        "family": "json_mapped", "method": "POST", "page_size": 10,
        "list_url": "https://page.anyang.gov.cn/zwfw/leader-mail/list",
        "body_template": {"size": 10, "page": "{PAGE}", "systemType": 2},
        "body_is_json": False, "rows_paths": ["obj.datas"], "total_pages_path": "obj.totalPage",
        "detail_api": "https://page.anyang.gov.cn/zwfw/leader-mail/detail", "detail_method": "POST",
        "detail_body_template": {"mailNum": "{EXT_ID}", "systemType": 2}, "detail_xhr": True,
        "field_map": {"body": "askContent", "dept": "replySite", "reply": "replyContent"},
        "detail_root_paths": ["obj"],
    }
    sp = P.build_list_task_spec(cfg, 3)
    assert sp["method"] == "POST" and sp["body_is_json"] is False
    bd = json.loads(sp["body_form_str"])
    assert bd["size"] == 10 and str(bd["page"]) == "3" and str(bd["systemType"]) == "2", bd

    payload = {
        "obj": {
            "totalPage": 9,
            "datas": [
                {"mailNum": "AY1001", "title": "合成标题", "askContent": "这是合成的咨询正文内容长度足够长", "replyContent": "", "createDate": "2026-12-10", "replySite": "合成单位"},
            ],
        }
    }
    r = P.parse_family_list("json_mapped", json.dumps(payload).encode(), cfg["list_url"], "application/json", cfg, 3)
    assert r["outcome"] == "items" and r["total_pages"] == 9 and r["has_next"] is True
    it = r["items"][0]
    assert it["body"] and it["reply"] == "" and it["inline_complete"] is False, it
    dspec = P.build_detail_task_spec(cfg, it)
    assert dspec is not None and dspec["method"] == "POST" and dspec["req_url"] == cfg["detail_api"], dspec
    assert json.loads(dspec["body_form_str"]) == {"mailNum": "AY1001", "systemType": 2}, dspec
    assert dspec["body_form_str"] and "mailNum=AY1001" in dspec["body_form_str"] or "mailNum" in dspec["body_form_str"]
    # req_url clean (no __dk), detail_key_url distinct
    assert "__dk=" not in dspec["req_url"] and "__dk=AY1001" in dspec["detail_key_url"]

    det_body = json.dumps({"obj": {
        "mailNum": "AY1001", "title": "合成标题", "askContent": "这是合成的咨询正文内容长度足够长",
        "replyContent": "合成详情返回的正式办理答复正文", "createDate": "2026-12-10", "replyDate": "2026-12-15", "replySite": "合成单位",
    }}).encode()
    det = P.parse_family_detail("json_mapped", det_body, dspec["req_url"], "application/json", cfg, {"post_date": it["post_date"], "external_id": "AY1001"})
    assert det["reply"] and "正式办理答复" in det["reply"] and det["reply_date"] == "2026-12-15" and det["post_date"] == "2026-12-10", det
    print("json_mapped anyang-style POST list + POST detail PASSED")


def test_json_mapped_negative_refusal_and_empty():
    cfg = {"family": "json_mapped", "method": "GET", "list_url": "https://x.example.gov.cn/api", "body_template": {}, "rows_paths": ["data.rows"]}
    r_ref = P.parse_family_list("json_mapped", json.dumps({"code": 403, "msg": "没有权限访问"}).encode(), "https://x.example.gov.cn/api", "application/json", cfg, 1)
    assert r_ref["outcome"] == "refused" and r_ref["items"] == [], r_ref
    r_empty = P.parse_family_list("json_mapped", json.dumps({"data": {"rows": []}}).encode(), "https://x.example.gov.cn/api", "application/json", cfg, 2)
    assert r_empty["outcome"] == "empty" and r_empty["json_ok"] is True and r_empty["has_next"] is False, r_empty
    # Garbage non-JSON -> parse_error (never fabricate)
    r_bad = P.parse_family_list("json_mapped", b"<html>not json</html>", "https://x.example.gov.cn/api", "text/html", cfg, 1)
    assert r_bad["outcome"] == "parse_error" and r_bad["json_ok"] is False, r_bad
    print("json_mapped negative tests PASSED")


def test_html_mapped_xinyang_style_cross_host_and_page_template():
    cfg = {
        "family": "html_static_list", "use_html_mapped": True, "method": "GET",
        "list_url": "https://www.xinyang.gov.cn/hdjl/szxx/",
        "page_url_template": "https://www.xinyang.gov.cn/hdjl/szxx/page_{PAGE}.html",
        "row_xpath": "//ul[@id='newslist']/li", "allow_cross_host_links": True,
        "link_regex": r"/preview/[A-F0-9]{16,}$", "total_pages_regex": r"fakePage\((\d+)\)",
        "use_html_mapped": True,
    }
    sp1 = P.build_list_task_spec(cfg, 1)
    sp3 = P.build_list_task_spec(cfg, 3)
    assert sp1["req_url"] == "https://www.xinyang.gov.cn/hdjl/szxx/page_1.html"
    assert sp3["req_url"] == "https://www.xinyang.gov.cn/hdjl/szxx/page_3.html"

    html = """<html><body><script>$(function(){ fakePage(24); })</script>
    <ul id="newslist">
      <li><a target="_blank" href="https://t.xinyang.gov.cn/mailview/api/view/preview/ABCDEF1234567890ABCDEF" title="合成来信标题一二三">合成来信标题一二三 <span class="fr">2026.12.09</span></a></li>
      <li><a href="https://t.xinyang.gov.cn/mailview/api/view/preview/BBBBBB1234567890BBBBBB" title="第二条合成标题">第二条合成标题</a></li>
      <li><a href="/nav/next.html" title="下一页">下一页</a></li>
      <li><a href="https://t.xinyang.gov.cn/mailview/api/view/preview/CCCCCC1234567890CCCCCC" title="短">短</a></li>
    </ul></body></html>""".encode('utf-8')
    r = P.parse_family_list("html_static_list", html, cfg["list_url"], "text/html", cfg, 1)
    assert r["outcome"] == "items" and len(r["items"]) == 2, r
    assert r["total_pages"] == 24 and r["has_next"] is True, r
    assert r["items"][0]["detail_url"].startswith("https://t.xinyang.gov.cn/mailview/"), r["items"][0]
    assert r["items"][0]["title"] == "合成来信标题一二三" and r["items"][0]["post_date"] == "2026-12-09", r["items"][0]

    # Detail HTML extraction via label pairs with explicit dept alias mapping
    det_html = """<html><body><table class="xf-box">
      <tr><th>来信标题</th><td>合成来信标题一二三</td></tr>
      <tr><td>提交时间</td><td>2026-12-09</td><td>回复时间</td><td>2026-12-12</td></tr>
      <tr><td>来信内容</td><td>合成详情诉求正文内容完整不少于十字</td></tr>
      <tr><td>回复单位</td><td>某合成办理部门</td></tr>
      <tr><td>回复内容</td><td>合成详情官方回复正文内容完整有效</td></tr>
    </table></body></html>""".encode('utf-8')
    det = P.parse_family_detail("html_static_list", det_html, "https://t.xinyang.gov.cn/x", "text/html", cfg, {"post_date": "2026-12-09"})
    assert det.get("reply") and "官方回复正文" in det["reply"] and det.get("reply_date") == "2026-12-12", det
    assert det.get("body") and "详情诉求正文" in det["body"], det
    print("html_mapped xinyang-style cross-host + pagination + detail labels PASSED")


def test_offset_and_page0_placeholders():
    cfg = {
        "family": "json_mapped", "method": "POST", "page_size": 20,
        "list_url": "https://www.example.gov.cn/hdjlpt/letter/pubList",
        "body_template": {"offset": "{OFFSET}", "limit": 20, "site_id": 757001, "page0": "{PAGE0}"},
        "body_is_json": True,
    }
    s = P.build_list_task_spec(cfg, 4)
    bd = json.loads(s["body_form_str"])
    assert bd["offset"] == 60 and bd["limit"] == 20 and bd["page0"] == 3, bd
    # None fields omitted
    cfg2 = dict(cfg, body_template={"pageNum": "{PAGE}", "optional": None})
    s2 = P.build_list_task_spec(cfg2, 1)
    assert "optional" not in json.loads(s2["body_form_str"]), s2
    print("OFFSET / PAGE0 / None omission PASSED")


def test_baoshan_standalone_label_detail():
    html = (
        '<html><body><div class="nav">写信时间</div>'
        '<div>标题</div><div>关于测试小区道路维修的留言标题</div>'
        '<div>写信时间</div><div>2026-12-10</div>'
        '<div>信件内容</div><div>我们小区门前道路坑洼不平已经持续数月，希望相关部门尽快核实维修。</div>'
        '<div>办理情况</div><div>处理对象</div><div>保山市住房和城乡建设局</div>'
        '<div>回复内容</div><div>您好，您反映的道路维修问题已收悉，我局已安排施工人员于本周进场施工。</div>'
        '<div>处理时间</div><div>2026-12-15</div></body></html>'
    ).encode("utf-8")
    cfg = {"family": "html_static_list", "use_html_mapped": True,
           "detail_label_map": {'写信时间': 'post_date', '处理时间': 'reply_date', '标题': 'title', '信件内容': 'body', '处理对象': 'dept', '回复内容': 'reply'}}
    d = P.parse_family_detail("html_static_list", html, "https://www.baoshan.gov.cn/zxzxxjxx.jsp?leadermailid=1", "text/html", cfg, {"external_id": "1"})
    assert d["post_date"] == "2026-12-10", d
    assert d["reply_date"] == "2026-12-15", d
    assert "坑洼不平" in d["body"] and "办理情况" not in d["body"], d["body"]
    assert "进场施工" in d["reply"] and "处理对象" not in d["reply"], d["reply"]
    assert d["dept"] == "保山市住房和城乡建设局", d
    # Negative: bad date on page must not become post_date
    bad_html = html.replace(b"2026-12-10", b"not-a-date")
    d2 = P.parse_family_detail("html_static_list", bad_html, "https://www.baoshan.gov.cn/zxzxxjxx.jsp?leadermailid=2", "text/html", cfg, {"external_id": "2", "post_date": "2026-12-10"})
    assert d2["post_date"] == "2026-12-10", d2  # falls back to list post_date, never invalid date
    print("Baoshan standalone-label detail block extraction (positive + negative) PASSED")


if __name__ == "__main__":
    test_json_mapped_longnan_style()
    test_json_mapped_anyang_style_post_and_post_detail()
    test_json_mapped_negative_refusal_and_empty()
    test_html_mapped_xinyang_style_cross_host_and_page_template()
    test_offset_and_page0_placeholders()
    test_baoshan_standalone_label_detail()
    print("ALL P95 ADAPTER OFFLINE TESTS PASSED (synthetic fixtures, zero network)")
