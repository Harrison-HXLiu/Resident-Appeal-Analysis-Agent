# -*- coding: utf-8 -*-
"""Offline tests for Wave-3 raw PII sanitizers and Shantou/Yunfu adapter configs (ZERO network)."""
import json
import sys
from pathlib import Path

HERE = Path(__file__).resolve().parent
if str(HERE) not in sys.path:
    sys.path.insert(0, str(HERE))

import p92_message_collector as M  # noqa: E402
import official_global_collector_lab as GC  # noqa: E402
import p95_message_adapters as A  # noqa: E402


def shantou_cfg():
    return {
        "source_key": "p10_st12345_public",
        "family": "json_mapped",
        "method": "POST",
        "body_is_json": True,
        "page_size": 20,
        "list_url": "https://12345.shantou.gov.cn/webApi/public/order/list",
        "body_template": {
            "pageNum": "{PAGE}", "pageSize": 20, "title": "", "type": "", "handleOrgId": "",
            "createTimeStart": "2026-01-01", "createTimeEnd": "2026-12-26",
        },
        "rows_paths": ["data.list"],
        "total_pages_path": "data.pages",
        "field_map": {"title": "title", "post_date": "createTime", "external_id": "id"},
        "detail_url_template": "https://12345.shantou.gov.cn/orderProgress.html?id={EXT_ID}",
        "detail_api": "https://12345.shantou.gov.cn/webApi/order/orderProgress",
        "detail_method": "POST",
        "detail_body_is_json": True,
        "detail_body_template": {"instId": "{EXT_ID}"},
        "detail_xhr": True,
        "detail_root_paths": ["data"],
        "detail_field_map": {
            "title": "title", "body": "content", "reply": "replyContent",
            "post_date": "createTime", "reply_date": "replyTime",
            "dept": ["replyOrgName", "handleOrgName"], "external_id": "code",
        },
        "extra_headers": {"X-Requested-With": "XMLHttpRequest"},
        "detail_extra_headers": {"X-Requested-With": "XMLHttpRequest"},
        "referer": "https://12345.shantou.gov.cn/appealList.html",
        "raw_drop_keys_recursive": [
            "linkmanName", "linkmanPhone", "phone", "mobile", "telNum", "callNo", "idCard",
            "proAddress", "attachments", "replyAttachments", "smbcxx",
        ],
        "raw_drop_required": True,
        "city_name": "汕头市", "province": "广东省", "city_id": "440500",
    }


def yunfu_cfg():
    return {
        "source_key": "p10_yf_xyxd_selected",
        "family": "html_mapped",
        "method": "GET",
        "list_url": "https://www.yunfu.gov.cn/hdjl/xyxd/index.html",
        "first_page_url": "https://www.yunfu.gov.cn/hdjl/xyxd/index.html",
        "page_url_template": "https://www.yunfu.gov.cn/hdjl/xyxd/index_{PAGE}.html",
        "link_xpath": "//li/a[contains(@href,'/content/post_')]",
        "link_regex": r"/hdjl/xyxd/content/post_\d+\.html$",
        "max_items_per_page": 30,
        "detail_id_map": {
            "title": "title", "body": "content", "reply": "reply-content",
            "post_date": "time", "reply_date": "reply-time",
        },
        "detail_xpath_map": {
            "dept": "//div[contains(@class,'letter-label') and normalize-space(.)='答复单位：']/following-sibling::div[1]",
        },
        "raw_strip_element_ids": ["name"],
        "raw_strip_required": True,
        "post_date_caliber": "DETAIL_LIUYAN_DATE_SUBMIT_FIELD",
        "referer": "https://www.yunfu.gov.cn/hdjl/xyxd/index.html",
        "city_name": "云浮市", "province": "广东省", "city_id": "445300",
    }


def test_shantou_list_detail_and_pii_raw_strip():
    assert GC.MIN_INTERVAL_S == 12.65
    cfg = shantou_cfg()
    ls = M.build_list_task_spec(cfg, 1)
    assert ls["method"] == "POST" and ls["body_is_json"] is True
    b_obj = json.loads(ls["body_form_str"])
    assert b_obj["pageNum"] == 1 and isinstance(b_obj["pageNum"], int) and b_obj["pageSize"] == 20

    # list parse fixture mirroring verified API response structure
    lst_payload = {"code": 0, "data": {"list": [
        {"createTime": "2026-12-03 07:24:43", "handleOrgName": "市某部门", "id": "ID1", "state": 3, "title": "关于某公共设施维护的建议标题", "type": 3}
    ], "pageNum": 1, "pages": 1, "total": 1, "pageSize": 20}}
    pl = A.parse_json_mapped_list(json.dumps(lst_payload, ensure_ascii=False).encode("utf-8"),
                                  ls["req_url"], "application/json", cfg, 1, M.clean_html_text, M.parse_date_iso, M.decode_body)
    assert pl["outcome"] == "items" and len(pl["items"]) == 1, pl.get("info")
    it = pl["items"][0]
    assert str(it["external_id"]) == "ID1" and it["post_date"].startswith("2026-12-03")

    ds = M.build_detail_task_spec(cfg, it)
    assert ds is not None and ds["method"] == "POST" and ds["body_is_json"] is True
    assert ds["req_url"] == cfg["detail_api"] and json.loads(ds["body_form_str"]) == {"instId": "ID1"}

    # detail raw body containing sensitive PII keys -> sanitized BEFORE raw write AND parse
    raw_detail = {
        "code": 0,
        "data": {
            "id": "ID1", "code": "ST20261203001", "title": "关于某公共设施维护的建议标题",
            "content": "市民反映某路段路灯损坏多日影响夜间出行，希望尽快检修。", "replyContent": "已安排工作人员现场核查并完成路灯更换。",
            "createTime": "2026-12-03 07:24:43", "replyTime": "2026-12-06 10:00:00", "replyOrgName": "市城管局", "handleOrgName": "市粤海水务",
            "linkmanName": "张某测试", "linkmanPhone": "13800138000", "callNo": "020-12345",
            "proAddress": "某街道详细地址门牌", "attachments": [{"path": "x", "fileName": "f.png"}], "replyAttachments": [],
        },
    }
    rb = json.dumps(raw_detail, ensure_ascii=False).encode("utf-8")
    clean_b, ok = M.strip_json_keys_recursive_bytes(rb, cfg["raw_drop_keys_recursive"], cfg["raw_drop_required"])
    assert ok is True
    assert b"13800138000" not in clean_b and "张某测试".encode("utf-8") not in clean_b, "PII must be absent from sanitized raw bytes"
    assert b"linkmanPhone" not in clean_b and b"attachments" not in clean_b

    pd = M.parse_family_detail("json_mapped", clean_b, ds["req_url"], "application/json", cfg, {"post_date": it["post_date"], "external_id": "ID1"})
    assert pd["body"].startswith("市民反映") and pd["reply"].startswith("已安排"), pd
    assert pd["post_date"] == "2026-12-03" and pd["reply_date"] == "2026-12-06", (pd.get("post_date"), pd.get("reply_date"))
    assert pd["dept"] == "市城管局" and pd["external_id"] == "ST20261203001"
    assert "13800138000" not in json.dumps(pd, ensure_ascii=False)

    # Fail-closed negative gate: corrupt JSON cannot be sanitized -> ok=False so caller writes zero raw bytes
    bad_b, ok_bad = M.strip_json_keys_recursive_bytes(b"{broken json", cfg["raw_drop_keys_recursive"], True)
    assert ok_bad is False and bad_b == b""


def test_yunfu_html_detail_nickname_strip_and_true_submit_date_override():
    cfg = yunfu_cfg()
    u1 = "https://www.yunfu.gov.cn/hdjl/xyxd/content/post_2060962.html"
    list_html = f"""<html><body><ul class="list">
      <li><a href="{u1}" title="咨询医保零星报销能否线上办理" target="_blank">咨询医保零星报销能否线上办理</a> <span>2026-12-04</span></li>
    </ul></body></html>""".encode("utf-8")
    pl = A.parse_html_mapped_list(list_html, cfg["list_url"], "text/html", cfg, 1, M.clean_html_text, M.parse_date_iso, __import__("lxml.html", fromlist=["html"]))
    assert len(pl["items"]) == 1 and pl["items"][0]["detail_url"] == u1, pl
    it = pl["items"][0]
    assert it["post_date"] == "2026-12-04", it  # list span is answer-date; must be overridden by detail time on detail parse

    u2_ls = M.build_list_task_spec(cfg, 2)
    assert u2_ls["req_url"] == "https://www.yunfu.gov.cn/hdjl/xyxd/index_2.html"
    u1_ls = M.build_list_task_spec(cfg, 1)
    assert u1_ls["req_url"] == "https://www.yunfu.gov.cn/hdjl/xyxd/index.html"

    detail_html = f"""<html><body>
      <div class="letter-box">
        <div class="letter-textbox left"><div class="letter-label">昵称：</div><div class="input" id="name">测试昵称某某</div></div>
        <div class="letter-textbox"><div class="letter-label">留言日期：</div><div class="input" id="time">2026-11-21</div></div>
        <div class="letter-textbox long"><div class="letter-label">主题：</div><div class="input long" id="title">咨询医保零星报销能否线上办理</div></div>
        <div class="letter-content-container"><div class="letter-label">内容：</div><div class="letter-content" id="content">建议异地医保零星报销开通线上办理，方便长期在外居住参保人家属办事。</div></div>
        <div class="letter-textbox"><div class="letter-label">答复时间：</div><div class="input" id="reply-time">2026-12-04</div></div>
        <div class="letter-textbox long"><div class="letter-label">答复单位：</div><div class="input long">罗定市医疗保障局</div></div>
        <div class="letter-content-container"><div class="letter-label">答复内容：</div><div class="letter-content" id="reply-content">关于您在云浮市12345热线上反映的问题，现回复如下：已开通线上办理渠道。</div></div>
      </div>
    </body></html>""".encode("utf-8")

    clean_h, ok_h = M.strip_html_elements_by_id_bytes(detail_html, cfg["raw_strip_element_ids"], True)
    assert ok_h is True
    assert "测试昵称某某".encode("utf-8") not in clean_h, "nickname text must be stripped from raw HTML bytes before disk write"
    assert b'id="name"' in clean_h  # element shell kept with empty text (no value)

    fb = {"post_date": it["post_date"], "external_id": u1}
    pd = M.parse_family_detail("html_mapped", clean_h, u1, "text/html", cfg, fb)
    assert pd["post_date"] == "2026-11-21", f"true submit date from detail id=time must override list answer date: {pd.get('post_date')}"
    assert pd["reply_date"] == "2026-12-04" and pd["dept"] == "罗定市医疗保障局", (pd.get("reply_date"), pd.get("dept"))
    assert pd["body"].startswith("建议异地医保") and "12345热线" in pd["reply"], (pd.get("body"), pd.get("reply"))
    assert "测试昵称" not in json.dumps(pd, ensure_ascii=False)


if __name__ == "__main__":
    test_shantou_list_detail_and_pii_raw_strip()
    print("PASS test_shantou_list_detail_and_pii_raw_strip")
    test_yunfu_html_detail_nickname_strip_and_true_submit_date_override()
    print("PASS test_yunfu_html_detail_nickname_strip_and_true_submit_date_override")
