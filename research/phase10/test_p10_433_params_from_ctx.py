# -*- coding: utf-8 -*-
"""Offline tests: params_from_ctx and extract_js_endpoint_candidates work without NameError and emit {PAGE} templates."""
import sys
from pathlib import Path

HERE = Path(__file__).resolve().parent
for p in (str(HERE), "/ssd/rads_phase91/work_433_remediation"):
    if p not in sys.path:
        sys.path.insert(0, p)

import p10_433_remediation_worker as W  # noqa: E402


def test_params_from_ctx_jquery_form_and_json():
    ctx = """$.ajax({ url: '/api/letter/publicList', type: 'POST', dataType: 'json',
        data: { pageNo: 2, pageSize: 15, status: '1', keyword: $('#kw').val(), phone: userPhone, token: tk } })"""
    bt, is_json = W.params_from_ctx(ctx, ctx, True)
    assert is_json is False  # dataType json != contentType json
    assert bt.get("pageNo") == "{PAGE}", bt
    assert bt.get("pageSize") == "15", bt
    assert bt.get("status") == "1", bt
    assert "keyword" not in bt and "phone" not in bt and "token" not in bt and "dataType" not in bt

    ctx2 = """axios.post('/front/api/mail/list', { page: 1, limit: 20, cityCode: '440300' })"""
    bt2, is_json2 = W.params_from_ctx(ctx2, ctx2, True)
    assert is_json2 is True and bt2.get("page") == "{PAGE}" and bt2.get("limit") == 20, (bt2, is_json2)


def test_extract_js_endpoint_candidates_no_nameerror_and_bounded():
    js = """
    function loadLetters(p) {
      $.ajax({ url: "/hdjl/api/publicLetter/list.do", type: "POST", contentType: "application/json",
               data: JSON.stringify({ pageNum: p, pageSize: 20, replyFlag: "1" }) });
    }
    function loadOther() { axios.get("/front/api/feedback/queryList?page=1&limit=10"); }
    """
    eps = W.extract_js_endpoint_candidates(js, "https://example.gov.cn/static/app.js", "https://example.gov.cn/zmhd/index.html")
    assert len(eps) >= 1, f"expected endpoints extracted, got {eps}"
    assert all("list_url" in e and isinstance(e.get("body_template"), dict) for e in eps)
    # No literal page 2 frozen as static value for page keys
    for e in eps:
        for k, v in e["body_template"].items():
            if k.lower() in W.PAGE_KEY_NAMES:
                assert v == "{PAGE}", (k, v)
