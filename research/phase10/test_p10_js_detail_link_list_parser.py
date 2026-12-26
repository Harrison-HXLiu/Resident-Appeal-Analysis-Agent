# -*- coding: utf-8 -*-
import p92_message_collector as M

HTML = b"""<html><body><table>
<tr><td>\xe6\xa0\x87\xe9\xa2\x98</td></tr>
<tr><td><a href="javascript:detail('179600054344815')">\xe6\x84\x9f\xe4\xbf\xa1\xe5\x87\xba\xe5\x85\xa5\xe5\xa2\x83\xe5\xb7\xa5\xe4\xbd\x9c\xe4\xba\xba\xe5\x91\x98</a></td><td>\xe9\x9e\x8d\xe5\xb1\xb1\xe5\xb8\x82</td><td>2026-11-30 09:02:34</td></tr>
<tr><td><a href="javascript:detail('170424896570270')">\xe6\x84\x9f\xe8\xb0\xa2\xe4\xbf\xa1\xe6\x84\x9f\xe8\xb0\xa2\xe5\xb8\xae\xe5\x8a\xa9</a></td><td>\xe9\x9e\x8d\xe5\xb1\xb1\xe5\xb8\x82</td><td>2024-01-03 10:29:47</td></tr>
</table></body></html>"""


def test_legacy_ignores_javascript_href():
    items = M.parse_generic_html_list(HTML, "http://cms.anshan.gov.cn/letter/list.ct?siteCode=ASGAJ")
    assert items == []


def test_cfg_js_template_parses_rows_with_exact_item_schema():
    cfg = {"js_detail_url_template": "http://cms.anshan.gov.cn/letter/detail.ct?logicId={id}", "js_link_regex": r"detail\('([^']+)'\)"}
    items = M.parse_generic_html_list(HTML, "http://cms.anshan.gov.cn/letter/list.ct?siteCode=ASGAJ", cfg)
    assert len(items) == 2
    assert set(items[0].keys()) == {"detail_url", "external_id", "title", "body", "post_date"}
    assert items[0]["detail_url"] == "http://cms.anshan.gov.cn/letter/detail.ct?logicId=179600054344815"
    assert items[0]["post_date"] == "2026-11-30" and items[0]["title"]
    assert items[1]["post_date"] == "2024-01-03"
    spec = M.build_list_task_spec({"family": "html_static_list", "list_url": "http://cms.anshan.gov.cn/letter/list.ct?siteCode=ASGAJ&pageNum={PAGE}&limit=10", "page_url_template": "http://cms.anshan.gov.cn/letter/list.ct?siteCode=ASGAJ&pageNum={PAGE}&limit=10"}, 3)
    assert "pageNum=3" in spec["req_url"] and spec["method"] == "GET"
    dspec = M.build_detail_task_spec({"family": "html_static_list", "list_url": "http://cms.anshan.gov.cn/letter/list.ct"}, items[0])
    assert dspec["req_url"] == items[0]["detail_url"] and dspec["method"] == "GET"



def test_js_detail_button_in_last_td_uses_first_td_title():
    html = """<html><body><table>
<tr><th>标题</th><th>发布时间</th><th>操作</th></tr>
<tr><td><span>出入境工作人员帮忙找回钱包的感谢信</span></td><td>2026-11-30 09:02:34.0</td><td><a href="javascript:detail('179600054344815')">详细</a></td></tr>
</table></body></html>""".encode("utf-8")
    cfg = {"js_detail_url_template": "http://cms.anshan.gov.cn/letter/detail.ct?logicId={id}"}
    items = M.parse_generic_html_list(html, "http://cms.anshan.gov.cn/letter/list.ct", cfg)
    assert len(items) == 1 and items[0]["post_date"] == "2026-11-30"
    assert "出入境工作人员" in items[0]["title"]



def test_js_detail_template_sitecode_placeholder_follows_list_url_query():
    html = """<table><tr><td>民政局公开表扬信件标题</td><td>2026-10-05</td><td><a href="javascript:detail('998877')">详细</a></td></tr></table>""".encode("utf-8")
    cfg = {"js_detail_url_template": "http://cms.anshan.gov.cn/letter/detail.ct?logicId={id}&siteCode={siteCode}"}
    items = M.parse_generic_html_list(html, "http://cms.anshan.gov.cn/letter/list.ct?siteCode=ASMZJ", cfg)
    assert len(items) == 1 and items[0]["detail_url"].endswith("logicId=998877&siteCode=ASMZJ")
