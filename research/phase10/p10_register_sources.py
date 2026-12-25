"""Phase 10 source registration & revival on AutoDL (offline SQLite + JSON config writer ONLY, ZERO network I/O).

Runs on AutoDL. All HTTP is executed exclusively by the single p93-official-collector process under
global flock, robots fail-closed, TLS verify=True, WAF/login guards and >=12.65s wire spacing.

Subcommands:
  --excel-json /path/p10_excel_sources_raw.json
  --work-dir /ssd/rads_phase91/online_crawl
  --db /ssd/rads_phase91/online_crawl/crawl_state.sqlite
  --stats-cfg /ssd/rads_phase91/deep_code/p94_stats_target_cities.json
  --city289-json /ssd/rads_phase91/deep_code/city289_meta.json
"""
from __future__ import annotations

import argparse
import hashlib
import json
import os
import re
import sqlite3
import time
import urllib.parse
from pathlib import Path

import p95_source_expansion as SX
import p92_message_collector as MC


def utc_iso(ts=None):
    return time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(ts if ts is not None else time.time()))


def _canon(u: str) -> str:
    raw = urllib.parse.urldefrag(str(u or "").strip())[0]
    p = urllib.parse.urlsplit(raw)
    if not p.hostname:
        return raw
    scheme = (p.scheme or "http").lower()
    host = p.hostname.lower()
    try:
        port = p.port
    except ValueError:
        return raw
    netloc = host if (port is None or (scheme == "https" and port == 443) or (scheme == "http" and port == 80)) else f"{host}:{port}"
    qs = [(k, v) for k, v in urllib.parse.parse_qsl(p.query, keep_blank_values=True) if k != "__p92q"]
    return urllib.parse.urlunsplit((scheme, netloc, p.path or "/", urllib.parse.urlencode(qs), ""))


def ensure_p10_tables(conn):
    conn.execute(
        """CREATE TABLE IF NOT EXISTS p10_excel_source_registry (
            excel_row_no INTEGER PRIMARY KEY,
            city_code TEXT, city TEXT, province TEXT, gov_url TEXT, candidate_url TEXT,
            section_name TEXT, parent_section TEXT, url_type TEXT, is_independent_subdomain TEXT,
            notes TEXT, user_decision TEXT, in_official_289 INTEGER, official_reporting_city_id TEXT,
            registered_source_key TEXT, p10_initial_status TEXT, last_sync_utc TEXT
        )"""
    )
    conn.execute(
        """CREATE TABLE IF NOT EXISTS p10_ops_audit (
            id INTEGER PRIMARY KEY AUTOINCREMENT, ts_utc TEXT, action TEXT, target_key TEXT, detail_json TEXT
        )"""
    )


def build_priority_specs(city289: dict):
    specs = [
        {
            "source_key": "p10_bj_xjxd",
            "name": "北京市近期信件选登(官方接口)",
            "family": "beijing_hdjl", "method": "POST", "params_in_query": True,
            "list_url": "https://www.beijing.gov.cn/hudong/hdjl/sindex/bjah-index-hdjl!letterListJson.action",
            "body_template": {"keyword": "", "letterType": "0", "page.pageNo": "{PAGE}", "page.pageSize": "20", "orgtitleLength": "26"},
            "body_is_json": False, "page_size": 20, "probe_detail_sample_max": 8,
            "referer": "https://www.beijing.gov.cn/hudong/hdjl/sindex/hdjl-xjxd.html",
            "city_name": "北京市", "province": "北京市", "city_id": "110000",
            "origin_kind": "p10_priority_beijing",
        },
        {
            "source_key": "p10_sh_service12345",
            "name": "上海市12345留言选登嵌入列表",
            "family": "html_mapped", "method": "GET",
            "list_url": "https://service.shanghai.gov.cn/zmhd12345/web/index.aspx",
            "page_url_template": "https://service.shanghai.gov.cn/zmhd12345/web/index.aspx",
            "link_xpath": "//a[contains(@href,'detail.aspx')]", "link_regex": r"detail\.aspx\?id=",
            "detail_id_map": {
                "title": "appTitle", "post_date": "appStartTime", "body": "appContent",
                "dept": "appStruName", "reply_date": "appCreateTime", "reply": "appReply",
            },
            "body_template": {}, "probe_detail_sample_max": 6,
            "referer": "https://www.shanghai.gov.cn/nw38605/",
            "city_name": "上海市", "province": "上海市", "city_id": "310000",
            "origin_kind": "p10_priority_shanghai",
        },
        {
            "source_key": "p10_tj_publicList",
            "name": "天津市来信反馈公开列表接口",
            "family": "json_mapped", "method": "GET", "page_size": 10,
            "list_url": "https://jyhpt.tj.gov.cn/IGI/wzxxweb/publicList",
            "body_template": {"currPage": "{PAGE}", "pageSize": 10},
            "rows_paths": ["datas.ldata"],
            "field_map": {"external_id": ["unid", "xfjunid"], "body": "pubContent", "reply": "pubDfContent", "post_date": "gksj"},
            "detail_url_template": "https://jyhpt.tj.gov.cn/IGI/wzxxweb/publicItem?id={EXT_ID}",
            "detail_root_paths": ["datas"],
            "detail_field_map": {"body": "pubContent", "reply": "pubDfContent", "post_date": "gksj"},
            "extra_headers": {"X-Requested-With": "XMLHttpRequest"},
            "probe_detail_sample_max": 6,
            "referer": "https://www.tj.gov.cn/zmhd/szxx/szxxlxfk/",
            "city_name": "天津市", "province": "天津市", "city_id": "120000",
            "origin_kind": "p10_priority_tianjin",
        },
        {
            "source_key": "p10_tj_wmfkxd",
            "name": "天津市留言选登栏目",
            "family": "html_mapped", "method": "GET",
            "list_url": "https://www.tj.gov.cn/zmhd/wmfkxd/",
            "first_page_url": "https://www.tj.gov.cn/zmhd/wmfkxd/",
            "page_url_template": "https://www.tj.gov.cn/zmhd/wmfkxd/index_{PAGE0}.html",
            "row_xpath": "//*[contains(concat(' ',normalize-space(@class),' '),' list-item ')]",
            "link_xpath_in_row": ".//a", "prefer_onclick": True,
            "link_onclick_regex": r"jumpToDetail\('([^']+)'\)",
            "body_template": {}, "probe_detail_sample_max": 6,
            "referer": "https://www.tj.gov.cn/zmhd/wmfkxd/",
            "city_name": "天津市", "province": "天津市", "city_id": "120000",
            "origin_kind": "p10_priority_tianjin",
        },
        {
            "source_key": "p10_cq_lyxd",
            "name": "重庆市留言选登(互联网+督查公开)",
            "family": "html_mapped", "method": "GET",
            "list_url": "https://www.cq.gov.cn/hdjl/cqhlwdc/lyxd1/",
            "first_page_url": "https://www.cq.gov.cn/hdjl/cqhlwdc/lyxd1/",
            "page_url_template": "https://www.cq.gov.cn/hdjl/cqhlwdc/lyxd1/index_{PAGE0}.html",
            "link_xpath": "//div[contains(concat(' ',normalize-space(@class),' '),' common-list ')]//a[@href]",
            "exclude_link_regex": r"index_\d+\.html$", "body_template": {},
            "detail_label_map": {"留言标题": "title", "留言时间": "post_date", "留言摘要": "body", "答复日期": "reply_date", "答复单位": "dept", "答复内容": "reply"},
            "probe_detail_sample_max": 6,
            "referer": "https://www.cq.gov.cn/hdjl/cqhlwdc/lyxd1/",
            "city_name": "重庆市", "province": "重庆市", "city_id": "500000",
            "origin_kind": "p10_priority_chongqing",
        },
        {
            "source_key": "p10_sy_wp12345",
            "name": "三亚市12345公开工单列表接口",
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
            "extra_headers": {"X-Requested-With": "XMLHttpRequest"},
            "probe_detail_sample_max": 8,
            "referer": "https://www.sanya.gov.cn/sanyasite/tszx/wplist.shtml",
            "city_name": "三亚市", "province": "海南省", "city_id": "460200",
            "origin_kind": "p10_priority_sanya",
        },
    ]
    for s in specs:
        if s["city_id"] not in city289:
            raise RuntimeError(f"priority city_id not in 289: {s['city_id']}")
    return specs


PAGE_KEY_RE = re.compile(r"^(page|pageno|pagenumber|pageindex|currpage|currentpage|page_no|current|p)$", re.I)


def excel_row_to_candidate(row: dict, city289: dict, idx: int):
    u = (row.get("candidate_url") or "").strip()
    if not u:
        return None
    city = (row.get("city") or "").strip()
    prov = (row.get("province") or "").strip()
    if prov and not prov.endswith(("省", "市", "区")):
        prov_full = prov
        for pv_m in city289.values():
            if pv_m.get("province", "").startswith(prov) and len(prov) >= 2:
                prov_full = pv_m["province"]
                break
    else:
        prov_full = prov
    cid_raw = str(row.get("city_code") or "").strip().zfill(6)
    cid_official = None
    if cid_raw in city289:
        cid_official = cid_raw
    else:
        for cid_k, cm in city289.items():
            if cm.get("city_name") == city:
                cid_official = cid_k
                break
    cid_to_use = cid_official or (cid_raw if cid_raw else None)

    parsed = urllib.parse.urlsplit(u)
    qs_pairs = urllib.parse.parse_qsl(parsed.query, keep_blank_values=True)
    qs_d = {}
    page_found = False
    page_size_val = None
    for k, v in qs_pairs:
        if PAGE_KEY_RE.match(k) and not page_found:
            qs_d[k] = "{PAGE}"
            page_found = True
            if v.isdigit() and int(v) >= 1:
                pass
        elif k.lower() in ("pagesize", "limit", "size", "page_size"):
            qs_d[k] = v
            if v.isdigit() and 1 <= int(v) <= 200:
                page_size_val = int(v)
        else:
            qs_d[k] = v

    path_l = parsed.path.lower()
    utype = (row.get("url_type") or "").strip().lower()
    is_json_like = (
        path_l.endswith(".json") or "/api/" in path_l or "openGovmsgbox".lower() in u.lower()
        or "listGovmsgboxs" in u or "pubList" in path_l or "publicList" in path_l
        or "method=list" in u.lower() or "listGovmsg".lower() in u.lower() or path_l.endswith("list")
    )
    sk = f"p10_x_{hashlib.sha1(u.encode('utf-8')).hexdigest()[:10]}"
    cfg = {
        "source_key": sk,
        "name": f"{city}{(row.get('section_name') or '').strip() or '公开留言入口'}".strip(),
        "list_url": u,
        "method": "GET",
        "body_is_json": False,
        "probe_isolate": True,
        "city_name": city,
        "province": prov_full,
        "referer": u,
        "origin_kind": "p10_excel_433",
        "excel_city_code": cid_raw,
        "excel_url_type": utype,
    }
    if cid_official:
        cfg["city_id"] = cid_official
    if is_json_like:
        cfg["family"] = "json_mapped"
        cfg["body_template"] = qs_d
        if page_size_val:
            cfg["page_size"] = page_size_val
        cfg["extra_headers"] = {"X-Requested-With": "XMLHttpRequest"}
    else:
        cfg["family"] = "html_mapped"
        cfg["body_template"] = qs_d  # distinguishes query variants in canonical_source_identity without changing URL
        cfg["prefer_onclick"] = True
        cfg["probe_detail_sample_max"] = 4
    if utype == "form":
        cfg["probe_detail_sample_max"] = min(int(cfg.get("probe_detail_sample_max") or 4), 4)
    return sk, cfg


DISCOVERY_URLS = [
    ("sz_hdjlpt_portal", "https://www.sz.gov.cn/hdjlpt/published?via=pc", "深圳市"),
    ("jieyang_hdjlpt_portal", "http://www.jieyang.gov.cn/hdjlpt/published?via=pc", "揭阳市"),
    ("cq_mhww_stats_portal", "https://www.cq.gov.cn/hdjl/cqhlwdc/lyblqktj/", "重庆市"),
    ("cq_mhww_pc_msgtodo", "https://dc.cq.gov.cn/hlwdc-pc/msgtodo", "重庆市"),
    ("cq_mhww_mobile_home", "https://dc.cq.gov.cn/hlwdc-mobile/masseshome", "重庆市"),
    ("sy_wp_list_portal", "https://www.sanya.gov.cn/sanyasite/tszx/wplist.shtml", "三亚市"),
    ("bj_xjxd_portal", "https://www.beijing.gov.cn/hudong/hdjl/sindex/hdjl-xjxd.html", "北京市"),
    ("sh_nw38605_portal", "https://www.shanghai.gov.cn/nw38605/", "上海市"),
    ("tj_szxx_portal", "https://www.tj.gov.cn/zmhd/szxx/szxxlxfk/", "天津市"),
    ("anshan_home_disc", "http://www.anshan.gov.cn/", "鞍山市"),
    ("dandong_home_disc", "https://www.dandong.gov.cn/", "丹东市"),
    ("tieling_home_disc", "https://www.tieling.gov.cn/", "铁岭市"),
    ("guangan_home_disc", "https://www.guang-an.gov.cn/", "广安市"),
    ("sz_opendata_12345_search", "https://opendata.sz.gov.cn/data/dataSet/toDataSet?keyword=12345", "深圳市"),
    ("bj_opendata_home", "https://data.beijing.gov.cn/", "北京市"),
    ("sh_opendata_home", "https://data.sh.gov.cn/", "上海市"),
]


def enqueue_discovery_tasks(conn, now: float):
    out = []
    for tag, u, cname in DISCOVERY_URLS:
        cu = _canon(u)
        existing = conn.execute("SELECT url, status, raw_path FROM queue WHERE url=?", (u,)).fetchone()
        if existing and existing[0] and str(existing[1]).startswith("DONE") and existing[2] and Path(existing[2]).is_file():
            out.append({"tag": tag, "url": u, "status": "ALREADY_DONE_RAW_AVAILABLE", "raw_path": existing[2]})
            continue
        if existing and existing[1] == "PENDING":
            out.append({"tag": tag, "url": u, "status": "ALREADY_PENDING"})
            continue
        u_q = u
        conn.execute(
            "INSERT OR REPLACE INTO queue(url,kind,depth,priority,status,added_at,method,req_url,referer,note) VALUES (?,?,?,?,?,?,?,?,?,?)",
            (u_q, "bulletin_article", 1, 715.0, "PENDING", f"{now + 60.0:.6f}", "GET", u_q, u_q, f"p10_discovery:{tag}:{cname}"),
        )
        out.append({"tag": tag, "url": u_q, "status": "ENQUEUED_OR_RESET"})
    return out


def revive_deep_page_stopped_sources(conn, now: float, dry_run=False):
    trans_statuses = ("STOPPED_HTTP_504", "STOPPED_HTTP_502", "STOPPED_HTTP_500", "STOPPED_PARSER_MISMATCH")
    end_statuses = ("STOPPED_HTTP_404", "STOPPED_HTTP_400")
    revives = []
    ph1 = ",".join("?" * len(trans_statuses))
    rows_t = conn.execute(
        f"SELECT source_key, status, pages_done, items_new_clean, last_note FROM msg_source_cfg WHERE status IN ({ph1}) AND COALESCE(pages_done,0) >= 1 AND COALESCE(items_new_clean,0) > 0",
        trans_statuses,
    ).fetchall()
    ph2 = ",".join("?" * len(end_statuses))
    rows_e = conn.execute(
        f"SELECT source_key, status, pages_done, items_new_clean, last_note FROM msg_source_cfg WHERE status IN ({ph2}) AND COALESCE(pages_done,0) >= 1 AND COALESCE(items_new_clean,0) > 0",
        end_statuses,
    ).fetchall()
    targets = [(r, "PAGINATING") for r in rows_t] + [(r, "EXHAUSTED_PAGES_DONE") for r in rows_e]
    for idx, (r, new_st) in enumerate(sorted(targets, key=lambda x: x[0][0])):
        sk, old_st, pdone, inc, note_old = r
        due = now + 60.0 + (idx * 73 % 2400)
        revives.append({"source_key": sk, "old_status": old_st, "new_status": new_st, "pages_done": pdone, "items_new_clean": inc, "first_frontier_due_in_s": round(due - now, 1), "old_note": str(note_old or "")[:160]})
        if not dry_run:
            conn.execute("UPDATE msg_source_cfg SET status=?, last_note=?, updated_at=? WHERE source_key=?", (new_st, f"P10_DEEP_PAGE_REVIVED from {old_st} -> {new_st}; frontier page-1 restart", utc_iso(now), sk))
            conn.execute("DELETE FROM p95_frontier_resume_cursor WHERE source_key=?", (sk,))
            conn.execute(
                "INSERT INTO p94_source_cycle_state(source_key, next_new_due_epoch, net_error_streak, cycles_completed) VALUES (?, ?, 0, 0) "
                "ON CONFLICT(source_key) DO UPDATE SET next_new_due_epoch=excluded.next_new_due_epoch",
                (sk, due),
            )
    if not dry_run:
        conn.execute("INSERT INTO p10_ops_audit(ts_utc,action,target_key,detail_json) VALUES (?,?,?,?)", (utc_iso(now), "revive_deep_page_sources", "batch", json.dumps(revives, ensure_ascii=False)))
        conn.commit()
    return revives


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--excel-json", required=True)
    ap.add_argument("--db", default="/ssd/rads_phase91/online_crawl/crawl_state.sqlite")
    ap.add_argument("--work-dir", default="/ssd/rads_phase91/online_crawl")
    ap.add_argument("--stats-cfg", default="/ssd/rads_phase91/deep_code/p94_stats_target_cities.json")
    ap.add_argument("--city289-json", default="/ssd/rads_phase91/deep_code/city289_meta.json")
    ap.add_argument("--out-json", default="/root/autodl-tmp/p93_persistent/p10_registration_result.json")
    args = ap.parse_args()

    now = time.time()
    city289 = json.loads(Path(args.city289_json).read_text(encoding="utf-8"))
    city289_set = set(city289.keys())
    rows_excel = json.loads(Path(args.excel_json).read_text(encoding="utf-8"))

    conn = sqlite3.connect(args.db, timeout=60)
    conn.execute("PRAGMA journal_mode=WAL")
    conn.execute("PRAGMA busy_timeout=60000")
    ensure_p10_tables(conn)

    result = {"at_utc": utc_iso(now), "network_io_by_this_script": False}

    # 1. Revive deep-page killed sources
    result["revived_sources"] = revive_deep_page_stopped_sources(conn, now)

    # 2. Register priority specs first
    prio_out = []
    for spec in build_priority_specs(city289):
        sk, st = SX.register_candidate(conn, spec, city289_set, now, MC.build_list_task_spec)
        prio_out.append({"source_key": sk, "status": st, "city": spec["city_name"], "family": spec["family"]})
    result["priority_registrations"] = prio_out

    # 3. Sort Excel rows by priority tier and register candidates
    priority_city_names = {"北京市", "上海市", "广州市", "深圳市", "天津市", "重庆市", "三亚市", "杭州市"}

    def sort_key(item):
        i, r = item
        cn = r.get("city") or ""
        ut = (r.get("url_type") or "").strip().lower()
        ud = (r.get("user_decision") or "").strip()
        if cn in priority_city_names:
            tier = 1
        elif ud == "1":
            tier = 2
        elif ut == "list":
            tier = 3
        elif ut in ("", "unknown"):
            tier = 4
        else:
            tier = 5
        return (tier, i)

    excel_out = []
    seen_url_registered = {}
    for i, r in sorted(enumerate(rows_excel), key=sort_key):
        u = (r.get("candidate_url") or "").strip()
        cid_raw = str(r.get("city_code") or "").strip().zfill(6) if r.get("city_code") else ""
        cid_off = cid_raw if cid_raw in city289_set else None
        in289 = 1 if cid_off else 0
        row_no = i + 2  # excel row number (header row 1)
        sk_reg, st_init = None, "NO_URL_IN_EXCEL"
        if u:
            if u in seen_url_registered:
                sk_reg, st_init = seen_url_registered[u], "DUPLICATE_URL_ROW_IN_EXCEL"
            else:
                c = excel_row_to_candidate(r, city289, i)
                if c:
                    sk_reg, cfg_c = c
                    sk_reg, st_init = SX.register_candidate(conn, cfg_c, city289_set, now + i * 0.001, MC.build_list_task_spec)
                    # ensure priority ordering by first_enqueued_epoch = now + tier offset so candidates follow priority group
                    first_ep = now + (1000.0 if r.get("city") in priority_city_names else 5000.0) + (i * 0.01)
                    conn.execute("UPDATE p95_source_candidates SET first_enqueued_epoch=? WHERE source_key=?", (first_ep, sk_reg))
                    seen_url_registered[u] = sk_reg
        conn.execute(
            "INSERT OR REPLACE INTO p10_excel_source_registry(excel_row_no,city_code,city,province,gov_url,candidate_url,section_name,parent_section,url_type,is_independent_subdomain,notes,user_decision,in_official_289,official_reporting_city_id,registered_source_key,p10_initial_status,last_sync_utc) "
            "VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
            (row_no, cid_raw, r.get("city"), r.get("province"), r.get("gov_url"), u or None, r.get("section_name"), r.get("parent_section"),
             r.get("url_type"), r.get("is_independent_subdomain"), r.get("notes"), r.get("user_decision"), in289, cid_off, sk_reg, st_init, utc_iso(now)),
        )
        excel_out.append({"row": row_no, "city": r.get("city"), "source_key": sk_reg, "status": st_init})

    from collections import Counter
    result["excel_initial_status_counts"] = dict(Counter(x["status"] for x in excel_out))
    conn.commit()

    # 4. Discovery tasks (general queue rows -> collector saves HTML to raw_html, zero child cascade for bulletin_article)
    result["discovery_tasks"] = enqueue_discovery_tasks(conn, now)
    conn.commit()

    # 5. Update priority_front_urls (hot-reloaded by scheduler on mtime change; never touches rate limits)
    pcfg_path = Path(args.stats_cfg)
    pcfg = json.loads(pcfg_path.read_text(encoding="utf-8"))
    front_urls = []
    # priority candidate list task req_urls
    for p in prio_out:
        sk = p["source_key"]
        r_c = conn.execute("SELECT c.list_task_url, q.req_url FROM p95_source_candidates c LEFT JOIN queue q ON q.url=c.list_task_url WHERE c.source_key=?", (sk,)).fetchone()
        if r_c:
            u_req = r_c[1] or (r_c[0].split("__p92q=")[0].rstrip("?&") if r_c[0] else None)
            if u_req and u_req not in front_urls:
                front_urls.append(u_req)
    # discovery task URLs (exact url in queue)
    for d in result["discovery_tasks"]:
        if d["status"] in ("ENQUEUED_OR_RESET", "ALREADY_PENDING") and d["url"] not in front_urls:
            front_urls.append(d["url"])
    # keep existing priority_front_urls items that are still PENDING? They were all DONE (verified) -> replace cleanly with P10 front batch
    pcfg["priority_front_urls"] = front_urls
    pcfg["priority_front_urls_p10_note"] = f"P10 priority 2026 probes + discovery set at {utc_iso(now)} (previous 2 Mianyang PDFs already SAVED_PDF_FOR_LOCAL_FITZ)"
    tmp_cfg = pcfg_path.with_suffix(".json.p10tmp")
    tmp_cfg.write_text(json.dumps(pcfg, ensure_ascii=False, indent=2), encoding="utf-8")
    os.replace(str(tmp_cfg), str(pcfg_path))
    result["priority_front_urls_count"] = len(front_urls)
    result["priority_front_urls"] = front_urls

    Path(args.out_json).write_text(json.dumps(result, ensure_ascii=False, indent=2), encoding="utf-8")
    print("P10_REGISTER_OK", json.dumps({
        "revived_count": len(result["revived_sources"]),
        "priority_reg": prio_out,
        "excel_status_counts": result["excel_initial_status_counts"],
        "priority_front_urls_count": len(front_urls),
        "discovery_count": len(result["discovery_tasks"]),
    }, ensure_ascii=False))
    conn.close()


if __name__ == "__main__":
    main()
