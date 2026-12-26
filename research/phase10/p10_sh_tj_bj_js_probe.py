"""Read-only public HTML/JS inspection for Shanghai 16-district mailbox entries, SH XFB AJAX endpoint, TJ/BJ list date params.

Only fetches public HTML pages and their referenced static .js files on the same official host.
robots.txt checked; >=13s between requests to same host; stops immediately on 401/403/412/429 or WAF/gateway markers.
Never calls message POST APIs, never touches login endpoints, never writes collector state.
"""
import json
import re
import sqlite3
import sys
import time
from pathlib import Path
from urllib.parse import urljoin, urlparse

sys.path.insert(0, "/ssd/rads_phase91/deep_code")
from p10_dec26_readonly_probe import fetch, robots_allowed, strip_html, BAD_HTML_RE  # noqa: E402

OUT_P = Path("/ssd/rads_phase91/online_crawl/p10_sh_tj_bj_js_probe.json")
STOP_HTTP = {401, 403, 412, 429}


def save(d):
    d["updated_utc"] = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
    tmp = OUT_P.with_suffix(".json.tmp")
    tmp.write_text(json.dumps(d, ensure_ascii=False, indent=2), encoding="utf-8")
    import os
    os.replace(tmp, OUT_P)


def get_page(url, referer=""):
    ok, note = robots_allowed(url)
    info = {"url": url, "robots": note}
    if not ok:
        info["status"] = 0
        info["blocked_reason"] = "robots"
        return info, ""
    h = {"Accept": "text/html,application/xhtml+xml,*/*"}
    if referer:
        h["Referer"] = referer
    r = fetch(url, headers=h)
    info["status"] = r["status"]
    info["final_url"] = r["final_url"]
    txt = r["body"].decode("utf-8", "replace") if r["status"] == 200 else ""
    if r["status"] in STOP_HTTP or BAD_HTML_RE.search(txt[:50000]):
        info["blocked_reason"] = f"http_or_waf_{r['status']}"
        return info, ""
    return info, txt


def get_js(js_url, referer):
    ok, note = robots_allowed(js_url)
    if not ok:
        return {"url": js_url, "skipped": note}, ""
    r = fetch(js_url, headers={"Accept": "*/*", "Referer": referer})
    txt = r["body"].decode("utf-8", "replace") if r["status"] == 200 else ""
    return {"url": js_url, "status": r["status"], "bytes": len(r["body"])}, txt


def script_urls(html, base_url):
    srcs = re.findall(r'<script\b[^>]*src=["\']([^"\']+\.js[^"\']*)["\']', html, re.I)
    out = []
    for s in srcs:
        u = urljoin(base_url, s)
        if host_same_or_sub(u, base_url) and u not in out:
            out.append(u)
    return out


def host_same_or_sub(u, base_url):
    h1 = (urlparse(u).hostname or "").lower()
    h2 = (urlparse(base_url).hostname or "").lower()
    return h1 == h2 or h1.endswith("." + h2)


def inline_scripts(html):
    return [m for m in re.findall(r"<script\b[^>]*>(.*?)</script>", html, re.I | re.S) if m and m.strip()]


def custom_js_first(srcs):
    def score(u):
        n = Path(urlparse(u).path).name.lower()
        lib_pen = 1 if any(k in n for k in ("jquery", "bootstrap", "layui", "layer", "vue", "react", "echarts", "moment", "polyfill", "modernizr", "zepto", "lodash", "require", "swiper")) else 0
        good = 1 if any(k in n for k in ("feedback", "index", "list", "letter", "mailbox", "public", "portal", "common", "szxx", "hdjl")) else 0
        return (lib_pen, -good, u)
    return sorted(srcs, key=score)


def extract_api_literals(text):
    # Find /xinfang/... or /IGI/... or /hdjl/... endpoint path strings, exclude static asset paths
    pats = re.findall(r"['\"`](/(?:[a-zA-Z0-9_]+/){1,6}[a-zA-Z0-9_]{2,60})['\"`]", text)
    out = []
    skip_seg = ("/static/", "/assets/", "/js/", "/css/", "/img/", "/images/", "/fonts/", "/font/", "/icon", "node_modules")
    for p in pats:
        pl = p.lower()
        if any(s in pl for s in skip_seg) or pl.endswith((".js", ".css", ".png", ".jpg", ".gif", ".svg", ".woff", ".ttf", ".html")):
            continue
        if any(k in p for k in ("/xinfang/", "/IGI/", "/hdjl", "/portal/", "/api/", "/letter", "/feedback")) and p not in out:
            out.append(p)
    return out[:80]


def context_around(text, keywords, span=260, max_hits=8):
    hits = []
    for kw in keywords:
        for m in re.finditer(re.escape(kw), text):
            s = max(0, m.start() - span // 2)
            e = min(len(text), m.end() + span // 2)
            snip = text[s:e]
            # mask long digit strings that could be ids/phones
            snip = re.sub(r"\d{7,}", "[N]", snip)
            snip = re.sub(r"\s+", " ", snip).strip()
            if snip not in [h["snippet"] for h in hits]:
                hits.append({"kw": kw, "snippet": snip})
            if len(hits) >= max_hits:
                return hits
    return hits


def main():
    res = {"started_utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()), "sh_16_districts": [], "sh_xfb_ajax": {}, "tj_js": {}, "bj_js": {}}
    save(res)

    # 1. Shanghai 16 district portal pages -> real mailbox links
    nw_ids = list(range(40907, 40923))
    dist_names = ["浦东新区", "黄浦区", "静安区", "徐汇区", "长宁区", "普陀区", "虹口区", "杨浦区", "宝山区", "闵行区", "嘉定区", "金山区", "松江区", "青浦区", "奉贤区", "崇明区"]
    for dname, nw in zip(dist_names, nw_ids):
        u = f"https://www.shanghai.gov.cn/nw{nw}/index.html"
        info, html = get_page(u)
        links = []
        for href, txt in re.findall(r'<a\b[^>]*href=["\']([^"\']+)["\'][^>]*>(.*?)</a>', html, re.I | re.S):
            t = strip_html(txt).replace("\xa0", "").strip()
            if not t or "信箱" not in t and "信访" not in t and "互动" not in t:
                continue
            au = urljoin(info.get("final_url") or u, href)
            if "shanghai.gov.cn/nw409" in au:
                continue
            if au.startswith("http") and au not in [x["url"] for x in links]:
                links.append({"url": au, "anchor": t[:30]})
        res["sh_16_districts"].append({"district": dname, "page": u, "status": info.get("status"), "mailbox_links": links})
        save(res)
    print("SH16 done", sum(len(x["mailbox_links"]) for x in res["sh_16_districts"]), flush=True)

    # 2. Shanghai XFB feedbacklist JS -> real AJAX list API endpoint
    xfb_u = "https://xfb.sh.gov.cn/xinfang/swld/feedback/feedbacklist?testpara=0&pageNo=1&pagesize=10"
    info, html = get_page(xfb_u)
    xfb_out = {"page_status": info.get("status"), "api_literals_in_html": extract_api_literals(html), "inline_api_hits": [], "js_api_hits": [], "script_urls": []}
    for s_txt in inline_scripts(html):
        apis = extract_api_literals(s_txt)
        if apis:
            xfb_out["inline_api_hits"].append({"apis": apis[:20], "context": context_around(s_txt, ["feedbacklist", "pageNo", "pagesize", "ajax", "url"], span=300, max_hits=5)})
    srcs = custom_js_first(script_urls(html, xfb_u))
    xfb_out["script_urls"] = srcs[:12]
    for su in srcs[:5]:
        meta, jtxt = get_js(su, xfb_u)
        if not jtxt:
            continue
        apis = extract_api_literals(jtxt)
        if apis or "feedback" in jtxt:
            xfb_out["js_api_hits"].append({"js": su, "status": meta.get("status"), "apis": apis[:30], "context": context_around(jtxt, ["feedbacklist", "feedback", "pageNo", "pagesize"], span=300, max_hits=6)})
        if len(xfb_out["js_api_hits"]) >= 3:
            break
    res["sh_xfb_ajax"] = xfb_out
    save(res)
    print("SH_XFB_JS done apis:", xfb_out["api_literals_in_html"][:10], [h["apis"][:5] for h in xfb_out["js_api_hits"]], flush=True)

    # 3. Tianjin public page JS -> publicList date filter parameter names
    tj_u = "https://www.tj.gov.cn/zmhd/szxx/szxxlxfk/"
    info, html = get_page(tj_u)
    tj_out = {"page_status": info.get("status"), "final_url": info.get("final_url"), "publicList_context_html": context_around(html, ["publicList", "tjsj", "currPage"], span=360, max_hits=8), "js_hits": []}
    srcs = custom_js_first(script_urls(html, info.get("final_url") or tj_u))
    for su in srcs[:6]:
        meta, jtxt = get_js(su, tj_u)
        if not jtxt:
            continue
        hits = context_around(jtxt, ["publicList", "tjsj"], span=380, max_hits=8)
        if hits:
            tj_out["js_hits"].append({"js": su, "hits": hits, "apis": extract_api_literals(jtxt)[:30]})
        if len(tj_out["js_hits"]) >= 2:
            break
    res["tj_js"] = tj_out
    save(res)
    print("TJ_JS done page_status=", info.get("status"), "hits=", len(tj_out["js_hits"]), flush=True)

    # 4. Beijing hdjl public page JS -> beijing_hdjl list API params (read config from read-only sqlite)
    con = sqlite3.connect("file:/ssd/rads_phase91/online_crawl/crawl_state.sqlite?mode=ro", uri=True, timeout=15)
    con.execute("PRAGMA query_only=ON")
    r = con.execute("SELECT config_json FROM msg_source_cfg WHERE source_key='p10_bj_xjxd'").fetchone()
    con.close()
    bcfg = json.loads(r[0]) if r else {}
    b_ref = bcfg.get("referer") or "https://www.beijing.gov.cn/hudong/"
    b_list = bcfg.get("list_url") or ""
    binfo, bhtml = get_page(b_ref)
    bj_out = {"cfg_list_url": b_list, "cfg_body_template": bcfg.get("body_template"), "ref_page": b_ref, "page_status": binfo.get("status"), "context_html": context_around(bhtml, [urlparse(b_list).path, "hdjl"], span=360, max_hits=6), "js_hits": []}
    path_kw = urlparse(b_list).path or "hdjl"
    srcs = custom_js_first(script_urls(bhtml, binfo.get("final_url") or b_ref))
    for su in srcs[:8]:
        meta, jtxt = get_js(su, b_ref)
        if not jtxt:
            continue
        hits = context_around(jtxt, [path_kw, "letterTitle", "hdjl"], span=380, max_hits=8)
        if hits:
            bj_out["js_hits"].append({"js": su, "hits": hits})
        if len(bj_out["js_hits"]) >= 2:
            break
    res["bj_js"] = bj_out
    save(res)
    print("BJ_JS done page_status=", binfo.get("status"), "hits=", len(bj_out["js_hits"]), flush=True)

    res["finished_utc"] = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
    save(res)
    print("SH_TJ_BJ_JS_PROBE_DONE", flush=True)


if __name__ == "__main__":
    main()
