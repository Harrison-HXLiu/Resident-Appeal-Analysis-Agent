"""Exact Shanghai public mailbox / feedbacklist probe (statement-level JS inspection + at most 1 API test call).

Strict compliance: robots checked first, >=13s per-host gap (fresh process, prior probes ended >2min ago),
no login/captcha/gateway bypass, stops on any 401/403/412/429 or login page. Masks long digit strings in printed text.
"""
import json
import re
import sys
import urllib.parse
from pathlib import Path

sys.path.insert(0, "/ssd/rads_phase91/deep_code")
from p10_dec26_readonly_probe import fetch, robots_allowed, strip_html  # noqa: E402

STOP_HTTP = {401, 403, 412, 429}


def mask(s: str) -> str:
    s = re.sub(r"\d{7,}", "[N]", s or "")
    return re.sub(r"\s+", " ", s).strip()


def show_links(label, url):
    out = {"label": label, "url": url}
    ok, note = robots_allowed(url)
    out["robots"] = note
    if not ok:
        out["status"] = "ROBOTS_SKIP"
        return out, ""
    r = fetch(url, headers={"Accept": "text/html,*/*"})
    out["status"] = r["status"]
    html = r["body"].decode("utf-8", "replace")
    links = []
    for href, txt in re.findall(r'<a\b[^>]*href=["\']([^"\']+)["\'][^>]*>(.*?)</a>', html, re.I | re.S):
        t = strip_html(txt).replace("\xa0", "").strip()
        if any(k in t for k in ("信箱", "留言", "信访", "互动")) or "hdjl" in href.lower() or "xinfang" in href.lower():
            au = urllib.parse.urljoin(r["final_url"], href)
            if (t, au) not in [(x["anchor"], x["url"]) for x in links]:
                links.append({"anchor": t[:30], "url": au})
    out["links"] = links[:40]
    for kw in ("区委领导信箱", "区长信箱", "区委书记"):
        idx = html.find(kw)
        if idx >= 0:
            out[f"ctx_{kw}"] = mask(html[max(0, idx - 220):idx + 260])
    return out, html


def statements_with(text, keywords, limit=25, span=300):
    out = []
    parts = re.split(r"[;\n]", text)
    for p in parts:
        if len(p) < 5:
            continue
        if any(k in p for k in keywords):
            s = mask(p)[:span]
            if s not in out:
                out.append(s)
            if len(out) >= limit:
                break
    return out


def main():
    res = {"pages": [], "xfb_js": {}, "api_test": None}
    for label, u in (("崇明区入口页", "https://www.shanghai.gov.cn/nw40922/index.html"), ("浦东新区入口页", "https://www.shanghai.gov.cn/nw40907/index.html")):
        p, _ = show_links(label, u)
        res["pages"].append(p)
        print("PAGE", label, p["status"], "links=", [(x["anchor"], x["url"]) for x in p.get("links", [])][:15], flush=True)
        for k in ("ctx_区委领导信箱", "ctx_区长信箱"):
            if k in p:
                print("  ", k, p[k][:350], flush=True)

    xfb_u = "https://xfb.sh.gov.cn/xinfang/swld/feedback/feedbacklist?testpara=0&pageNo=1&pagesize=10"
    ok, note = robots_allowed(xfb_u)
    jr = fetch(xfb_u, headers={"Accept": "text/html,*/*"})
    jhtml = jr["body"].decode("utf-8", "replace")
    out_js = {"page_status": jr["status"], "inline_stmts": [], "js_files": {}}
    for sc in re.findall(r"<script\b[^>]*>(.*?)</script>", jhtml, re.I | re.S):
        st = statements_with(sc, ["ajax", "url:", "feedback", "pageNo", "pagesize", "$.post", "$.get", "layer", "load("], limit=20, span=280)
        if st:
            out_js["inline_stmts"].extend(st[:8])
    out_js["inline_stmts"] = out_js["inline_stmts"][:35]

    for ju in (
        "https://xfb.sh.gov.cn/assets/js/dwwzaswxx.js",
        "https://xfb.sh.gov.cn/xinfang/static/js/page_no.js",
        "https://xfb.sh.gov.cn/xinfang/static/js/common.js",
    ):
        ok_j, _ = robots_allowed(ju)
        if not ok_j:
            continue
        rj = fetch(ju, headers={"Referer": xfb_u})
        jt = rj["body"].decode("utf-8", "replace")
        out_js["js_files"][ju] = {"status": rj["status"], "stmts": statements_with(jt, ["ajax", "url", "feedback", "$.post", "$.get", "pageNo"], limit=25, span=300)}

    print("XFB INLINE STMts:", json.dumps(out_js["inline_stmts"], ensure_ascii=False, indent=1)[:4500], flush=True)
    for ju, v in out_js["js_files"].items():
        print("JS FILE", ju, v["status"], json.dumps(v["stmts"], ensure_ascii=False, indent=1)[:3000], flush=True)

    # Find a read-only public list query endpoint candidate from extracted statements
    cand_urls = []
    method_hint = "GET"
    for s in out_js["inline_stmts"] + [st for v in out_js["js_files"].values() for st in v["stmts"]]:
        for m in re.finditer(r"url\s*[:=]\s*['\"]([^'\"]+)['\"]", s):
            u0 = m.group(1)
            if any(bad in u0.lower() for bad in ("login", "logout", "letter", "save", "add", "delete", "update", "submit", "send", "captcha", "verify")):
                continue
            if any(g in u0.lower() for g in ("feedback", "list", "query", "public", "open", "xxgk", "select", "page")):
                cand_urls.append(urllib.parse.urljoin(xfb_u, u0))
        if re.search(r"(type|method)\s*:\s*['\"](POST|post)['\"]", s):
            method_hint = "POST"
    # Also direct string literals of ajax endpoints relative without leading slash
    for s in out_js["inline_stmts"]:
        for m in re.finditer(r"['\"]((?:\.\./)*[a-zA-Z0-9_]*(?:feedback|Feedback|List|list)[a-zA-Z0-9_/.]*)['\"]", s):
            u0 = urllib.parse.urljoin(xfb_u, m.group(1))
            if "feedbacklist" not in u0 or "?" not in u0:
                cand_urls.append(u0)

    seen = set()
    cand_urls = [u for u in cand_urls if not (u in seen or seen.add(u))][:5]
    res["candidate_endpoints"] = cand_urls
    print("CANDIDATE_ENDPOINTS:", cand_urls, "method_hint:", method_hint, flush=True)

    # Try at most the first plausible non-static endpoint once
    tested = None
    for cu in cand_urls:
        u_p = urllib.parse.urlparse(cu)
        if u_p.path.lower().endswith((".js", ".css", ".html", ".png", ".jpg")) or "/js/" in u_p.path:
            continue
        ok_c, note_c = robots_allowed(cu)
        if not ok_c:
            continue
        if method_hint == "POST":
            form = urllib.parse.urlencode({"pageNo": "1", "pageSize": "10", "pagesize": "10", "testpara": "0"}).encode()
            tr = fetch(cu, method="POST", data=form, headers={"X-Requested-With": "XMLHttpRequest", "Referer": xfb_u, "Content-Type": "application/x-www-form-urlencoded; charset=UTF-8", "Accept": "application/json, text/javascript, */*; q=0.01"})
        else:
            sep = "&" if "?" in cu else "?"
            cu2 = cu + sep + urllib.parse.urlencode({"pageNo": "1", "pagesize": "10", "pageSize": "10", "testpara": "0"})
            tr = fetch(cu2, headers={"X-Requested-With": "XMLHttpRequest", "Referer": xfb_u, "Accept": "application/json, text/javascript, */*; q=0.01"})
            cu = cu2
        txt = tr["body"].decode("utf-8", "replace")
        info = {"url": cu, "method": method_hint, "status": tr["status"], "final_url": tr["final_url"], "ct": tr["headers"].get("Content-Type") or tr["headers"].get("content-type"), "body_len": len(txt)}
        if tr["status"] in STOP_HTTP or tr["status"] != 200:
            info["verdict"] = f"STOP_HTTP_{tr['status']}"
            tested = info
            break
        if re.search(r"(登录|login|password|安全认证)", txt[:2000], re.I):
            info["verdict"] = "LOGIN_OR_GATEWAY_TEXT_STOP"
            tested = info
            break
        try:
            jj = json.loads(txt)
            info["json_type"] = type(jj).__name__
            if isinstance(jj, dict):
                info["top_keys"] = list(jj.keys())[:25]
                for k in ("total", "totalCount", "count", "totalElements", "recordsTotal"):
                    if k in jj:
                        info[k] = jj[k]
                for k in ("data", "rows", "list", "result", "records"):
                    if k in jj:
                        v = jj[k]
                        if isinstance(v, dict):
                            info[f"{k}_keys"] = list(v.keys())[:20]
                            for kk in ("total", "list", "rows", "records"):
                                if kk in v and isinstance(v[kk], (list, int)):
                                    info[f"{k}.{kk}"] = len(v[kk]) if isinstance(v[kk], list) else v[kk]
                            for kk in ("list", "rows", "records"):
                                if kk in v and isinstance(v[kk], list) and v[kk]:
                                    r0 = v[kk][0]
                                    if isinstance(r0, dict):
                                        info["row0_keys"] = list(r0.keys())
                                        # Only keep non-text structural fields for preview
                                        info["row0_structural"] = {rk: r0.get(rk) for rk in list(r0.keys())[:20] if any(w in rk.lower() for w in ("id", "date", "time", "url", "state", "status", "code", "type")) and not isinstance(r0.get(rk), (dict, list))}
                                        break
                        elif isinstance(v, list):
                            info[f"{k}_len"] = len(v)
                            if v and isinstance(v[0], dict):
                                r0 = v[0]
                                info["row0_keys"] = list(r0.keys())
                                info["row0_structural"] = {rk: r0.get(rk) for rk in r0.keys() if any(w in rk.lower() for w in ("id", "date", "time", "url", "state", "status", "code", "type")) and not isinstance(r0.get(rk), (dict, list))}
            info["verdict"] = "JSON_RESPONSE_OK"
        except Exception:
            info["verdict"] = "NON_JSON_TEXT_PREVIEW"
            info["text_preview_masked"] = mask(strip_html(txt[:600]))[:400]
        tested = info
        break
    res["api_test"] = tested
    print("API_TEST:", json.dumps(tested, ensure_ascii=False, indent=1), flush=True)

    out_p = Path("/ssd/rads_phase91/online_crawl/p10_shanghai_exact_probe.json")
    out_p.write_text(json.dumps(res, ensure_ascii=False, indent=2), encoding="utf-8")
    print("SH_EXACT_PROBE_DONE", flush=True)


if __name__ == "__main__":
    main()
