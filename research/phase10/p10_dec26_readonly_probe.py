"""Phase 10 read-only public channel probe (12-26).

Compliance contract:
- robots.txt checked and obeyed per URL; 404 = allowed; 401/403/network error = fail closed (not allowed).
- Minimum 13.0s gap between any two requests to the same host (above the 12.65s anchor floor).
- Standard public web session flow only: GET public page, use server Set-Cookie cookies and page _CSRF token.
  Never forge signatures, never touch login endpoints, never bypass WAF/captcha.
  Any 401/403/412/429, captcha marker, security gateway or login redirect -> STOP immediately for that target.
- Zero writes to shared SQLite or collector state. PII fields never copied (strict field whitelist).
"""
import datetime
import http.cookiejar
import json
import re
import ssl
import time
import urllib.error
import urllib.parse
import urllib.request
import urllib.robotparser
from pathlib import Path

OUT_JSON = Path("/ssd/rads_phase91/online_crawl/p10_dec26_readonly_probe.json")
UA = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36"
HOST_LAST: dict[str, float] = {}
ROBOTS_CACHE: dict[str, object] = {}
REPORT: dict = {"started_utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()), "hdjlpt": [], "shanghai_index": None, "shanghai_xfb": []}

ALLOWED_FIELDS = ("id", "handle_code", "title", "content", "reply", "time", "reply_time", "org_name", "type", "summary", "pub_url", "url")
STOP_HTTP = {401, 403, 412, 429}
BAD_HTML_RE = re.compile(r"AliyunCaptcha|aliyun-captcha|安全认证网关|访问被拒绝|非法请求|滑块验证|人机验证")
LOGIN_URL_RE = re.compile(r"(login|passport|sso\.|cas/|auth\.|ukey|iam\.)", re.I)


def make_ctx() -> ssl.SSLContext:
    ctx = ssl.create_default_context()  # CERT_REQUIRED + check_hostname=True
    try:
        ctx.set_ecdh_curve("prime256v1")
    except Exception:
        pass
    return ctx


CTX = make_ctx()
OPENER_NO_COOKIE = urllib.request.build_opener(urllib.request.HTTPSHandler(context=CTX))


def host_of(url: str) -> str:
    return (urllib.parse.urlparse(url).hostname or "").lower()


def host_wait(url: str) -> None:
    h = host_of(url)
    last = HOST_LAST.get(h, 0.0)
    gap = time.monotonic() - last
    if gap < 13.0:
        time.sleep(13.0 - gap)
    HOST_LAST[h] = time.monotonic()


def fetch(url: str, method: str = "GET", data: bytes | None = None, headers: dict | None = None, cj: http.cookiejar.CookieJar | None = None, timeout: int = 30) -> dict:
    hdrs = {"User-Agent": UA, "Accept-Language": "zh-CN,zh;q=0.9", "Accept": "*/*"}
    if headers:
        hdrs.update(headers)
    if cj is not None:
        opener = urllib.request.build_opener(
            urllib.request.HTTPSHandler(context=CTX),
            urllib.request.HTTPCookieProcessor(cj),
        )
    else:
        opener = OPENER_NO_COOKIE
    req = urllib.request.Request(url, data=data, headers=hdrs, method=method)
    host_wait(url)
    t0 = time.time()
    try:
        with opener.open(req, timeout=timeout) as r:
            b = r.read(3 * 1024 * 1024)
            return {"status": int(r.status), "final_url": r.geturl(), "headers": dict(r.headers.items()), "body": b, "elapsed": round(time.time() - t0, 2)}
    except urllib.error.HTTPError as e:
        try:
            b = e.read(512 * 1024)
        except Exception:
            b = b""
        return {"status": int(e.code), "final_url": getattr(e, "url", url), "headers": dict(e.headers.items()) if e.headers else {}, "body": b, "error": f"HTTPError {e.code}", "elapsed": round(time.time() - t0, 2)}
    except Exception as e:
        return {"status": 0, "final_url": url, "headers": {}, "body": b"", "error": f"{type(e).__name__}: {str(e)[:160]}", "elapsed": round(time.time() - t0, 2)}


def robots_allowed(url: str) -> tuple[bool, str]:
    u = urllib.parse.urlparse(url)
    base = f"{u.scheme}://{u.netloc}"
    h = (u.hostname or "").lower()
    if h not in ROBOTS_CACHE:
        rp_url = base + "/robots.txt"
        res = fetch(rp_url)
        st = res["status"]
        entry = {"status": st}
        if st == 200:
            rp = urllib.robotparser.RobotFileParser()
            txt = res["body"].decode("utf-8", "replace")
            rp.parse(txt.splitlines())
            entry["rp"] = rp
            entry["text"] = txt[:4000]
        ROBOTS_CACHE[h] = entry
    entry = ROBOTS_CACHE[h]
    st = entry["status"]
    if st == 404:
        return True, "robots_404_allowed"
    if st == 200 and entry.get("rp") is not None:
        ok = bool(entry["rp"].can_fetch(UA, url))
        return ok, f"robots_200_can_fetch={ok}"
    return False, f"robots_status_{st}_fail_closed"


def strip_html(s) -> str:
    t = re.sub(r"<[^>]+>", " ", str(s or ""))
    return re.sub(r"\s+", " ", t).strip()


def mask_digits(s: str) -> str:
    return re.sub(r"\d{5,}", "[NUM]", s or "")[:50]


def epoch_bj_date(v) -> str:
    try:
        if v is None or v == "":
            return ""
        fv = float(v)
        if fv > 1e11:
            fv = fv / 1000.0
        if fv < 1e9:
            return ""
        dt = datetime.datetime.fromtimestamp(fv, tz=datetime.timezone(datetime.timedelta(hours=8)))
        return dt.strftime("%Y-%m-%d")
    except Exception:
        s = str(v or "")[:10]
        return s if re.match(r"^\d{4}-\d{2}-\d{2}$", s) else ""


def probe_hdjlpt_full(name: str, warm_url: str) -> dict:
    out = {"name": name, "warm_url": warm_url}
    ok_r, note_r = robots_allowed(warm_url)
    out["robots"] = note_r
    if not ok_r:
        out["verdict"] = "SKIP_ROBOTS_DISALLOW_OR_UNVERIFIED"
        return out
    cj = http.cookiejar.CookieJar()
    w = fetch(warm_url, headers={"Accept": "text/html,application/xhtml+xml,*/*"}, cj=cj)
    out["warm_status"] = w["status"]
    out["warm_final_url"] = w["final_url"]
    html = w["body"].decode("utf-8", "replace")
    if w["status"] in STOP_HTTP or w["status"] != 200:
        out["verdict"] = f"STOP_HTTP_{w['status']}"
        return out
    if LOGIN_URL_RE.search(w["final_url"]) and host_of(w["final_url"]) != host_of(warm_url):
        out["verdict"] = "STOP_LOGIN_REDIRECT"
        return out
    if BAD_HTML_RE.search(html[:60000]):
        out["verdict"] = "STOP_WAF_OR_CAPTCHA_MARKER"
        return out
    mt = re.search(r"_CSRF\s*=\s*['\"]([^'\"]+)['\"]", html)
    token = mt.group(1) if mt else ""
    ms = re.search(r"site_?id['\"\s:=]+['\"]?(\d{4,10})", html, re.I)
    site_id = ms.group(1) if ms else ""
    if not site_id:
        scripts = re.findall(r'<script[^>]+src=["\']([^"\']*published[^"\']*\.js[^"\']*)["\']', html, re.I)[:2]
        for sc in scripts:
            su = urllib.parse.urljoin(warm_url, sc)
            if host_of(su) != host_of(warm_url):
                continue
            ok_s, _ = robots_allowed(su)
            if not ok_s:
                continue
            sr = fetch(su, cj=cj)
            sj = sr["body"].decode("utf-8", "replace")
            m2 = re.search(r"site_?id['\"\s:=]+['\"]?(\d{4,10})", sj, re.I)
            if m2:
                site_id = m2.group(1)
                break
    out["csrf_found"] = bool(token)
    out["site_id"] = site_id
    if not token or not site_id:
        out["verdict"] = "INCOMPLETE_PUBLIC_PARAMS"
        return out

    u = urllib.parse.urlparse(warm_url)
    pub_url = f"{u.scheme}://{u.netloc}/hdjlpt/letter/pubList"
    ok_p, note_p = robots_allowed(pub_url)
    out["pub_robots"] = note_p
    if not ok_p:
        out["verdict"] = "SKIP_PUB_ROBOTS"
        return out
    form = urllib.parse.urlencode({
        "offset": "0",
        "limit": "10",
        "site_id": site_id,
        "time_from": "1767196800",
        "time_to": "1798732799",
    }).encode("utf-8")
    hdrs = {
        "X-CSRF-TOKEN": token,
        "X-Requested-With": "XMLHttpRequest",
        "Referer": warm_url,
        "Accept": "application/json, text/javascript, */*; q=0.01",
        "Content-Type": "application/x-www-form-urlencoded; charset=UTF-8",
    }
    p = fetch(pub_url, method="POST", data=form, headers=hdrs, cj=cj)
    out["post_status"] = p["status"]
    if p["status"] in STOP_HTTP or p["status"] != 200:
        out["verdict"] = f"STOP_POST_HTTP_{p['status']}"
        return out
    txt = p["body"].decode("utf-8", "replace")
    if BAD_HTML_RE.search(txt[:30000]):
        out["verdict"] = "STOP_POST_WAF_MARKER"
        return out
    try:
        j = json.loads(txt)
    except Exception:
        out["verdict"] = "NON_JSON_POST_RESPONSE"
        out["body_head"] = mask_digits(strip_html(txt[:120]))
        return out
    out["errcode"] = j.get("errcode")
    d = j.get("data") if isinstance(j.get("data"), dict) else {}
    rows = d.get("list") or []
    clean_rows = [{k: r.get(k) for k in ALLOWED_FIELDS} for r in rows if isinstance(r, dict)]
    ds = [epoch_bj_date(r.get("time")) for r in clean_rows]
    ds = [x for x in ds if x]
    out.update({
        "total": d.get("total"),
        "items_returned": len(clean_rows),
        "with_body": sum(1 for r in clean_rows if strip_html(r.get("content"))),
        "with_reply": sum(1 for r in clean_rows if strip_html(r.get("reply"))),
        "with_pub_url": sum(1 for r in clean_rows if r.get("pub_url") or r.get("url")),
        "min_date": min(ds) if ds else "",
        "max_date": max(ds) if ds else "",
        "sample_titles_masked": [mask_digits(strip_html(r.get("title"))) for r in clean_rows[:3]],
    })
    out["verdict"] = "PUBLIC_JSON_OK_INLINE_BODY" if (out["with_body"] > 0 and out["errcode"] == 0) else "JSON_BUT_CHECK_FIELDS"
    return out


def probe_shanghai_index() -> dict:
    url = "https://www.shanghai.gov.cn/nw40906/index.html"
    out = {"url": url}
    ok, note = robots_allowed(url)
    out["robots"] = note
    if not ok:
        out["verdict"] = "SKIP_ROBOTS"
        return out
    r = fetch(url, headers={"Accept": "text/html,*/*"})
    out["status"] = r["status"]
    if r["status"] != 200:
        out["verdict"] = f"HTTP_{r['status']}"
        return out
    html = r["body"].decode("utf-8", "replace")
    links = re.findall(r'<a\b[^>]*href=["\']([^"\']+)["\'][^>]*>(.*?)</a>', html, re.I | re.S)
    districts = ["浦东新区", "黄浦区", "静安区", "徐汇区", "长宁区", "普陀区", "虹口区", "杨浦区", "宝山区", "闵行区", "嘉定区", "金山区", "松江区", "青浦区", "奉贤区", "崇明区"]
    found = []
    for href, txt in links:
        t = strip_html(txt)
        for d in districts:
            if d in t or d in strip_html(href):
                au = urllib.parse.urljoin(url, href)
                if au.startswith("http"):
                    found.append({"district": d, "anchor": t[:30], "url": au})
    # dedupe by (district, url)
    seen = set()
    uniq = []
    for x in found:
        k = (x["district"], x["url"])
        if k not in seen:
            seen.add(k)
            uniq.append(x)
    out["district_mailbox_links"] = uniq[:80]
    out["verdict"] = "OK" if uniq else "NO_LINKS_PARSED"
    return out


def probe_shanghai_xfb(label: str, url: str, probe_detail: bool = True) -> dict:
    out = {"label": label, "url": url}
    ok, note = robots_allowed(url)
    out["robots"] = note
    if not ok:
        out["verdict"] = "SKIP_ROBOTS"
        return out
    r = fetch(url, headers={"Accept": "text/html,application/xhtml+xml,*/*"})
    out["status"] = r["status"]
    out["final_url"] = r["final_url"]
    html = r["body"].decode("utf-8", "replace")
    if r["status"] in STOP_HTTP or r["status"] != 200:
        out["verdict"] = f"STOP_HTTP_{r['status']}"
        return out
    low = html.lower()
    out["has_password_form"] = bool(re.search(r'type=["\']password["\']', html, re.I))
    out["has_gateway_marker"] = bool(BAD_HTML_RE.search(html[:50000])) or "安全认证网关" in html
    mt = re.search(r"<title>(.*?)</title>", html, re.I | re.S)
    out["title"] = strip_html(mt.group(1)) if mt else ""
    if out["has_password_form"] or out["has_gateway_marker"] or "登录后才能" in html:
        out["verdict"] = "LOGIN_OR_GATEWAY_REQUIRED_NO_BYPASS"
        return out
    dates = re.findall(r"20\d{2}-\d{2}-\d{2}", html)
    out["date_count"] = len(dates)
    out["dates_in_2026"] = sum(1 for d in dates if d.startswith("2026-"))
    out["min_date"] = min(dates) if dates else ""
    out["max_date"] = max(dates) if dates else ""
    out["labels_present"] = {k: (k in html) for k in ("来信标题", "回复单位", "发布日期", "办理公开", "答复内容", "回复内容", "查询码")}
    links = re.findall(r'<a\b[^>]*href=["\']([^"\']+)["\'][^>]*>(.*?)</a>', html, re.I | re.S)
    cand_details = []
    for href, txt in links:
        if any(p in href for p in ("/feedback/", "/detail", "/info", "/view", "id=")) and not any(x in href for x in ("javascript:", "#", "feedbacklist", "index")):
            au = urllib.parse.urljoin(r["final_url"], href)
            if host_of(au) == "xfb.sh.gov.cn":
                cand_details.append((au, mask_digits(strip_html(txt))))
    seen = set()
    det = []
    for u, t in cand_details:
        if u not in seen:
            seen.add(u)
            det.append({"url": u, "text": t})
    out["detail_link_count"] = len(det)
    out["detail_samples"] = det[:5]
    if det and probe_detail:
        du = det[0]["url"]
        ok_d, note_d = robots_allowed(du)
        dinfo = {"url": du, "robots": note_d}
        if ok_d and not any(x in du for x in ("/letter/", "/mailbox")):
            dr = fetch(du, headers={"Accept": "text/html,*/*", "Referer": r["final_url"]})
            dh = dr["body"].decode("utf-8", "replace")
            dinfo["status"] = dr["status"]
            dinfo["final_url"] = dr["final_url"]
            dinfo["html_len"] = len(dh)
            dinfo["is_login_or_gateway"] = bool(re.search(r'type=["\']password["\']', dh, re.I) or BAD_HTML_RE.search(dh[:50000]) or "登录后才能" in dh or "一网通办账户" in dh)
            dinfo["labels_present"] = {k: (k in dh) for k in ("来信标题", "回复内容", "答复内容", "回复单位", "处理情况", "答复意见", "咨询内容", "信件内容", "内容")}
            dinfo["text_len_stripped"] = len(strip_html(dh))
            dinfo["verdict"] = "PUBLIC_DETAIL_OK" if (dr["status"] == 200 and not dinfo["is_login_or_gateway"] and len(dh) > 8000) else "DETAIL_NOT_PUBLIC_OR_THIN"
        else:
            dinfo["verdict"] = "SKIP_DETAIL_ROBOTS_OR_WRITE_ENDPOINT"
        out["detail_probe"] = dinfo
    out["verdict"] = "LIST_PUBLIC_HTML_OK" if (out["date_count"] > 0 or out["detail_link_count"] > 0) else "HTML_200_STRUCTURE_UNCLEAR"
    return out


def save() -> None:
    OUT_JSON.parent.mkdir(parents=True, exist_ok=True)
    tmp = OUT_JSON.with_suffix(".json.tmp")
    REPORT["updated_utc"] = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
    tmp.write_text(json.dumps(REPORT, ensure_ascii=False, indent=2), encoding="utf-8")
    import os
    os.replace(tmp, OUT_JSON)


def main() -> None:
    sh = probe_shanghai_index()
    REPORT["shanghai_index"] = sh
    save()
    print("SH_INDEX", json.dumps({k: sh.get(k) for k in ("verdict", "status")}, ensure_ascii=False), "links=", len(sh.get("district_mailbox_links") or []), flush=True)

    for label, url in (
        ("市委领导信箱办理公开选登", "https://xfb.sh.gov.cn/xinfang/swld/feedback/feedbacklist?testpara=0&pageNo=1&pagesize=10"),
        ("区信访公开反馈列表", "https://xfb.sh.gov.cn/xinfang/yjzj/feedback/feedbacklist?pageNo=1&pagesize=10&testpara=0"),
    ):
        r = probe_shanghai_xfb(label, url)
        REPORT["shanghai_xfb"].append(r)
        save()
        print("SH_XFB", label, r.get("verdict"), "dates2026=", r.get("dates_in_2026"), "details=", r.get("detail_link_count"), flush=True)

    targets = [
        ("广东省政府", "https://www.gd.gov.cn/hdjlpt/published?via=pc"),
        ("佛山市", "https://www.foshan.gov.cn/hdjlpt/published?via=pc"),
        ("佛山顺德区", "https://www.shunde.gov.cn/hdjlpt/published?via=pc"),
        ("佛山南海区", "https://www.nanhai.gov.cn/hdjlpt/published?via=pc"),
    ]
    for name, u in targets:
        try:
            r = probe_hdjlpt_full(name, u)
        except Exception as e:
            r = {"name": name, "warm_url": u, "verdict": "EXCEPTION", "error": f"{type(e).__name__}: {str(e)[:160]}"}
        REPORT["hdjlpt"].append(r)
        save()
        print("HDJLPT", name, r.get("verdict"), "site_id=", r.get("site_id"), "total=", r.get("total"), "body=", r.get("with_body"), "reply=", r.get("with_reply"), "max_d=", r.get("max_date"), flush=True)

    REPORT["finished_utc"] = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
    save()
    print("PROBE_DONE", flush=True)


if __name__ == "__main__":
    main()
