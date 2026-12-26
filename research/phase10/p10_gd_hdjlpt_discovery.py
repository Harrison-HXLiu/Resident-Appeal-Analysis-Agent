"""Guangdong city hdjlpt public channel discovery by following REAL links on official portals (no path guessing).

For each of the remaining Guangdong prefecture-level city official portals:
1. GET official homepage (robots checked, 13s per-host gap, zero login/captcha bypass).
2. Read real <a> navigation links: direct hdjlpt links, or links titled 政民互动 / 互动交流 (<=14 chars anchor).
3. Follow at most 2 hops (homepage -> interaction hub page -> hdjlpt published page link actually present in HTML).
4. When a real hdjlpt published URL is found on the official site, run probe_hdjlpt_full (standard session flow).
5. Also record non-hdjlpt public mailbox/letter list candidate links seen on official nav for subsequent standard adapters.
Writes incremental JSON after every city; ZERO writes to collector SQLite.
"""
import json
import re
import sys
import time
from pathlib import Path
from urllib.parse import urljoin, urlparse

sys.path.insert(0, "/ssd/rads_phase91/deep_code")
from p10_dec26_readonly_probe import fetch, robots_allowed, probe_hdjlpt_full, strip_html, mask_digits  # noqa: E402

OUT_P = Path("/ssd/rads_phase91/online_crawl/p10_gd_hdjlpt_discovery.json")

CITIES = [
    ("广州市", "440100", "https://www.gz.gov.cn/"),
    ("珠海市", "440400", "https://www.zhuhai.gov.cn/"),
    ("汕头市", "440500", "https://www.shantou.gov.cn/"),
    ("韶关市", "440200", "https://www.sg.gov.cn/"),
    ("河源市", "441600", "https://www.heyuan.gov.cn/"),
    ("梅州市", "441400", "https://www.meizhou.gov.cn/"),
    ("惠州市", "441300", "https://www.huizhou.gov.cn/"),
    ("汕尾市", "441500", "https://www.shanwei.gov.cn/"),
    ("东莞市", "441900", "https://www.dg.gov.cn/"),
    ("中山市", "442000", "https://www.zs.gov.cn/"),
    ("江门市", "440700", "https://www.jiangmen.gov.cn/"),
    ("阳江市", "441700", "https://www.yangjiang.gov.cn/"),
    ("湛江市", "440800", "https://www.zhanjiang.gov.cn/"),
    ("茂名市", "440900", "http://www.maoming.gov.cn/"),
    ("肇庆市", "441200", "https://www.zhaoqing.gov.cn/"),
    ("清远市", "441800", "https://www.qingyuan.gov.cn/"),
    ("潮州市", "445100", "https://www.chaozhou.gov.cn/"),
    ("揭阳市", "445200", "http://www.jieyang.gov.cn/"),
    ("云浮市", "445300", "https://www.yunfu.gov.cn/"),
]

HUB_ANCHOR_RE = re.compile(r"^(政民互动|互动交流|互动栏目|网上互动|政民互动平台|互动交流栏目)$")
MAIL_ANCHOR_RE = re.compile(r"(领导信箱|政府信箱|市长信箱|书记信箱|网上信访|信件选登|留言选登|来信选登|办理公开)")


def save(rep: dict) -> None:
    rep["updated_utc"] = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
    tmp = OUT_P.with_suffix(".json.tmp")
    tmp.write_text(json.dumps(rep, ensure_ascii=False, indent=2), encoding="utf-8")
    import os
    os.replace(tmp, OUT_P)


def extract_links(html: str, base_url: str):
    out = []
    for href, txt in re.findall(r'<a\b[^>]*href=["\']([^"\']+)["\'][^>]*>(.*?)</a>', html, re.I | re.S):
        t = strip_html(txt).replace("\xa0", "").strip()
        href = href.strip()
        if not href or href.startswith(("javascript:", "#", "mailto:")):
            continue
        au = urljoin(base_url, href)
        if not au.startswith("http"):
            continue
        out.append((au, t))
    return out


def find_hdjlpt_published_links(html: str, base_url: str) -> list[str]:
    res = []
    for au, _ in extract_links(html, base_url):
        low = au.lower()
        if "/hdjlpt/published" in low:
            # strip tracking query params except via=pc which is standard public param
            u = urlparse(au)
            clean_u = f"{u.scheme}://{u.netloc}{u.path}" + ("?via=pc" if "via=" in u.query else "")
            if clean_u not in res:
                res.append(clean_u)
    return res


def probe_city(cname: str, cid: str, home_url: str) -> dict:
    rec = {"city_name": cname, "city_id": cid, "home_url": home_url, "hub_pages_visited": [], "hdjlpt_published_urls": [], "other_public_mail_links": [], "probe_results": []}
    ok_r, note_r = robots_allowed(home_url)
    rec["home_robots"] = note_r
    if not ok_r:
        rec["verdict"] = "SKIP_HOME_ROBOTS"
        return rec
    h = fetch(home_url, headers={"Accept": "text/html,*/*"})
    rec["home_status"] = h["status"]
    rec["home_final_url"] = h["final_url"]
    if h["status"] != 200:
        # Try https <-> http switch once on homepage root only if connection failed (status 0)
        if h["status"] == 0:
            alt = ("https://" if home_url.startswith("http://") else "http://") + home_url.split("://", 1)[1]
            ok_a, note_a = robots_allowed(alt)
            rec["alt_home_robots"] = note_a
            if ok_a:
                h2 = fetch(alt, headers={"Accept": "text/html,*/*"})
                rec["home_status"] = h2["status"]
                rec["home_final_url"] = h2["final_url"]
                if h2["status"] == 200:
                    h = h2
        if h["status"] != 200:
            rec["verdict"] = f"HOME_HTTP_{h['status']}"
            return rec

    html = h["body"].decode("utf-8", "replace")
    final_home = h["final_url"]
    direct_pub = find_hdjlpt_published_links(html, final_home)

    hubs = []
    mail_links = []
    for au, t in extract_links(html, final_home):
        t_short = t[:16]
        if "/hdjlpt" in au.lower():
            continue
        if MAIL_ANCHOR_RE.search(t_short):
            if au not in [x["url"] for x in mail_links] and len(mail_links) < 12 and "gov.cn" in urlparse(au).netloc:
                mail_links.append({"url": au, "anchor": t_short})
        if HUB_ANCHOR_RE.match(t_short) or (len(t_short) <= 12 and re.search(r"(政民互动|互动交流)", t_short) and any(k in au.lower() for k in ("hdjl", "hdjlpt", "zmhd", "interaction", "myjj", "index"))):
            if au not in hubs and "gov.cn" in urlparse(au).netloc:
                hubs.append(au)
    rec["other_public_mail_links"] = mail_links

    pub_candidates = list(direct_pub)
    visited_hubs = []
    for hu in hubs[:3]:
        ok_h, _ = robots_allowed(hu)
        if not ok_h:
            continue
        hr = fetch(hu, headers={"Accept": "text/html,*/*"})
        visited_hubs.append({"url": hu, "status": hr["status"]})
        if hr["status"] != 200:
            continue
        hhtml = hr["body"].decode("utf-8", "replace")
        for p_u in find_hdjlpt_published_links(hhtml, hr["final_url"]):
            if p_u not in pub_candidates:
                pub_candidates.append(p_u)
        # Also grab mailbox public-list links on hub page (one hop deeper anchor discovery for later html/json mapped onboarding)
        for au2, t2 in extract_links(hhtml, hr["final_url"]):
            t2s = t2[:16]
            if MAIL_ANCHOR_RE.search(t2s) and au2 not in [x["url"] for x in rec["other_public_mail_links"]] and len(rec["other_public_mail_links"]) < 16 and "gov.cn" in urlparse(au2).netloc:
                rec["other_public_mail_links"].append({"url": au2, "anchor": t2s})
        if len(pub_candidates) >= 2:
            break
        # One extra hop from hub if hub links to a specific '信件选登/网上信箱/领导信箱' page under /hdjlpt/
        for au2, t2 in extract_links(hhtml, hr["final_url"]):
            if "hdjlpt" in au2.lower() and au2 not in pub_candidates and len(visited_hubs) < 3:
                ok2, _ = robots_allowed(au2)
                if ok2:
                    hr2 = fetch(au2, headers={"Accept": "text/html,*/*"})
                    visited_hubs.append({"url": au2, "status": hr2["status"]})
                    if hr2["status"] == 200:
                        for p_u2 in find_hdjlpt_published_links(hr2["body"].decode("utf-8", "replace"), hr2["final_url"]):
                            if p_u2 not in pub_candidates:
                                pub_candidates.append(p_u2)
                break

    rec["hub_pages_visited"] = visited_hubs
    rec["hdjlpt_published_urls"] = pub_candidates[:3]
    for pu in rec["hdjlpt_published_urls"][:2]:
        try:
            pr = probe_hdjlpt_full(cname, pu)
            pr["city_name"] = cname
            pr["city_id"] = cid
            pr["channel_scope"] = "CITY_PUBLIC"
            rec["probe_results"].append(pr)
        except Exception as e:
            rec["probe_results"].append({"name": cname, "warm_url": pu, "verdict": "EXCEPTION", "error": f"{type(e).__name__}: {str(e)[:140]}"})
    if any(x.get("verdict") == "PUBLIC_JSON_OK_INLINE_BODY" for x in rec["probe_results"]):
        rec["verdict"] = "HDJLPT_VERIFIED_OK"
    elif pub_candidates:
        rec["verdict"] = "HDJLPT_FOUND_BUT_NOT_PUBLIC_JSON"
    else:
        rec["verdict"] = "NO_HDJLPT_PUBLISHED_LINK_ON_OFFICIAL_NAV"
    return rec


def main() -> None:
    rep = {"started_utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()), "cities": [], "hdjlpt_ok": []}
    save(rep)
    for cname, cid, hu in CITIES:
        try:
            r = probe_city(cname, cid, hu)
        except Exception as e:
            r = {"city_name": cname, "city_id": cid, "home_url": hu, "verdict": "EXCEPTION", "error": f"{type(e).__name__}: {str(e)[:160]}"}
        rep["cities"].append(r)
        for pr in r.get("probe_results") or []:
            if pr.get("verdict") == "PUBLIC_JSON_OK_INLINE_BODY":
                rep["hdjlpt_ok"].append(pr)
        save(rep)
        print("CITY_DONE", cname, r.get("verdict"), "pub_urls=", len(r.get("hdjlpt_published_urls") or []),
              "ok_total=", [x.get("total") for x in r.get("probe_results") or [] if x.get("verdict") == "PUBLIC_JSON_OK_INLINE_BODY"],
              "mail_links=", len(r.get("other_public_mail_links") or []), flush=True)
    rep["finished_utc"] = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
    save(rep)
    print("GD_DISCOVERY_DONE hdjlpt_ok_count=", len(rep["hdjlpt_ok"]), flush=True)


if __name__ == "__main__":
    main()
