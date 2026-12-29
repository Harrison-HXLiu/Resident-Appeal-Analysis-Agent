#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""Zero/low-coverage city cached-page precise-parent XPath discovery -> native SX.register_candidate.

Key improvement over earlier scripts: does NOT skip URLs that exist in msg_source_cfg when their previous
sources were REJECTED (e.g. failed with generic //li mixing navigation li elements). Only skips URLs belonging
to currently active sources (PAGINATING / EXHAUSTED_PAGES_DONE) so we never duplicate an active live source.
Never touches BLOCKED_REFUSED / WAF / robots-blocked hosts.
"""
from __future__ import annotations

import argparse
import collections
import hashlib
import json
import re
import sqlite3
import sys
import time
import urllib.parse
from pathlib import Path

import lxml.html as lh
import pyarrow.parquet as pq

for pth in ("/ssd/rads_phase92_code", "/ssd/rads_phase91/deep_code", "/ssd/rads_phase91/work_433_remediation", "/home/ubuntu/rads_phase90_code_v2/data-pipeline/src"):
    if pth not in sys.path:
        sys.path.insert(0, pth)

import p92_message_collector as M  # noqa: E402
import p95_message_adapters as P95A  # noqa: E402
import p95_source_expansion as SX  # noqa: E402

DB = "/ssd/rads_phase91/online_crawl/crawl_state.sqlite"
OFF289_PARQ = "/root/autodl-tmp/rads/outputs/phase83/taxonomy_update/full_build_attr_v2/package/statistics/city.parquet"


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--out-json", required=True)
    ap.add_argument("--max-registrations", type=int, default=20)
    ap.add_argument("--max-pages-to-scan", type=int, default=2500)
    args = ap.parse_args()
    t0 = time.time()
    max_reg = max(1, min(int(args.max_registrations), 40))
    now_ep = time.time()

    off289 = {str(x) for x in pq.read_table(OFF289_PARQ, columns=["reporting_city_id"]).to_pandas()["reporting_city_id"]}
    con_ro = sqlite3.connect(f"file:{DB}?mode=ro", uri=True, timeout=60)
    con_ro.execute("PRAGMA query_only=ON")

    city_clean = collections.Counter({str(k): int(v) for k, v in con_ro.execute("SELECT city_id, COUNT(*) FROM msg_records WHERE in_clean_candidates=1 AND in_historical=0 AND post_date>='2026-01-01' AND city_id IS NOT NULL GROUP BY city_id")})
    existing_details = {str(r[0]).split("#")[0] for r in con_ro.execute("SELECT detail_url FROM msg_records WHERE detail_url IS NOT NULL AND detail_url<>''")}

    # URLs of currently ACTIVE sources must not be duplicated; rejected/candidate URLs ARE allowed with better XPath
    active_urls = set()
    cfg_city = {}
    for sk, st, cid, cname, prov, cj in con_ro.execute("SELECT source_key, status, city_id, city_name, province, config_json FROM msg_source_cfg"):
        c = json.loads(cj or "{}")
        lu = str(c.get("list_url") or "").rstrip("/").lower()
        if st in ("PAGINATING", "EXHAUSTED_PAGES_DONE") and lu:
            active_urls.add(lu)
        if cid:
            cfg_city[str(sk)] = (str(cid), cname or "", prov or "")

    hb_active = {str(h).lower().replace("www.", "") for h, bu in con_ro.execute("SELECT host, blocked_until_epoch FROM host_block") if h and (bu is None or float(bu) > now_ep)}
    # Also exclude any host that currently has a BLOCKED_REFUSED source status (hard boundary, never bypass via variant URL)
    refused_hosts = set()
    for (cj,) in con_ro.execute("SELECT config_json FROM msg_source_cfg WHERE status='BLOCKED_REFUSED'"):
        u = str(json.loads(cj or "{}").get("list_url") or "")
        h = (urllib.parse.urlparse(u).hostname or "").lower().replace("www.", "")
        if h:
            refused_hosts.add(h)
    for h, bu in con_ro.execute("SELECT host, blocked_until_epoch FROM host_block"):
        # Keep hosts currently within block window
        if h and (bu is None or float(bu) > now_ep):
            hb_active.add(str(h).lower().replace("www.", ""))

    robots_host_pol = {}
    for sh, pol in con_ro.execute("SELECT scheme_host, policy FROM robots"):
        h = urllib.parse.urlparse(sh if str(sh).startswith("http") else "https://" + str(sh)).hostname or str(sh)
        robots_host_pol[h.lower().replace("www.", "")] = pol

    # Scan cached msg_list pages for low/zero coverage cities (prioritize 0 cities first)
    qrows = con_ro.execute(
        "SELECT msg_source_key, req_url, final_url, raw_path FROM queue WHERE kind='msg_list' AND http_status=200 AND raw_path IS NOT NULL AND raw_path<>'' ORDER BY added_at DESC LIMIT 60000"
    ).fetchall()
    pages = []
    seen_lu = set()
    seen_rp = set()
    for sk, ru, fu, rp in qrows:
        if not rp or rp in seen_rp or not Path(rp).is_file():
            continue
        u = str(fu or ru or "").strip()
        if not u.startswith("http"):
            continue
        un = u.rstrip("/").lower()
        if un in active_urls or un in seen_lu:
            continue
        ext = Path(rp).suffix.lower()
        if ext in (".json", ".pdf", ".xls", ".xlsx", ".doc", ".docx", ".png", ".jpg"):
            continue
        cid, cname, prov = cfg_city.get(str(sk), ("", "", ""))
        if cid not in off289 or city_clean[cid] >= 150:
            continue
        h = (urllib.parse.urlparse(u).hostname or "").lower().replace("www.", "")
        if not h or h in hb_active or h in refused_hosts or robots_host_pol.get(h) in ("disallow_host_blocked", "fail_closed_robots_html_waf"):
            continue
        ok_u, _ = SX.policy_url_allowed(u)
        if not ok_u:
            continue
        seen_lu.add(un)
        seen_rp.add(rp)
        pages.append((city_clean[cid], u, rp, cid, cname, prov))
    con_ro.close()

    pages.sort(key=lambda x: (x[0], x[1]))
    pages = pages[:max(200, min(int(args.max_pages_to_scan), 6000))]

    proven = []
    for cc, u, rp, cid, cname, prov in pages:
        try:
            b = Path(rp).read_bytes()
            if len(b) < 800:
                continue
            doc = lh.fromstring(b)
        except Exception:
            continue
        # Fast pre-check: page text must contain 2026 dates
        all_dates = re.findall(r"20\d{2}-\d{1,2}-\d{1,2}", b.decode("utf-8", errors="ignore"))
        if not any(d.startswith("2026") for d in all_dates):
            continue
        # Candidate row xpaths: exact parent ul of 2026-bearing li, exact parent table/tr parent, plus class-based li
        xps = []
        seen_xp = set()
        for li in doc.xpath("//li"):
            if "2026" in li.text_content() and len(xps) < 24:
                ul = li.getparent()
                if ul is not None and ul.tag in ("ul", "ol"):
                    xp = doc.getroottree().getpath(ul) + "/li"
                    if xp not in seen_xp:
                        seen_xp.add(xp)
                        xps.append(xp)
                cls = ul.get("class") if ul is not None else None
                if cls:
                    c0 = str(cls).strip().split()[0]
                    if len(c0) >= 3 and re.match(r"^[A-Za-z0-9_-]+$", c0):
                        xp_c = f"//ul[contains(concat(' ',normalize-space(@class),' '),' {c0} ')]/li"
                        if xp_c not in seen_xp:
                            seen_xp.add(xp_c)
                            xps.append(xp_c)
        for tr in doc.xpath("//tr"):
            if "2026" in tr.text_content() and len(xps) < 32:
                tb = tr.getparent()
                if tb is not None:
                    xp_t = doc.getroottree().getpath(tb) + "/tr"
                    if xp_t not in seen_xp:
                        seen_xp.add(xp_t)
                        xps.append(xp_t)
                    xp_all = "//tr[.//a[@href]]"
                    if xp_all not in seen_xp:
                        seen_xp.add(xp_all)
                        xps.append(xp_all)

        best = None
        for xp in xps[:28]:
            try:
                res = P95A.parse_html_mapped_list(b, u, "text/html", {"row_xpath": xp, "link_xpath_in_row": ".//a[@href]", "max_items_per_page": 60}, 1, M.clean_html_text, M.parse_date_iso, lh)
            except Exception:
                continue
            items = res.get("items") or []
            dated = [it for it in items if it.get("post_date") and re.match(r"^20\d{2}-\d{2}-\d{2}$", str(it.get("post_date")))]
            y26 = [it for it in dated if str(it.get("post_date")).startswith("2026")]
            fresh26 = [it for it in y26 if str(it.get("detail_url") or "").split("#")[0] not in existing_details]
            # Prefer clean lists (few non-dated navigation rows mixed in) and fresh 2026 detail links
            if len(y26) >= 3 and len(fresh26) >= 3:
                cleanliness = (len(y26) / max(1, len(items)))
                score = (1 if cleanliness >= 0.8 else 0, min(len(fresh26), 30), cleanliness)
                if best is None or score > best[0]:
                    best = (score, xp, len(items), len(y26), len(fresh26))
        if best:
            proven.append({"u": u, "cid": cid, "cname": cname, "prov": prov, "xp": best[1], "items_n": best[2], "y26_n": best[3], "fresh26_n": best[4]})

    proven.sort(key=lambda p: (city_clean[p["cid"]], -p["fresh26_n"], -p["y26_n"]))

    con_rw = sqlite3.connect(DB, timeout=60, isolation_level=None)
    con_rw.execute("PRAGMA busy_timeout=60000")
    new_queued = 0
    attempted = 0
    reg_rows = []
    reg_out = collections.Counter()
    city_reg_count = collections.Counter()
    try:
        for p in proven:
            if new_queued >= max_reg or attempted >= max_reg * 4:
                break
            # At most 2 new list configs per city per run to spread across cities (avoid one city dominating)
            if city_reg_count[p["cid"]] >= 2:
                continue
            sk_new = "p10zx_" + hashlib.sha256(f"{p['u']}|{p['xp']}|precise1".encode()).hexdigest()[:12]
            if con_rw.execute("SELECT 1 FROM p95_source_candidates WHERE source_key=? UNION ALL SELECT 1 FROM msg_source_cfg WHERE source_key=? LIMIT 1", (sk_new, sk_new)).fetchone():
                continue
            cfg_in = {
                "source_key": sk_new, "family": "html_mapped", "method": "GET", "body_template": {}, "body_is_json": False,
                "row_xpath": p["xp"], "link_xpath_in_row": ".//a[@href]", "max_items_per_page": 60,
                "list_url": p["u"], "city_id": p["cid"], "city_name": p["cname"], "province": p["prov"],
                "name": f"{p['cname']}_精确列表行{len(p['xp'])}",
                "origin_kind": "p10_orch_zero_city_precise_parent_xpath_via_SX",
            }
            if SX.find_duplicate_source(con_rw, cfg_in):
                reg_out["prechecked_duplicate_skipped"] += 1
                continue
            attempted += 1
            sk_o, st_o = SX.register_candidate(con_rw, cfg_in, off289, time.time(), M.build_list_task_spec)
            reg_out[str(st_o)] += 1
            city_reg_count[p["cid"]] += 1
            if st_o == "CANDIDATE_QUEUED":
                new_queued += 1
            reg_rows.append({"url": p["u"], "new_sk": sk_o, "native_status": st_o, "cid": p["cid"], "city_name": p["cname"],
                             "offline_y26_on_page": p["y26_n"], "offline_fresh26_details": p["fresh26_n"], "row_xpath": p["xp"]})
    finally:
        con_rw.close()

    out = {
        "task_kind": "ZERO_CITY_PRECISE_XPATH_REGISTER",
        "generated_at_utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
        "runtime_sec": round(time.time() - t0, 1),
        "candidate_cached_pages_scanned": len(pages),
        "offline_proven_pages_with_clean_2026_rows": len(proven),
        "distinct_cities_with_offline_proven_pages": len({p["cid"] for p in proven}),
        "new_queued_registrations_this_run": new_queued,
        "native_registration_outcomes": dict(reg_out),
        "registrations": reg_rows,
        "network_calls_by_this_script": 0,
        "direct_http_requests_by_this_script": 0,
    }
    outp = Path(args.out_json)
    outp.parent.mkdir(parents=True, exist_ok=True)
    outp.write_text(json.dumps(out, ensure_ascii=False, indent=2), encoding="utf-8")
    print("ZERO_CITY_PRECISE_XPATH_OK " + json.dumps({k: out[k] for k in ("candidate_cached_pages_scanned", "offline_proven_pages_with_clean_2026_rows", "distinct_cities_with_offline_proven_pages", "new_queued_registrations_this_run", "native_registration_outcomes", "runtime_sec")}, ensure_ascii=False), flush=True)


if __name__ == "__main__":
    main()
