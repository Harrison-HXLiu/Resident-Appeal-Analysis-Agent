#!/usr/bin/env python3
"""City-coverage-targeted offline proof on each candidate's OWN queue cached list pages; native-register <=40 city-diverse proven configs."""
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

sys.path.insert(0, "/ssd/rads_phase91/work_433_remediation")
sys.path.insert(0, "/ssd/rads_phase91/deep_code")
import p10_ds_consumption_prep as _DS
_DS._init_privacy_scanner()
if "/ssd/rads_phase92_code" not in sys.path:
    sys.path.append("/ssd/rads_phase92_code")
import p92_message_collector as M
import p95_source_expansion as SX
import p95_message_adapters as P95A
import p10_433_remediation_worker as W

DB = "/ssd/rads_phase91/online_crawl/crawl_state.sqlite"


def main():
    c289 = W.load_city289_set()
    con = sqlite3.connect(f"file:{DB}?mode=ro", uri=True, timeout=60)

    existing_detail_urls = {str(r[0]).split("#")[0] for r in con.execute("SELECT detail_url FROM msg_records WHERE detail_url IS NOT NULL AND detail_url<>''")}
    by_sk_pages = collections.defaultdict(list)
    for sk, kind, req_u, fin_u, rp, hs in con.execute("SELECT msg_source_key, kind, req_url, final_url, raw_path, http_status FROM queue WHERE raw_path IS NOT NULL AND raw_path<>''"):
        if sk and rp and Path(rp).is_file():
            by_sk_pages[str(sk)].append((str(kind or ""), str(req_u or fin_u or ""), str(fin_u or req_u or ""), str(rp), hs))

    blocked_hosts = {str(r[0]).lower() for r in con.execute("SELECT host FROM host_block")}
    robots_host_pol = {}
    for sh, pol in con.execute("SELECT scheme_host, policy FROM robots"):
        h = urllib.parse.urlparse(sh if sh.startswith("http") else "https://" + sh).hostname or sh
        robots_host_pol[h.lower()] = pol

    online_cities = {str(r[0]) for r in con.execute("SELECT DISTINCT city_id FROM msg_records WHERE in_clean_candidates=1 AND in_historical=0 AND post_date>='2026-01-01' AND post_date<='2026-12-28' AND city_id IS NOT NULL")}
    cr = con.execute("SELECT source_key, city_id, city_name, province, family, status, last_note, blocked_reason, config_json FROM msg_source_cfg WHERE status='CANDIDATE_REJECTED'").fetchall()
    con.close()

    outcomes = collections.Counter()
    proven = []

    for sk, cid, cname, prov, fam, st, ln, br, cfg_s in cr:
        note = f"{ln or ''} {br or ''}".lower()
        if "retired" in note or "host safety guard" in note:
            outcomes["skip_retired_or_guard"] += 1
            continue
        if any(w in note for w in ("waf", "robots", "captcha", "验证码", "ordercode", "host safety")):
            outcomes["skip_boundary_note"] += 1
            continue
        try:
            cfg = json.loads(cfg_s or "{}")
        except Exception:
            outcomes["skip_bad_cfg_json"] += 1
            continue
        lu = cfg.get("list_url") or cfg.get("url") or ""
        if not lu:
            outcomes["skip_no_list_url"] += 1
            continue
        host = (urllib.parse.urlparse(lu).hostname or "").lower()
        if host in blocked_hosts:
            outcomes["skip_host_block"] += 1
            continue
        if robots_host_pol.get(host) in ("disallow_host_blocked", "fail_closed_robots_html_waf"):
            outcomes["skip_robots_waf_policy"] += 1
            continue
        ok_u, _ = SX.policy_url_allowed(lu)
        if not ok_u:
            outcomes["skip_policy_precheck"] += 1
            continue

        sk_pages = by_sk_pages.get(sk, [])
        html_pages = []
        seen_p = set()
        for kind, ru, fu, rp, hs in sk_pages:
            if hs is not None and int(hs) != 200:
                continue
            p = fu or ru
            ext = Path(rp).suffix.lower()
            if ext in (".json", ".pdf", ".xls", ".xlsx"):
                continue
            if "list" in kind.lower() or p.rstrip("/") == lu.rstrip("/") or ru.rstrip("/") == lu.rstrip("/"):
                if rp not in seen_p:
                    seen_p.add(rp)
                    html_pages.append((rp, fu or lu))
        if not html_pages:
            for kind, ru, fu, rp, hs in sk_pages:
                if (hs is None or int(hs) == 200) and Path(rp).suffix.lower() in (".html", ".htm", ".shtml") and rp not in seen_p:
                    seen_p.add(rp)
                    html_pages.append((rp, fu or lu))
        if not html_pages:
            outcomes["no_own_cached_list_html"] += 1
            continue

        best = None
        for rp, final_u in html_pages[:4]:
            raw_b = Path(rp).read_bytes()
            try:
                doc = lh.fromstring(raw_b)
            except Exception:
                continue
            xps = ["//li", "//tr"]
            uc = collections.Counter()
            for ul in doc.xpath("//ul[@class]"):
                parts = str(ul.get("class") or "").strip().split()
                if parts and len(parts[0]) >= 3 and re.match(r"^[A-Za-z0-9_-]+$", parts[0]):
                    uc[parts[0]] += 1
            for cls, _ in uc.most_common(6):
                xps.append(f"//ul[contains(concat(' ',normalize-space(@class),' '),' {cls} ')]//li")
            for xp in xps:
                try:
                    res = P95A.parse_html_mapped_list(raw_b, final_u, "text/html", {"row_xpath": xp, "link_xpath_in_row": ".//a[@href]", "max_items_per_page": 60}, 1, M.clean_html_text, M.parse_date_iso, lh)
                except Exception:
                    continue
                items = res.get("items") or []
                dated = [it for it in items if it.get("post_date") and re.match(r"^20\d{2}-\d{2}-\d{2}$", str(it["post_date"]))]
                y26 = [it for it in dated if str(it["post_date"]).startswith("2026")]
                fresh_details = [it for it in dated if str(it["detail_url"]).split("#")[0] not in existing_detail_urls and str(it["post_date"]) >= "2025-01-01"]
                score = (min(len(y26), 20), min(len(fresh_details), 10), min(len(dated), 20))
                if best is None or score > best[0]:
                    best = (score, xp, final_u, len(items), len(dated), len(y26), len(fresh_details))
        if best and best[4] >= 5 and best[5] >= 2 and best[6] >= 3:
            outcomes["proven_list_2026_and_fresh_detail_urls"] += 1
            is_zero_online_city = str(cid) not in online_cities
            proven.append({"sk": sk, "cid": str(cid) if cid else None, "cname": cname, "prov": prov, "lu": lu, "xp": best[1], "items_n": best[3], "dated_n": best[4], "y26_n": best[5], "fresh_detail_n": best[6], "zero_online_city": is_zero_online_city, "orig_cfg": cfg})
        else:
            outcomes["own_cache_no_2026_or_all_urls_already_collected"] += 1

    proven.sort(key=lambda x: (-int(x["zero_online_city"] and x["cid"] in c289), -min(x["y26_n"], 20), -x["fresh_detail_n"]))
    picked = []
    city_cnt = collections.Counter()
    seen_host_lu = set()
    for p in proven:
        key_lu = p["lu"].split("?")[0].rstrip("/").lower()
        if key_lu in seen_host_lu:
            continue
        cc = city_cnt[p["cid"]]
        if p["zero_online_city"] and cc >= 2:
            continue
        if not p["zero_online_city"] and cc >= 1:
            continue
        seen_host_lu.add(key_lu)
        city_cnt[p["cid"]] += 1
        picked.append(p)
        if len(picked) >= 40:
            break

    con_rw = sqlite3.connect(DB, timeout=60, isolation_level=None)
    con_rw.execute("PRAGMA busy_timeout=60000")
    reg_out = collections.Counter()
    reg_rows = []
    try:
        for p in picked:
            cfg_in = {k: v for k, v in p["orig_cfg"].items() if k not in ("source_key", "candidate_p95_source_key", "row_xpath", "link_xpath_in_row", "link_regex", "offline_proof")}
            cfg_in.update({
                "source_key": "p10cv_" + hashlib.sha256(f"{p['sk']}|{p['xp']}|cv1".encode()).hexdigest()[:12],
                "family": "html_mapped", "method": "GET", "row_xpath": p["xp"], "link_xpath_in_row": ".//a[@href]",
                "max_items_per_page": 60, "list_url": p["lu"], "origin_kind": "p10_cv_offline_owncache_2026_proof",
                "city_id": p["cid"] if p["cid"] in c289 else None, "city_name": p["cname"], "province": p["prov"],
            })
            if p["orig_cfg"].get("body_template") and p["orig_cfg"].get("method") == "POST":
                cfg_in["method"] = "POST"
                cfg_in["body_template"] = p["orig_cfg"]["body_template"]
            sk_o, st_o = SX.register_candidate(con_rw, cfg_in, c289, time.time(), M.build_list_task_spec)
            reg_out[str(st_o)] += 1
            reg_rows.append({"old_sk": p["sk"], "new_sk": sk_o, "city": p["cname"], "cid": p["cid"], "zero_online_city": p["zero_online_city"], "y26_on_page": p["y26_n"], "fresh_detail_n": p["fresh_detail_n"], "native_status": st_o})
    finally:
        con_rw.close()

    out_j = {
        "generated_at_utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
        "network_calls_by_this_script": 0,
        "review_outcomes_cr_total": int(sum(outcomes.values())),
        "review_outcomes_cr": dict(outcomes),
        "total_proven": len(proven),
        "picked_count": len(picked),
        "native_registration_outcomes": dict(reg_out),
        "registrations": reg_rows,
    }
    Path("/root/autodl-tmp/p10_offline_work/p10_cv_offline_owncache_register_result.json").write_text(json.dumps(out_j, ensure_ascii=False, indent=2), encoding="utf-8")
    print(json.dumps({k: out_j[k] for k in ("review_outcomes_cr_total", "review_outcomes_cr", "total_proven", "picked_count", "native_registration_outcomes")}, ensure_ascii=False, indent=2), flush=True)
    print("ZERO_289_CITY_NEW_REGS:", json.dumps([r for r in reg_rows if r["zero_online_city"]], ensure_ascii=False), flush=True)


if __name__ == "__main__":
    main()
