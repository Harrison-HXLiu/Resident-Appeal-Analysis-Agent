#!/usr/bin/env python3
"""Batch-2 own-cache proven configs (excluding batch-1 old_sk) + transient-network-failure no-cache native small-scale re-probes for zero-online cities. Script itself makes 0 network calls (all fetching via native workers)."""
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
    prev = json.loads(Path("/root/autodl-tmp/p10_offline_work/p10_cv_offline_owncache_register_result.json").read_text(encoding="utf-8"))
    already_old = {r["old_sk"] for r in prev["registrations"]}
    already_lu = {(r.get("list_url") or "") for r in prev["registrations"]}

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

    # Also query failed list queue tasks for transient network errors on our sources (single query)
    transient_sk = set()
    for sk, st_q, hs, note_q in con.execute("SELECT msg_source_key, status, http_status, note FROM queue WHERE kind='msg_list' AND (status LIKE '%ERROR%' OR status LIKE '%TIMEOUT%' OR http_status IN (500, 502, 503, 504) OR (note LIKE '%timeout%' AND http_status IS NULL)) LIMIT 5000"):
        if sk:
            transient_sk.add(str(sk))
    con.close()

    outcomes = collections.Counter()
    proven_rest = []
    transient_reprobe_cands = []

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

        # If sk in transient_sk and zero-online city and no strong own-cache proof — collect for native small re-probe
        is_zero = str(cid) not in online_cities
        if sk in transient_sk and is_zero:
            transient_reprobe_cands.append({"sk": sk, "cid": str(cid) if cid else None, "cname": cname, "prov": prov, "lu": lu, "cfg": cfg})

        if sk in already_old:
            outcomes["already_registered_batch1_old_sk"] += 1
            continue

        sk_pages = by_sk_pages.get(sk, [])
        html_pages = []
        seen_p = set()
        for kind, ru, fu, rp, hs in sk_pages:
            if hs is not None and int(hs) != 200:
                continue
            p = fu or ru
            if Path(rp).suffix.lower() in (".json", ".pdf", ".xls", ".xlsx"):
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
                    best = (score, xp, len(items), len(dated), len(y26), len(fresh_details))
        if best and best[3] >= 5 and best[4] >= 2 and best[5] >= 3:
            proven_rest.append({"sk": sk, "cid": str(cid) if cid else None, "cname": cname, "prov": prov, "lu": lu, "xp": best[1], "y26_n": best[4], "fresh_detail_n": best[5], "zero_online_city": is_zero, "orig_cfg": cfg})
        else:
            outcomes["own_cache_not_proven_for_2026_fresh"] += 1

    proven_rest.sort(key=lambda x: (-int(x["zero_online_city"] and x["cid"] in c289), -min(x["y26_n"], 20), -x["fresh_detail_n"]))
    picked_b2 = []
    ccnt = collections.Counter()
    seen_base = set(already_lu)
    for p in proven_rest:
        key_lu = p["lu"].split("?")[0].rstrip("/").lower()
        if key_lu in seen_base:
            continue
        if city_cnt_ok(ccnt, p["cid"], p["zero_online_city"]):
            seen_base.add(key_lu)
            ccnt[p["cid"]] += 1
            picked_b2.append(p)
        if len(picked_b2) >= 40:
            break

    con_rw = sqlite3.connect(DB, timeout=60, isolation_level=None)
    con_rw.execute("PRAGMA busy_timeout=60000")
    b2_out = collections.Counter()
    tr_out = collections.Counter()
    b2_regs = []
    tr_regs = []
    try:
        for p in picked_b2:
            cfg_in = {k: v for k, v in p["orig_cfg"].items() if k not in ("source_key", "candidate_p95_source_key", "row_xpath", "link_xpath_in_row", "link_regex", "offline_proof")}
            cfg_in.update({
                "source_key": "p10cv2_" + hashlib.sha256(f"{p['sk']}|{p['xp']}|cv2".encode()).hexdigest()[:12],
                "family": "html_mapped", "method": "GET", "row_xpath": p["xp"], "link_xpath_in_row": ".//a[@href]",
                "max_items_per_page": 60, "list_url": p["lu"], "origin_kind": "p10_cv_batch2_offline_owncache_proof",
                "city_id": p["cid"] if p["cid"] in c289 else None, "city_name": p["cname"], "province": p["prov"],
            })
            if p["orig_cfg"].get("body_template") and p["orig_cfg"].get("method") == "POST":
                cfg_in["method"] = "POST"
                cfg_in["body_template"] = p["orig_cfg"]["body_template"]
            sk_o, st_o = SX.register_candidate(con_rw, cfg_in, c289, time.time(), M.build_list_task_spec)
            b2_out[str(st_o)] += 1
            b2_regs.append({"old_sk": p["sk"], "new_sk": sk_o, "city": p["cname"], "zero_online_city": p["zero_online_city"], "native_status": st_o})

        # Transient native re-probes: up to 25 distinct zero-online-city sources not overlapping already picked URLs
        t_picked = []
        t_city = collections.Counter()
        for t in transient_reprobe_cands:
            key_lu = t["lu"].split("?")[0].rstrip("/").lower()
            if key_lu in seen_base or t_city[t["cid"]] >= 2:
                continue
            seen_base.add(key_lu)
            t_city[t["cid"]] += 1
            t_picked.append(t)
            if len(t_picked) >= 25:
                break
        for t in t_picked:
            cfg_t = {k: v for k, v in t["cfg"].items() if k not in ("source_key", "candidate_p95_source_key")}
            cfg_t["source_key"] = "p10re_" + hashlib.sha256(f"{t['sk']}|transient_retry|v1".encode()).hexdigest()[:12]
            cfg_t["origin_kind"] = "p10_transient_error_native_reprobe_20261228"
            cfg_t["city_id"] = t["cid"] if t["cid"] in c289 else None
            sk_o, st_o = SX.register_candidate(con_rw, cfg_t, c289, time.time(), M.build_list_task_spec)
            tr_out[str(st_o)] += 1
            tr_regs.append({"old_sk": t["sk"], "new_sk": sk_o, "city": t["cname"], "native_status": st_o})
    finally:
        con_rw.close()

    out = {
        "generated_at_utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
        "script_network_calls": 0,
        "review_disposition_totals": dict(outcomes),
        "proven_remaining_count": len(proven_rest),
        "batch2_picked": len(picked_b2),
        "batch2_native_outcomes": dict(b2_out),
        "transient_reprobe_picked": len(tr_regs),
        "transient_native_outcomes": dict(tr_out),
        "batch2_registrations": b2_regs,
        "transient_registrations": tr_regs,
    }
    Path("/root/autodl-tmp/p10_offline_work/p10_cv_batch2_and_transient_reprobe_result.json").write_text(json.dumps(out, ensure_ascii=False, indent=2), encoding="utf-8")
    print(json.dumps({k: out[k] for k in ("proven_remaining_count", "batch2_picked", "batch2_native_outcomes", "transient_reprobe_picked", "transient_native_outcomes")}, ensure_ascii=False, indent=2), flush=True)


def city_cnt_ok(ccnt, cid, zero_flag):
    c = ccnt[cid]
    if zero_flag:
        return c < 2
    return c < 1


if __name__ == "__main__":
    main()
