#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""Fresh-key offline-cached source discovery -> native SX.register_candidate (0 network by this script).

- Proves candidate list configs by running the project's own P95A.parse_html_mapped_list on already
  cached HTML pages (queue.raw_path) of official-289 cities, prioritizing low-coverage cities and 2026 dates.
- Generates brand-new deterministic source_key and NEVER calls SX.register_candidate for a source_key that
  already exists in p95_source_candidates or msg_source_cfg (so existing candidate statuses are never overwritten).
- Only calls SX.register_candidate for policy-allowed, non-duplicate specs so native queue probe tasks are enqueued.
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

for p in ("/ssd/rads_phase91/deep_code", "/ssd/rads_phase91/work_433_remediation", "/home/ubuntu/rads_phase90_code_v2/data-pipeline/src"):
    if p not in sys.path:
        sys.path.insert(0, p)

import p92_message_collector as M  # noqa: E402
import p95_message_adapters as P95A  # noqa: E402
import p95_source_expansion as SX  # noqa: E402

DB = "/ssd/rads_phase91/online_crawl/crawl_state.sqlite"
OFF289_PARQ = "/root/autodl-tmp/rads/outputs/phase83/taxonomy_update/full_build_attr_v2/package/statistics/city.parquet"


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--out-json", required=True)
    ap.add_argument("--max-registrations", type=int, default=20)
    ap.add_argument("--max-pages-to-scan", type=int, default=2200)
    args = ap.parse_args()
    t0 = time.time()
    max_reg = max(1, min(int(args.max_registrations), 60))
    max_scan = max(200, min(int(args.max_pages_to_scan), 8000))
    now_ep = time.time()

    off289 = {str(x) for x in pq.read_table(OFF289_PARQ, columns=["reporting_city_id"]).to_pandas()["reporting_city_id"]}

    con_ro = sqlite3.connect(f"file:{DB}?mode=ro", uri=True, timeout=60)
    con_ro.execute("PRAGMA query_only=ON")
    city_clean = collections.Counter()
    for cid, cnt in con_ro.execute("SELECT city_id, COUNT(*) FROM msg_records WHERE in_clean_candidates=1 AND in_historical=0 AND post_date>='2026-01-01' AND city_id IS NOT NULL GROUP BY city_id"):
        city_clean[str(cid)] = int(cnt)

    existing_detail_urls = {str(r[0]).split("#")[0] for r in con_ro.execute("SELECT detail_url FROM msg_records WHERE detail_url IS NOT NULL AND detail_url<>''")}
    cfg_meta = {}
    known_list_urls = set()
    for sk, cid, cname, prov, lu_c in con_ro.execute("SELECT source_key, city_id, city_name, province, config_json FROM msg_source_cfg"):
        cj = json.loads(lu_c or "{}")
        u = str(cj.get("list_url") or "").rstrip("/")
        if u:
            known_list_urls.add(u.lower())
        cfg_meta[sk] = (str(cid or cj.get("city_id") or ""), cname or cj.get("city_name") or "", prov or cj.get("province") or "", cj)

    hb_active = set()
    for h, bu in con_ro.execute("SELECT host, blocked_until_epoch FROM host_block"):
        if h and (bu is None or float(bu) > now_ep):
            hb_active.add(str(h).lower().replace("www.", ""))
    robots_host_pol = {}
    for sh, pol in con_ro.execute("SELECT scheme_host, policy FROM robots"):
        h = urllib.parse.urlparse(sh if str(sh).startswith("http") else "https://" + str(sh)).hostname or str(sh)
        robots_host_pol[h.lower().replace("www.", "")] = pol

    # Candidate pages: cached HTML pages ordered by most recent fetch (newer caches more likely 2026 fresh)
    qrows = con_ro.execute(
        "SELECT msg_source_key, req_url, final_url, raw_path FROM queue "
        "WHERE (http_status=200) AND raw_path IS NOT NULL AND raw_path<>'' "
        "AND (kind='msg_list' OR kind LIKE '%list%' OR kind LIKE '%HTML%') ORDER BY added_at DESC LIMIT 45000"
    ).fetchall()

    pages = []
    seen_urls = set()
    seen_rp = set()
    for sk, ru, fu, rp in qrows:
        if not rp or rp in seen_rp or not Path(rp).is_file():
            continue
        u = str(fu or ru or "").strip()
        if not u.startswith("http"):
            continue
        un = u.rstrip("/").lower()
        if un in seen_urls or un in known_list_urls:
            continue
        ext = Path(rp).suffix.lower()
        if ext in (".json", ".pdf", ".xls", ".xlsx", ".doc", ".docx", ".png", ".jpg"):
            continue
        h = (urllib.parse.urlparse(u).hostname or "").lower().replace("www.", "")
        if not h or h in hb_active or robots_host_pol.get(h) in ("disallow_host_blocked", "fail_closed_robots_html_waf"):
            continue
        ok_u, _ = SX.policy_url_allowed(u)
        if not ok_u:
            continue
        cid, cname, prov, _ = cfg_meta.get(str(sk), ("", "", "", {}))
        if cid not in off289:
            continue
        seen_urls.add(un)
        seen_rp.add(rp)
        prio = (city_clean[cid], u)
        pages.append((prio, sk, u, rp, cid, cname, prov))

    pages.sort(key=lambda x: x[0])
    pages = pages[:max_scan]
    con_ro.close()

    proven = []
    for prio, sk, u, rp, cid, cname, prov in pages:
        try:
            raw_b = Path(rp).read_bytes()
            if len(raw_b) < 500:
                continue
            doc = lh.fromstring(raw_b)
        except Exception:
            continue
        xps = ["//li", "//tr"]
        uc = collections.Counter()
        for ul in doc.xpath("//ul[@class]"):
            parts = str(ul.get("class") or "").strip().split()
            if parts and len(parts[0]) >= 3 and re.match(r"^[A-Za-z0-9_-]+$", parts[0]):
                uc[parts[0]] += 1
        for cls, _ in uc.most_common(4):
            xps.append(f"//ul[contains(concat(' ',normalize-space(@class),' '),' {cls} ')]//li")
        best = None
        for xp in xps:
            try:
                res = P95A.parse_html_mapped_list(raw_b, u, "text/html", {"row_xpath": xp, "link_xpath_in_row": ".//a[@href]", "max_items_per_page": 60}, 1, M.clean_html_text, M.parse_date_iso, lh)
            except Exception:
                continue
            items = res.get("items") or []
            dated = [it for it in items if it.get("post_date") and re.match(r"^20\d{2}-\d{2}-\d{2}$", str(it["post_date"]))]
            y26 = [it for it in dated if str(it["post_date"]).startswith("2026")]
            fresh26 = [it for it in y26 if str(it.get("detail_url") or "").split("#")[0] not in existing_detail_urls]
            score = (min(len(fresh26), 10), min(len(y26), 20), min(len(dated), 20))
            if best is None or score > best[0]:
                best = (score, xp, len(items), len(dated), len(y26), len(fresh26))
        if best and best[3] >= 5 and best[4] >= 3 and best[5] >= 2:
            proven.append({"u": u, "rp": rp, "cid": cid, "cname": cname, "prov": prov, "xp": best[1], "y26_n": best[4], "fresh26_n": best[5]})

    proven.sort(key=lambda p: (city_clean[p["cid"]], -p["fresh26_n"], -p["y26_n"], p["u"]))

    con_rw = sqlite3.connect(DB, timeout=60, isolation_level=None)
    con_rw.execute("PRAGMA busy_timeout=60000")
    new_queued = 0
    attempted_new_sk = 0
    skipped_existing_sk = 0
    reg_rows = []
    reg_out = collections.Counter()
    try:
        for p in proven:
            if new_queued >= max_reg or attempted_new_sk >= max_reg * 4:
                break
            sk_new = "p10or_" + hashlib.sha256(f"{p['u']}|{p['xp']}|freshv1".encode()).hexdigest()[:12]
            # Hard guard: never overwrite any pre-existing candidate or source row
            ex1 = con_rw.execute("SELECT 1 FROM p95_source_candidates WHERE source_key=? LIMIT 1", (sk_new,)).fetchone()
            ex2 = con_rw.execute("SELECT 1 FROM msg_source_cfg WHERE source_key=? LIMIT 1", (sk_new,)).fetchone()
            if ex1 or ex2:
                skipped_existing_sk += 1
                continue
            cfg_in = {
                "source_key": sk_new, "family": "html_mapped", "method": "GET", "body_template": {}, "body_is_json": False,
                "row_xpath": p["xp"], "link_xpath_in_row": ".//a[@href]", "max_items_per_page": 60, "list_url": p["u"],
                "city_id": p["cid"], "city_name": p["cname"], "province": p["prov"], "name": f"{p['cname']}_{p['u'][-40:]}",
                "origin_kind": "p10_orch_offline_cached_html_proof_fresh_key",
            }
            dup_sk = SX.find_duplicate_source(con_rw, cfg_in)
            if dup_sk:
                reg_out["prechecked_duplicate_source_skipped"] += 1
                continue
            attempted_new_sk += 1
            sk_o, st_o = SX.register_candidate(con_rw, cfg_in, off289, time.time(), M.build_list_task_spec)
            reg_out[str(st_o)] += 1
            if st_o == "CANDIDATE_QUEUED":
                new_queued += 1
            reg_rows.append({"old_cached_page": p["u"], "new_sk": sk_o, "native_status": st_o, "cid": p["cid"], "city_name": p["cname"],
                             "xp": p["xp"], "y26_on_cached_page": p["y26_n"], "fresh26_detail_links": p["fresh26_n"]})
    finally:
        con_rw.close()

    out = {
        "task_kind": "SOURCE_CANDIDATE_OFFLINE_REGISTER_FRESH_KEY",
        "generated_at_utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
        "runtime_sec": round(time.time() - t0, 1),
        "cached_pages_scanned_offline": len(pages),
        "offline_proven_pages_2026_fresh_links": len(proven),
        "attempted_brand_new_source_keys": attempted_new_sk,
        "new_queued_registrations_this_run": new_queued,
        "skipped_existing_source_keys_to_protect_overwrite": skipped_existing_sk,
        "native_registration_outcomes": dict(reg_out),
        "registrations": reg_rows,
        "direct_http_requests_by_this_script": 0,
        "network_calls_by_this_script": 0,
        "native_queue_probe_tasks_enqueued_via_SX": new_queued,
    }
    outp = Path(args.out_json)
    outp.parent.mkdir(parents=True, exist_ok=True)
    outp.write_text(json.dumps(out, ensure_ascii=False, indent=2), encoding="utf-8")
    print("FRESH_SOURCE_REGISTER_OK " + json.dumps({k: out[k] for k in ("offline_proven_pages_2026_fresh_links", "new_queued_registrations_this_run", "native_registration_outcomes", "runtime_sec")}, ensure_ascii=False), flush=True)


if __name__ == "__main__":
    main()
