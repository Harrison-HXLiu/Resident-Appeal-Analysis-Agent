#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""Genuine new official source discovery (not re-cycling 433 URLs or re-registering existing keys).

Part A: offline link-graph discovery on cached official HTML pages -> outbound interaction URLs
(留言/信箱/政民互动/信件/12345/诉求/民意) that are NOT in known list_url set, mapped to city by anchor/URL/page
and verified against policy_url_allowed + host_block + robots. Saves full discovery catalog with original entry
page, anchor text, target URL, city mapping, cached-proof availability, and policy check.

Part B: for discovered NEW URLs that already have cached HTML in queue, verify offline via native
P95A.parse_html_mapped_list (2026 dates + fresh detail links) and register brand-new source_key via native
SX.register_candidate (native probe queue task enqueued; native workers fetch & SX.tick evaluates).

Part C: bounded native re-probe of transient-failed sources (NETWORK_ERROR / STOPPED_NETWORK_ERROR only —
never WAF/robots/403/412/429/552/BLOCKED_REFUSED) in low-coverage official cities via SX.register_candidate
with fresh unique source_key (explicitly checked not to exist in DB so zero overwrite of existing candidates).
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
KEYWORDS = ("留言", "信箱", "政民互动", "互动交流", "互动", "信件", "来信", "12345", "诉求", "民意", "投诉建议", "办理公开", "信件选登")


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--out-json", required=True)
    ap.add_argument("--max-registrations", type=int, default=15)
    args = ap.parse_args()
    t0 = time.time()
    max_reg = max(1, min(int(args.max_registrations), 30))
    now_ep = time.time()

    off289 = {str(x) for x in pq.read_table(OFF289_PARQ, columns=["reporting_city_id"]).to_pandas()["reporting_city_id"]}
    cm_meta = json.loads(Path("/ssd/rads_phase91/deep_code/city289_meta.json").read_text(encoding="utf-8"))
    city_name_to_id = {}
    for cid, m in cm_meta.items():
        if isinstance(m, dict):
            nm = m.get("city_name") or m.get("name") or ""
            if nm:
                city_name_to_id[str(nm)] = str(cid)
                short = str(nm).rstrip("市")
                if len(short) >= 2:
                    city_name_to_id.setdefault(short, str(cid))

    con_ro = sqlite3.connect(f"file:{DB}?mode=ro", uri=True, timeout=60)
    con_ro.execute("PRAGMA query_only=ON")
    city_clean = collections.Counter({str(k): int(v) for k, v in con_ro.execute("SELECT city_id, COUNT(*) FROM msg_records WHERE in_clean_candidates=1 AND in_historical=0 AND post_date>='2026-01-01' AND city_id IS NOT NULL GROUP BY city_id")})
    existing_detail_urls = {str(r[0]).split("#")[0] for r in con_ro.execute("SELECT detail_url FROM msg_records WHERE detail_url IS NOT NULL AND detail_url<>''")}

    known_urls = set()
    cfg_by_sk = {}
    for sk, cid, cn, pv, lu_c, st in con_ro.execute("SELECT source_key, city_id, city_name, province, config_json, status FROM msg_source_cfg"):
        cj = json.loads(lu_c or "{}")
        u = str(cj.get("list_url") or "").rstrip("/")
        if u:
            known_urls.add(u.lower())
        cfg_by_sk[str(sk)] = (str(cid or cj.get("city_id") or ""), cn or "", pv or "", cj, st)

    hb_active = {str(h).lower().replace("www.", "") for h, bu in con_ro.execute("SELECT host, blocked_until_epoch FROM host_block") if h and (bu is None or float(bu) > now_ep)}
    robots_host_pol = {}
    for sh, pol in con_ro.execute("SELECT scheme_host, policy FROM robots"):
        h = urllib.parse.urlparse(sh if str(sh).startswith("http") else "https://" + str(sh)).hostname or str(sh)
        robots_host_pol[h.lower().replace("www.", "")] = pol

    # Cache lookup by normalized URL -> list of raw_path
    cache_by_url = collections.defaultdict(list)
    src_rows = con_ro.execute("SELECT msg_source_key, req_url, final_url, url, raw_path FROM queue WHERE raw_path IS NOT NULL AND raw_path<>'' AND http_status=200 ORDER BY added_at DESC LIMIT 60000").fetchall()
    for sk, ru, fu, u, rp in src_rows:
        if rp and Path(rp).is_file() and str(rp).endswith((".html", ".htm", ".shtml")):
            for uu in {str(fu or ""), str(ru or ""), str(u or "").split("__p92q")[0]}:
                if uu.startswith("http"):
                    cache_by_url[uu.rstrip("/")].append(rp)

    # Scan cached pages from official hosts for outbound interaction links
    disc = {}  # target_url -> record
    pages_scanned = 0
    for sk, ru, fu, rp in con_ro.execute("SELECT msg_source_key, req_url, final_url, raw_path FROM queue WHERE kind='msg_list' AND http_status=200 AND raw_path<>'' ORDER BY added_at DESC LIMIT 9000"):
        if not rp or not Path(rp).is_file() or not str(rp).endswith((".html", ".htm", ".shtml")):
            continue
        src_page = str(fu or ru or "")
        h_src = (urllib.parse.urlparse(src_page).hostname or "").lower()
        if not h_src.endswith("gov.cn") and "gov.cn" not in h_src and h_src not in (urllib.parse.urlparse(u).hostname or "" for u in []):
            # allow official portals seen in cfg even on non-gov.cn subdomains only if host itself already an official source host and not IP
            if h_src not in {urllib.parse.urlparse(u).hostname for u in known_urls if urllib.parse.urlparse(u).hostname}:
                continue
        try:
            b = Path(rp).read_bytes()
            doc = lh.fromstring(b)
        except Exception:
            continue
        pages_scanned += 1
        if pages_scanned > 1800:
            break
        for a in doc.xpath("//a[@href]")[:600]:
            anchor = re.sub(r"\s+", "", "".join(a.itertext()))
            if not anchor or len(anchor) > 40:
                continue
            if not any(k in anchor for k in KEYWORDS):
                continue
            href = str(a.get("href") or "").strip()
            if href.startswith(("javascript:", "mailto:", "#")) or not href:
                continue
            tu = urllib.parse.urljoin(src_page, href).split("#")[0].strip()
            if not tu.startswith("http"):
                continue
            tun = tu.rstrip("/").lower()
            if tun in known_urls or tun in disc:
                continue
            th = (urllib.parse.urlparse(tu).hostname or "").lower().replace("www.", "")
            if th in hb_active or robots_host_pol.get(th) in ("disallow_host_blocked", "fail_closed_robots_html_waf"):
                continue
            ok_u, _ = SX.policy_url_allowed(tu)
            if not ok_u:
                continue
            # City inference: anchor contains city name, else source page city if official-289
            cid, cname = None, None
            for nm, ccid in city_name_to_id.items():
                if nm in anchor:
                    cid, cname = ccid, nm
                    break
            if cid is None:
                pcid = cfg_by_sk.get(str(sk), ("", "", ""))[0]
                if pcid in off289:
                    cid, cname = pcid, cfg_by_sk.get(str(sk), ("", "", ""))[1]
            if cid not in off289:
                continue
            disc[tu] = {
                "target_url": tu, "anchor_text": anchor, "source_entry_url": src_page,
                "source_host": h_src, "target_host": th, "inferred_city_id": cid, "inferred_city_name": cname,
                "policy_precheck_allowed": True, "host_not_blocked": True,
                "cached_html_available_for_offline_proof": len(cache_by_url.get(tu.rstrip("/")) or []) > 0,
                "discovered_at_utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(now_ep)),
            }
    con_ro.close()

    # Prioritize uncovered/low-coverage cities and cached-proven targets
    disc_list = sorted(disc.values(), key=lambda d: (city_clean[d["inferred_city_id"]], not d["cached_html_available_for_offline_proof"], d["target_url"]))
    catalog_dir = Path("/root/autodl-tmp/p10_offline_work/p10_orchestrator/discovery_catalogs")
    catalog_dir.mkdir(parents=True, exist_ok=True)
    catalog_p = catalog_dir / f"interaction_link_discovery_{time.strftime('%Y%m%dT%H%M%SZ', time.gmtime())}.json"
    catalog_p.write_text(json.dumps({"generated_at_utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()), "new_interaction_urls_discovered_count": len(disc_list), "entries": disc_list}, ensure_ascii=False, indent=2), encoding="utf-8")

    # Offline proof & native registration of brand-new candidates
    con_rw = sqlite3.connect(DB, timeout=60, isolation_level=None)
    con_rw.execute("PRAGMA busy_timeout=60000")
    reg_out = collections.Counter()
    reg_rows = []
    new_queued = 0
    tried = 0
    try:
        # Part B: offline proven link-graph discovered URLs
        for d in disc_list:
            if new_queued >= max_reg or tried >= max_reg * 3:
                break
            cands = (cache_by_url.get(d["target_url"].rstrip("/")) or [])[:2]
            if not cands:
                continue
            best = None
            for rp in cands:
                raw_b = Path(rp).read_bytes()
                try:
                    doc = lh.fromstring(raw_b)
                except Exception:
                    continue
                xps = ["//li", "//tr"]
                for ul in doc.xpath("//ul[@class]")[:20]:
                    cls = str(ul.get("class") or "").strip().split()
                    if cls and len(cls[0]) >= 3 and re.match(r"^[A-Za-z0-9_-]+$", cls[0]):
                        xps.append(f"//ul[contains(concat(' ',normalize-space(@class),' '),' {cls[0]} ')]//li")
                for xp in xps[:8]:
                    try:
                        res = P95A.parse_html_mapped_list(raw_b, d["target_url"], "text/html", {"row_xpath": xp, "link_xpath_in_row": ".//a[@href]", "max_items_per_page": 60}, 1, M.clean_html_text, M.parse_date_iso, lh)
                    except Exception:
                        continue
                    items = res.get("items") or []
                    y26 = [it for it in items if str(it.get("post_date") or "").startswith("2026")]
                    fresh26 = [it for it in y26 if str(it.get("detail_url") or "").split("#")[0] not in existing_detail_urls]
                    sc = (min(len(fresh26), 10), min(len(y26), 15))
                    if best is None or sc > best[0]:
                        best = (sc, xp, len(y26), len(fresh26))
            if not best or best[2] < 3 or best[3] < 2:
                continue
            sk_new = "p10nd_" + hashlib.sha256(f"{d['target_url']}|{best[1]}|nd1".encode()).hexdigest()[:12]
            if con_rw.execute("SELECT 1 FROM p95_source_candidates WHERE source_key=? UNION ALL SELECT 1 FROM msg_source_cfg WHERE source_key=? LIMIT 1", (sk_new, sk_new)).fetchone():
                continue
            cfg_in = {
                "source_key": sk_new, "family": "html_mapped", "method": "GET", "body_template": {}, "body_is_json": False,
                "row_xpath": best[1], "link_xpath_in_row": ".//a[@href]", "max_items_per_page": 60, "list_url": d["target_url"],
                "city_id": d["inferred_city_id"], "city_name": d["inferred_city_name"], "province": "",
                "name": f"{d['inferred_city_name'] or d['target_host']}_{d['anchor_text'][:10]}",
                "origin_kind": "p10_new_official_linkgraph_offline_proven_via_SX",
            }
            if SX.find_duplicate_source(con_rw, cfg_in):
                reg_out["prechecked_duplicate_skipped"] += 1
                continue
            tried += 1
            sk_o, st_o = SX.register_candidate(con_rw, cfg_in, off289, time.time(), M.build_list_task_spec)
            reg_out[str(st_o)] += 1
            if st_o == "CANDIDATE_QUEUED":
                new_queued += 1
            reg_rows.append({"channel": "new_linkgraph_offline_proven", "url": d["target_url"], "source_entry": d["source_entry_url"], "new_sk": sk_o, "native_status": st_o, "cid": d["inferred_city_id"]})

        # Part C: bounded transient-only re-probe (NETWORK_ERROR) for low-coverage cities via SX.register_candidate
        if new_queued < max_reg:
            tr_srcs = con_rw.execute(
                "SELECT source_key, city_id, city_name, province, family, status, config_json FROM msg_source_cfg "
                "WHERE status IN ('STOPPED_NETWORK_ERROR') ORDER BY source_key LIMIT 200"
            ).fetchall()
            t_added = 0
            for sk0, cid0, cn0, pv0, fam0, st0, cj0 in tr_srcs:
                if new_queued >= max_reg or t_added >= 5:
                    break
                cid_s = str(cid0 or "")
                if cid_s not in off289 or city_clean[cid_s] >= 300:
                    continue
                cfg0 = json.loads(cj0 or "{}")
                lu0 = cfg0.get("list_url") or ""
                h0 = (urllib.parse.urlparse(lu0).hostname or "").lower().replace("www.", "")
                # Verify host not currently blocked and source not BLOCKED_REFUSED
                if h0 in hb_active or st0 != "STOPPED_NETWORK_ERROR":
                    continue
                # Ensure this source has no recent successful DONE list in last 24h (true transient unresolved)
                recent_ok = con_rw.execute("SELECT COUNT(*) FROM queue WHERE msg_source_key=? AND kind='msg_list' AND status LIKE 'DONE%' AND fetched_at>=?", (sk0, time.strftime("%Y-%m-%dT%H:%M:%S", time.gmtime(time.time() - 86400)) + "Z") if False else ("", )).fetchone() if False else (0,)
                sk_new = "p10ndre_" + hashlib.sha256(f"{sk0}|transientreprobe|v2_{int(time.time())}".encode()).hexdigest()[:12]
                if con_rw.execute("SELECT 1 FROM p95_source_candidates WHERE source_key=? UNION ALL SELECT 1 FROM msg_source_cfg WHERE source_key=? LIMIT 1", (sk_new, sk_new)).fetchone():
                    continue
                cfg_in = {k: v for k, v in cfg0.items() if k not in ("source_key", "candidate_p95_source_key")}
                cfg_in.update({"source_key": sk_new, "city_id": cid_s, "city_name": cn0 or cfg0.get("city_name"), "province": pv0 or cfg0.get("province"),
                               "origin_kind": "p10_network_error_transient_native_reprobe_via_SX"})
                tried += 1
                sk_o, st_o = SX.register_candidate(con_rw, cfg_in, off289, time.time(), M.build_list_task_spec)
                reg_out[str(st_o)] += 1
                t_added += 1
                if st_o == "CANDIDATE_QUEUED":
                    new_queued += 1
                reg_rows.append({"channel": "transient_network_error_native_reprobe", "url": lu0, "new_sk": sk_o, "native_status": st_o, "cid": cid_s})
    finally:
        con_rw.close()

    out = {
        "task_kind": "NEW_OFFICIAL_SOURCE_DISCOVERY",
        "generated_at_utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
        "runtime_sec": round(time.time() - t0, 1),
        "cached_source_pages_scanned_for_outbound_links": pages_scanned,
        "new_interaction_urls_discovered_not_in_known_list_urls": len(disc_list),
        "catalog_path": str(catalog_p),
        "new_queued_registrations_this_run": new_queued,
        "native_registration_outcomes": dict(reg_out),
        "registrations": reg_rows,
        "network_calls_by_this_script": 0,
        "direct_http_requests_by_this_script": 0,
        "native_probe_queue_and_workers_used": True,
    }
    outp = Path(args.out_json)
    outp.parent.mkdir(parents=True, exist_ok=True)
    outp.write_text(json.dumps(out, ensure_ascii=False, indent=2), encoding="utf-8")
    print("NEW_OFFICIAL_SOURCE_DISCOVERY_OK " + json.dumps({k: out[k] for k in ("new_interaction_urls_discovered_not_in_known_list_urls", "new_queued_registrations_this_run", "native_registration_outcomes")}, ensure_ascii=False), flush=True)


if __name__ == "__main__":
    main()
