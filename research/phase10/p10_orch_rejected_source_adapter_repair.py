#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""Rejected/low-yield source adapter repair with offline detail-body XPath proof (0 network).

Improvements over zero-city precise XPath pass:
1) Resolves city_id even when msg_source_cfg.city_id is NULL (via config_json, candidate table,
   city289_meta exact name, excel registry unique host, or unique city name in <title>).
2) Proves detail_xpath_map['body'] offline against cached detail HTML pages of the SAME list page's
   links (or same host), rejecting boilerplate XPaths that yield identical text across pages.
   Native detail probe then parses body natively instead of skipped_tiny_or_nodate.
3) Reports real rejection-reason breakdown for zero-coverage city candidates (status + note signals).
Only registers brand-new source_keys via native SX.register_candidate. Never touches BLOCKED_REFUSED or
active-blocked hosts, never bypasses WAF/login, never alters existing live configs.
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

for pth in ("/ssd/rads_phase91/deep_code", "/ssd/rads_phase91/work_433_remediation", "/ssd/rads_phase92_code", "/home/ubuntu/rads_phase90_code_v2/data-pipeline/src"):
    if pth not in sys.path:
        sys.path.insert(0, pth)

import p92_message_collector as M  # noqa: E402
import p95_message_adapters as P95A  # noqa: E402
import p95_source_expansion as SX  # noqa: E402

DB = "/ssd/rads_phase91/online_crawl/crawl_state.sqlite"
CITY289_PARQ = "/root/autodl-tmp/rads/outputs/phase83/taxonomy_update/full_build_attr_v2/package/statistics/city.parquet"
CITY289_META = "/ssd/rads_phase91/deep_code/city289_meta.json"
PRIORITY_CITIES = {"110100", "310100", "440100", "440300", "120100", "500100", "330100", "320100", "320500", "510100", "420100"}


def cjk_len(s):
    return len(re.findall(r"[一-鿿]", s or ""))


def clean_txt(s):
    return re.sub(r"\s+", " ", str(s or "")).strip()


def norm_u(u):
    return str(u or "").strip().rstrip("/").lower()


def host_of(u):
    return (urllib.parse.urlparse(u).hostname or "").lower().replace("www.", "")


def build_city_name_maps():
    name2cid = {}
    cid2name = {}
    cid2prov = {}
    meta = json.loads(Path(CITY289_META).read_text(encoding="utf-8"))
    rows = []
    if isinstance(meta, dict):
        for k, v in meta.items():
            if isinstance(v, dict):
                cc = str(v.get("city_id") or v.get("reporting_city_id") or k)
                cn = str(v.get("city_name") or v.get("reporting_city_name") or "")
                pv = str(v.get("province") or v.get("reporting_province") or "")
                rows.append((cc, cn, pv))
            elif isinstance(v, str):
                rows.append((str(k), v, ""))
    elif isinstance(meta, list):
        for v in meta:
            if isinstance(v, dict):
                rows.append((str(v.get("city_id") or v.get("reporting_city_id")), str(v.get("city_name") or v.get("reporting_city_name") or ""), str(v.get("province") or v.get("reporting_province") or "")))
    tdf = pq.read_table(CITY289_PARQ, columns=["reporting_city_id", "reporting_city_name", "reporting_province"]).to_pylist()
    for r in tdf:
        cc, cn, pv = str(r["reporting_city_id"]), str(r["reporting_city_name"]), str(r["reporting_province"])
        rows.append((cc, cn, pv))
        name2cid[cn] = cc
        cid2name[cc] = cn
        cid2prov[cc] = pv
    for cc, cn, pv in rows:
        if cc and cn:
            name2cid.setdefault(cn, cc)
            cid2name.setdefault(cc, cn)
            cid2prov.setdefault(cc, pv)
    short2cids = collections.defaultdict(set)
    for cc, cn in cid2name.items():
        sh = re.sub(r"(市|盟|地区|自治州)$", "", cn)
        if len(sh) >= 2:
            short2cids[sh].add(cc)
    unique_short2cid = {sh: next(iter(s)) for sh, s in short2cids.items() if len(s) == 1}
    return name2cid, cid2name, cid2prov, unique_short2cid


def prove_detail_body_xpath(sample_pages):
    """sample_pages: list of (url, raw_bytes). Return (xpath, detail) or None."""
    if len(sample_pages) < 2:
        return None
    docs = []
    for u, b in sample_pages[:5]:
        try:
            docs.append((u, lh.fromstring(b)))
        except Exception:
            continue
    if len(docs) < 2:
        return None
    d0u, d0 = docs[0]
    cands = []
    seen = set()
    for nd in d0.xpath("//div | //article | //section"):
        try:
            t = clean_txt(nd.text_content())
            cjk = cjk_len(t)
            if not (30 <= cjk <= 8000):
                continue
            # innermost rich content node: no child block with >=60% of its CJK
            inner_has_rich = False
            for ch in nd.xpath(".//div | .//article | .//section"):
                cc = cjk_len(ch.text_content())
                if cc >= 0.6 * cjk and cc >= 30:
                    inner_has_rich = True
                    break
            if inner_has_rich:
                continue
            links_t = clean_txt(" ".join(a.text_content() for a in nd.xpath(".//a")))
            if links_t and cjk_len(links_t) > 0.5 * max(1, cjk):
                continue
            xp_exact = d0.getroottree().getpath(nd)
            opts = [xp_exact]
            cls = nd.get("class")
            if cls:
                c0 = str(cls).strip().split()[0]
                if len(c0) >= 3 and re.match(r"^[A-Za-z0-9_-]+$", c0) and c0.lower() not in ("content", "main", "container", "box"):
                    opts.insert(0, f"//{nd.tag}[contains(concat(' ',normalize-space(@class),' '),' {c0} ')]")
            for xp in opts:
                if xp not in seen:
                    seen.add(xp)
                    cands.append((xp, cjk))
        except Exception:
            continue
    # prioritize specific class-based xpaths, then exact paths with strong CJK
    cands.sort(key=lambda z: (0 if not z[0].startswith("/html") else 1, -z[1]))
    best = None
    for xp, _ in cands[:40]:
        texts = []
        hits = 0
        for u, doc in docs:
            try:
                ns = doc.xpath(xp)
            except Exception:
                ns = []
            got = ""
            for nd in ns:
                t = clean_txt(nd.text_content() if hasattr(nd, "text_content") else str(nd))
                if cjk_len(t) >= 20:
                    got = t
                    break
            if cjk_len(got) >= 20:
                hits += 1
                texts.append(got)
        if hits >= max(2, len(docs) - 1) and len(set(texts)) >= 2:
            # anti-boilerplate: not dominated by identical nav/footer; bodies not all extremely long (>4000 avg suggests whole page wrapper)
            avg_cjk = sum(cjk_len(t) for t in texts) / len(texts)
            if avg_cjk > 9000:
                continue
            score = (hits, 1 if len(set(texts)) == len(texts) else 0, -abs(min(avg_cjk, 1500) - 400))
            if best is None or score > best[0]:
                best = (score, xp, len(texts), round(avg_cjk, 1))
    if not best:
        return None
    xp = best[1]
    # Verify through native P95A.parse_mapped_detail on first sample
    try:
        u0, b0 = sample_pages[0][0], None
        for u, b in sample_pages:
            pass
        b_first = None
        u_first = None
        # re-find raw bytes for first doc url from sample_pages
        for u, b in sample_pages[:5]:
            if u == docs[0][0]:
                b_first, u_first = b, u
                break
        res = P95A.parse_mapped_detail(
            "html_mapped", b_first, u_first, "text/html",
            {"detail_xpath_map": {"body": xp}},
            {"post_date": "2026-01-01"},
            M.clean_html_text, M.parse_date_iso,
            lambda bb, ct: bb.decode("utf-8", errors="replace") if isinstance(bb, bytes) else str(bb),
            lambda bb, ct, explicit_map=None: {},
        )
        if cjk_len(res.get("body")) < 20:
            return None
    except Exception:
        return None
    return xp, best[2], best[3]


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--out-json", required=True)
    ap.add_argument("--max-registrations", type=int, default=24)
    args = ap.parse_args()
    t0 = time.time()
    max_reg = max(1, min(int(args.max_registrations), 40))
    now_ep = time.time()

    name2cid, cid2name, cid2prov, unique_short2cid = build_city_name_maps()
    off289 = set(cid2name.keys())

    con_ro = sqlite3.connect(f"file:{DB}?mode=ro", uri=True, timeout=60)
    con_ro.execute("PRAGMA query_only=ON")
    city_clean = collections.Counter({str(k): int(v) for k, v in con_ro.execute("SELECT city_id, COUNT(*) FROM msg_records WHERE in_clean_candidates=1 AND in_historical=0 AND post_date>='2026-01-01' AND city_id IS NOT NULL GROUP BY city_id")})

    # Rejection-reason real attribution for candidates belonging to zero-coverage cities (or all rejected candidates summary)
    cand_status_by_cid = collections.defaultdict(collections.Counter)
    reject_note_signals = collections.Counter()
    cand_rows = con_ro.execute("SELECT source_key, city_name, status, evaluation_note FROM p95_source_candidates").fetchall()
    src_last_note = {str(r[0]): str(r[1] or "") for r in con_ro.execute("SELECT source_key, last_note FROM msg_source_cfg")}
    for sk, cn, st, en in cand_rows:
        cid_r = name2cid.get(str(cn or ""), "")
        cnote = (en or "") + " " + src_last_note.get(str(sk), "")
        if cid_r in off289 and city_clean[cid_r] == 0:
            cand_status_by_cid[cid_r][str(st)] += 1
            low = cnote.lower()
            if "no_data" in str(st).lower():
                reject_note_signals["status_NO_DATA"] += 1
            if "skipped_tiny_or_nodate" in low:
                reject_note_signals["detail_skipped_tiny_or_nodate_note"] += 1
            if "pre2026" in low or "hist" in low:
                reject_note_signals["pre2026_or_historical_note"] += 1
            if "insufficient_net_clean" in str(st).lower():
                reject_note_signals["insufficient_net_clean_status"] += 1
            if "parse" in low or "error" in low:
                reject_note_signals["parse_or_error_keyword"] += 1
            if "403" in low or "waf" in low or "block" in low or "refused" in low:
                reject_note_signals["block_waf_or_refused_keyword"] += 1
            if not cnote.strip():
                reject_note_signals["empty_note"] += 1

    active_urls = set()
    cfg_info = {}
    nonrej_list_xp = set()
    for sk, st, cid, cname, prov, cj in con_ro.execute("SELECT source_key, status, city_id, city_name, province, config_json FROM msg_source_cfg"):
        c = json.loads(cj or "{}")
        lu = norm_u(c.get("list_url"))
        if st in ("PAGINATING", "EXHAUSTED_PAGES_DONE") and lu:
            active_urls.add(lu)
        cid_eff = str(cid) if cid else str(c.get("city_id") or "")
        cid_nm = cname or c.get("city_name") or ""
        cfg_info[str(sk)] = (cid_eff, cid_nm, prov or c.get("province") or "")
        if st not in ("CANDIDATE_REJECTED", "REJECTED_BY_POLICY_PRECHECK") and lu and c.get("row_xpath"):
            nonrej_list_xp.add((lu, str(c.get("row_xpath"))))

    # p95_source_candidates city_name fallback + non-rejected (list_url,row_xpath) index
    cand_cn_by_sk = {}
    for sk, cn, st, cj in con_ro.execute("SELECT source_key, city_name, status, config_json FROM p95_source_candidates"):
        cand_cn_by_sk[str(sk)] = str(cn or "")
        if st not in ("CANDIDATE_REJECTED", "DUPLICATE_OF_EXISTING"):
            cc = json.loads(cj or "{}")
            lu, xp = norm_u(cc.get("list_url")), str(cc.get("row_xpath") or "")
            if lu and xp:
                nonrej_list_xp.add((lu, xp))

    excel_url2cid = {}
    host2excel_cids = collections.defaultdict(set)
    for cc, cu, gurl, oc in con_ro.execute("SELECT city_code, candidate_url, gov_url, official_reporting_city_id FROM p10_excel_source_registry"):
        c_eff = str(oc or cc or "")
        if c_eff in off289:
            for u in (cu, gurl):
                if u:
                    excel_url2cid[norm_u(u)] = c_eff
                    host2excel_cids[host_of(u)].add(c_eff)
    host_unamb_excel = {h: next(iter(s)) for h, s in host2excel_cids.items() if len(s) == 1}

    hb_active = {str(h).lower().replace("www.", "") for h, bu in con_ro.execute("SELECT host, blocked_until_epoch FROM host_block") if h and (bu is None or float(bu) > now_ep)}
    refused_hosts = set()
    for (cj,) in con_ro.execute("SELECT config_json FROM msg_source_cfg WHERE status='BLOCKED_REFUSED'"):
        h = host_of(json.loads(cj or "{}").get("list_url") or "")
        if h:
            refused_hosts.add(h)
    robots_bad = {}
    for sh, pol in con_ro.execute("SELECT scheme_host, policy FROM robots"):
        if pol in ("disallow_host_blocked", "fail_closed_robots_html_waf"):
            robots_bad[str(sh).split("://")[-1].split("/")[0].lower().replace("www.", "")] = pol

    # Detail URL -> cached raw_path (exact link match priority)
    detail_raw_by_url = {}
    host_detail_samples = collections.defaultdict(list)
    for ru, fu, rp in con_ro.execute("SELECT req_url, final_url, raw_path FROM queue WHERE kind='msg_detail' AND http_status=200 AND raw_path IS NOT NULL"):
        if not rp or not Path(rp).is_file():
            continue
        u = str(fu or ru or "")
        un = norm_u(u)
        if un and un not in detail_raw_by_url:
            detail_raw_by_url[un] = rp
        h = host_of(u)
        if len(host_detail_samples[h]) < 10:
            host_detail_samples[h].append((u, rp))

    # Cached msg_list pages
    qrows = con_ro.execute("SELECT msg_source_key, req_url, final_url, raw_path FROM queue WHERE kind='msg_list' AND http_status=200 AND raw_path IS NOT NULL AND raw_path<>'' ORDER BY added_at DESC LIMIT 70000").fetchall()
    pages = []
    seen_lu, seen_rp = set(), set()
    skip_stats = collections.Counter()
    for sk, ru, fu, rp in qrows:
        if not rp or rp in seen_rp or not Path(rp).is_file():
            continue
        u = str(fu or ru or "").strip()
        if not u.startswith("http"):
            continue
        un = norm_u(u)
        if un in active_urls or un in seen_lu:
            skip_stats["active_or_dup_url"] += 1
            continue
        if Path(rp).suffix.lower() in (".json", ".pdf", ".xls", ".xlsx", ".doc", ".docx", ".png", ".jpg"):
            continue
        cid, cname, prov = cfg_info.get(str(sk), ("", "", ""))
        cname = cname or cand_cn_by_sk.get(str(sk), "")
        cid_cand = cid if cid in off289 else ""
        # fallback chain below
        if not cid_cand:
            cid_cand = name2cid.get(cname, "")
        if not cid_cand:
            cid_cand = excel_url2cid.get(un, "") or host_unamb_excel.get(host_of(u), "")
        if not cid_cand:
            skip_stats["city_unresolved_precheck"] += 1
            # still allow if <title> resolves; keep with cid="" temporarily only if title resolves fast
        h = host_of(u)
        if not h or h in hb_active or h in refused_hosts or h in robots_bad:
            skip_stats["blocked_host"] += 1
            continue
        ok_u, _ = SX.policy_url_allowed(u)
        if not ok_u:
            skip_stats["policy_disallowed"] += 1
            continue
        seen_lu.add(un)
        seen_rp.add(rp)
        pages.append((0 if city_clean[cid_cand] == 0 else 1, city_clean[cid_cand], cid_cand in PRIORITY_CITIES, u, rp, cid_cand, cname, prov, str(sk)))
    con_ro.close()

    pages.sort(key=lambda x: (0 if x[5] not in off289 else (0 if x[1] == 0 else 1 if x[1] < 150 else 2), 0 if x[2] else 1, x[1], x[3]))
    pages = pages[:3500]

    proven = []
    title_city_fallback_used = 0
    detail_xpath_proven_count = 0
    for _, _, is_pri, u, rp, cid_cand, cname, prov, sk0 in pages:
        try:
            b = Path(rp).read_bytes()
            if len(b) < 800:
                continue
            doc = lh.fromstring(b)
        except Exception:
            continue
        txt_head = b[:120000].decode("utf-8", errors="ignore")
        if "2026" not in txt_head:
            continue
        cid = cid_cand
        if cid not in off289:
            title_txt = " ".join(t for t in doc.xpath("//title/text()"))
            hit = {cc for sh, cc in unique_short2cid.items() if sh in title_txt}
            if len(hit) == 1:
                cid = next(iter(hit))
                title_city_fallback_used += 1
            else:
                continue
        cname = cid2name.get(cid, cname or cid)
        prov = cid2prov.get(cid, prov or "")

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

        best = None
        for xp in xps[:26]:
            if (norm_u(u), xp) in nonrej_list_xp:
                continue
            try:
                res = P95A.parse_html_mapped_list(b, u, "text/html", {"row_xpath": xp, "link_xpath_in_row": ".//a[@href]", "max_items_per_page": 60}, 1, M.clean_html_text, M.parse_date_iso, lh)
            except Exception:
                continue
            items = res.get("items") or []
            dated = [it for it in items if it.get("post_date") and re.match(r"^20\d{2}-\d{2}-\d{2}$", str(it.get("post_date")))]
            y26 = [it for it in dated if str(it.get("post_date")).startswith("2026")]
            if len(y26) < 3:
                continue
            cleanliness = len(y26) / max(1, len(items))
            if cleanliness < 0.6:
                continue
            # Try offline detail body XPath proof using exact linked detail pages cached on disk
            sample_pairs = []
            for it in dated[:40]:
                du = str(it.get("detail_url") or "").split("#")[0]
                rp_d = detail_raw_by_url.get(norm_u(du))
                if rp_d and Path(rp_d).is_file():
                    try:
                        rb = Path(rp_d).read_bytes()
                        if 3000 <= len(rb) <= 600000:
                            sample_pairs.append((du, rb))
                    except Exception:
                        pass
                if len(sample_pairs) >= 5:
                    break
            sample_mode = "exact_list_links"
            if len(sample_pairs) < 2:
                sample_mode = "same_host_detail_pages"
                sample_pairs = []
                for du, drp in host_detail_samples.get(host_of(u), [])[:5]:
                    try:
                        rb = Path(drp).read_bytes()
                        if 3000 <= len(rb) <= 600000:
                            sample_pairs.append((du, rb))
                    except Exception:
                        pass
            body_xp = None
            dp_info = None
            if len(sample_pairs) >= 2:
                pr = prove_detail_body_xpath(sample_pairs)
                if pr:
                    body_xp, hits_n, avg_cjk = pr
                    dp_info = {"detail_xpath_hits_samples": hits_n, "detail_xpath_avg_cjk": avg_cjk, "detail_sample_mode": sample_mode, "detail_samples_available": len(sample_pairs)}
            score = (1 if body_xp else 0, cleanliness, min(len(y26), 30))
            if best is None or score > best[0]:
                best = (score, xp, len(items), len(y26), body_xp, dp_info)
        if best:
            if best[4]:
                detail_xpath_proven_count += 1
            proven.append({"u": u, "cid": cid, "cname": cname, "prov": prov, "xp": best[1], "items_n": best[2], "y26_n": best[3], "body_xp": best[4], "dp_info": best[5]})

    proven.sort(key=lambda p: (city_clean[p["cid"]], 0 if p["body_xp"] else 1, -p["y26_n"]))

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
            if city_reg_count[p["cid"]] >= 2:
                continue
            ver = "bodyxp2" if p["body_xp"] else "precisexp2"
            sk_new = "p10rp_" + hashlib.sha256(f"{p['u']}|{p['xp']}|{p['body_xp'] or ''}|{ver}".encode()).hexdigest()[:12]
            if con_rw.execute("SELECT 1 FROM p95_source_candidates WHERE source_key=? UNION ALL SELECT 1 FROM msg_source_cfg WHERE source_key=? LIMIT 1", (sk_new, sk_new)).fetchone():
                continue
            cfg_in = {
                "source_key": sk_new, "family": "html_mapped", "method": "GET", "body_template": {}, "body_is_json": False,
                "row_xpath": p["xp"], "link_xpath_in_row": ".//a[@href]", "max_items_per_page": 60,
                "list_url": p["u"], "city_id": p["cid"], "city_name": p["cname"], "province": p["prov"],
                "name": f"{p['cname']}_适配修复精确列表",
                "origin_kind": "p10_orch_rejected_source_adapter_repair_with_detail_xpath",
            }
            if p["body_xp"]:
                cfg_in["detail_xpath_map"] = {"body": p["body_xp"]}
            if SX.find_duplicate_source(con_rw, cfg_in):
                reg_out["prechecked_duplicate_skipped"] += 1
                continue
            attempted += 1
            sk_o, st_o = SX.register_candidate(con_rw, cfg_in, off289, time.time(), M.build_list_task_spec)
            reg_out[str(st_o)] += 1
            if st_o == "CANDIDATE_QUEUED":
                new_queued += 1
                city_reg_count[p["cid"]] += 1
            reg_rows.append({
                "url": p["u"], "new_sk": sk_o, "native_status": st_o, "cid": p["cid"], "city_name": p["cname"], "city_clean_2026_before": city_clean[p["cid"]],
                "offline_y26_on_page": p["y26_n"], "row_xpath": p["xp"], "detail_body_xpath_proven": p["body_xp"], "detail_proof_info": p["dp_info"],
            })
    finally:
        con_rw.close()

    out = {
        "task_kind": "REJECTED_SOURCE_ADAPTER_REPAIR",
        "generated_at_utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
        "runtime_sec": round(time.time() - t0, 1),
        "zero_coverage_city_candidate_rejection_reason_summary": {
            "zero_coverage_cities_with_candidate_rows": len(cand_status_by_cid),
            "candidate_status_counts_across_zero_cities": dict(sorted(collections.Counter({k: sum(c[k] for c in cand_status_by_cid.values()) for k in {kk for c in cand_status_by_cid.values() for kk in c}}).items())),
            "note_keyword_signal_counts": dict(reject_note_signals.most_common(20)),
        },
        "cached_list_pages_considered_after_host_filters": len(pages),
        "skip_stats": dict(skip_stats),
        "title_city_name_fallback_resolutions": title_city_fallback_used,
        "offline_proven_list_pages": len(proven),
        "offline_proven_distinct_cities": len({p["cid"] for p in proven}),
        "offline_proven_pages_with_detail_body_xpath": detail_xpath_proven_count,
        "new_queued_registrations_this_run": new_queued,
        "native_registration_outcomes": dict(reg_out),
        "registrations": reg_rows,
        "network_calls_by_this_script": 0,
        "direct_http_requests_by_this_script": 0,
        "rate_limits_or_robots_modified": False,
        "blocked_refused_hosts_touched": False,
    }
    outp = Path(args.out_json)
    outp.parent.mkdir(parents=True, exist_ok=True)
    outp.write_text(json.dumps(out, ensure_ascii=False, indent=2), encoding="utf-8")
    print("REJECTED_SOURCE_ADAPTER_REPAIR_OK " + json.dumps({k: out[k] for k in ("offline_proven_list_pages", "offline_proven_distinct_cities", "offline_proven_pages_with_detail_body_xpath", "new_queued_registrations_this_run", "native_registration_outcomes", "runtime_sec")}, ensure_ascii=False), flush=True)


if __name__ == "__main__":
    main()
