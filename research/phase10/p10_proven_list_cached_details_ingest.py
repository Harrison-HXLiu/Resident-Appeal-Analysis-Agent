#!/usr/bin/env python3
"""Offline parse cached detail HTML for URLs extracted from proven own-cache list configs, then native MessageExtension.ingest_items (0 network, 0 queue task changes)."""
import json, sqlite3, sys, time, collections
from pathlib import Path

sys.path.insert(0, "/ssd/rads_phase91/work_433_remediation")
sys.path.insert(0, "/ssd/rads_phase91/deep_code")
import p10_ds_consumption_prep as _DS
_DS._init_privacy_scanner()
if "/ssd/rads_phase92_code" not in sys.path:
    sys.path.append("/ssd/rads_phase92_code")
import p92_message_collector as M
import p95_message_adapters as P95A
import p10_433_remediation_worker as W

DB = "/ssd/rads_phase91/online_crawl/crawl_state.sqlite"
WORK = Path("/ssd/rads_phase91/online_crawl")
today_bj = time.strftime("%Y-%m-%d", time.gmtime(time.time() + 8 * 3600))


def snap(con):
    n = con.execute("SELECT COUNT(*) FROM msg_records WHERE in_clean_candidates=1 AND in_historical=0 AND post_date>='2026-01-01' AND post_date<=?", (today_bj,)).fetchone()[0]
    h2 = con.execute("SELECT COUNT(*) FROM msg_records WHERE in_clean_candidates=1 AND in_historical=0 AND post_date>='2026-07-01' AND post_date<=?", (today_bj,)).fetchone()[0]
    q4 = con.execute("SELECT COUNT(*) FROM msg_records WHERE in_clean_candidates=1 AND in_historical=0 AND post_date>='2026-10-01' AND post_date<=?", (today_bj,)).fetchone()[0]
    cids = {str(r[0]) for r in con.execute("SELECT DISTINCT city_id FROM msg_records WHERE in_clean_candidates=1 AND in_historical=0 AND post_date>='2026-01-01' AND post_date<=? AND city_id IS NOT NULL", (today_bj,)).fetchall()}
    return {"clean_nonhist_2026": n, "h2": h2, "q4": q4, "distinct_city_ids": len(cids)}


def main():
    con_ro = sqlite3.connect(f"file:{DB}?mode=ro", uri=True, timeout=60)
    before = snap(con_ro)
    city_meta = json.loads(Path("/ssd/rads_phase91/deep_code/city289_meta.json").read_text(encoding="utf-8"))
    c289 = set(city_meta.keys())

    # Map queue cached detail HTML by URL (req_url and final_url)
    q_detail_by_url = {}
    for ru, fu, rp, sk in con_ro.execute("SELECT req_url, final_url, raw_path, msg_source_key FROM queue WHERE kind='msg_detail' AND http_status=200 AND raw_path LIKE '%.html'"):
        if rp and Path(rp).is_file():
            q_detail_by_url[ru] = (rp, fu or ru, sk)
            if fu:
                q_detail_by_url[fu] = (rp, fu, sk)

    mr_urls = {r[0] for r in con_ro.execute("SELECT detail_url FROM msg_records WHERE detail_url IS NOT NULL")}

    # Get all p10cv / p10cv2 candidate configs registered by us and re-parse their own cached list HTML with their row_xpath to get exact detail URLs + cfg
    src_cfgs = {}
    for sk, cid, cn, pv, cfg_s in con_ro.execute("SELECT source_key, city_id, city_name, province, config_json FROM msg_source_cfg WHERE source_key LIKE 'p10cv_%' OR source_key LIKE 'p10cv2_%' OR source_key LIKE 'p10e2_%'"):
        try: cfg = json.loads(cfg_s or "{}")
        except Exception: cfg = {}
        src_cfgs[sk] = (cid, cn, pv, cfg)

    # Gather cached list pages per source from queue (msg_list kind) to extract detail URLs with our row_xpath
    list_pages = collections.defaultdict(list)
    for sk, ru, fu, rp in con_ro.execute("SELECT msg_source_key, req_url, final_url, raw_path FROM queue WHERE msg_source_key LIKE 'p10cv_%' OR msg_source_key LIKE 'p10cv2_%' OR msg_source_key LIKE 'p10e2_%'"):
        if sk in src_cfgs and rp and Path(rp).is_file() and str(rp).endswith((".html", ".htm")):
            list_pages[sk].append((rp, fu or ru))

    # Also map original source config by list_url to find cached list pages of original sources (where proven configs came from)
    for sk_old, cfg_s in con_ro.execute("SELECT source_key, config_json FROM msg_source_cfg WHERE status='CANDIDATE_REJECTED'"):
        try: c0 = json.loads(cfg_s or "{}")
        except Exception: continue
        # skip non-matching later
    con_ro.close()

    import lxml.html as lh
    # Parse detail URLs from each candidate's own cached list pages using its configured row_xpath
    candidate_detail_targets = {}  # detail_url -> (sk_of_cfg, cfg_used, item_fallback)
    for sk, pages in list_pages.items():
        cid, cn, pv, cfg = src_cfgs[sk]
        xp = cfg.get("row_xpath")
        if not xp:
            continue
        for rp, fu in pages[:6]:
            raw_b = Path(rp).read_bytes()
            try:
                res = P95A.parse_html_mapped_list(raw_b, fu or cfg.get("list_url") or "", "text/html", cfg, 1, M.clean_html_text, M.parse_date_iso, lh)
            except Exception:
                continue
            for it in (res.get("items") or []):
                du = str(it.get("detail_url") or "").split("#")[0]
                if du and du in q_detail_by_url and it.get("post_date"):
                    candidate_detail_targets[du] = (sk, cfg, it)

    # Offline parse cached detail HTML for targets not already in msg_records by detail_url
    fed_items = []
    parse_stats = collections.Counter()
    for du, (sk, cfg, it_fb) in candidate_detail_targets.items():
        if du in mr_urls:
            parse_stats["already_in_msg_records_detail_url"] += 1
            continue
        rp, fu, q_sk = q_detail_by_url[du]
        fam = cfg.get("family") or "html_mapped"
        b = Path(rp).read_bytes()
        try:
            d = M.parse_family_detail(fam, b, fu, "text/html", cfg, {"title": it_fb.get("title"), "post_date": it_fb.get("post_date")})
        except Exception:
            parse_stats["detail_parse_exc"] += 1
            continue
        body = (d.get("body") or "").strip()
        pd_s = str(d.get("post_date") or "")[:10]
        if len(body) < 10:
            parse_stats["detail_body_too_short"] += 1
            continue
        if not ("2026-01-01" <= pd_s <= today_bj):
            parse_stats["detail_post_date_not_2026"] += 1
            continue
        parse_stats["candidate_2026_body_ok"] += 1
        # Use a stable target source_key from an existing msg_source_cfg row (prefer sk candidate config — exists in msg_source_cfg)
        items_list = fed_items
        items_list.append((sk, {
            "title": d.get("title") or it_fb.get("title") or "",
            "body": body, "reply": d.get("reply") or "", "dept": d.get("dept") or "",
            "post_date": pd_s, "reply_date": d.get("reply_date"),
            "detail_url": du, "source_url": fu or du, "external_id": d.get("external_id") or "",
            "city_name": it_fb.get("city_name") or d.get("city_name"), "province": it_fb.get("province") or d.get("province"),
        }))

    city_meta_local = city_meta
    by_sk = collections.defaultdict(list)
    cfg_by_sk = {}
    for sk, item in fed_items:
        by_sk[sk].append(item)
        cfg_by_sk[sk] = src_cfgs[sk][3]

    con_rw = sqlite3.connect(DB, timeout=60)
    con_rw.execute("PRAGMA busy_timeout=60000")
    m_ext = M.MessageExtension(con_rw, WORK, city_meta_local)
    agg = collections.Counter()
    try:
        for sk, items in by_sk.items():
            for i in range(0, len(items), 50):
                st = m_ext.ingest_items(items[i:i+50], sk, cfg_by_sk[sk], False)
                for k, v in st.items():
                    agg[k] += int(v or 0)
    finally:
        con_rw.close()

    con2 = sqlite3.connect(f"file:{DB}?mode=ro", uri=True, timeout=60)
    after = snap(con2)
    con2.close()
    res = {
        "generated_at_utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
        "network_calls": 0,
        "matched_cached_detail_targets": len(candidate_detail_targets),
        "offline_detail_parse_stats": dict(parse_stats),
        "items_fed_to_native_ingest": len(fed_items),
        "native_ingest_stats": dict(agg),
        "before": before, "after": after,
        "delta": {k: after[k] - before[k] for k in before},
    }
    Path("/root/autodl-tmp/p10_offline_work/p10_proven_list_cached_details_ingest_result.json").write_text(json.dumps(res, ensure_ascii=False, indent=2), encoding="utf-8")
    print(json.dumps(res, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
