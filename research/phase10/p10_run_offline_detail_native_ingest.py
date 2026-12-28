import json, sqlite3, sys, time
from pathlib import Path

sys.path.insert(0, "/ssd/rads_phase91/deep_code")
import p10_ds_consumption_prep as _DS
_DS._init_privacy_scanner()
import p92_message_collector as M

DB = "/ssd/rads_phase91/online_crawl/crawl_state.sqlite"
WORK = Path("/ssd/rads_phase91/online_crawl")
city_meta = json.loads(Path("/ssd/rads_phase91/deep_code/city289_meta.json").read_text(encoding="utf-8"))
today_bj = time.strftime("%Y-%m-%d", time.gmtime(time.time() + 8 * 3600))


def clean_2026_snapshot(con):
    n = con.execute("SELECT COUNT(*) FROM msg_records WHERE in_clean_candidates=1 AND in_historical=0 AND post_date>='2026-01-01' AND post_date<=?", (today_bj,)).fetchone()[0]
    h2 = con.execute("SELECT COUNT(*) FROM msg_records WHERE in_clean_candidates=1 AND in_historical=0 AND post_date>='2026-07-01' AND post_date<=?", (today_bj,)).fetchone()[0]
    q4 = con.execute("SELECT COUNT(*) FROM msg_records WHERE in_clean_candidates=1 AND in_historical=0 AND post_date>='2026-10-01' AND post_date<=?", (today_bj,)).fetchone()[0]
    c289 = {r[0] for r in con.execute("SELECT DISTINCT city_id FROM msg_records WHERE in_clean_candidates=1 AND in_historical=0 AND post_date>='2026-01-01' AND post_date<=? AND city_id IS NOT NULL", (today_bj,)).fetchall() if str(r[0]) in city_meta}
    return {"clean_nonhist_2026": n, "h2_2026": h2, "q4_2026": q4, "cities_in_official_289": len(c289), "all_msg_records_rows": con.execute("SELECT COUNT(*) FROM msg_records").fetchone()[0]}


def main():
    t0 = time.time()
    con_ro = sqlite3.connect(f"file:{DB}?mode=ro", uri=True, timeout=60)
    before = clean_2026_snapshot(con_ro)
    mr_urls = {r[0] for r in con_ro.execute("SELECT detail_url FROM msg_records WHERE detail_url IS NOT NULL")}
    rows = con_ro.execute("""
        SELECT q.msg_source_key, q.req_url, q.final_url, q.raw_path, m.family, m.config_json, m.city_name, m.province
        FROM queue q JOIN msg_source_cfg m ON m.source_key = q.msg_source_key
        WHERE q.kind='msg_detail' AND q.http_status=200 AND q.raw_path LIKE '%.html'
    """).fetchall()
    con_ro.close()

    cfg_cache = {}
    by_sk = {}
    for sk, ru, fu, rp, fam, cfg_s, scn, spv in rows:
        url = fu or ru or ""
        if not Path(rp).is_file() or (url in mr_urls or ru in mr_urls):
            continue
        if sk not in cfg_cache:
            try: cfg_cache[sk] = json.loads(cfg_s or "{}")
            except Exception: cfg_cache[sk] = {}
        cfg = cfg_cache[sk]
        b = Path(rp).read_bytes()
        try:
            d = M.parse_family_detail(fam, b, fu or ru, "text/html", cfg, {})
        except Exception:
            continue
        body = (d.get("body") or "").strip()
        pd_s = str(d.get("post_date") or "")[:10]
        if len(body) < 10 or not ("2026-01-01" <= pd_s <= today_bj):
            continue
        item = {
            "title": d.get("title") or "",
            "body": body,
            "reply": d.get("reply") or "",
            "dept": d.get("dept") or "",
            "category": d.get("category") or "",
            "post_date": pd_s,
            "reply_date": d.get("reply_date"),
            "detail_url": d.get("detail_url") or url,
            "source_url": d.get("source_url") or fu or ru,
            "external_id": d.get("external_id") or "",
            "city_name": d.get("city_name") or scn,
            "province": d.get("province") or spv,
        }
        by_sk.setdefault((sk, fam, json.dumps(cfg, sort_keys=True)), []).append(item)

    con_rw = sqlite3.connect(DB, timeout=60)
    con_rw.execute("PRAGMA busy_timeout=60000")
    m_ext = M.MessageExtension(con_rw, WORK, city_meta)
    # Check hi path exists else pass explicit existing index
    from collection.phase9.hashes import HistoricalHashIndex
    if not m_ext.hi.content_date is not None and m_ext.hi.content_date.size > 0:
        m_ext._hi = HistoricalHashIndex(Path("/root/autodl-tmp/p93_persistent/ssd/rads_phase90/reference/historical_index_v2"))

    agg = {"new_clean": 0, "new_clean_2026": 0, "updated_existing": 0, "hist_dup": 0, "pii_quar": 0, "skipped_tiny_or_nodate": 0, "page_hist_dup": 0, "page_pii_quar": 0, "dup_dedup_logged": 0, "calls": 0}
    total_items_fed = 0
    try:
        for (sk, fam, cfg_json), items in by_sk.items():
            cfg = json.loads(cfg_json)
            for i in range(0, len(items), 50):
                chunk = items[i:i+50]
                st = m_ext.ingest_items(chunk, sk, cfg, False)
                total_items_fed += len(chunk)
                agg["calls"] += 1
                for k in agg:
                    if k != "calls":
                        agg[k] = int(agg[k]) + int(st.get(k, 0) or 0)
    finally:
        con_rw.close()

    con_ro2 = sqlite3.connect(f"file:{DB}?mode=ro", uri=True, timeout=60)
    after = clean_2026_snapshot(con_ro2)
    con_ro2.close()
    res = {
        "generated_at_utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
        "network_calls": 0,
        "runtime_sec": round(time.time() - t0, 1),
        "native_method": "p92_message_collector.MessageExtension.ingest_items(is_list=False) with production city289_meta.json and HistoricalHashIndex",
        "candidate_items_extracted_offline_from_cached_2026_details": total_items_fed,
        "native_ingest_aggregate_stats": agg,
        "before_clean_nonhist_2026": before,
        "after_clean_nonhist_2026": after,
        "delta_clean_nonhist_2026": {k: after[k] - before[k] for k in before},
    }
    out_p = Path("/root/autodl-tmp/p10_offline_work/offline_detail_native_ingest_result.json")
    out_p.write_text(json.dumps(res, ensure_ascii=False, indent=2), encoding="utf-8")
    print(json.dumps(res, ensure_ascii=False, indent=2), flush=True)


if __name__ == "__main__":
    main()
