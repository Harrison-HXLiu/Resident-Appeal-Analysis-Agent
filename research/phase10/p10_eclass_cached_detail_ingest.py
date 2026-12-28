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


def snap(con):
    n = con.execute("SELECT COUNT(*) FROM msg_records WHERE in_clean_candidates=1 AND in_historical=0 AND post_date>='2026-01-01' AND post_date<=?", (today_bj,)).fetchone()[0]
    h2 = con.execute("SELECT COUNT(*) FROM msg_records WHERE in_clean_candidates=1 AND in_historical=0 AND post_date>='2026-07-01' AND post_date<=?", (today_bj,)).fetchone()[0]
    q4 = con.execute("SELECT COUNT(*) FROM msg_records WHERE in_clean_candidates=1 AND in_historical=0 AND post_date>='2026-10-01' AND post_date<=?", (today_bj,)).fetchone()[0]
    c289 = {str(r[0]) for r in con.execute("SELECT DISTINCT city_id FROM msg_records WHERE in_clean_candidates=1 AND in_historical=0 AND post_date>='2026-01-01' AND post_date<=? AND city_id IS NOT NULL", (today_bj,)).fetchall() if str(r[0]) in city_meta}
    return {"clean_nonhist_2026": n, "h2_2026": h2, "q4_2026": q4, "official_289_cities": len(c289)}


def main():
    audit = json.load(open("/root/autodl-tmp/p10_offline_work/subagent_82_lifecycle_and_dedupe_audit.json"))
    fix_by_sk = {}
    for x in audit["task1_ledger_87"]:
        fp = x.get("suggested_fix_params_offline_only") or {}
        if fp.get("detail_xpath_map") and fp.get("_offline_verified_metrics", {}).get("detail_map_fix_ok_samples", 0) >= 2:
            fix_by_sk[x["source_key"]] = fp

    con_ro = sqlite3.connect(f"file:{DB}?mode=ro", uri=True, timeout=60)
    before = snap(con_ro)
    rows = con_ro.execute("SELECT msg_source_key, req_url, final_url, raw_path FROM queue WHERE kind='msg_detail' AND http_status=200 AND raw_path LIKE '%.html'").fetchall()
    con_ro.close()

    items_by_sk = {}
    parsed_stats = {"parsed_total": 0, "body_ok": 0, "date_ok_2026": 0}
    for sk, ru, fu, rp in rows:
        if sk not in fix_by_sk or not Path(rp).is_file():
            continue
        fp = fix_by_sk[sk]
        cfg_d = {"family": "html_mapped", "detail_xpath_map": fp["detail_xpath_map"], "detail_date_regex": fp.get("detail_date_regex"), "detail_reply_regex": fp.get("detail_reply_regex")}
        b = Path(rp).read_bytes()
        try:
            d = M.parse_family_detail("html_mapped", b, fu or ru, "text/html", cfg_d, {})
        except Exception:
            continue
        parsed_stats["parsed_total"] += 1
        body = (d.get("body") or "").strip()
        if len(body) < 15:
            continue
        parsed_stats["body_ok"] += 1
        pd_s = str(d.get("post_date") or "")[:10]
        if not ("2026-01-01" <= pd_s <= today_bj):
            continue
        parsed_stats["date_ok_2026"] += 1
        items_by_sk.setdefault(sk, []).append({
            "title": d.get("title") or "", "body": body, "reply": d.get("reply") or "",
            "dept": d.get("dept") or "", "post_date": pd_s, "reply_date": d.get("reply_date"),
            "detail_url": d.get("detail_url") or fu or ru, "source_url": fu or ru,
            "external_id": d.get("external_id") or "", "city_name": fp.get("city_name"), "province": fp.get("province"),
        })

    con_rw = sqlite3.connect(DB, timeout=60)
    con_rw.execute("PRAGMA busy_timeout=60000")
    m_ext = M.MessageExtension(con_rw, WORK, city_meta)
    agg = {"new_clean": 0, "new_clean_2026": 0, "hist_dup": 0, "pii_quar": 0, "page_hist_dup": 0, "page_pii_quar": 0, "skipped_tiny_or_nodate": 0}
    fed = 0
    try:
        for sk, items in items_by_sk.items():
            for i in range(0, len(items), 50):
                st = m_ext.ingest_items(items[i:i+50], sk, fix_by_sk[sk], False)
                fed += len(items[i:i+50])
                for k in agg:
                    agg[k] += int(st.get(k, 0) or 0)
    finally:
        con_rw.close()

    con2 = sqlite3.connect(f"file:{DB}?mode=ro", uri=True, timeout=60)
    after = snap(con2)
    con2.close()
    out = {
        "generated_at_utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
        "network_calls": 0,
        "sources_with_verified_detail_xpath": len(fix_by_sk),
        "offline_parse_stats": parsed_stats,
        "items_fed_to_native_ingest": fed,
        "native_ingest_stats": agg,
        "before": before, "after": after,
        "delta": {k: after[k] - before[k] for k in before},
    }
    Path("/root/autodl-tmp/p10_offline_work/p10_eclass_cached_detail_ingest_result.json").write_text(json.dumps(out, ensure_ascii=False, indent=2), encoding="utf-8")
    print(json.dumps(out, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
