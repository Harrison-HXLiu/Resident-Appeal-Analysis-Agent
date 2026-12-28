#!/usr/bin/env python3
"""Offline Trafilatura body fallback on cached msg_detail pages (body only; native/meta dates), then native MessageExtension.ingest_items. 0 network."""
import collections
import json
import multiprocessing as mp
import re
import sqlite3
import sys
import time
from pathlib import Path

sys.path.insert(0, "/ssd/rads_phase91/work_433_remediation")
sys.path.insert(0, "/ssd/rads_phase91/deep_code")
import p10_ds_consumption_prep as _DS
_DS._init_privacy_scanner()
import p92_message_collector as M  # noqa: E402

DB = "/ssd/rads_phase91/online_crawl/crawl_state.sqlite"
WORK = Path("/ssd/rads_phase91/online_crawl")
today_bj = time.strftime("%Y-%m-%d", time.gmtime(time.time() + 8 * 3600))

TRAF = None


def init_w():
    global TRAF
    import trafilatura
    TRAF = trafilatura


def parse_one(row):
    sk, ru, fu, rp, fam, cfg = row
    try:
        import p92_message_collector as M
        b = Path(rp).read_bytes()
        d = M.parse_family_detail(fam, b, fu or ru, "text/html", cfg, {})
    except Exception:
        d = {}
    body = (d.get("body") or "").strip()
    pd_s = str(d.get("post_date") or "")[:10]
    used_traf = False
    if len(body) < 15:
        try:
            t_txt = TRAF.extract(b, output_format="txt", include_comments=False, include_tables=False, include_links=False, deduplicate=True) or ""
        except Exception:
            t_txt = ""
        cjk = len(re.findall(r"[\u4e00-\u9fff]", t_txt))
        if 20 <= cjk <= 6000:
            body = t_txt.strip()
            used_traf = True
    # Date fallback from meta tags ONLY if native date missing/invalid (strict YYYY-MM-DD pattern in meta)
    if not (re.match(r"^20\d{2}-\d{2}-\d{2}$", pd_s) and "2026-01-01" <= pd_s <= today_bj):
        b_head = b[:40000].decode("utf-8", "ignore")
        for m in re.finditer(r'<meta[^>]+(?:name|property)=["\'](?:publishdate|pubdate|publish_date|date|article:published_time|firstpublishedtime|pubtime)["\'][^>]*>', b_head, re.I):
            tag = m.group(0)
            dm = re.search(r"content=[\"'](20\d{2}[-/.年]\d{1,2}[-/.月]\d{1,2})[\"']", tag, re.I)
            if dm:
                import p92_message_collector as M
                cand = M.parse_date_iso(dm.group(1))
                if cand and "2026-01-01" <= str(cand)[:10] <= today_bj:
                    pd_s = str(cand)[:10]
                    break
    if len(body) < 15 or not ("2026-01-01" <= pd_s <= today_bj):
        return None
    return (sk, {
        "title": d.get("title") or "", "body": body, "reply": d.get("reply") or "",
        "dept": d.get("dept") or "", "post_date": pd_s, "reply_date": d.get("reply_date"),
        "detail_url": fu or ru, "source_url": fu or ru, "external_id": d.get("external_id") or "",
        "city_name": cfg.get("city_name"), "province": cfg.get("province"),
    }, used_traf)


def snap(con, c289):
    n = con.execute("SELECT COUNT(*) FROM msg_records WHERE in_clean_candidates=1 AND in_historical=0 AND post_date>='2026-01-01' AND post_date<=?", (today_bj,)).fetchone()[0]
    h2 = con.execute("SELECT COUNT(*) FROM msg_records WHERE in_clean_candidates=1 AND in_historical=0 AND post_date>='2026-07-01' AND post_date<=?", (today_bj,)).fetchone()[0]
    q4 = con.execute("SELECT COUNT(*) FROM msg_records WHERE in_clean_candidates=1 AND in_historical=0 AND post_date>='2026-10-01' AND post_date<=?", (today_bj,)).fetchone()[0]
    cids = {str(r[0]) for r in con.execute("SELECT DISTINCT city_id FROM msg_records WHERE in_clean_candidates=1 AND in_historical=0 AND post_date>='2026-01-01' AND post_date<=? AND city_id IS NOT NULL", (today_bj,)).fetchall()}
    return {"clean_nonhist_2026": n, "h2": h2, "q4": q4, "official_289_cities": len(cids & c289)}


def main():
    t0 = time.time()
    init_w()
    con_ro = sqlite3.connect(f"file:{DB}?mode=ro", uri=True, timeout=60)
    c289 = {str(r[0]) for r in con_ro.execute("SELECT DISTINCT reporting_city_id FROM msg_records WHERE reporting_city_id IS NOT NULL LIMIT 0")} if False else None
    import pyarrow.parquet as pq
    c289 = {str(x) for x in pq.read_table("/root/autodl-tmp/rads/outputs/phase83/taxonomy_update/full_build_attr_v2/package/statistics/city.parquet", columns=["reporting_city_id"]).to_pandas()["reporting_city_id"]}
    before = snap(con_ro, c289)
    mr_urls = {r[0] for r in con_ro.execute("SELECT detail_url FROM msg_records WHERE detail_url IS NOT NULL")}
    rows_q = con_ro.execute("""
        SELECT q.msg_source_key, q.req_url, q.final_url, q.raw_path, m.family, m.config_json, m.city_id, m.city_name
        FROM queue q JOIN msg_source_cfg m ON m.source_key = q.msg_source_key
        WHERE q.kind='msg_detail' AND q.http_status=200 AND q.raw_path LIKE '%.html'
    """).fetchall()
    con_ro.close()

    todo = []
    seen_urls = set()
    include_recorded = "--include-recorded" in sys.argv
    for sk, ru, fu, rp, fam, cfg_s, cid_m, cn_m in rows_q:
        u = fu or ru
        if (not include_recorded and (u in mr_urls or ru in mr_urls)) or u in seen_urls or not Path(rp).is_file():
            continue
        seen_urls.add(u)
        try: cfg = json.loads(cfg_s or "{}")
        except Exception: cfg = {}
        # Prefer source-level city name from msg_source_cfg if cfg city_name null
        if cn_m and not cfg.get("city_name"):
            cfg["city_name"] = cn_m
        todo.append((sk, ru, fu, rp, fam, cfg))

    parsed_items = []
    used_traf_n = 0
    with mp.Pool(4, initializer=init_w) as pool:
        for res in pool.imap_unordered(parse_one, todo, chunksize=100):
            if res is not None:
                sk, item, ut = res
                parsed_items.append((sk, item))
                if ut:
                    used_traf_n += 1

    city_meta = json.loads(Path("/ssd/rads_phase91/deep_code/city289_meta.json").read_text(encoding="utf-8"))
    cfg_by_sk = {sk: cfg for sk, _, _, _, _, cfg in todo}
    by_sk = collections.defaultdict(list)
    for sk, it in parsed_items:
        by_sk[sk].append(it)

    con_rw = sqlite3.connect(DB, timeout=60)
    con_rw.execute("PRAGMA busy_timeout=60000")
    m_ext = M.MessageExtension(con_rw, WORK, city_meta)
    agg = collections.Counter()
    fed = 0
    try:
        for sk, items in by_sk.items():
            for i in range(0, len(items), 50):
                st = m_ext.ingest_items(items[i:i+50], sk, cfg_by_sk[sk], False)
                fed += len(items[i:i+50])
                for k, v in st.items():
                    agg[k] += int(v or 0)
    finally:
        con_rw.close()

    con2 = sqlite3.connect(f"file:{DB}?mode=ro", uri=True, timeout=60)
    after = snap(con2, c289)
    con2.close()
    out = {
        "generated_at_utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
        "network_calls": 0, "runtime_sec": round(time.time() - t0, 1),
        "candidate_detail_urls_scanned_unrecorded": len(todo),
        "parsed_valid_2026_items_before_native_ingest": len(parsed_items),
        "of_which_body_came_from_trafilatura_fallback": used_traf_n,
        "items_fed_to_native_ingest": fed,
        "native_ingest_stats": dict(agg),
        "before": before, "after": after,
        "delta": {k: after[k] - before[k] for k in before},
    }
    Path("/root/autodl-tmp/p10_offline_work/p10_traf_offline_detail_rescue_result.json").write_text(json.dumps(out, ensure_ascii=False, indent=2), encoding="utf-8")
    print(json.dumps(out, ensure_ascii=False, indent=2), flush=True)


if __name__ == "__main__":
    main()
