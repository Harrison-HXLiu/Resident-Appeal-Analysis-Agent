#!/usr/bin/env python3
"""Detached AutoDL daily true post_date & source lifecycle stats writer (runs on AutoDL independent of local PC)."""
from __future__ import annotations

import glob
import json
import os
import sqlite3
import time
from pathlib import Path

import pyarrow.parquet as pq

DB = "/ssd/rads_phase91/online_crawl/crawl_state.sqlite"
OUT_DIR = Path("/ssd/rads_phase91/online_crawl/p10_daily_postdate_stats")
OUT_DIR.mkdir(parents=True, exist_ok=True)
CITY_PQ = "/root/autodl-tmp/rads/outputs/phase83/taxonomy_update/full_build_attr_v2/package/statistics/city.parquet"
PREP = Path("/root/autodl-tmp/p93_persistent/phase10_runtime/p10_consumption_prep")
TODAY_BJ_SQL = "date('now', '+8 hours')"


def atomic_write(p: Path, obj):
    tmp = p.with_suffix(p.suffix + f".tmp.{os.getpid()}")
    tmp.write_text(json.dumps(obj, ensure_ascii=False, indent=2), encoding="utf-8")
    os.replace(tmp, p)


def load_ids(name):
    s = set()
    for p in (PREP / name, PREP.parent / name):
        if p.is_file():
            try:
                d = json.loads(p.read_text(encoding="utf-8"))
                s.update(str(x) for x in (d if isinstance(d, list) else d.get("record_ids", [])))
            except Exception:
                pass
    return s


def collect_once():
    off289 = set(str(x) for x in pq.read_table(CITY_PQ, columns=["reporting_city_id"]).to_pandas()["reporting_city_id"].tolist())
    con = sqlite3.connect(f"file:{DB}?mode=ro", uri=True, timeout=60)
    con.execute("PRAGMA query_only=ON")
    try:
        today_bj = con.execute("SELECT date('now','+8 hours')").fetchone()[0]
        clean_nonhist_cond = "in_clean_candidates=1 AND in_historical=0"

        def cnt(where, params=()):
            return con.execute(f"SELECT COUNT(*) FROM msg_records WHERE {where}", params).fetchone()[0]

        y26_where = f"{clean_nonhist_cond} AND post_date>='2026-01-01' AND post_date<={TODAY_BJ_SQL}"
        all_msg_today = cnt("post_date>=date('now','+8 hours') AND post_date<='2099-12-31'")
        y26_clean = cnt(y26_where)
        h2_clean = cnt(y26_where + " AND post_date>='2026-07-01'")
        q4_clean = cnt(y26_where + " AND post_date>='2026-10-01'")
        dec_clean = cnt(y26_where + " AND post_date>='2026-12-01'")

        cities_289_2026 = set()
        for (cid,) in con.execute(f"SELECT DISTINCT city_id FROM msg_records WHERE {y26_where} AND city_id IS NOT NULL"):
            if str(cid) in off289:
                cities_289_2026.add(str(cid))
        cities_289_h2 = set()
        for (cid,) in con.execute(f"SELECT DISTINCT city_id FROM msg_records WHERE {y26_where} AND post_date>='2026-07-01' AND city_id IS NOT NULL"):
            if str(cid) in off289:
                cities_289_h2.add(str(cid))

        reply_body_2026 = con.execute(f"SELECT COUNT(*) FROM msg_records WHERE {y26_where} AND has_reply=1").fetchone()[0]
        # Reply text presence from masked_json for accurate reply body completeness on sample/all clean 2026 (do full json scan once)
        rb_cnt = 0
        tot_rows_scanned = 0
        for (mj,) in con.execute(f"SELECT masked_json FROM msg_records WHERE {y26_where}"):
            tot_rows_scanned += 1
            try:
                d = json.loads(mj or "{}")
                if (d.get("reply_masked") or "").strip():
                    rb_cnt += 1
            except Exception:
                pass

        top_sources = [
            {"msg_source_key": k, "y2026_clean_rows": n}
            for k, n in con.execute(f"SELECT msg_source_key, COUNT(*) FROM msg_records WHERE {y26_where} GROUP BY msg_source_key ORDER BY 2 DESC LIMIT 20").fetchall()
        ]
        top_source_city_mix = [
            {"city_name": k, "y2026_clean_rows": n}
            for k, n in con.execute(f"SELECT COALESCE(city_name,'(空)'), COUNT(*) FROM msg_records WHERE {y26_where} GROUP BY 1 ORDER BY 2 DESC LIMIT 20").fetchall()
        ]
        # New msg_source_key (p10_ or academic or p95) contributions
        new_lineage_2026 = cnt(y26_where + " AND (msg_source_key LIKE 'p10_%' OR msg_source_key LIKE 'p95_%' OR msg_source_key LIKE 'p9_%')")

        all_2026_records = cnt("post_date>='2026-01-01' AND post_date<='2026-12-31'")
        hist_flag_2026 = cnt("post_date>='2026-01-01' AND post_date<='2026-12-31' AND in_historical=1")
        nonclean_2026 = cnt("post_date>='2026-01-01' AND post_date<='2026-12-31' AND in_clean_candidates<>1")

        src_lifecycle = {str(k): int(v) for k, v in con.execute("SELECT status, COUNT(*) FROM msg_source_cfg GROUP BY status ORDER BY 2 DESC").fetchall()}
        p95_cand_lifecycle = {str(k): int(v) for k, v in con.execute("SELECT status, COUNT(*) FROM p95_source_candidates GROUP BY status ORDER BY 2 DESC").fetchall()}

        doc = {
            "snapshot_date_bj": today_bj,
            "generated_at_utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
            "date_caliber": "post_date (true message date), never crawl/first_saved_at date",
            "online_clean_nonhist_2026_by_post_date": {
                "y2026_total": y26_clean,
                "h2_2026_jul_to_today": h2_clean,
                "q4_2026_oct_to_today": q4_clean,
                "december_2026_to_today": dec_clean,
                "distinct_official_289_cities_y2026": len(cities_289_2026),
                "distinct_official_289_cities_h2": len(cities_289_h2),
                "reply_body_nonempty_rows_2026": rb_cnt,
                "reply_body_nonempty_rate_pct_2026": round(100.0 * rb_cnt / y26_clean, 2) if y26_clean else None,
                "new_lineage_p9_p95_p10_keys_2026_rows": new_lineage_2026,
                "top20_source_keys_contribution": top_sources,
                "top20_city_names_2026": top_source_city_mix,
            },
            "dedupe_and_quality_context": {
                "msg_records_rows_with_2026_post_date_all_statuses": all_2026_records,
                "flagged_in_historical_1_with_2026_date": hist_flag_2026,
                "not_in_clean_candidates_2026_rows": nonclean_2026,
                "historical_overlap_share_of_2026_flagged_plus_clean_pct": round(100.0 * hist_flag_2026 / max(1, hist_flag_2026 + y26_clean), 2),
                "ds_privacy_hold_extra_ids_count_now": len(load_ids("privacy_hold_extra_record_ids.json")),
                "quality_hold_extra_ids_count_now": len(load_ids("quality_hold_record_ids.json")),
                "p95_candidate_pii_quar_count_sum": int(con.execute("SELECT COALESCE(SUM(pii_quar_count),0) FROM p95_source_candidates").fetchone()[0] or 0),
            },
            "source_lifecycle_msg_source_cfg_status": src_lifecycle,
            "p95_source_candidates_status": p95_cand_lifecycle,
        }
        daily_p = OUT_DIR / f"daily_{today_bj.replace('-', '')}.json"
        atomic_write(daily_p, doc)
        atomic_write(OUT_DIR / "latest.json", doc)
        # Keep last 30 daily files tidy (only our own files)
        ds = sorted(OUT_DIR.glob("daily_*.json"))
        for old in ds[:-30]:
            try:
                old.unlink()
            except Exception:
                pass
        return doc
    finally:
        con.close()


def main():
    # One-shot if --once else daily self-scheduled loop on AutoDL (every 24h)
    import sys
    if "--once" in sys.argv:
        d = collect_once()
        print("DAILY_STATS_WRITTEN", d["snapshot_date_bj"], d["online_clean_nonhist_2026_by_post_date"]["y2026_total"])
        return
    while True:
        try:
            collect_once()
        except Exception:
            pass
        time.sleep(24 * 3600)


if __name__ == "__main__":
    main()
