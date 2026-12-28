#!/usr/bin/env python3
"""Offline re-parse cached msg_list pages for inline 2026 bodies -> native ingest_items(is_list=True). 0 network. Runs detached with nice 15."""
import collections
import json
import multiprocessing as mp
import os
import re
import sqlite3
import sys
import time
from pathlib import Path

os.nice(15)
sys.path.insert(0, "/ssd/rads_phase91/work_433_remediation")
sys.path.insert(0, "/ssd/rads_phase91/deep_code")
import p10_ds_consumption_prep as _DS
_DS._init_privacy_scanner()
import p92_message_collector as M

DB = "/ssd/rads_phase91/online_crawl/crawl_state.sqlite"
WORK = Path("/ssd/rads_phase91/online_crawl")
TODAY_BJ = time.strftime("%Y-%m-%d", time.gmtime(time.time() + 8 * 3600))


def parse_list_worker(args):
    sk, ru, fu, rp, fam, cfg = args
    try:
        ext = Path(rp).suffix.lower()
        if ext in (".pdf", ".xls", ".xlsx", ".zip", ".png", ".jpg"):
            return sk, []
        b = Path(rp).read_bytes()
        ct = "application/json" if ext == ".json" or b.lstrip()[:1] in (b"{", b"[") else "text/html"
        res = M.parse_family_list(fam, b, fu or ru, ct, cfg, 1)
        items = res.get("items") or []
    except Exception:
        return sk, []
    out = []
    for it in items:
        body = str(it.get("body") or "").strip()
        if len(body) < 10:
            continue
        pd_s = M.parse_date_iso(it.get("post_date"))
        pd_s = str(pd_s or "")[:10]
        if not ("2026-01-01" <= pd_s <= TODAY_BJ):
            continue
        cjk_no_ph = len(re.findall(r"[\u4e00-\u9fff]", re.sub(r"\[[^\]]*\]", "", body)))
        if cjk_no_ph < 8:
            continue
        out.append({
            "title": it.get("title") or "", "body": body, "reply": it.get("reply") or "",
            "dept": it.get("dept") or "", "category": it.get("category") or "",
            "post_date": pd_s, "reply_date": it.get("reply_date"),
            "detail_url": it.get("detail_url") or "", "source_url": it.get("source_url") or fu or ru,
            "external_id": it.get("external_id") or "",
            "city_name": it.get("city_name") or cfg.get("city_name"), "province": it.get("province") or cfg.get("province"),
            "inline_complete": True,
        })
    return sk, out


def snap(con, c289):
    base = "in_clean_candidates=1 AND in_historical=0 AND post_date>='2026-01-01' AND post_date<=?"
    n = con.execute(f"SELECT COUNT(*) FROM msg_records WHERE {base}", (TODAY_BJ,)).fetchone()[0]
    h2 = con.execute(f"SELECT COUNT(*) FROM msg_records WHERE {base} AND post_date>='2026-07-01'", (TODAY_BJ,)).fetchone()[0]
    q4 = con.execute(f"SELECT COUNT(*) FROM msg_records WHERE {base} AND post_date>='2026-10-01'", (TODAY_BJ,)).fetchone()[0]
    dec = con.execute(f"SELECT COUNT(*) FROM msg_records WHERE {base} AND post_date>='2026-12-01'", (TODAY_BJ,)).fetchone()[0]
    cids = {str(r[0]) for r in con.execute(f"SELECT DISTINCT city_id FROM msg_records WHERE {base} AND city_id IS NOT NULL", (TODAY_BJ,)).fetchall()}
    return {"clean_nonhist_2026": n, "h2": h2, "q4": q4, "dec": dec, "official_289_cities": len(cids & c289), "all_msg_records_rows": con.execute("SELECT COUNT(*) FROM msg_records").fetchone()[0]}


def main():
    t0 = time.time()
    import pyarrow.parquet as pq
    c289 = {str(x) for x in pq.read_table("/root/autodl-tmp/rads/outputs/phase83/taxonomy_update/full_build_attr_v2/package/statistics/city.parquet", columns=["reporting_city_id"]).to_pandas()["reporting_city_id"]}
    con_ro = sqlite3.connect(f"file:{DB}?mode=ro", uri=True, timeout=60)
    before = snap(con_ro, c289)
    cfg_map = {}
    city_map = {}
    for sk, cfg_s, cn in con_ro.execute("SELECT source_key, config_json, city_name FROM msg_source_cfg"):
        try: cfg = json.loads(cfg_s or "{}")
        except Exception: cfg = {}
        cfg_map[sk] = cfg
        city_map[sk] = cn

    work_args = []
    for sk, ru, fu, rp in con_ro.execute("SELECT msg_source_key, req_url, final_url, raw_path FROM queue WHERE kind='msg_list' AND raw_path IS NOT NULL AND raw_path<>''"):
        if sk in cfg_map and rp and Path(rp).is_file():
            cfg = cfg_map[sk]
            if cn := city_map.get(sk):
                if not cfg.get("city_name"):
                    cfg = dict(cfg)
                    cfg["city_name"] = cn
            work_args.append((sk, ru, fu, rp, cfg_map[sk].get("family") or "html_mapped", cfg))
    con_ro.close()
    # Dedupe identical raw_path files (same cache file reused across rows)
    seen_rp = set()
    uniq_args = []
    for a in work_args:
        if a[3] in seen_rp:
            continue
        seen_rp.add(a[3])
        uniq_args.append(a)

    state_p = Path("/root/autodl-tmp/p10_offline_work/p10_cached_list_inline_ingest_progress.json")
    items_by_sk = collections.defaultdict(list)
    scanned = 0
    with mp.Pool(4) as pool:
        for sk, out in pool.imap_unordered(parse_list_worker, uniq_args, chunksize=50):
            scanned += 1
            for it in out:
                items_by_sk[sk].append(it)
            if scanned % 5000 == 0:
                state_p.write_text(json.dumps({"stage": "parsing_lists", "scanned_files": scanned, "total_files": len(uniq_args), "cand_items_accumulated": sum(len(v) for v in items_by_sk.values()), "ts_utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())}))

    total_cand = sum(len(v) for v in items_by_sk.values())
    # Dedupe per sk by detail_url or content hash of body+date before ingest to cut redundant rows
    city_meta = json.loads(Path("/ssd/rads_phase91/deep_code/city289_meta.json").read_text(encoding="utf-8"))
    con_rw = sqlite3.connect(DB, timeout=60)
    con_rw.execute("PRAGMA busy_timeout=60000")
    m_ext = M.MessageExtension(con_rw, WORK, city_meta)
    agg = collections.Counter()
    fed = 0
    try:
        for sk, items in items_by_sk.items():
            ded = []
            seen_k = set()
            for it in items:
                k = (it["detail_url"] or "", it["body"][:120], it["post_date"])
                if k in seen_k:
                    continue
                seen_k.add(k)
                ded.append(it)
            for i in range(0, len(ded), 100):
                st = m_ext.ingest_items(ded[i:i+100], sk, cfg_map[sk], True)
                fed += len(ded[i:i+100])
                for k, v in st.items():
                    agg[k] += int(v or 0)
            state_p.write_text(json.dumps({"stage": "ingesting", "fed_so_far": fed, "total_fed_plan": total_cand, "agg_so_far": dict(agg), "ts_utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())}))
    finally:
        con_rw.close()

    con2 = sqlite3.connect(f"file:{DB}?mode=ro", uri=True, timeout=60)
    after = snap(con2, c289)
    con2.close()
    out = {
        "generated_at_utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
        "network_calls": 0, "runtime_sec": round(time.time() - t0, 1),
        "unique_cached_list_files_scanned": len(uniq_args),
        "extracted_inline_2026_candidate_items_before_dedupe": total_cand,
        "items_fed_to_native_ingest": fed,
        "native_ingest_stats": dict(agg),
        "before": before, "after": after,
        "delta": {k: after[k] - before[k] for k in before},
    }
    Path("/root/autodl-tmp/p10_offline_work/p10_cached_list_inline_ingest_result.json").write_text(json.dumps(out, ensure_ascii=False, indent=2), encoding="utf-8")
    state_p.write_text(json.dumps({"stage": "COMPLETED", "result_path": str(Path("/root/autodl-tmp/p10_offline_work/p10_cached_list_inline_ingest_result.json"))}))


if __name__ == "__main__":
    main()
