#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""Incremental non-destructive privacy text recovery for Phase 10 orchestrator whitelist.

- Never modifies msg_records, official snapshot hold lists, or DS gate code.
- Caches resanitization outcomes by exact text signature sha256(tm + NUL + cm) in SQLite so
  identical text versions are never resanitized twice, even across process restarts.
- Only records passing the unmodified DS.filter_rows_for_dispatch (snapshot_root=official,
  prep_root=None, db_path=online DB) AND zero residual _scan_row_privacy_codes are merged into
  recovered_text_overrides.parquet (atomic replace with backup).
"""
from __future__ import annotations

import argparse
import datetime
import hashlib
import importlib.util
import json
import multiprocessing as mp
import os
import re
import shutil
import sqlite3
import sys
import time
from pathlib import Path

import pandas as pd
import pyarrow.parquet as pq

sys.path.insert(0, "/ssd/rads_phase91/deep_code")
sys.path.insert(0, "/ssd/rads_phase91/work_433_remediation")
if "/ssd/rads_phase92_code" not in sys.path:
    sys.path.append("/ssd/rads_phase92_code")

import p10_ds_consumption_prep as DS  # noqa: E402

REC_PATH = "/root/autodl-tmp/p10_offline_work/p10_privacy_recovery_and_qc_audit.py"
_spec = importlib.util.spec_from_file_location("p10_priv_rec_mod", REC_PATH)
REC = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(REC)

OVERRIDES_P = Path("/root/autodl-tmp/p10_offline_work/p10_recovery_20261228/recovered_text_overrides.parquet")
B1 = Path("/root/autodl-tmp/p10_offline_work/p10_batch1_labels")
B2 = Path("/root/autodl-tmp/p10_offline_work/p10_batch2_labels")
DB = "/ssd/rads_phase91/online_crawl/crawl_state.sqlite"
OFF289_PARQ = "/root/autodl-tmp/rads/outputs/phase83/taxonomy_update/full_build_attr_v2/package/statistics/city.parquet"
DEFAULT_CACHE_DB = "/root/autodl-tmp/p10_offline_work/p10_orchestrator/state/privacy_text_cache.sqlite"


def _init_worker():
    DS._init_privacy_scanner()
    REC.init_w()


def _work_one(item):
    tsig, tm, cm, rm = item
    tm2 = REC.span_resanitize(tm)
    cm2 = REC.span_resanitize(cm)
    rm2 = REC.span_resanitize(rm) if rm else None
    return (tsig, tm2, cm2, rm2)


def _text_sig(tm: str, cm: str) -> str:
    return hashlib.sha256((tm + "\x00" + cm).encode("utf-8")).hexdigest()


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--out-json", required=True)
    ap.add_argument("--max-texts", type=int, default=1500)
    ap.add_argument("--cache-db", default=DEFAULT_CACHE_DB)
    args = ap.parse_args()
    t0 = time.time()
    max_texts = max(1, min(int(args.max_texts), 5000))

    DS._init_privacy_scanner()
    backend = DS.privacy_scanner_backend()
    assert backend == "phase2_privacy.scan_text+regex", f"strong scanner not active: {backend}"
    _init_worker()

    cache_p = Path(args.cache_db)
    cache_p.parent.mkdir(parents=True, exist_ok=True)
    cdb = sqlite3.connect(str(cache_p), timeout=60)
    cdb.execute("PRAGMA journal_mode=WAL")
    cdb.execute("PRAGMA busy_timeout=60000")
    cdb.execute(
        "CREATE TABLE IF NOT EXISTS privacy_text_cache ("
        "text_sig TEXT PRIMARY KEY, tm2 TEXT, cm2 TEXT, rm2 TEXT, created_at REAL, scan_codes_after INTEGER)"
    )
    cdb.commit()

    used_rids = set()
    for fp in [B1 / "batch1_selected_input_rows.parquet", B1 / "remaining_ok_pool_for_batch2.parquet",
               B1 / "batch1_all_labeled.parquet", B2 / "batch2_input_rows.parquet", B2 / "batch2_all_labeled.parquet"] + sorted(B1.glob("*held*.parquet")):
        if fp.exists():
            cols = pd.read_parquet(fp, columns=None).columns
            if "record_id" in cols:
                d = pd.read_parquet(fp, columns=["record_id"])
                used_rids.update(str(x) for x in d["record_id"].dropna())

    pub_ch, pub_cdh = set(), set()
    for fp in ("/root/autodl-tmp/p10_offline_work/p10_batch1_release/batch1_published_rows.parquet",
               "/root/autodl-tmp/p10_offline_work/p10_batch2_labels/batch2_published_rows_for_pg.parquet"):
        d = pd.read_parquet(fp)
        pub_ch.update(d["content_hash"].dropna().astype(str))
        if "content_date_hash" in d:
            pub_cdh.update(d["content_date_hash"].dropna().astype(str))

    off289 = {str(x) for x in pq.read_table(OFF289_PARQ, columns=["reporting_city_id"]).to_pandas()["reporting_city_id"]}
    today_bj = (pd.Timestamp.now(tz="UTC") + pd.Timedelta(hours=8)).strftime("%Y-%m-%d")
    con = sqlite3.connect(f"file:{DB}?mode=ro", uri=True, timeout=60)
    con.execute("PRAGMA query_only=ON")
    qrows = con.execute(
        "SELECT record_id, msg_source_key, external_id, detail_url, city_id, city_name, province, post_date, "
        "norm_body_hash, content_date_hash, masked_json, has_reply FROM msg_records "
        "WHERE in_clean_candidates=1 AND in_historical=0 AND post_date>=? AND post_date<=? AND city_id IS NOT NULL",
        ("2026-01-01", today_bj),
    ).fetchall()
    con.close()

    pend_in, meta = [], {}
    for row in qrows:
        rid, sk, ext, du, cid, cn, prov, pd_s, nbh, cdh, mj_s, hr = row
        rid_s = str(rid)
        if rid_s in used_rids or str(cid) not in off289:
            continue
        try:
            pd_norm = datetime.date.fromisoformat(str(pd_s)).isoformat()
        except Exception:
            continue
        mj = json.loads(mj_s or "{}")
        tm = mj.get("title_masked") or mj.get("title") or ""
        cm = mj.get("content_masked") or mj.get("content") or ""
        body_s = str(cm).strip()
        if len(body_s) < 20 or re.fullmatch(r"[0-9a-fA-F]{16,64}", body_s):
            continue
        if len(re.findall(r"[一-鿿]", re.sub(r"\[[^\]]*\]", "", body_s))) < 8:
            continue
        rm = mj.get("reply_masked") if mj.get("reply_masked") is not None else (mj.get("reply") or None)
        rec = {"record_id": rid_s, "title_masked": tm, "content_masked": body_s, "input_content_hash": DS.content_sha256(tm, body_s)}
        pend_in.append(rec)
        meta[rid_s] = {
            "rid": rid_s, "sk": str(sk), "ext": str(ext or ""), "du": str(du or ""),
            "cn": cn or "", "prov": prov or "", "pd": pd_norm, "nbh": nbh, "cdh": cdh,
            "tm": tm, "cm": body_s, "rm": rm, "mj": mj, "hr": int(hr or 0), "cid": str(cid),
        }

    snap_hold = set(DS.load_privacy_hold_ids(DS.DEFAULT_SNAPSHOT_ROOT))
    held_now = set()
    ok_as_is = 0
    for i in range(0, len(pend_in), 2000):
        res = DS.filter_rows_for_dispatch(pend_in[i:i + 2000], snapshot_root=DS.DEFAULT_SNAPSHOT_ROOT, prep_root=None, db_path=DS.DEFAULT_ONLINE_DB)
        assert res["scanner_backend"] == "phase2_privacy.scan_text+regex"
        held_now.update(str(x) for x in res["held_record_ids"])
        ok_as_is += len(res["ok_rows"])
    cand_rids = [rid for rid in sorted(held_now) if rid in meta]
    db_nonclean = set(DS.load_live_nonclean_record_ids(DS.DEFAULT_ONLINE_DB, cand_rids)) if cand_rids else set()
    recoverable_rids = [rid for rid in cand_rids if rid not in snap_hold and rid not in db_nonclean]

    # Build unique unseen text signatures, prioritized by Dec > Q4 > H2 > H1 post_date desc
    sig_first = {}
    for rid in recoverable_rids:
        m = meta[rid]
        tsig = _text_sig(m["tm"], m["cm"])
        prio = (0 if m["pd"] >= "2026-12-01" else (1 if m["pd"] >= "2026-10-01" else (2 if m["pd"] >= "2026-07-01" else 3)), -int(m["pd"].replace("-", "")), tsig)
        if tsig not in sig_first or prio < sig_first[tsig][0]:
            sig_first[tsig] = (prio, (tsig, m["tm"], m["cm"], m["rm"]))

    all_sigs = list(sig_first.keys())
    cached = {}
    for i in range(0, len(all_sigs), 900):
        chunk = all_sigs[i:i + 900]
        qs = ",".join("?" for _ in chunk)
        for r in cdb.execute(f"SELECT text_sig, tm2, cm2, rm2 FROM privacy_text_cache WHERE text_sig IN ({qs})", chunk):
            cached[r[0]] = (r[1], r[2], r[3])

    all_unseen_list = [sig_first[s][1] for s in all_sigs if s not in cached]
    unseen = all_unseen_list[:max_texts]
    unseen_remaining_after_cap = max(0, len(all_unseen_list) - len(unseen))
    n_cache_hit_for_unseen_skipped = 0
    new_cached_n = 0
    if unseen:
        with mp.Pool(4, initializer=_init_worker) as pool:
            for tsig, tm2, cm2, rm2 in pool.imap_unordered(_work_one, unseen, chunksize=40):
                n_codes = len(DS._scan_row_privacy_codes(tm2 or "", cm2 or ""))
                cdb.execute("INSERT OR REPLACE INTO privacy_text_cache(text_sig, tm2, cm2, rm2, created_at, scan_codes_after) VALUES(?,?,?,?,?,?)",
                            (tsig, tm2, cm2, rm2, time.time(), n_codes))
                cached[tsig] = (tm2, cm2, rm2)
                new_cached_n += 1
        cdb.commit()
    cdb.close()

    from collection.phase9 import hashes as _hs
    cand_recs = []
    for rid in recoverable_rids:
        m = meta[rid]
        tsig = _text_sig(m["tm"], m["cm"])
        if tsig not in cached:
            continue
        tm2, cm2, rm2 = cached[tsig]
        if not cm2 or len(cm2.strip()) < 20:
            continue
        ch2 = DS.content_sha256(tm2, cm2)
        cdh2 = _hs.content_date_hash_v2(tm2, cm2, str(m["pd"])[:10])
        if (ch2 and ch2 in pub_ch) or (cdh2 and cdh2 in pub_cdh):
            continue
        cand_recs.append(({"record_id": rid, "title_masked": tm2, "content_masked": cm2, "input_content_hash": ch2},
                          m, tm2, cm2, rm2, ch2, cdh2))

    override_new = []
    for i in range(0, len(cand_recs), 2000):
        batch = cand_recs[i:i + 2000]
        res = DS.filter_rows_for_dispatch([x[0] for x in batch], snapshot_root=DS.DEFAULT_SNAPSHOT_ROOT, prep_root=None, db_path=DS.DEFAULT_ONLINE_DB)
        assert res["scanner_backend"] == "phase2_privacy.scan_text+regex"
        ok_ids = {x["record_id"] for x in res["ok_rows"]}
        for in_rec, m, tm2, cm2, rm2, ch2, cdh2 in batch:
            if in_rec["record_id"] not in ok_ids:
                continue
            if DS._scan_row_privacy_codes(tm2, cm2):
                continue
            changed = (tm2 != m["tm"]) or (cm2 != m["cm"])
            override_new.append({
                "record_id": m["rid"], "message_id": m["mj"].get("message_id") or m["rid"],
                "msg_source_key": m["sk"], "external_id": m["ext"],
                "detail_url": m["du"] or m["mj"].get("source_url") or "",
                "post_date": m["pd"], "reply_date": m["mj"].get("reply_date"), "has_reply": m["hr"],
                "detail_enriched": int(m["mj"].get("detail_enriched") or 0),
                "city_id": m["cid"], "city_name": m["cn"], "province": m["prov"],
                "title_masked": tm2, "content_masked": cm2, "reply_masked": rm2,
                "dept_masked": str(m["mj"].get("department_masked") or m["mj"].get("reply_unit") or ""),
                "category_raw": str(m["mj"].get("category") or m["mj"].get("ctype_raw") or ""),
                "content_date_hash": cdh2, "norm_body_hash": m["nbh"], "content_hash": ch2,
                "recovery_kind": "resanitized_text_changed" if changed else "text_unchanged_extra_hold_only",
            })

    old_df = pd.read_parquet(OVERRIDES_P) if OVERRIDES_P.exists() else pd.DataFrame()
    old_n = len(old_df)
    if override_new:
        old_keep = old_df[~old_df["record_id"].astype(str).isin({r["record_id"] for r in override_new})] if len(old_df) else old_df
        merged = pd.concat([old_keep, pd.DataFrame(override_new)], ignore_index=True)
    else:
        merged = old_df.copy()
    if len(merged):
        merged = merged.drop_duplicates(subset=["record_id"], keep="last")
    assert merged["record_id"].is_unique
    new_rids_before = set(old_df["record_id"].astype(str)) if len(old_df) else set()
    added_rids = [r["record_id"] for r in override_new if r["record_id"] not in new_rids_before]

    backup_path = None
    if len(override_new) or not OVERRIDES_P.exists():
        ts = time.strftime("%Y%m%dT%H%M%SZ", time.gmtime())
        if OVERRIDES_P.exists():
            backup_path = str(OVERRIDES_P.with_suffix(f".parquet.bak_orch_{ts}"))
            shutil.copy2(OVERRIDES_P, backup_path)
        tmp_p = OVERRIDES_P.with_suffix(f".parquet.tmp_{os.getpid()}")
        merged.to_parquet(tmp_p, index=False, compression="zstd")
        os.replace(tmp_p, OVERRIDES_P)

    out = {
        "task_kind": "INCREMENTAL_PRIVACY_RECOVERY",
        "generated_at_utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
        "runtime_sec": round(time.time() - t0, 1),
        "scanner_backend": backend,
        "rows_held_by_ds_now_after_length_city_prior_filters": len(cand_rids),
        "rows_already_clean_as_is_not_needing_override": ok_as_is,
        "rows_excluded_hard_snapshot_or_db_hold": len(cand_rids) - len(recoverable_rids),
        "recoverable_held_rows_considered": len(recoverable_rids),
        "unique_text_signatures_total": len(all_sigs),
        "cache_hit_text_signatures_reused_without_recompute": sum(1 for s in all_sigs if s in cached) - new_cached_n,
        "unseen_texts_resanitized_this_run": new_cached_n,
        "unseen_texts_remaining_unprocessed_after_run": unseen_remaining_after_cap,
        "passing_overrides_produced_from_considered_rows": len(override_new),
        "net_new_override_record_ids_added_to_parquet": len(added_rids),
        "overrides_total_before": old_n,
        "overrides_total_after": len(merged),
        "override_parquet_path": str(OVERRIDES_P),
        "override_parquet_sha256": hashlib.sha256(OVERRIDES_P.read_bytes()).hexdigest() if OVERRIDES_P.exists() else None,
        "backup_path": backup_path,
        "never_modified_msg_records_or_official_holds": True,
        "added_record_ids_sample": added_rids[:20],
    }
    outp = Path(args.out_json)
    outp.parent.mkdir(parents=True, exist_ok=True)
    outp.write_text(json.dumps(out, ensure_ascii=False, indent=2), encoding="utf-8")
    print("INCREMENTAL_PRIVACY_RECOVERY_OK " + json.dumps({k: out[k] for k in ("unseen_texts_resanitized_this_run", "passing_overrides_produced_from_considered_rows", "net_new_override_record_ids_added_to_parquet", "overrides_total_after", "runtime_sec")}, ensure_ascii=False), flush=True)


if __name__ == "__main__":
    main()
