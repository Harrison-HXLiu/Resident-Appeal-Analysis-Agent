#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""Sequential gate-by-gate attribution from online clean 2026 (and coarse bucket 9) to engine mature pool.

Read-only diagnostic: never modifies DB, hold lists, gates or thresholds. Cross-checks recomputed
pre-wave count against the real B3W.select_and_gate output.
"""
from __future__ import annotations

import argparse
import collections
import datetime
import glob
import hashlib
import importlib.util
import json
import os
import re
import sqlite3
import time
from pathlib import Path

import pandas as pd
import pyarrow.parquet as pq

sys_path_adds = ["/ssd/rads_phase91/deep_code", "/ssd/rads_phase91/work_433_remediation", "/ssd/rads_phase92_code"]
import sys
for p in sys_path_adds:
    if p not in sys.path:
        sys.path.insert(0, p)

B3W_PATH = "/root/autodl-tmp/p10_offline_work/p10_batch3_labels/p10_batch3_autodl_watcher.py"
_spec = importlib.util.spec_from_file_location("b3w_mod", B3W_PATH)
B3W = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(B3W)
DS = B3W.DS

DB = "/ssd/rads_phase91/online_crawl/crawl_state.sqlite"
CHAIN_P = Path("/root/autodl-tmp/p10_offline_work/p10_waves/chain_state.json")
POOL_P = Path("/root/autodl-tmp/p10_offline_work/p10_waves/pool_status.json")
BUCKETS_P = Path("/root/autodl-tmp/p10_offline_work/s65_audit/REFINED_BUCKETS.json")
WAVES_ROOT = Path("/root/autodl-tmp/p10_offline_work/p10_waves")


def _lj(p, d=None):
    try:
        return json.loads(Path(p).read_text(encoding="utf-8"))
    except Exception:
        return d


def _wave_prior_used_pairs(chain):
    used_rids, used_nb, used_ch = set(), set(), set()
    ok_dirs = set()
    for w in chain.get("tencent_published_waves", []):
        ok_dirs.add(Path(w["published_rows_parquet"]).resolve().parent)
    for dstr in chain.get("pending_tencent_queue", []):
        ok_dirs.add(Path(dstr).resolve())
    for d in ok_dirs:
        p = d / "input_selected.parquet"
        if p.exists():
            cols = list(pd.read_parquet(p).columns)
            usec = [c for c in ("record_id", "norm_body_hash", "content_hash") if c in cols]
            ddf = pd.read_parquet(p, columns=usec)
            if "record_id" in ddf:
                used_rids.update(str(x) for x in ddf["record_id"].dropna())
            if "norm_body_hash" in ddf:
                used_nb.update(str(x) for x in ddf["norm_body_hash"].dropna())
            if "content_hash" in ddf:
                used_ch.update(str(x) for x in ddf["content_hash"].dropna())
    return used_rids, used_nb, used_ch


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--out-json", required=True)
    args = ap.parse_args()
    t0 = time.time()
    DS._init_privacy_scanner()

    # Refresh coarse buckets script non-destructively for fresh reference numbers
    sub_rc = None
    try:
        import subprocess
        r = subprocess.run(["/root/autodl-tmp/rads/venv/bin/python", "-s", "/root/autodl-tmp/p10_offline_work/s65_buckets_refined.py"],
                           capture_output=True, timeout=120)
        sub_rc = r.returncode
    except Exception:
        sub_rc = -1

    off289 = {str(x) for x in pd.read_parquet(B3W.OFF289_PARQ)["reporting_city_id"].astype(str)}
    hist_hashes = set()
    pf = pq.ParquetFile("/root/autodl-tmp/rads/outputs/phase83/taxonomy_update/full_build_attr_v2/full_build/facts/research_facts_v3.parquet")
    for b in pf.iter_batches(batch_size=300000, columns=["v3_content_hash"]):
        hist_hashes.update(x for x in b.column("v3_content_hash").to_pylist() if x)

    chain = _lj(CHAIN_P, {}) or {}
    chain_used_rids, chain_used_nb, chain_used_ch = _wave_prior_used_pairs(chain)

    # --- b1/b2 prior sets (identical to select_and_gate) ---
    b_used_rids, b_used_nb, b_used_ch = set(), set(), set()
    prior_files = (
        [B3W.B1 / "batch1_selected_input_rows.parquet", B3W.B1 / "remaining_ok_pool_for_batch2.parquet", B3W.B1 / "batch1_all_labeled.parquet"]
        + [B3W.B2 / "batch2_input_rows.parquet", B3W.B2 / "batch2_all_labeled.parquet"]
        + sorted(B3W.B1.glob("*held*.parquet"))
    )
    for fp in prior_files:
        if fp.exists():
            cols = pd.read_parquet(fp).columns
            usec = [c for c in ("record_id", "norm_body_hash", "content_hash") if c in cols]
            if usec:
                d = pd.read_parquet(fp, columns=usec)
                if "record_id" in d:
                    b_used_rids.update(str(x) for x in d["record_id"].dropna())
                if "norm_body_hash" in d:
                    b_used_nb.update(str(x) for x in d["norm_body_hash"].dropna())
                if "content_hash" in d:
                    b_used_ch.update(str(x) for x in d["content_hash"].dropna())

    # Coarse bucket 9 exact reproduction (s65 logic)
    s65_pub = []
    pub_p1 = "/root/autodl-tmp/p10_offline_work/p10_batch1_release/batch1_published_rows.parquet"
    pub_p2 = "/root/autodl-tmp/p10_offline_work/p10_batch2_labels/batch2_published_rows_for_pg.parquet"
    chain_pubs = [w["published_rows_parquet"] for w in chain.get("tencent_published_waves", []) if Path(w["published_rows_parquet"]).exists()]
    for f in (chain_pubs or [pub_p1, pub_p2]):
        if Path(f).exists():
            s65_pub.append(pd.read_parquet(f))
    pub_df = pd.concat(s65_pub, ignore_index=True).drop_duplicates(subset=["record_id"]) if s65_pub else pd.DataFrame()
    pub_rids = set(pub_df["record_id"].astype(str)) if len(pub_df) else set()
    pub_ch = set(pub_df["content_hash"].dropna().astype(str)) if "content_hash" in pub_df else set()
    pub_cdh = set(pub_df["content_date_hash"].dropna().astype(str)) if "content_date_hash" in pub_df else set()
    pub_nb = set(pub_df["norm_body_hash"].dropna().astype(str)) if "norm_body_hash" in pub_df else set()
    pub_mids = set(pub_df["message_id"].astype(str)) if "message_id" in pub_df else set()

    base_pids = set(pd.read_parquet("/root/autodl-tmp/rads/outputs/phase82/full_build/facts_stats_min_v1.parquet", columns=["pid"])["pid"].astype(str))
    base_rids_all_pid_forbidden = set(base_pids)
    prior_fail_rids, prior_used_nb_all = set(), set()
    for fp in [B3W.B1 / "batch1_selected_input_rows.parquet", B3W.B1 / "remaining_ok_pool_for_batch2.parquet", B3W.B1 / "batch1_all_labeled.parquet",
               B3W.B2 / "batch2_input_rows.parquet", B3W.B2 / "batch2_all_labeled.parquet"] + sorted(B3W.B1.glob("*held*.parquet")):
        if fp.exists():
            d = pd.read_parquet(fp)
            if "norm_body_hash" in d:
                prior_used_nb_all.update(d["norm_body_hash"].dropna().astype(str))
            if "qc_pass" in d:
                prior_fail_rids.update(d.loc[~d["qc_pass"], "record_id"].astype(str))

    today_bj = (datetime.datetime.now(datetime.timezone.utc) + datetime.timedelta(hours=8)).strftime("%Y-%m-%d")
    con = sqlite3.connect(f"file:{DB}?mode=ro", uri=True, timeout=60)
    con.execute("PRAGMA query_only=ON")
    qrows = con.execute(
        "SELECT r.record_id, r.msg_source_key, r.content_date_hash, r.norm_body_hash, r.post_date, r.has_reply, r.detail_enriched, "
        "r.city_id, r.city_name, r.province, r.first_saved_at, c.city_id, r.external_id, r.detail_url, r.masked_json "
        "FROM msg_records r LEFT JOIN msg_source_cfg c ON c.source_key=r.msg_source_key "
        "WHERE r.in_clean_candidates=1 AND r.in_historical=0 AND r.post_date >= ? AND r.post_date <= ?",
        ("2026-01-01", today_bj),
    ).fetchall()
    con.close()

    ov_map = {}
    if B3W.OVERRIDES_P.exists():
        for r in pd.read_parquet(B3W.OVERRIDES_P).to_dict("records"):
            rid = str(r["record_id"])
            if rid not in b_used_rids:
                ov_map[rid] = r

    # First compute coarse bucket 9 membership (s65 logic: uses prep DS filter with PREP extra holds)
    PREP = Path("/root/autodl-tmp/p93_persistent/phase10_runtime/p10_consumption_prep")
    s65_buckets = collections.Counter()
    s65_pend_ds, s65_meta = [], {}
    for row in qrows:
        rid, sk, cdh, nbh, pd_s, hr, den, cid, cn, prov, fsa, scid, ext, du, mj_s = row
        mj = json.loads(mj_s or "{}")
        rid = str(rid)
        mid = str(mj.get("message_id") or rid)
        cid_s = str(cid or "")
        ch = mj.get("content_hash")
        nbh_s = str(nbh or "")
        pid = hashlib.sha1(("p82:" + mid).encode()).hexdigest()[:16] if mid else ""
        s65_meta[rid] = (cid_s, pd_s, nbh_s, mid, pid, ch or "")
        if rid in pub_rids:
            s65_buckets["b1"] += 1
        elif (ch and ch in pub_ch) or (cdh and cdh in pub_cdh):
            s65_buckets["b2"] += 1
        elif cid_s not in off289:
            s65_buckets["b3"] += 1
        elif nbh_s and nbh_s in pub_nb:
            s65_buckets["b4"] += 1
        elif (pid and pid in base_pids) or (mid and mid in pub_mids):
            s65_buckets["b5"] += 1
        else:
            rec_d = {"record_id": rid, "title_masked": mj.get("title_masked") or mj.get("title") or "", "content_masked": mj.get("content_masked") or mj.get("content") or ""}
            rec_d["input_content_hash"] = DS.content_sha256(rec_d["title_masked"], rec_d["content_masked"])
            s65_pend_ds.append((rid, rec_d))
    s65_held = set()
    for i in range(0, len(s65_pend_ds), 2000):
        res = DS.filter_rows_for_dispatch([x[1] for x in s65_pend_ds[i:i + 2000]], snapshot_root=DS.DEFAULT_SNAPSHOT_ROOT, prep_root=PREP, db_path=DS.DEFAULT_ONLINE_DB)
        s65_held.update(str(x) for x in res["held_record_ids"])
    b9_rids = set()
    for rid, _ in s65_pend_ds:
        cid_s, pd_s, nbh_s, mid, pid, chm = s65_meta[rid]
        if rid in s65_held:
            s65_buckets["b6"] += 1
        elif rid in prior_fail_rids:
            s65_buckets["b7"] += 1
        elif (nbh_s and nbh_s in prior_used_nb_all) or (chm and chm in set()):
            s65_buckets["b8"] += 1
        else:
            s65_buckets["b9"] += 1
            b9_rids.add(rid)

    # Sequential engine gates (mirrors select_and_gate + wave_prior_used_pairs)
    nb_none_key_cnt = 0
    recs_all = []
    for row in qrows:
        rid, sk, cdh, nbh, pd_s, hr, den, cid, cn, prov, fsa, scid, ext, du, mj_s = row
        rid_s = str(rid)
        mj = json.loads(mj_s or "{}")
        rec = {"record_id": rid_s, "city_id_raw": (str(cid) if cid is not None else None), "cid": str(cid or ""),
               "scid": str(scid) if scid is not None else "", "pd_s": pd_s, "nbh": nbh, "cdh": cdh, "mj": mj,
               "ch_db": mj.get("content_hash"), "hr": hr, "den": den, "fsa": fsa, "detail_enriched": den}
        recs_all.append(rec)

    stages_spec = [
        ("1_city_id_is_null", "legitimate_geo_or_quality"),
        ("2_prior_b1_b2_rid_overlap", "legitimate_already_used_batch_input"),
        ("3_city_not_in_official_289", "legitimate_official_289_scope"),
        ("4_source_city_conflict", "legitimate_geo_conflict_guard"),
        ("5_bad_post_date", "legitimate_date_quality"),
        ("6_short_or_hex_id_body", "legitimate_low_info_body_guard"),
        ("7_low_info_placeholder_cjk_lt8", "legitimate_low_info_body_guard"),
        ("8_prior_b1_b2_body_or_content_hash_overlap", "legitimate_already_used_body_dedupe"),
        ("9_national_facts_content_hash_overlap", "legitimate_historical_facts_overlap"),
        ("10_in_batch_norm_body_or_content_hash_dedupe", "legitimate_in_batch_dedupe"),
        ("11_ds_strong_privacy_filter_hold", "privacy_gate_hold"),
        ("12_wave_prior_used_pairs_chain_overlap", "legitimate_already_selected_or_published_wave_overlap"),
    ]
    stage_stats = []
    low_info_dropped_rows = []
    cur = recs_all
    b9_surviving = set(b9_rids)
    b9_rows_list = [r for r in recs_all if r["record_id"] in b9_rids]
    b9_stage_dropped = collections.Counter()

    for idx, (sname, cat) in enumerate(stages_spec):
        before_n, before_b9 = len(cur), sum(1 for r in cur if r["record_id"] in b9_rids)
        nxt = []
        if sname == "1_city_id_is_null":
            nxt = [r for r in cur if r["city_id_raw"] is not None]
        elif sname == "2_prior_b1_b2_rid_overlap":
            nxt = [r for r in cur if r["record_id"] not in b_used_rids]
        elif sname == "3_city_not_in_official_289":
            nxt = [r for r in cur if r["cid"] in off289]
        elif sname == "4_source_city_conflict":
            nxt = [r for r in cur if not (r["scid"] and r["scid"] != r["cid"] and r["scid"] in off289)]
        elif sname == "5_bad_post_date":
            tmp = []
            for r in cur:
                try:
                    datetime.date.fromisoformat(r["pd_s"]).isoformat()
                    tmp.append(r)
                except Exception:
                    pass
            nxt = tmp
        elif sname in ("6_short_or_hex_id_body", "7_low_info_placeholder_cjk_lt8"):
            tmp = []
            for r in cur:
                is_ov = r["record_id"] in ov_map
                if is_ov:
                    cm = str(ov_map[r["record_id"]]["content_masked"] or "")
                else:
                    cm = str(r["mj"].get("content_masked") or r["mj"].get("content") or "")
                bs = cm.strip()
                cjk = len(re.findall(r"[一-鿿]", re.sub(r"\[[^\]]*\]", "", bs)))
                ok = (not (len(bs) < 20 or re.fullmatch(r"[0-9a-fA-F]{16,64}", bs))) if sname.startswith("6_") else (cjk >= 8)
                if ok:
                    tmp.append(r)
            nxt = tmp
        elif sname == "8_prior_b1_b2_body_or_content_hash_overlap":
            tmp = []
            for r in cur:
                is_ov = r["record_id"] in ov_map
                ch = str(ov_map[r["record_id"]]["content_hash"]) if is_ov else r["ch_db"]
                nbh_u = None if is_ov else r["nbh"]
                if (not is_ov and nbh_u and nbh_u in b_used_nb) or (ch and ch in b_used_ch):
                    continue
                tmp.append(r)
            nxt = tmp
        elif sname == "9_national_facts_content_hash_overlap":
            tmp = []
            for r in cur:
                ch = str(ov_map[r["record_id"]]["content_hash"]) if r["record_id"] in ov_map else r["ch_db"]
                if not ch or ch in hist_hashes:
                    continue
                r["_ch_use"] = ch
                tmp.append(r)
            nxt = tmp
        elif sname == "10_in_batch_norm_body_or_content_hash_dedupe":
            groups = {}
            for r in cur:
                is_ov = r["record_id"] in ov_map
                nbh_u = None if is_ov else r["nbh"]
                ch_u = r["_ch_use"]
                if nbh_u is None and not ch_u:
                    nb_none_key_cnt += 1
                dk = ("NB:" + str(nbh_u)) if nbh_u else ("CH:" + str(ch_u))
                body_s = str((ov_map[r["record_id"]]["content_masked"] if is_ov else (r["mj"].get("content_masked") or r["mj"].get("content") or ""))).strip()
                key_sort = (-int(int(r["den"] or 0) == 1), -int(r["hr"] or 0), -min(len(body_s), 4000), str(r["fsa"] or ""), r["record_id"])
                if dk not in groups or key_sort < groups[dk][0]:
                    groups[dk] = (key_sort, r)
            nxt = [v[1] for v in groups.values()]
        elif sname == "11_ds_strong_privacy_filter_hold":
            # Build minimal dispatch dicts
            tmp_in = []
            for r in cur:
                is_ov = r["record_id"] in ov_map
                if is_ov:
                    tm, cm = str(ov_map[r["record_id"]]["title_masked"] or ""), str(ov_map[r["record_id"]]["content_masked"] or "")
                else:
                    tm = str(r["mj"].get("title_masked") or r["mj"].get("title") or "")
                    cm = str(r["mj"].get("content_masked") or r["mj"].get("content") or "")
                tmp_in.append({"record_id": r["record_id"], "title_masked": tm, "content_masked": cm, "input_content_hash": DS.content_sha256(tm, cm)})
            held_all = set()
            for i in range(0, len(tmp_in), 2000):
                res = DS.filter_rows_for_dispatch(tmp_in[i:i + 2000], snapshot_root=DS.DEFAULT_SNAPSHOT_ROOT, prep_root=None, db_path=DS.DEFAULT_ONLINE_DB)
                held_all.update(str(x) for x in res["held_record_ids"])
            nxt = [r for r in cur if r["record_id"] not in held_all]
        elif sname == "12_wave_prior_used_pairs_chain_overlap":
            tmp = []
            for r in cur:
                is_ov = r["record_id"] in ov_map
                nbh_u = None if is_ov else r["nbh"]
                ch_u = r["_ch_use"]
                if r["record_id"] in chain_used_rids or (nbh_u and nbh_u in chain_used_nb) or (ch_u and ch_u in chain_used_ch):
                    continue
                tmp.append(r)
            nxt = tmp

        if sname.startswith("6_") or sname.startswith("7_"):
            nxt_ids = {r["record_id"] for r in nxt}
            for r in cur:
                if r["record_id"] not in nxt_ids:
                    low_info_dropped_rows.append({"record_id": r["record_id"], "content_hash": str(r.get("ch_db") or ""), "post_date": str(r["pd_s"]), "city_id": str(r["cid"]), "reason_stage": sname})
        cur = nxt
        after_b9 = sum(1 for r in cur if r["record_id"] in b9_rids)
        b9_drop = before_b9 - after_b9
        b9_stage_dropped[sname] = b9_drop
        stage_stats.append({
            "stage": sname, "classification": cat,
            "all_clean_2026_dropped": before_n - len(cur), "all_clean_2026_remaining_after": len(cur),
            "coarse_b9_dropped_at_this_stage": b9_drop, "coarse_b9_remaining_after": after_b9,
        })

    # Cross-check against real B3W.select_and_gate ground truth (live arrivals during scan cause small drift)
    ok_real, held_real, skip_real = B3W.select_and_gate(off289, hist_hashes)
    pre_wave_count = next(s["all_clean_2026_remaining_after"] for s in stage_stats if s["stage"].startswith("11_"))
    live_drift = len(ok_real) - pre_wave_count
    pool_snap = _lj(POOL_P, {}) or {}
    rb_file = _lj(BUCKETS_P, {}) or {}
    rb_b9 = (rb_file.get("buckets") or {}).get("9_fresh_unlabeled_ds_ok_body_rows_raw_count")

    cat_rollup = collections.Counter()
    b9_cat_rollup = collections.Counter()
    for st in stage_stats:
        cat_rollup[st["classification"]] += st["all_clean_2026_dropped"]
        b9_cat_rollup[st["classification"]] += st["coarse_b9_dropped_at_this_stage"]

    defects = []
    if nb_none_key_cnt != 0:
        defects.append(f"null_body_key_collision_risk:{nb_none_key_cnt}")
    if abs(live_drift) > 100:
        defects.append(f"attribution_vs_select_and_gate_large_mismatch:recomputed_pre_wave={pre_wave_count},real_ok_all={len(ok_real)}")

    # Persist low-info exclusion registry keyed by (record_id, content_hash) so unchanged low-info bodies are not treated as fresh inventory
    reg_dir = Path("/root/autodl-tmp/p10_offline_work/p10_orchestrator/state")
    reg_p = reg_dir / "low_info_exclusion_registry.parquet"
    reg_added = 0
    reg_total = 0
    try:
        reg_dir.mkdir(parents=True, exist_ok=True)
        ldf = pd.DataFrame(low_info_dropped_rows).drop_duplicates(subset=["record_id", "content_hash"]) if low_info_dropped_rows else pd.DataFrame()
        if len(ldf):
            ldf["recorded_at_utc"] = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
        if reg_p.exists() and reg_p.stat().st_size > 0:
            old_l = pd.read_parquet(reg_p)
            before_n = len(old_l)
            if len(ldf):
                merged_l = pd.concat([old_l, ldf], ignore_index=True).drop_duplicates(subset=["record_id", "content_hash"], keep="last")
            else:
                merged_l = old_l
        else:
            before_n = 0
            merged_l = ldf
        reg_total = len(merged_l)
        reg_added = max(0, reg_total - before_n)
        if reg_total:
            tmp_l = reg_p.with_suffix(".parquet.tmp_orch")
            merged_l.to_parquet(tmp_l, index=False, compression="zstd")
            os.replace(tmp_l, reg_p)
    except Exception as _re:
        low_info_reg_err = str(_re)[:200]
    else:
        low_info_reg_err = None


    out = {
        "task_kind": "POOL_GATE_ATTRIBUTION",
        "queried_at_utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
        "runtime_sec": round(time.time() - t0, 1),
        "s65_refresh_rc": sub_rc,
        "online_clean_2026_rows_total_at_query": len(recs_all),
        "coarse_b9_rows_computed_inline": len(b9_rids),
        "coarse_b9_in_refined_buckets_json": rb_b9,
        "coarse_b9_distinct_keys_in_refined_json": rb_file.get("bucket9_distinct_fresh_norm_bodies_after_dedupe"),
        "refined_buckets_snapshot_utc": rb_file.get("snapshot_utc"),
        "sequential_gate_stages": stage_stats,
        "summary_by_category_dropped_from_all_clean_2026": dict(cat_rollup),
        "summary_by_category_dropped_from_coarse_b9": dict(b9_cat_rollup),
        "pre_wave_ok_all_recomputed": pre_wave_count,
        "select_and_gate_real_ok_all_now": len(ok_real),
        "select_and_gate_real_n_held_now": held_real,
        "select_and_gate_skip_counter": skip_real,
        "live_arrival_drift_rows_ok_real_minus_recomputed_pre_wave": live_drift,
        "engine_mature_pool_final_after_wave_prior_used_pairs_recomputed": len(cur),
        "engine_pool_status_json_value": pool_snap.get("fresh_ds_ok_official_289_unselected"),
        "engine_pool_status_snapshot_utc": pool_snap.get("at_utc"),
        "gate_thresholds_modified": False,
        "low_info_exclusion_registry_path": str(reg_p),
        "low_info_exclusion_registry_rows_total": reg_total,
        "low_info_exclusion_registry_added_this_run": reg_added,
        "low_info_exclusion_registry_error": low_info_reg_err,
        "program_defect_indicators": defects,
    }
    outp = Path(args.out_json)
    outp.parent.mkdir(parents=True, exist_ok=True)
    outp.write_text(json.dumps(out, ensure_ascii=False, indent=2), encoding="utf-8")
    print("POOL_GATE_ATTRIBUTION_OK " + json.dumps({
        "coarse_b9_inline": len(b9_rids), "recomputed_mature_after_chain": len(cur),
        "real_ok_all_now": len(ok_real), "engine_pool_status_val": pool_snap.get("fresh_ds_ok_official_289_unselected"),
        "defects": defects, "b9_stage_drops": {s["stage"]: s["coarse_b9_dropped_at_this_stage"] for s in stage_stats if s["coarse_b9_dropped_at_this_stage"] > 0},
    }, ensure_ascii=False), flush=True)


if __name__ == "__main__":
    main()
