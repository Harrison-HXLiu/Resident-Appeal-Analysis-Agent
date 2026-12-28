#!/usr/bin/env python3
"""Isolated fresh mutually-exclusive accounting, privacy-hold categorization and non-destructive local span resanitize recovery. Does NOT modify msg_records or official hold lists."""
from __future__ import annotations

import collections
import glob
import hashlib
import json
import multiprocessing as mp
import os
import re
import sqlite3
import sys
import time
from pathlib import Path

import pandas as pd

sys.path.insert(0, "/ssd/rads_phase91/deep_code")
import p10_ds_consumption_prep as DS  # noqa: E402

OUT_DIR = Path("/root/autodl-tmp/p10_offline_work/p10_recovery_20261228")
OUT_DIR.mkdir(parents=True, exist_ok=True)
PREP = Path("/root/autodl-tmp/p93_persistent/phase10_runtime/p10_consumption_prep")

P2 = None
P1_PATS = None


def init_w():
    global P2, P1_PATS
    DS._init_privacy_scanner()
    import importlib
    P2 = importlib.import_module("national_agent.phase2.privacy")
    P2._ensure_loaded()
    from national_agent.privacy import redaction as r1
    P1_PATS = [getattr(r1, n) for n in ("EMAIL_RE", "ID_CARD_RE", "PHONE_RE", "LANDLINE_RE", "LONG_NUMBER_RE", "URL_RE", "ADDRESS_RE", "TITLE_NAME_RE", "SALUTATION_RE") if hasattr(r1, n)]


def merge_replace(cur, spans):
    spans = sorted(spans)
    merged = []
    for s, e in spans:
        if merged and s <= merged[-1][1]:
            merged[-1] = (merged[-1][0], max(merged[-1][1], e))
        else:
            merged.append((s, e))
    out, last = [], 0
    for s, e in merged:
        out.append(cur[last:s])
        out.append("[已脱敏]")
        last = e
    out.append(cur[last:])
    return "".join(out)


def span_resanitize(text):
    cur = text or ""
    for pno in range(8):
        if not DS._scan_row_privacy_codes("", cur):
            return cur
        spans = []
        full_span_mode = pno >= 2
        for rule in P2._RULES:
            for pat in rule.patterns:
                for m in pat.finditer(cur):
                    gd = m.groupdict() or {}
                    s, e = m.span() if (full_span_mode or not gd.get("value")) else m.span("value")
                    if e > s:
                        spans.append((s, e))
        if pno >= 3:
            for pat in P1_PATS:
                for m in pat.finditer(cur):
                    if m.end() > m.start():
                        spans.append((m.start(), m.end()))
        if not spans:
            return cur
        nt = merge_replace(cur, spans)
        if nt == cur:
            return cur
        cur = nt
    return cur


def resan_worker(item):
    rid, tm, cm, rm = item
    return (rid, span_resanitize(tm), span_resanitize(cm), span_resanitize(rm) if rm else None)


def main():
    t0 = time.time()
    init_w()
    DS._init_privacy_scanner()
    backend = DS.privacy_scanner_backend()
    assert backend == "phase2_privacy.scan_text+regex", f"strong scanner not active: {backend}"

    pub1 = pd.read_parquet("/root/autodl-tmp/p10_offline_work/p10_batch1_release/batch1_published_rows.parquet")
    pub2 = pd.read_parquet("/root/autodl-tmp/p10_offline_work/p10_batch2_labels/batch2_published_rows_for_pg.parquet")
    pub = pd.concat([pub1, pub2], ignore_index=True)
    pub_rids = set(pub["record_id"].astype(str))
    pub_mids = set(pub["message_id"].astype(str))
    pub_pids = set(pub["pid"].astype(str))
    pub_ch = set(pub["content_hash"].dropna().astype(str))
    pub_cdh = set(pub["content_date_hash"].dropna().astype(str))
    pub_nb = set(pub["norm_body_hash"].dropna().astype(str))

    off289 = set(pd.read_parquet("/root/autodl-tmp/p10_offline_work/p10_release_repro_base/package/statistics/city.parquet", columns=["reporting_city_id"])["reporting_city_id"].astype(str))
    base_pids = set(pd.read_parquet("/root/autodl-tmp/rads/outputs/phase82/full_build/facts_stats_min_v1.parquet", columns=["pid"])["pid"].astype(str))
    all_pid_forbidden = pub_pids | base_pids

    prior_fail_rids, prior_used_nb_all, prior_used_ch_all = set(), set(), set()
    B1 = Path("/root/autodl-tmp/p10_offline_work/p10_batch1_labels")
    B2 = Path("/root/autodl-tmp/p10_offline_work/p10_batch2_labels")
    qc_fail_reasons_counter = collections.Counter()
    qc_fail_df_rows = []
    for p in [B1/"batch1_selected_input_rows.parquet", B1/"remaining_ok_pool_for_batch2.parquet", B1/"batch1_all_labeled.parquet", B2/"batch2_input_rows.parquet", B2/"batch2_all_labeled.parquet"]:
        d = pd.read_parquet(p)
        if "norm_body_hash" in d:
            prior_used_nb_all.update(d["norm_body_hash"].dropna().astype(str))
        if "content_hash" in d:
            prior_used_ch_all.update(d["content_hash"].dropna().astype(str))
        if "qc_pass" in d:
            prior_fail_rids.update(d.loc[~d["qc_pass"], "record_id"].astype(str))
            for _, r in d[~d["qc_pass"]].iterrows():
                qc_fail_reasons_counter[str(r.get("qc_fail_reasons") or "unspecified")] += 1
                qc_fail_df_rows.append(r)
    # Also wave_003 labeled QC fails (not published, not in prior_fail_rids unless counted — report separately)
    w3_all = Path("/root/autodl-tmp/p10_offline_work/p10_waves/wave_003/wave_all_labeled.parquet")
    w3_qc_fail = 0
    w3_qc_reasons = collections.Counter()
    if w3_all.exists():
        dw = pd.read_parquet(w3_all)
        wf = dw[~dw["qc_pass"]]
        w3_qc_fail = int(len(wf))
        for v in wf["qc_fail_reasons"]:
            w3_qc_reasons[str(v)] += 1

    for fp in glob.glob(str(B1 / "*held*.parquet")):
        d = pd.read_parquet(fp)
        if "norm_body_hash" in d:
            prior_used_nb_all.update(d["norm_body_hash"].dropna().astype(str))

    today_bj = (pd.Timestamp.now(tz="UTC") + pd.Timedelta(hours=8)).strftime("%Y-%m-%d")
    con = sqlite3.connect("file:/ssd/rads_phase91/online_crawl/crawl_state.sqlite?mode=ro", uri=True, timeout=60)
    con.execute("PRAGMA query_only=ON")
    qrows = con.execute(
        "SELECT record_id, msg_source_key, external_id, detail_url, city_id, city_name, province, post_date, norm_body_hash, content_date_hash, masked_json, has_reply FROM msg_records WHERE in_clean_candidates=1 AND in_historical=0 AND post_date>=? AND post_date<=?",
        ("2026-01-01", today_bj),
    ).fetchall()
    # Non-official-289 city_id null/conflict crosscheck
    con.close()

    N = len(qrows)
    buckets = collections.Counter()
    pend_ds = []
    pend_meta = {}
    city_non289_samples = collections.Counter()
    for row in qrows:
        rid, sk, ext, du, cid, cn, prov, pd_s, nbh, cdh, mj_s, hr = row
        mj = json.loads(mj_s or "{}")
        rid = str(rid)
        mid = str(mj.get("message_id") or rid)
        cid_s = str(cid or "")
        ch = mj.get("content_hash")
        nbh_s = str(nbh or "")
        pid = hashlib.sha1(("p82:" + mid).encode()).hexdigest()[:16] if mid else ""
        tm = mj.get("title_masked") or mj.get("title") or ""
        cm = mj.get("content_masked") or mj.get("content") or ""
        rm = mj.get("reply_masked") if mj.get("reply_masked") is not None else (mj.get("reply") or None)

        if rid in pub_rids:
            buckets["1_exact_record_id_already_published_live"] += 1
        elif (ch and ch in pub_ch) or (cdh and cdh in pub_cdh):
            buckets["2_same_content_hash_crosspost_of_already_published"] += 1
        elif cid_s not in off289:
            buckets["3_city_not_in_official_report_289_scope"] += 1
            city_non289_samples[f"{cn}({cid_s})"] += 1
        elif nbh_s and nbh_s in pub_nb:
            buckets["4_same_norm_body_hash_as_already_published_crosspost"] += 1
        elif (pid and pid in all_pid_forbidden) or (mid and mid in pub_mids):
            buckets["5_pid_or_message_id_collides_with_published_or_historical"] += 1
        else:
            pend_ds.append((rid, {"record_id": rid, "title_masked": tm, "content_masked": cm, "input_content_hash": DS.content_sha256(tm, cm)}))
            pend_meta[rid] = {
                "rid": rid, "sk": str(sk), "cid": cid_s, "cn": cn or "", "prov": prov or "", "pd": pd_s,
                "nbh": nbh_s or None, "cdh": cdh, "ch": ch or DS.content_sha256(tm, cm),
                "tm": tm, "cm": cm, "rm": rm, "mj": mj, "has_reply": int(hr or 0),
            }

    # Classify DS hold reasons precisely using privacy_precheck_rows + hold ID lists
    snap_hold = set(DS.load_privacy_hold_ids(DS.DEFAULT_SNAPSHOT_ROOT))
    extra_priv = set(DS.load_extra_privacy_hold_ids(PREP))
    extra_qual = set(DS.load_extra_quality_hold_ids(PREP))
    db_nonclean_ids = set(DS.load_live_nonclean_record_ids(DS.DEFAULT_ONLINE_DB, [x[0] for x in pend_ds]))

    held_rids = set()
    hold_code_counter = collections.Counter()
    hold_reason_counter = collections.Counter()
    hold_only_in_extra_lists_zero_text_codes = 0
    for i in range(0, len(pend_ds), 2000):
        chunk_rows = [x[1] for x in pend_ds[i:i+2000]]
        ok_rows, h_rows = DS.privacy_precheck_rows(chunk_rows, set(snap_hold) | extra_priv | extra_qual | db_nonclean_ids)
        ok_ids = set(x["record_id"] for x in ok_rows)
        for h in h_rows:
            held_rids.add(h["record_id"])
            hold_reason_counter[h["reason"]] += 1
            codes = h["privacy_rule_codes"]
            for c in codes:
                hold_code_counter[c] += 1
            non_list_codes = [c for c in codes if c != "PRIVACY_HOLD_RECORD_ID"]
            if not non_list_codes:
                hold_only_in_extra_lists_zero_text_codes += 1

    remain_for_nb = []
    for rid, _ in pend_ds:
        if rid in held_rids:
            buckets["6_ds_privacy_or_hold_gate_held_now"] += 1
        elif rid in prior_fail_rids:
            buckets["7_labeled_before_but_label_QC_failed"] += 1
        elif (pend_meta[rid]["nbh"] and pend_meta[rid]["nbh"] in prior_used_nb_all) or (pend_meta[rid]["ch"] and pend_meta[rid]["ch"] in prior_used_ch_all):
            buckets["8_same_body_or_content_as_prior_batch_input_but_not_selected_then"] += 1
        else:
            buckets["9_fresh_unlabeled_ds_ok_body_rows_raw_count"] += 1
            remain_for_nb.append(rid)

    b9_rows = [pend_meta[rid] for rid in remain_for_nb]
    b9_null_n = sum(1 for x in b9_rows if not x["nbh"])
    b9_fixed_keys = {(x["nbh"] if x["nbh"] else ("CH:" + str(x["ch"]))) for x in b9_rows}
    assert sum(buckets.values()) == N

    # Privacy resanitize recovery in isolated copy (only for held rows not in snapshot hold and not DB nonclean)
    held_items = []
    for rid in sorted(held_rids):
        if rid in snap_hold or rid in db_nonclean_ids:
            continue
        m = pend_meta[rid]
        held_items.append((rid, m["tm"], m["cm"], m["rm"]))

    resan_map = {}
    with mp.Pool(6, initializer=init_w) as pool:
        for rid, tm2, cm2, rm2 in pool.imap_unordered(resan_worker, held_items, chunksize=200):
            resan_map[rid] = (tm2, cm2, rm2)

    override_rows = []
    recovered_text_changed = 0
    recovered_text_unchanged_extra_hold_only = 0
    rec_gate_held_after_resan = 0
    rec_gate_scanner_backend = None

    if "/ssd/rads_phase92_code" not in sys.path:
        sys.path.append("/ssd/rads_phase92_code")
    from collection.phase9 import hashes as _hs

    cand_recs = []
    for rid, (tm2, cm2, rm2) in resan_map.items():
        m = pend_meta[rid]
        ch2 = DS.content_sha256(tm2, cm2)
        cdh2 = _hs.content_date_hash_v2(tm2, cm2, str(m["pd"])[:10])
        if ch2 in pub_ch or cdh2 in pub_cdh:
            continue
        in_rec = {"record_id": rid, "title_masked": tm2, "content_masked": cm2, "input_content_hash": DS.content_sha256(tm2, cm2)}
        cand_recs.append((in_rec, m, tm2, cm2, rm2, ch2))

    for i in range(0, len(cand_recs), 2000):
        batch_in = [x[0] for x in cand_recs[i:i+2000]]
        # OFFICIAL unmodified strong filter: snapshot_root=official default, prep_root=None (not using external-API prep hold lists), live DB nonclean enforced
        res = DS.filter_rows_for_dispatch(batch_in, snapshot_root=DS.DEFAULT_SNAPSHOT_ROOT, prep_root=None, db_path=DS.DEFAULT_ONLINE_DB)
        rec_gate_scanner_backend = res["scanner_backend"]
        assert res["scanner_backend"] == "phase2_privacy.scan_text+regex"
        ok_ids = set(x["record_id"] for x in res["ok_rows"])
        rec_gate_held_after_resan += int(res["held_count"])
        for in_rec, m, tm2, cm2, rm2, ch2 in cand_recs[i:i+2000]:
            if in_rec["record_id"] not in ok_ids:
                continue
            # Strict zero text codes on title/body check (DS filter already enforces, double assert)
            assert not DS._scan_row_privacy_codes(tm2, cm2)
            orig_tm, orig_cm = m["tm"], m["cm"]
            changed = (tm2 != orig_tm) or (cm2 != orig_cm)
            if changed:
                recovered_text_changed += 1
            else:
                recovered_text_unchanged_extra_hold_only += 1
            override_rows.append({
                "record_id": m["rid"], "message_id": m["mj"].get("message_id") or m["rid"],
                "msg_source_key": m["sk"], "external_id": m["mj"].get("external_id") or "",
                "detail_url": m["mj"].get("detail_url") or m["mj"].get("source_url") or "",
                "post_date": m["pd"], "reply_date": m["mj"].get("reply_date"), "has_reply": m["has_reply"],
                "detail_enriched": int(m["mj"].get("detail_enriched") or 0),
                "city_id": m["cid"], "city_name": m["cn"], "province": m["prov"],
                "title_masked": tm2, "content_masked": cm2, "reply_masked": rm2,
                "dept_masked": str(m["mj"].get("department_masked") or m["mj"].get("reply_unit") or ""),
                "category_raw": str(m["mj"].get("category") or m["mj"].get("ctype_raw") or ""),
                "content_date_hash": cdh2, "norm_body_hash": m["nbh"], "content_hash": ch2,
                "recovery_kind": "resanitized_text_changed" if changed else "text_unchanged_extra_hold_only",
            })

    odf = pd.DataFrame(override_rows)
    odf_path = OUT_DIR / "recovered_text_overrides.parquet"
    if len(odf):
        odf.to_parquet(odf_path, index=False, compression="zstd")

    summary = {
        "generated_at_utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
        "today_bj": today_bj,
        "runtime_sec": round(time.time() - t0, 1),
        "privacy_scanner_backend": backend,
        "online_clean_2026_total_now": N,
        "fresh_mutually_exclusive_buckets_now": dict(sorted(buckets.items())),
        "bucket_sum_equals_total": sum(buckets.values()) == N,
        "bucket9_decomposition": {
            "rows_total": len(b9_rows),
            "rows_with_null_norm_body_hash": b9_null_n,
            "rows_with_nonnull_norm_body_hash": len(b9_rows) - b9_null_n,
            "distinct_keys_under_null_to_content_hash_fix": len(b9_fixed_keys),
            "old_distinct_keys_counting_none_as_one_bucket": len({(x["nbh"] or "") for x in b9_rows}),
        },
        "non_official_289_bucket3_top30_names": city_non289_samples.most_common(30),
        "privacy_hold_categorization_now": {
            "bucket6_total_held": buckets["6_ds_privacy_or_hold_gate_held_now"],
            "held_by_reason_counts": dict(hold_reason_counter.most_common(20)),
            "held_by_rule_code_hit_counts": dict(hold_code_counter.most_common(25)),
            "held_with_zero_text_rule_codes_only_hold_list_ids": hold_only_in_extra_lists_zero_text_codes,
            "official_snapshot_privacy_hold_ids_count": len(snap_hold),
            "extra_privacy_hold_ids_count": len(extra_priv),
            "extra_quality_hold_ids_count": len(extra_qual),
            "live_db_nonclean_ids_among_pend": len(db_nonclean_ids),
        },
        "privacy_local_resanitize_recovery_result": {
            "method": "Non-destructive isolated copy; P2.redact_text-equivalent rules + project DS 8-pass span_resanitize; passed through UNMODIFIED DS.filter_rows_for_dispatch with official snapshot_root=DEFAULT_SNAPSHOT_ROOT, prep_root=None (not external-API prep hold lists), db_path=live DB (live nonclean blocked). Never modified msg_records or official hold list files.",
            "official_filter_scanner_backend": rec_gate_scanner_backend,
            "input_held_rows_excluding_snapshot_hold_and_db_nonclean": len(held_items),
            "passed_official_filter_into_override_parquet": int(len(odf)),
            "still_held_by_official_filter_after_resanitize": int(rec_gate_held_after_resan),
            "of_passed_text_changed_by_resanitize": recovered_text_changed,
            "of_passed_text_unchanged_held_only_by_extra_lists": recovered_text_unchanged_extra_hold_only,
            "override_parquet_path": str(odf_path) if len(odf) else None,
            "override_distinct_record_id": int(odf["record_id"].nunique()) if len(odf) else 0,
        },
        "prior_model_qc_fail_analysis": {
            "prior_fail_rids_count": len(prior_fail_rids),
            "qc_fail_reasons_top20": dict(qc_fail_reasons_counter.most_common(20)),
            "threshold_relaxed": False,
            "wave_003_qc_fail_count": w3_qc_fail,
            "wave_003_qc_fail_reasons": dict(w3_qc_reasons.most_common(10)),
        },
    }
    (OUT_DIR / "RECOVERY_AND_ACCOUNTING_SUMMARY.json").write_text(json.dumps(summary, ensure_ascii=False, indent=2), encoding="utf-8")
    print(json.dumps(summary, ensure_ascii=False, indent=2), flush=True)


if __name__ == "__main__":
    main()
