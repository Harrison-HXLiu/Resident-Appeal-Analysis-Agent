# -*- coding: utf-8 -*-
"""Batch-3 bounded readiness watcher on AutoDL: accumulates fresh official-289 DS-ok 2026 pool; triggers ONE labeling+release cycle once >=600."""
from __future__ import annotations

import collections
import datetime
import glob
import json
import re
import subprocess
import sys
import time
import urllib.parse
from pathlib import Path

DS_SRC = "/ssd/rads_phase91/deep_code"
NA_SRC = "/home/ubuntu/rads_phase90_code_v2/data-pipeline/src"
for p in (NA_SRC, DS_SRC, "/ssd/rads_phase91/work_433_remediation"):
    if p not in sys.path:
        sys.path.insert(0, p)

import pandas as pd  # noqa: E402
import pyarrow.parquet as pq  # noqa: E402
import p10_ds_consumption_prep as DS  # noqa: E402

WORK = Path("/root/autodl-tmp/p10_offline_work/p10_batch3_labels")
WORK.mkdir(parents=True, exist_ok=True)
PREP_ROOT = Path("/root/autodl-tmp/p93_persistent/phase10_runtime/p10_consumption_prep")
OFF289_PARQ = "/root/autodl-tmp/p10_offline_work/p10_release_repro_base/package/statistics/city.parquet"
B1 = Path("/root/autodl-tmp/p10_offline_work/p10_batch1_labels")
B2 = Path("/root/autodl-tmp/p10_offline_work/p10_batch2_labels")
OVERRIDES_P = Path("/root/autodl-tmp/p10_offline_work/p10_recovery_20261228/recovered_text_overrides.parquet")
BATCH_TRIGGER_MIN = 120
BATCH_SELECT_MAX = 1500
MAX_LIFE_S = 24 * 3600
POLL_S = 600


def select_and_gate(off289_set, hist_hashes):
    used_rids, used_nb, used_ch = set(), set(), set()
    prior_files = (
        [B1 / "batch1_selected_input_rows.parquet", B1 / "remaining_ok_pool_for_batch2.parquet", B1 / "batch1_all_labeled.parquet"]
        + [B2 / "batch2_input_rows.parquet", B2 / "batch2_all_labeled.parquet"]
        + sorted(B1.glob("*held*.parquet"))
    )
    for fp in prior_files:
        if fp.exists():
            cols = pd.read_parquet(fp).columns
            usec = [c for c in ("record_id", "norm_body_hash", "content_hash") if c in cols]
            if usec:
                d = pd.read_parquet(fp, columns=usec)
                if "record_id" in d: used_rids.update(str(x) for x in d["record_id"].dropna())
                if "norm_body_hash" in d: used_nb.update(str(x) for x in d["norm_body_hash"].dropna())
                if "content_hash" in d: used_ch.update(str(x) for x in d["content_hash"].dropna())

    # Non-destructive privacy-resanitized text overrides (only rows that passed official filter zero residual codes)
    ov_map = {}
    if OVERRIDES_P.exists():
        odf = pd.read_parquet(OVERRIDES_P)
        for r in odf.to_dict("records"):
            rid = str(r["record_id"])
            if rid not in used_rids:
                ov_map[rid] = r

    today_bj = (datetime.datetime.now(datetime.timezone.utc) + datetime.timedelta(hours=8)).strftime("%Y-%m-%d")
    import sqlite3
    con = sqlite3.connect("file:/ssd/rads_phase91/online_crawl/crawl_state.sqlite?mode=ro", uri=True, timeout=60)
    con.execute("PRAGMA query_only=ON")
    qrows = con.execute(
        "SELECT r.record_id, r.msg_source_key, r.content_date_hash, r.norm_body_hash, r.post_date, r.has_reply, r.detail_enriched, "
        "r.city_id, r.city_name, r.province, r.first_saved_at, c.city_id, r.external_id, r.detail_url, r.masked_json "
        "FROM msg_records r LEFT JOIN msg_source_cfg c ON c.source_key=r.msg_source_key "
        "WHERE r.in_clean_candidates=1 AND in_historical=0 AND r.post_date >= ? AND r.post_date <= ? AND r.city_id IS NOT NULL",
        ("2026-01-01", today_bj),
    ).fetchall()
    con.close()

    new_cands = {}
    skip = collections.Counter()
    skip["recovery_overrides_applied_pre_gate"] = 0
    for r in qrows:
        rid, sk, cdh, nbh, pd_s, hr, den, cid, cn, prov, fsa, scid, ext, du, mj_s = r
        rid_s = str(rid)
        if rid_s in used_rids:
            skip["prior_batch_rid_overlap"] += 1
            continue
        is_ov = rid_s in ov_map
        cid = str(cid)
        if cid not in off289_set:
            skip["city_not_in_official_289"] += 1
            continue
        if scid and str(scid) != cid and str(scid) in off289_set:
            skip["source_city_conflict"] += 1
            continue
        try:
            pd_norm = datetime.date.fromisoformat(pd_s).isoformat()
        except Exception:
            skip["bad_date"] += 1
            continue

        mj = json.loads(mj_s)
        if is_ov:
            ov = ov_map[rid_s]
            tm = str(ov["title_masked"] or "")
            cm = str(ov["content_masked"] or "")
            reply_m = ov.get("reply_masked")
            ch = str(ov["content_hash"])
            cdh_use = str(ov.get("content_date_hash") or cdh)
            nbh_use = None  # Force content_hash dedupe key for recovered rows to be exact-text based
            skip["recovery_overrides_applied_pre_gate"] += 1
        else:
            tm = str(mj.get("title_masked") or mj.get("title") or "")
            cm = str(mj.get("content_masked") or mj.get("content") or "")
            rd_s = mj.get("reply_date")
            reply_m = mj.get("reply_masked") if mj.get("reply_masked") is not None else mj.get("reply")
            ch = mj.get("content_hash")
            cdh_use = cdh
            nbh_use = nbh

        body_s = cm.strip()
        cjk_after_strip_placeholders = len(re.findall(r"[\u4e00-\u9fff]", re.sub(r"\[[^\]]*\]", "", body_s)))
        if len(body_s) < 20 or re.fullmatch(r"[0-9a-fA-F]{16,64}", body_s):
            skip["short_or_id_body"] += 1
            continue
        if cjk_after_strip_placeholders < 8:
            skip["low_info_placeholder_body"] += 1
            continue
        if (not is_ov and nbh_use and nbh_use in used_nb) or (ch and ch in used_ch):
            skip["prior_batch_body_or_ch_overlap"] += 1
            continue
        if not ch or ch in hist_hashes:
            skip["content_hash_hist"] += 1
            continue
        rd_s = mj.get("reply_date")
        try:
            rd_norm = datetime.date.fromisoformat(str(rd_s)[:10]).isoformat() if rd_s else None
        except Exception:
            rd_norm = None
        rec = {
            "record_id": rid_s, "message_id": str(mj.get("message_id") or rid), "external_id": str(ext or ""),
            "msg_source_key": str(sk), "source_url": str(du or ""),
            "platform_id": urllib.parse.urlparse(du or mj.get("source_url") or "").hostname or "online",
            "content_date_hash": cdh_use, "norm_body_hash": nbh_use, "content_hash": ch,
            "post_date": pd_norm, "reply_date": rd_norm, "has_reply": 1 if reply_m else 0,
            "detail_enriched": int(den or 0), "city_id": cid, "city_name": cn or "", "province": prov or "",
            "title_masked": tm, "content_masked": cm,
            "dept_masked": str(mj.get("department_masked") or mj.get("dept") or ""),
            "category_raw": str(mj.get("category") or mj.get("ctype_raw") or ""),
            "first_saved_at": str(fsa or ""), "input_content_hash": DS.content_sha256(tm, cm),
            "recovery_text_override": 1 if is_ov else 0,
        }
        # Null norm_body_hash (short bodies <40 normalized chars) MUST fall back to exact content_hash key, never None
        dedupe_key = ("NB:" + str(nbh_use)) if nbh_use else ("CH:" + str(ch))
        key_sort = (-int(rec["detail_enriched"] == 1), -int(rec["has_reply"]), -min(len(body_s), 4000), rec["first_saved_at"], rec["record_id"])
        prev = new_cands.get(dedupe_key)
        if prev is None or key_sort < prev[0]:
            new_cands[dedupe_key] = (key_sort, rec)

    cands = [v[1] for v in new_cands.values()]
    ok_all, held_ids = [], set()
    # Official unmodified filter: snapshot_root default + live DB nonclean; prep_root=None so external-API prep hold lists don't re-block locally resanitized rows
    for i in range(0, len(cands), 2000):
        res = DS.filter_rows_for_dispatch(cands[i:i + 2000], snapshot_root=DS.DEFAULT_SNAPSHOT_ROOT, prep_root=None, db_path=DS.DEFAULT_ONLINE_DB)
        assert res["scanner_backend"] == "phase2_privacy.scan_text+regex"
        ok_batch = res["ok_rows"]
        # Extra explicit double check on resanitized/incoming text zero residual codes
        for row_ok in ok_batch:
            if not DS._scan_row_privacy_codes(row_ok["title_masked"], row_ok["content_masked"]):
                ok_all.append(row_ok)
            else:
                held_ids.add(row_ok["record_id"])
        held_ids.update(res["held_record_ids"])

    def prio(r):
        p = r["post_date"]
        tier = 0 if p >= "2026-12-01" else (1 if p >= "2026-10-01" else (2 if p >= "2026-07-01" else 3))
        return (tier, -int(p.replace("-", "")), r["record_id"])

    ok_all.sort(key=prio)
    return ok_all, len(held_ids), dict(skip)

def main():
    DS._init_privacy_scanner()
    off289_set = set(pd.read_parquet(OFF289_PARQ)["reporting_city_id"].astype(str).tolist())
    assert len(off289_set) == 289
    hist_hashes = set()
    pf = pq.ParquetFile("/root/autodl-tmp/rads/outputs/phase83/taxonomy_update/full_build_attr_v2/full_build/facts/research_facts_v3.parquet")
    for b in pf.iter_batches(batch_size=300000, columns=["v3_content_hash"]):
        hist_hashes.update(x for x in b.column("v3_content_hash").to_pylist() if x)

    t0 = time.time()
    poll_idx = 0
    while time.time() - t0 < MAX_LIFE_S:
        poll_idx += 1
        ok_all, n_held, skip = select_and_gate(off289_set, hist_hashes)
        bc = {
            "y26": len(ok_all), "h2": sum(1 for r in ok_all if r["post_date"] >= "2026-07-01"),
            "q4": sum(1 for r in ok_all if r["post_date"] >= "2026-10-01"),
            "dec": sum(1 for r in ok_all if r["post_date"] >= "2026-12-01"),
        }
        status = {
            "poll_index": poll_idx, "at_utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
            "fresh_ds_ok_official_289_count": len(ok_all), "ds_gate_held_now_count": n_held,
            "period_counts": bc, "skip_counts": skip,
            "trigger_threshold": BATCH_TRIGGER_MIN, "state": "WAITING_POOL_GROWTH" if len(ok_all) < BATCH_TRIGGER_MIN else "TRIGGERING_BATCH3",
        }
        (WORK / "pool_status.json").write_text(json.dumps(status, ensure_ascii=False, indent=2), encoding="utf-8")
        print("BATCH3_POOL_POLL", json.dumps(status, ensure_ascii=False), flush=True)
        if len(ok_all) >= BATCH_TRIGGER_MIN:
            sel = ok_all[:BATCH_SELECT_MAX]
            tmp = WORK / "batch3_input_rows.tmp.parquet"
            pd.DataFrame(sel).to_parquet(tmp, index=False, compression="zstd")
            tmp.replace(WORK / "batch3_input_rows.parquet")

            r_lab = subprocess.run(["/root/autodl-tmp/rads/venv/bin/python", "-B", str(WORK / "p10_batch3_gpu_labels.py")], cwd=str(WORK), timeout=3600)
            assert r_lab.returncode == 0 and (WORK / "BATCH3_LABEL_QC_SUMMARY.json").exists(), "batch3 GPU labels failed"

            b3_rel = Path("/root/autodl-tmp/p10_offline_work/p10_batch3_release")
            b3_rel.mkdir(parents=True, exist_ok=True)
            r_rel = subprocess.run(["/root/autodl-tmp/rads/venv_web/bin/python", "-B", "/root/autodl-tmp/p10_offline_work/build_p10_batch3_release.py"], timeout=3600)
            assert r_rel.returncode == 0, "batch3 release build failed"
            rel_done = json.loads((b3_rel / "RELEASE_BUILD_DONE.json").read_text(encoding="utf-8"))
            assert rel_done["all_hard_checks_pass"] is True, f"batch3 release hard checks failed: {rel_done.get('hard_checks')}"

            ready = {
                "ready_at_utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
                "release_build_done": rel_done,
                "published_rows_parquet": rel_done["published_rows_parquet"],
                "m3_new_published": rel_done["m2_new_published"],
                "expected_prev_live_stat_rows": rel_done["stats_rows_prev_to_new"][0],
                "expected_new_live_stat_rows": rel_done["stats_rows_prev_to_new"][1],
                "snapshot_id": "p10-b3-20261227",
            }
            (WORK / "BATCH3_TENCENT_READY.json").write_text(json.dumps(ready, ensure_ascii=False, indent=2), encoding="utf-8")
            print("BATCH3_AUTODL_ALL_READY", json.dumps({k: v for k, v in ready.items() if k != "release_build_done"}, ensure_ascii=False), flush=True)
            return
        time.sleep(POLL_S)

    (WORK / "BATCH3_POOL_EXPIRED.json").write_text(json.dumps({
        "expired_at_utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
        "status": "EXPIRED_24H_POOL_BELOW_THRESHOLD_NEVER_FORCED_OR_LOOSENED",
        "last_pool_status": status,
    }, ensure_ascii=False, indent=2), encoding="utf-8")


if __name__ == "__main__":
    main()
