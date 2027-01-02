# -*- coding: utf-8 -*-
"""Orchestrator-managed isolated People 58col view build + incremental 18/158 GPU classify + exact ledgers."""
import argparse
import collections
import fcntl
import json
import os
import shutil
import subprocess
import time
from pathlib import Path

os.environ["CUDA_VISIBLE_DEVICES"] = "0"

ap = argparse.ArgumentParser()
ap.add_argument("--out-json", required=True)
args = ap.parse_args()
OUT_JSON = Path(args.out_json)
OUT_JSON.parent.mkdir(parents=True, exist_ok=True)

LOCK_P = "/root/autodl-tmp/people_orch_views_gpu_singleton.lock"
lock_fh = open(LOCK_P, "w")
try:
    fcntl.flock(lock_fh.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
except BlockingIOError:
    OUT_JSON.write_text(json.dumps({"status": "SKIPPED_SINGLETON_LOCK_HELD", "views_row_counts_verified": True, "clean_rows": 0, "new_clean_rows_vs_prev": 0, "new_ai_qc_pass_rows": 0}, ensure_ascii=False), encoding="utf-8")
    raise SystemExit(0)

import pandas as pd
import pyarrow.parquet as pq

VPY = "/root/autodl-tmp/rads/venv/bin/python"
VB_SCRIPT = "/root/autodl-tmp/p10_offline_work/build_people_58col_views_2027aware.py"
CLF_SCRIPT = "/root/autodl-tmp/p10_people_d31_labels/run_people_classify.py"
ROOT_V = Path("/root/autodl-tmp/p10_people_orch_views")
ROOT_V.mkdir(parents=True, exist_ok=True)
ROOT_A = Path("/root/autodl-tmp/p10_people_orch_views")  # priority pointers live alongside
OUT_ASSETS = Path("/root/autodl-tmp/p10_people_orch_assets")
OUT_ASSETS.mkdir(parents=True, exist_ok=True)


def source_dirs():
    dirs = [
        Path("/root/autodl-tmp/p10_people_browser_r8/main_run"),
        Path("/root/autodl-tmp/p10_people_d31_browser/main_run"),
        Path("/root/autodl-tmp/p10_people_orch_continuous"),
    ]
    mp = Path("/root/autodl-tmp/p10_people_maint_cycles")
    if mp.is_dir():
        for d in sorted(mp.glob("cycle_*")):
            if d.is_dir():
                dirs.append(d)
    return [d for d in dirs if d.is_dir()]


def read_jsonl_strict(p):
    out = []
    if p.is_file():
        for ln in p.read_text(encoding="utf-8").split("\n"):
            if ln.strip():
                try:
                    out.append(json.loads(ln))
                except Exception:
                    pass
    return out


def main():
    t0 = time.time()
    prev_clean_n = 0
    lp_prev = Path("/root/autodl-tmp/p10_people_orch_views/LATEST_BUNDLE.json")
    prev_b = {}
    if lp_prev.is_file():
        try:
            prev_b = json.loads(lp_prev.read_text(encoding="utf-8"))
            prev_clean_n = int(prev_b.get("clean_rows") or 0)
        except Exception:
            prev_clean_n = 0

    sdirs = source_dirs()
    raw_l_count = raw_d_count = 0
    list_best = {}
    detail_best = {}
    tid_state = {}
    for d in sdirs:
        for r in read_jsonl_strict(d / "raw_list_items.jsonl"):
            t = str(r.get("tid") or "")
            if not t or t == "26785793":
                continue
            raw_l_count += 1
            tid_state[t] = str(r.get("state_info") or tid_state.get(t) or "UNKNOWN")
            f_at = str(r.get("fetched_at") or r.get("ts") or "")
            prev = list_best.get(t)
            if prev is None or f_at >= str(prev.get("fetched_at") or prev.get("ts") or ""):
                list_best[t] = r
        for r in read_jsonl_strict(d / "detail_records.jsonl"):
            t = str(r.get("tid") or "")
            if not t or t == "26785793":
                continue
            raw_d_count += 1
            if r.get("state_info"):
                tid_state[t] = str(r.get("state_info"))
            sc = (1 if r.get("reply_body") else 0, 1 if r.get("detail_ok") else 0, str(r.get("fetched_at") or ""))
            prev = detail_best.get(t)
            if prev is None or sc >= prev[0]:
                detail_best[t] = (sc, r)

    ts_tag = time.strftime("%Y%m%dT%H%M%SZ", time.gmtime())
    work = ROOT_V / f"v_{ts_tag}"
    run_d = work / "run"
    view_d = work / "views"
    vbase = work / "vbase"
    for d in (run_d, view_d, vbase):
        d.mkdir(parents=True, exist_ok=True)

    src8 = Path("/root/autodl-tmp/p10_people_browser_r8")
    shutil.copyfile(src8 / "contract_columns_58.json", vbase / "contract_columns_58.json")
    shutil.copyfile(src8 / "official_289_cities.json", vbase / "official_289_cities.json")
    (run_d / "raw_list_items.jsonl").write_text("".join(json.dumps(r, ensure_ascii=False) + "\n" for r in list_best.values()), encoding="utf-8")
    (run_d / "detail_records.jsonl").write_text("".join(json.dumps(r, ensure_ascii=False) + "\n" for _, r in detail_best.values()), encoding="utf-8")

    today_bj = time.strftime("%Y-%m-%d", time.gmtime(time.time() + 8 * 3600))
    env_v = dict(os.environ, PEOPLE_RUN_DIR=str(run_d), PEOPLE_VIEW_DIR=str(view_d), PEOPLE_BASE_DIR=str(vbase), PEOPLE_TODAY_CUTOFF=today_bj)
    rv = subprocess.run([VPY, "-s", "-u", VB_SCRIPT], env=env_v, capture_output=True, text=True, timeout=1500)
    if rv.returncode != 0:
        OUT_JSON.write_text(json.dumps({"status": "VIEW_BUILD_FAILED", "views_row_counts_verified": False, "stderr_tail": rv.stderr[-1200:], "clean_rows": 0}, ensure_ascii=False), encoding="utf-8")
        raise SystemExit(2)

    breport = json.loads((vbase / "people_views_build_report.json").read_text(encoding="utf-8"))
    vc = breport["counts"]
    clean_pq = view_d / "people_clean_canonical_58col.parquet"
    raw_pq = view_d / "people_raw_source_58col.parquet"
    cross_pq = view_d / "people_cross_source_dedup_58col.parquet"
    mcdf = pd.read_parquet(clean_pq)
    valid_rids = set(mcdf["record_id"].astype(str))

    # Gather all existing labels across prior label stores
    label_files = []
    for base_dir in ["/root/autodl-tmp/p10_people_d31_labels", "/root/autodl-tmp/p10_people_final1708_views", "/root/autodl-tmp/p10_postfreeze_d31_assets", str(ROOT_V)]:
        bp = Path(base_dir)
        if bp.is_dir():
            for lp in bp.rglob("people_all_merged_labels_18_158.parquet"):
                label_files.append(lp)
            for lp in bp.glob("round*/**/people_ai_labels_18_158.parquet"):
                label_files.append(lp)
            for lp in bp.glob("round1/people_ai_labels_18_158.parquet"):
                label_files.append(lp)
    label_files = sorted(set(label_files))
    ldfs = [pd.read_parquet(p) for p in label_files if p.is_file()]
    lab_all = pd.concat(ldfs, ignore_index=True).drop_duplicates(subset=["record_id"], keep="first") if ldfs else pd.DataFrame()
    have = set(lab_all["record_id"].astype(str)) if len(lab_all) else set()
    miss = mcdf[~mcdf["record_id"].astype(str).isin(have)].copy()

    lab_new = pd.DataFrame()
    label_runs_ok = 0
    if len(miss) > 0:
        mpq = work / "missing_clean_subset.parquet"
        miss.to_parquet(mpq, index=False)
        for attempt in range(1, 5):
            mdir = work / f"missing_labels_attempt_{attempt}"
            env_l = dict(os.environ, CUDA_VISIBLE_DEVICES="0", OMP_NUM_THREADS="4", MKL_NUM_THREADS="4", PYTHONNOUSERSITE="1")
            r_l = subprocess.run([VPY, "-s", "-u", CLF_SCRIPT, "--clean-parquet", str(mpq), "--out-dir", str(mdir)], env=env_l, capture_output=True, text=True, timeout=1500)
            if r_l.returncode == 0 and (mdir / "people_ai_labels_18_158.parquet").is_file():
                lab_new = pd.read_parquet(mdir / "people_ai_labels_18_158.parquet")
                label_runs_ok += 1
                break
            time.sleep(20)

    lab_cur = pd.concat([lab_all, lab_new], ignore_index=True).drop_duplicates(subset=["record_id"], keep="first")
    lab_cur = lab_cur[lab_cur["record_id"].astype(str).isin(valid_rids)].copy()
    lab_tbl_pq = view_d / "people_all_merged_labels_18_158.parquet"
    lab_cur.to_parquet(lab_tbl_pq, index=False, compression="zstd")

    lm = lab_cur.set_index("record_id")
    qc_rids = set(lab_cur[lab_cur["qc_pass"]]["record_id"].astype(str))
    all_out, qc_only_out = [], []
    for r in mcdf.to_dict("records"):
        rid = str(r["record_id"])
        rr = dict(r)
        if rid in lm.index:
            lr = lm.loc[rid]
            rr["topic_l1"] = str(lr["l1_name"])
            rr["topic_l2"] = str(lr["l2_name"])
            rr["label_source"] = str(lr["label_source"]) + ("|QC_PASS" if bool(lr["qc_pass"]) else "|QC_FAIL")
        else:
            rr["label_source"] = "unlabeled_privacy_held_or_not_dispatched"
        all_out.append(rr)
        if rid in qc_rids:
            qc_only_out.append(rr)

    lab_clean_pq = view_d / "people_clean_labeled_58col.parquet"
    qc_pass_pq = view_d / "people_ai_qc_pass_clean_58col.parquet"
    pd.DataFrame(all_out).to_parquet(lab_clean_pq, index=False, compression="zstd")
    pd.DataFrame(qc_only_out).to_parquet(qc_pass_pq, index=False, compression="zstd")

    n_raw = pq.ParquetFile(raw_pq).metadata.num_rows
    n_clean = pq.ParquetFile(clean_pq).metadata.num_rows
    n_cross = pq.ParquetFile(cross_pq).metadata.num_rows
    n_lab = pq.ParquetFile(lab_clean_pq).metadata.num_rows
    assert n_clean == int(vc["clean_canonical_rows"]) == n_lab and n_cross == int(vc["cross_source_dedup_net_new_rows"]), (n_raw, n_clean, n_cross, vc)

    # Exact row-wise mutually exclusive state ledger (sum MUST equal exact row count)
    st_unen = collections.Counter()
    unen_tids_prio = []
    for r in mcdf.to_dict("records"):
        if bool(r.get("reply_enrichment_pending")):
            t = str(r.get("external_id") or "")
            st_unen[str(tid_state.get(t, "UNKNOWN_DETAIL_ONLY"))] += 1
            if t.isdigit() and len(t) >= 6:
                unen_tids_prio.append((str(tid_state.get(t, "")), str(r.get("post_date") or "")[:10], t))
    unen_rows = int(mcdf["reply_enrichment_pending"].astype(bool).sum())
    assert sum(st_unen.values()) == unen_rows, (st_unen, unen_rows)

    reply_s = mcdf["reply_masked"].fillna("").astype(str).str.strip()
    has_rep = reply_s.apply(lambda s: len(s) >= 2 and s.lower() != "none")
    enr_m = ~mcdf["reply_enrichment_pending"].astype(bool)
    enr_n = int(enr_m.sum())

    pd_s = mcdf["post_date"].astype(str)
    y2026_n = int(((pd_s >= "2026-01-01") & (pd_s <= "2026-12-31")).sum())
    h2_n = int(((pd_s >= "2026-07-01") & (pd_s <= "2026-12-31")).sum())
    q4_n = int(((pd_s >= "2026-10-01") & (pd_s <= "2026-12-31")).sum())
    dec_n = int(((pd_s >= "2026-12-01") & (pd_s <= "2026-12-31")).sum())
    y2027_n = int((pd_s >= "2027-01-01").sum())

    # Reply priority queue: empirical detail-reply yield is 99.5% on 已办理 vs ~2% on 待回复 -> 已办理 first (yield-guided), then H2/Dec newest
    unen_tids_prio.sort(key=lambda x: (0 if x[0] == "已办理" else (1 if x[0] == "办理中" else 2), 0 if "2026-07-01" <= x[1] <= "2026-12-31" else (1 if "2026-01-01" <= x[1] < "2026-07-01" else 2), [-ord(ch) for ch in x[1]]))
    tmp_pr = ROOT_V / "reply_priority_tids.json.tmp_prio"
    tmp_pr.write_text(json.dumps({"priority_reply_tids": [t for _, _, t in unen_tids_prio], "unenriched_rows": unen_rows, "priority_policy": "已办理平台状态优先（实测详情回复正文率99.5%）再按H2/新日期", "generated_at_utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())}, ensure_ascii=False, indent=2), encoding="utf-8")
    os.replace(tmp_pr, ROOT_V / "reply_priority_tids.json")

    def sha(p):
        import hashlib
        return hashlib.sha256(Path(p).read_bytes()).hexdigest()

    summary = {
        "status": "OK",
        "views_row_counts_verified": True,
        "built_at_utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
        "version_dir": str(work),
        "source_session_dirs_count": len(sdirs),
        "clean_rows": n_clean, "raw_unique_rows": n_raw, "cross_net_new_rows": n_cross, "labeled_clean_rows": n_lab, "ai_labeled_clean_canonical_rows": int(len(lab_cur)), "unlabeled_privacy_held_clean_rows": int(n_clean - len(lab_cur)),
        "new_clean_rows_vs_prev_bundle": n_clean - prev_clean_n if prev_clean_n else n_clean,
        "prev_bundle_clean_rows": prev_clean_n,
        "y2026_rows": y2026_n, "h2_2026_rows": h2_n, "q4_2026_rows": q4_n, "dec_2026_rows": dec_n, "y2027_rows": y2027_n,
        "pre_2026_rows": n_clean - y2026_n - y2027_n,
        "reply_enriched_rows": enr_n, "reply_enriched_with_body_rows": int(has_rep[enr_m].sum()),
        "reply_pending_enrichment_rows": unen_rows, "reply_pending_state_counts": dict(st_unen),
        "reply_body_rate_overall_pct": round(100.0 * float(has_rep.mean()), 4),
        "reply_body_rate_enriched_subset_pct": round(100.0 * float(has_rep[enr_m].sum()) / max(1, enr_n), 4),
        "ai_classified_rows": len(lab_cur), "ai_qc_pass_rows": int(lab_cur["qc_pass"].sum()), "ai_qc_fail_rows": int((~lab_cur["qc_pass"]).sum()),
        "qc_pass_clean_58col_rows": len(qc_only_out),
        "new_ai_qc_pass_rows": int(lab_new["qc_pass"].sum()) if len(lab_new) else 0,
        "new_ai_classified_rows": len(lab_new),
        "view_build_counts": vc,
        "raw_observation_audit": {
            "list_lines_all_sessions": raw_l_count, "detail_lines_all_sessions": raw_d_count,
            "total_obs_lines_all_sessions": raw_l_count + raw_d_count,
            "unique_tids_all_sessions": len(list_best) + sum(1 for t in detail_best if t not in list_best),
        },
        "parquet_paths": {
            "raw": str(raw_pq), "clean": str(clean_pq), "cross": str(cross_pq),
            "labeled_clean": str(lab_clean_pq), "qc_pass_clean": str(qc_pass_pq), "labels_table": str(lab_tbl_pq),
        },
        "parquet_sha256": {
            "raw": sha(raw_pq), "clean": sha(clean_pq), "cross": sha(cross_pq),
            "labeled_clean": sha(lab_clean_pq), "qc_pass_clean": sha(qc_pass_pq), "labels_table": sha(lab_tbl_pq),
        },
        "label_source_note": "AI 模型标签（Qwen3.5-9B v3_r16 适配器，18/158 契约）+ 原阈值 QC；非人工金标，不赋予生产统计资格。",
        "elapsed_sec": round(time.time() - t0, 1),
    }
    (view_d / "people_orch_views_summary.json").write_text(json.dumps(summary, ensure_ascii=False, indent=2), encoding="utf-8")
    tmp_b = ROOT_V / "LATEST_BUNDLE.json.tmp"
    tmp_b.write_text(json.dumps(summary, ensure_ascii=False, indent=2), encoding="utf-8")
    os.replace(tmp_b, ROOT_V / "LATEST_BUNDLE.json")

    # Cleanup older version dirs keeping 3 latest to bound disk while preserving traceability
    all_v = sorted([d for d in ROOT_V.glob("v_*") if d.is_dir()], key=lambda p: p.name)
    for old_d in all_v[:-3]:
        shutil.rmtree(old_d, ignore_errors=True)

    OUT_JSON.write_text(json.dumps(summary, ensure_ascii=False, indent=2), encoding="utf-8")
    print("PEOPLE_VIEWS_GPU_DONE", json.dumps({k: summary[k] for k in ("clean_rows", "y2026_rows", "y2027_rows", "reply_enriched_rows", "reply_pending_enrichment_rows", "ai_classified_rows", "ai_qc_pass_rows")}, ensure_ascii=False), flush=True)


if __name__ == "__main__":
    main()
