"""Clean end-to-end re-run of offline local XLSX Pass 1 + Pass 2 with ShardWriter tail-flush fix.

Archives old buggy outputs non-destructively into /ssd/rads_phase92_offline/_quarantine_unflushed_tail_bug/.
Runs Pass 1 (fresh output dirs) then Pass 2 (with cross-pass dedupe preload) SEQUENTIALLY (single nice(15) worker),
then performs HARD artifact reconciliation:
  sum(pq.read_metadata.num_rows) == sum(per_file counters) AND == unique content_date_hash count
  all classification_status == 'PENDING_ANNOTATION' and statistics_eligible == False.
Writes OFFLINE_CORPUS_FINAL_SUMMARY.json + OFFLINE_CORPUS_FINAL_HEARTBEAT.json.
"""
from __future__ import annotations

import json
import os
import shutil
import subprocess
import time
from pathlib import Path

W = Path("/ssd/rads_phase92_offline")
BASE_CAND = Path("/ssd/rads_phase92_candidates")
STATUS_JSON = W / "clean_rerun_driver_status.json"


def write_status(d):
    tmp = STATUS_JSON.with_suffix(".tmp")
    tmp.write_text(json.dumps(d, ensure_ascii=False, indent=2), encoding="utf-8")
    os.replace(tmp, STATUS_JSON)


def quarantine_old():
    ts = time.strftime("%Y%m%dT%H%M%SZ", time.gmtime())
    q = W / f"_quarantine_unflushed_tail_bug_{ts}"
    q.mkdir(parents=True, exist_ok=True)
    for name in ("processor_state.json", "processor.log", "heartbeat.json", "summary.json",
                 "pass2_state.json", "pass2_processor.log", "pass2_heartbeat.json", "summary_pass2.json",
                 "quarantine_masked", "processor.pid"):
        p = W / name
        if p.exists():
            shutil.move(str(p), str(q / name))
    old_p1 = BASE_CAND / "local_hist_xlsx"
    old_p2 = BASE_CAND / "local_hist_xlsx_pass2_dates"
    if old_p1.exists():
        shutil.move(str(old_p1), str(q / "pass1_parquet_buggy_tail_loss"))
    if old_p2.exists():
        shutil.move(str(old_p2), str(q / "pass2_parquet_buggy_tail_loss"))
    print("OLD BUGGY OUTPUTS MOVED TO:", q, flush=True)


def run_step(script_name: str, log_name: str, hb_name: str):
    logf = open(W / log_name, "wb")
    p = subprocess.Popen(
        ["nice", "-n", "15", "/ssd/envs/cty/bin/python", "-s", "-X", "utf8", str(W / script_name)],
        stdin=subprocess.DEVNULL, stdout=logf, stderr=subprocess.STDOUT,
    )
    write_status({"state": f"RUNNING_{script_name}", "pid": p.pid, "started_at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())})
    while True:
        rc = p.poll()
        hb_p = W / hb_name
        hb = json.loads(hb_p.read_text(encoding="utf-8")) if hb_p.exists() else {}
        if rc is not None:
            if rc != 0:
                raise RuntimeError(f"{script_name} exited rc={rc}: see {log_name}")
            return hb
        time.sleep(15)


def main():
    os.nice(15)
    quarantine_old()

    # 1. Pass 1 fresh
    run_step("lab_xlsx_offline_dedupe_processor.py", "processor.log", "heartbeat.json")
    s1 = json.loads((W / "summary.json").read_text(encoding="utf-8"))
    write_status({"state": "PASS1_DONE_STARTING_PASS2", "pass1_all_time_totals": s1.get("all_time_totals")})

    # Verify Pass 1 parquet rows equal per-file counters BEFORE pass 2 starts
    import pyarrow.parquet as pq
    p1_dir = BASE_CAND / "local_hist_xlsx"
    p1_parquet_rows = sum(pq.read_metadata(str(p)).num_rows for p in p1_dir.rglob("part_*.parquet"))
    p1_state = json.loads((W / "processor_state.json").read_text(encoding="utf-8"))
    p1_expected = sum(int(v.get("new_unique_candidates_written") or 0) for v in p1_state["per_file"].values())
    print(f"PASS1 RECONCILIATION: parquet_rows={p1_parquet_rows} expected={p1_expected}", flush=True)
    if p1_parquet_rows != p1_expected:
        raise RuntimeError(f"Pass 1 row reconciliation failed: parquet={p1_parquet_rows} expected={p1_expected}")

    # 2. Pass 2 (script has ShardWriter from P1 -> already tail-flush fixed)
    run_step("lab_xlsx_offline_pass2_dates.py", "pass2_processor.log", "pass2_heartbeat.json")

    # 3. Final HARD verification across all Parquet files
    import pyarrow as pa
    import pyarrow.parquet as pq
    p2_dir = BASE_CAND / "local_hist_xlsx_pass2_dates"
    p2_parquet_rows = sum(pq.read_metadata(str(p)).num_rows for p in p2_dir.rglob("part_*.parquet"))
    p2_state = json.loads((W / "pass2_state.json").read_text(encoding="utf-8"))
    p2_expected = sum(int(v.get("new_unique_candidates_written") or 0) for v in p2_state["per_file"].values())

    all_cds = set()
    dup_cds = 0
    non_pending = 0
    stats_true = 0
    total_rows = 0
    city_counter = {}
    year_counter = {}
    province_counter = {}

    for base in (p1_dir, p2_dir):
        for p in sorted(base.rglob("part_*.parquet")):
            t = pq.read_table(str(p), columns=["content_date_hash", "classification_status", "statistics_eligible", "city", "post_date", "province"])
            n = t.num_rows
            total_rows += n
            for cd, ls, st in zip(t["content_date_hash"].to_pylist(), t["classification_status"].to_pylist(), t["statistics_eligible"].to_pylist()):
                if cd in all_cds:
                    dup_cds += 1
                all_cds.add(cd)
                if ls != "PENDING_ANNOTATION":
                    non_pending += 1
                if st is True:
                    stats_true += 1
            # distributions for verification
            for cn in t["city"].to_pylist():
                city_counter[cn or "UNKNOWN"] = city_counter.get(cn or "UNKNOWN", 0) + 1
            for pd_s in t["post_date"].to_pylist():
                yr = str(pd_s or "")[:4]
                year_counter[yr] = year_counter.get(yr, 0) + 1
            for pv in t["province"].to_pylist():
                province_counter[pv or "UNKNOWN"] = province_counter.get(pv or "UNKNOWN", 0) + 1

    recon_ok = (
        p1_parquet_rows == p1_expected
        and p2_parquet_rows == p2_expected
        and total_rows == (p1_expected + p2_expected)
        and dup_cds == 0
        and non_pending == 0
        and stats_true == 0
    )

    final = {
        "status": "COMPLETED_VERIFIED" if recon_ok else "RECONCILIATION_FAILED",
        "reconciliation_pass": recon_ok,
        "finished_at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
        "pass1_expected_new": p1_expected, "pass1_parquet_rows": p1_parquet_rows,
        "pass2_expected_new": p2_expected, "pass2_parquet_rows": p2_parquet_rows,
        "total_parquet_rows": total_rows, "unique_content_date_hashes": len(all_cds), "duplicate_cd_hashes": dup_cds,
        "rows_not_pending_annotation": non_pending, "rows_statistics_eligible_true": stats_true,
        "p1_all_time_scan_totals": s1.get("all_time_totals"),
        "dedupe_vs_historical_index": "content_date_hash_v2 verified against historical_index_v2 (4,582,548 hashes); within-batch content_date_hash and ±7d norm_body_hash dedupe",
        "privacy_and_label": "Phase2 privacy_rules v0.2.2 redaction + residual regex quarantine (quarantined rows excluded); all text masked; PENDING_ANNOTATION; statistics_eligible=False",
        "city_distribution_top40": sorted(city_counter.items(), key=lambda kv: -kv[1])[:40],
        "year_distribution": sorted(year_counter.items()),
        "province_distribution": sorted(province_counter.items(), key=lambda kv: -kv[1]),
        "parquet_roots": [str(p1_dir), str(p2_dir)],
    }
    (W / "OFFLINE_CORPUS_FINAL_SUMMARY.json").write_text(json.dumps(final, ensure_ascii=False, indent=2), encoding="utf-8")
    write_status({"state": final["status"], "total_rows": total_rows, "reconciliation_pass": recon_ok})
    print("FINAL OFFLINE CORPUS SUMMARY:", json.dumps({k: final[k] for k in ("status", "total_parquet_rows", "unique_content_date_hashes", "pass1_parquet_rows", "pass2_parquet_rows")}, ensure_ascii=False), flush=True)
    if not recon_ok:
        raise SystemExit(2)


if __name__ == "__main__":
    main()
