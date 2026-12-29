#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""Strict 72h (and parameterized 24h) maturity window verifier — separates window maturity from metric acceptance.

observation_window_matured requires:
- exact anchor_utc and matures_at_utc matching expected boundaries and exact duration_hours;
- audit_utc present and >= matures_at_utc (never an audit generated before window closed) and not in the future;
- now >= matures_at_utc; matured is True and metric_status exact (generic 'pass' field is NEVER used);
- label era/concurrency label matches; live concurrency policy verified (16 worker processes, 16 with P10_SHARD_COUNT=16,
  >=16 fresh heartbeat files, doc supervisor_running_services_count >=23);
- http_audit_window accounting present; non-overlapping ledger from ledger_snapshots.ts_epoch covering start and end within
  1800s, strictly ordered steps, exact telescoping net stock closure, and file sha256 integrity.

metrics_acceptance_pass requires (evaluated independently and also recorded):
- online_clean_nonhist_now_by_post_date non-negative integers with total>=y2026>=h2>=q4>=dec;
- window_first_saved_cohort conservation (gross == total_first_saved == sum(retention buckets));
- each non-overlapping ledger step net_y2026_delta equals y2026_total difference.

Pure stdlib so it runs on AutoDL, Windows PulseWeave, and isolated unit tests with injected observations.
"""
from __future__ import annotations

import argparse
import calendar
import glob
import json
import os
import sqlite3
import subprocess
import time
from pathlib import Path

DEFAULT_MATURITY_PATH = "/ssd/rads_phase91/online_crawl/p10_maturity_windows/P10_72H_NEW_CONC_MATURITY.json"
DEFAULT_LEDGER_DB = "/ssd/rads_phase91/online_crawl/phase10_ledger.sqlite"
RETENTION_PREFIXES = ("still_clean_nonhist__", "now_hist_dup__", "now_dedup_nonrep__", "now_quality_quarantine__", "now_other_nonclean__")


def parse_iso_ep(s):
    try:
        txt = str(s).strip()
        if txt.endswith("Z"):
            txt = txt[:-1] + "+00:00"
        import datetime
        dt = datetime.datetime.fromisoformat(txt)
        if dt.tzinfo is None:
            return calendar.timegm(dt.timetuple()) + dt.microsecond / 1e6
        return dt.timestamp()
    except Exception:
        return None


def fmt_utc(ep):
    return time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(ep)) if ep is not None else None


def collect_concurrency_obs(now_epoch=None):
    now = float(now_epoch or time.time())
    procs = []
    for cmd_p in glob.glob("/proc/[0-9]*/cmdline"):
        try:
            pid = int(cmd_p.split("/")[2])
            b = Path(cmd_p).read_bytes()
            argv = [a for a in b.split(b"\x00") if a]
            if any(a.endswith(b"official_global_collector_lab.py") for a in argv):
                env = Path(f"/proc/{pid}/environ").read_bytes().split(b"\x00")
                has_shard16 = b"P10_SHARD_COUNT=16" in env
                stat_txt = Path(f"/proc/{pid}/stat").read_text()
                fields = stat_txt[stat_txt.rfind(")") + 2:].split()
                start_ticks = int(fields[19])
                hz = os.sysconf(os.sysconf_names["SC_CLK_TCK"])
                up_s = float(Path("/proc/uptime").read_text().split()[0])
                start_ep = now - up_s + start_ticks / hz
                procs.append({"pid": pid, "p10_shard_count_16": has_shard16, "start_epoch": start_ep})
        except Exception:
            continue
    hb = [p for p in glob.glob("/ssd/rads_phase91/online_crawl/HEARTBEAT.*.json") if now - os.path.getmtime(p) < 120.0]
    sup_cnt = 0
    try:
        r = subprocess.run(["/root/miniconda3/bin/supervisorctl", "-c", "/root/autodl-tmp/p93_persistent/supervisor/supervisord.conf", "status"],
                           capture_output=True, text=True, timeout=20)
        sup_cnt = sum(1 for ln in r.stdout.splitlines() if "RUNNING" in ln)
    except Exception:
        sup_cnt = 0
    max_start = max((p["start_epoch"] for p in procs), default=None)
    return {
        "live_worker_processes": len(procs),
        "p10_shard_count_16_processes": sum(1 for p in procs if p["p10_shard_count_16"]),
        "fresh_heartbeat_files_lt120s": len(hb),
        "live_supervisor_running_services": sup_cnt,
        "max_current_worker_start_epoch": max_start,
        "max_current_worker_start_utc": fmt_utc(max_start),
    }


def collect_nonoverlap_ledger_obs(ledger_db, anchor_ep, end_ep):
    p = Path(ledger_db)
    if not p.is_file():
        return {"error": f"ledger_db_missing:{ledger_db}"}
    con = sqlite3.connect(f"file:{ledger_db}?mode=ro", uri=True, timeout=30)
    con.execute("PRAGMA query_only=ON")
    base_row = con.execute("SELECT ts_epoch, ts_iso, y2026_total, net_y2026_delta FROM ledger_snapshots WHERE ts_epoch<=? ORDER BY ts_epoch DESC LIMIT 1", (anchor_ep,)).fetchone()
    rows = con.execute("SELECT ts_epoch, ts_iso, y2026_total, net_y2026_delta FROM ledger_snapshots WHERE ts_epoch>? AND ts_epoch<=? ORDER BY ts_epoch ASC", (anchor_ep, end_ep)).fetchall()
    con.close()
    if not base_row or not rows:
        return {"error": "ledger_base_or_window_rows_missing", "base_row_present": bool(base_row), "window_rows": len(rows)}

    chain = [base_row] + rows
    step_deltas, net_col_vals, prev_ts = [], [], None
    non_overlapping = True
    net_col_consistent = True
    for r in chain:
        ts, _, ytot, ndelta = float(r[0]), r[1], int(r[2]), r[3]
        if prev_ts is not None:
            dt = ts - prev_ts
            if dt <= 0:
                non_overlapping = False
            else:
                step_deltas.append(int(ytot) - int(prev_y))
                if ndelta is not None:
                    net_col_vals.append(int(ndelta))
                    if int(ndelta) != int(ytot) - int(prev_y):
                        net_col_consistent = False
        prev_ts, prev_y = ts, ytot

    base_ts = float(base_row[0])
    end_ts = float(rows[-1][0])
    sum_step = sum(step_deltas)
    endpoint_net = int(rows[-1][2]) - int(base_row[2])
    return {
        "base_snapshot_utc": base_row[1], "end_snapshot_utc": rows[-1][1],
        "base_offset_from_anchor_s": round(base_ts - anchor_ep, 1),
        "end_gap_from_window_end_s": round(end_ep - end_ts, 1),
        "covered_span_hours": round((end_ts - base_ts) / 3600.0, 3),
        "step_count": len(step_deltas),
        "non_overlapping": bool(non_overlapping),
        "sum_step_net_y2026_delta": sum_step,
        "endpoint_net_y2026_delta": endpoint_net,
        "telescoping_equal": (sum_step == endpoint_net),
        "steps_internal_net_delta_consistent": bool(net_col_consistent and len(net_col_vals) == len(step_deltas)),
    }


def evaluate_strict(doc, *, expected_anchor="2026-12-26T08:36:00Z", expected_end="2026-12-29T08:36:00Z",
                    expected_label="NEW_16WORKER_CONCURRENCY_72H", duration_hours=72,
                    concurrency_obs=None, ledger_obs=None, file_sha=None, file_size=None, now_epoch=None):
    now = float(now_epoch if now_epoch is not None else time.time())
    conc = concurrency_obs or {}
    led = ledger_obs or {}
    w_err, m_err = [], []

    exp_a_ep = parse_iso_ep(expected_anchor)
    exp_e_ep = parse_iso_ep(expected_end)
    if not isinstance(doc, dict) or not doc:
        return {
            "observation_window_matured": False, "metrics_acceptance_pass": False, "overall_verification_pass": False,
            "window_integrity_errors": ["document_missing_or_not_dict"], "metric_acceptance_errors": ["document_missing_or_not_dict"],
            "window_details": {}, "concurrency_details": conc, "ledger_details": led, "file_sha256": file_sha, "file_size_bytes": file_size,
        }

    a_ep = parse_iso_ep(doc.get("anchor_utc"))
    e_ep = parse_iso_ep(doc.get("matures_at_utc"))
    au_ep = parse_iso_ep(doc.get("audit_utc"))
    if a_ep is None or exp_a_ep is None or abs(a_ep - exp_a_ep) > 1.0:
        w_err.append("anchor_utc_missing_or_mismatch")
    if e_ep is None or exp_e_ep is None or abs(e_ep - exp_e_ep) > 1.0:
        w_err.append("matures_at_utc_missing_or_mismatch")
    if a_ep is not None and e_ep is not None and abs((e_ep - a_ep) - duration_hours * 3600.0) > 1.0:
        w_err.append("window_duration_not_exact_configured_hours")
    if e_ep is not None and now < e_ep:
        w_err.append("current_time_before_window_end")
    if au_ep is None or e_ep is None or au_ep < e_ep:
        w_err.append("audit_utc_missing_or_generated_before_window_end")
    elif au_ep > now + 300.0:
        w_err.append("audit_utc_in_future")
    if doc.get("label") != expected_label:
        w_err.append("label_era_or_concurrency_mismatch")
    if doc.get("matured") is not True or doc.get("metric_status") != "MATURED_FULL_%dH_NEW_CONCURRENCY_WINDOW" % int(duration_hours):
        w_err.append("matured_flag_or_metric_status_not_mature")

    # Actual concurrency policy verification (live proc/env + heartbeats + doc audit fields)
    if not (int(conc.get("live_worker_processes") or 0) == 16 and int(conc.get("p10_shard_count_16_processes") or 0) == 16):
        w_err.append("live_concurrency_policy_not_verified_16_workers_shard16")
    if int(conc.get("fresh_heartbeat_files_lt120s") or 0) < 16 or int(doc.get("fresh_collector_heartbeats_lt120s") or 0) < 16:
        w_err.append("fresh_collector_heartbeats_lt120s_below_16")
    if int(doc.get("supervisor_running_services_count") or 0) < 23:
        w_err.append("supervisor_running_services_count_below_23_in_doc")

    if not isinstance(doc.get("http_audit_window"), dict) or not isinstance((doc.get("http_audit_window") or {}).get("total_requests"), int):
        w_err.append("http_audit_window_missing_or_invalid")

    # Non-overlapping raw ledger integrity and coverage
    if led.get("error"):
        w_err.append("ledger_query_error")
    else:
        b_off = led.get("base_offset_from_anchor_s")
        e_gap = led.get("end_gap_from_window_end_s")
        if b_off is None or e_gap is None or not (-1800.0 <= float(b_off) <= 0.0) or not (0.0 <= float(e_gap) <= 1800.0):
            w_err.append("nonoverlap_ledger_does_not_cover_start_or_end_within_30min")
        if led.get("non_overlapping") is not True or int(led.get("step_count") or 0) < max(10, int(duration_hours)):
            w_err.append("ledger_steps_missing_or_overlapping")
        if led.get("telescoping_equal") is not True:
            w_err.append("ledger_nonoverlap_net_delta_closure_mismatch")

    if not file_sha or len(str(file_sha)) != 64:
        w_err.append("file_sha256_missing_or_invalid")

    # Metric acceptance (independent from window maturity)
    oc = doc.get("online_clean_nonhist_now_by_post_date")
    if not isinstance(oc, dict) or any(not isinstance(oc.get(k), int) or oc[k] < 0 for k in ("total", "y2026", "h2", "q4", "dec")):
        m_err.append("online_clean_counts_missing_or_invalid")
    elif not (oc["total"] >= oc["y2026"] >= oc["h2"] >= oc["q4"] >= oc["dec"]):
        m_err.append("online_clean_counts_monotonic_violation")

    wc = doc.get("window_first_saved_cohort_by_post_date")
    wtot = doc.get("window_first_saved_total_all_post_dates")
    if not isinstance(wc, dict) or not isinstance(wtot, int):
        m_err.append("window_first_saved_cohort_missing")
    else:
        gross = sum(int(v or 0) for k, v in wc.items() if k.startswith("gross_first_saved__"))
        ret = sum(int(v or 0) for k, v in wc.items() if k.startswith(RETENTION_PREFIXES))
        if not (gross == wtot == ret):
            m_err.append("window_first_saved_cohort_conservation_mismatch")
    if not led.get("error") and led.get("steps_internal_net_delta_consistent") is not True:
        m_err.append("ledger_step_net_y2026_delta_internal_inconsistency")

    obs_matured = len(w_err) == 0
    metrics_pass = len(m_err) == 0
    win_details = {
        "expected_anchor_utc": expected_anchor, "expected_end_utc": expected_end,
        "observed_anchor_utc": doc.get("anchor_utc"), "observed_matures_at_utc": doc.get("matures_at_utc"),
        "window_duration_hours_exact": round((e_ep - a_ep) / 3600.0, 6) if (a_ep is not None and e_ep is not None) else None,
        "audit_generated_at_utc": doc.get("audit_utc"), "verified_at_utc": fmt_utc(now),
        "label": doc.get("label"), "matured_flag_in_doc": doc.get("matured"), "metric_status_in_doc": doc.get("metric_status"),
    }
    return {
        "observation_window_matured": obs_matured,
        "window_matured": obs_matured,
        "metrics_acceptance_pass": metrics_pass,
        "overall_verification_pass": obs_matured and metrics_pass,
        "window_integrity_errors": w_err,
        "metric_acceptance_errors": m_err,
        "window_details": win_details,
        "concurrency_details": conc,
        "ledger_details": led,
        "file_sha256": file_sha,
        "file_size_bytes": file_size,
    }


def run_strict_verification(maturity_path=DEFAULT_MATURITY_PATH, out_json=None, **kw):
    mp = Path(maturity_path)
    if not mp.is_file():
        res = {
            "observation_window_matured": False, "window_matured": False, "metrics_acceptance_pass": False,
            "overall_verification_pass": False, "window_integrity_errors": ["maturity_file_not_found_yet"],
            "metric_acceptance_errors": [], "checked_path": str(mp),
            "checked_at_utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
        }
    else:
        raw = mp.read_bytes()
        sha = __import__("hashlib").sha256(raw).hexdigest()
        try:
            doc = json.loads(raw.decode("utf-8"))
        except Exception as e:
            doc = None
            parse_err = str(e)[:200]
        else:
            parse_err = None
        now_ep = float(kw.get("now_epoch") or time.time())
        conc = kw.get("concurrency_obs")
        if conc is None:
            conc = collect_concurrency_obs(now_ep) if kw.get("check_live_concurrency", True) else {}
        led = kw.get("ledger_obs")
        anchor = kw.get("expected_anchor", "2026-12-26T08:36:00Z")
        end = kw.get("expected_end", "2026-12-29T08:36:00Z")
        if led is None:
            a_ep, e_ep = parse_iso_ep(anchor), parse_iso_ep(end)
            led = collect_nonoverlap_ledger_obs(kw.get("ledger_db", DEFAULT_LEDGER_DB), a_ep, e_ep) if (a_ep and e_ep) else {}
        res = evaluate_strict(
            doc, expected_anchor=anchor, expected_end=end,
            expected_label=kw.get("expected_label", "NEW_16WORKER_CONCURRENCY_72H"),
            duration_hours=kw.get("duration_hours", 72), concurrency_obs=conc, ledger_obs=led,
            file_sha=sha, file_size=len(raw), now_epoch=now_ep,
        )
        if parse_err:
            res["json_parse_error"] = parse_err
        res["checked_path"] = str(mp)
        res["checked_at_utc"] = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
    if out_json:
        outp = Path(out_json)
        outp.parent.mkdir(parents=True, exist_ok=True)
        tmp = outp.with_suffix(outp.suffix + ".tmp")
        tmp.write_text(json.dumps(res, ensure_ascii=False, indent=2), encoding="utf-8")
        os.replace(str(tmp), str(outp))
    return res


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--maturity-path", default=DEFAULT_MATURITY_PATH)
    ap.add_argument("--out-json", required=True)
    ap.add_argument("--expected-anchor", default="2026-12-26T08:36:00Z")
    ap.add_argument("--expected-end", default="2026-12-29T08:36:00Z")
    ap.add_argument("--expected-label", default="NEW_16WORKER_CONCURRENCY_72H")
    ap.add_argument("--duration-hours", type=int, default=72)
    args = ap.parse_args()
    res = run_strict_verification(
        args.maturity_path, args.out_json, expected_anchor=args.expected_anchor, expected_end=args.expected_end,
        expected_label=args.expected_label, duration_hours=args.duration_hours,
    )
    print("72H_STRICT_VERIFY_RESULT " + json.dumps(res, ensure_ascii=False))
    return 0 if res["overall_verification_pass"] else 2


if __name__ == "__main__":
    raise SystemExit(main())
