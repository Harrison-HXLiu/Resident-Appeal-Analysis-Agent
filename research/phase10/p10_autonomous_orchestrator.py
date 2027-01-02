#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""Phase 10 Autonomous Orchestrator (managed by existing AutoDL supervisord).

- Single instance via fcntl.flock; persistent SQLite WAL task queue with deterministic task_id.
- Per-claim unique claim_token: leases, heartbeats and completion receipts must match current RUNNING claim_token;
  stale/late executors are rejected and cannot overwrite a re-claimed task. Repeated identical receipt is idempotent.
- Separate states for formal delivery: build+QA -> WAITING_APPROVAL; promotion only via approval task using unified module;
  approval arrival triggers immediate event task (in addition to 12-30 14:00/18:00 Beijing slots).
- Yield feedback & automatic throttling for consecutive zero-yield task types; 72h strict window & metric verification.
"""
from __future__ import annotations

import argparse
import datetime
import fcntl
import hashlib
import json
import os
import re
import signal
import sqlite3
import subprocess
import sys
import time
import uuid
from pathlib import Path

WORK_DIR = Path("/root/autodl-tmp/p10_offline_work")
DEFAULT_STATE_DIR = WORK_DIR / "p10_orchestrator" / "state"
VENV_PY = "/root/autodl-tmp/rads/venv/bin/python"
SCTL = "/root/miniconda3/bin/supervisorctl"
SUP_CONF = "/root/autodl-tmp/p93_persistent/supervisor/supervisord.conf"
DB_CRAWL = "/ssd/rads_phase91/online_crawl/crawl_state.sqlite"
STOP_FILE_NAME = "STOP_ORCHESTRATOR"
MAINTENANCE_START_EPOCH = datetime.datetime(2027, 1, 4, 10, 22, 56, tzinfo=datetime.timezone.utc).timestamp()  # original 72h window end 2027-01-04 18:22:56 BJ
MAX_CONCURRENT_AUTODL_TASKS = 3

OFF289_PARQ = "/root/autodl-tmp/rads/outputs/phase83/taxonomy_update/full_build_attr_v2/package/statistics/city.parquet"
SELF_SCRIPT = str(Path(__file__).resolve())

AUTODL_WHITELIST = {
    "POOL_GATE_ATTRIBUTION": {
        "execution_target": "AUTODL", "script": str(WORK_DIR / "p10_orch_pool_gate_attribution.py"), "timeout_s": 600, "max_attempts": 3,
        "build_args": lambda p: ["--out-json", "{out_json}"],
        "accept": lambda r: isinstance(r.get("sequential_gate_stages"), list) and len(r["sequential_gate_stages"]) == 12
        and r.get("gate_thresholds_modified") is False and abs(int(r.get("live_arrival_drift_rows_ok_real_minus_recomputed_pre_wave") or 0)) <= 100,
    },
    "INCREMENTAL_PRIVACY_RECOVERY": {
        "execution_target": "AUTODL", "script": str(WORK_DIR / "p10_orch_incremental_privacy_recovery.py"), "timeout_s": 900, "max_attempts": 3,
        "build_args": lambda p: ["--max-texts", str(max(1, min(int(p.get("max_texts", 1500)), 3000))), "--out-json", "{out_json}"],
        "accept": lambda r: r.get("scanner_backend") == "phase2_privacy.scan_text+regex"
        and int(r.get("overrides_total_after") or 0) >= int(r.get("overrides_total_before") or 0)
        and r.get("never_modified_msg_records_or_official_holds") is True and r.get("override_parquet_sha256"),
    },
    "NATIVE_UNFETCHED_PAGE_ENQUEUE": {
        "execution_target": "AUTODL", "script": str(WORK_DIR / "p10_orch_native_source_chain.py"), "timeout_s": 600, "max_attempts": 3,
        "build_args": lambda p: _nat_build_args(p),
        "accept": lambda r: r.get("native_fetch_by_16_workers_only") is True and r.get("rate_limits_or_robots_modified") is False
        and int(r.get("tasks_inserted", -1)) >= 0 and len(r.get("inserted_queue_urls") or []) == int(r.get("tasks_inserted") or 0),
    },
    "OFFLINE_CACHE_DETAIL_RECOVERY": {
        "execution_target": "AUTODL", "script": str(WORK_DIR / "p10_traf_offline_detail_rescue.py"), "timeout_s": 900, "max_attempts": 3,
        "python_bin": "/root/autodl-tmp/p10_iso_venv/bin/python",
        "fixed_result_file": str(WORK_DIR / "p10_traf_offline_detail_rescue_result.json"),
        "build_args": lambda p: [],
        "accept": lambda r: r.get("network_calls") == 0 and isinstance(r.get("native_ingest_stats"), dict) and r.get("delta") is not None,
    },
    "OFFLINE_CACHE_LIST_INLINE_RECOVERY": {
        "execution_target": "AUTODL", "script": str(WORK_DIR / "p10_cached_list_inline_ingest.py"), "timeout_s": 900, "max_attempts": 3,
        "fixed_result_file": str(WORK_DIR / "p10_cached_list_inline_ingest_result.json"),
        "build_args": lambda p: [],
        "accept": lambda r: r.get("network_calls") == 0 and isinstance(r.get("native_ingest_stats"), dict) and r.get("delta") is not None,
    },
    "SOURCE_CANDIDATE_OFFLINE_REGISTER": {
        "execution_target": "AUTODL", "script": str(WORK_DIR / "p10_orch_fresh_source_register.py"), "timeout_s": 900, "max_attempts": 3,
        "build_args": lambda p: ["--max-registrations", str(max(1, min(int(p.get("max_registrations", 20)), 50))), "--out-json", "{out_json}"],
        "accept": lambda r: r.get("network_calls_by_this_script") == 0 and isinstance(r.get("native_registration_outcomes"), dict)
        and r.get("new_queued_registrations_this_run") is not None,
    },
    "NEW_OFFICIAL_SOURCE_DISCOVERY": {
        "execution_target": "AUTODL", "script": str(WORK_DIR / "p10_orch_new_source_discovery.py"), "timeout_s": 900, "max_attempts": 3,
        "build_args": lambda p: ["--max-registrations", str(max(1, min(int(p.get("max_registrations", 15)), 30))), "--out-json", "{out_json}"],
        "accept": lambda r: r.get("network_calls_by_this_script") == 0 and isinstance(r.get("native_registration_outcomes"), dict)
        and r.get("new_queued_registrations_this_run") is not None and r.get("catalog_path"),
    },
    "ACADEMIC_OPEN_SOURCE_DISCOVERY": {
        "execution_target": "AUTODL", "script": str(WORK_DIR / "p10_orch_academic_discovery.py"), "timeout_s": 600, "max_attempts": 2,
        "build_args": lambda p: ["--out-json", "{out_json}"],
        "accept": lambda r: r.get("statistics_eligible_for_official_stats") is False and isinstance(r.get("discovered_candidates"), list)
        and r.get("proxy_env_cleaned_after_subprocess") is True,
    },
    "ZERO_CITY_PRECISE_XPATH_REGISTER": {
        "execution_target": "AUTODL", "script": str(WORK_DIR / "p10_orch_zero_city_precise_xpath.py"), "timeout_s": 900, "max_attempts": 3,
        "build_args": lambda p: ["--max-registrations", str(max(1, min(int(p.get("max_registrations", 20)), 40))), "--out-json", "{out_json}"],
        "accept": lambda r: r.get("network_calls_by_this_script") == 0 and isinstance(r.get("native_registration_outcomes"), dict)
        and r.get("new_queued_registrations_this_run") is not None,
    },
    "REJECTED_SOURCE_ADAPTER_REPAIR": {
        "execution_target": "AUTODL", "script": str(WORK_DIR / "p10_orch_rejected_source_adapter_repair.py"), "timeout_s": 1200, "max_attempts": 3,
        "build_args": lambda p: ["--max-registrations", str(max(1, min(int(p.get("max_registrations", 24)), 40))), "--out-json", "{out_json}"],
        "accept": lambda r: r.get("network_calls_by_this_script") == 0 and isinstance(r.get("native_registration_outcomes"), dict)
        and r.get("new_queued_registrations_this_run") is not None and r.get("blocked_refused_hosts_touched") is False,
    },
    "MILESTONE_72H_REMOTE_MATURE_VERIFY": {
        "execution_target": "AUTODL", "script": SELF_SCRIPT, "timeout_s": 180, "max_attempts": 48,
        "build_args": lambda p: ["--builtin-worker", "verify_72h_remote", "--out-json", "{out_json}"],
        "accept": lambda r: r.get("observation_window_matured") is True and r.get("metrics_acceptance_pass") is True,
    },
    "PEOPLE_WEB_BROWSER_CYCLE": {
        "execution_target": "AUTODL", "python_bin": "/root/autodl-tmp/rads_people_browser_venv/bin/python",
        "script": str(WORK_DIR / "p10_orch_people_web_cycle.py"), "timeout_s": 2400, "max_attempts": 2,
        "build_args": lambda p: ["--duration-sec", str(max(600, min(int(p.get("duration_sec", 1200)), 1500))), "--out-json", "{out_json}"],
        "accept": lambda r: r.get("network_rules_respected") is True and isinstance(r.get("new_unique_tids_added"), int)
        and isinstance(r.get("reply_enriched_browser_rows"), int) and int(r.get("new_unique_tids_added") or 0) >= 0,
    },
    "PEOPLE_VIEWS_AND_GPU_CLASSIFY": {
        "execution_target": "AUTODL", "script": str(WORK_DIR / "p10_orch_people_views_gpu.py"), "timeout_s": 2400, "max_attempts": 3,
        "build_args": lambda p: ["--out-json", "{out_json}"],
        "accept": lambda r: r.get("status") in ("OK", "SKIPPED_SINGLETON_LOCK_HELD") and r.get("views_row_counts_verified") is True
        and isinstance(r.get("clean_rows"), int) and int(r.get("clean_rows") or 0) >= 0,
    },
    "SANYA_DETAIL_AND_INGEST_CYCLE": {
        "execution_target": "AUTODL", "script": str(WORK_DIR / "p10_orch_sanya_detail_cycle.py"), "timeout_s": 900, "max_attempts": 2,
        "build_args": lambda p: ["--max-details", str(max(5, min(int(p.get("max_details", 25)), 40))),
                                 "--daily-ingest-cap", str(max(100, int(p.get("daily_ingest_cap", 600)))), "--out-json", "{out_json}"],
        "accept": lambda r: r.get("network_rules_respected") is True and isinstance(r.get("new_details_fetched"), int)
        and isinstance(r.get("native_ingested_new_clean_rows"), int),
    },
    "SUBSTANTIVE_SUMMARY_SNAPSHOT": {
        "execution_target": "AUTODL", "script": str(WORK_DIR / "p10_orch_substantive_ledger.py"), "timeout_s": 600, "max_attempts": 2,
        "build_args": lambda p: ["--mode", str(p.get("mode", "6h") if p.get("mode", "6h") in ("6h", "24h", "48h", "72h") else "6h"), "--out-json", "{out_json}"],
        "accept": lambda r: r.get("status") == "OK" and isinstance(r.get("metrics_now"), dict) and "local_online_2026_clean_in289" in r["metrics_now"],
    },
}

LOCAL_TASK_SPECS = {
    "TENCENT_PUBLISH_CLOSURE_VERIFY": {"execution_target": "LOCAL_WINDOWS", "timeout_s": 900, "max_attempts": 5},
    "MILESTONE_72H_LOCAL_PULL_AND_SHA256": {"execution_target": "LOCAL_WINDOWS", "timeout_s": 900, "max_attempts": 12},
    "MILESTONE_1230_FORMAL_REPORT_BUILD": {"execution_target": "LOCAL_WINDOWS", "timeout_s": 10800, "max_attempts": 2},
    "MILESTONE_1230_APPROVAL_PROMOTE_CHECK": {"execution_target": "LOCAL_WINDOWS", "timeout_s": 3600, "max_attempts": 2},
    "MILESTONE_1231_READONLY_ACCEPTANCE": {"execution_target": "LOCAL_WINDOWS", "timeout_s": 1800, "max_attempts": 3},
}

SELFTEST_SPECS = {
    "SELFTEST_FAIL": {"execution_target": "AUTODL", "timeout_s": 20, "max_attempts": 2},
    "SELFTEST_WRITE_ARTIFACT": {"execution_target": "AUTODL", "timeout_s": 20, "max_attempts": 2},
    "SELFTEST_SLOW": {"execution_target": "AUTODL", "timeout_s": 120, "max_attempts": 5},
}

OPERATOR_STOP_FLAGS = {
    "p93-official-collector": "/ssd/rads_phase91/online_crawl/STOP",
    "p93-msg-snapshot-exporter": "/ssd/rads_phase91/online_crawl/msg_snapshots/STOP_EXPORTER",
    "p93-reply-refresh-scheduler": "/ssd/rads_phase91/online_crawl/STOP_REPLY_REFRESH_SCHEDULER",
    "p93-run-status-reporter": "/ssd/rads_phase91/online_crawl/STOP_RUN_STATUS_REPORTER",
    "p93-authorized-drop-worker": "/ssd/rads_phase90/drop_service/STOP_DROP_WORKER",
    "p93-backup-service": "/ssd/rads_phase91/online_crawl/STOP_BACKUP_SERVICE",
}
HEALTH_WATCH_PROGRAMS = (
    ["p93-official-collector"] + [f"p10-cw-w{i:02d}" for i in range(1, 16)]
    + ["p93-reply-refresh-scheduler", "p10-continuous-wave-engine", "p10-daily-postdate-stats", "p93-msg-snapshot-exporter"]
)


def utc_now_s():
    return time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())


def iso_utc_minus_s(seconds_ago):
    return time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(time.time() - seconds_ago))


def epoch_of_utc(iso_s):
    return datetime.datetime.fromisoformat(iso_s.replace("Z", "+00:00")).timestamp()


def atomic_write_json(p: Path, obj):
    p.parent.mkdir(parents=True, exist_ok=True)
    tmp = p.with_suffix(p.suffix + f".tmp{os.getpid()}")
    tmp.write_text(json.dumps(obj, ensure_ascii=False, indent=2, default=str), encoding="utf-8")
    os.replace(tmp, p)


def open_db(state_dir: Path) -> sqlite3.Connection:
    state_dir.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(str(state_dir / "orchestrator.db"), timeout=60)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA journal_mode=WAL")
    conn.execute("PRAGMA busy_timeout=60000")
    conn.execute("PRAGMA synchronous=NORMAL")
    return conn


def init_db(conn):
    conn.executescript(
        """
        CREATE TABLE IF NOT EXISTS tasks (
            task_id TEXT PRIMARY KEY, task_type TEXT NOT NULL, execution_target TEXT NOT NULL,
            priority INTEGER NOT NULL, state TEXT NOT NULL, input_version TEXT NOT NULL, payload_json TEXT NOT NULL,
            attempts INTEGER NOT NULL DEFAULT 0, max_attempts INTEGER NOT NULL DEFAULT 3, timeout_s INTEGER NOT NULL,
            created_at REAL NOT NULL, updated_at REAL NOT NULL, next_run_at REAL NOT NULL,
            last_started_at REAL, last_finished_at REAL, lease_until_epoch REAL, run_pid INTEGER,
            last_error TEXT, output_path TEXT, result_summary_json TEXT, acceptance_ok INTEGER NOT NULL DEFAULT 0
        );
        CREATE INDEX IF NOT EXISTS idx_tasks_sched ON tasks(execution_target, state, next_run_at, priority);
        CREATE TABLE IF NOT EXISTS events (
            event_id INTEGER PRIMARY KEY AUTOINCREMENT, ts REAL NOT NULL, ts_utc TEXT NOT NULL,
            event TEXT NOT NULL, task_id TEXT, detail_json TEXT
        );
        CREATE TABLE IF NOT EXISTS metric_samples (
            id INTEGER PRIMARY KEY AUTOINCREMENT, ts REAL NOT NULL, ts_utc TEXT NOT NULL,
            clean_2026 INTEGER, h2 INTEGER, q4 INTEGER, dec INTEGER, cities_289 INTEGER,
            native_pending_list INTEGER, native_running_list INTEGER, mature_pool INTEGER, coarse_b9 INTEGER,
            new_clean_first_saved_1h INTEGER
        );
        CREATE TABLE IF NOT EXISTS kv (k TEXT PRIMARY KEY, v TEXT);
        CREATE TABLE IF NOT EXISTS yield_log (
            task_id TEXT PRIMARY KEY, task_type TEXT NOT NULL, finished_at REAL NOT NULL,
            metric_name TEXT NOT NULL, yield_value REAL NOT NULL, evaluated INTEGER NOT NULL DEFAULT 1
        );
        """
    )
    for col_def in ("claim_token TEXT", "yield_json TEXT"):
        try:
            conn.execute(f"ALTER TABLE tasks ADD COLUMN {col_def}")
        except sqlite3.OperationalError:
            pass
    conn.commit()


def log_event(conn, event, task_id=None, detail=None, commit=True):
    conn.execute("INSERT INTO events(ts, ts_utc, event, task_id, detail_json) VALUES(?,?,?,?,?)",
                 (time.time(), utc_now_s(), event, task_id, json.dumps(detail or {}, ensure_ascii=False, default=str)))
    if commit:
        conn.commit()


def kv_get(conn, key, default=None):
    r = conn.execute("SELECT v FROM kv WHERE k=?", (key,)).fetchone()
    if r is None:
        return default
    try:
        return json.loads(r[0])
    except Exception:
        return r[0]


def kv_set(conn, key, val):
    conn.execute("INSERT OR REPLACE INTO kv(k, v) VALUES(?,?)", (key, json.dumps(val, ensure_ascii=False, default=str)))
    conn.commit()


def _nat_build_args(p):
    args = ["--max-tasks", str(max(1, min(int(p.get("max_tasks", 120)), 200))),
            "--max-pages-per-source", str(max(1, min(int(p.get("max_pages_per_source", 3)), 5)))]
    tcs = [str(x) for x in (p.get("target_city_ids") or [])[:20] if re.fullmatch(r"\d{6}", str(x))]
    if tcs:
        args += ["--target-city-ids", ",".join(tcs)]
    args += ["--out-json", "{out_json}"]
    return args


def get_task_spec(task_type, test_mode=False):
    if task_type in AUTODL_WHITELIST:
        return AUTODL_WHITELIST[task_type]
    if task_type in LOCAL_TASK_SPECS:
        return LOCAL_TASK_SPECS[task_type]
    if test_mode and task_type in SELFTEST_SPECS:
        return SELFTEST_SPECS[task_type]
    raise ValueError(f"task_type not in whitelist: {task_type}")


def enqueue_task(conn, task_type, input_version, payload, priority=None, next_run_at=None, task_id_suffix="", test_mode=False, max_attempts=None):
    spec = get_task_spec(task_type, test_mode=test_mode)
    now = time.time()
    task_id = hashlib.sha256(f"{task_type}|{input_version}|{task_id_suffix}".encode("utf-8")).hexdigest()[:24]
    pr = int(priority if priority is not None else (10 if task_type.startswith("MILESTONE") else 50))
    ma = int(max_attempts if max_attempts is not None else spec["max_attempts"])
    nr = float(next_run_at if next_run_at is not None else now)
    cur = conn.execute(
        "INSERT OR IGNORE INTO tasks(task_id, task_type, execution_target, priority, state, input_version, payload_json, "
        "attempts, max_attempts, timeout_s, created_at, updated_at, next_run_at, acceptance_ok) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
        (task_id, task_type, spec["execution_target"], pr, "PENDING", str(input_version),
         json.dumps(payload or {}, ensure_ascii=False), 0, ma, int(spec["timeout_s"]), now, now, nr, 0),
    )
    conn.commit()
    return task_id, bool(cur.rowcount)


def _pid_alive(pid):
    if not pid or int(pid) <= 0:
        return False
    try:
        stat_p = Path(f"/proc/{int(pid)}/stat")
        if stat_p.exists():
            txt = stat_p.read_text()
            rpar = txt.rfind(")")
            return txt[rpar + 2] != "Z"
        os.kill(int(pid), 0)
        return True
    except Exception:
        return False


def _read_result_dict(output_path):
    p = Path(output_path)
    if not p.is_file():
        return None
    try:
        return json.loads(p.read_text(encoding="utf-8"))
    except Exception:
        return None


def _backoff_seconds(row, payload, test_mode=False):
    if test_mode and "backoff_s" in payload:
        return float(payload["backoff_s"])
    if "retry_delay_s" in payload:
        return float(payload["retry_delay_s"])
    return float(min(3600, 120 * (2 ** max(0, int(row["attempts"]) - 1))))


def evaluate_result_dict(task_type, r, test_mode=False):
    if r is None:
        return False, "result_json_missing_or_unparseable"
    spec = get_task_spec(task_type, test_mode=(test_mode or task_type in SELFTEST_SPECS))
    if task_type in SELFTEST_SPECS:
        if task_type == "SELFTEST_FAIL":
            return False, "selftest_intended_failure"
        ap = r.get("artifact_path")
        if ap and Path(ap).is_file() and Path(ap).stat().st_size > 0:
            return True, ""
        return False, "selftest_artifact_missing"
    try:
        ok = bool(spec["accept"](r))
        return ok, ("" if ok else "task_spec_acceptance_function_false")
    except Exception as e:
        return False, f"accept_fn_exception:{type(e).__name__}"


def compute_yield_value(task_type, summary):
    if not isinstance(summary, dict):
        return None
    if task_type in ("OFFLINE_CACHE_DETAIL_RECOVERY", "OFFLINE_CACHE_LIST_INLINE_RECOVERY"):
        return float((summary.get("delta") or {}).get("clean_nonhist_2026") or 0)
    if task_type in ("SOURCE_CANDIDATE_OFFLINE_REGISTER", "NEW_OFFICIAL_SOURCE_DISCOVERY", "ZERO_CITY_PRECISE_XPATH_REGISTER", "REJECTED_SOURCE_ADAPTER_REPAIR"):
        return float(summary.get("new_queued_registrations_this_run") or 0)
    if task_type == "INCREMENTAL_PRIVACY_RECOVERY":
        return float(summary.get("net_new_override_record_ids_added_to_parquet") or 0)
    if task_type == "NATIVE_UNFETCHED_PAGE_ENQUEUE":
        # Evaluated later (20 min after insertion) from real clean pool growth -> mark pending here
        return None
    if task_type == "PEOPLE_WEB_BROWSER_CYCLE":
        return float(summary.get("new_tids_2026") or 0) + 0.5 * float(summary.get("reply_enriched_browser_rows") or 0)
    if task_type == "SANYA_DETAIL_AND_INGEST_CYCLE":
        return float(summary.get("native_ingested_new_clean_rows") or summary.get("new_details_fetched") or 0)
    if task_type == "PEOPLE_VIEWS_AND_GPU_CLASSIFY":
        return float(summary.get("new_ai_classified_rows") or 0)
    return None


def record_yield_and_evaluate_throttle(conn, row, summary):
    yv = compute_yield_value(row["task_type"], summary)
    if yv is None and row["task_type"] == "NATIVE_UNFETCHED_PAGE_ENQUEUE":
        conn.execute("INSERT OR REPLACE INTO yield_log(task_id, task_type, finished_at, metric_name, yield_value, evaluated) VALUES(?,?,?,'clean_pool_delta_20min_pending',0,0)",
                     (row["task_id"], row["task_type"], time.time()))
    elif yv is not None:
        conn.execute("INSERT OR REPLACE INTO yield_log(task_id, task_type, finished_at, metric_name, yield_value, evaluated) VALUES(?,?,?,?,?,1)",
                     (row["task_id"], row["task_type"], time.time(), "task_specific_yield", float(yv)))
    conn.commit()


def evaluate_matured_native_yields(conn, state_obj):
    """Evaluate native enqueue clean pool growth 20 min after insertion using metric_samples."""
    c = sqlite3.connect(f"file:{DB_CRAWL}?mode=ro", uri=True, timeout=20)
    c.close()
    for y in conn.execute("SELECT task_id, finished_at FROM yield_log WHERE task_type='NATIVE_UNFETCHED_PAGE_ENQUEUE' AND evaluated=0"):
        if time.time() - float(y["finished_at"]) < 1200:
            continue
        before = conn.execute("SELECT clean_2026 FROM metric_samples WHERE ts<=? ORDER BY ts DESC LIMIT 1", (y["finished_at"],)).fetchone()
        after = conn.execute("SELECT clean_2026 FROM metric_samples WHERE ts>=? ORDER BY ts ASC LIMIT 1", (y["finished_at"],)).fetchone()
        if before and after:
            yv = float(int(after[0]) - int(before[0]))
            conn.execute("UPDATE yield_log SET yield_value=?, metric_name='clean_pool_delta_20min_window', evaluated=1 WHERE task_id=? AND evaluated=0", (yv, y["task_id"]))
    conn.commit()
    # Apply pending native evaluation to tracked batch records for transparency
    batches = kv_get(conn, "track_native_batches", []) or []
    for b in batches:
        r = conn.execute("SELECT yield_value FROM yield_log WHERE task_id=? AND evaluated=1", (b.get("task_id"),)).fetchone()
        if r is not None:
            b["evaluated_clean_pool_growth_20min"] = r[0]
    kv_set(conn, "track_native_batches", batches)


def zero_yield_streak_and_mult(conn, task_type):
    """Count trailing consecutive evaluated zero-yield runs; multiplier 1 / 2 / 4."""
    rows = conn.execute("SELECT task_type, yield_value FROM yield_log WHERE task_type=? AND evaluated=1 ORDER BY finished_at DESC LIMIT 3", (task_type,)).fetchall()
    streak = 0
    for r in rows:
        if float(r[1] or 0.0) <= 0.0:
            streak += 1
        else:
            break
    mult = 4 if streak >= 3 else (2 if streak >= 2 else 1)
    return streak, mult


def finalize_autodl_result(conn, row_dict, rc, output_path, started_at, test_mode=False, extra_error=None):
    task_type = row_dict["task_type"]
    payload = json.loads(row_dict["payload_json"])
    now = time.time()
    acceptance_ok, reason, summary = False, "", {}
    if rc is None:
        reason = "killed_or_reaped_without_returncode"
        summary = {"acceptance_failed_reason": reason, "error_tail": (extra_error or "")[-1200:]}
    elif rc != 0:
        reason = f"nonzero_exit_rc={rc}" + (f":{(extra_error or '')[-400:]}" if extra_error else "")
        summary = {"exit_code": rc, "log_tail": (extra_error or "")[-1200:]}
    else:
        r = _read_result_dict(output_path)
        if r is None:
            reason, summary = "result_json_missing_or_unparseable", {}
        elif Path(output_path).exists() and Path(output_path).stat().st_mtime < float(started_at or 0) - 1.0:
            reason, summary = "result_json_older_than_attempt_start", {}
        else:
            acceptance_ok, reason = evaluate_result_dict(task_type, r, test_mode=test_mode)
            summary = r if acceptance_ok else {"acceptance_failed_reason": reason, "result_preview_keys": list(r.keys())[:30]}

    if acceptance_ok:
        conn.execute(
            "UPDATE tasks SET state='SUCCEEDED', acceptance_ok=1, last_finished_at=?, updated_at=?, lease_until_epoch=NULL, run_pid=NULL, "
            "result_summary_json=?, last_error=NULL, output_path=?, claim_token=NULL WHERE task_id=?",
            (now, now, json.dumps(summary, ensure_ascii=False, default=str)[:120000], str(output_path or ""), row_dict["task_id"]),
        )
        log_event(conn, "TASK_SUCCEEDED_VERIFIED", row_dict["task_id"], {"task_type": task_type, "attempts": row_dict["attempts"]})
        if not test_mode:
            try:
                record_yield_and_evaluate_throttle(conn, row_dict, summary)
            except Exception as _yerr:
                if conn.in_transaction:
                    conn.rollback()
                log_event(conn, "YIELD_RECORD_NONFATAL_ERROR", row_dict["task_id"], {"error": str(_yerr)[:200]})
        try:
            if task_type == "NATIVE_UNFETCHED_PAGE_ENQUEUE":
                arr = kv_get(conn, "track_native_batches", []) or []
                arr = (arr + [{"task_id": row_dict["task_id"], "t0": now, "urls": (summary.get("inserted_queue_urls") or [])[:120]}])[-6:]
                kv_set(conn, "track_native_batches", arr)
            elif task_type in ("SOURCE_CANDIDATE_OFFLINE_REGISTER", "NEW_OFFICIAL_SOURCE_DISCOVERY", "ZERO_CITY_PRECISE_XPATH_REGISTER", "REJECTED_SOURCE_ADAPTER_REPAIR"):
                sks = [x.get("new_sk") for x in (summary.get("registrations") or []) if isinstance(x, dict) and x.get("new_sk")]
                arr = kv_get(conn, "track_reg_batches", []) or []
                arr = (arr + [{"task_id": row_dict["task_id"], "t0": now, "sks": sks[:60]}])[-6:]
                kv_set(conn, "track_reg_batches", arr)
            if task_type in ("REJECTED_SOURCE_ADAPTER_REPAIR", "ZERO_CITY_PRECISE_XPATH_REGISTER", "SOURCE_CANDIDATE_OFFLINE_REGISTER", "NEW_OFFICIAL_SOURCE_DISCOVERY") and int(summary.get("new_queued_registrations_this_run") or 0) > 0:
                _rtid, _rnew = enqueue_task(conn, "OFFLINE_CACHE_DETAIL_RECOVERY", f"postreg_{row_dict['task_id']}", {}, priority=36, next_run_at=now + 360.0)
                log_event(conn, "POST_REGISTRATION_DELAYED_DETAIL_RESCUE_ENQUEUED", row_dict["task_id"], {"rescue_task_id": _rtid, "next_run_delay_s": 360, "trigger_new_registrations": int(summary.get("new_queued_registrations_this_run") or 0)})
        except Exception as _ferr:
            log_event(conn, "POST_REGISTRATION_FOLLOWUP_NONFATAL_ERROR", row_dict["task_id"], {"error": str(_ferr)[:200]})
        state = "SUCCEEDED"
    else:
        if int(row_dict["attempts"]) >= int(row_dict["max_attempts"]):
            st, nr = "FAILED_EXHAUSTED", None
        else:
            st, nr = "BLOCKED_BACKOFF", now + _backoff_seconds(row_dict, payload, test_mode)
        conn.execute(
            "UPDATE tasks SET state=?, acceptance_ok=0, last_finished_at=?, updated_at=?, lease_until_epoch=NULL, run_pid=NULL, "
            "next_run_at=COALESCE(?, next_run_at), last_error=?, result_summary_json=?, output_path=? WHERE task_id=?",
            (st, now, now, nr, reason[:600], json.dumps(summary, ensure_ascii=False, default=str)[:60000], str(output_path or ""), row_dict["task_id"]),
        )
        log_event(conn, "TASK_FAILED_BACKOFF" if st == "BLOCKED_BACKOFF" else "TASK_FAILED_EXHAUSTED", row_dict["task_id"], {"task_type": task_type, "reason": reason[:300], "attempts": row_dict["attempts"]})
        state = st
    conn.commit()
    return state, acceptance_ok


def apply_bridge_outcome(conn, task_id, claim_token, status, acceptance_ok, summary, output_path, error_msg):
    """Strict claim_token ownership check: stale or late executors can never overwrite a current task."""
    r = conn.execute("SELECT * FROM tasks WHERE task_id=?", (task_id,)).fetchone()
    if r is None:
        return {"accepted": False, "reason": "unknown_task_id", "state": None}
    row = dict(r)
    tok = str(claim_token or "")
    # Idempotent identical duplicate receipt (response lost previously)
    if row["state"] == "SUCCEEDED" and row["claim_token"] == tok and int(row["acceptance_ok"] or 0) == 1:
        log_event(conn, "IDEMPOTENT_DUPLICATE_BRIDGE_RECEIPT_ACKED", task_id, None)
        conn.commit()
        return {"accepted": True, "idempotent_replay": True, "state": "SUCCEEDED"}
    if row["state"] != "RUNNING" or not tok or row.get("claim_token") != tok:
        log_event(conn, "STALE_OR_UNOWNED_BRIDGE_OUTCOME_REJECTED", task_id, {"task_state": row["state"], "has_token_match": (row.get("claim_token") == tok)})
        conn.commit()
        return {"accepted": False, "stale_rejected": True, "state": row["state"]}

    now = time.time()
    summary = summary or {}
    tt = row["task_type"]
    payload = json.loads(row["payload_json"])

    # Formal delivery state machine: build -> WAITING_APPROVAL; never SUCCEEDED from build alone
    if tt == "MILESTONE_1230_FORMAL_REPORT_BUILD" and status == "SUCCEEDED":
        qa_ok = bool(acceptance_ok) and summary.get("all_acceptance_gates_pass") is True
        if not qa_ok or summary.get("promotion_attempted") is not False:
            st, acc = "FAILED", 0
            err = "formal_build_qa_failed_or_unexpected_promotion_attempt_in_build_step"
        else:
            st, acc, err = "WAITING_APPROVAL", 1, "build_and_qa_verified_waiting_responsible_approval_not_formal_delivery_complete"
            summary["formal_delivery_state"] = "WAITING_APPROVAL"
            kv_set(conn, "formal_1230_waiting_build_task_id", task_id)
        conn.execute("UPDATE tasks SET state=?, acceptance_ok=?, last_finished_at=?, updated_at=?, lease_until_epoch=NULL, run_pid=NULL, last_error=?, result_summary_json=?, output_path=?, claim_token=NULL WHERE task_id=?",
                     (st, acc, now, now, err, json.dumps(summary, ensure_ascii=False, default=str)[:120000], str(output_path or ""), task_id))
        log_event(conn, "FORMAL_BUILD_" + ("WAITING_APPROVAL" if st == "WAITING_APPROVAL" else "FAILED_QA"), task_id, {"all_acceptance_gates_pass": qa_ok})
        conn.commit()
        return {"accepted": True, "state": st}

    if tt == "MILESTONE_1230_APPROVAL_PROMOTE_CHECK":
        if status == "WAITING_APPROVAL" or (status == "SUCCEEDED" and summary.get("promotion_performed") is not True and summary.get("already_promoted_identical") is not True):
            st = "WAITING_APPROVAL"
            conn.execute("UPDATE tasks SET state=?, acceptance_ok=0, last_finished_at=?, updated_at=?, lease_until_epoch=NULL, run_pid=NULL, last_error='waiting_responsible_approval', result_summary_json=?, claim_token=NULL WHERE task_id=?",
                         (st, now, now, json.dumps(summary, ensure_ascii=False, default=str)[:80000], task_id))
            log_event(conn, "APPROVAL_CHECK_WAITING_APPROVAL", task_id, None)
            conn.commit()
            return {"accepted": True, "state": st}
        if (status == "SUCCEEDED" and acceptance_ok and (summary.get("promotion_performed") is True or summary.get("already_promoted_identical") is True)):
            promo_via_mod = summary.get("promotion_performed") is not True or summary.get("promotion_executed_via_unified_module") is True
            if not promo_via_mod or (summary.get("promotion_performed") is True and summary.get("post_swap_acceptance_all_pass") is not True):
                status, acceptance_ok, error_msg = "FAILED_PERMANENT", False, "promotion_missing_unified_module_or_postswap_gate_flag"
            else:
                conn.execute("UPDATE tasks SET state='SUCCEEDED', acceptance_ok=1, last_finished_at=?, updated_at=?, lease_until_epoch=NULL, run_pid=NULL, last_error=NULL, result_summary_json=?, output_path=? WHERE task_id=?",
                             (now, now, json.dumps(summary, ensure_ascii=False, default=str)[:120000], str(output_path or ""), task_id))
                # Mark linked WAITING_APPROVAL build task SUCCEEDED only now (true formal completion)
                btid = kv_get(conn, "formal_1230_waiting_build_task_id")
                if btid:
                    br = conn.execute("SELECT result_summary_json FROM tasks WHERE task_id=?", (btid,)).fetchone()
                    bsum = json.loads(br[0]) if br and br[0] else {}
                    bsum["formal_delivery_state"] = "PROMOTED_VERIFIED" if summary.get("promotion_performed") is True else "ALREADY_PROMOTED_VERIFIED"
                    bsum["promotion_task_id"] = task_id
                    conn.execute("UPDATE tasks SET state='SUCCEEDED', last_error=NULL, result_summary_json=? WHERE task_id=?", (json.dumps(bsum, ensure_ascii=False, default=str)[:120000], btid))
                log_event(conn, "FORMAL_PROMOTION_VERIFIED_OR_ALREADY_PRESENT", task_id, {"promotion_performed": summary.get("promotion_performed")})
                conn.commit()
                return {"accepted": True, "state": "SUCCEEDED"}

    if status == "WAITING_APPROVAL":
        conn.execute("UPDATE tasks SET state='WAITING_APPROVAL', acceptance_ok=0, last_finished_at=?, updated_at=?, lease_until_epoch=NULL, run_pid=NULL, result_summary_json=?, claim_token=NULL WHERE task_id=?",
                     (now, now, json.dumps(summary, ensure_ascii=False, default=str)[:80000], task_id))
        log_event(conn, "TASK_WAITING_APPROVAL", task_id, None)
        conn.commit()
        return {"accepted": True, "state": "WAITING_APPROVAL"}

    if tt == "MILESTONE_72H_LOCAL_PULL_AND_SHA256":
        acceptance_ok = bool(acceptance_ok) and summary.get("sha256_verified") is True and summary.get("observation_window_matured") is True and summary.get("metrics_acceptance_pass") is True
    elif tt == "TENCENT_PUBLISH_CLOSURE_VERIFY":
        acceptance_ok = bool(acceptance_ok) and summary.get("pg_increment_matches_8082") is True and summary.get("containers_baseline_ok") is True

    if status == "FAILED_PERMANENT":
        st = "FAILED_EXHAUSTED"
        conn.execute("UPDATE tasks SET state='FAILED_EXHAUSTED', acceptance_ok=0, last_finished_at=?, updated_at=?, lease_until_epoch=NULL, run_pid=NULL, last_error=?, result_summary_json=?, claim_token=NULL WHERE task_id=?",
                     (now, now, str(error_msg or summary.get("error") or "failed_permanent")[:600], json.dumps(summary, ensure_ascii=False, default=str)[:60000], task_id))
        log_event(conn, "TASK_FAILED_EXHAUSTED", task_id, {"via": "local_bridge_permanent", "error": str(error_msg)[:200]})
        conn.commit()
        return {"accepted": True, "state": st}

    if status == "SUCCEEDED" and acceptance_ok:
        st = "SUCCEEDED"
        conn.execute("UPDATE tasks SET state='SUCCEEDED', acceptance_ok=1, last_finished_at=?, updated_at=?, lease_until_epoch=NULL, run_pid=NULL, last_error=NULL, result_summary_json=?, output_path=? WHERE task_id=?",
                     (now, now, json.dumps(summary, ensure_ascii=False, default=str)[:120000], str(output_path or ""), task_id))
        log_event(conn, "TASK_SUCCEEDED_VERIFIED", task_id, {"task_type": tt, "via": "local_bridge", "attempts": row["attempts"]})
    else:
        reason = error_msg or summary.get("acceptance_failed_reason") or summary.get("error") or "bridge_reported_failure"
        if int(row["attempts"]) >= int(row["max_attempts"]):
            st, nr = "FAILED_EXHAUSTED", None
        else:
            st, nr = "BLOCKED_BACKOFF", now + float(payload.get("retry_delay_s") or min(3600, 300 * (2 ** max(0, int(row["attempts"]) - 1))))
        conn.execute("UPDATE tasks SET state=?, acceptance_ok=0, last_finished_at=?, updated_at=?, lease_until_epoch=NULL, run_pid=NULL, next_run_at=COALESCE(?, next_run_at), last_error=?, result_summary_json=?, claim_token=NULL WHERE task_id=?",
                     (st, now, now, nr, str(reason)[:600], json.dumps(summary, ensure_ascii=False, default=str)[:60000], task_id))
        log_event(conn, "TASK_FAILED_BACKOFF" if st == "BLOCKED_BACKOFF" else "TASK_FAILED_EXHAUSTED", task_id, {"task_type": tt, "reason": str(reason)[:300]})
    conn.commit()
    return {"accepted": True, "state": st}


def bridge_claim(local_pid=None):
    conn = open_db(DEFAULT_STATE_DIR)
    init_db(conn)
    now = time.time()
    conn.execute("BEGIN IMMEDIATE")
    try:
        conn.execute("INSERT OR REPLACE INTO kv(k,v) VALUES('local_bridge_last_claim_ts', ?)", (json.dumps(now),))
        expired = conn.execute("SELECT task_id, attempts, max_attempts FROM tasks WHERE execution_target='LOCAL_WINDOWS' AND state='RUNNING' AND lease_until_epoch IS NOT NULL AND lease_until_epoch < ?", (now,)).fetchall()
        for e in expired:
            nst = "PENDING" if int(e["attempts"]) < int(e["max_attempts"]) else "FAILED_EXHAUSTED"
            conn.execute("UPDATE tasks SET state=?, next_run_at=?, last_error='bridge_lease_expired_recovered', updated_at=? WHERE task_id=? AND state='RUNNING'", (nst, now + 5, now, e["task_id"]))
            log_event(conn, "LOCAL_TASK_LEASE_EXPIRED_RECOVERED", e["task_id"], {"new_state": nst}, commit=False)
        r = conn.execute(
            "SELECT * FROM tasks WHERE execution_target='LOCAL_WINDOWS' AND state IN ('PENDING','BLOCKED_BACKOFF') AND next_run_at <= ? "
            "ORDER BY priority ASC, next_run_at ASC, created_at ASC LIMIT 1", (now,)
        ).fetchone()
        out = None
        if r:
            row = dict(r)
            new_token = uuid.uuid4().hex
            cur = conn.execute(
                "UPDATE tasks SET state='RUNNING', attempts=attempts+1, last_started_at=?, updated_at=?, lease_until_epoch=?, run_pid=?, claim_token=? "
                "WHERE task_id=? AND state IN ('PENDING','BLOCKED_BACKOFF')",
                (now, now, now + int(row["timeout_s"]) + 120, int(local_pid or 0), new_token, row["task_id"]),
            )
            if cur.rowcount:
                row2 = dict(conn.execute("SELECT * FROM tasks WHERE task_id=?", (row["task_id"],)).fetchone())
                row2["payload"] = json.loads(row2.pop("payload_json"))
                out = row2
                log_event(conn, "LOCAL_TASK_CLAIMED_BY_BRIDGE", row["task_id"], {"attempt": row2["attempts"], "local_pid": local_pid, "token_prefix": new_token[:8]}, commit=False)
        conn.commit()
    except Exception:
        if conn.in_transaction:
            conn.rollback()
        raise
    finally:
        conn.close()
    return out


def bridge_lease(task_id, claim_token):
    conn = open_db(DEFAULT_STATE_DIR)
    init_db(conn)
    now = time.time()
    r = conn.execute("SELECT timeout_s FROM tasks WHERE task_id=? AND state='RUNNING' AND claim_token=?", (task_id, str(claim_token or ""))).fetchone()
    if r:
        conn.execute("UPDATE tasks SET lease_until_epoch=? WHERE task_id=? AND state='RUNNING' AND claim_token=?", (now + int(r[0]) + 120, task_id, str(claim_token)))
        conn.commit()
        conn.close()
        return {"ok": True, "stale": False}
    conn.close()
    return {"ok": False, "stale": True}


def handle_approval_signal(token_bytes: bytes):
    """Event-driven approval signal from local bridge. Never creates approval; validates responsible approval fields."""
    try:
        tok = json.loads(token_bytes.decode("utf-8"))
    except Exception as e:
        return {"ok": False, "error": f"approval_signal_not_json:{e}"}
    hex64 = lambda v: isinstance(v, str) and bool(re.fullmatch(r"[0-9a-fA-F]{64}", v))
    if tok.get("approved") is not True or not str(tok.get("approver") or "").strip():
        return {"ok": False, "error": "approval_requires_approved_true_and_nonempty_approver"}
    if not (hex64(tok.get("approved_staging_manifest_sha256")) and hex64(tok.get("expected_target_tree_sha256"))):
        return {"ok": False, "error": "approval_hashes_must_be_64hex"}
    token_sha = hashlib.sha256(token_bytes).hexdigest()
    conn = open_db(DEFAULT_STATE_DIR)
    init_db(conn)
    last_sig = kv_get(conn, "last_signaled_approval_sha")
    tid = hashlib.sha256(f"MILESTONE_1230_APPROVAL_PROMOTE_CHECK|approval_{token_sha}|event_{token_sha[:12]}".encode()).hexdigest()[:24]
    existing = conn.execute("SELECT state FROM tasks WHERE task_id=?", (tid,)).fetchone()
    if last_sig == token_sha and existing:
        conn.close()
        return {"ok": True, "already_signaled": True, "task_id": tid, "task_state": existing[0]}
    adir = DEFAULT_STATE_DIR.parent / "approval_signals"
    adir.mkdir(parents=True, exist_ok=True)
    ap = adir / f"approval_{token_sha[:16]}.json"
    ap.write_bytes(token_bytes)
    kv_set(conn, "last_signaled_approval_sha", token_sha)
    new_tid, inserted = enqueue_task(conn, "MILESTONE_1230_APPROVAL_PROMOTE_CHECK", f"approval_{token_sha}",
                                     {"approval_token_sha256": token_sha, "trigger": "approval_arrival_event"},
                                     priority=5, next_run_at=time.time(), task_id_suffix=f"event_{token_sha[:12]}")
    # Cancel stale WAITING_APPROVAL approval-check tasks that never ran
    conn.execute("UPDATE tasks SET state='CANCELLED', last_error='superseded_by_approval_arrival_event_task', updated_at=? WHERE task_type='MILESTONE_1230_APPROVAL_PROMOTE_CHECK' AND task_id<>? AND state='WAITING_APPROVAL'", (time.time(), new_tid))
    conn.commit()
    log_event(conn, "APPROVAL_ARRIVAL_EVENT_TRIGGERED_PROMOTION_TASK", new_tid, {"token_sha256": token_sha[:16], "inserted": inserted})
    conn.close()
    return {"ok": True, "task_id": new_tid, "inserted": inserted}


def bridge_heartbeat_only():
    conn = open_db(DEFAULT_STATE_DIR)
    init_db(conn)
    conn.execute("INSERT OR REPLACE INTO kv(k,v) VALUES('local_bridge_last_claim_ts', ?)", (json.dumps(time.time()),))
    conn.commit()
    conn.close()


def recover_on_start(conn, state_dir: Path, adopted_pids: dict):
    now = time.time()
    rows = [dict(r) for r in conn.execute("SELECT * FROM tasks WHERE state='RUNNING' AND execution_target='AUTODL'")]
    summary = {"adopted_alive_pids": 0, "finished_before_crash_marked_ok": 0, "requeued_dead_children": 0}
    for row in rows:
        tid, pid = row["task_id"], row.get("run_pid")
        if _pid_alive(pid):
            adopted_pids[tid] = int(pid)
            summary["adopted_alive_pids"] += 1
            log_event(conn, "TASK_ADOPTED_RUNNING_CHILD_PID", tid, {"pid": int(pid)})
            continue
        outp = row.get("output_path")
        r = _read_result_dict(outp) if outp else None
        fresh = bool(r is not None and outp and Path(outp).exists() and Path(outp).stat().st_mtime >= float(row.get("last_started_at") or 0) - 1.5)
        if fresh and (row["task_type"] in AUTODL_WHITELIST or row["task_type"] in SELFTEST_SPECS):
            ok, _ = evaluate_result_dict(row["task_type"], r, test_mode=(row["task_type"] in SELFTEST_SPECS))
            if ok:
                conn.execute("UPDATE tasks SET state='SUCCEEDED', acceptance_ok=1, last_finished_at=?, updated_at=?, lease_until_epoch=NULL, run_pid=NULL, result_summary_json=? WHERE task_id=?",
                             (now, now, json.dumps(r, ensure_ascii=False, default=str)[:120000], tid))
                log_event(conn, "TASK_RECOVERED_COMPLETED_FROM_RESULT_JSON", tid, None)
                summary["finished_before_crash_marked_ok"] += 1
                continue
        if int(row["attempts"]) < int(row["max_attempts"]):
            nst, nr = "PENDING", now + 5
            summary["requeued_dead_children"] += 1
        else:
            nst, nr = "FAILED_EXHAUSTED", None
        conn.execute("UPDATE tasks SET state=?, next_run_at=COALESCE(?, next_run_at), updated_at=?, lease_until_epoch=NULL, run_pid=NULL, last_error='requeued_after_orchestrator_restart_child_dead' WHERE task_id=?",
                     (nst, nr, now, tid))
        log_event(conn, "TASK_REQUEUED_AFTER_RESTART", tid, {"new_state": nst})
    conn.commit()
    return summary


def check_services_health(conn):
    try:
        p = subprocess.run([SCTL, "-c", SUP_CONF, "status"], capture_output=True, text=True, timeout=30)
        lines = [l for l in p.stdout.splitlines() if l.strip()]
    except Exception as e:
        return {"status_query_error": str(e)[:200], "auto_started": []}
    status_map = {l.split()[0]: l.split()[1] for l in lines if len(l.split()) >= 2}
    non_running, auto_started, skipped_flag = [], [], []
    now = time.time()
    heal_hist = kv_get(conn, "autoheal_history", {}) or {}
    for prog in HEALTH_WATCH_PROGRAMS:
        st = status_map.get(prog, "MISSING")
        if st == "RUNNING":
            continue
        flag = OPERATOR_STOP_FLAGS.get(prog)
        if flag and Path(flag).exists():
            skipped_flag.append(prog)
            continue
        non_running.append({"program": prog, "status": st})
        hist = [t for t in (heal_hist.get(prog) or []) if now - float(t) < 24 * 3600]
        if (hist and now - hist[-1] < 1800) or len(hist) >= 3:
            continue
        try:
            rs = subprocess.run([SCTL, "-c", SUP_CONF, "start", prog], capture_output=True, text=True, timeout=90)
            hist.append(now)
            heal_hist[prog] = hist
            auto_started.append({"program": prog, "rc": rs.returncode})
            log_event(conn, "SERVICE_TARGETED_AUTO_START", None, {"program": prog, "prev_status": st, "rc": rs.returncode})
        except Exception as e:
            auto_started.append({"program": prog, "error": str(e)[:200]})
    kv_set(conn, "autoheal_history", heal_hist)
    running_cnt = sum(1 for prog in HEALTH_WATCH_PROGRAMS if status_map.get(prog) == "RUNNING")
    return {"programs_checked": len(HEALTH_WATCH_PROGRAMS), "healthy_running_count": running_cnt,
            "non_running_non_flagged": non_running, "skipped_operator_stop_flag": skipped_flag, "auto_started": auto_started}


def collect_live_metrics(conn):
    import pyarrow.parquet as pq
    off289 = {str(x) for x in pq.read_table(OFF289_PARQ, columns=["reporting_city_id"]).to_pandas()["reporting_city_id"]}
    today_bj = time.strftime("%Y-%m-%d", time.gmtime(time.time() + 8 * 3600))
    c = sqlite3.connect(f"file:{DB_CRAWL}?mode=ro", uri=True, timeout=30)
    c.execute("PRAGMA query_only=ON")
    rows = c.execute("SELECT city_id, post_date FROM msg_records WHERE in_clean_candidates=1 AND in_historical=0 AND post_date>=? AND post_date<=?", ("2026-01-01", today_bj)).fetchall()
    pend_l = c.execute("SELECT COUNT(*) FROM queue WHERE status='PENDING' AND kind='msg_list'").fetchone()[0]
    run_l = c.execute("SELECT COUNT(*) FROM queue WHERE status='RUNNING' AND kind='msg_list'").fetchone()[0]
    cut1h = iso_utc_minus_s(3600)
    fs1h = c.execute("SELECT COUNT(*) FROM msg_records WHERE first_saved_at>=? AND in_clean_candidates=1 AND in_historical=0 AND post_date>=?", (cut1h, "2026-01-01")).fetchone()[0]
    c.close()
    cids = {str(r[0]) for r in rows if r[0] is not None}
    clean = len(rows)
    h2 = sum(1 for _, pd_s in rows if pd_s >= "2026-07-01")
    q4 = sum(1 for _, pd_s in rows if pd_s >= "2026-10-01")
    dec = sum(1 for _, pd_s in rows if pd_s >= "2026-12-01")
    cities = len(cids & off289)

    wroot = WORK_DIR / "p10_waves"
    ps = json.loads((wroot / "pool_status.json").read_text(encoding="utf-8")) if (wroot / "pool_status.json").exists() else {}
    rb_p = Path("/root/autodl-tmp/p10_offline_work/s65_audit/REFINED_BUCKETS.json")
    rb = json.loads(rb_p.read_text(encoding="utf-8")) if rb_p.exists() else {}
    b9 = ((rb.get("buckets") or {}).get("9_fresh_unlabeled_ds_ok_body_rows_raw_count"))
    now = time.time()
    conn.execute("INSERT INTO metric_samples(ts, ts_utc, clean_2026, h2, q4, dec, cities_289, native_pending_list, native_running_list, mature_pool, coarse_b9, new_clean_first_saved_1h) VALUES(?,?,?,?,?,?,?,?,?,?,?,?)",
                 (now, utc_now_s(), clean, h2, q4, dec, cities, pend_l, run_l, ps.get("fresh_ds_ok_official_289_unselected"), b9, fs1h))
    conn.commit()
    r1 = conn.execute("SELECT clean_2026 FROM metric_samples WHERE ts BETWEEN ? AND ? ORDER BY ts ASC LIMIT 1", (now - 4200, now - 3300)).fetchone()
    net_1h_samples = (clean - int(r1[0])) if r1 else None
    return {
        "clean_2026_total": clean, "h2": h2, "q4": q4, "dec": dec, "cities_289": cities,
        "native_pending_list": pend_l, "native_running_list": run_l,
        "new_clean_first_saved_1h": int(fs1h), "net_clean_1h_from_samples": net_1h_samples,
        "mature_pool": ps.get("fresh_ds_ok_official_289_unselected"), "mature_pool_at_utc": ps.get("at_utc"), "coarse_b9": b9,
    }


def priority_expansion_city_subset(conn, offset=0, size=12):
    """Pick a rotating subset of priority + low-coverage official cities for targeted native unfetched page tasks."""
    import pyarrow.parquet as pq
    off289 = sorted({str(x) for x in pq.read_table(OFF289_PARQ, columns=["reporting_city_id"]).to_pandas()["reporting_city_id"]})
    city_meta_p = Path("/ssd/rads_phase91/deep_code/city289_meta.json")
    # Priority 13 cities first rotated with low coverage cities
    priority13 = ["110000", "310000", "120000", "500000", "440100", "440300", "320100", "510100", "330100", "420100", "230100", "610100", "340100"]
    c = sqlite3.connect(f"file:{DB_CRAWL}?mode=ro", uri=True, timeout=20)
    cnts = {str(k): int(v) for k, v in c.execute("SELECT city_id, COUNT(*) FROM msg_records WHERE in_clean_candidates=1 AND in_historical=0 AND post_date>='2026-01-01' AND city_id IS NOT NULL GROUP BY city_id")}
    c.close()
    low_cov = sorted(off289, key=lambda cid: (cnts.get(cid, 0), cid))
    rot_low = [low_cov[(offset + i) % len(low_cov)] for i in range(max(size, 16))][:max(8, size - 4)]
    comb = []
    for cid in priority13[(offset % len(priority13)):][:6] + priority13[:max(0, 6 - min(6, offset % len(priority13)))] + rot_low:
        if cid in off289 and cid not in comb:
            comb.append(cid)
        if len(comb) >= size:
            break
    return comb[:size]


def run_scheduling_cycle(conn, state, test_mode=False, cycle_idx=0):
    now = time.time()
    if test_mode:
        state["mode"] = "TEST_ISOLATED"
        state["last_cycle_at_utc"] = utc_now_s()
        state["cycle_count"] = cycle_idx
        return

    health = check_services_health(conn)
    state["service_health_last"] = health
    try:
        evaluate_matured_native_yields(conn, state)
    except Exception as e:
        log_event(conn, "NATIVE_YIELD_EVAL_TRANSIENT_ERR", None, {"err": str(e)[:150]})
    metrics = collect_live_metrics(conn)
    state["metrics_last"] = metrics

    wroot = WORK_DIR / "p10_waves"
    ch = json.loads((wroot / "chain_state.json").read_text(encoding="utf-8")) if (wroot / "chain_state.json").exists() else {}
    pub_ids = [w.get("wave_id") if isinstance(w, dict) else w for w in (ch.get("tencent_published_waves") or [])]

    mode = "MAINTENANCE" if (now >= MAINTENANCE_START_EPOCH and not state.get("force_strengthening")) else "STRENGTHENING"
    if now >= MAINTENANCE_START_EPOCH:
        mode = "MAINTENANCE"

    # Publish closure verification on current wave set; cancel superseded pending/backoff verify tasks
    pv_tid, _ = enqueue_task(conn, "TENCENT_PUBLISH_CLOSURE_VERIFY", f"v2strict_waves_{','.join(str(x) for x in pub_ids)}_{int(ch.get('last_live_stat_rows') or 0)}",
                             {"published_wave_ids": pub_ids, "expected_chain_last_live_stat_rows": ch.get("last_live_stat_rows")},
                             priority=15, next_run_at=now)
    conn.execute("UPDATE tasks SET state='CANCELLED', last_error='superseded_by_newer_publish_wave_verify', updated_at=? WHERE task_type='TENCENT_PUBLISH_CLOSURE_VERIFY' AND task_id<>? AND state IN ('PENDING','BLOCKED_BACKOFF') AND input_version LIKE 'waves_%'", (now, pv_tid))
    conn.commit()

    # Scheduled milestones (deterministic task_id; never re-run SUCCEEDED)
    sched = [
        ("MILESTONE_72H_REMOTE_MATURE_VERIFY", epoch_of_utc("2026-12-29T08:36:00Z"), "sched", {"retry_delay_s": 300}),
        ("MILESTONE_72H_LOCAL_PULL_AND_SHA256", epoch_of_utc("2026-12-29T08:50:00Z"), "sched", {"retry_delay_s": 300}),
        ("MILESTONE_1230_FORMAL_REPORT_BUILD", epoch_of_utc("2026-12-30T01:30:00Z"), "sched", {"retry_delay_s": 1800}),
        ("MILESTONE_1230_APPROVAL_PROMOTE_CHECK", epoch_of_utc("2026-12-30T06:00:00Z"), "slot14bj", {"retry_delay_s": 600}),
        ("MILESTONE_1230_APPROVAL_PROMOTE_CHECK", epoch_of_utc("2026-12-30T10:00:00Z"), "slot18bj", {"retry_delay_s": 600}),
        # 12-31 first read-only acceptance at 09:00 Beijing (01:00Z) and continued 20:00 BJ recheck (12:00Z)
        ("MILESTONE_1231_READONLY_ACCEPTANCE", epoch_of_utc("2026-12-31T01:00:00Z"), "slot09bj", {"retry_delay_s": 900}),
        ("MILESTONE_1231_READONLY_ACCEPTANCE", epoch_of_utc("2026-12-31T12:00:00Z"), "r2000bj", {"retry_delay_s": 900}),
    ]
    for tt, ts_due, suf, extra_p in sched:
        ma = AUTODL_WHITELIST[tt]["max_attempts"] if tt in AUTODL_WHITELIST else LOCAL_TASK_SPECS[tt]["max_attempts"]
        enqueue_task(conn, tt, f"milestone_{suf}", extra_p, priority=(11 if tt == "MILESTONE_1230_APPROVAL_PROMOTE_CHECK" else 10),
                     next_run_at=ts_due, task_id_suffix=suf, max_attempts=ma)
    # Cancel obsolete old 20:00-only 1231 task seeded before fix
    conn.execute("UPDATE tasks SET state='CANCELLED', last_error='replaced_by_0900_first_and_2000_recheck_tasks', updated_at=? WHERE task_type='MILESTONE_1231_READONLY_ACCEPTANCE' AND input_version='milestone_sched' AND state='PENDING'", (now,))
    conn.commit()

    # Throttle stats exposed in status
    throttled_summary = {}
    for tt in ("OFFLINE_CACHE_DETAIL_RECOVERY", "OFFLINE_CACHE_LIST_INLINE_RECOVERY", "SOURCE_CANDIDATE_OFFLINE_REGISTER",
               "NEW_OFFICIAL_SOURCE_DISCOVERY", "INCREMENTAL_PRIVACY_RECOVERY", "NATIVE_UNFETCHED_PAGE_ENQUEUE"):
        st, mult = zero_yield_streak_and_mult(conn, tt)
        throttled_summary[tt] = {"zero_yield_streak": st, "cooldown_multiplier": mult}
    state["yield_and_throttle"] = throttled_summary

    if mode == "STRENGTHENING":
        # 1. Stagnation + native list queue low -> targeted native unfetched pages (rotating low-coverage/priority cities)
        low_1h = (metrics["net_clean_1h_from_samples"] is not None and metrics["net_clean_1h_from_samples"] < 30) or (metrics["new_clean_first_saved_1h"] < 20)
        _, nat_mult = zero_yield_streak_and_mult(conn, "NATIVE_UNFETCHED_PAGE_ENQUEUE")
        cd_nat = 1800.0 * nat_mult
        if low_1h and metrics["native_pending_list"] < 25 and now - float(kv_get(conn, "cooldown_native_enqueue", 0) or 0) >= cd_nat:
            offset = int(kv_get(conn, "city_rotation_offset", 0) or 0)
            tcity = priority_expansion_city_subset(conn, offset=offset, size=14)
            kv_set(conn, "city_rotation_offset", offset + 7)
            enqueue_task(conn, "NATIVE_UNFETCHED_PAGE_ENQUEUE", f"nat_{int(now // cd_nat)}",
                         {"max_tasks": 120, "max_pages_per_source": 3, "target_city_ids": tcity}, priority=50)
            kv_set(conn, "cooldown_native_enqueue", now)
            log_event(conn, "TRIGGER_FIRED_NATIVE_ENQUEUE_WITH_TARGET_CITIES", None, {"target_city_ids": tcity, "throttle_mult": nat_mult})

        # 2. Fresh-key offline cached candidate chain
        _, reg_mult = zero_yield_streak_and_mult(conn, "SOURCE_CANDIDATE_OFFLINE_REGISTER")
        cd_reg = 1800.0 * reg_mult
        if metrics["native_pending_list"] < 40 and now - float(kv_get(conn, "cooldown_source_offline_reg", 0) or 0) >= cd_reg:
            enqueue_task(conn, "SOURCE_CANDIDATE_OFFLINE_REGISTER", f"reg_{int(now // cd_reg)}", {"max_registrations": 20}, priority=60)
            kv_set(conn, "cooldown_source_offline_reg", now)

        # 2b. Zero/low-coverage city precise parent XPath offline-proven registration (skips active URLs only)
        _, zx_mult = zero_yield_streak_and_mult(conn, "SOURCE_CANDIDATE_OFFLINE_REGISTER")
        # Use its own yield metric mapping (new_queued_registrations) via compute_yield_value generic branch
        cd_zx = 7200.0
        if now - float(kv_get(conn, "cooldown_zero_city_xp", 0) or 0) >= cd_zx:
            enqueue_task(conn, "ZERO_CITY_PRECISE_XPATH_REGISTER", f"zx_{int(now // cd_zx)}", {"max_registrations": 20}, priority=42)
            kv_set(conn, "cooldown_zero_city_xp", now)

        # 2b. Rejected source adapter repair with offline detail body XPath proof (60m base * zero-yield mult)
        _, rp_mult = zero_yield_streak_and_mult(conn, "REJECTED_SOURCE_ADAPTER_REPAIR")
        cd_rp = 3600.0 * rp_mult
        if now - float(kv_get(conn, "cooldown_rej_adapter_repair", 0) or 0) >= cd_rp:
            enqueue_task(conn, "REJECTED_SOURCE_ADAPTER_REPAIR", f"rp_{int(now // cd_rp)}", {"max_registrations": 24}, priority=38)
            kv_set(conn, "cooldown_rej_adapter_repair", now)
            log_event(conn, "TRIGGER_FIRED_REJECTED_SOURCE_ADAPTER_REPAIR", None, {"throttle_mult": rp_mult})

        # 3. True new official source discovery (link-graph + transient non-refused native reprobe) cooldown 45m * mult
        _, nd_mult = zero_yield_streak_and_mult(conn, "NEW_OFFICIAL_SOURCE_DISCOVERY")
        cd_nd = 2700.0 * nd_mult
        if now - float(kv_get(conn, "cooldown_new_source_disc", 0) or 0) >= cd_nd:
            enqueue_task(conn, "NEW_OFFICIAL_SOURCE_DISCOVERY", f"nd_{int(now // cd_nd)}", {"max_registrations": 15}, priority=45)
            kv_set(conn, "cooldown_new_source_disc", now)
            log_event(conn, "TRIGGER_FIRED_NEW_OFFICIAL_SOURCE_DISCOVERY", None, {"throttle_mult": nd_mult})

        # 4. Academic open-source discovery (HF/GitHub via isolated network_turbo subshell; Zenodo direct) every 6h
        last_ac = float(kv_get(conn, "cooldown_academic_discovery", 0) or 0)
        if cycle_idx == 1 or now - last_ac >= 6 * 3600:
            if cycle_idx != 1 or not conn.execute("SELECT 1 FROM tasks WHERE task_type='ACADEMIC_OPEN_SOURCE_DISCOVERY' AND state='SUCCEEDED'").fetchone():
                enqueue_task(conn, "ACADEMIC_OPEN_SOURCE_DISCOVERY", f"acad_{int(now // 21600)}", {}, priority=80)
                kv_set(conn, "cooldown_academic_discovery", now)

        # 5. Gate attribution every 2h (and chained after privacy recovery)
        last_a = float(kv_get(conn, "cooldown_gate_attribution", 0) or 0)
        b9 = int(metrics.get("coarse_b9") or 0)
        mature = int(metrics.get("mature_pool") or 0)
        if (b9 >= 500 and mature < 30 and now - last_a >= 7200) or cycle_idx == 1:
            if now - last_a >= 1800 or cycle_idx == 1:
                enqueue_task(conn, "POOL_GATE_ATTRIBUTION", f"attr_{int(now // 3600)}", {}, priority=30)
                kv_set(conn, "cooldown_gate_attribution", now)

        # 6. Privacy recovery (content-version cache) with zero-new-version auto throttle
        last_priv_row = conn.execute("SELECT task_id, result_summary_json FROM tasks WHERE task_type='INCREMENTAL_PRIVACY_RECOVERY' AND state='SUCCEEDED' ORDER BY last_finished_at DESC LIMIT 1").fetchone()
        remaining_unseen = 0
        last_priv_clean_base = None
        if last_priv_row and last_priv_row["result_summary_json"]:
            try:
                lp_sum = json.loads(last_priv_row["result_summary_json"])
                remaining_unseen = int(lp_sum.get("unseen_texts_remaining_unprocessed_after_run") or 0)
                if int(lp_sum.get("net_new_override_record_ids_added_to_parquet") or 0) > 0:
                    enqueue_task(conn, "POOL_GATE_ATTRIBUTION", f"attr_after_priv_{last_priv_row['task_id']}", {}, priority=25)
            except Exception:
                pass
        last_p = float(kv_get(conn, "cooldown_privacy_recovery", 0) or 0)
        _, priv_mult = zero_yield_streak_and_mult(conn, "INCREMENTAL_PRIVACY_RECOVERY")
        cd_priv = 120.0 if remaining_unseen > 0 else (2700.0 * priv_mult)
        if (remaining_unseen > 0 or mature < 120) and now - last_p >= cd_priv:
            enqueue_task(conn, "INCREMENTAL_PRIVACY_RECOVERY", f"priv_{int(now // max(cd_priv, 1))}", {"max_texts": 1500}, priority=40)
            kv_set(conn, "cooldown_privacy_recovery", now)

        # 7. Offline cache recovery (throttled by zero-yield streak)
        _, d_mult = zero_yield_streak_and_mult(conn, "OFFLINE_CACHE_DETAIL_RECOVERY")
        cd_d = 2700.0 * d_mult
        if now - float(kv_get(conn, "cooldown_offline_detail", 0) or 0) >= cd_d:
            enqueue_task(conn, "OFFLINE_CACHE_DETAIL_RECOVERY", f"det_{int(now // cd_d)}", {}, priority=70)
            kv_set(conn, "cooldown_offline_detail", now)
        # Disabled 2026-12-30 after forensic proof: inline list re-ingest downgraded 33 detail/original clean rows
        # (9 already published) to VERIFIED_HISTORICAL_AT_RECHECK via variant-hash recheck + detail_url fallback update.
        # Kept out of automatic scheduling; manual audit only.
        kv_set(conn, "offline_list_inline_periodic_disabled_reason", "proven_detail_flag_downgrade_20261230_02_43Z")

    state["mode"] = mode
    state["last_cycle_at_utc"] = utc_now_s()
    state["cycle_count"] = cycle_idx


def _claim_autodl_task(conn, row):
    now = time.time()
    new_token = uuid.uuid4().hex
    conn.execute("BEGIN IMMEDIATE")
    try:
        cur = conn.execute(
            "UPDATE tasks SET state='RUNNING', attempts=attempts+1, last_started_at=?, updated_at=?, lease_until_epoch=?, run_pid=NULL, claim_token=? "
            "WHERE task_id=? AND state IN ('PENDING','BLOCKED_BACKOFF') AND next_run_at <= ?",
            (now, now, now + int(row["timeout_s"]) + 120, new_token, row["task_id"], now),
        )
        conn.commit()
        if not cur.rowcount:
            return None
        return dict(conn.execute("SELECT * FROM tasks WHERE task_id=?", (row["task_id"],)).fetchone())
    except Exception:
        if conn.in_transaction:
            conn.rollback()
        raise


def _launch_autodl_child(row_dict, state_dir: Path, test_mode=False):
    tid, tt = row_dict["task_id"], row_dict["task_type"]
    payload = json.loads(row_dict["payload_json"])
    run_dir = state_dir / "runs" / tid
    run_dir.mkdir(parents=True, exist_ok=True)
    out_json = run_dir / f"result_attempt_{row_dict['attempts']}.json"
    if test_mode and tt in SELFTEST_SPECS:
        mode = tt.replace("SELFTEST_", "").lower()
        marker = str(payload["marker_file"])
        cmd = [VENV_PY, "-s", "-B", SELF_SCRIPT, "--selftest-worker", mode, "--marker-file", marker, "--out-json", str(out_json)]
    else:
        spec = AUTODL_WHITELIST[tt]
        args = [str(a).replace("{out_json}", str(out_json)) for a in spec["build_args"](payload)]
        cmd = [spec.get("python_bin") or VENV_PY, "-s", "-B", spec["script"]] + args

    env = dict(os.environ, PYTHONNOUSERSITE="1", PYTHONIOENCODING="utf-8", TZ="UTC",
               OMP_NUM_THREADS="2", MKL_NUM_THREADS="2", OPENBLAS_NUM_THREADS="2", CUDA_VISIBLE_DEVICES="")
    # Explicitly strip proxy vars from orchestrator child tasks (never leak proxy to gov collection or scripts)
    for pk in ("HTTP_PROXY", "HTTPS_PROXY", "ALL_PROXY", "http_proxy", "https_proxy", "all_proxy"):
        env.pop(pk, None)
    log_p = run_dir / f"attempt_{row_dict['attempts']}.log"
    fh = open(log_p, "wb")
    proc = subprocess.Popen(cmd, cwd=str(WORK_DIR), stdin=subprocess.DEVNULL, stdout=fh, stderr=subprocess.STDOUT,
                            env=env, start_new_session=True)
    spec = AUTODL_WHITELIST.get(tt, {})
    return {"row": row_dict, "proc": proc, "log_fh": fh, "log_path": str(log_p), "started_at": time.time(),
            "output_path": (spec["fixed_result_file"] if spec.get("fixed_result_file") else str(out_json)), "out_json_internal": str(out_json)}


def _selftest_worker(mode, marker_file, out_json):
    mf = Path(marker_file)
    mf.parent.mkdir(parents=True, exist_ok=True)
    exec_log = Path(str(marker_file) + ".exec_log")
    now = time.time()
    if mode == "fail":
        with open(exec_log, "a", encoding="utf-8") as f:
            f.write(f"{now:.6f} FAIL_ATTEMPT pid={os.getpid()}\n")
        Path(out_json).parent.mkdir(parents=True, exist_ok=True)
        Path(out_json).write_text(json.dumps({"intended_failure": True}), encoding="utf-8")
        return 9
    if mode == "slow":
        with open(exec_log, "a", encoding="utf-8") as f:
            f.write(f"{now:.6f} START pid={os.getpid()}\n")
        deadline = time.time() + 25.0
        while time.time() < deadline:
            time.sleep(0.5)
        content = json.dumps({"artifact_kind": "slow", "pid": os.getpid(), "completed_at": time.time()}, sort_keys=True)
        mf.write_text(content, encoding="utf-8")
        sha = hashlib.sha256(content.encode()).hexdigest()
        with open(exec_log, "a", encoding="utf-8") as f:
            f.write(f"{time.time():.6f} DONE pid={os.getpid()}\n")
        Path(out_json).write_text(json.dumps({"artifact_path": str(mf), "sha256": sha}), encoding="utf-8")
        return 0
    with open(exec_log, "a", encoding="utf-8") as f:
        f.write(f"{now:.6f} ARTIFACT_EXEC pid={os.getpid()}\n")
    content = json.dumps({"artifact_kind": "write", "pid": os.getpid(), "ts": now}, sort_keys=True)
    mf.write_text(content, encoding="utf-8")
    sha = hashlib.sha256(content.encode()).hexdigest()
    Path(out_json).parent.mkdir(parents=True, exist_ok=True)
    Path(out_json).write_text(json.dumps({"artifact_path": str(mf), "sha256": sha, "size": len(content)}), encoding="utf-8")
    return 0


def _builtin_verify_72h_remote(out_json):
    if str(WORK_DIR) not in sys.path:
        sys.path.insert(0, str(WORK_DIR))
    import p10_orch_72h_strict_verifier as V
    res = V.run_strict_verification(out_json=out_json)
    res["window_matured"] = bool(res.get("observation_window_matured"))
    Path(out_json).write_text(json.dumps(res, ensure_ascii=False, indent=2), encoding="utf-8")
    print("72H_STRICT_BUILTIN " + json.dumps({k: res.get(k) for k in ("observation_window_matured", "metrics_acceptance_pass", "overall_verification_pass", "window_integrity_errors", "metric_acceptance_errors")}, ensure_ascii=False), flush=True)
    return 0 if res.get("overall_verification_pass") is True else 2


def track_downstream_outcomes(conn, state_obj):
    now = time.time()
    res = {"checked_at_utc": utc_now_s(), "native_enqueue_fetch_batches": [], "source_registration_batches": []}
    try:
        c = sqlite3.connect(f"file:{DB_CRAWL}?mode=ro", uri=True, timeout=20)
        c.execute("PRAGMA query_only=ON")
        for b in (kv_get(conn, "track_native_batches", []) or []):
            urls = b.get("urls") or []
            if not urls or now - float(b.get("t0") or now) > 6 * 3600:
                continue
            agg = {"total": len(urls), "done": 0, "pending_or_running": 0, "other": 0, "http_200": 0}
            for i in range(0, len(urls), 90):
                ch = urls[i:i + 90]
                qs = ",".join("?" for _ in ch)
                for u, st, hs in c.execute(f"SELECT url, status, http_status FROM queue WHERE url IN ({qs})", ch).fetchall():
                    if str(st).startswith("DONE"):
                        agg["done"] += 1
                    elif st in ("PENDING", "RUNNING"):
                        agg["pending_or_running"] += 1
                    else:
                        agg["other"] += 1
                    if hs is not None and int(hs) == 200:
                        agg["http_200"] += 1
            agg["task_id"] = b.get("task_id")
            agg["evaluated_clean_pool_growth_20min"] = b.get("evaluated_clean_pool_growth_20min")
            res["native_enqueue_fetch_batches"].append(agg)
        for b in (kv_get(conn, "track_reg_batches", []) or []):
            sks = b.get("sks") or []
            if not sks or now - float(b.get("t0") or now) > 8 * 3600:
                continue
            sc = {}
            for i in range(0, len(sks), 90):
                ch = sks[i:i + 90]
                qs = ",".join("?" for _ in ch)
                for st, n in c.execute(f"SELECT status, COUNT(*) FROM p95_source_candidates WHERE source_key IN ({qs}) GROUP BY status", ch):
                    sc[st] = sc.get(st, 0) + int(n)
            res["source_registration_batches"].append({"task_id": b.get("task_id"), "registered_sks_count": len(sks), "candidate_status_counts": sc, "verified_enrolled_count": int(sc.get("VERIFIED_ENROLLED") or 0)})
        c.close()
    except Exception as e:
        res["error"] = str(e)[:200]
    state_obj["downstream_tracking_last"] = res
    state_obj["downstream_tracking_ts"] = now
    return res


def run_orchestrator(state_dir: Path, test_mode=False, run_for_seconds=None, tick_s=10.0):
    state_dir = Path(state_dir)
    state_dir.mkdir(parents=True, exist_ok=True)
    lock_fh = open(state_dir / "orchestrator.lock", "w")
    try:
        fcntl.flock(lock_fh.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
    except OSError:
        print("ANOTHER_INSTANCE_LOCK_HELD_EXITING_NO_DB_WRITE", flush=True)
        lock_fh.close()
        return 0

    stop_flag = {"stop": False}
    signal.signal(signal.SIGTERM, lambda s, f: stop_flag.__setitem__("stop", True))
    signal.signal(signal.SIGINT, lambda s, f: stop_flag.__setitem__("stop", True))

    conn = open_db(state_dir)
    init_db(conn)
    adopted_pids = {}
    rec_summary = recover_on_start(conn, state_dir, adopted_pids)
    log_event(conn, "ORCHESTRATOR_STARTED", None, {"pid": os.getpid(), "test_mode": test_mode, "recover_summary": rec_summary})

    status_p = state_dir.parent / "orchestrator_status.json"
    stop_file = state_dir.parent / STOP_FILE_NAME
    cycle_interval_normal, cycle_interval_maint = 120.0, 1800.0
    last_cycle_ts, cycle_count = 0.0, 0
    running_children = {}
    t_start = time.time()
    state_obj = {"service_health_last": {}, "metrics_last": {}, "mode": "STRENGTHENING"}

    def _write_status(loop_state_label="RUNNING"):
        counts = {r[0]: int(r[1]) for r in conn.execute("SELECT state, COUNT(*) c FROM tasks GROUP BY state")}
        running_info = [{"task_id": tid, "task_type": rc["row"]["task_type"], "attempts": rc["row"]["attempts"], "elapsed_s": round(time.time() - rc["started_at"], 1)}
                        for tid, rc in running_children.items()]
        recent_done = [{"task_id": r[0], "task_type": r[1], "state": r[2], "acceptance_ok": r[3], "attempts": r[4]}
                       for r in conn.execute("SELECT task_id, task_type, state, acceptance_ok, attempts FROM tasks WHERE last_finished_at IS NOT NULL ORDER BY last_finished_at DESC LIMIT 15")]
        last_lb_ts = float(kv_get(conn, "local_bridge_last_claim_ts", 0) or 0)
        bridge_age = (time.time() - last_lb_ts) if last_lb_ts else None
        lb_online = bridge_age is not None and bridge_age < 180.0
        atomic_write_json(status_p, {
            "heartbeat_utc": utc_now_s(), "loop_state": loop_state_label, "orchestrator_pid": os.getpid(),
            "test_mode": test_mode, "mode": state_obj.get("mode"), "cycle_count": cycle_count,
            "last_cycle_at_utc": state_obj.get("last_cycle_at_utc"),
            "counts_by_state": counts, "running_tasks": running_info,
            "adopted_running_children": [{"task_id": t, "pid": p} for t, p in adopted_pids.items()],
            "recent_completed": recent_done,
            "local_bridge_online": lb_online, "local_bridge_last_seen_seconds_ago": round(bridge_age, 1) if bridge_age is not None else None,
            "local_bridge_offline_milestone_note": None if lb_online else "LOCAL_BRIDGE_OFFLINE_OR_STALE>180s: Windows休眠/离线/未登录期间 LOCAL_WINDOWS 里程碑（72h本地拉取核验、12-30报告构建与审批晋升、12-31验收）不能在本机执行；任务在持久队列等待租约恢复，不虚报服务器自治",
            "service_health_last": state_obj.get("service_health_last"), "metrics_last": state_obj.get("metrics_last"),
            "yield_and_throttle": state_obj.get("yield_and_throttle"), "downstream_tracking_last": state_obj.get("downstream_tracking_last"),
            "max_concurrent_autodl_tasks": MAX_CONCURRENT_AUTODL_TASKS,
        })

    def _graceful_requeue_children():
        for tid, rc in list(running_children.items()):
            try:
                os.killpg(rc["proc"].pid, signal.SIGTERM)
            except Exception:
                pass
        deadline = time.time() + 8.0
        while time.time() < deadline and any(rc["proc"].poll() is None for rc in running_children.values()):
            time.sleep(0.3)
        now = time.time()
        for tid, rc in list(running_children.items()):
            if rc["proc"].poll() is None:
                try:
                    os.killpg(rc["proc"].pid, signal.SIGKILL)
                except Exception:
                    pass
            try:
                rc["log_fh"].close()
            except Exception:
                pass
            conn.execute("UPDATE tasks SET state='PENDING', next_run_at=?, updated_at=?, lease_until_epoch=NULL, run_pid=NULL, "
                         "attempts=CASE WHEN attempts>0 THEN attempts-1 ELSE 0 END, last_error='graceful_orchestrator_stop_requeued' WHERE task_id=? AND state='RUNNING'",
                         (now + 5, now, tid))
            log_event(conn, "TASK_REQUEUED_ON_GRACEFUL_STOP", tid, None)
        running_children.clear()
        conn.commit()

    try:
        while not stop_flag["stop"]:
            now = time.time()
            if run_for_seconds is not None and (now - t_start) >= float(run_for_seconds):
                break
            parked = stop_file.exists()

            for tid in list(running_children.keys()):
                rc = running_children[tid]
                rcode = rc["proc"].poll()
                if rcode is not None:
                    try:
                        rc["log_fh"].close()
                    except Exception:
                        pass
                    try:
                        log_tail = Path(rc["log_path"]).read_text(encoding="utf-8", errors="replace")[-1500:]
                    except Exception:
                        log_tail = ""
                    row_db = dict(conn.execute("SELECT * FROM tasks WHERE task_id=?", (tid,)).fetchone())
                    finalize_autodl_result(conn, row_db, rcode, rc["output_path"], rc["started_at"], test_mode=test_mode, extra_error=log_tail[-800:])
                    del running_children[tid]
                elif (now - rc["started_at"]) > float(rc["row"]["timeout_s"]):
                    try:
                        os.killpg(rc["proc"].pid, signal.SIGKILL)
                    except Exception:
                        pass
                    try:
                        rc["log_fh"].close()
                    except Exception:
                        pass
                    row_db = dict(conn.execute("SELECT * FROM tasks WHERE task_id=?", (tid,)).fetchone())
                    finalize_autodl_result(conn, row_db, -9, rc["output_path"], rc["started_at"], test_mode=test_mode, extra_error=f"timeout_killed_after_{rc['row']['timeout_s']}s")
                    del running_children[tid]
                else:
                    conn.execute("UPDATE tasks SET lease_until_epoch=?, updated_at=? WHERE task_id=? AND state='RUNNING'", (now + 120, now, tid))
            conn.commit()

            for tid in list(adopted_pids.keys()):
                pid = adopted_pids[tid]
                if not _pid_alive(pid):
                    row_db = dict(conn.execute("SELECT * FROM tasks WHERE task_id=?", (tid,)).fetchone())
                    outp = row_db.get("output_path")
                    r = _read_result_dict(outp) if outp else None
                    ok_acc, why_acc = evaluate_result_dict(row_db["task_type"], r, test_mode=test_mode)
                    finalize_autodl_result(conn, row_db, 0 if ok_acc else 1, outp, row_db.get("last_started_at") or 0, test_mode=test_mode,
                                           extra_error=None if ok_acc else ("adopted_child_exited:" + why_acc))
                    del adopted_pids[tid]

            if not parked:
                due_interval = cycle_interval_maint if state_obj.get("mode") == "MAINTENANCE" else cycle_interval_normal
                if now - last_cycle_ts >= due_interval:
                    try:
                        cycle_count += 1
                        run_scheduling_cycle(conn, state_obj, test_mode=test_mode, cycle_idx=cycle_count)
                        last_cycle_ts = time.time()
                        log_event(conn, "SCHEDULING_CYCLE_COMPLETED", None, {"cycle_count": cycle_count, "mode": state_obj.get("mode")})
                    except Exception as _cyc_e:
                        import traceback as _tb
                        last_cycle_ts = time.time() - cycle_interval_normal + 30.0
                        log_event(conn, "SCHEDULING_CYCLE_EXCEPTION_WILL_RETRY_NEXT_TICK", None, {"error": str(_cyc_e)[:300], "tb": _tb.format_exc()[-800:]})

                if not test_mode and time.time() - float(state_obj.get("downstream_tracking_ts") or 0) >= 60.0:
                    try:
                        track_downstream_outcomes(conn, state_obj)
                        atomic_write_json(state_dir.parent / "downstream_tracking.json", state_obj.get("downstream_tracking_last") or {})
                    except Exception as _tr_e:
                        state_obj["downstream_tracking_ts"] = time.time()

                while len(running_children) < MAX_CONCURRENT_AUTODL_TASKS:
                    cand = conn.execute(
                        "SELECT * FROM tasks WHERE execution_target='AUTODL' AND state IN ('PENDING','BLOCKED_BACKOFF') AND next_run_at <= ? "
                        "ORDER BY priority ASC, next_run_at ASC, created_at ASC LIMIT 5", (time.time(),)
                    ).fetchall()
                    if not cand:
                        break
                    started_one = False
                    for c in cand:
                        cdict = dict(c)
                        try:
                            get_task_spec(cdict["task_type"], test_mode=test_mode)
                        except Exception as e:
                            conn.execute("UPDATE tasks SET state='CANCELLED', last_error=? WHERE task_id=?", (str(e)[:300], cdict["task_id"]))
                            conn.commit()
                            continue
                        claimed = _claim_autodl_task(conn, cdict)
                        if claimed is None:
                            continue
                        try:
                            child = _launch_autodl_child(claimed, state_dir, test_mode=test_mode)
                        except Exception as e:
                            conn.execute("UPDATE tasks SET state='PENDING', next_run_at=?, last_error=? WHERE task_id=?", (time.time() + 60, f"spawn_error:{str(e)[:200]}", claimed["task_id"]))
                            conn.commit()
                            continue
                        conn.execute("UPDATE tasks SET run_pid=?, lease_until_epoch=?, output_path=? WHERE task_id=?",
                                     (child["proc"].pid, time.time() + int(claimed["timeout_s"]), child["output_path"], claimed["task_id"]))
                        conn.commit()
                        running_children[claimed["task_id"]] = child
                        log_event(conn, "TASK_STARTED_EXECUTING_SCRIPT", claimed["task_id"], {"task_type": claimed["task_type"], "pid": child["proc"].pid, "attempt": claimed["attempts"]})
                        started_one = True
                        break
                    if not started_one:
                        break
            else:
                _write_status("PARKED_BY_STOP_FILE")
                time.sleep(min(20.0, tick_s * 2))
                continue

            _write_status("RUNNING")
            time.sleep(tick_s)

        _graceful_requeue_children()
        log_event(conn, "ORCHESTRATOR_STOPPED_CLEANLY", None, {"run_for_seconds_limit": run_for_seconds is not None})
        _write_status("STOPPED_CLEAN")
        return 0
    except Exception as _fatal_e:
        _graceful_requeue_children()
        log_event(conn, "ORCHESTRATOR_FATAL_EXCEPTION_REQUEUED_RUNNING", None, {"error": str(_fatal_e)[:300]})
        _write_status("CRASHED_REQUEUED")
        raise
    finally:
        conn.close()
        try:
            fcntl.flock(lock_fh.fileno(), fcntl.LOCK_UN)
        except Exception:
            pass
        lock_fh.close()


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--state-dir", default=str(DEFAULT_STATE_DIR))
    ap.add_argument("--test-mode", action="store_true")
    ap.add_argument("--run-for-seconds", type=float, default=None)
    ap.add_argument("--tick-s", type=float, default=10.0)
    ap.add_argument("--bridge-claim", action="store_true")
    ap.add_argument("--local-pid", type=int, default=0)
    ap.add_argument("--bridge-lease", default=None)
    ap.add_argument("--claim-token", default=None)
    ap.add_argument("--bridge-complete", default=None)
    ap.add_argument("--bridge-signal-approval", action="store_true")
    ap.add_argument("--bridge-heartbeat", action="store_true")
    ap.add_argument("--selftest-worker", default=None)
    ap.add_argument("--marker-file", default=None)
    ap.add_argument("--builtin-worker", default=None)
    ap.add_argument("--out-json", default=None)
    args = ap.parse_args()

    if args.bridge_claim:
        print(json.dumps({"claimed": bridge_claim(args.local_pid), "at_utc": utc_now_s()}, ensure_ascii=False))
        return 0
    if args.bridge_lease:
        print(json.dumps(bridge_lease(args.bridge_lease, args.claim_token or "")))
        return 0
    if args.bridge_complete:
        body = json.loads(sys.stdin.read())
        conn = open_db(DEFAULT_STATE_DIR)
        init_db(conn)
        res = apply_bridge_outcome(conn, args.bridge_complete, body.get("claim_token") or args.claim_token, body.get("status", "FAILED"),
                                   bool(body.get("acceptance_ok")), body.get("summary") or {}, body.get("output_path"), body.get("error"))
        conn.close()
        res["task_id"] = args.bridge_complete
        print(json.dumps(res, ensure_ascii=False))
        return 0
    if args.bridge_signal_approval:
        res = handle_approval_signal(sys.stdin.buffer.read() if hasattr(sys.stdin, "buffer") else sys.stdin.read().encode("utf-8"))
        print(json.dumps(res, ensure_ascii=False))
        return 0
    if args.bridge_heartbeat:
        bridge_heartbeat_only()
        print('{"ok": true}')
        return 0
    if args.selftest_worker:
        return _selftest_worker(args.selftest_worker, args.marker_file, args.out_json)
    if args.builtin_worker == "verify_72h_remote":
        return _builtin_verify_72h_remote(args.out_json)

    return run_orchestrator(Path(args.state_dir), test_mode=args.test_mode, run_for_seconds=args.run_for_seconds, tick_s=args.tick_s)


if __name__ == "__main__":
    raise SystemExit(main())
