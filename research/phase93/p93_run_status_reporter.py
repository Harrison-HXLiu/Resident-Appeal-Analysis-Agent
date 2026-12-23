"""Offline run-status reporter for AutoDL continuous collection (ZERO network, read-only SQLite + heartbeat JSON).

Writes atomically RUN_STATUS_DASHBOARD.json every INTERVAL_S (300s) with actual new counts, active source count,
city coverage, reply completeness, duplicate rate, failure reasons and last successful collection time.
Also maintains a bounded run_status_history.jsonl (latest <= 4000 entries).
"""
from __future__ import annotations

import datetime as dt
import json
import os
import signal
import sqlite3
import time
from collections import Counter
from pathlib import Path

WORK = Path("/ssd/rads_phase91/online_crawl")
STOP_FILE = WORK / "STOP_RUN_STATUS_REPORTER"
INTERVAL_S = 300.0


def utc_iso() -> str:
    return time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())


def iso_cutoff(now_ts: float, seconds_ago: float) -> str:
    return time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(now_ts - seconds_ago))


def compute_dashboard(db_path: Path, work: Path) -> dict:
    now = time.time()
    con = sqlite3.connect(f"file:{db_path}?mode=ro", uri=True, timeout=30)
    con.row_factory = sqlite3.Row
    con.execute("PRAGMA busy_timeout=30000")

    cut_1h = iso_cutoff(now, 3600.0)
    cut_24h = iso_cutoff(now, 86400.0)

    # Read msg_records (online public message pool — offline xlsx pool is separate and already sealed)
    rows = con.execute(
        "SELECT record_id, msg_source_key, has_reply, detail_enriched, in_clean_candidates, in_historical, "
        "city_id, city_name, content_date_hash, first_saved_at, updated_at, masked_json FROM msg_records"
    ).fetchall()

    clean_rows = [r for r in rows if r["in_clean_candidates"] == 1 and r["in_historical"] == 0]
    n_clean = len(clean_rows)
    n_new_1h = sum(1 for r in clean_rows if str(r["first_saved_at"] or "") >= cut_1h)
    n_new_24h = sum(1 for r in clean_rows if str(r["first_saved_at"] or "") >= cut_24h)
    has_reply_n = sum(1 for r in clean_rows if r["has_reply"] == 1)

    # Dept presence from masked_json (bounded read)
    dept_n = 0
    for r in clean_rows:
        try:
            mj = json.loads(r["masked_json"] or "{}")
            if str(mj.get("department_masked") or mj.get("dept") or mj.get("reply_unit") or "").strip():
                dept_n += 1
        except Exception:
            pass

    prod_sources = {r["msg_source_key"] for r in clean_rows if r["msg_source_key"]}
    cities_289 = {str(r["city_id"]) for r in clean_rows if str(r["city_id"] or "") not in ("", "None", "UNKNOWN")}
    city_names = Counter(str(r["city_name"] or "UNKNOWN") for r in clean_rows)

    # Cross-record duplicate content_date_hash count within clean online pool
    cd_counts = Counter(r["content_date_hash"] for r in clean_rows if r["content_date_hash"])
    cross_dup_in_clean = sum(c - 1 for c in cd_counts.values() if c > 1)

    # Source status & counters
    src_rows = con.execute("SELECT source_key, status, blocked_reason, items_new_clean, items_hist_dup, items_pii_quar FROM msg_source_cfg").fetchall()
    src_status_counts = Counter(r["status"] for r in src_rows)
    blocked_reasons_top = Counter(str(r["blocked_reason"] or "unspecified")[:80] for r in src_rows if r["status"] == "BLOCKED_REFUSED").most_common(12)
    counter_new_clean_sum = sum(int(r["items_new_clean"] or 0) for r in src_rows)
    counter_hist_dup_sum = sum(int(r["items_hist_dup"] or 0) for r in src_rows)
    counter_pii_sum = sum(int(r["items_pii_quar"] or 0) for r in src_rows)

    # Queue failure / non-success reasons
    q_status = {r[0]: r[1] for r in con.execute("SELECT status, COUNT(*) FROM queue GROUP BY status").fetchall()}
    q_kind_pend = {f"{r[0]}": r[1] for r in con.execute("SELECT kind, COUNT(*) FROM queue WHERE status='PENDING' GROUP BY kind").fetchall()}
    fail_like = {k: v for k, v in q_status.items() if any(w in k.upper() for w in ("BLOCK", "ROBOTS", "ERROR", "HTTP_4", "HTTP_5", "STOPPED", "EMPTY", "FAIL"))}

    try:
        last_wire_200 = con.execute("SELECT MAX(ts_iso) FROM http_audit WHERE status=200").fetchone()[0]
    except sqlite3.OperationalError:
        last_wire_200 = None
    last_msg_saved = con.execute("SELECT MAX(first_saved_at) FROM msg_records WHERE in_clean_candidates=1").fetchone()[0]
    last_reply_update = con.execute("SELECT MAX(updated_at) FROM msg_records WHERE has_reply=1").fetchone()[0]

    # Dedupe & duplicate rate formula (transparent):
    # Denominator = clean online + historical-duplicate rejections; hist-dup exclusion share = hist_dup / (clean + hist_dup).
    hist_dedup_share_pct = round(counter_hist_dup_sum * 100.0 / max(1, n_clean + counter_hist_dup_sum), 3)

    hb_col = {}
    p_col = work / "HEARTBEAT.json"
    if p_col.exists():
        try:
            hb_col = json.loads(p_col.read_text(encoding="utf-8"))
        except Exception:
            pass
    hb_exp = {}
    p_exp = work / "msg_snapshots/EXPORTER_HEARTBEAT.json"
    if p_exp.exists():
        try:
            hb_exp = json.loads(p_exp.read_text(encoding="utf-8"))
        except Exception:
            pass

    con.close()
    dash = {
        "schema_version": "p93-run-status-dashboard-1.0",
        "snapshot_at_utc": utc_iso(),
        "new_appeals_online": {
            "clean_online_new_candidates_current": n_clean,
            "new_online_candidates_last_1h": n_new_1h,
            "new_online_candidates_last_24h": n_new_24h,
            "source_counter_new_clean_sum_idempotent": counter_new_clean_sum,
            "historical_duplicate_excluded_counter": counter_hist_dup_sum,
            "pii_residual_quarantine_counter": counter_pii_sum,
            "cross_record_same_content_date_extra_rows_in_clean": cross_dup_in_clean,
            "offline_archive_clean_new_canonical_reference": 369220,
            "note_cn": "online字段为AutoDL单实例采集器在线公开留言新增；offline_archive为已完成离线档案包的固定参考值，二者不混合计数。所有新增均PENDING_ANNOTATION且statistics_eligible=False。",
        },
        "sources": {
            "configured_sources_total": len(src_rows),
            "producing_sources_with_clean_records_count": len(prod_sources),
            "source_status_counts": dict(src_status_counts),
            "active_paginating_sources_count": int(src_status_counts.get("PAGINATING", 0)),
            "effective_collecting_sources_count": int(src_status_counts.get("PAGINATING", 0)) + int(src_status_counts.get("ACTIVE", 0)),
        },
        "city_coverage": {
            "distinct_289_city_ids_online_count": len(cities_289),
            "distinct_city_names_online_count": len(city_names),
            "top_15_cities": city_names.most_common(15),
        },
        "reply_completeness": {
            "online_clean_with_reply_count": has_reply_n,
            "online_clean_reply_rate_pct": round(has_reply_n * 100.0 / max(1, n_clean), 2),
            "online_clean_with_department_count": dept_n,
            "online_clean_department_rate_pct": round(dept_n * 100.0 / max(1, n_clean), 2),
            "records_detail_fetched_no_reply_count": int(n_clean - sum(1 for r in clean_rows if r["detail_enriched"] == 0 and r["has_reply"] == 0) - has_reply_n) if False else sum(1 for r in clean_rows if r["detail_enriched"] == 1 and r["has_reply"] == 0),
            "records_pending_first_detail_fetch_count": sum(1 for r in clean_rows if r["detail_enriched"] == 0 and r["has_reply"] == 0),
            "msg_detail_pending_in_queue_count": int(q_kind_pend.get("msg_detail", 0)),
            "msg_reply_refresh_pending_in_queue_count": sum(1 for k, v in q_kind_pend.items() if k == "msg_reply_refresh" for _ in [0]),
        },
        "duplicate_metrics": {
            "cross_record_duplicate_rows_remaining_within_clean_pool": cross_dup_in_clean,
            "cross_record_duplicate_pct_within_clean_pool": round(cross_dup_in_clean * 100.0 / max(1, n_clean), 3),
            "historical_index_duplicate_rejection_share_pct": hist_dedup_share_pct,
        },
        "failure_reasons": {
            "queue_failure_or_blocked_status_counts": fail_like,
            "msg_source_status_non_success_counts": {k: v for k, v in src_status_counts.items() if k not in ("PAGINATING", "ACTIVE", "EXHAUSTED_PAGES_DONE")},
            "blocked_refused_reasons_top": blocked_reasons_top,
        },
        "last_successful_collection": {
            "last_http_200_wire_at_utc": last_wire_200,
            "last_new_clean_message_saved_at_utc": last_msg_saved,
            "last_reply_update_at_utc": last_reply_update,
            "snapshot_exporter_last_heartbeat_at_utc": hb_exp.get("at"),
            "snapshot_exporter_canonical_deduped_rows": hb_exp.get("unified_canonical_deduped_rows"),
            "snapshot_exporter_canonical_with_reply": hb_exp.get("unified_canonical_with_reply"),
        },
        "collector_health": {
            "heartbeat_state": hb_col.get("state"),
            "heartbeat_updated_at": hb_col.get("updated_at"),
            "heartbeat_min_interval_s": hb_col.get("min_interval_s"),
            "heartbeat_min_observed_interval_s": hb_col.get("min_observed_interval_s"),
            "queue_status_counts": q_status,
            "queue_pending_by_kind_top": sorted(q_kind_pend.items(), key=lambda x: -x[1])[:12],
        },
    }
    # Also explicit msg_reply_refresh pending count
    try:
        dash["reply_completeness"]["msg_reply_refresh_pending_in_queue_count"] = next(v for k, v in q_kind_pend.items() if k == "msg_reply_refresh")
    except StopIteration:
        dash["reply_completeness"]["msg_reply_refresh_pending_in_queue_count"] = 0
    return dash


def write_dashboard_atomic(work: Path, dash: dict) -> Path:
    out_p = work / "RUN_STATUS_DASHBOARD.json"
    tmp = work / "RUN_STATUS_DASHBOARD.json.tmp"
    tmp.write_text(json.dumps(dash, ensure_ascii=False, indent=2), encoding="utf-8")
    os.replace(str(tmp), str(out_p))
    hp = work / "run_status_history.jsonl"
    with hp.open("a", encoding="utf-8") as f:
        f.write(json.dumps({
            "at": dash["snapshot_at_utc"],
            "clean_online": dash["new_appeals_online"]["clean_online_new_candidates_current"],
            "new_1h": dash["new_appeals_online"]["new_online_candidates_last_1h"],
            "reply_rate_pct": dash["reply_completeness"]["online_clean_reply_rate_pct"],
            "effective_sources": dash["sources"]["effective_collecting_sources_count"],
            "last_http_200": dash["last_successful_collection"]["last_http_200_wire_at_utc"],
        }, ensure_ascii=False) + "\n")
    try:
        lines = hp.read_text(encoding="utf-8").splitlines()
        if len(lines) > 6000:
            tmp_h = work / "run_status_history.jsonl.tmp"
            tmp_h.write_text("\n".join(lines[-4000:]) + "\n", encoding="utf-8")
            os.replace(str(tmp_h), str(hp))
    except Exception:
        pass
    return out_p


def main() -> None:
    try:
        os.nice(19)
    except Exception:
        pass
    stop_flag = {"stop": False}

    def on_term(signum, frame):
        stop_flag["stop"] = True

    signal.signal(signal.SIGTERM, on_term)
    signal.signal(signal.SIGINT, on_term)
    WORK.mkdir(parents=True, exist_ok=True)
    db_path = WORK / "crawl_state.sqlite"
    while not stop_flag["stop"] and not STOP_FILE.exists():
        try:
            dash = compute_dashboard(db_path, WORK)
            write_dashboard_atomic(WORK, dash)
        except Exception as e:
            (WORK / "RUN_STATUS_REPORTER_ERROR.txt").write_text(f"{utc_iso()} {type(e).__name__}: {str(e)[:200]}", encoding="utf-8")
        end = time.monotonic() + INTERVAL_S
        while not stop_flag["stop"] and not STOP_FILE.exists() and time.monotonic() < end:
            time.sleep(1.0)


if __name__ == "__main__":
    main()
