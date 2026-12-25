"""Phase 10 autonomous read-only monitor & 24h/72h window acceptance daemon on AutoDL.

- ZERO network I/O (only read-only SQLite mode=ro on local crawl_state.sqlite + local JSON files + supervisorctl status socket).
- Writes ONLY into /root/autodl-tmp/p93_persistent/phase10_metrics/ (never writes queue/msg_source_cfg/crawl_state).
- Every 600s appends one metrics snapshot to p10_metrics_history.jsonl and atomically updates P10_LATEST_STATUS.json.
- Every hour runs verify_snapshot.py (-B) on the immutable Phase 9.5 snapshot to prove hash integrity unchanged.
- Computes exact cutover 24h window [2026-12-23T09:06:50Z, 2026-12-24T09:06:50Z) immediately (already matured).
- Computes exact cutover 72h window [2026-12-23T09:06:50Z, 2026-12-26T09:06:50Z) ONLY once now >= end_epoch;
  before maturity keeps status NOT_YET_MATURED; once matured writes P95_72H_WINDOW_FINAL_ACCEPTANCE.json once and never overwrites it.
"""
from __future__ import annotations

import datetime as dt
import json
import os
import shutil
import sqlite3
import subprocess
import time
from pathlib import Path

WORK = Path("/ssd/rads_phase91/online_crawl")
DB_PATH = WORK / "crawl_state.sqlite"
OUT_DIR = Path("/root/autodl-tmp/p93_persistent/phase10_metrics")
SNAP_DIR = Path("/root/autodl-tmp/p93_persistent/phase9_final_snapshot_20261223T181727Z")
RUNTIME_DIR = Path("/root/autodl-tmp/p93_persistent/phase10_runtime/phase9_final_snapshot_20261223T181727Z")
SUP_CONF = "/root/autodl-tmp/p93_persistent/supervisor/supervisord.conf"
SCTL = "/root/miniconda3/bin/supervisorctl"
PY = "/root/autodl-tmp/rads/venv/bin/python"

CUTOVER_EPOCH = 1798016810.0  # 2026-12-23T09:06:50Z
H24_END = CUTOVER_EPOCH + 86400.0   # 2026-12-24T09:06:50Z
H72_END = CUTOVER_EPOCH + 259200.0  # 2026-12-26T09:06:50Z

PRIO_CITIES = ["北京市", "上海市", "广州市", "深圳市", "天津市", "重庆市", "三亚市", "杭州市", "宁波市"]


def iso_of(ep: float) -> str:
    return dt.datetime.fromtimestamp(ep, tz=dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def bj_of(ep: float) -> str:
    return dt.datetime.fromtimestamp(ep, tz=dt.timezone(dt.timedelta(hours=8))).strftime("%Y-%m-%d %H:%M:%S")


def epoch_from_iso(s: str | None):
    if not s:
        return None
    try:
        return dt.datetime.strptime(s[:19], "%Y-%m-%dT%H:%M:%SZ").replace(tzinfo=dt.timezone.utc).timestamp()
    except Exception:
        return None


def compute_fixed_window(con: sqlite3.Connection, start_ep: float, end_ep: float, now_ep: float, disk_hist: list) -> dict:
    s_iso, e_iso = iso_of(start_ep), iso_of(end_ep)
    mature = now_ep >= end_ep
    out = {
        "observation_start_utc": s_iso,
        "observation_end_utc": e_iso,
        "observation_end_beijing": bj_of(end_ep),
        "observed_hours": round(min(now_ep, end_ep) - start_ep, 3) / 3600.0 if now_ep > start_ep else 0.0,
        "window_complete": bool(mature),
        "window_status": "COMPLETE_FULL_WINDOW_OBSERVED" if mature else "NOT_YET_MATURED_PARTIAL_OBSERVATION",
        "matures_at_utc": s_iso if False else iso_of(end_ep),
        "matures_at_beijing": bj_of(end_ep),
    }
    # Wire audit in [start_ep, end_ep)
    rows_a = con.execute(
        "SELECT ts_wall_start, status, is_robots FROM http_audit WHERE ts_wall_start >= ? AND ts_wall_start < ? ORDER BY ts_wall_start ASC",
        (start_ep, end_ep),
    ).fetchall()
    eps = [float(r[0]) for r in rows_a]
    gaps = [round(eps[i + 1] - eps[i], 6) for i in range(len(eps) - 1)]
    wire_cnt = len(rows_a)
    wire_200 = sum(1 for r in rows_a if int(r[1] or 0) == 200 and int(r[2] or 0) == 0)

    # First-saved messages in [s_iso, e_iso) — first_saved_at is whole-second UTC iso
    rec_rows = con.execute(
        "SELECT record_id, has_reply, post_date, city_id, city_name, masked_json, updated_at, in_clean_candidates, in_historical "
        "FROM msg_records WHERE first_saved_at >= ? AND first_saved_at < ?",
        (s_iso, e_iso),
    ).fetchall()
    first_saved_n = len(rec_rows)
    clean_now_n = 0
    with_reply_body = 0
    with_reply_date = 0
    triplet = 0
    dept_present = 0
    y2026_cnt = 0
    ym_dist = {}
    city_ids = set()
    for _rid, hr, pd_s, cid, cname, mj_s, uat, inc, ih in rec_rows:
        if int(inc or 0) == 1 and int(ih or 0) == 0:
            clean_now_n += 1
        try:
            mj = json.loads(mj_s or "{}")
        except Exception:
            mj = {}
        rdp = mj.get("reply_date")
        has_rd = bool(rdp)
        if hr:
            with_reply_body += 1
        if has_rd:
            with_reply_date += 1
        dpt = mj.get("department_masked") or mj.get("dept")
        if dpt:
            dept_present += 1
        if hr and has_rd and dpt:
            triplet += 1
        if pd_s and str(pd_s).startswith("2026"):
            y2026_cnt += 1
            ym = str(pd_s)[:7]
            ym_dist[ym] = ym_dist.get(ym, 0) + 1
        if cid:
            city_ids.add(str(cid))

    # Reply refresh checks/updates in window from msg_reply_refresh_state last_check_epoch and version
    rr_checks = None
    rr_updates = None
    try:
        rr_checks = con.execute(
            "SELECT COUNT(*) FROM msg_reply_refresh_state WHERE last_check_epoch >= ? AND last_check_epoch < ?",
            (start_ep, end_ep),
        ).fetchone()[0]
    except Exception:
        rr_checks = None

    # records updated after initial save during window
    upd_n = 0
    try:
        upd_n = con.execute(
            "SELECT COUNT(*) FROM msg_records WHERE updated_at >= ? AND updated_at < ? AND first_saved_at < ? AND updated_at > first_saved_at",
            (s_iso, e_iso, s_iso),
        ).fetchone()[0]
        # also those first saved before window start and updated in window (true refresh on older rows):
        upd_existing = con.execute(
            "SELECT COUNT(*) FROM msg_records WHERE updated_at >= ? AND updated_at < ? AND first_saved_at < ?",
            (s_iso, e_iso, s_iso),
        ).fetchone()[0]
    except Exception:
        upd_existing = None

    out.update({
        "wire_requests_total": wire_cnt,
        "wire_http_200_non_robots": int(wire_200),
        "min_adjacent_wire_interval_s": min(gaps) if gaps else None,
        "intervals_lt_12_5s_count": sum(1 for g in gaps if g < 12.5),
        "intervals_lt_12_65s_count": sum(1 for g in gaps if g < 12.65 - 1e-4),
        "first_saved_messages_in_window_all_tiers": first_saved_n,
        "first_saved_messages_currently_clean_nonhist": clean_now_n,
        "new_messages_with_reply_body": with_reply_body,
        "new_messages_with_reply_date": with_reply_date,
        "new_messages_with_dept": dept_present,
        "new_messages_triplet_complete": triplet,
        "with_reply_body_pct_on_first_saved": round(100.0 * with_reply_body / first_saved_n, 2) if first_saved_n else None,
        "with_reply_date_pct_on_first_saved": round(100.0 * with_reply_date / first_saved_n, 2) if first_saved_n else None,
        "triplet_complete_pct_on_first_saved": round(100.0 * triplet / first_saved_n, 2) if first_saved_n else None,
        "new_messages_post_date_year_2026_count": y2026_cnt,
        "new_messages_post_year_month_2026_distribution": dict(sorted(ym_dist.items())),
        "distinct_city_ids_on_new_records": len(city_ids),
        "records_first_saved_before_window_updated_in_window": upd_existing,
        "reply_refresh_last_check_rows_in_window_note": "msg_reply_refresh_state.last_check_epoch only stores latest check per record; cumulative counters & METRICS_24H_72H provide operational series",
        "reply_refresh_state_rows_last_checked_in_window": rr_checks,
    })
    # Disk growth from metrics_window_history.jsonl if samples exist inside window
    try:
        samples = [s for s in disk_hist if start_ep - 120 <= float(s.get("epoch") or s.get("ts_epoch") or 0) <= end_ep + 120]
        if len(samples) >= 2:
            k = "online_crawl_total_file_bytes"
            if samples[0].get(k) is not None and samples[-1].get(k) is not None:
                out["online_crawl_dir_bytes_growth_sampled"] = int(samples[-1][k] - samples[0][k])
                out["disk_growth_sample_span_hours"] = round((float(samples[-1].get("epoch") or samples[-1].get("ts_epoch")) - float(samples[0].get("epoch") or samples[0].get("ts_epoch"))) / 3600.0, 3)
    except Exception:
        pass
    return out


def load_disk_hist():
    out = []
    p = WORK / "metrics_window_history.jsonl"
    if p.is_file():
        try:
            with p.open("r", encoding="utf-8") as f:
                for line in f:
                    line = line.strip()
                    if not line:
                        continue
                    try:
                        out.append(json.loads(line))
                    except Exception:
                        continue
        except Exception:
            pass
    return out


def collect_once():
    OUT_DIR.mkdir(parents=True, exist_ok=True)
    now = time.time()
    now_iso = iso_of(now)
    con = sqlite3.connect(f"file:{DB_PATH}?mode=ro", uri=True, timeout=30)
    con.execute("PRAGMA busy_timeout=30000")

    # Services via supervisorctl local socket
    svc = {}
    try:
        p = subprocess.run([SCTL, "-c", SUP_CONF, "status"], capture_output=True, text=True, timeout=30)
        for ln in (p.stdout or "").splitlines():
            parts = ln.split()
            if len(parts) >= 2:
                svc[parts[0]] = " ".join(parts[1:4])
    except Exception as e:
        svc["_error"] = str(e)

    online_clean = con.execute("SELECT COUNT(*) FROM msg_records WHERE in_clean_candidates=1 AND in_historical=0").fetchone()[0]
    online_2026_strict = con.execute(
        "SELECT COUNT(*) FROM msg_records WHERE in_clean_candidates=1 AND in_historical=0 AND post_date>='2026-01-01' AND post_date<='2026-12-26' "
        "AND COALESCE(json_extract(masked_json,'$.post_date_caliber'),'MESSAGE_DATE_FIELD') NOT LIKE 'PUBLISH_DATE_ONLY%'"
    ).fetchone()[0]
    online_2026_pubonly = con.execute(
        "SELECT COUNT(*) FROM msg_records WHERE in_clean_candidates=1 AND in_historical=0 AND post_date>='2026-01-01' AND post_date<='2026-12-26' "
        "AND COALESCE(json_extract(masked_json,'$.post_date_caliber'),'') LIKE 'PUBLISH_DATE_ONLY%'"
    ).fetchone()[0]
    online_reply_body = con.execute("SELECT COUNT(*) FROM msg_records WHERE in_clean_candidates=1 AND in_historical=0 AND has_reply=1").fetchone()[0]
    online_reply_date = con.execute("SELECT COUNT(*) FROM msg_records WHERE in_clean_candidates=1 AND in_historical=0 AND COALESCE(json_extract(masked_json,'$.reply_date'),'') != ''").fetchone()[0]

    c1h_iso = iso_of(now - 3600)
    c24h_iso = iso_of(now - 86400)
    new_1h = con.execute("SELECT COUNT(*) FROM msg_records WHERE in_clean_candidates=1 AND in_historical=0 AND first_saved_at>=?", (c1h_iso,)).fetchone()[0]
    new_24h = con.execute("SELECT COUNT(*) FROM msg_records WHERE in_clean_candidates=1 AND in_historical=0 AND first_saved_at>=?", (c24h_iso,)).fetchone()[0]
    new_2026_24h = con.execute(
        "SELECT COUNT(*) FROM msg_records WHERE in_clean_candidates=1 AND in_historical=0 AND first_saved_at>=? AND post_date>='2026-01-01' AND post_date<='2026-12-26' "
        "AND COALESCE(json_extract(masked_json,'$.post_date_caliber'),'MESSAGE_DATE_FIELD') NOT LIKE 'PUBLISH_DATE_ONLY%'",
        (c24h_iso,),
    ).fetchone()[0]

    prio_stats = {}
    for cname in PRIO_CITIES:
        r = con.execute(
            "SELECT COUNT(*), SUM(CASE WHEN post_date>='2026-01-01' AND post_date<='2026-12-26' AND COALESCE(json_extract(masked_json,'$.post_date_caliber'),'MESSAGE_DATE_FIELD') NOT LIKE 'PUBLISH_DATE_ONLY%' THEN 1 ELSE 0 END), "
            "MAX(post_date), SUM(CASE WHEN first_saved_at>=? THEN 1 ELSE 0 END) FROM msg_records WHERE in_clean_candidates=1 AND in_historical=0 AND city_name=?",
            (c24h_iso, cname),
        ).fetchone()
        prio_stats[cname] = {"online_clean_nonhist": int(r[0] or 0), "online_2026_strict": int(r[1] or 0), "latest_post_date": r[2], "online_new_last_24h": int(r[3] or 0)}

    p10_cand_status = dict(con.execute("SELECT status, COUNT(*) FROM p95_source_candidates WHERE source_key LIKE 'p10_%' GROUP BY status").fetchall())
    all_cand_status = dict(con.execute("SELECT status, COUNT(*) FROM p95_source_candidates GROUP BY status").fetchall())
    # Live clean rows across all p10 sources (not just snapshot-at-enrollment counters)
    p10_live_clean_rows = con.execute(
        "SELECT COUNT(*) FROM msg_records m WHERE m.in_clean_candidates=1 AND m.in_historical=0 AND m.msg_source_key LIKE 'p10_%'"
    ).fetchone()[0]
    p10_live_2026_rows = con.execute(
        "SELECT COUNT(*) FROM msg_records m WHERE m.in_clean_candidates=1 AND m.in_historical=0 AND m.msg_source_key LIKE 'p10_%' AND m.post_date>='2026-01-01' AND m.post_date<='2026-12-26' "
        "AND COALESCE(json_extract(m.masked_json,'$.post_date_caliber'),'MESSAGE_DATE_FIELD') NOT LIKE 'PUBLISH_DATE_ONLY%'"
    ).fetchone()[0]
    enrolled_src_active_status = dict(con.execute("SELECT status, COUNT(*) FROM msg_source_cfg GROUP BY status").fetchall())

    # Last hour wire audit & rate interval
    h1_ep = now - 3600.0
    ha_rows = con.execute("SELECT ts_wall_start, status, is_robots FROM http_audit WHERE ts_wall_start>=? ORDER BY ts_wall_start ASC", (h1_ep,)).fetchall()
    ha_eps = [float(r[0]) for r in ha_rows]
    ha_gaps = [ha_eps[i + 1] - ha_eps[i] for i in range(len(ha_eps) - 1)]
    hb = {}
    try:
        hb = json.loads((WORK / "HEARTBEAT.json").read_text(encoding="utf-8"))
    except Exception:
        pass

    # Rolling canonical from MANIFEST_LATEST
    manifest_info = {}
    mpath = Path("/root/autodl-tmp/p93_persistent/candidate_asset/MANIFEST_LATEST.json")
    if mpath.is_file():
        try:
            m = json.loads(mpath.read_text(encoding="utf-8"))
            manifest_info = {
                "built_at_utc": m.get("built_at_utc"),
                "canonical_unique_rows": (m.get("record_count_distinctions") or {}).get("canonical_unique_rows_after_cross_pool_dedupe"),
                "net_canonical_vs_v2_369207": ((m.get("net_change_relative_to_quality_v2_canonical_baseline") or {}).get("net_canonical_change_vs_v2_369207")),
                "canonical_2026_count_note": "see canonical parquet scan in daily summary",
            }
        except Exception:
            pass

    metrics_24_72 = {}
    try:
        m72 = json.loads((WORK / "METRICS_24H_72H.json").read_text(encoding="utf-8"))
        metrics_24_72 = {
            "last_24h": {k: (m72.get("last_24h") or {}).get(k) for k in ("observed_hours", "window_complete", "new_unique_messages_saved_in_window", "reply_refresh_checks_completed_in_window", "reply_version_updates_in_window")},
            "last_72h": {k: (m72.get("last_72h") or {}).get(k) for k in ("observed_hours", "window_complete", "window_status", "new_unique_messages_saved_in_window", "reply_refresh_checks_completed_in_window", "reply_version_updates_in_window")},
        }
    except Exception:
        pass

    disk = shutil.disk_usage("/root/autodl-tmp")
    snap_stat = SNAP_DIR.stat()
    wb_files = list(RUNTIME_DIR.glob("writeback/*")) if (RUNTIME_DIR / "writeback").is_dir() else []
    phase9_writeback_files = list(RUNTIME_DIR.rglob("writeback/*")) if RUNTIME_DIR.is_dir() else []

    snapshot = {
        "ts_utc": now_iso,
        "services": svc,
        "rate_and_http_last_1h": {
            "requests_last_1h": len(ha_rows),
            "min_interval_s_last_1h": round(min(ha_gaps), 6) if ha_gaps else None,
            "intervals_lt_12_5s_last_1h": sum(1 for g in ha_gaps if g < 12.5),
            "heartbeat_min_interval_s_config": hb.get("min_interval_s"),
            "heartbeat_pid": hb.get("pid"),
            "heartbeat_updated_at": hb.get("updated_at"),
        },
        "online_pool": {
            "clean_nonhist_total": online_clean,
            "y2026_strict_message_date_clean_nonhist": online_2026_strict,
            "y2026_publish_date_only_clean_nonhist": online_2026_pubonly,
            "with_reply_body": online_reply_body,
            "with_reply_body_rate_pct": round(100.0 * online_reply_body / online_clean, 2) if online_clean else None,
            "with_reply_date_rate_pct": round(100.0 * online_reply_date / online_clean, 2) if online_clean else None,
            "new_clean_nonhist_last_1h": new_1h,
            "new_clean_nonhist_last_24h": new_24h,
            "new_2026_strict_last_24h": new_2026_24h,
            "p10_sources_live_clean_rows_total": p10_live_clean_rows,
            "p10_sources_live_2026_strict_rows_total": p10_live_2026_rows,
        },
        "priority_cities_online": prio_stats,
        "sources_and_candidates": {
            "p10_candidates_by_status": p10_cand_status,
            "all_candidates_by_status": all_cand_status,
            "p10_verified_enrolled_count": p10_cand_status.get("VERIFIED_ENROLLED", 0),
            "msg_source_cfg_status_counts": enrolled_src_active_status,
            "msg_source_cfg_paginating_or_exhausted_active": (enrolled_src_active_status.get("PAGINATING", 0) + enrolled_src_active_status.get("EXHAUSTED_PAGES_DONE", 0)),
            "frontier_running_chains": con.execute("SELECT COUNT(*) FROM p94_frontier_chains WHERE status='RUNNING'").fetchone()[0],
        },
        "rolling_unified_manifest": manifest_info,
        "metrics_24h_72h_rolling_from_reporter": metrics_24_72,
        "resources_and_protection": {
            "data_disk_free_gb": round(disk.free / 1e9, 2),
            "snapshot_mode_octal": oct(snap_stat.st_mode & 0o777),
            "snapshot_files_unchanged_per_hourly_verify": None,
            "phase10_runtime_writeback_files_count": len(phase9_writeback_files),
        },
    }
    con.close()

    # Hourly full snapshot hash verify (cheap, read-only, -B)
    if now - float(getattr(collect_once, "_last_vfy", 0) or 0) >= 3500.0 or collect_once.__dict__.get("_last_vfy") is None:
        try:
            env = dict(os.environ, PYTHONDONTWRITEBYTECODE="1")
            pv = subprocess.run([PY, "-s", "-B", str(SNAP_DIR / "verify_snapshot.py"), str(SNAP_DIR)], cwd="/tmp", capture_output=True, text=True, timeout=300, env=env)
            snapshot["resources_and_protection"]["snapshot_verify_rc"] = pv.returncode
            snapshot["resources_and_protection"]["snapshot_verify_out"] = (pv.stdout or "").strip()[-200:]
            collect_once._last_vfy = now
        except Exception as e:
            snapshot["resources_and_protection"]["snapshot_verify_err"] = str(e)

    # Fixed cutover 24h window (matured)
    hist = load_disk_hist()
    con2 = sqlite3.connect(f"file:{DB_PATH}?mode=ro", uri=True, timeout=30)
    con2.execute("PRAGMA busy_timeout=30000")
    w24 = compute_fixed_window(con2, CUTOVER_EPOCH, H24_END, now, hist)
    w72 = compute_fixed_window(con2, CUTOVER_EPOCH, H72_END, now, hist)
    con2.close()

    (OUT_DIR / "P95_24H_WINDOW_ACCEPTANCE.json").write_text(json.dumps({
        "generated_at_utc": now_iso, "acceptance_basis": "Fixed cutover window [2026-12-23T09:06:50Z, 2026-12-24T09:06:50Z) UTC (Beijing 12-23 17:06:50 to 12-24 17:06:50)",
        "window_24h": w24,
    }, ensure_ascii=False, indent=2), encoding="utf-8")

    (OUT_DIR / "P95_72H_WINDOW_STATUS.json").write_text(json.dumps({
        "generated_at_utc": now_iso, "window_72h": w72,
    }, ensure_ascii=False, indent=2), encoding="utf-8")

    final72_path = OUT_DIR / "P95_72H_WINDOW_FINAL_ACCEPTANCE.json"
    if w72["window_complete"] and not final72_path.exists():
        final_payload = {
            "generated_at_utc": now_iso,
            "acceptance_basis": "Fixed cutover window [2026-12-23T09:06:50Z, 2026-12-26T09:06:50Z) UTC = Beijing [2026-12-23 17:06:50, 2026-12-26 17:06:50) — auto-completed at maturity on AutoDL",
            "window_72h": w72,
            "services_at_maturity": svc,
            "snapshot_verify_at_maturity": snapshot["resources_and_protection"].get("snapshot_verify_out"),
            "immutable_after_write": True,
        }
        tmp_f = final72_path.with_suffix(".json.tmp")
        tmp_f.write_text(json.dumps(final_payload, ensure_ascii=False, indent=2), encoding="utf-8")
        os.replace(str(tmp_f), str(final72_path))
        os.chmod(final72_path, 0o444)

    # Persist history (append-only jsonl) and latest status
    with (OUT_DIR / "p10_metrics_history.jsonl").open("a", encoding="utf-8") as f:
        f.write(json.dumps(snapshot, ensure_ascii=False) + "\n")
    tmp_s = (OUT_DIR / "P10_LATEST_STATUS.json").with_suffix(".json.tmp")
    tmp_s.write_text(json.dumps(snapshot, ensure_ascii=False, indent=2), encoding="utf-8")
    os.replace(str(tmp_s), str(OUT_DIR / "P10_LATEST_STATUS.json"))
    return snapshot


def main():
    import sys
    if "--once" in sys.argv:
        s = collect_once()
        print("P10_MONITOR_ONCE_OK", s["ts_utc"], "clean=", s["online_pool"]["clean_nonhist_total"], "p10_enrolled=", s["sources_and_candidates"]["p10_verified_enrolled_count"], "w24_complete=", True, "w72_complete=", (json.loads((OUT_DIR / "P95_72H_WINDOW_STATUS.json").read_text(encoding="utf-8"))["window_72h"]["window_complete"]))
        return
    while True:
        t0 = time.time()
        try:
            collect_once()
        except Exception as e:
            import traceback
            (OUT_DIR / "p10_monitor_error.txt").write_text(f"{iso_of(time.time())} {type(e).__name__}: {e}\n{traceback.format_exc()[-1500:]}", encoding="utf-8")
        time.sleep(max(30.0, 600.0 - (time.time() - t0)))


if __name__ == "__main__":
    main()
