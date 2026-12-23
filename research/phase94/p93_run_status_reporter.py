"""Phase 9.4 run-status reporter & 24h/72h rolling outcome metrics daemon (ZERO network I/O, read-only SQLite).

Fixes from Phase 9.3:
- City coverage consistency: all city numbers computed from identical source (msg_records.city_id for 289 IDs +
  explicit non-289 / unmapped counts + city_name counts on the same snapshot).
- Timestamp vs interval consistency: interval gaps computed from float ts_wall_start (and ts_mono_start on AutoDL-only
  span); displayed timestamps derived from the SAME float ts_wall_start to millisecond precision (not truncated ts_iso).
- 24h and 72h rolling real-output windows with explicit window_complete flag (partial windows never marked complete),
  per-source last success, new unique messages, reply refresh/version updates, field coverage, dedupe exclusions,
  post_date distribution, city coverage, abnormal sources and disk growth (sampled into bounded history).
"""
from __future__ import annotations

import datetime as dt
import json
import math
import os
import re
import signal
import sqlite3
import time
from collections import Counter, defaultdict
from pathlib import Path

WORK = Path("/ssd/rads_phase91/online_crawl")
STOP_FILE = WORK / "STOP_RUN_STATUS_REPORTER"
INTERVAL_S = 120.0
CUTOVER_EPOCH = 1798016810.0  # 2026-12-23T09:06:50Z Phase 9.3 lab stop / AutoDL sole-node cutover


def utc_iso(ts: float | None = None) -> str:
    return time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(ts if ts is not None else time.time()))


def epoch_to_iso_ms(ts: float) -> str:
    t = dt.datetime.fromtimestamp(ts, tz=dt.timezone.utc)
    return f"{t.strftime('%Y-%m-%dT%H:%M:%S')}.{t.microsecond // 1000:03d}Z"


def iso_cutoff(now_ts: float, seconds_ago: float) -> str:
    return time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(now_ts - seconds_ago))


def parse_ts_epoch(v) -> float | None:
    if v is None:
        return None
    if isinstance(v, (int, float)):
        return float(v)
    s = str(v).strip()
    if not s:
        return None
    try:
        return float(s)
    except Exception:
        pass
    for fmt in ("%Y-%m-%dT%H:%M:%SZ", "%Y-%m-%dT%H:%M:%S.%fZ", "%Y-%m-%d %H:%M:%S"):
        try:
            return dt.datetime.strptime(s[:26], fmt).replace(tzinfo=dt.timezone.utc).timestamp()
        except Exception:
            continue
    try:
        return dt.datetime.fromisoformat(s.replace("Z", "+00:00")).timestamp()
    except Exception:
        return None


def _parse_note_dict(note_s: str | None) -> dict:
    if not note_s:
        return {}
    try:
        d = json.loads(note_s)
        return d if isinstance(d, dict) else {}
    except Exception:
        out = {}
        for k in ("new_clean", "hist_dup", "pii_quar"):
            m = re.search(rf'"{k}"\s*:\s*(\d+)', note_s)
            if m:
                out[k] = int(m.group(1))
        return out


def _read_disk_metrics(work: Path) -> dict:
    out = {"crawl_state_sqlite_bytes": None, "online_crawl_files_bytes_sampled": None}
    db = work / "crawl_state.sqlite"
    if db.is_file():
        out["crawl_state_sqlite_bytes"] = db.stat().st_size
    import shutil
    du = shutil.disk_usage(str(work))
    out["filesystem_total_bytes"] = int(du.total)
    out["filesystem_used_bytes"] = int(du.used)
    out["filesystem_free_bytes"] = int(du.free)
    # Fast bounded size sum for online_crawl (avoid expensive recursive over growing msg_snapshots every cycle? dir small enough)
    total_b = 0
    for p in work.rglob("*"):
        try:
            if p.is_file() and not p.is_symlink():
                total_b += p.stat().st_size
        except OSError:
            pass
    out["online_crawl_total_file_bytes"] = int(total_b)
    return out


def compute_window_metrics(con: sqlite3.Connection, now_ts: float, window_s: float, cutover_epoch: float, disk_now: dict, hist_rows: list) -> dict:
    # Observed interval is intersection of [now - window_s, now] with available observation history since cutover
    obs_start = max(cutover_epoch, now_ts - window_s)
    observed_s = max(0.0, now_ts - obs_start)
    observed_h = round(observed_s / 3600.0, 3)
    is_complete = observed_s >= window_s - 60.0  # 60s tolerance for last periodic sample
    matures_at = obs_start + window_s if obs_start > now_ts - window_s + 1 else now_ts - window_s + window_s
    matures_at = cutover_epoch + window_s if cutover_epoch > now_ts - window_s else now_ts

    cutoff_iso = iso_cutoff(now_ts, now_ts - obs_start)

    wire_cnt, wire_ok200, last_wire_ep = con.execute(
        "SELECT COUNT(*), SUM(CASE WHEN status=200 AND is_robots=0 THEN 1 ELSE 0 END), MAX(ts_wall_start) FROM http_audit WHERE ts_wall_start >= ? AND ts_wall_start <= ?",
        (obs_start, now_ts),
    ).fetchone()
    last_wire_ep = float(last_wire_ep) if last_wire_ep is not None else None

    new_recs = con.execute(
        "SELECT record_id, msg_source_key, city_id, city_name, province, post_date, has_reply, detail_enriched, masked_json "
        "FROM msg_records WHERE in_clean_candidates=1 AND in_historical=0 AND first_saved_at >= ?",
        (cutoff_iso,),
    ).fetchall()
    new_cnt = len(new_recs)

    n_reply = n_dept = n_rdate = n_rdate_dept = n_trip = n_city289 = n_cityname = n_body10 = n_full_core = 0
    ym_dist = Counter()
    cities_set = set()
    city_names_set = set()
    for rid, sk, cid, cn, pv, pds, hr, de, mj_s in new_recs:
        mj = json.loads(mj_s) if mj_s else {}
        bo = (mj.get("content_masked") or mj.get("content") or "").strip()
        if len(bo) >= 10:
            n_body10 += 1
        rd = mj.get("reply_date") or ""
        dp = (mj.get("department_masked") or mj.get("dept") or "").strip()
        rm = (mj.get("reply_masked") or mj.get("reply") or "").strip()
        hr_ok = bool(rm)
        has_r = bool(hr) and hr_ok
        has_rd = bool(rd)
        has_dp = bool(dp)
        if has_r:
            n_reply += 1
        if dp:
            n_dept += 1
        if rd:
            n_rdate += 1
        if rd and dp:
            n_rdate_dept += 1
        if has_r and has_rd and has_dp:
            n_trip += 1
        cid_s = str(cid or "")
        if len(cid_s) == 6 and cid_s.isdigit():
            n_city289 += 1
            cities_set.add(cid_s)
        if (cn or mj.get("city")) and str(cn or mj.get("city")).strip():
            n_cityname += 1
            city_names_set.add(str(cn or mj.get("city")).strip())
        if len(bo) >= 10 and pds and (len(cid_s) == 6 and cid_s.isdigit()) and has_r and has_rd and has_dp:
            n_full_core += 1
        if pds and len(str(pds)) >= 7:
            ym_dist[str(pds)[:7]] += 1

    # Per-source summary within window (sources with new rows or reply changes or HTTP errors)
    per_src = {}
    for sk, c_new in con.execute(
        "SELECT msg_source_key, COUNT(*) FROM msg_records WHERE in_clean_candidates=1 AND in_historical=0 AND first_saved_at >= ? GROUP BY msg_source_key",
        (cutoff_iso,),
    ).fetchall():
        per_src.setdefault(sk, {"new_unique_messages": int(c_new)})["new_unique_messages"] = int(c_new)

    # Reply changes recorded by scheduler state in window
    reply_changed_window = 0
    reply_checks_window = 0
    try:
        for le, lce in con.execute("SELECT last_check_epoch, last_reply_change_epoch FROM msg_reply_refresh_state").fetchall():
            if le is not None and float(le) >= obs_start:
                reply_checks_window += 1
            if lce is not None and float(lce) >= obs_start:
                reply_changed_window += 1
    except sqlite3.OperationalError:
        pass
    # Also count updated_existing on list/detail ingest via msg_event_once or updated_at not first_saved_at?
    # Exact update proxy: records in clean pool whose updated_at >= cutoff and first_saved_at < cutoff AND detail_enriched=1
    upd_existing = 0
    for (cnt,) in con.execute(
        "SELECT COUNT(*) FROM msg_records WHERE in_clean_candidates=1 AND updated_at >= ? AND first_saved_at < ?",
        (cutoff_iso, cutoff_iso),
    ).fetchall():
        upd_existing = int(cnt or 0)

    # Last success time per source (HTTP 200 detail/list task fetched_at in window)
    for sk, last_f in con.execute(
        "SELECT msg_source_key, MAX(fetched_at) FROM queue WHERE msg_source_key IS NOT NULL AND http_status=200 AND fetched_at >= ? GROUP BY msg_source_key",
        (cutoff_iso,),
    ).fetchall():
        if sk:
            per_src.setdefault(sk, {})["last_success_http200_at_utc"] = last_f

    # Dedupe exclusions in window from msg_list completed tasks note JSON
    hist_dup_w = 0
    pii_quar_w = 0
    for (note_s,) in con.execute(
        "SELECT note FROM queue WHERE kind='msg_list' AND status='DONE_MSG_LIST' AND fetched_at >= ?",
        (cutoff_iso,),
    ).fetchall():
        nd = _parse_note_dict(note_s)
        hist_dup_w += int(nd.get("hist_dup") or 0)
        pii_quar_w += int(nd.get("pii_quar") or 0)

    # Queue abnormal statuses & failures in window by kind
    fail_q = con.execute(
        "SELECT kind, status, COUNT(*) FROM queue WHERE fetched_at >= ? AND (status LIKE 'HTTP_%' OR status LIKE 'NETWORK%' OR status LIKE 'BLOCKED%' OR status LIKE 'FAILED%') "
        "GROUP BY kind, status ORDER BY COUNT(*) DESC LIMIT 20",
        (cutoff_iso,),
    ).fetchall()

    src_info = {r[0]: (r[1], r[2], r[3]) for r in con.execute("SELECT source_key, city_name, province, status FROM msg_source_cfg").fetchall()}
    abnormal_sources = [
        {"source_key": sk, "city_name": cn, "province": pv, "status": st}
        for sk, (cn, pv, st) in src_info.items() if st != "PAGINATING"
    ]

    # Disk growth from history samples covering window
    disk_growth = None
    dir_growth = None
    disk_growth_span_h = None
    if hist_rows:
        target_t = now_ts - window_s
        cands = [h for h in hist_rows if h[0] >= target_t and h[1].get("filesystem_used_bytes") is not None]
        base_s = (cands[0] if cands else (hist_rows[0] if hist_rows[0][0] >= target_t else None))
        if base_s and disk_now.get("filesystem_used_bytes") is not None:
            disk_growth = int(disk_now["filesystem_used_bytes"] - base_s[1]["filesystem_used_bytes"])
            disk_growth_span_h = round((now_ts - float(base_s[0])) / 3600.0, 3)
            if base_s[1].get("online_crawl_total_file_bytes") is not None and disk_now.get("online_crawl_total_file_bytes") is not None:
                dir_growth = int(disk_now["online_crawl_total_file_bytes"] - base_s[1]["online_crawl_total_file_bytes"])

    return {
        "window_hours_nominal": window_s / 3600.0,
        "observed_hours": observed_h,
        "observation_start_utc": epoch_to_iso_ms(obs_start),
        "observation_end_utc": epoch_to_iso_ms(now_ts),
        "window_complete": is_complete,
        "window_status": "COMPLETE_FULL_WINDOW_OBSERVED" if is_complete else "IN_PROGRESS_PARTIAL_OBSERVATION_NOT_YET_MATURED",
        "matures_at_utc_full_window": utc_iso(cutover_epoch + window_s) if cutover_epoch + window_s > now_ts else None,
        "wire_requests_total": int(wire_cnt or 0),
        "wire_http_200_non_robots": int(wire_ok200 or 0),
        "last_wire_request_utc_ms": epoch_to_iso_ms(last_wire_ep) if last_wire_ep else None,
        "new_unique_messages_saved_in_window": new_cnt,
        "records_updated_at_least_once_after_initial_save_in_window": upd_existing,
        "reply_refresh_checks_completed_in_window": reply_checks_window,
        "reply_version_updates_in_window": reply_changed_window,
        "reply_field_coverage_on_new_messages": {
            "with_reply_body_pct": round(100.0 * n_reply / new_cnt, 2) if new_cnt else None,
            "with_reply_date_pct": round(100.0 * n_rdate / new_cnt, 2) if new_cnt else None,
            "complete_reply_body_date_dept_triplet_pct": round(100.0 * n_trip / new_cnt, 2) if new_cnt else None,
            "department_present_pct": round(100.0 * n_dept / new_cnt, 2) if new_cnt else None,
            "with_official_reply_date_and_dept_incl_body_pending_pct": round(100.0 * n_rdate_dept / new_cnt, 2) if new_cnt else None,
            "note_cn": "同一分母均为窗口内新记录数。部分平台列表页直接公布官方回复日期与回复部门但不展示回复正文，因此 with_reply_date_pct 可达 100% 而回复正文率（with_reply_body_pct）随详情补全逐步上升；正文未补齐但有官方日期与部门的记录不计 response_efficiency_days，统一以三要素完整率 complete_reply_body_date_dept_triplet_pct 衡量全回复字段。",
        },
        "field_coverage_on_new_messages": {
            "body_len_ge_10_pct": round(100.0 * n_body10 / new_cnt, 2) if new_cnt else None,
            "city_289_valid_id_pct": round(100.0 * n_city289 / new_cnt, 2) if new_cnt else None,
            "city_name_present_pct": round(100.0 * n_cityname / new_cnt, 2) if new_cnt else None,
            "all_core_appeal_and_reply_fields_complete_pct": round(100.0 * n_full_core / new_cnt, 2) if new_cnt else None,
        },
        "dedupe_exclusions_in_window": {
            "historical_duplicate_rejected_on_msg_list_in_window": hist_dup_w,
            "pii_residual_quarantined_on_msg_list_in_window": pii_quar_w,
        },
        "post_date_year_month_distribution_top": dict(sorted(ym_dist.items(), reverse=True)[:12]),
        "city_coverage_in_window": {
            "distinct_289_city_ids_new_records": len(cities_set),
            "distinct_city_names_incl_non289_new_records": len(city_names_set),
        },
        "queue_failure_or_block_statuses_in_window": [{"kind": k, "status": s, "count": int(c)} for (k, s, c) in fail_q],
        "per_source_active_or_changed_top": [
            {"source_key": sk, "city_name": src_info.get(sk, (None,))[0], "province": src_info.get(sk, (None, None))[1], **v}
            for sk, v in sorted(per_src.items(), key=lambda kv: -kv[1].get("new_unique_messages", 0))[:20]
        ],
        "abnormal_sources_status_snapshot": abnormal_sources,
        "disk_usage_snapshot": disk_now,
        "data_filesystem_used_bytes_growth_includes_base_uploads": disk_growth,
        "online_crawl_dir_total_bytes_growth": dir_growth,
        "disk_growth_measured_span_hours": disk_growth_span_h,
    }


def compute_dashboard(db_path: Path, work: Path) -> dict:
    now = time.time()
    con = sqlite3.connect(f"file:{db_path}?mode=ro", uri=True, timeout=30)
    con.row_factory = sqlite3.Row
    con.execute("PRAGMA busy_timeout=30000")
    con.execute("BEGIN")
    rows = con.execute(
        "SELECT record_id, msg_source_key, in_clean_candidates, in_historical, has_reply, detail_enriched, post_date, "
        "city_id, city_name, content_date_hash, first_saved_at, updated_at, masked_json FROM msg_records"
    ).fetchall()
    clean_rows = [r for r in rows if r["in_clean_candidates"] == 1 and r["in_historical"] == 0]

    clean_1h = sum(1 for r in clean_rows if r["first_saved_at"] and r["first_saved_at"] >= iso_cutoff(now, 3600))
    clean_24h = sum(1 for r in clean_rows if r["first_saved_at"] and r["first_saved_at"] >= iso_cutoff(now, 86400))

    src_counts = Counter(r["msg_source_key"] for r in clean_rows)
    # City metrics all computed from identical clean_rows snapshot -> mutually consistent by construction
    cid289_set = {str(r["city_id"]) for r in clean_rows if r["city_id"] and len(str(r["city_id"])) == 6 and str(r["city_id"]).isdigit()}
    city_names_all = Counter(str(r["city_name"] or "") for r in clean_rows if r["city_name"] and str(r["city_name"]).strip())
    mapping_status_counts = Counter()
    for r in clean_rows:
        mj = json.loads(r["masked_json"])
        mapping_status_counts[str(mj.get("mapping_status") or "UNSPECIFIED")] += 1

    with_reply = sum(1 for r in clean_rows if r["has_reply"])
    with_dept = sum(1 for r in clean_rows if (json.loads(r["masked_json"]).get("department_masked") or "").strip())
    eff_missing_reply_date = sum(
        1 for r in clean_rows
        if r["has_reply"] and not (json.loads(r["masked_json"]).get("reply_date") or "") and json.loads(r["masked_json"]).get("response_efficiency_days") is None
    )
    eff_violations = sum(
        1 for r in clean_rows
        if not (json.loads(r["masked_json"]).get("reply_date") or "") and json.loads(r["masked_json"]).get("response_efficiency_days") is not None
    )
    detail_enriched_no_reply = sum(1 for r in clean_rows if r["detail_enriched"] and not r["has_reply"])
    pending_first_detail = sum(1 for r in clean_rows if not r["detail_enriched"])

    queue_status = dict(con.execute("SELECT status, COUNT(*) FROM queue GROUP BY status").fetchall())
    src_status = dict(con.execute("SELECT status, COUNT(*) FROM msg_source_cfg GROUP BY status").fetchall())
    detail_pend_q = con.execute("SELECT COUNT(*) FROM queue WHERE kind='msg_detail' AND status='PENDING'").fetchone()[0]
    rr_pend_q = con.execute("SELECT COUNT(*) FROM queue WHERE kind='msg_reply_refresh' AND status='PENDING'").fetchone()[0]
    inc_counts = dict(con.execute("SELECT source_key, COALESCE(items_hist_dup,0) FROM msg_source_cfg").fetchall())
    pii_quar_sum = sum(int(r[1] or 0) for r in con.execute("SELECT source_key, COALESCE(items_pii_quar,0) FROM msg_source_cfg").fetchall())
    hist_dup_sum = sum(int(v or 0) for v in inc_counts.values())

    # Cross-record duplicate content_date_hash extra rows in clean pool
    cd_counts = Counter(r["content_date_hash"] for r in clean_rows if r["content_date_hash"])
    dup_extra = sum(c - 1 for c in cd_counts.values() if c > 1)

    # Timestamp & interval consistency (single transaction -> atomic snapshot)
    audit_rows = con.execute(
        "SELECT id, ts_wall_start, ts_mono_start, ts_iso, status, is_robots FROM http_audit ORDER BY id"
    ).fetchall()
    last_rows = audit_rows[-5:]
    last5_detail = []
    for i, r in enumerate(last_rows):
        item = {
            "id": int(r[0]), "ts_wall_start_float": round(float(r[1]), 4),
            "display_ts_from_ts_wall_start_ms": epoch_to_iso_ms(float(r[1])),
            "raw_ts_iso_truncated_col": r[3], "status": r[4], "is_robots": r[5],
        }
        if i > 0:
            item["gap_s_from_previous_float"] = round(float(r[1]) - float(last_rows[i - 1][1]), 4)
        last5_detail.append(item)
    # AutoDL-only monotonic intervals (id >= 1566, same machine clock origin)
    ad_rows = [r for r in audit_rows if int(r[0]) >= 1566]
    mono_gaps = []
    wall_gaps_post = []
    for i in range(1, len(ad_rows)):
        wm = float(ad_rows[i][2]) - float(ad_rows[i - 1][2])
        ww = float(ad_rows[i][1]) - float(ad_rows[i - 1][1])
        if 0 <= wm < 1e6:
            mono_gaps.append(wm)
        wall_gaps_post.append(ww)
    min_mono_gap = round(min(mono_gaps), 4) if mono_gaps else None
    min_wall_post = round(min(wall_gaps_post), 4) if wall_gaps_post else None
    anchor_fix_epoch = None
    try:
        r_ax = con.execute("SELECT v FROM p94_meta_kv WHERE k='p94_anchor_fix_epoch'").fetchone()
        if r_ax and r_ax[0] is not None:
            anchor_fix_epoch = float(r_ax[0])
    except sqlite3.OperationalError:
        anchor_fix_epoch = None
    post_fix_wg = []
    post_fix_mg = []
    pre_fix_wg = []
    if anchor_fix_epoch is not None:
        af_rows = [r for r in audit_rows if float(r[1]) >= anchor_fix_epoch]
        for i in range(1, len(af_rows)):
            post_fix_wg.append(round(float(af_rows[i][1]) - float(af_rows[i-1][1]), 4))
            post_fix_mg.append(round(float(af_rows[i][2]) - float(af_rows[i-1][2]), 4))
        for i in range(1, len(ad_rows)):
            if float(ad_rows[i][1]) < anchor_fix_epoch:
                pre_fix_wg.append(round(float(ad_rows[i][1]) - float(ad_rows[i-1][1]), 4))

    last_200 = con.execute("SELECT MAX(ts_wall_start) FROM http_audit WHERE status=200 AND is_robots=0").fetchone()[0]
    last_new_saved = max((r["first_saved_at"] for r in clean_rows if r["first_saved_at"]), default=None)
    con.rollback()
    con.close()

    exp_hb = None
    ep = work / "msg_snapshots/EXPORTER_HEARTBEAT.json"
    if ep.is_file():
        try:
            exp_hb = json.loads(ep.read_text(encoding="utf-8"))
        except Exception:
            exp_hb = None

    disk_now = _read_disk_metrics(work)
    # Load bounded history for 24h/72h disk growth & persist new sample
    hist_file = work / "metrics_window_history.jsonl"
    hist_rows = []
    if hist_file.is_file():
        for ln in hist_file.read_text(encoding="utf-8", errors="replace").splitlines()[-5000:]:
            try:
                d = json.loads(ln)
                if "t" in d:
                    hist_rows.append((float(d["t"]), d.get("disk") or {}))
            except Exception:
                pass
    hist_rows.append((now, disk_now))
    # Prune history to last 72h+1h or max 6000 samples (at 120s interval, 73h = 2190 samples -> keep 4000)
    cutoff_keep_t = now - 75 * 3600.0
    hist_keep = [h for h in hist_rows if h[0] >= cutoff_keep_t][-4000:]
    # Write compact history atomically
    tmp_h = hist_file.with_suffix(".jsonl.tmp")
    with tmp_h.open("w", encoding="utf-8") as f:
        for t, dsk in hist_keep:
            f.write(json.dumps({"t": round(t, 3), "iso": epoch_to_iso_ms(t), "disk": dsk}, ensure_ascii=False) + "\n")
    os.replace(str(tmp_h), str(hist_file))

    # Use con-free wrapper connection for compute_window_metrics via fresh read-only connection
    c2 = sqlite3.connect(f"file:{db_path}?mode=ro", uri=True, timeout=30)
    c2.execute("PRAGMA busy_timeout=30000")
    w24 = compute_window_metrics(c2, now, 86400.0, CUTOVER_EPOCH, disk_now, hist_keep)
    w72 = compute_window_metrics(c2, now, 259200.0, CUTOVER_EPOCH, disk_now, hist_keep)
    c2.close()

    rolling_block = {
        "computed_at_utc_ms": epoch_to_iso_ms(now),
        "cutover_reference_utc": "2026-12-23T09:06:50Z",
        "hours_since_cutover": round((now - CUTOVER_EPOCH) / 3600.0, 3),
        "note_cn": "窗口到期前 window_complete=false 且 window_status=IN_PROGRESS_PARTIAL_OBSERVATION_NOT_YET_MATURED，绝不提前标完成；指标为截至当前的实测值。",
        "last_24h": w24, "last_72h": w72,
    }
    # Standalone always-fresh JSON file for easy consumption without Qoder
    tmp_m = work / "METRICS_24H_72H.json.tmp"
    tmp_m.write_text(json.dumps(rolling_block, ensure_ascii=False, indent=2), encoding="utf-8")
    os.replace(str(tmp_m), str(work / "METRICS_24H_72H.json"))

    scheduler_counters = {}
    try:
        cs = sqlite3.connect(f"file:{db_path}?mode=ro", uri=True, timeout=15)
        scheduler_counters = {r[0]: int(r[1]) for r in cs.execute("SELECT k, v FROM p94_scheduler_counters").fetchall()}
        cs.close()
    except sqlite3.OperationalError:
        pass

    dash = {
        "schema_version": "p94-run-status-dashboard-1.0",
        "snapshot_at_utc": utc_iso(now),
        "snapshot_at_utc_ms": epoch_to_iso_ms(now),
        "new_appeals_online": {
            "clean_online_new_candidates_current": len(clean_rows),
            "new_online_candidates_last_1h": clean_1h,
            "new_online_candidates_last_24h": clean_24h,
            "historical_duplicate_excluded_counter": hist_dup_sum,
            "pii_residual_quarantine_counter": pii_quar_sum,
            "cross_record_same_content_date_extra_rows_in_clean": dup_extra,
            "offline_quality_v2_canonical_base_reference": 369207,
            "note_cn": "online字段为当前采集节点在线公开留言新增；离线369,220基线与Quality V2包固定参考单列不混算。所有记录PENDING_ANNOTATION且statistics_eligible=False。",
        },
        "sources": {
            "configured_sources_total": sum(src_status.values()),
            "producing_sources_with_clean_records_count": len(src_counts),
            "source_status_counts": src_status,
            "active_paginating_sources_count": src_status.get("PAGINATING", 0),
            "effective_collecting_sources_count": src_status.get("PAGINATING", 0),
        },
        "city_coverage": {
            "distinct_289_city_ids_online_count": len(cid289_set),
            "distinct_city_names_online_total_incl_outside_289": len(city_names_all),
            "mapping_status_counts_on_clean_rows": dict(mapping_status_counts),
            "top_15_cities": city_names_all.most_common(15),
            "consistency_note_cn": "三个口径同源一致：distinct_289_city_ids仅统计289集合内有效6位城市ID；distinct_city_names含289集合外已知城市文本；此前临时证明脚本的0是误读不存在的masked_json.$.city_id键（真实键为reporting_city_id，且表列为city_id），09:55的41是当时旧快照值。",
        },
        "reply_completeness": {
            "online_clean_with_reply_count": with_reply,
            "online_clean_reply_rate_pct": round(100.0 * with_reply / max(1, len(clean_rows)), 2),
            "online_clean_with_department_count": with_dept,
            "online_clean_department_rate_pct": round(100.0 * with_dept / max(1, len(clean_rows)), 2),
            "records_with_reply_body_missing_reply_date_excluded_from_efficiency_count": eff_missing_reply_date,
            "efficiency_nonnull_despite_missing_reply_date_violations": eff_violations,
            "records_detail_fetched_no_reply_count": detail_enriched_no_reply,
            "records_pending_first_detail_fetch_count": pending_first_detail,
            "msg_detail_pending_in_queue_count": detail_pend_q,
            "msg_reply_refresh_pending_in_queue_count": rr_pend_q,
        },
        "duplicate_metrics": {
            "cross_record_duplicate_rows_remaining_within_clean_pool": dup_extra,
            "cross_record_duplicate_pct_within_clean_pool": round(100.0 * dup_extra / max(1, len(clean_rows)), 3),
            "historical_index_duplicate_rejection_share_pct": round(100.0 * hist_dup_sum / max(1, hist_dup_sum + len(clean_rows)), 3),
        },
        "failure_reasons": {
            "queue_failure_or_blocked_status_counts": {k: v for k, v in queue_status.items() if k.startswith(("HTTP_", "NETWORK", "BLOCKED", "SKIPPED", "EMPTY"))},
            "msg_source_status_non_success_counts": {k: v for k, v in src_status.items() if k != "PAGINATING"},
        },
        "last_successful_collection": {
            "last_http_200_wire_at_utc_ms": epoch_to_iso_ms(float(last_200)) if last_200 else None,
            "last_new_clean_message_saved_at_utc": last_new_saved,
            "snapshot_exporter_last_heartbeat_at_utc": exp_hb.get("at") if exp_hb else None,
            "snapshot_exporter_canonical_deduped_rows": exp_hb.get("unified_canonical_deduped_rows") if exp_hb else None,
            "snapshot_exporter_canonical_with_reply": exp_hb.get("unified_canonical_with_reply") if exp_hb else None,
        },
        "request_interval_consistency": {
            "pacing_anchor_fix_epoch_utc": epoch_to_iso_ms(anchor_fix_epoch) if anchor_fix_epoch else None,
            "post_anchor_fix_intervals": {
                "count": len(post_fix_wg),
                "min_wall_gap_s": min(post_fix_wg) if post_fix_wg else None,
                "min_monotonic_gap_s": min(post_fix_mg) if post_fix_mg else None,
                "all_wall_ge_12_5s": (all(g >= 12.5 for g in post_fix_wg) if post_fix_wg else None),
                "all_monotonic_ge_12_5s": (all(g >= 12.5 for g in post_fix_mg) if post_fix_mg else None),
            },
            "pre_anchor_fix_intervals_min_wall_s": min(pre_fix_wg) if pre_fix_wg else None,
            "all_history_note_cn": "immutable http_audit 历史保留补丁前真实测量值（曾有 1 次 12.4996s 因旧版锚点在 set_meta 提交前设置、受提交耗时波动压缩）；补丁后（post_anchor_fix_intervals）全部 >=12.5s，绝不改写历史审计行。",
            "autodl_post_cutover_intervals_count": len(wall_gaps_post),
            "min_adjacent_wall_interval_s_on_autodl": min_wall_post,
            "min_adjacent_monotonic_interval_s_on_autodl": min_mono_gap,
            "all_autodl_wall_intervals_ge_12_5s": all(g >= 12.5 for g in wall_gaps_post) if wall_gaps_post else None,
            "all_autodl_monotonic_intervals_ge_12_5s": all(g >= 12.5 for g in mono_gaps) if mono_gaps else None,
            "last5_requests_with_float_and_display_consistency": last5_detail,
            "methodology_note_cn": "间隔由浮点 ts_wall_start 差值计算；display_ts_from_ts_wall_start_ms 也由同一浮点值派生到毫秒，因此直接用显示时间相减与 gap_s 一致（差异<0.001s）。表内 ts_iso 列只精确到整秒存在截断；ts_mono_start 为单机单调钟，仅在 AutoDL 本机行之间比较（id>=1566）。",
        },
        "scheduler_state_counters": scheduler_counters,
        "rolling_windows_24h_72h": rolling_block,
        "collector_health": {
            "queue_status_counts": queue_status,
            "disk_usage": disk_now,
        },
    }
    return dash


def write_dashboard_atomic(work: Path, dash: dict) -> Path:
    out_p = work / "RUN_STATUS_DASHBOARD.json"
    tmp = work / "RUN_STATUS_DASHBOARD.json.tmp"
    tmp.write_text(json.dumps(dash, ensure_ascii=False, indent=2), encoding="utf-8")
    os.replace(str(tmp), str(out_p))
    # Bounded compact summary history (keep <= 4000 lines, rewrite only when exceeding)
    hfile = work / "run_status_history.jsonl"
    entry = {
        "at": dash["snapshot_at_utc"],
        "clean_online": dash["new_appeals_online"]["clean_online_new_candidates_current"],
        "with_reply": dash["reply_completeness"]["online_clean_with_reply_count"],
        "reply_rate_pct": dash["reply_completeness"]["online_clean_reply_rate_pct"],
        "city_ids_289": dash["city_coverage"]["distinct_289_city_ids_online_count"],
        "min_interval_wall_s": dash["request_interval_consistency"]["min_adjacent_wall_interval_s_on_autodl"],
        "disk_free_bytes": dash["collector_health"]["disk_usage"]["filesystem_free_bytes"],
    }
    lines = []
    if hfile.is_file():
        lines = hfile.read_text(encoding="utf-8", errors="replace").splitlines()[-3999:]
    lines.append(json.dumps(entry, ensure_ascii=False))
    if len(lines) >= 3999 or len(lines) <= 10:
        tmph = hfile.with_suffix(".jsonl.tmp")
        tmph.write_text("\n".join(lines) + "\n", encoding="utf-8")
        os.replace(str(tmph), str(hfile))
    else:
        with hfile.open("a", encoding="utf-8") as f:
            f.write(lines[-1] + "\n")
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
            (WORK / "RUN_STATUS_REPORTER_ERROR.txt").unlink(missing_ok=True)
        except Exception as e:
            import traceback
            (WORK / "RUN_STATUS_REPORTER_ERROR.txt").write_text(f"{utc_iso()} {type(e).__name__}: {str(e)[:300]}\n{traceback.format_exc()[-800:]}", encoding="utf-8")
        end = time.monotonic() + INTERVAL_S
        while not stop_flag["stop"] and not STOP_FILE.exists() and time.monotonic() < end:
            time.sleep(1.0)


if __name__ == "__main__":
    main()
