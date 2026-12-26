# -*- coding: utf-8 -*-
"""Phase 10 multi-window (1h/6h/24h) source yield tracking, persistent ledger & self-healing (ZERO direct network I/O).

Pure SQLite /proc / supervisor socket operations only. Writes ledger & events to a SEPARATE SQLite file
(phase10_ledger.sqlite) so the live queue DB never takes extra schema/lock pressure from ledgering.
New-message attribution strictly uses msg_records.first_saved_at (never modified by reply refresh updates)
combined with current in_clean_candidates=1 AND in_historical=0; post_date window uses Beijing YYYY-MM-DD string bounds.
"""
from __future__ import annotations

import csv
import datetime as dt
import json
import math
import os
import re
import sqlite3
import time
from pathlib import Path

BJ_TZ = dt.timezone(dt.timedelta(hours=8))
PERF_CACHE_TTL_S = 60.0
LEDGER_INTERVAL_S = 900.0
PERF_CACHE: dict = {"bucket": None, "data": None}

PRIORITY_GAP_CITIES = (
    "北京市", "上海市", "广州市", "深圳市", "天津市", "重庆市", "杭州市", "南京市", "成都市",
    "武汉市", "西安市", "长沙市", "哈尔滨市", "郑州市", "苏州市", "宁波市", "三亚市",
)


def iso_utc(ts: float | None = None) -> str:
    t = time.time() if ts is None else float(ts)
    return time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(t))


def bj_today(ts: float | None = None) -> str:
    t = time.time() if ts is None else float(ts)
    return dt.datetime.fromtimestamp(t, tz=BJ_TZ).strftime("%Y-%m-%d")


def bj_day_bounds_iso(bj_date_s: str) -> tuple[str, str]:
    d0 = dt.datetime.strptime(bj_date_s, "%Y-%m-%d").replace(tzinfo=BJ_TZ)
    e0 = d0 + dt.timedelta(days=1)
    return (
        d0.astimezone(dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        e0.astimezone(dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
    )


def open_ledger(ledger_path: str | Path) -> sqlite3.Connection:
    p = Path(ledger_path)
    p.parent.mkdir(parents=True, exist_ok=True)
    con = sqlite3.connect(str(p), timeout=30)
    con.execute("PRAGMA journal_mode=WAL")
    con.execute("PRAGMA busy_timeout=30000")
    con.executescript(
        """
        CREATE TABLE IF NOT EXISTS meta_kv(k TEXT PRIMARY KEY, v TEXT NOT NULL);
        CREATE TABLE IF NOT EXISTS ledger_snapshots(
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            ts_epoch REAL NOT NULL, ts_iso TEXT NOT NULL, bj_date TEXT NOT NULL,
            window_s REAL NOT NULL,
            clean_nonhist_total INTEGER NOT NULL,
            y2026_total INTEGER NOT NULL, h2_2026_total INTEGER NOT NULL, q4_2026_total INTEGER NOT NULL, dec_2026_total INTEGER NOT NULL,
            y2026_cities_count INTEGER NOT NULL, h2_cities_count INTEGER NOT NULL,
            y2026_with_reply INTEGER NOT NULL, y2026_body_ge20 INTEGER NOT NULL,
            net_clean_delta INTEGER, net_y2026_delta INTEGER, net_h2_delta INTEGER, net_q4_delta INTEGER,
            new_y2026_first_saved_window INTEGER NOT NULL, new_h2_first_saved_window INTEGER NOT NULL,
            new_y2026_per_hour REAL NOT NULL, http_requests_window INTEGER
        );
        CREATE INDEX IF NOT EXISTS idx_ls_bjdate ON ledger_snapshots(bj_date, ts_epoch);
        CREATE TABLE IF NOT EXISTS daily_summary(
            bj_date TEXT PRIMARY KEY,
            first_ts_iso TEXT NOT NULL, last_ts_iso TEXT NOT NULL,
            y2026_start INTEGER NOT NULL, y2026_last INTEGER NOT NULL, y2026_net_change INTEGER NOT NULL,
            h2_net_change INTEGER NOT NULL, q4_net_change INTEGER NOT NULL, clean_nonhist_net_change INTEGER NOT NULL,
            y2026_first_saved_day INTEGER NOT NULL, h2_first_saved_day INTEGER NOT NULL, q4_first_saved_day INTEGER NOT NULL,
            max_y2026_cities INTEGER NOT NULL, last_y2026_cities INTEGER NOT NULL,
            last_y2026_with_reply INTEGER NOT NULL, last_y2026_body_ge20 INTEGER NOT NULL,
            updated_at_utc TEXT NOT NULL
        );
        CREATE TABLE IF NOT EXISTS source_perf_windows(
            ts_epoch REAL NOT NULL, window_name TEXT NOT NULL, source_key TEXT NOT NULL,
            city_name TEXT, n_clean_nonhist INTEGER NOT NULL, n_y2026 INTEGER NOT NULL, n_h2 INTEGER NOT NULL, n_q4 INTEGER NOT NULL,
            n_with_reply INTEGER NOT NULL, avg_body_len REAL NOT NULL, detail_tasks INTEGER NOT NULL, detail_new_clean_sum INTEGER NOT NULL,
            PRIMARY KEY(ts_epoch, window_name, source_key)
        );
        CREATE TABLE IF NOT EXISTS source_interval_contrib(
            ts_epoch REAL NOT NULL, interval_start_iso TEXT NOT NULL, source_key TEXT NOT NULL, city_name TEXT,
            n_first_saved_clean INTEGER NOT NULL, n_y2026 INTEGER NOT NULL, n_h2 INTEGER NOT NULL, n_q4 INTEGER NOT NULL, n_with_reply INTEGER NOT NULL,
            PRIMARY KEY(ts_epoch, source_key)
        );
        CREATE INDEX IF NOT EXISTS idx_sic_source_ts ON source_interval_contrib(source_key, ts_epoch);
        CREATE TABLE IF NOT EXISTS healing_events(
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            ts_epoch REAL NOT NULL, ts_iso TEXT NOT NULL, event_type TEXT NOT NULL,
            reason TEXT NOT NULL, action TEXT NOT NULL, metrics_json TEXT NOT NULL, success INTEGER NOT NULL
        );
        """
    )
    con.commit()
    return con


def compute_source_window_perf(con: sqlite3.Connection, now: float | None = None, force: bool = False) -> dict:
    """Return per-source 1h/6h/24h first-saved clean nonhist yield & detail task new_clean sums (cached 60s)."""
    now_f = float(time.time() if now is None else now)
    bucket = int(now_f // PERF_CACHE_TTL_S)
    if not force and PERF_CACHE.get("bucket") == bucket and PERF_CACHE.get("data") is not None:
        return PERF_CACHE["data"]
    today_s = bj_today(now_f)
    wins = (("1h", 3600.0), ("6h", 21600.0), ("24h", 86400.0))
    cut_24h_iso = iso_utc(now_f - 86400.0)

    src_meta: dict[str, dict] = {}
    city_y2026_stock: dict[str, int] = {}
    for sk, cid, cn, pd_s, hr, fs, bl in con.execute(
        "SELECT COALESCE(msg_source_key,''), COALESCE(city_id,''), COALESCE(city_name,''), COALESCE(post_date,''), "
        "COALESCE(has_reply,0), COALESCE(first_saved_at,''), "
        "MAX(COALESCE(length(json_extract(masked_json,'$.content')),0), COALESCE(length(json_extract(masked_json,'$.content_masked')),0)) "
        "FROM msg_records WHERE in_clean_candidates=1 AND in_historical=0 AND COALESCE(first_saved_at,'') >= ?",
        (cut_24h_iso,),
    ).fetchall():
        if not sk:
            continue
        ent = src_meta.get(sk)
        if ent is None:
            ent = {
                "city_name": cn, "city_id": cid,
                "1h": [0, 0, 0, 0, 0, 0, 0],
                "6h": [0, 0, 0, 0, 0, 0, 0],
                "24h": [0, 0, 0, 0, 0, 0, 0],
                "detail_1h_tasks": 0, "detail_1h_nc": 0,
                "detail_24h_tasks": 0, "detail_24h_nc": 0,
            }
            src_meta[sk] = ent
        pd10 = pd_s[:10]
        is_y = (len(pd10) == 10 and "2026-01-01" <= pd10 <= today_s)
        is_h2 = (is_y and pd10 >= "2026-07-01")
        is_q4 = (is_y and pd10 >= "2026-10-01")
        b_ok = 1 if (bl or 0) >= 20 else 0
        hr_i = int(hr or 0)
        bl_i = int(bl or 0)
        if is_y:
            city_y2026_stock[cid or cn] = city_y2026_stock.get(cid or cn, 0) + 1
        c1_iso = iso_utc(now_f - 3600.0)
        c6_iso = iso_utc(now_f - 21600.0)
        for wname, ciso in (("1h", c1_iso), ("6h", c6_iso), ("24h", cut_24h_iso)):
            if fs >= ciso:
                arr = ent[wname]
                arr[0] += 1
                if is_y:
                    arr[1] += 1
                if is_h2:
                    arr[2] += 1
                if is_q4:
                    arr[3] += 1
                arr[4] += hr_i
                arr[5] += bl_i
                arr[6] += b_ok

    # per-source detail task attempts & new_clean from queue notes in last 24h
    det_cut = iso_utc(now_f - 86400.0)
    det_cut_1h = iso_utc(now_f - 3600.0)
    for sk, ft, note in con.execute(
        "SELECT COALESCE(msg_source_key,''), COALESCE(fetched_at,''), note FROM queue "
        "WHERE kind='msg_detail' AND status='DONE_MSG_DETAIL' AND fetched_at >= ? AND note IS NOT NULL LIMIT 20000",
        (det_cut,),
    ).fetchall():
        if not sk:
            continue
        nc_v = 0
        try:
            jd = json.loads(note or "{}")
            if isinstance(jd, dict):
                nc_v = int(jd.get("new_clean") or 0)
        except Exception:
            mn = re.search(r"new_clean[+=](\d+)", str(note or ""))
            nc_v = int(mn.group(1)) if mn else 0
        ent = src_meta.get(sk)
        if ent is None:
            ent = {
                "city_name": "", "city_id": "",
                "1h": [0, 0, 0, 0, 0, 0, 0], "6h": [0, 0, 0, 0, 0, 0, 0], "24h": [0, 0, 0, 0, 0, 0, 0],
                "detail_1h_tasks": 0, "detail_1h_nc": 0, "detail_24h_tasks": 0, "detail_24h_nc": 0,
            }
            src_meta[sk] = ent
        ent["detail_24h_tasks"] += 1
        ent["detail_24h_nc"] += nc_v
        if ft >= det_cut_1h:
            ent["detail_1h_tasks"] += 1
            ent["detail_1h_nc"] += nc_v

    # attach priority profile fields: city_gap flag, detail yield tiers for 1h and 24h
    for sk, ent in src_meta.items():
        cn = ent["city_name"]
        is_priority_city = cn in PRIORITY_GAP_CITIES
        city_stock = city_y2026_stock.get(ent["city_id"] or cn, 0)
        ent["city_y2026_stock"] = city_stock
        ent["city_gap_flag"] = 1 if (is_priority_city or city_stock < 200) else 0

    PERF_CACHE["bucket"] = bucket
    PERF_CACHE["data"] = src_meta
    return src_meta


def source_weight_profile(sk: str, ent: dict | None, base_tier: int) -> tuple[int, int]:
    """Return (tier, smooth_weight) combining 24h detail yield tier + 1h multi-window performance + city gap value."""
    tier = base_tier
    if not ent:
        w = 1 if tier == 1 else (2 if tier == 0 else 1)
        return tier, max(1, w)
    # Sudden degradation in last 1h: many detail fetches, zero new_clean in 1h -> demote to tier 2
    d1t, d1nc = int(ent.get("detail_1h_tasks") or 0), int(ent.get("detail_1h_nc") or 0)
    if d1t >= 15 and d1nc == 0:
        tier = 2
    # Promote to tier 0 only when solid detail nc (already base tier 0) or proven inline producer in last 1h
    y1 = ent["1h"][1] if len(ent.get("1h") or []) > 1 else 0
    if tier == 1 and y1 >= 5 and base_tier != 2:
        tier = 0
    if tier == 0:
        w = 3 if (y1 >= 3 or ent["1h"][2] >= 2) else 2
        # Freshness bonus if 1h produced H2
        if ent["6h"][2] >= 5:
            w += 1
    elif tier == 1:
        w = 1
    else:
        w = 1
    if ent.get("city_gap_flag") and tier != 2:
        w = min(6, w + 1)
    return tier, max(1, min(6, w))


def weighted_interleave_bucket_rows(by_sk_rows: dict[str, list], weights: dict[str, int]) -> list:
    """Smooth weighted round-robin interleave of source lists (deterministic order by sorted sk)."""
    sks = sorted(s for s in by_sk_rows if by_sk_rows.get(s))
    out = []
    if not sks:
        return out
    cur_w = {s: 0.0 for s in sks}
    wmap = {s: float(max(1, weights.get(s, 1))) for s in sks}
    total_w = sum(wmap.values())
    idx = {s: 0 for s in sks}
    remaining = sum(len(by_sk_rows[s]) for s in sks)
    guard_max = remaining * 20 + 100
    guard = 0
    while remaining > 0 and guard < guard_max:
        guard += 1
        best_s = None
        best_v = None
        for s in sks:
            if idx[s] >= len(by_sk_rows[s]):
                continue
            v = cur_w[s] + wmap[s]
            cur_w[s] = v
            if best_v is None or v > best_v or (v == best_v and s < best_s):
                best_v = v
                best_s = s
        if best_s is None:
            break
        cur_w[best_s] -= total_w
        row = by_sk_rows[best_s][idx[best_s]]
        idx[best_s] += 1
        out.append(row)
        remaining -= 1
    return out


def _global_ledger_metrics(con: sqlite3.Connection, now_f: float) -> dict:
    today_s = bj_today(now_f)
    r = con.execute(
        "SELECT COUNT(*), "
        "SUM(CASE WHEN post_date>='2026-01-01' AND post_date<=? THEN 1 ELSE 0 END), "
        "SUM(CASE WHEN post_date>='2026-07-01' AND post_date<=? THEN 1 ELSE 0 END), "
        "SUM(CASE WHEN post_date>='2026-10-01' AND post_date<=? THEN 1 ELSE 0 END), "
        "SUM(CASE WHEN post_date>='2026-12-01' AND post_date<=? THEN 1 ELSE 0 END), "
        "SUM(CASE WHEN post_date>='2026-01-01' AND post_date<=? AND COALESCE(has_reply,0)=1 THEN 1 ELSE 0 END), "
        "SUM(CASE WHEN post_date>='2026-01-01' AND post_date<=? AND MAX(COALESCE(length(json_extract(masked_json,'$.content')),0), COALESCE(length(json_extract(masked_json,'$.content_masked')),0))>=20 THEN 1 ELSE 0 END), "
        "COUNT(DISTINCT CASE WHEN post_date>='2026-01-01' AND post_date<=? THEN COALESCE(NULLIF(city_id,''), city_name) END), "
        "COUNT(DISTINCT CASE WHEN post_date>='2026-07-01' AND post_date<=? THEN COALESCE(NULLIF(city_id,''), city_name) END) "
        "FROM msg_records WHERE in_clean_candidates=1 AND in_historical=0",
        (today_s, today_s, today_s, today_s, today_s, today_s, today_s, today_s),
    ).fetchone()
    return {
        "clean_nonhist_total": int(r[0] or 0), "y2026_total": int(r[1] or 0), "h2_2026_total": int(r[2] or 0),
        "q4_2026_total": int(r[3] or 0), "dec_2026_total": int(r[4] or 0),
        "y2026_with_reply": int(r[5] or 0), "y2026_body_ge20": int(r[6] or 0),
        "y2026_cities_count": int(r[7] or 0), "h2_cities_count": int(r[8] or 0),
    }


def run_ledger_tick(con: sqlite3.Connection, now: float | None = None, ledger_path: str | Path | None = None, export_csv: bool = True, force: bool = False) -> dict:
    now_f = float(time.time() if now is None else now)
    lp = Path(ledger_path) if ledger_path else Path("/ssd/rads_phase91/online_crawl/phase10_ledger.sqlite")
    lcon = open_ledger(lp)
    try:
        row_prev = lcon.execute("SELECT ts_epoch, clean_nonhist_total, y2026_total, h2_2026_total, q4_2026_total FROM ledger_snapshots ORDER BY id DESC LIMIT 1").fetchone()
        if row_prev and not force and (now_f - float(row_prev[0])) < LEDGER_INTERVAL_S:
            return {"skipped": True, "reason": "interval_not_matured", "age_s": round(now_f - float(row_prev[0]), 1)}

        today_s = bj_today(now_f)
        m = _global_ledger_metrics(con, now_f)
        prev_ts = float(row_prev[0]) if row_prev else (now_f - LEDGER_INTERVAL_S)
        prev_ts = min(prev_ts, now_f - 60.0) if prev_ts < now_f else (now_f - 900.0)
        w_s = max(60.0, now_f - prev_ts)
        prev_iso = iso_utc(prev_ts)
        cur_iso = iso_utc(now_f)
        today_s = bj_today(now_f)
        nf = con.execute(
            "SELECT "
            "SUM(CASE WHEN post_date>='2026-01-01' AND post_date<=? THEN 1 ELSE 0 END), "
            "SUM(CASE WHEN post_date>='2026-07-01' AND post_date<=? THEN 1 ELSE 0 END) "
            "FROM msg_records WHERE in_clean_candidates=1 AND in_historical=0 AND first_saved_at > ? AND first_saved_at <= ?",
            (today_s, today_s, prev_iso, cur_iso),
        ).fetchone()
        n_y_fs = int(nf[0] or 0)
        n_h_fs = int(nf[1] or 0)
        http_n = 0
        try:
            http_n = int(con.execute("SELECT COUNT(*) FROM http_audit WHERE ts_wall_start > ? AND ts_wall_start <= ? AND is_robots=0", (prev_ts, now_f)).fetchone()[0] or 0)
        except Exception:
            http_n = 0

        rates = [
            m["clean_nonhist_total"], m["y2026_total"], m["h2_2026_total"], m["q4_2026_total"], m["dec_2026_total"],
            m["y2026_cities_count"], m["h2_cities_count"], m["y2026_with_reply"], m["y2026_body_ge20"],
        ]
        if row_prev:
            deltas = [rates[0] - int(row_prev[1]), rates[1] - int(row_prev[2]), rates[2] - int(row_prev[3]), rates[3] - int(row_prev[4])]
        else:
            deltas = [None, None, None, None]
        per_hr = n_y_fs * 3600.0 / w_s
        ts_iso = iso_utc(now_f)
        bj_date = today_s

        lcon.execute("BEGIN IMMEDIATE")
        try:
            lcon.execute(
                "INSERT INTO ledger_snapshots(ts_epoch,ts_iso,bj_date,window_s,clean_nonhist_total,y2026_total,h2_2026_total,q4_2026_total,dec_2026_total,"
                "y2026_cities_count,h2_cities_count,y2026_with_reply,y2026_body_ge20,net_clean_delta,net_y2026_delta,net_h2_delta,net_q4_delta,"
                "new_y2026_first_saved_window,new_h2_first_saved_window,new_y2026_per_hour,http_requests_window) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                (now_f, ts_iso, bj_date, w_s, *rates[:5], rates[5], rates[6], rates[7], rates[8], *deltas, n_y_fs, n_h_fs, per_hr, http_n),
            )
            # Daily exact first-saved aggregates over [bj_day_start, min(now, bj_day_end))
            d_start_iso, d_end_iso = bj_day_bounds_iso(bj_date)
            eff_end = min(now_f, _iso_to_epoch(d_end_iso))
            eff_end_iso = iso_utc(eff_end)
            d_fs = con.execute(
                "SELECT "
                "SUM(CASE WHEN post_date>='2026-01-01' AND post_date<=? THEN 1 ELSE 0 END), "
                "SUM(CASE WHEN post_date>='2026-07-01' AND post_date<=? THEN 1 ELSE 0 END), "
                "SUM(CASE WHEN post_date>='2026-10-01' AND post_date<=? THEN 1 ELSE 0 END) "
                "FROM msg_records WHERE in_clean_candidates=1 AND in_historical=0 AND first_saved_at >= ? AND first_saved_at < ?",
                (today_s, today_s, today_s, d_start_iso, eff_end_iso),
            ).fetchone()
            first_snap = lcon.execute("SELECT ts_iso, y2026_total FROM ledger_snapshots WHERE bj_date=? ORDER BY ts_epoch ASC LIMIT 1", (bj_date,)).fetchone()
            max_cit = lcon.execute("SELECT MAX(y2026_cities_count) FROM ledger_snapshots WHERE bj_date=?", (bj_date,)).fetchone()[0] or m["y2026_cities_count"]
            y_start = int(first_snap[1])
            fs2 = lcon.execute("SELECT h2_2026_total, q4_2026_total, clean_nonhist_total FROM ledger_snapshots WHERE bj_date=? ORDER BY ts_epoch ASC LIMIT 1", (bj_date,)).fetchone()
            h2_start, q4_start, cl_start = int(fs2[0] or 0), int(fs2[1] or 0), int(fs2[2] or 0)
            lcon.execute(
                "INSERT INTO daily_summary(bj_date,first_ts_iso,last_ts_iso,y2026_start,y2026_last,y2026_net_change,h2_net_change,q4_net_change,"
                "clean_nonhist_net_change,y2026_first_saved_day,h2_first_saved_day,q4_first_saved_day,max_y2026_cities,last_y2026_cities,"
                "last_y2026_with_reply,last_y2026_body_ge20,updated_at_utc) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?) "
                "ON CONFLICT(bj_date) DO UPDATE SET last_ts_iso=excluded.last_ts_iso, y2026_last=excluded.y2026_last, y2026_net_change=excluded.y2026_net_change, "
                "h2_net_change=excluded.h2_net_change, q4_net_change=excluded.q4_net_change, clean_nonhist_net_change=excluded.clean_nonhist_net_change, "
                "y2026_first_saved_day=excluded.y2026_first_saved_day, h2_first_saved_day=excluded.h2_first_saved_day, q4_first_saved_day=excluded.q4_first_saved_day, "
                "max_y2026_cities=excluded.max_y2026_cities, last_y2026_cities=excluded.last_y2026_cities, last_y2026_with_reply=excluded.last_y2026_with_reply, "
                "last_y2026_body_ge20=excluded.last_y2026_body_ge20, updated_at_utc=excluded.updated_at_utc",
                (bj_date, first_snap[0], ts_iso, y_start, m["y2026_total"], m["y2026_total"] - y_start,
                 m["h2_2026_total"] - h2_start, m["q4_2026_total"] - q4_start, m["clean_nonhist_total"] - cl_start,
                 int(d_fs[0] or 0), int(d_fs[1] or 0), int(d_fs[2] or 0), max_cit, m["y2026_cities_count"],
                 m["y2026_with_reply"], m["y2026_body_ge20"], ts_iso),
            )

            # Exact NON-OVERLAPPING interval first-saved contributions per source (sums exactly to window n_y_fs, never rolling snapshots)
            sic_rows = con.execute(
                "SELECT COALESCE(msg_source_key,''), COALESCE(city_name,''), COUNT(*), "
                "SUM(CASE WHEN post_date>='2026-01-01' AND post_date<=? THEN 1 ELSE 0 END), "
                "SUM(CASE WHEN post_date>='2026-07-01' AND post_date<=? THEN 1 ELSE 0 END), "
                "SUM(CASE WHEN post_date>='2026-10-01' AND post_date<=? THEN 1 ELSE 0 END), "
                "SUM(CASE WHEN COALESCE(has_reply,0)=1 THEN 1 ELSE 0 END) "
                "FROM msg_records WHERE in_clean_candidates=1 AND in_historical=0 AND first_saved_at > ? AND first_saved_at <= ? "
                "GROUP BY msg_source_key, city_name",
                (today_s, today_s, today_s, prev_iso, cur_iso),
            ).fetchall()
            assert sum(int(r[3] or 0) for r in sic_rows) == n_y_fs, "source interval y2026 sums != global interval first-saved y2026"
            for r_sc in sic_rows:
                lcon.execute(
                    "INSERT OR REPLACE INTO source_interval_contrib(ts_epoch,interval_start_iso,source_key,city_name,n_first_saved_clean,n_y2026,n_h2,n_q4,n_with_reply) VALUES (?,?,?,?,?,?,?,?,?)",
                    (now_f, prev_iso, r_sc[0], r_sc[1], int(r_sc[2] or 0), int(r_sc[3] or 0), int(r_sc[4] or 0), int(r_sc[5] or 0), int(r_sc[6] or 0)),
                )

            # source performance windows snapshot (every 15 min, labeled rolling window snapshots — never summed for daily totals)
            perf = compute_source_window_perf(con, now_f, force=True)
            for sk, ent in perf.items():
                for wname in ("1h", "6h", "24h"):
                    a = ent[wname]
                    if a[0] == 0 and ent["detail_24h_tasks"] == 0:
                        continue
                    avg_bl = round(a[5] / a[0], 2) if a[0] else 0.0
                    lcon.execute(
                        "INSERT OR REPLACE INTO source_perf_windows(ts_epoch,window_name,source_key,city_name,n_clean_nonhist,n_y2026,n_h2,n_q4,n_with_reply,avg_body_len,detail_tasks,detail_new_clean_sum) "
                        "VALUES (?,?,?,?,?,?,?,?,?,?,?,?)",
                        (now_f, wname, sk, ent.get("city_name"), a[0], a[1], a[2], a[3], a[4],
                         avg_bl, ent.get("detail_1h_tasks" if wname == "1h" else "detail_24h_tasks", 0), ent.get("detail_1h_nc" if wname == "1h" else "detail_24h_nc", 0)),
                    )
            lcon.commit()
        except Exception:
            lcon.rollback()
            raise

        if export_csv:
            try:
                _export_ledger_csvs(lcon, lp.parent / "phase10_ledger_exports")
            except Exception:
                pass
        return {"skipped": False, "ts_iso": ts_iso, "bj_date": bj_date, "new_y2026_window": n_y_fs, "window_s": round(w_s, 1), "y2026_total": m["y2026_total"], "h2_2026_total": m["h2_2026_total"], "q4_2026_total": m["q4_2026_total"], "new_y2026_per_hour": round(per_hr, 2)}
    finally:
        lcon.close()


def _iso_to_epoch(iso_s: str) -> float:
    return time.mktime(time.strptime(iso_s, "%Y-%m-%dT%H:%M:%SZ")) - time.timezone


def _export_ledger_csvs(lcon: sqlite3.Connection, out_dir: Path) -> None:
    out_dir.mkdir(parents=True, exist_ok=True)
    for tbl, q, fn in (
        ("ledger_snapshots", "SELECT * FROM ledger_snapshots ORDER BY id DESC LIMIT 2000", "ledger_snapshots_latest.csv"),
        ("daily_summary", "SELECT * FROM daily_summary ORDER BY bj_date DESC", "daily_summary.csv"),
        ("source_interval_contrib", "SELECT * FROM source_interval_contrib ORDER BY ts_epoch DESC, n_y2026 DESC LIMIT 10000", "source_interval_contrib_intervals.csv"),
        ("healing_events", "SELECT * FROM healing_events ORDER BY id DESC LIMIT 1000", "healing_events_latest.csv"),
    ):
        cur = lcon.execute(q)
        cols = [d[0] for d in cur.description]
        rows = cur.fetchall()
        tmp = out_dir / (fn + ".tmp")
        with open(tmp, "w", encoding="utf-8-sig", newline="") as f:
            w = csv.writer(f)
            w.writerow(cols)
            for r in rows:
                w.writerow(list(r))
        os.replace(str(tmp), str(out_dir / fn))


def find_collector_pids() -> list[int]:
    pids = []
    try:
        for d in os.listdir("/proc"):
            if not d.isdigit():
                continue
            try:
                cmd = open(f"/proc/{d}/cmdline", "rb").read().replace(b"\x00", b" ").decode("utf-8", "ignore")
            except Exception:
                continue
            if "official_global_collector_lab.py" in cmd and ("python" in cmd):
                pids.append(int(d))
    except Exception:
        pass
    return pids


def run_self_healing_checks(con: sqlite3.Connection, now: float | None = None, work_dir: str | Path = "/ssd/rads_phase91/online_crawl",
                            ledger_path: str | Path | None = None, enforce_actions: bool = True,
                            supervisor_ctl: str = "/root/miniconda3/bin/supervisorctl -c /root/autodl-tmp/p93_persistent/supervisor/supervisord.conf") -> dict:
    """Diagnose stalls & apply bounded self-healing. Only touches collector/queue priority/native list enqueue; never protected services."""
    now_f = float(time.time() if now is None else now)
    wdir = Path(work_dir)
    lp = Path(ledger_path) if ledger_path else (wdir / "phase10_ledger.sqlite")
    lcon = open_ledger(lp)
    today_s = bj_today(now_f)
    diag: dict = {"ts_iso": iso_utc(now_f), "actions": [], "status": "HEALTHY_CHECKED"}
    try:
        last_chk_row = lcon.execute("SELECT v FROM meta_kv WHERE k='last_healing_check_epoch'").fetchone()
        last_chk = float(last_chk_row[0]) if last_chk_row else 0.0
        if now_f - last_chk < 60.0 and enforce_actions:
            return {"skipped": True, "age_s": round(now_f - last_chk, 1)}

        new_y_45m = int(con.execute(
            "SELECT COUNT(*) FROM msg_records WHERE first_saved_at >= ? AND in_clean_candidates=1 AND in_historical=0 AND post_date>='2026-01-01' AND post_date<=?",
            (iso_utc(now_f - 2700.0), today_s),
        ).fetchone()[0] or 0)
        wire_row = con.execute("SELECT ts_wall_start FROM http_audit ORDER BY id DESC LIMIT 1").fetchone()
        last_wire_ts = float(wire_row[0]) if wire_row and wire_row[0] is not None else 0.0
        wire_age_s = max(0.0, now_f - last_wire_ts) if last_wire_ts > 0 else 99999.0
        pids = find_collector_pids()
        pending_list_cnt = int(con.execute("SELECT COUNT(*) FROM queue WHERE kind='msg_list' AND status='PENDING'").fetchone()[0] or 0)
        pending_fresh_det_cnt = int(con.execute("SELECT COUNT(*) FROM queue WHERE kind='msg_detail' AND status='PENDING'").fetchone()[0] or 0)

        # stop-file checks (never force start against user stop files)
        stop_files = [wdir / "STOP_REPLY_REFRESH_SCHEDULER", wdir / "STOP", wdir / "STOP_COLLECTOR", Path("/ssd/rads_phase91/online_crawl/STOP")]
        stop_present = any(p.exists() for p in stop_files)
        # check collector's own stop flag constants from official_global_collector_lab.py if readable
        try:
            oc_src = open("/ssd/rads_phase91/deep_code/official_global_collector_lab.py", encoding="utf-8").read(60000)
            for m in re.finditer(r'STOP_FILE\s*=\s*[^\n]*?/\s*["\']([^"\']+)["\']', oc_src):
                stop_files.append(wdir / m.group(1))
            stop_present = stop_present or any(p.exists() for p in stop_files)
        except Exception:
            pass

        last_restart_ep = float((lcon.execute("SELECT v FROM meta_kv WHERE k='last_collector_restart_epoch'").fetchone() or [0])[0] or 0)
        last_rebal_ep = float((lcon.execute("SELECT v FROM meta_kv WHERE k='last_yield_rebalance_epoch'").fetchone() or [0])[0] or 0)

        events = []
        # CASE 1: collector missing or wire hung > 300s (while not stopped by user)
        if (not pids or wire_age_s > 300.0) and not stop_present:
            reason = "collector_process_missing" if not pids else f"http_wire_idle_{int(wire_age_s)}s_while_pending_backlog"
            action = "none_cooldown"
            success = 0
            if enforce_actions and (now_f - last_restart_ep) >= 1800.0:
                import subprocess
                p = subprocess.run(f"{supervisor_ctl} restart p93-official-collector", shell=True, capture_output=True, text=True, timeout=45)
                action = f"supervisor_restart_collector_rc={p.returncode}"
                success = 1 if p.returncode == 0 else 0
                if success:
                    lcon.execute("INSERT OR REPLACE INTO meta_kv(k,v) VALUES ('last_collector_restart_epoch',?)", (str(now_f),))
                    lcon.commit()
            elif not enforce_actions:
                action = "DRY_RUN_would_restart_collector"
                success = 1
            events.append(("COLLECTOR_HUNG_OR_DOWN", reason, action, success))

        # CASE 2: wire active (wire_age < 60) but zero new 2026 in 45 min and backlog exists -> yield stall rebalance
        elif wire_age_s < 60.0 and new_y_45m == 0 and (pending_list_cnt + pending_fresh_det_cnt) >= 100 and not stop_present:
            reason = f"wire_active_but_new_y2026_45m_zero_lists_pend={pending_list_cnt}_det_pend={pending_fresh_det_cnt}"
            action = "none_cooldown"
            success = 0
            # diagnostic breakdown of top 1h zero-nc sources in current high priority
            perf = compute_source_window_perf(con, now_f, force=True)
            zero_sk_1h = [sk for sk, e in perf.items() if e.get("detail_1h_tasks", 0) >= 3 and e.get("detail_1h_nc", 0) == 0]
            diag["zero_detail_nc_1h_sources_with_attempts"] = zero_sk_1h[:30]
            if (now_f - last_rebal_ep) >= 900.0:
                action = "demote_zero_yield_1h_band145_details_and_rebalance"
                success = 1
                if enforce_actions:
                    demoted = 0
                    for i in range(0, len(zero_sk_1h), 40):
                        chunk = zero_sk_1h[i:i + 40]
                        ph = ",".join("?" * len(chunk))
                        c = con.execute(f"UPDATE queue SET priority=700.0 WHERE status='PENDING' AND kind='msg_detail' AND priority>=725.0 AND msg_source_key IN ({ph})", chunk)
                        demoted += int(c.rowcount or 0)
                    con.commit()
                    import p94_scheduler_core as _S
                    _S.maintain_band_balance(con, now_f)
                    lcon.execute("INSERT OR REPLACE INTO meta_kv(k,v) VALUES ('last_yield_rebalance_epoch',?)", (str(now_f),))
                    lcon.commit()
                    action += f"_demoted={demoted}"
                else:
                    action += "_(DRY_RUN)"
            events.append(("YIELD_STALL_REBALANCE", reason, action, success))

        # CASE 3: cursor starvation (PENDING lists very low) — re-enqueue next valid 2026 list pages from eligible PAGINATING sources
        if pending_list_cnt < 40 and not stop_present:
            cand_srcs = con.execute(
                "SELECT source_key, config_json, pages_done, total_pages_hint, last_note, city_id FROM msg_source_cfg "
                "WHERE status='PAGINATING' AND family NOT IN ('beijing_hdjl') LIMIT 300"
            ).fetchall()
            in_ls_pend = {r[0] for r in con.execute("SELECT DISTINCT msg_source_key FROM queue WHERE kind='msg_list' AND status='PENDING'").fetchall()}
            enqueued_cursor = 0
            skipped_cursor_reasons: dict[str, int] = {}
            import p92_message_collector as _M
            import types as _types
            import json as _json
            cm_p = Path("/ssd/rads_phase91/deep_code/city289_meta.json")
            try:
                cm_obj = _json.loads(cm_p.read_text(encoding="utf-8"))
                if not isinstance(cm_obj, dict):
                    cm_obj = {str(x["city_id"]): x for x in cm_obj if isinstance(x, dict) and x.get("city_id")}
            except Exception:
                cm_obj = {}
            fake_self = _types.SimpleNamespace(con=con, city_meta=cm_obj) if enforce_actions else None
            for sk, cjs, pg_done, tp_hint, lnote, cid in cand_srcs:
                if sk in in_ls_pend:
                    continue
                try:
                    cj = _json.loads(cjs or "{}")
                except Exception:
                    skipped_cursor_reasons["bad_cfg"] = skipped_cursor_reasons.get("bad_cfg", 0) + 1
                    continue
                if cj.get("pre2026_stop_at_page") or cj.get("allow_pre2026_detail"):
                    skipped_cursor_reasons["pre2026_stop_or_allowed"] = skipped_cursor_reasons.get("pre2026_stop_or_allowed", 0) + 1
                    continue
                pg_next = int(pg_done or 0) + 1
                if tp_hint is not None and int(tp_hint or 0) > 0 and pg_next > int(tp_hint):
                    skipped_cursor_reasons["past_total_pages_hint"] = skipped_cursor_reasons.get("past_total_pages_hint", 0) + 1
                    continue
                mi_z = re.search(r"items=(\d+)", str(lnote or ""))
                if mi_z and int(mi_z.group(1)) == 0:
                    skipped_cursor_reasons["last_page_zero_items"] = skipped_cursor_reasons.get("last_page_zero_items", 0) + 1
                    continue
                prio_cur = 722.0 if cj.get("priority_new_msg") or cj.get("priority_2026_source") else 715.0
                if enforce_actions and enqueued_cursor < 15:
                    try:
                        spec = _M.build_list_task_spec(cj, pg_next)
                        mex = {"page": pg_next, "cycle_tag": f"auto_cursor_heal_{int(now_f // 1800)}", "extra_headers": spec.get("extra_headers"), "p94_cat": "new_msg"}
                        ok_e = _M.MessageExtension.enqueue_msg_task(fake_self, sk, "msg_list", spec, pg_next, prio_cur, mex, cid, cycle_tag=f"auto_cursor_heal_{int(now_f // 1800)}")
                        if ok_e:
                            enqueued_cursor += 1
                    except Exception as _ee:
                        skipped_cursor_reasons[f"enqueue_exc_{type(_ee).__name__}"] = skipped_cursor_reasons.get(f"enqueue_exc_{type(_ee).__name__}", 0) + 1
            diag["cursor_starvation"] = {"eligible_sources_without_pending_list": sum(1 for s in cand_srcs if s[0] not in in_ls_pend), "re_enqueued_lists": enqueued_cursor, "skip_reasons": skipped_cursor_reasons}
            if enforce_actions and enqueued_cursor > 0:
                con.commit()
            if enqueued_cursor > 0 or not enforce_actions:
                events.append(("CURSOR_STARVATION_HEAL", f"pending_lists_only_{pending_list_cnt}", f"re_enqueued_next_lists={enqueued_cursor}" + ("_DRY_RUN" if not enforce_actions else ""), 1 if enforce_actions else 0))

        lcon.execute("BEGIN IMMEDIATE")
        try:
            lcon.execute("INSERT OR REPLACE INTO meta_kv(k,v) VALUES ('last_healing_check_epoch',?)", (str(now_f),))
            for et, rs, ac, su in events:
                lcon.execute("INSERT INTO healing_events(ts_epoch,ts_iso,event_type,reason,action,metrics_json,success) VALUES (?,?,?,?,?,?,?)",
                             (now_f, iso_utc(now_f), et, rs[:300], ac[:300], json.dumps({"new_y_45m": new_y_45m, "wire_age_s": round(wire_age_s, 1), "pending_lists": pending_list_cnt, "pending_details": pending_fresh_det_cnt}), int(su)))
            lcon.commit()
        except Exception:
            lcon.rollback()

        if events or diag.get("cursor_starvation"):
            diag["status"] = "HEALING_ACTIONS_EVALUATED"
            diag["events"] = [{"type": e[0], "reason": e[1], "action": e[2], "success": e[3]} for e in events]
            diag["metrics"] = {"new_y2026_last_45m": new_y_45m, "wire_age_s": round(wire_age_s, 1), "collector_pids": pids, "pending_lists": pending_list_cnt, "pending_details": pending_fresh_det_cnt, "stop_present": stop_present}
            tmp = wdir / "p10_last_healing_diagnostic.json.tmp"
            tmp.write_text(json.dumps(diag, ensure_ascii=False, indent=2), encoding="utf-8")
            os.replace(str(tmp), str(wdir / "p10_last_healing_diagnostic.json"))
        return diag
    finally:
        lcon.close()
