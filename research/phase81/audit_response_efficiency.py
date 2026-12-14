#!/usr/bin/env python3
"""Deterministic audit of response-time fields for Phase 8.1 four-dimensional attributes.
No LLM guessing: all durations come from raw date/datetime fields with explicit precision and denominators.
"""
from __future__ import annotations

import collections
import glob
import json
import os
import sys
import time
from pathlib import Path

import numpy as np
import pandas as pd

ACTIVE81 = Path(__file__).resolve().parents[3]
ROOT = ACTIVE81.parents[1]
OUT = ACTIVE81 / "05_attributes"
DATE_COLS = ["message_id", "record_city_name", "source_city_name", "platform_key", "message_date", "reply_date",
             "message_datetime", "reply_datetime", "message_date_status", "reply_date_status", "message_time_raw",
             "reply_time_raw", "analytics_eligible", "is_current", "content_hash", "reply_body"]


def parse_dt(s, is_dt=False):
    if is_dt:
        return pd.to_datetime(s, errors="coerce")
    try:
        return pd.to_datetime(s, errors="coerce", format="mixed")
    except TypeError:
        return pd.to_datetime(s, errors="coerce")


def pct(a, b):
    return round(100.0 * a / b, 4) if b else None


def q(a, p):
    a = a[np.isfinite(a)]
    return round(float(np.percentile(a, p)), 4) if len(a) else None


def summarize_durations(dur_days: np.ndarray):
    d = dur_days[np.isfinite(dur_days)]
    return {
        "n": int(len(d)),
        "median_days": q(d, 50), "p75_days": q(d, 75), "p90_days": q(d, 90), "p99_days": q(d, 99),
        "mean_days": round(float(np.mean(d)), 4) if len(d) else None,
        "within_1d_pct": pct(int((d <= 1).sum()), len(d)),
        "within_3d_pct": pct(int((d <= 3).sum()), len(d)),
        "within_7d_pct": pct(int((d <= 7).sum()), len(d)),
        "within_30d_pct": pct(int((d <= 30).sum()), len(d)),
        "zero_day_pct": pct(int((d == 0).sum()), len(d)),
    }


def main():
    t0 = time.time()
    OUT.mkdir(parents=True, exist_ok=True)
    frames = []
    for f in sorted(glob.glob(str(ROOT / "warehouse/enriched/messages/*.parquet"))):
        d = pd.read_parquet(f, columns=DATE_COLS)
        d = d[(d["is_current"] == True) & (d["analytics_eligible"] == True)]
        frames.append(d)
    df = pd.concat(frames, ignore_index=True)
    n_raw = len(df)
    df = df.drop_duplicates("content_hash").drop_duplicates("message_id").reset_index(drop=True)
    n = len(df)
    df["city"] = df["record_city_name"].fillna(df["source_city_name"])
    msg_dt_dt = parse_dt(df["message_datetime"], True)
    rep_dt_dt = parse_dt(df["reply_datetime"], True)
    msg_d = parse_dt(df["message_date"])
    rep_d = parse_dt(df["reply_date"])
    msg_dt = msg_dt_dt.combine_first(msg_d)
    rep_dt = rep_dt_dt.combine_first(rep_d)
    df["msg_dt"] = msg_dt
    df["rep_dt"] = rep_dt
    df["msg_precision"] = np.where(msg_dt_dt.notna(), "datetime", np.where(msg_d.notna(), "date", np.where(df["message_date"].fillna("").astype(str).str.strip() != "", "invalid", "missing")))
    df["rep_precision"] = np.where(rep_dt_dt.notna(), "datetime", np.where(rep_d.notna(), "date", np.where(df["reply_date"].fillna("").astype(str).str.strip() != "", "invalid", "missing")))
    msg_status = df["message_date_status"].fillna("MISSING").astype(str).str.lower().str.strip().value_counts().to_dict()
    rep_status = df["reply_date_status"].fillna("MISSING").astype(str).str.lower().str.strip().value_counts().to_dict()
    cutoff = pd.Timestamp(os.environ.get("RADS_OBS_CUTOFF", "2026-12-14")) + pd.Timedelta(hours=23, minutes=59, seconds=59)
    cutoff_30 = cutoff - pd.Timedelta(days=30)
    df["has_reply_dt"] = df["rep_dt"].notna()
    df["has_msg_dt"] = df["msg_dt"].notna()
    df["msg_future"] = df["msg_dt"] > cutoff
    df["rep_future"] = df["rep_dt"] > cutoff
    df["msg_calc_ok"] = df["has_msg_dt"] & ~df["msg_future"]
    df["rep_calc_ok"] = df["has_reply_dt"] & ~df["rep_future"]
    max_nonfuture = max(df.loc[~df["msg_future"], "msg_dt"].max(), df.loc[~df["rep_future"], "rep_dt"].max())
    both = df[df["msg_calc_ok"] & df["rep_calc_ok"]].copy()
    both["dur_days"] = (both["rep_dt"] - both["msg_dt"]).dt.total_seconds() / 86400.0
    neg = both[both["dur_days"] < 0]
    nonneg = both[both["dur_days"] >= 0]
    # no valid usable reply: missing reply, or reply present but future-dated anomaly
    no_reply = df[~df["rep_calc_ok"]]
    censored_recent = no_reply[no_reply["msg_calc_ok"] & (no_reply["msg_dt"] >= cutoff_30)]
    res = {
        "created_at": time.strftime("%Y-%m-%d %H:%M:%S"),
        "scope": "warehouse/enriched/messages (is_current=true, analytics_eligible=true, dedup content_hash+message_id)",
        "rows_before_dedup": int(n_raw), "rows_after_dedup": int(n), "cities": int(df["city"].nunique()), "platforms": int(df["platform_key"].nunique()),
        "observation_cutoff": str(cutoff), "observation_cutoff_minus_30d": str(cutoff_30),
        "max_observed_nonfuture_datetime": str(max_nonfuture),
        "anomalies": {
            "message_future_after_cutoff": int(df["msg_future"].sum()),
            "reply_future_after_cutoff": int(df["rep_future"].sum()),
            "reply_future_examples": df.loc[df["rep_future"], "reply_date"].astype(str).value_counts().head(5).to_dict(),
            "negative_duration_rows": int(len(neg)),
            "invalid_message_date_status": int(msg_status.get("invalid", 0)),
            "invalid_reply_date_status": int(rep_status.get("invalid", 0)),
        },
        "message_time": {
            "valid_pairs_raw": int(df["has_msg_dt"].sum()), "coverage_raw_pct": pct(int(df["has_msg_dt"].sum()), n),
            "usable_after_future_exclusion": int(df["msg_calc_ok"].sum()),
            "precision_counts": df["msg_precision"].value_counts().to_dict(), "status_counts": msg_status,
        },
        "reply_time": {
            "reply_date_present_raw": int(df["has_reply_dt"].sum()), "coverage_raw_pct": pct(int(df["has_reply_dt"].sum()), n),
            "reply_missing_raw": int((~df["has_reply_dt"]).sum()),
            "usable_after_future_exclusion": int(df["rep_calc_ok"].sum()),
            "precision_counts": df["rep_precision"].value_counts().to_dict(), "status_counts": rep_status,
            "no_usable_reply": int(len(no_reply)), "no_usable_reply_pct": pct(len(no_reply), n),
            "no_usable_reply_missing_or_invalid": int((~df["has_reply_dt"]).sum()),
            "no_usable_reply_future_anomaly": int(df["rep_future"].sum()),
            "no_reply_recent_30d_censored": int(len(censored_recent)),
            "no_reply_older_than_30d": int(len(no_reply) - len(censored_recent)),
            "note": "Schema carries one reply date field per message; cannot distinguish first effective reply vs latest reply. Treat as platform-reported reply time only; no first/latest claim.",
        },
        "valid_duration_pairs": {
            "both_dates_valid_usable": int(len(both)), "both_dates_valid_usable_pct": pct(len(both), n),
            "negative_duration_rows_excluded": int(len(neg)), "negative_duration_pct_of_usable_pairs": pct(len(neg), len(both)),
            "duration_summary_nonnegative": summarize_durations(nonneg["dur_days"].to_numpy()),
            "zero_day_rows": int((nonneg["dur_days"] == 0).sum()),
            "precision_combo_counts": {f"{a}__{b}": int(v) for (a, b), v in both.groupby(["msg_precision", "rep_precision"]).size().items()},
            "denominators": {
                "duration_stats": "message+reply dates valid, not future-dated, duration >= 0 (negative excluded & reported separately)",
                "within_1_3_7_30d": "same as duration_stats",
                "reply_coverage": "all dedup rows",
                "no_usable_reply": "missing/invalid reply date or future-dated reply anomaly",
            },
        },
        "comparability": {
            "most_timestamps_date_precision": "Most source timestamps are date-only; durations are day-level multiples (midnight difference). Sub-day precision comparisons across platforms are not supported.",
            "single_reply_field": "first_reply vs latest_reply cannot be separated; response efficiency is 'platform-provided reply time - message date', not verified first effective response.",
            "observation_window_bias": "Recent unreplied messages in the 30 days before the 2026-12-14 cutoff are right-censored; older platforms/years have longer exposure to replies.",
            "future_date_anomaly": "Records with message/reply dates after 2026-12-14 (e.g. 2027-07-31) are excluded from duration stats and censoring denominator, and reported separately.",
        },
    }
    # platform-level comparability (>=500 rows), top 30 by volume
    plats = []
    for plat, g in df.groupby("platform_key"):
        gb = g[g["msg_calc_ok"] & g["rep_calc_ok"]]
        d = (gb["rep_dt"] - gb["msg_dt"]).dt.total_seconds() / 86400.0
        neg_n = int((d < 0).sum())
        d = d[d >= 0].to_numpy()
        s = summarize_durations(d)
        plats.append({
            "platform_key": plat, "rows": len(g), "pct_of_rows": pct(len(g), n),
            "reply_coverage_pct": pct(int(g["rep_calc_ok"].sum()), len(g)),
            "reply_future_anomaly": int(g["rep_future"].sum()),
            "reply_date_precision_date": int((g["rep_precision"] == "date").sum()), "reply_date_precision_datetime": int((g["rep_precision"] == "datetime").sum()),
            "valid_pairs": len(d), "negative_pairs": neg_n,
            "median_days": s["median_days"], "p75_days": s["p75_days"], "p90_days": s["p90_days"],
            "within_7d_pct": s["within_7d_pct"], "within_30d_pct": s["within_30d_pct"],
        })
    plat_df = pd.DataFrame(plats).sort_values("rows", ascending=False)
    plat_df.to_csv(OUT / "RESPONSE_TIME_BY_PLATFORM.csv", index=False, encoding="utf-8-sig")
    res["platform_comparability_top20"] = plat_df.head(20).to_dict("records")
    # yearly breakdown
    yrs = []
    for y, g in df[df["has_msg_dt"]].groupby(df["msg_dt"].dt.year):
        gb = g[g["has_reply_dt"]]
        d = (gb["rep_dt"] - gb["msg_dt"]).dt.total_seconds() / 86400.0
        d = d[d >= 0].to_numpy()
        s = summarize_durations(d)
        yrs.append({"year": int(y), "rows": len(g), "reply_coverage_pct": pct(int(g["has_reply_dt"].sum()), len(g)), "valid_pairs": len(d), **{k: s[k] for k in ("median_days", "p75_days", "p90_days", "within_7d_pct", "within_30d_pct")}})
    res["year_breakdown"] = yrs
    # reply-body availability (for response mode research)
    rb = df["reply_body"].fillna("").astype(str).str.strip()
    res["reply_body_for_mode"] = {"nonempty": int((rb.str.len() > 0).sum()), "nonempty_pct": pct(int((rb.str.len() > 0).sum()), n),
                                  "nonempty_and_valid_reply_dt": int(((rb.str.len() > 0) & df["has_reply_dt"]).sum())}
    (OUT / "RESPONSE_TIME_AUDIT_V1.json").write_text(json.dumps(res, ensure_ascii=False, indent=2), encoding="utf-8")
    print(json.dumps({k: res[k] for k in ("rows_after_dedup", "observation_cutoff", "message_time", "reply_time", "valid_duration_pairs", "reply_body_for_mode")}, ensure_ascii=False, indent=2)[:4200])


if __name__ == "__main__":
    main()
