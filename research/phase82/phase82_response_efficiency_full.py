#!/usr/bin/env python3
"""Phase 8.2 — server-side full-history audit of recorded reply time difference ("已记录回复时间差").
Runs on AutoDL against the privacy-minimized compact extract (no text, pseudonymous pid).
Covers ALL current analytics-eligible formal rows (4,582,548) and reports the deduplicated variant
(content_hash -> pid) separately for comparability with Phase 8.1 (2,020,943 / 13,477 negatives).
"""
from __future__ import annotations

import glob
import json
import os
import sys
import time
from pathlib import Path

import numpy as np
import pandas as pd

IN_DIR = Path("/root/autodl-tmp/rads/datasets/phase82/response_v1")
OUT_DIR = Path("/root/autodl-tmp/rads/outputs/phase82/response_efficiency_full_v1")
CUTOFF = pd.Timestamp(os.environ.get("RADS_OBS_CUTOFF", "2026-12-14")) + pd.Timedelta(hours=23, minutes=59, seconds=59)


def pct(a, b):
    return round(100.0 * a / b, 4) if b else None


def q(a, p):
    a = np.asarray(a, dtype=float)
    a = a[np.isfinite(a)]
    return round(float(np.percentile(a, p)), 4) if len(a) else None


def summarize_durations(d):
    d = np.asarray(d, dtype=float)
    d = d[np.isfinite(d)]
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


def build_flags(df):
    df = df.copy()
    msg_dt_dt = pd.to_datetime(df["message_datetime"], errors="coerce")
    rep_dt_dt = pd.to_datetime(df["reply_datetime"], errors="coerce")
    msg_d = pd.to_datetime(df["message_date"], errors="coerce", format="mixed")
    rep_d = pd.to_datetime(df["reply_date"], errors="coerce", format="mixed")
    df["msg_precision"] = np.where(msg_dt_dt.notna(), "datetime",
                                   np.where(msg_d.notna(), "date",
                                            np.where(df["message_date"].fillna("").astype(str).str.strip() != "", "invalid", "missing")))
    df["rep_precision"] = np.where(rep_dt_dt.notna(), "datetime",
                                   np.where(rep_d.notna(), "date",
                                            np.where(df["reply_date"].fillna("").astype(str).str.strip() != "", "invalid", "missing")))
    df["msg_dt"] = msg_dt_dt.combine_first(msg_d)
    df["rep_dt"] = rep_dt_dt.combine_first(rep_d)
    df["msg_future"] = df["msg_dt"] > CUTOFF
    df["rep_future"] = df["rep_dt"] > CUTOFF
    df["msg_calc_ok"] = df["msg_dt"].notna() & ~df["msg_future"]
    df["rep_calc_ok"] = df["rep_dt"].notna() & ~df["rep_future"]
    both = df["msg_calc_ok"] & df["rep_calc_ok"]
    df["dur_days"] = np.where(both, (df["rep_dt"] - df["msg_dt"]).dt.total_seconds() / 86400.0, np.nan)
    df["dur_ok"] = both & (df["dur_days"] >= 0)
    return df


def summarize(df, label):
    d = build_flags(df)
    n = len(d)
    msg_status = d["message_date_status"].fillna("MISSING").astype(str).str.lower().str.strip().value_counts().to_dict()
    rep_status = d["reply_date_status"].fillna("MISSING").astype(str).str.lower().str.strip().value_counts().to_dict()
    neg = d[d["msg_calc_ok"] & d["rep_calc_ok"] & (d["dur_days"] < 0)]
    ok = d[d["dur_ok"]]
    no_reply = d[~d["rep_calc_ok"]]
    cutoff_30 = CUTOFF - pd.Timedelta(days=30)
    censored = no_reply[no_reply["msg_calc_ok"] & (d["msg_dt"] >= cutoff_30)]
    older_no_reply = no_reply[no_reply["msg_calc_ok"] & (d["msg_dt"] < cutoff_30)]
    max_nonfuture = max(d.loc[~d["msg_future"], "msg_dt"].max(), d.loc[~d["rep_future"], "rep_dt"].max())
    # precision combos
    combo = ok.groupby(ok["msg_precision"] + "__" + ok["rep_precision"])["dur_days"]
    prec_stats = {str(k): summarize_durations(v.values) for k, v in combo}
    # observation-window reply proportions (right-censoring aware)
    windows = {}
    for w in (1, 3, 7, 30, 90):
        den = d["msg_calc_ok"] & (d["msg_dt"] <= CUTOFF - pd.Timedelta(days=w))
        obs_r = den & d["dur_ok"] & (d["dur_days"] <= w)
        windows[f"reply_within_{w}d"] = {
            "denominator_messages_with_observed_window": int(den.sum()),
            "observed_reply_within_window": int(obs_r.sum()),
            "rate_pct": pct(int(obs_r.sum()), int(den.sum())),
        }
    res = {
        "label": label,
        "rows": int(n),
        "cities": int(d["city"].nunique()),
        "platforms": int(d["platform_key"].nunique()),
        "observation_cutoff": str(CUTOFF),
        "max_observed_nonfuture_datetime": str(max_nonfuture),
        "anomalies": {
            "message_future_after_cutoff": int(d["msg_future"].sum()),
            "reply_future_after_cutoff": int(d["rep_future"].sum()),
            "reply_future_top_dates": d.loc[d["rep_future"], "reply_date"].astype(str).value_counts().head(8).to_dict(),
            "message_future_top_dates": d.loc[d["msg_future"], "message_date"].astype(str).value_counts().head(8).to_dict(),
            "negative_duration_rows": int(len(neg)),
            "invalid_message_date_status": int(msg_status.get("invalid", 0)),
            "invalid_reply_date_status": int(rep_status.get("invalid", 0)),
        },
        "message_time": {
            "valid_pairs_raw": int(d["msg_dt"].notna().sum()),
            "coverage_raw_pct": pct(int(d["msg_dt"].notna().sum()), n),
            "usable_after_future_exclusion": int(d["msg_calc_ok"].sum()),
            "precision_counts": {str(k): int(v) for k, v in d["msg_precision"].value_counts().items()},
            "status_counts": {str(k): int(v) for k, v in msg_status.items()},
        },
        "reply_time": {
            "reply_date_present_raw": int(d["rep_dt"].notna().sum()),
            "coverage_raw_pct": pct(int(d["rep_dt"].notna().sum()), n),
            "reply_missing_raw": int((~d["rep_dt"].notna()).sum()),
            "usable_after_future_exclusion": int(d["rep_calc_ok"].sum()),
            "precision_counts": {str(k): int(v) for k, v in d["rep_precision"].value_counts().items()},
            "status_counts": {str(k): int(v) for k, v in rep_status.items()},
            "has_reply_body_rows": int(d["has_reply_body"].sum()),
            "has_reply_body_and_rep_calc_ok": int((d["has_reply_body"] & d["rep_calc_ok"]).sum()),
            "no_usable_reply": int(len(no_reply)),
            "no_usable_reply_pct": pct(len(no_reply), n),
            "no_usable_reply_missing_or_invalid": int(d["rep_dt"].isna().sum()),
            "no_usable_reply_future_anomaly": int(d["rep_future"].sum()),
            "no_reply_recent_30d_right_censored": int(len(censored)),
            "no_reply_older_than_30d": int(len(older_no_reply)),
        },
        "valid_duration_pairs": {
            "both_dates_valid_usable": int((d["msg_calc_ok"] & d["rep_calc_ok"]).sum()),
            "both_dates_valid_usable_pct": pct(int((d["msg_calc_ok"] & d["rep_calc_ok"]).sum()), n),
            "negative_duration_rows_excluded": int(len(neg)),
            "negative_duration_pct_of_usable_pairs": pct(int(len(neg)), int((d["msg_calc_ok"] & d["rep_calc_ok"]).sum())),
            "duration_summary_nonnegative": summarize_durations(ok["dur_days"].values),
            "zero_day_rows": int((ok["dur_days"] == 0).sum()),
            "precision_combo_counts": {str(k): int(v) for k, v in ok.groupby(ok["msg_precision"] + "__" + ok["rep_precision"]).size().items()},
            "precision_combo_duration_stats": prec_stats,
        },
        "observation_window_reply_rates": windows,
    }
    return res, d


def city_table(d):
    rows = []
    for city, g in d.groupby("city", dropna=False):
        n = len(g)
        ok = g[g["dur_ok"]]
        den = g["msg_calc_ok"] & (g["msg_dt"] <= CUTOFF - pd.Timedelta(days=7))
        obs7 = den & g["dur_ok"] & (g["dur_days"] <= 7)
        den30 = g["msg_calc_ok"] & (g["msg_dt"] <= CUTOFF - pd.Timedelta(days=30))
        obs30 = den30 & g["dur_ok"] & (g["dur_days"] <= 30)
        rows.append({
            "city": "" if pd.isna(city) else str(city),
            "rows": int(n),
            "msg_usable_pct": pct(int(g["msg_calc_ok"].sum()), n),
            "reply_usable_pct": pct(int(g["rep_calc_ok"].sum()), n),
            "valid_pairs": int(len(ok)),
            "negative_pairs": int((g["msg_calc_ok"] & g["rep_calc_ok"] & (g["dur_days"] < 0)).sum()),
            "median_days": q(ok["dur_days"], 50), "p75_days": q(ok["dur_days"], 75), "p90_days": q(ok["dur_days"], 90),
            "within_7d_pct": pct(int((ok["dur_days"] <= 7).sum()), len(ok)),
            "within_30d_pct": pct(int((ok["dur_days"] <= 30).sum()), len(ok)),
            "reply_rate_7d_pct": pct(int(obs7.sum()), int(den.sum())),
            "reply_rate_30d_pct": pct(int(obs30.sum()), int(den30.sum())),
        })
    return pd.DataFrame(rows).sort_values("rows", ascending=False)


def platform_table(d):
    rows = []
    for pk, g in d.groupby("platform_key", dropna=False):
        n = len(g)
        ok = g[g["dur_ok"]]
        den30 = g["msg_calc_ok"] & (g["msg_dt"] <= CUTOFF - pd.Timedelta(days=30))
        obs30 = den30 & g["dur_ok"] & (g["dur_days"] <= 30)
        rows.append({
            "platform_key": "" if pd.isna(pk) else str(pk),
            "rows": int(n),
            "reply_usable_pct": pct(int(g["rep_calc_ok"].sum()), n),
            "valid_pairs": int(len(ok)),
            "negative_pairs": int((g["msg_calc_ok"] & g["rep_calc_ok"] & (g["dur_days"] < 0)).sum()),
            "median_days": q(ok["dur_days"], 50), "p75_days": q(ok["dur_days"], 75), "p90_days": q(ok["dur_days"], 90),
            "within_7d_pct": pct(int((ok["dur_days"] <= 7).sum()), len(ok)),
            "within_30d_pct": pct(int((ok["dur_days"] <= 30).sum()), len(ok)),
            "reply_rate_30d_pct": pct(int(obs30.sum()), int(den30.sum())),
        })
    return pd.DataFrame(rows).sort_values("rows", ascending=False)


def year_table(d):
    d = d.copy()
    d["year"] = d["msg_dt"].dt.year
    rows = []
    for y, g in d.groupby("year"):
        n = len(g)
        ok = g[g["dur_ok"]]
        rows.append({
            "year": int(y), "rows": int(n),
            "reply_usable_pct": pct(int(g["rep_calc_ok"].sum()), n),
            "valid_pairs": int(len(ok)),
            "median_days": q(ok["dur_days"], 50), "p75_days": q(ok["dur_days"], 75), "p90_days": q(ok["dur_days"], 90),
            "within_7d_pct": pct(int((ok["dur_days"] <= 7).sum()), len(ok)),
            "within_30d_pct": pct(int((ok["dur_days"] <= 30).sum()), len(ok)),
        })
    return pd.DataFrame(rows)


def main():
    t0 = time.time()
    OUT_DIR.mkdir(parents=True, exist_ok=True)
    files = sorted(glob.glob(str(IN_DIR / "eff_chunk_*.parquet")))
    if not files:
        print("no eff chunks found in", IN_DIR); sys.exit(1)
    df = pd.concat([pd.read_parquet(f) for f in files], ignore_index=True)
    print(f"loaded rows={len(df)} chunks={len(files)} elapsed={time.time()-t0:.1f}s", flush=True)
    res_all, d_all = summarize(df, "all_current_analytics_eligible")
    print(f"all_current done rows={len(df)} neg={res_all['anomalies']['negative_duration_rows']} elapsed={time.time()-t0:.1f}s", flush=True)
    dd = df.drop_duplicates("content_hash").drop_duplicates("pid").reset_index(drop=True)
    print(f"dedup rows={len(dd)}", flush=True)
    res_dedup, d_d = summarize(dd, "dedup_content_hash_then_pid")
    print(f"dedup done neg={res_dedup['anomalies']['negative_duration_rows']} elapsed={time.time()-t0:.1f}s", flush=True)
    city_table(d_all).to_csv(OUT_DIR / "BY_CITY_ALL_CURRENT.csv", index=False)
    city_table(d_d).to_csv(OUT_DIR / "BY_CITY_DEDUP.csv", index=False)
    platform_table(d_all).to_csv(OUT_DIR / "BY_PLATFORM_ALL_CURRENT.csv", index=False)
    platform_table(d_d).to_csv(OUT_DIR / "BY_PLATFORM_DEDUP.csv", index=False)
    year_table(d_d).to_csv(OUT_DIR / "BY_YEAR_DEDUP.csv", index=False)
    out = {
        "schema": "rads-response-efficiency-full-v1",
        "created_at": time.strftime("%Y-%m-%dT%H:%M:%S%z"),
        "naming": {
            "metric_name": "已记录回复时间差",
            "definition": "reply_datetime/date - message_datetime/date (days), platform-recorded reply time minus publish time.",
            "restriction": "Schema has ONE reply time field per message: cannot distinguish first reply vs latest reply. Do NOT call this 首次回应时长 unless reliable first-reply evidence exists.",
            "missing_handling": "Missing/unparseable/future reply dates are censored/missing, never treated as zero duration. Right-censoring for recent messages handled via observation-window denominators.",
            "negative_durations": "Excluded from duration distribution and reported separately as anomalies.",
        },
        "all_current": res_all,
        "dedup": res_dedup,
        "format_notes": "PYTHON_NOUSERSITE=1; durations in days; CSV tables written next to JSON (BY_CITY_*, BY_PLATFORM_*, BY_YEAR_DEDUP).",
    }
    (OUT_DIR / "RESPONSE_EFFICIENCY_FULL_V1.json").write_text(json.dumps(out, ensure_ascii=False, indent=2), encoding="utf-8")
    print(json.dumps({"all_rows": res_all["rows"], "all_neg": res_all["anomalies"]["negative_duration_rows"],
                      "dedup_rows": res_dedup["rows"], "dedup_neg": res_dedup["anomalies"]["negative_duration_rows"],
                      "dedup_median": res_dedup["valid_duration_pairs"]["duration_summary_nonnegative"]["median_days"]}, ensure_ascii=False))


if __name__ == "__main__":
    main()
