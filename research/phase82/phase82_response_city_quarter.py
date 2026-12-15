#!/usr/bin/env python3
"""Phase 8.2 — full-history city x quarter response efficiency (recorded reply time difference) tables.
Uses the compact full-history extract (all 4,582,548 current rows) on AutoDL CPU; complements BY_CITY/BY_PLATFORM/BY_YEAR.
Outputs BY_CITY_QUARTER.csv + CITY_QUARTER_RESPONSE_SUMMARY_V1.json to outputs/phase82/response_efficiency_full_v1/."""
from __future__ import annotations

import glob
import json
import time
from pathlib import Path

import numpy as np
import pandas as pd

SRC = "/root/autodl-tmp/rads/datasets/phase82/response_v1/eff_chunk_*.parquet"
OUT = Path("/root/autodl-tmp/rads/outputs/phase82/response_efficiency_full_v1")
CUTOFF = pd.Timestamp("2026-12-14 23:59:59")


def pct(a, b):
    return np.where(b > 0, 100.0 * a / np.maximum(b, 1), np.nan)


def main():
    t0 = time.time()
    files = sorted(glob.glob(SRC))
    cols = ["city", "province", "platform_key", "message_date", "message_datetime", "reply_date", "reply_datetime"]
    df = pd.concat([pd.read_parquet(f, columns=cols) for f in files], ignore_index=True)
    print(f"loaded rows={len(df)} elapsed={time.time()-t0:.1f}s", flush=True)
    msg_dt = pd.to_datetime(df["message_datetime"], errors="coerce").combine_first(pd.to_datetime(df["message_date"], errors="coerce", format="mixed"))
    rep_dt = pd.to_datetime(df["reply_datetime"], errors="coerce").combine_first(pd.to_datetime(df["reply_date"], errors="coerce", format="mixed"))
    msg_ok = msg_dt.notna() & (msg_dt <= CUTOFF)
    rep_ok = rep_dt.notna() & (rep_dt <= CUTOFF)
    both = msg_ok & rep_ok
    dur = (rep_dt - msg_dt).dt.total_seconds() / 86400.0
    dur_ok = both & (dur >= 0)
    neg = both & (dur < 0)
    year = msg_dt.dt.year.astype("Int64")
    quarter_num = ((msg_dt.dt.month - 1) // 3 + 1).astype("Int64").clip(1, 4)
    q = year.astype(str) + "Q" + quarter_num.astype(str)
    q = q.where(msg_dt.notna(), "UNKNOWN")
    d = pd.DataFrame({"city": df["city"], "quarter": q, "msg_ok": msg_ok.values, "rep_ok": rep_ok.values,
                      "both": both.values, "dur_ok": dur_ok.values, "neg": neg.values, "dur": dur.where(dur_ok).values})
    d["den30"] = (msg_ok & (msg_dt <= CUTOFF - pd.Timedelta(days=30))).values
    d["obs30"] = (d["den30"] & d["dur_ok"] & (d["dur"] <= 30)).values
    d["w7"] = (d["dur_ok"] & (d["dur"] <= 7)).astype(float).where(d["dur_ok"])
    d["w30"] = (d["dur_ok"] & (d["dur"] <= 30)).astype(float).where(d["dur_ok"])
    g = d.groupby(["city", "quarter"], dropna=False, observed=True)
    res = g.agg(rows=("msg_ok", "size"), msg_usable=("msg_ok", "sum"), reply_usable=("rep_ok", "sum"), valid_pairs=("both", "sum"),
                negative_pairs=("neg", "sum"), drag_ok=("dur_ok", "sum"), obs30_den=("den30", "sum"), obs30_num=("obs30", "sum"),
                within7d=("w7", "mean"), within30d=("w30", "mean")).reset_index()
    ok = d[d["dur_ok"]].groupby(["city", "quarter"], observed=True)["dur"]
    qs = ok.quantile([0.5, 0.75, 0.9]).unstack().reset_index().rename(columns={0.5: "median_days", 0.75: "p75_days", 0.9: "p90_days"})
    res = res.merge(qs, on=["city", "quarter"], how="left")
    res["msg_usable_pct"] = np.round(pct(res["msg_usable"], res["rows"]), 3)
    res["reply_usable_pct"] = np.round(pct(res["reply_usable"], res["rows"]), 3)
    res["within7d_pct"] = np.round(100.0 * res["within7d"], 3)
    res["within30d_pct"] = np.round(100.0 * res["within30d"], 3)
    res["reply_rate_30d_pct"] = np.round(pct(res["obs30_num"], res["obs30_den"]), 3)
    res = res[["city", "quarter", "rows", "msg_usable", "msg_usable_pct", "reply_usable", "reply_usable_pct", "valid_pairs",
               "negative_pairs", "drag_ok", "median_days", "p75_days", "p90_days", "within7d_pct", "within30d_pct",
               "obs30_den", "obs30_num", "reply_rate_30d_pct"]]
    res = res.sort_values(["city", "quarter"]).reset_index(drop=True)
    res.to_csv(OUT / "BY_CITY_QUARTER.csv", index=False, encoding="utf-8-sig")
    summ = {"schema": "rads-response-efficiency-city-quarter-v1", "generated_at": time.strftime("%Y-%m-%dT%H:%M:%S%z"),
            "rows_input": int(len(df)), "city_quarter_groups": int(len(res)), "cities": int(res["city"].nunique()),
            "quarters": int(res["quarter"].nunique()), "metric_name": "已记录回复时间差", "observation_cutoff": str(CUTOFF),
            "note": "City x quarter aggregates from all 4,582,548 current rows; durations in days among valid non-negative pairs; reply_rate_30d uses messages with >=30d observed window; missing/negative/future handled as in RESPONSE_EFFICIENCY_FULL_V1.json.",
            "elapsed_s": round(time.time() - t0, 1)}
    (OUT / "CITY_QUARTER_RESPONSE_SUMMARY_V1.json").write_text(json.dumps(summ, ensure_ascii=False, indent=2), encoding="utf-8")
    print(json.dumps({k: summ[k] for k in ["rows_input", "city_quarter_groups", "cities", "quarters", "elapsed_s"]}, ensure_ascii=False))


if __name__ == "__main__":
    main()
