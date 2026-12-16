#!/usr/bin/env python3
"""Phase 8.2 — full-scan statistics builder (supports partial or complete scan).
Joins full_scan_v1 predictions with shard metadata (city/platform_key/message_date) and produces
national/city/quarter L1-L2 tables + secondary/quality stats in full_scan_stats_v1/.
Run after phase82_full_scan_aggregate.py; safe to run on partial results (marks PARTIAL)."""
from __future__ import annotations

import glob
import json
import time
from pathlib import Path

import numpy as np
import pandas as pd

BASE = Path("/root/autodl-tmp/rads/outputs/phase82/national_rescan_v2_2026")
PRED = BASE / "full_scan_v1"
META = Path("/root/autodl-tmp/rads/datasets/phase82/national_full_scan_v1")
OUT = BASE / "full_scan_stats_v1"
TAX = Path("/root/autodl-tmp/rads/datasets/phase81/taxonomy/TAXONOMY_V01.json")


def main():
    t0 = time.time()
    OUT.mkdir(parents=True, exist_ok=True)
    tax = json.load(open(TAX, encoding="utf-8"))
    l1_name = {x["l1_id"]: x["l1_name"] for x in tax["l1"]}
    l2_name = {x["l2_id"]: x["l2_name"] for x in tax["l2"]}
    l2_l1 = {x["l2_id"]: x["l1_id"] for x in tax["l2"]}
    files = sorted(glob.glob(str(PRED / "shard_*.pred.parquet")))
    parts = []
    used_shards = 0
    for pf in files:
        tag = Path(pf).name.split(".")[0].replace("shard_", "")
        mf = META / f"fullscan_shard_{tag}.parquet"
        if not mf.exists():
            continue
        try:
            d = pd.read_parquet(pf, columns=["sample_id", "primary_l1", "primary_l2", "parse_ok", "legal_l2", "secondary_l2", "mean_logprob"]).astype({"sample_id": str})
            m = pd.read_parquet(mf, columns=["sample_id", "city", "platform_key", "message_date"]).astype({"sample_id": str})
        except Exception as e:
            print("skip invalid shard files", pf, str(e)[:120], flush=True)
            continue
        m = m.drop_duplicates("sample_id")
        j = d.merge(m, on="sample_id", how="left")
        j["sec_n"] = j["secondary_l2"].apply(lambda x: 0 if x is None else len(list(x)))
        parts.append(j[["sample_id", "primary_l1", "primary_l2", "parse_ok", "legal_l2", "sec_n", "mean_logprob", "city", "platform_key", "message_date"]])
        used_shards += 1
        if used_shards % 100 == 0:
            print(f"loaded {used_shards} shards elapsed={time.time()-t0:.1f}s", flush=True)
    if not parts:
        raise SystemExit("no pred shards with metadata")
    df = pd.concat(parts, ignore_index=True)
    df = df.drop_duplicates("sample_id")
    n = len(df)
    df["message_date"] = df["message_date"].astype(str)
    df["year"] = pd.to_numeric(df["message_date"].str[:4], errors="coerce")
    df["month"] = pd.to_numeric(df["message_date"].str[5:7], errors="coerce")
    df["quarter"] = df["year"].astype("Int64").astype(str) + "Q" + ((df["month"] - 1) // 3 + 1).clip(lower=1, upper=4).astype("Int64").astype(str)
    complete = bool(n == 1992550)
    # national distributions
    l1c = df["primary_l1"].value_counts()
    l1df = pd.DataFrame({"l1_id": l1c.index, "l1_name": [l1_name.get(x, "") for x in l1c.index], "count": l1c.values,
                         "share_pct": np.round(100.0 * l1c.values / n, 4)})
    l1df.to_csv(OUT / "NATIONAL_L1_DISTRIBUTION.csv", index=False, encoding="utf-8-sig")
    l2c = df["primary_l2"].value_counts()
    l2df = pd.DataFrame({"l2_id": l2c.index, "l2_name": [l2_name.get(x, "") for x in l2c.index], "l1_id": [l2_l1.get(x, "") for x in l2c.index],
                         "count": l2c.values, "share_pct": np.round(100.0 * l2c.values / n, 4)})
    l2df.to_csv(OUT / "NATIONAL_L2_DISTRIBUTION.csv", index=False, encoding="utf-8-sig")
    # by city (L1 long + top10 L2)
    city_l1 = df.groupby(["city", "primary_l1"]).size().reset_index(name="count")
    tot = df.groupby("city").size().reset_index(name="city_rows")
    city_l1 = city_l1.merge(tot, on="city", how="left")
    city_l1["share_pct"] = np.round(100.0 * city_l1["count"] / city_l1["city_rows"], 3)
    city_l1["l1_name"] = city_l1["primary_l1"].map(l1_name)
    city_l1.to_csv(OUT / "BY_CITY_L1.csv", index=False, encoding="utf-8-sig")
    rows_top = []
    for city, g in df.groupby("city"):
        vc = g["primary_l2"].value_counts().head(10)
        for r, (lid, cnt) in enumerate(vc.items(), 1):
            rows_top.append({"city": city, "rank": r, "l2_id": lid, "l2_name": l2_name.get(lid, ""), "count": int(cnt),
                             "share_pct": round(100.0 * cnt / len(g), 3), "city_rows": int(len(g))})
    pd.DataFrame(rows_top).to_csv(OUT / "BY_CITY_TOP10_L2.csv", index=False, encoding="utf-8-sig")
    # by quarter x L1
    ql1 = df.groupby(["quarter", "primary_l1"]).size().reset_index(name="count")
    qtot = df.groupby("quarter").size().reset_index(name="quarter_rows")
    ql1 = ql1.merge(qtot, on="quarter", how="left")
    ql1["share_pct"] = np.round(100.0 * ql1["count"] / ql1["quarter_rows"], 3)
    ql1["l1_name"] = ql1["primary_l1"].map(l1_name)
    ql1.to_csv(OUT / "BY_QUARTER_L1.csv", index=False, encoding="utf-8-sig")
    # by top platform x L1
    top_plats = df["platform_key"].value_counts().head(30).index
    pl1 = df[df["platform_key"].isin(top_plats)].groupby(["platform_key", "primary_l1"]).size().reset_index(name="count")
    ptot = df[df["platform_key"].isin(top_plats)].groupby("platform_key").size().reset_index(name="platform_rows")
    pl1 = pl1.merge(ptot, on="platform_key", how="left")
    pl1["share_pct"] = np.round(100.0 * pl1["count"] / pl1["platform_rows"], 3)
    pl1.to_csv(OUT / "BY_TOP30_PLATFORM_L1.csv", index=False, encoding="utf-8-sig")
    summ = {"schema": "rads-national-full-scan-stats-v1", "generated_at": time.strftime("%Y-%m-%dT%H:%M:%S%z"),
            "status": "COMPLETE" if complete else "PARTIAL", "rows": int(n), "expected_rows": 1992550, "shards_used": int(used_shards),
            "parse_rate": float(df["parse_ok"].mean()), "legal_l2_rate": float(df["legal_l2"].mean()),
            "active_l1": int(df["primary_l1"].nunique()), "active_l2": int(df["primary_l2"].nunique()),
            "secondary_nonempty": int((df["sec_n"] > 0).sum()), "secondary_nonempty_rate": round(float((df["sec_n"] > 0).mean()), 5),
            "cities": int(df["city"].nunique()), "platforms": int(df["platform_key"].nunique()),
            "quarters": int(df["quarter"].nunique()), "l1_distribution_top5": l1df.head(5).to_dict(orient="records"),
            "l2_distribution_top10": l2df.head(10).to_dict(orient="records"),
            "note": "Labels are SFT v3_r16 constrained predictions (AI reference, not human gold). Partial results must be labelled PARTIAL; do not publish partial tables as full national statistics."}
    (OUT / "FULL_SCAN_STATS_V1.json").write_text(json.dumps(summ, ensure_ascii=False, indent=2), encoding="utf-8")
    print(json.dumps({k: summ[k] for k in ["status", "rows", "shards_used", "parse_rate", "legal_l2_rate", "active_l1", "active_l2", "secondary_nonempty_rate", "cities", "quarters", "platforms"]}, ensure_ascii=False))


if __name__ == "__main__":
    main()
