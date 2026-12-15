#!/usr/bin/env python3
"""Phase 8.2 — assemble city x quarter brief fact packs from:
  full_scan_city_quarter_v1/CITY_QUARTER_{SUMMARY,L1,TOP10_L2}.csv (topic structure; partial-safe),
  response_efficiency_full_v1/BY_CITY_QUARTER.csv (recorded reply time difference; full formal history),
  V94 city attributes CSV (province/region/city size/economy; missing stays missing).
Outputs CITY_QUARTER_BRIEF_FACTS_V1.jsonl + CITY_QUARTER_BRIEF_FACTS_SUMMARY_V1.json. Partial-safe."""
from __future__ import annotations

import json
import time
from collections import defaultdict
from pathlib import Path

import pandas as pd

BASE = Path("/root/autodl-tmp/rads/outputs/phase82/national_rescan_v2_2026")
CQ = BASE / "full_scan_city_quarter_v1"
RESP = Path("/root/autodl-tmp/rads/outputs/phase82/response_efficiency_full_v1/BY_CITY_QUARTER.csv")
V94 = Path("/root/autodl-tmp/rads/datasets/phase82/report_inputs/CITY_PROFILE_289_WITH_METRICS_V94.csv")


def main():
    t0 = time.time()
    s_path = CQ / "CITY_QUARTER_SUMMARY.csv"
    if not s_path.exists():
        raise SystemExit("run phase82_full_scan_city_quarter.py first")
    summ = pd.read_csv(s_path, dtype={"quarter": str})
    l1 = pd.read_csv(CQ / "CITY_QUARTER_L1.csv", dtype={"quarter": str})
    top = pd.read_csv(CQ / "CITY_QUARTER_TOP10_L2.csv", dtype={"quarter": str})
    resp = pd.read_csv(RESP, dtype={"quarter": str}) if RESP.exists() else pd.DataFrame()
    v94 = pd.read_csv(V94, encoding="utf-8-sig").rename(columns={"city_name": "city"}) if V94.exists() else pd.DataFrame()
    v94cols = [c for c in ["city", "province", "region_official", "urban_population_2022", "city_size_group_2022", "gdp_yi", "gdp_yi_year", "gdp_per_capita_yuan", "gdp_per_capita_yuan_year", "urban_income_yuan", "urban_income_yuan_year", "permanent_pop_wan", "resource_city_2013"] if c in v94.columns]
    vmap = v94[v94cols].drop_duplicates("city").set_index("city").to_dict(orient="index") if v94cols else {}
    rmap = resp.set_index(["city", "quarter"]).to_dict(orient="index") if len(resp) else {}
    l1g = defaultdict(list)
    for r in l1.itertuples(index=False):
        l1g[(r.city, r.quarter)].append({"l1_id": r.l1_id, "l1_name": r.l1_name, "count": int(r.count), "share_pct": float(r.share_pct)})
    topg = defaultdict(list)
    for r in top.itertuples(index=False):
        topg[(r.city, r.quarter)].append({"rank": int(r.rank), "l2_id": r.l2_id, "l2_name": r.l2_name, "count": int(r.count), "share_pct": float(r.share_pct)})
    out_rows = []
    for r in summ.itertuples(index=False):
        key = (r.city, str(r.quarter))
        rv = rmap.get(key)
        resp_fact = None
        if rv:
            resp_fact = {"rows": int(rv.get("rows", 0)), "reply_usable_pct": rv.get("reply_usable_pct"), "valid_pairs": int(rv.get("valid_pairs", 0)),
                         "median_days": rv.get("median_days"), "p75_days": rv.get("p75_days"), "p90_days": rv.get("p90_days"),
                         "within7d_pct": rv.get("within7d_pct"), "reply_rate_30d_pct": rv.get("reply_rate_30d_pct")}
        va = vmap.get(r.city, {})
        va_clean = {k: (None if (isinstance(v, float) and pd.isna(v)) else v) for k, v in va.items()}
        out_rows.append({"city": r.city, "quarter": str(r.quarter), "topic_rows": int(r.rows), "top_l1_id": r.top_l1_id, "top_l1_name": r.top_l1_name,
                         "top_l1_share_pct": float(r.top_l1_share_pct), "l1_shares": l1g.get(key, []), "top10_l2": topg.get(key, []),
                         "response_recorded_reply_diff": resp_fact, "v94_attributes": va_clean,
                         "coverage_flag": "low" if int(r.rows) < 100 else "normal",
                         "notes": "Topic stats from full-scan candidate labels (AI reference, partial-safe); response stats from full formal history (single reply-time field, 已记录回复时间差); missing attrs not imputed."})
    out_path = CQ / "CITY_QUARTER_BRIEF_FACTS_V1.jsonl"
    with open(out_path, "w", encoding="utf-8") as f:
        for row in out_rows:
            f.write(json.dumps(row, ensure_ascii=False) + "\n")
    summary = {"schema": "rads-city-quarter-brief-facts-v1", "generated_at": time.strftime("%Y-%m-%dT%H:%M:%S%z"),
               "city_quarters": len(out_rows), "cities": len({r["city"] for r in out_rows}), "quarters": len({r["quarter"] for r in out_rows}),
               "with_response_stats": sum(1 for r in out_rows if r["response_recorded_reply_diff"]), "with_v94_attrs": sum(1 for r in out_rows if r["v94_attributes"]),
               "note": "Partial until full scan completes; do not publish as full national history before formal model/statistics approval.",
               "elapsed_s": round(time.time() - t0, 1)}
    (CQ / "CITY_QUARTER_BRIEF_FACTS_SUMMARY_V1.json").write_text(json.dumps(summary, ensure_ascii=False, indent=2), encoding="utf-8")
    print(json.dumps(summary, ensure_ascii=False))


if __name__ == "__main__":
    main()
