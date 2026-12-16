#!/usr/bin/env python3
"""Phase 8.2 — sensitivity check of candidate '城市特色' reference metrics (re-check candidate standards):
A) 45-city equal-weight mean of S80K city shares (currently used in city briefs),
B) pooled S80K 80K-sample share, C) pooled all-100K share,
D) same city-size-group equal-weight peers (V94 city_size_group_2022, excluding target city).
For the 14 brief cities' recent window (2023-2026 if >=150 rows else all), compares top-2 over-represented L2
candidate topics under each reference and reports whether the selected '本市特色' set changes by reference choice."""
from __future__ import annotations

import glob
import json
import time
from collections import Counter, defaultdict
from pathlib import Path

import numpy as np
import pandas as pd

RA = Path("/root/autodl-tmp/rads/outputs/phase82/report_analytics_v1")
V94 = Path("/root/autodl-tmp/rads/datasets/phase82/report_inputs/CITY_PROFILE_289_WITH_METRICS_V94.csv")


def main():
    t0 = time.time()
    an = json.load(open(RA / "REPORT_ANALYTICS_V1.json", encoding="utf-8"))
    cities = an["city_briefs"]["cities"]
    df = pd.read_parquet(RA / "labeled_100k_v2expand_v1.parquet", columns=["stratum", "city", "primary_l2", "year_i"])
    df["year_i"] = pd.to_numeric(df["year_i"], errors="coerce")
    S80 = df[df["stratum"] == "S80K_CITY_STRATIFIED"]
    s80_counts = S80["city"].value_counts()
    s80_cities = sorted(s80_counts[s80_counts >= 200].index.tolist())
    # reference A: equal-weight mean of per-city L2 shares over S80K cities (all rows)
    per_city_dist = {}
    for c in s80_cities:
        sub = S80[S80["city"] == c]
        vc = sub["primary_l2"].value_counts(normalize=True) * 100.0
        per_city_dist[c] = vc.to_dict()
    all_l2 = sorted({k for d in per_city_dist.values() for k in d})
    refA = {l2: float(np.mean([per_city_dist[c].get(l2, 0.0) for c in s80_cities])) for l2 in all_l2}
    # reference B: pooled S80K
    vcB = S80["primary_l2"].value_counts(normalize=True) * 100.0
    refB = vcB.to_dict()
    # reference C: pooled 100K
    vcC = df["primary_l2"].value_counts(normalize=True) * 100.0
    refC = vcC.to_dict()
    # reference D: same-size-group equal-weight peers using V94
    v94 = pd.read_csv(V94, encoding="utf-8-sig").rename(columns={"city_name": "city"}) if V94.exists() else pd.DataFrame(columns=["city", "city_size_group_2022"])
    sz_map = dict(zip(v94["city"].astype(str), v94["city_size_group_2022"].astype(str)))
    group_of = {c: sz_map.get(c, "UNKNOWN") for c in s80_cities}
    def refD_for(city):
        g = group_of.get(city, "UNKNOWN")
        if g in ("UNKNOWN", "nan", ""):
            return None, g, 0
        peers = [c for c in s80_cities if group_of.get(c) == g and c != city]
        if not peers:
            return None, g, 0
        return {l2: float(np.mean([per_city_dist[c].get(l2, 0.0) for c in peers])) for l2 in all_l2}, g, len(peers)
    rows = []
    for city in cities:
        sub_all = df[df["city"] == city]
        sub_recent = sub_all[sub_all["year_i"] >= 2023]
        rec = sub_recent if len(sub_recent) >= 150 else sub_all
        vc = rec["primary_l2"].value_counts()
        shares = (vc / max(1, len(rec)) * 100.0).to_dict()
        rD, grp, npeers = refD_for(city)
        refs = {"A_45city_equal": refA, "B_S80K_pooled": refB, "C_100K_pooled": refC}
        if rD is not None:
            refs["D_same_size_group_equal"] = rD
        top2 = {}
        for rn, rf in refs.items():
            diffs = []
            for l2, cnt in vc.items():
                if cnt >= 3 and l2 in rf:
                    diffs.append((l2, float(shares[l2] - rf[l2]), int(cnt), float(shares[l2]), float(rf[l2])))
            diffs.sort(key=lambda x: -x[1])
            top2[rn] = [{"l2_id": k, "diff_pp": round(d, 2), "city_share_pct": round(cs, 2), "ref_pct": round(rs, 2), "count": cnt} for k, d, cnt, cs, rs in diffs[:2]]
        sets = {rn: tuple(x["l2_id"] for x in v) for rn, v in top2.items()}
        base = sets.get("A_45city_equal", ())
        same = {rn: (set(sets.get(rn, ())) == set(base)) for rn in sets if rn != "A_45city_equal"}
        same_order = {rn: (sets.get(rn) == base) for rn in sets if rn != "A_45city_equal"}
        rows.append({"city": city, "recent_rows": int(len(rec)), "window": "2023-2026" if len(sub_recent) >= 150 else "all-years",
                     "v94_size_group": grp, "same_size_peers": npeers, "top2_by_reference": top2,
                     "same_top2_set_as_A": same, "same_top2_order_as_A": same_order,
                     "top2_A": [x["l2_id"] for x in top2.get("A_45city_equal", [])],
                     "top2_D": [x["l2_id"] for x in top2.get("D_same_size_group_equal", [])] if "D_same_size_group_equal" in top2 else None})
    flat = []
    for r in rows:
        for rn, items in r["top2_by_reference"].items():
            for rank, it in enumerate(items, 1):
                flat.append({"city": r["city"], "reference": rn, "rank": rank, **it})
    pd.DataFrame(flat).to_csv(RA / "REFERENCE_METRIC_SENSITIVITY_V1.csv", index=False, encoding="utf-8-sig")
    def agreement(rn):
        vals = [r["same_top2_set_as_A"].get(rn) for r in rows if r["same_top2_set_as_A"].get(rn) is not None]
        return round(float(np.mean(vals)), 4) if vals else None
    summ = {"schema": "rads-reference-metric-sensitivity-v1", "generated_at": time.strftime("%Y-%m-%dT%H:%M:%S%z"),
            "cities": cities, "s80_cities": len(s80_cities),
            "references": {"A_45city_equal": "45-city equal-weight mean of S80K city L2 shares (used in v1 briefs)", "B_S80K_pooled": "pooled share across S80K 80K rows", "C_100K_pooled": "pooled share across all 100K rows", "D_same_size_group_equal": "equal-weight peers in same V94 city_size_group_2022 excluding target city (if peers exist)"},
            "top2_set_agreement_with_A": {k: agreement(k) for k in ["B_S80K_pooled", "C_100K_pooled", "D_same_size_group_equal"]},
            "cities_with_D": sum(1 for r in rows if r["top2_D"] is not None),
            "rows": rows,
            "note": "Candidate metrics are not client-confirmed standards; top-2 '本市特色' topics can change with reference choice (see same_top2_set_as_A), so briefs must state the reference explicitly and avoid presenting candidate references as official rules.",
            "elapsed_s": round(time.time() - t0, 1)}
    (RA / "REFERENCE_METRIC_SENSITIVITY_V1.json").write_text(json.dumps(summ, ensure_ascii=False, indent=2), encoding="utf-8")
    print(json.dumps({k: summ[k] for k in ["top2_set_agreement_with_A", "cities_with_D", "elapsed_s"]}, ensure_ascii=False))


if __name__ == "__main__":
    main()
