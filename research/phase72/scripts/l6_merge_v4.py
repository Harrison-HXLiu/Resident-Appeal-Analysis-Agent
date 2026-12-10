"""RADS Phase 7.2 / 工作线B — 合并 V4 省级分片进 289 城主表（仅填空，不覆盖已有值）。"""
from __future__ import annotations

import glob
import sys
import io
from pathlib import Path

import pandas as pd

sys.stdout = io.TextIOWrapper(sys.stdout.buffer, encoding="utf-8")

K = Path(__file__).resolve().parents[1]
CP = K / "05_city_profiles"
MASTER = CP / "CITY_PROFILE_289_WITH_METRICS_V3.csv"

PROV = ["src_url", "year", "org", "evidence", "unit", "method"]
NEW_METRICS = ["registered_pop_wan", "urbanization_rate"]


def main() -> None:
    shards = sorted(glob.glob(str(CP / "v4_shards" / "*_metrics.csv")))
    parts = [pd.read_csv(f) for f in shards]
    v4 = pd.concat(parts, ignore_index=True)
    v4.to_csv(CP / "PROVINCIAL_CITY_METRICS_V4.csv", index=False, encoding="utf-8-sig")
    print("shards", [Path(s).name for s in shards], "rows", len(v4),
          "cities", v4["city_name"].nunique(), "provinces", sorted(v4["province"].unique()))

    m = pd.read_csv(MASTER)
    for metric in NEW_METRICS:
        if metric not in m.columns:
            m[metric] = pd.NA
            for p in PROV:
                m[f"{metric}_{p}"] = pd.NA

    name2idx = {}
    for i, row in m.iterrows():
        name2idx.setdefault(str(row["city_name"]).strip(), i)

    filled, skipped, unmatched = [], [], []
    for _, r in v4.iterrows():
        city = str(r["city_name"]).strip()
        metric = r["metric"]
        if metric not in m.columns:
            continue
        if city not in name2idx:
            unmatched.append((city, r["province"]))
            continue
        i = name2idx[city]
        if pd.notna(m.at[i, metric]):
            skipped.append({"city_name": city, "metric": metric,
                            "existing": m.at[i, metric], "new": r["value"]})
            continue
        m.at[i, metric] = r["value"]
        m.at[i, f"{metric}_src_url"] = r["source_url"]
        m.at[i, f"{metric}_year"] = r["reference_year"]
        m.at[i, f"{metric}_org"] = r["source_organization"]
        m.at[i, f"{metric}_evidence"] = r.get("evidence_text", r.get("raw_number"))
        m.at[i, f"{metric}_unit"] = r["unit_normalized"]
        m.at[i, f"{metric}_method"] = r.get("extraction_method", "v4_provincial_adapter")
        filled.append({"city_name": city, "province": r["province"], "metric": metric,
                       "value": r["value"], "reference_year": r["reference_year"],
                       "source_url": r["source_url"], "admin_scope": r["admin_scope"]})

    m.to_csv(CP / "CITY_PROFILE_289_WITH_METRICS_V4.csv", index=False, encoding="utf-8-sig")
    pd.DataFrame(filled).to_csv(CP / "CITY_METRICS_FILLED_CELLS_V4.csv", index=False, encoding="utf-8-sig")
    pd.DataFrame(skipped).to_csv(CP / "CITY_METRICS_SKIPPED_EXISTING_V4.csv", index=False, encoding="utf-8-sig")

    print("filled cells", len(filled), "| skipped existing", len(skipped), "| unmatched cities", len(set(unmatched)))
    if unmatched:
        print("unmatched sample", sorted(set(unmatched))[:10])
    core = ["gdp_yi", "gdp_per_capita_yuan", "permanent_pop_wan", "urban_income_yuan",
            "rural_income_yuan", "all_income_yuan", "registered_pop_wan", "urbanization_rate"]
    print("\ncoverage after V4 (289 cities):")
    for c in core:
        if c in m.columns:
            print(f"  {c}: {int(m[c].notna().sum())}")
    have5 = m[["gdp_yi", "permanent_pop_wan", "urban_income_yuan", "rural_income_yuan"]].notna().all(axis=1)
    print("  four core metrics complete:", int(have5.sum()))


if __name__ == "__main__":
    main()
