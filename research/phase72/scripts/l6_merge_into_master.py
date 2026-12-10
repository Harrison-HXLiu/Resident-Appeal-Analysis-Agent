"""RADS Phase 7.2 / L6 v2+v3 — 把已验证的分市指标合并进 289 城主表（只填 Null，绝不覆盖）。

规则：
  * 依次读取 PROVINCIAL_CITY_METRICS_V2.csv 与 PROVINCIAL_CITY_METRICS_V3.csv；
    V2 优先，V3 只用于填充 V2 留下的空单元格。
  * 只填充主表中当前为 Null 的单元格；已有非空值一律保留并记入 skipped 列表。
  * 一律以 289 城为唯一口径；不引入 293/294 历史城市。
  * 输出为新文件 CITY_PROFILE_289_WITH_METRICS_V3.csv（原文件与 V2 产物均保持不变）。
"""
from __future__ import annotations

from pathlib import Path

import pandas as pd

ROOT = Path(r"E:\居民政治诉求分析AGENT\02_ACTIVE\phase72_teacher_multilabel")
OUT = ROOT / "05_city_profiles"

METRIC_COLS = {
    "gdp_yi": "gdp_yi",
    "gdp_per_capita_yuan": "gdp_per_capita_yuan",
    "permanent_pop_wan": "permanent_pop_wan",
    "urban_income_yuan": "urban_income_yuan",
    "rural_income_yuan": "rural_income_yuan",
    "all_income_yuan": "all_income_yuan",
    "first_industry_share": "first_industry_share",
    "second_industry_share": "second_industry_share",
    "third_industry_share": "third_industry_share",
}

MASTER_IN = OUT / "CITY_PROFILE_289_WITH_METRICS.csv"
MASTER_V2 = OUT / "CITY_PROFILE_289_WITH_METRICS_V2.csv"
MASTER_OUT = OUT / "CITY_PROFILE_289_WITH_METRICS_V3.csv"
FILLED_OUT = OUT / "CITY_METRICS_FILLED_CELLS_V3.csv"
SKIPPED_OUT = OUT / "CITY_METRICS_SKIPPED_EXISTING_V3.csv"


def load_long() -> pd.DataFrame:
    parts = []
    v2 = OUT / "PROVINCIAL_CITY_METRICS_V2.csv"
    v3 = OUT / "PROVINCIAL_CITY_METRICS_V3.csv"
    for p, tag in ((v2, "V2"), (v3, "V3")):
        if not p.exists():
            continue
        d = pd.read_csv(p)
        if not len(d):
            continue
        d["src_tag"] = tag
        parts.append(d)
    if not parts:
        raise SystemExit("V2/V3 均为空，终止合并")
    return pd.concat(parts, ignore_index=True)


def main() -> None:
    # 优先以 V2 合并产物为底表，保证 V2 已填内容一字不改；V3 只补 V2 留下的空位
    base = MASTER_V2 if MASTER_V2.exists() else MASTER_IN
    master = pd.read_csv(base)
    assert len(master) == 289, f"主表城市数应为 289，实际 {len(master)}"
    print(f"[base] {base.name}")
    long = load_long()

    # 同一 (city, metric) 多来源：V2 优先 → 年份新优先 → 证据片段长优先
    long["_prio"] = (long["src_tag"] == "V2").astype(int)
    long["_yr"] = long["reference_year"].fillna(0)
    long["_ev"] = long["evidence_snippet"].fillna("").str.len()
    long = long.sort_values(["city_name", "metric", "_prio", "_yr", "_ev"],
                            ascending=[True, True, False, False, False])
    best = long.drop_duplicates(subset=["city_name", "metric"], keep="first")

    for c in METRIC_COLS.values():
        if c not in master.columns:
            master[c] = pd.NA
        for suf in ("_src_url", "_year", "_org", "_evidence", "_unit", "_method"):
            if f"{c}{suf}" not in master.columns:
                master[f"{c}{suf}"] = pd.NA

    filled, skipped, unmatched = [], [], []
    idx_by_city = {n: i for i, n in enumerate(master["city_name"])}
    for r in best.itertuples():
        if r.city_name not in idx_by_city:
            unmatched.append(f"{r.province}/{r.city_name}")
            continue
        i = idx_by_city[r.city_name]
        col = METRIC_COLS[r.metric]
        cur = master.at[i, col]
        if pd.notna(cur):
            skipped.append({"city_name": r.city_name, "metric": r.metric,
                            "existing": cur, "new": r.value,
                            "source_url": r.source_url, "from": r.src_tag})
            continue
        master.at[i, col] = r.value
        master.at[i, f"{col}_src_url"] = r.source_url
        master.at[i, f"{col}_year"] = r.reference_year
        master.at[i, f"{col}_org"] = r.source_organization
        master.at[i, f"{col}_evidence"] = r.evidence_snippet[:200]
        master.at[i, f"{col}_unit"] = r.unit_original
        master.at[i, f"{col}_method"] = r.extraction_method
        filled.append({"city_name": r.city_name, "province": r.province,
                       "metric": r.metric, "value": r.value,
                       "reference_year": r.reference_year, "source_url": r.source_url,
                       "source_organization": r.source_organization,
                       "unit_original": r.unit_original,
                       "evidence_location": r.evidence_location,
                       "evidence_snippet": r.evidence_snippet[:200],
                       "from": r.src_tag})

    # 主表原有 provenance 列：仅在原本为空时回填
    if "metric_source_url" in master.columns:
        m = master["metric_source_url"].isna() & master["gdp_yi_src_url"].notna()
        master.loc[m, "metric_source_url"] = master.loc[m, "gdp_yi_src_url"]
        master.loc[m, "metric_reference_year"] = master.loc[m, "gdp_yi_year"]
        master.loc[m, "metric_source_org"] = master.loc[m, "gdp_yi_org"]
        master.loc[m, "extraction_method"] = master.loc[m, "gdp_yi_method"]

    master.to_csv(MASTER_OUT, index=False, encoding="utf-8-sig")
    pd.DataFrame(filled).to_csv(FILLED_OUT, index=False, encoding="utf-8-sig")
    pd.DataFrame(skipped).to_csv(SKIPPED_OUT, index=False, encoding="utf-8-sig")
    print(f"filled cells: {len(filled)} | skipped(existing non-null): {len(skipped)} "
          f"| unmatched city names: {len(set(unmatched))}")
    if unmatched:
        print("unmatched:", sorted(set(unmatched)))
    print(master[list(METRIC_COLS.values())].notna().sum().to_string())
    print("written:", MASTER_OUT)


if __name__ == "__main__":
    main()
