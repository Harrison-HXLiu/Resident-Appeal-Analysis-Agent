"""RADS L6 v3 — 把并行分片（v3_shards/*.csv）与已写入的主 V3 合并去重，生成最终
05_city_profiles/PROVINCIAL_CITY_METRICS_V3.csv（18 列，与 V2 同构）。
"""
from __future__ import annotations

from pathlib import Path

import pandas as pd

ROOT = Path(r"E:\居民政治诉求分析AGENT\02_ACTIVE\phase72_teacher_multilabel")
OUT = ROOT / "05_city_profiles"
SH = OUT / "v3_shards"

COLS = ["province", "city_name", "metric", "value", "raw_number", "unit_original",
        "unit_normalized", "reference_year", "source_title", "source_url",
        "source_organization", "admin_scope", "extraction_method", "evidence_location",
        "evidence_snippet", "footnote_suspect", "match_rule", "retrieved_at"]


def main() -> None:
    parts = []
    main_v3 = OUT / "PROVINCIAL_CITY_METRICS_V3.csv"
    if main_v3.exists():
        d = pd.read_csv(main_v3)
        if len(d):
            d["_shard"] = "main"
            parts.append(d)
    if SH.exists():
        for f in sorted(SH.glob("*.csv")):
            if f.name.endswith(("_log.csv", "_idx.csv")):
                continue
            d = pd.read_csv(f)
            if len(d):
                d["_shard"] = f.stem
                parts.append(d)
    if not parts:
        raise SystemExit("没有任何 V3 分片")
    all_ = pd.concat(parts, ignore_index=True)
    for c in COLS:
        if c not in all_.columns:
            all_[c] = pd.NA
    all_ = all_[COLS + ["_shard"]]
    all_["_yr"] = pd.to_numeric(all_["reference_year"], errors="coerce").fillna(0)
    all_["_ev"] = all_["evidence_snippet"].fillna("").astype(str).str.len()
    all_ = all_.sort_values(["city_name", "metric", "_yr", "_ev"],
                            ascending=[True, True, False, False])
    best = all_.drop_duplicates(subset=["city_name", "metric"], keep="first")
    best[COLS].to_csv(main_v3, index=False, encoding="utf-8-sig")
    print(f"V3 rows={len(best)} cities={best['city_name'].nunique()} "
          f"provinces={sorted(best['province'].unique())}")
    print(best.groupby("metric").size().to_string())
    print("\nper-shard contribution:")
    print(best.groupby("_shard").size().to_string())

    # 合并日志与索引（仅供追溯）
    logs = [pd.read_csv(f) for f in sorted(SH.glob("*_log.csv"))] if SH.exists() else []
    if main_v3.exists() and (OUT / "PROVINCIAL_CITY_METRICS_V3_LOG.csv").exists():
        pass
    if logs:
        pd.concat(logs, ignore_index=True).to_csv(
            OUT / "PROVINCIAL_CITY_METRICS_V3_LOG.csv", index=False, encoding="utf-8-sig")
    idxs = [pd.read_csv(f) for f in sorted(SH.glob("*_idx.csv"))] if SH.exists() else []
    if idxs:
        pd.concat(idxs, ignore_index=True).to_csv(
            OUT / "PROVINCIAL_CITY_COMMUNIQUE_INDEX_V3.csv", index=False,
            encoding="utf-8-sig")


if __name__ == "__main__":
    main()
