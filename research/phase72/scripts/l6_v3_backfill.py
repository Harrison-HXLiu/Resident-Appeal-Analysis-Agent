# -*- coding: utf-8 -*-
"""V3 补录：对 V3 中已落盘的城市，重新解析其来源公报页面，
把「该城市尚未收录」的指标补进去（只新增，绝不覆盖已有行）。

用法：
  python -s -u scripts/l6_v3_backfill.py [--dry]
"""
from __future__ import annotations

import argparse
import sys
from pathlib import Path

import pandas as pd

ROOT = Path(r"E:\居民政治诉求分析AGENT\02_ACTIVE\phase72_teacher_multilabel")
sys.path.insert(0, str(ROOT / "scripts"))

import l6_extract_lib as L  # noqa: E402
import l6_v3_pipeline as P  # noqa: E402

OUT = ROOT / "05_city_profiles"
V3 = OUT / "PROVINCIAL_CITY_METRICS_V3.csv"
BACK = OUT / "v3_shards" / "backfill.csv"


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--dry", action="store_true")
    a = ap.parse_args()

    d = pd.read_csv(V3)
    have = set(zip(d["city_name"], d["metric"]))
    # 每个城市取其第一条记录对应的来源页（与原流程同一 URL）
    src = d.drop_duplicates("city_name")[
        ["province", "city_name", "source_url", "source_title", "reference_year",
         "source_organization", "extraction_method"]]

    new_rows = []
    for r in src.itertuples():
        city, url = r.city_name, r.source_url
        if not isinstance(url, str) or not url.startswith("http"):
            print(f"[skip] {city} 无有效 source_url")
            continue
        try:
            st, raw, ct = P.cached_fetch(url)
        except Exception as e:
            print(f"[err ] {city} fetch {type(e).__name__}: {e}")
            continue
        if st != 200 or not raw:
            print(f"[err ] {city} status={st}")
            continue
        try:
            text, method, chunks = L.to_text(url, raw, str(P.WORK))
        except Exception as e:
            print(f"[err ] {city} parse {type(e).__name__}: {e}")
            continue
        res = L.extract_metrics(text, chunks)
        added = []
        for k, v in res.items():
            if not v["scope_ok"]:
                continue
            if (city, k) in have:
                continue
            have.add((city, k))
            added.append(k)
            new_rows.append({
                "province": r.province, "city_name": city, "metric": k,
                "value": v["value"], "raw_number": v["raw_number"],
                "unit_original": v["unit_original"],
                "unit_normalized": v["unit_normalized"],
                "reference_year": r.reference_year,
                "source_title": r.source_title, "source_url": url,
                "source_organization": r.source_organization,
                "admin_scope": "全市", "extraction_method": method,
                "evidence_location": v["evidence_location"],
                "evidence_snippet": v["evidence"][:300],
                "footnote_suspect": v["footnote_suspect"],
                "match_rule": v["pattern"],
                "retrieved_at": pd.Timestamp.now().isoformat(timespec="seconds"),
            })
        if added:
            print(f"[add ] {city}: {sorted(added)}")

    print(f"\n新增行数 = {len(new_rows)}")
    if new_rows and not a.dry:
        BACK.parent.mkdir(parents=True, exist_ok=True)
        P.append_rows(BACK, new_rows, P.COLS)
        print(f"已写入 {BACK}")


if __name__ == "__main__":
    main()
