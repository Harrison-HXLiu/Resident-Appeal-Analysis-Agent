# -*- coding: utf-8 -*-
"""A6.1: build non-duplicated reporting-city mapping from V2 city codes."""
import json
import os

import polars as pl

import sys as _sys
import pathlib as _pl

for _p in _pl.Path(__file__).resolve().parents:
    if (_p / "legacy_paths.py").exists():
        _sys.path.insert(0, str(_p))
        break

from legacy_paths import project_root  # noqa: E402

ROOT = str(project_root())
WD = os.path.join(ROOT, "02_ACTIVE", "phase41_semantic_quality")
OUT = os.path.join(ROOT, "02_ACTIVE", "phase42_model_freeze", "geo")
FACTS = os.path.join(WD, "gate7", "research_message_facts_v2.parquet")
ADMIN = os.path.join(ROOT, "_phase4_semantic_delivery", "map_data", "city_admin_index.parquet")
MERGE = {"532301": "532300", "532601": "532600", "532901": "532900"}


def main():
    os.makedirs(OUT, exist_ok=True)
    admin = pl.read_parquet(ADMIN)
    # prefer matched_unique name for duplicate official codes
    pref = {}
    for r in admin.to_dicts():
        code = r["official_code"]
        if not code:
            continue
        cur = pref.get(code)
        if cur is None or (r["mapping_status"] == "matched_unique" and cur["mapping_status"] != "matched_unique"):
            pref[code] = r
    f = pl.scan_parquet(FACTS)
    city = f.filter(pl.col("city_code_official").is_not_null()
                    & (pl.col("city_code_official") != "unknown")) \
        .group_by("city_code_official").agg([
            pl.len().alias("total_messages"),
            pl.col("reply_date").is_not_null().sum().alias("replied_messages"),
        ]).collect(engine="streaming")
    ok = f.filter((pl.col("data_quality_status") == "ok")
                  & pl.col("city_code_official").is_not_null()
                  & (pl.col("city_code_official") != "unknown")) \
        .group_by("city_code_official").len().collect(engine="streaming") \
        .rename({"len": "classified_messages"})
    city = city.join(ok, on="city_code_official", how="left").with_columns(
        pl.col("classified_messages").fill_null(0))
    rows = []
    for r in city.to_dicts():
        code = r["city_code_official"]
        rep = MERGE.get(code, code)
        a = pref.get(rep, pref.get(code, {}))
        rows.append({
            "source_city_code": code, "reporting_city_id": rep,
            "city_name": a.get("city_name"), "province": a.get("province"),
            "region": a.get("region"), "map_feature_code": a.get("map_feature_code"),
            "mapping_status": "merged_county" if code in MERGE else a.get("mapping_status", "no_match"),
            "basis": "GB/T 2260 county code prefix + identical counts to parent row"
                     if code in MERGE else "city_admin_index matched_unique/no_match",
            "total_messages": r["total_messages"], "classified_messages": r["classified_messages"],
            "replied_messages": r["replied_messages"],
        })
    src = pl.DataFrame(rows)
    src.write_parquet(os.path.join(OUT, "source_city_to_reporting.parquet"))
    rep = src.group_by("reporting_city_id").agg([
        pl.col("total_messages").sum(), pl.col("classified_messages").sum(),
        pl.col("replied_messages").sum(),
        pl.col("city_name").first(), pl.col("province").first(),
        pl.col("region").first(), pl.col("map_feature_code").first(),
        pl.col("mapping_status").first(),
    ]).with_columns([
        (pl.col("classified_messages") / pl.col("total_messages")).round(6).alias("classification_coverage"),
        (pl.col("replied_messages") / pl.col("total_messages")).round(6).alias("reply_coverage"),
    ]).sort("total_messages", descending=True)
    rep.write_parquet(os.path.join(OUT, "reporting_city_index_v42.parquet"))
    unknown = f.filter(pl.col("city_code_official").is_null()
                       | (pl.col("city_code_official") == "unknown")) \
        .select(pl.len()).collect(engine="streaming").item()
    summary = {
        "source_codes": src.height, "reporting_cities": rep.height,
        "merged_county_codes": MERGE, "merged_rows": len(MERGE),
        "unknown_or_null_rows": unknown,
        "total_known_messages": int(rep["total_messages"].sum()),
        "basis_note": "county-level codes 532301/532601/532901 collapse to parent prefecture; "
                      "533400 uses matched_unique admin row; unknown retained separately",
        "caveat": "V2 297 is not used as final reportable count; final count is measured 294",
    }
    json.dump(summary, open(os.path.join(OUT, "GEO_MAPPING_REPORT.json"), "w",
                            encoding="utf-8"), ensure_ascii=False, indent=1)
    print(json.dumps(summary, ensure_ascii=False, indent=1))


if __name__ == "__main__":
    main()
