# -*- coding: utf-8 -*-
"""A6.1 reconciliation of 363/357/337/290/272/297/294 city counts."""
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
OUT = os.path.join(ROOT, "02_ACTIVE", "phase42_model_freeze", "geo")
ADMIN = os.path.join(ROOT, "_phase4_semantic_delivery", "map_data", "city_admin_index.parquet")
V1_MAP = os.path.join(ROOT, "_phase4_semantic_delivery", "map_data", "map_city_index.parquet")
V1_OV = os.path.join(ROOT, "_phase4_semantic_delivery", "map_data", "map_overview.json")
SRC = os.path.join(OUT, "source_city_to_reporting.parquet")
REP = os.path.join(OUT, "reporting_city_index_v42.parquet")
CAND = os.path.join(ROOT, "_phase25_overnight", "admin", "admin_mapping_candidate_v1.1.csv")
FACTS = os.path.join(ROOT, "02_ACTIVE", "phase41_semantic_quality", "gate7",
                     "research_message_facts_v2.parquet")


def main():
    ov = json.load(open(V1_OV, encoding="utf-8"))
    admin = pl.read_parquet(ADMIN)
    v1 = pl.read_parquet(V1_MAP)
    src = pl.read_parquet(SRC)
    rep = pl.read_parquet(REP)
    cand = pl.read_csv(CAND)
    cand_codes = cand.filter(pl.col("official_admin_code").is_not_null())
    v1_full = v1.filter(pl.col("coverage_status") == "full")

    facts = pl.scan_parquet(FACTS).select(["city_code_official"]).collect()
    known_codes = facts.filter(pl.col("city_code_official").is_not_null()
                               & (pl.col("city_code_official") != "unknown"))["city_code_official"]
    v2_codes = sorted(set(known_codes.to_list()))
    unknown_rows = facts.filter(pl.col("city_code_official").is_null()
                                | (pl.col("city_code_official") == "unknown")).height
    admin_533400 = admin.filter(pl.col("official_code") == "533400").select(
        ["city_id", "city_name", "map_feature_code", "mapping_status"]).to_dicts()
    county = src.filter(pl.col("source_city_code").is_in(["532301", "532601", "532901"]))
    county_parents = sorted(set(county["reporting_city_id"].to_list()))
    parent_in_v2 = {p: p in v2_codes for p in county_parents}
    parent_own_rows = src.filter(pl.col("source_city_code").is_in(county_parents)).select(
        ["source_city_code", "reporting_city_id", "total_messages"]).to_dicts()
    out = {
        "internal_city_keys": cand["internal_city_id"].n_unique(),
        "candidate_keys_with_official_code": cand_codes["internal_city_id"].n_unique(),
        "distinct_official_codes_nonnull": cand_codes["official_admin_code"].n_unique(),
        "admin_index_rows": admin.height,
        "admin_index_distinct_nonnull_codes": admin.filter(
            pl.col("official_code").is_not_null())["official_code"].n_unique(),
        "v1_map_internal_rows": v1.height,
        "v1_map_full_rows": v1_full.height,
        "v1_map_full_distinct_codes": v1_full["reporting_city_id"].n_unique(),
        "v1_map_overview_reported_cities": ov.get("reporting_cities_on_map"),
        "v2_facts_distinct_known_codes": len(v2_codes),
        "v2_unknown_or_null_rows": unknown_rows,
        "v2_known_rows": int(known_codes.len()),
        "reporting_cities_after_merge": rep.height,
        "reporting_source_codes": src.height,
        "merged_county_codes": sorted(county["source_city_code"].to_list()),
        "county_parent_codes": county_parents,
        "county_parent_also_in_v2_source": parent_in_v2,
        "county_rows": county.select(["source_city_code", "reporting_city_id", "total_messages",
                                      "classified_messages"]).to_dicts(),
        "parent_source_rows": parent_own_rows,
        "known_messages_in_reporting_index": int(rep["total_messages"].sum()),
        "unknown_plus_known_equals_total": unknown_rows + int(rep["total_messages"].sum()) == 4582548,
        "admin_533400_rows": admin_533400,
        "note_533400": "two internal rows share code 533400: one no_match (name 迪庆) and one "
                       "matched_unique (迪庆藏族自治州); reporting policy uses the matched_unique row, "
                       "so 533400 is reportable but source attribution of the short name stays unresolved",
    }
    json.dump(out, open(os.path.join(OUT, "A6_GEO_RECONCILIATION.json"), "w", encoding="utf-8"),
              ensure_ascii=False, indent=1)
    print(json.dumps(out, ensure_ascii=False, indent=1))


if __name__ == "__main__":
    main()
