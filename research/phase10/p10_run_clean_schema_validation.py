#!/usr/bin/env python3
from __future__ import annotations

import json
from pathlib import Path

import numpy as np
import pandas as pd
import pyarrow.parquet as pq
import pandera.pandas as pa
import frictionless

VIEWS = Path("/root/autodl-tmp/p10_academic_datasets/views")
OUT = Path("/root/autodl-tmp/p10_academic_datasets/academic_schema_validation_pandera_frictionless.json")

REF_COLS = list(pq.ParquetFile("/root/autodl-tmp/p93_persistent/candidate_asset_base/unified_candidates_canonical_verified.parquet").schema_arrow.names)
assert len(REF_COLS) == 58

ref_schema = pq.ParquetFile("/root/autodl-tmp/p93_persistent/candidate_asset_base/unified_candidates_canonical_verified.parquet").schema_arrow

cols_spec = {}
for f in ref_schema:
    t = str(f.type)
    if t == "bool":
        cols_spec[f.name] = pa.Column(bool, nullable=True, required=True)
    elif t == "int64":
        cols_spec[f.name] = pa.Column(pd.Int64Dtype(), nullable=True, required=True, checks=pa.Check.in_range(0, 3650) if f.name == "response_efficiency_days" else None)
    else:
        cols_spec[f.name] = pa.Column(str, nullable=True, required=True)
cols_spec["record_id"] = pa.Column(str, nullable=False, required=True, checks=pa.Check(lambda s: s.str.len() > 0, error="record_id_nonempty"))
cols_spec["content_masked"] = pa.Column(str, nullable=False, required=True, checks=pa.Check(lambda s: s.str.len() >= 5, error="content_min5_chars"))
cols_spec["post_date"] = pa.Column(str, nullable=False, required=True, checks=pa.Check.str_matches(r"^\d{4}-\d{2}-\d{2}$", error="post_date_iso_format"))

off289 = set(pq.read_table("/root/autodl-tmp/rads/outputs/phase83/taxonomy_update/full_build_attr_v2/package/statistics/city.parquet", columns=["reporting_city_id"]).to_pandas()["reporting_city_id"].astype(str))

df_schema = pa.DataFrameSchema(
    {c: cols_spec[c] for c in REF_COLS},
    checks=[
        pa.Check(lambda df: not df["statistics_eligible"].any(), error="statistics_eligible_all_false"),
        pa.Check(lambda df: not df["is_canonical_in_unified"].any(), error="is_canonical_in_unified_all_false"),
        pa.Check(lambda df: (df["title"].fillna("") == df["title_masked"].fillna("")).all(), error="title_eq_title_masked"),
        pa.Check(lambda df: (df["content"].fillna("") == df["content_masked"].fillna("")).all(), error="content_eq_content_masked"),
        pa.Check(lambda df: df["text_values_are_masked"].all(), error="text_values_are_masked_all_true"),
        pa.Check(lambda df: df.loc[df["reporting_city_id"].notna(), "reporting_city_id"].astype(str).isin(off289).all(), error="reporting_city_within_official_289"),
        pa.Check(lambda df: (df["post_date"] <= "2026-12-28").all(), error="no_future_post_date"),
        pa.Check(lambda df: bool(df["record_id"].is_unique), error="record_id_unique"),
        pa.Check(lambda df: bool(df["content_date_hash"].is_unique), error="content_date_hash_unique_within_view"),
        pa.Check(lambda df: (~df["l2_id_check_dummy"].any() if "l2_id_check_dummy" in df.columns else True), error="noop"),
    ][:-1],
    strict=True,
    coerce=False,
)

fric_schema = frictionless.Schema.from_descriptor({
    "fields": [{"name": "year", "type": "string"}, {"name": "clean_view_rows", "type": "integer"}],
    "primaryKey": "year",
})

results = {
    "validator_versions": {"pandera": "0.37.1", "frictionless": frictionless.__version__, "trafilatura": "2.4.0"},
    "datasets": {},
}
for p in sorted(VIEWS.glob("*_58col_independent_academic_view.parquet")):
    df = pq.read_table(p).to_pandas()
    df["response_efficiency_days"] = df["response_efficiency_days"].astype("Int64")
    e = {"rows": int(len(df)), "nullable_int64_cast_for_pandas_validation": True, "pandera_strict_validate_pass": False, "pandera_error": None}
    try:
        df_schema.validate(df, lazy=True)
        e["pandera_strict_validate_pass"] = True
    except Exception as ex:
        # Save only error summary without raw text values
        msg = str(ex)
        e["pandera_error"] = msg[:800]
    yr = df["post_date"].str[:4].value_counts().sort_index().reset_index()
    yr.columns = ["year", "clean_view_rows"]
    yr["year"] = yr["year"].astype(str)
    csv_p = Path("/root/autodl-tmp/p10_offline_work") / f"fric_year_{p.stem[:22]}.csv"
    yr.to_csv(csv_p, index=False)
    rep = frictionless.validate(csv_p.name, basepath=str(csv_p.parent), schema=fric_schema)
    t_errs = []
    for t in rep.tasks:
        for te in t.errors:
            t_errs.append(str(te.to_dict() if hasattr(te, "to_dict") else te)[:300])
    e["frictionless_yearly_csv_valid"] = bool(rep.valid)
    e["frictionless_error_count"] = len(t_errs)
    e["frictionless_error_samples"] = t_errs[:3]
    results["datasets"][p.name] = e

OUT.write_text(json.dumps(results, ensure_ascii=False, indent=2), encoding="utf-8")
print(json.dumps(results, ensure_ascii=False, indent=2), flush=True)
