# -*- coding: utf-8 -*-
"""A6.2b: joinable date-quality view with effective dates/intervals (raw preserved)."""
import json
import os
from datetime import date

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
OUT = os.path.join(ROOT, "02_ACTIVE", "phase42_model_freeze", "date_quality")
FACTS = os.path.join(WD, "gate7", "research_message_facts_v2.parquet")
CUTOFF = date(2026, 12, 1)


def main():
    os.makedirs(OUT, exist_ok=True)
    post = pl.col("post_date")
    reply = pl.col("reply_date")
    iv = pl.col("reply_interval_days")
    f = pl.scan_parquet(FACTS).select(["message_id", "post_date", "reply_date",
                                       "reply_interval_days", "post_year", "quarter"])
    view = f.select([
        "message_id", "post_date", "reply_date", "reply_interval_days",
        "post_year", "quarter",
        pl.when(post.is_null()).then(0)
          .when(post < pl.lit(date(2005, 1, 1))).then(1)
          .when(post > pl.lit(CUTOFF)).then(2)
          .otherwise(3).cast(pl.Int8).alias("post_status"),
        pl.when(reply.is_null()).then(0)
          .when(reply == pl.lit(date(1900, 1, 1))).then(1)
          .when(reply > pl.lit(CUTOFF)).then(2)
          .otherwise(3).cast(pl.Int8).alias("reply_status"),
        pl.when(iv.is_null()).then(0)
          .when(iv < 0).then(1)
          .when(iv == 0).then(2)
          .when(iv > 3650).then(4)
          .otherwise(3).cast(pl.Int8).alias("interval_status"),
    ]).with_columns([
        pl.when(pl.col("post_status") == 3).then(post).otherwise(None).alias("post_date_effective"),
        pl.when(pl.col("reply_status") == 3).then(reply).otherwise(None).alias("reply_date_effective"),
        pl.when(pl.col("interval_status") == 3).then(iv).otherwise(None)
          .alias("reply_interval_days_effective"),
    ])
    path = os.path.join(OUT, "facts_v42_date_view.parquet")
    view.sink_parquet(path, compression="zstd", engine="streaming", row_group_size=250000)
    scan = pl.scan_parquet(path)
    counts = scan.select([
        pl.len().alias("rows"),
        pl.col("post_date_effective").is_not_null().sum().alias("post_effective"),
        pl.col("reply_date_effective").is_not_null().sum().alias("reply_effective"),
        pl.col("reply_interval_days_effective").is_not_null().sum().alias("interval_effective"),
        pl.col("reply_interval_days_effective").mean().alias("interval_mean_days"),
        pl.col("reply_interval_days_effective").median().alias("interval_median_days"),
    ]).collect(engine="streaming").to_dicts()[0]
    zero_or_valid = scan.filter(pl.col("interval_status").is_in([2, 3])) \
        .select(pl.col("reply_interval_days").mean().alias("mean_incl_zero"),
                pl.col("reply_interval_days").median().alias("median_incl_zero"),
                pl.len().alias("n")).collect(engine="streaming").to_dicts()[0]
    out = {"view": path, "rows": counts["rows"],
           "post_effective": counts["post_effective"],
           "reply_effective": counts["reply_effective"],
           "interval_effective": counts["interval_effective"],
           "interval_mean_days_effective": round(counts["interval_mean_days"], 3),
           "interval_median_days_effective": counts["interval_median_days"],
           "interval_incl_zero": {k: (round(v, 3) if isinstance(v, float) else v)
                                  for k, v in zero_or_valid.items()},
           "policy": "effective fields null out missing/placeholder/future/negative/>10y values; "
                     "raw columns preserved; negative and >10y excluded from duration stats"}
    json.dump(out, open(os.path.join(OUT, "DATE_VIEW_SUMMARY.json"), "w", encoding="utf-8"),
              ensure_ascii=False, indent=1)
    print(json.dumps(out, ensure_ascii=False, indent=1))


if __name__ == "__main__":
    main()
