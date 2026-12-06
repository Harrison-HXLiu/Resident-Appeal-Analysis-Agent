# -*- coding: utf-8 -*-
"""A6.2: date and reply-interval quality flags (raw dates preserved)."""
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
TODAY = date(2026, 12, 5)


def main():
    os.makedirs(OUT, exist_ok=True)
    f = pl.scan_parquet(FACTS)
    post = pl.col("post_date")
    reply = pl.col("reply_date")
    iv = pl.col("reply_interval_days")
    flags = f.select([
        "message_id",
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
    ])
    flags.sink_parquet(os.path.join(OUT, "date_quality_flags.parquet"),
                       compression="zstd", engine="streaming", row_group_size=250000)
    scan = pl.scan_parquet(os.path.join(OUT, "date_quality_flags.parquet"))
    counts = scan.select([
        pl.len().alias("rows"),
        (pl.col("post_status") == 0).sum().alias("post_missing"),
        (pl.col("post_status") == 1).sum().alias("post_before_2005"),
        (pl.col("post_status") == 2).sum().alias("post_after_cutoff"),
        (pl.col("post_status") == 3).sum().alias("post_valid"),
        (pl.col("reply_status") == 0).sum().alias("reply_missing"),
        (pl.col("reply_status") == 1).sum().alias("reply_placeholder_1900"),
        (pl.col("reply_status") == 2).sum().alias("reply_after_cutoff"),
        (pl.col("reply_status") == 3).sum().alias("reply_valid"),
        (pl.col("interval_status") == 0).sum().alias("interval_missing"),
        (pl.col("interval_status") == 1).sum().alias("interval_negative"),
        (pl.col("interval_status") == 2).sum().alias("interval_zero"),
        (pl.col("interval_status") == 3).sum().alias("interval_valid_0_10y"),
        (pl.col("interval_status") == 4).sum().alias("interval_over_10y"),
    ]).collect(engine="streaming").to_dicts()[0]
    # anomaly source aggregates (no text), computed directly from facts
    agg = {}
    specs = [
        ("future_post", pl.col("post_date") > pl.lit(CUTOFF)),
        ("placeholder_reply_1900", pl.col("reply_date") == pl.lit(date(1900, 1, 1))),
        ("negative_interval", pl.col("reply_interval_days") < 0),
        ("over_10y_interval", pl.col("reply_interval_days") > 3650),
    ]
    for name, cond in specs:
        sub = f.filter(cond)
        agg[name] = {
            "rows": sub.select(pl.len()).collect(engine="streaming").item(),
            "by_city": sub.group_by("source_city_name").len().sort("len", descending=True).head(10).collect().to_dicts(),
            "by_platform": sub.group_by("platform_raw").len().sort("len", descending=True).head(10).collect().to_dicts(),
        }
    out = {
        "cutoff": str(CUTOFF), "today": str(TODAY), "counts": counts,
        "anomalies": agg,
        "policy": "raw dates preserved; negative intervals excluded from valid duration stats; "
                  "dates after cutoff are not treated as normal observation; over-10y flagged for audit",
    }
    json.dump(out, open(os.path.join(OUT, "DATE_QUALITY_REPORT.json"), "w",
                        encoding="utf-8"), ensure_ascii=False, indent=1)
    print(json.dumps(out, ensure_ascii=False, indent=1))


if __name__ == "__main__":
    main()
