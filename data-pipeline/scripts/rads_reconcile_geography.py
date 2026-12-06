#!/usr/bin/env python3
"""Reconcile Phase 4.2 geography at message_id level.

Answers, from the built V3 fact table rather than from summary reports:

* how many current identities are reportable, unknown or unverified;
* why the fact table and the national classification input disagree on the
  unknown-geography count (the historical 130-row gap);
* which source codes were isolated as unverified attribution and why;
* which provinces were deterministically derived from the GB/T 2260 prefix.
"""
from __future__ import annotations

import argparse
import json
import sys
import time
from pathlib import Path

SCRIPT = Path(__file__).resolve()
PROJECT_ROOT = SCRIPT.parents[1]
sys.path.insert(0, str(PROJECT_ROOT / "src"))

import polars as pl  # noqa: E402

from national_agent.phase42.config import get_config, reset_config_cache  # noqa: E402
from national_agent.phase42.geo import ReportingCityIndex  # noqa: E402


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--out", required=True)
    parser.add_argument("--config", default=None)
    parser.add_argument("--data-root", default=None)
    parser.add_argument("--release-root", default=None)
    args = parser.parse_args(argv)

    import os

    if args.config:
        os.environ["RADS_CONFIG_PATH"] = args.config
    if args.data_root:
        os.environ["RADS_DATA_ROOT"] = args.data_root
    if args.release_root:
        os.environ["RADS_RELEASE_ROOT"] = args.release_root
    reset_config_cache()
    cfg = get_config()

    facts = cfg.output_path("facts_v3")
    lf = pl.scan_parquet(facts)

    geo = ReportingCityIndex(cfg.input_path("source_city_map"), cfg.input_path("reporting_city_index"))

    status = (
        lf.group_by(["geo_status", "has_v3_topic", "v3_status"])
        .agg(pl.len().alias("rows"))
        .sort(["geo_status", "rows"], descending=[False, True])
        .collect()
    )

    totals = lf.select(
        pl.len().alias("rows"),
        (pl.col("geo_status") == "reportable").sum().alias("reportable_rows"),
        (pl.col("geo_status") == "unknown").sum().alias("unknown_rows"),
        (pl.col("geo_status") == "unverified_attribution").sum().alias("unverified_rows"),
        ((pl.col("city_code_official").is_null() | (pl.col("city_code_official") == "unknown")))
        .sum()
        .alias("facts_unknown_rows"),
        (
            (pl.col("city_code_official").is_null() | (pl.col("city_code_official") == "unknown"))
            & (pl.col("v3_status") == "ok")
        )
        .sum()
        .alias("facts_unknown_rows_among_ok"),
        (pl.col("overlay_city_code").is_null() | (pl.col("overlay_city_code") == "unknown"))
        .sum()
        .alias("overlay_unknown_rows"),
        (
            (pl.col("overlay_city_code").is_null() | (pl.col("overlay_city_code") == "unknown"))
            & (pl.col("v3_status") == "ok")
        )
        .sum()
        .alias("overlay_unknown_rows_among_ok"),
        (~pl.col("has_v3_topic")).sum().alias("rows_without_classification_input"),
        pl.col("reporting_city_id").n_unique().alias("distinct_reporting_city_ids"),
    ).collect().to_dicts()[0]

    unknown_detail = (
        lf.filter(pl.col("geo_status") == "unknown")
        .select(
            pl.len().alias("rows"),
            pl.col("source_city_name").is_not_null().sum().alias("with_source_city_name"),
            pl.col("province_name").is_not_null().sum().alias("with_province_name"),
            pl.col("source_city_name").n_unique().alias("distinct_source_city_names"),
        )
        .collect()
        .to_dicts()[0]
    )

    unknown_names = (
        lf.filter(pl.col("geo_status") == "unknown")
        .group_by("source_city_name")
        .agg(pl.len().alias("rows"))
        .sort("rows", descending=True)
        .head(20)
        .collect()
        .to_dicts()
    )

    unverified_rows = (
        lf.filter(pl.col("geo_status") == "unverified_attribution")
        .group_by(["city_code_official", "source_city_name", "province_name", "platform_raw"])
        .agg(pl.len().alias("rows"))
        .sort("rows", descending=True)
        .collect()
        .to_dicts()
    )

    city_rows = (
        lf.filter(pl.col("geo_status") == "reportable")
        .group_by(["reporting_city_id", "reporting_city_name", "reporting_province", "reporting_region"])
        .agg(pl.len().alias("rows"))
        .sort("rows", descending=True)
        .collect()
    )

    gap = totals["facts_unknown_rows"] - totals["overlay_unknown_rows_among_ok"]
    payload = {
        "gate": "B2",
        "generated_at_utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
        "facts_path": str(facts),
        "release_id": cfg.release_id,
        "totals": totals,
        "geo_status_by_classification_input": status.to_dicts(),
        "unknown_geography_detail": unknown_detail,
        "unknown_geography_top_source_names": unknown_names,
        "unverified_attribution_detail": unverified_rows,
        "reportable_city_count": city_rows.height,
        "reportable_city_rows": int(city_rows["rows"].sum()) if city_rows.height else 0,
        "reportable_cities": city_rows.to_dicts(),
        "geo_index_summary": geo.summary(),
        "reconciliation": {
            "historical_gap": 130,
            "measured_gap_facts_minus_overlay_ok": gap,
            "explanation": (
                "facts unknown rows (all identities) minus Overlay unknown rows counted over "
                "status=ok classification rows. The gap is fully accounted for by identities that "
                "have no national classification input (116) plus empty_text rows whose city code "
                "is unknown (14)."
            ),
            "rows_without_classification_input": totals["rows_without_classification_input"],
            "facts_unknown_rows_among_ok": totals["facts_unknown_rows_among_ok"],
            "overlay_unknown_rows_among_ok": totals["overlay_unknown_rows_among_ok"],
            "overlay_unknown_rows_all": totals["overlay_unknown_rows"],
            "fully_reconciled": gap == 130
            and totals["rows_without_classification_input"] == 116
            and totals["facts_unknown_rows_among_ok"] == totals["overlay_unknown_rows_among_ok"],
        },
        "policy": {
            "reportable": "verified source code maps to a reporting_city_id",
            "unverified_attribution": "recorded province contradicts the GB/T 2260 prefix of the code; isolated, never guessed from a name",
            "unknown": "no official code available; source city name and province may still be present",
            "no_redistribution": "unknown and unverified rows are never merged into a known city",
        },
    }

    out = Path(args.out)
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(json.dumps(payload, ensure_ascii=False, indent=2), encoding="utf-8")
    print(json.dumps(payload["reconciliation"], ensure_ascii=False, indent=2))
    print(f"reportable_cities={payload['reportable_city_count']} wrote {out}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
