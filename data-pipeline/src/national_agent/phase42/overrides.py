"""Apply the reviewed geography overrides and mark cross-key duplicate ingestion.

Two actions are applied per override rule, both scoped to ``platform_raw`` plus
``duplicate_city_key``:

``duplicate_ingestion``
    The row belongs to a (content, post date, platform) group that also exists
    under the canonical city key. The row keeps its own identity, is reassigned
    to the canonical city for attribution, points at its canonical counterpart
    and is excluded from statistics denominators.

``reassigned_by_override``
    The row belongs to the duplicate city key but has no counterpart under the
    canonical key. It is reassigned to the canonical city and stays in the
    statistics.

No row is ever deleted and the national identity count never changes.
"""
from __future__ import annotations

from pathlib import Path

import polars as pl

from .config import Phase42Config
from .duplicates import OverrideRule, load_overrides
from .geo import macro_region_from_province, province_from_code, region_from_province

DUPLICATE_STATUS = "duplicate_ingestion"
REASSIGNED_STATUS = "reassigned_by_override"

GEO_COLUMNS = [
    "reporting_city_id",
    "reporting_city_name",
    "reporting_province",
    "reporting_region",
    "reporting_macro_region",
    "geo_mapping_status",
]


def _canonical_geo(rule: OverrideRule) -> dict:
    province = province_from_code(rule.canonical_official_code) or ""
    region = region_from_province(province)
    return {
        "reporting_city_id": rule.canonical_official_code,
        "reporting_city_name": rule.canonical_city_name,
        "reporting_province": province,
        "reporting_region": region,
        "reporting_macro_region": macro_region_from_province(province),
        "geo_mapping_status": "override_canonical",
    }


def compute_duplicate_marks(facts_path: Path, rules: list[OverrideRule]) -> dict:
    """Return duplicate message ids and the canonical counterpart map."""
    frame = pl.scan_parquet(facts_path).select(
        ["message_id", "v3_content_hash", "post_date", "platform_raw", "city_code_source"]
    ).collect()

    rule_by_key = {(r.platform_raw, r.duplicate_city_key): r for r in rules}
    canonical_keys = {(r.platform_raw, r.canonical_city_key) for r in rules}

    scoped = frame.filter(
        pl.col("platform_raw").is_in(sorted({r.platform_raw for r in rules}))
        & pl.col("city_code_source").is_in(
            sorted({r.duplicate_city_key for r in rules} | {r.canonical_city_key for r in rules})
        )
    )

    group_key = ["v3_content_hash", "post_date", "platform_raw"]
    groups = (
        scoped.group_by(group_key)
        .agg(
            pl.col("city_code_source").alias("city_keys"),
            pl.col("message_id").alias("message_ids"),
        )
        .filter(pl.col("city_keys").list.n_unique() > 1)
    )

    duplicate_map: dict[str, str] = {}
    for record in groups.to_dicts():
        key_to_ids: dict[str, list[str]] = {}
        for key, mid in zip(record["city_keys"], record["message_ids"]):
            key_to_ids.setdefault(key, []).append(mid)
        platform = record["platform_raw"]
        for dup_key, mids in key_to_ids.items():
            rule = rule_by_key.get((platform, dup_key))
            if rule is None:
                continue
            canonical_ids = key_to_ids.get(rule.canonical_city_key)
            if not canonical_ids:
                continue
            canonical_id = sorted(canonical_ids)[0]
            for mid in mids:
                duplicate_map[mid] = canonical_id

    return {"duplicate_map": duplicate_map, "group_count": groups.height}


def apply_overrides(cfg: Phase42Config, facts_path: Path, overrides_path: Path) -> dict:
    rules = load_overrides(overrides_path)
    marks = compute_duplicate_marks(facts_path, rules)
    duplicate_map: dict[str, str] = marks["duplicate_map"]

    rule_by_key = {(r.platform_raw, r.duplicate_city_key): r for r in rules}
    geo_by_key = {r.duplicate_city_key: _canonical_geo(r) for r in rules}

    frame = pl.read_parquet(facts_path)

    scoped = frame.filter(
        pl.col("platform_raw").is_in(sorted({r.platform_raw for r in rules}))
        & pl.col("city_code_source").is_in(sorted({r.duplicate_city_key for r in rules}))
    ).select(["message_id", "platform_raw", "city_code_source"])

    rows: list[dict] = []
    for record in scoped.to_dicts():
        rule = rule_by_key.get((record["platform_raw"], record["city_code_source"]))
        if rule is None:
            continue
        geo = geo_by_key[rule.duplicate_city_key]
        mid = record["message_id"]
        is_duplicate = mid in duplicate_map
        rows.append(
            {
                "message_id": mid,
                "ov_reporting_city_id": geo["reporting_city_id"],
                "ov_reporting_city_name": geo["reporting_city_name"],
                "ov_reporting_province": geo["reporting_province"],
                "ov_reporting_region": geo["reporting_region"],
                "ov_reporting_macro_region": geo["reporting_macro_region"],
                "ov_geo_mapping_status": geo["geo_mapping_status"],
                "ov_geo_status": DUPLICATE_STATUS if is_duplicate else REASSIGNED_STATUS,
                "ov_canonical_message_id": duplicate_map.get(mid),
                "ov_statistics_eligible": not is_duplicate,
            }
        )

    override_frame = pl.DataFrame(rows)
    merged = frame.join(override_frame, on="message_id", how="left")

    merged = merged.with_columns(
        pl.coalesce(["ov_reporting_city_id", "reporting_city_id"]).alias("reporting_city_id"),
        pl.coalesce(["ov_reporting_city_name", "reporting_city_name"]).alias("reporting_city_name"),
        pl.coalesce(["ov_reporting_province", "reporting_province"]).alias("reporting_province"),
        pl.coalesce(["ov_reporting_region", "reporting_region"]).alias("reporting_region"),
        pl.coalesce(["ov_reporting_macro_region", "reporting_macro_region"]).alias(
            "reporting_macro_region"
        ),
        pl.coalesce(["ov_geo_mapping_status", "geo_mapping_status"]).alias("geo_mapping_status"),
        pl.coalesce(["ov_geo_status", "geo_status"]).alias("geo_status"),
        pl.col("ov_canonical_message_id").alias("canonical_message_id"),
        pl.col("ov_statistics_eligible").fill_null(True).alias("statistics_eligible"),
    ).drop(
        [c for c in merged.columns if c.startswith("ov_")]
    )

    tmp_path = facts_path.with_suffix(".override.tmp.parquet")
    merged.write_parquet(tmp_path, compression="zstd")
    tmp_path.replace(facts_path)

    status_counts = merged.group_by("geo_status").agg(pl.len().alias("rows")).to_dicts()
    reportable_cities = (
        merged.filter(pl.col("statistics_eligible") & (pl.col("geo_status") == "reportable"))
        .select(pl.col("reporting_city_id").n_unique())
        .item()
    )
    reportable_rows = int(
        merged.filter(pl.col("statistics_eligible") & (pl.col("geo_status") == "reportable")).height
    )

    return {
        "override_rules": len(rules),
        "duplicate_group_count": marks["group_count"],
        "duplicate_rows": len(duplicate_map),
        "reassigned_only_rows": sum(1 for r in rows if r["ov_geo_status"] == REASSIGNED_STATUS),
        "geo_status_counts": {r["geo_status"]: r["rows"] for r in status_counts},
        "reportable_cities_after": reportable_cities,
        "reportable_statistics_rows": reportable_rows,
        "statistics_eligible_rows": int(merged["statistics_eligible"].sum()),
        "identity_rows": merged.height,
        "identity_rows_changed": 0,
    }
