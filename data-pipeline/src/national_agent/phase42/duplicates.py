"""Cross-city-key duplicate ingestion detection and scoped geography overrides.

Background
----------
Several city government platforms were ingested twice: once under the full
administrative name (for example ``黔南布依族苗族自治州``) and once under a short
name (``黔南``) or a filename-derived key (``重庆.xlsx``). The two ingestions
produced different ``message_id`` / ``identity_key`` values, so the existing
identity dedupe did not catch them, but the message content, post date, reply
date and replying department are identical.

Consequence
-----------
Counting both sides double-counts the same messages. Reassigning the short-name
side to the canonical city without marking it as a duplicate would double the
canonical city's statistics.

Policy
------
* Rows are never deleted and the national identity count never changes.
* A duplicate row keeps its own identity but is flagged ``duplicate_ingestion``
  and points at its canonical row; it is excluded from statistics denominators.
* Only pairs listed in the reviewed ``geography_overrides_v1.yaml`` are applied.
  Nothing is auto-detected at build time, and no global code replacement is done.
* Two city keys on a shared provincial platform that happen to carry identical
  short text on the same day are *not* duplicates and are never flagged.
"""
from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path

import polars as pl
import yaml

IDENTITY_FIELDS = [
    "v3_content_hash",
    "post_date",
    "reply_date",
    "department_normalized",
    "platform_raw",
]


@dataclass(frozen=True)
class OverrideRule:
    rule_id: str
    platform_raw: str
    duplicate_city_key: str
    duplicate_city_name: str
    duplicate_official_code: str | None
    canonical_city_key: str
    canonical_city_name: str
    canonical_official_code: str
    authorization: str
    evidence: dict

    @property
    def scope(self) -> str:
        return f"{self.platform_raw}::{self.duplicate_city_key}"


def load_overrides(path: Path) -> list[OverrideRule]:
    raw = yaml.safe_load(Path(path).read_text(encoding="utf-8"))
    rules: list[OverrideRule] = []
    for entry in raw["overrides"]:
        rules.append(
            OverrideRule(
                rule_id=str(entry["rule_id"]),
                platform_raw=str(entry["platform_raw"]),
                duplicate_city_key=str(entry["duplicate_city_key"]),
                duplicate_city_name=str(entry["duplicate_city_name"]),
                duplicate_official_code=entry.get("duplicate_official_code"),
                canonical_city_key=str(entry["canonical_city_key"]),
                canonical_city_name=str(entry["canonical_city_name"]),
                canonical_official_code=str(entry["canonical_official_code"]),
                authorization=str(entry["authorization"]),
                evidence=dict(entry.get("evidence") or {}),
            )
        )
    return rules


def _normalise_name(name: str) -> str:
    text = str(name).strip()
    for suffix in (".xlsx", ".xls", ".csv", ".json"):
        if text.lower().endswith(suffix):
            text = text[: -len(suffix)]
    return text


def names_are_same_place(a: str, b: str) -> bool:
    """True when one normalised name is a prefix of the other."""
    na, nb = _normalise_name(a), _normalise_name(b)
    if not na or not nb:
        return False
    return na.startswith(nb) or nb.startswith(na)


def detect_candidates(facts_path: Path) -> pl.DataFrame:
    """Find (content, date, platform) groups that span more than one city key."""
    frame = pl.scan_parquet(facts_path).select(
        [
            "message_id",
            "v3_content_hash",
            "post_date",
            "reply_date",
            "department_normalized",
            "platform_raw",
            "city_code_source",
            "source_city_name",
            "city_code_official",
            "province_name",
        ]
    ).collect()

    group_key = ["v3_content_hash", "post_date", "platform_raw"]
    groups = (
        frame.group_by(group_key)
        .agg(
            pl.len().alias("rows"),
            pl.col("city_code_source").n_unique().alias("city_keys"),
            pl.col("reply_date").n_unique().alias("reply_dates"),
            pl.col("department_normalized").n_unique().alias("departments"),
        )
        .filter((pl.col("rows") > 1) & (pl.col("city_keys") > 1))
    )

    spread = groups.join(frame, on=group_key, how="inner")
    return spread


def build_pair_report(spread: pl.DataFrame) -> pl.DataFrame:
    """Aggregate duplicate groups into city-key pairs with verification flags."""
    group_key = ["v3_content_hash", "post_date", "platform_raw"]
    per_group = spread.group_by(group_key).agg(
        pl.col("city_code_source").unique().sort().alias("keys"),
        pl.col("source_city_name").unique().sort().alias("names"),
        pl.col("city_code_official").unique().sort().alias("codes"),
        pl.col("province_name").unique().sort().alias("provinces"),
        pl.col("reply_date").n_unique().alias("reply_date_variants"),
        pl.col("department_normalized").n_unique().alias("department_variants"),
    )

    rows: list[dict] = []
    for record in per_group.to_dicts():
        keys = record["keys"]
        names = record["names"]
        codes = record["codes"]
        if len(keys) < 2:
            continue
        for i in range(len(keys)):
            for j in range(i + 1, len(keys)):
                rows.append(
                    {
                        "key_a": keys[i],
                        "key_b": keys[j],
                        "name_a": names[0] if len(names) == 1 else None,
                        "names": names,
                        "codes": codes,
                        "provinces": record["provinces"],
                        "platform_raw": record["platform_raw"],
                        "reply_date_variants": record["reply_date_variants"],
                        "department_variants": record["department_variants"],
                    }
                )
    if not rows:
        return pl.DataFrame()
    pairs = pl.DataFrame(rows)
    return (
        pairs.group_by(["key_a", "key_b", "platform_raw", "names", "codes", "provinces"])
        .agg(
            pl.len().alias("duplicate_groups"),
            pl.col("reply_date_variants").max().alias("max_reply_date_variants"),
            pl.col("department_variants").max().alias("max_department_variants"),
        )
        .sort("duplicate_groups", descending=True)
    )


def classify_pairs(pair_report: pl.DataFrame) -> pl.DataFrame:
    """Split pairs into confirmed same-place duplicates and same-day coincidences."""
    if pair_report.height == 0:
        return pair_report
    names_list = pair_report["names"].to_list()
    same_place = []
    for names in names_list:
        if len(names) < 2:
            same_place.append(False)
            continue
        same_place.append(names_are_same_place(names[0], names[1]))
    return pair_report.with_columns(pl.Series("same_place", same_place))
