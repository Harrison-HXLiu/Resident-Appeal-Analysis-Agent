"""In-memory read-only store built exclusively from precomputed gold files."""

from __future__ import annotations

import json
from collections import Counter
from pathlib import Path
from typing import Any, Mapping

from .core import (
    StatisticsError,
    build_city_summaries,
    build_report,
    canonical_json,
    normalize_quarter_row,
    parse_json_value,
    report_url,
    row_is_invalid_current,
)
from .gold import build_map_index, load_gold, normalize_map_row, validate_gold_integrity


class GoldDataError(RuntimeError):
    """The configured gold snapshot is missing or invalid."""


class CityNotFoundError(LookupError):
    def __init__(self, city_code: str):
        self.city_code = city_code
        super().__init__(f"unknown city_code: {city_code}")


class QuarterNotFoundError(LookupError):
    def __init__(self, city_code: str, quarter: str):
        self.city_code = city_code
        self.quarter = quarter
        super().__init__(f"unknown quarter {quarter!r} for city_code {city_code!r}")


class GoldStore:
    """Load once at startup; request handlers perform no filesystem or model calls."""

    def __init__(self, gold_dir: Path | str):
        try:
            self._load(gold_dir)
        except GoldDataError:
            raise
        except Exception as exc:
            raise GoldDataError(f"invalid gold snapshot {gold_dir}: {exc}") from exc

    def _load(self, gold_dir: Path | str) -> None:
        active_dir, release = validate_gold_integrity(gold_dir)
        _, raw_quarters, raw_cities = load_gold(active_dir, release=release)
        if not isinstance(release, dict) or not release.get("data_snapshot_id"):
            raise GoldDataError("release.json must contain data_snapshot_id")
        if not isinstance(release.get("observation_cutoff"), dict):
            raise GoldDataError("release.json must contain observation_cutoff")
        if not release.get("generated_at"):
            raise GoldDataError("release.json must contain generated_at")

        self.snapshot_root = Path(gold_dir)
        self.gold_dir = active_dir
        self.release = dict(release)
        self.data_snapshot_id = str(release["data_snapshot_id"])
        self.observation_cutoff = dict(release["observation_cutoff"])
        self.generated_at = str(release["generated_at"])

        quarters: list[dict[str, Any]] = []
        seen: set[tuple[str, str]] = set()
        for raw in raw_quarters:
            if raw.get("data_snapshot_id") not in (None, "") and str(raw["data_snapshot_id"]) != self.data_snapshot_id:
                raise GoldDataError(f"city_quarter snapshot mismatch for {raw.get('city_code')}/{raw.get('quarter')}")
            row = normalize_quarter_row(raw)
            key = (row["city_code"], row["quarter"])
            if key in seen:
                raise GoldDataError(f"duplicate city-quarter gold row: {key}")
            seen.add(key)
            row["data_snapshot_id"] = self.data_snapshot_id
            quarters.append(row)
        if not quarters:
            raise GoldDataError("city_quarter gold contains no rows")
        quarters.sort(key=lambda row: (row["city_code"], row["quarter"] == "unknown_quarter", row["quarter"]))
        self.quarter_rows = quarters
        self.quarters_by_city = build_city_summaries(quarters)
        self.quarter_lookup = {(row["city_code"], row["quarter"]): row for row in quarters}

        cities = []
        for raw in raw_cities:
            if raw.get("data_snapshot_id") not in (None, "") and str(raw["data_snapshot_id"]) != self.data_snapshot_id:
                raise GoldDataError(f"map_index snapshot mismatch for {raw.get('city_code')}")
            cities.append(normalize_map_row(raw, self.release))
        city_codes = {city["city_code"] for city in cities}
        for code in self.quarters_by_city:
            if code in city_codes:
                continue
            first = self.quarters_by_city[code][0]
            cities.append({
                "city_code": code,
                "city_key": code,
                "admin_code": first.get("admin_code"),
                "name": first["city_name"],
                "province": first["province_name"],
                "level": first["city_level"],
                "confirmation": first["confirmation"],
                "record_count": sum(row["effective_records"] for row in self.quarters_by_city[code]),
                "quarter_count": len(self.quarters_by_city[code]),
                "earliest_message_date": first.get("period_start"),
                "latest_message_date": self.quarters_by_city[code][-1].get("period_end"),
                "platform_count": max(row["platform_count"] for row in self.quarters_by_city[code]),
                "source_file_count": max(row["source_file_count"] for row in self.quarters_by_city[code]),
                "unknown_date_records": 0,
                "coverage_status": "has_data",
                "quality_flags": [],
                "report_available": False,
                "report_path": None,
                "mapping_version": first.get("mapping_version"),
                "pipeline_version": first.get("pipeline_version"),
                "data_snapshot_id": self.data_snapshot_id,
                "centroid": None,
                "bounds": None,
                "source_coverage": first["source_coverage"],
            })
        if not cities:
            raise GoldDataError("map_index gold contains no rows")
        self.city_rows = cities
        self.city_lookup = {city["city_code"]: city for city in cities}
        if len(self.city_lookup) != len(cities):
            raise GoldDataError("duplicate city_code in map_index gold")
        self.alias_lookup: dict[str, str] = {}
        for city in cities:
            self.alias_lookup[city["city_code"]] = city["city_code"]
            if city.get("admin_code"):
                previous = self.alias_lookup.get(str(city["admin_code"]))
                if previous is not None and previous != city["city_code"]:
                    raise GoldDataError(f"ambiguous admin_code alias: {city['admin_code']}")
                self.alias_lookup[str(city["admin_code"])] = city["city_code"]

        self.reports: dict[tuple[str, str], dict[str, Any]] = {}
        for row in quarters:
            prior = self.quarter_lookup.get((row["city_code"], row["previous_quarter"])) if row["previous_quarter"] else None
            precomputed = parse_json_value(row.get("report_json"), None)
            if (
                self.release.get("artifact_manifest")
                and isinstance(precomputed, dict)
                and precomputed.get("data_snapshot_id") not in (None, self.data_snapshot_id)
            ):
                raise GoldDataError(f"report_json snapshot mismatch for {row['city_code']}/{row['quarter']}")
            required = {
                "schema_version", "report_period", "observation_cutoff", "data_snapshot_id",
                "source_coverage", "statistics_version", "classification_coverage",
                "classified_records", "unclassified_records", "classification_status",
                "report_status", "unavailable_reason", "benchmark_denominator", "comparison_reason",
                "temporal_status",
            }
            if (
                not row_is_invalid_current(row, self.observation_cutoff)
                and isinstance(precomputed, dict)
                and required.issubset(precomputed)
                and precomputed.get("schema_version") == "1.1.0"
                and isinstance(precomputed.get("quality"), dict)
                and "future_date_records" in precomputed["quality"]
                and "max_observed_message_date" in precomputed["quality"]
            ):
                if precomputed.get("quarter") != row["quarter"]:
                    raise GoldDataError(f"report_json quarter mismatch for {row['city_code']}/{row['quarter']}")
                report = precomputed
                report["data_snapshot_id"] = self.data_snapshot_id
            else:
                report = build_report(
                    row,
                    generated_at=self.generated_at,
                    observation_cutoff=self.observation_cutoff,
                    previous_row=prior,
                )
            self.reports[(row["city_code"], row["quarter"])] = report
            row["report_status"] = report["report_status"]
            row["unavailable_reason"] = report["unavailable_reason"]
            row["comparison_reason"] = report["comparison_reason"]

        self.map_index = build_map_index(cities, quarters, self.release)
        self.status_counts = dict(Counter(report["report_status"] for report in self.reports.values()))
        self.comparison_counts = dict(Counter(report["comparison_reason"] for report in self.reports.values()))
        release_counts = self.release.get("counts", {})
        if isinstance(release_counts, dict):
            for release_key, status in (
                ("descriptive_reports", "descriptive"),
                ("unavailable_reports", "unavailable"),
                ("full_reports", "full"),
                ("invalid_current_reports", "invalid_current"),
            ):
                if release_key in release_counts and int(release_counts[release_key]) != self.status_counts.get(status, 0):
                    raise GoldDataError(f"release {release_key} does not match loaded reports")
            if "city_quarter_rows" in release_counts and int(release_counts["city_quarter_rows"]) != len(quarters):
                raise GoldDataError("release city_quarter_rows does not loaded gold rows")
            if "cities" in release_counts and int(release_counts["cities"]) != len(self.city_rows):
                raise GoldDataError("release cities count does not match loaded map rows")
        if self.release.get("artifact_manifest"):
            fields = (
                "admin_code", "city_code", "city_key", "name", "province", "level", "confirmation",
                "record_count", "earliest_message_date", "latest_message_date", "platform_count",
                "coverage_status", "report_available", "quality_flags", "available_quarters",
                "observed_quarters", "latest_quarter", "latest_available_report_quarter",
                "latest_report_status", "latest_report_url", "data_snapshot_id", "classified_records",
                "unclassified_records", "classification_coverage", "classification_status",
                "report_status", "unavailable_reason", "unknown_date_records", "source_coverage",
            )
            stored = [{field: city.get(field) for field in fields} for city in cities]
            rebuilt = [{field: city.get(field) for field in fields} for city in self.map_index["cities"]]
            if canonical_json(stored) != canonical_json(rebuilt):
                for stored_city, rebuilt_city in zip(stored, rebuilt):
                    for field in fields:
                        if canonical_json(stored_city.get(field)) != canonical_json(rebuilt_city.get(field)):
                            raise GoldDataError(
                                f"map_index artifact mismatch for {stored_city.get('city_code')}.{field}: "
                                f"stored={stored_city.get(field)!r} rebuilt={rebuilt_city.get(field)!r}"
                            )
                raise GoldDataError("map_index artifact is inconsistent with city_quarter/release")

    def _resolve_city(self, city_code: str) -> dict[str, Any]:
        resolved = self.alias_lookup.get(city_code)
        if resolved is None:
            raise CityNotFoundError(city_code)
        return self.city_lookup[resolved]

    def health(self) -> dict[str, Any]:
        return {
            "status": "ok",
            "service": "national-appeal-api",
            "data_status": "ready",
            "data_snapshot_id": self.data_snapshot_id,
            "read_only": True,
            "checks": {"raw_data_scanned": False, "llm_called": False, "precomputed_gold_loaded": True},
        }

    def map(self) -> dict[str, Any]:
        return self.map_index

    def cities(self) -> dict[str, Any]:
        return {
            "schema_version": "1.1.0",
            "generated_at": self.generated_at,
            "data_snapshot_id": self.data_snapshot_id,
            "cities": self.map_index["cities"],
        }

    def quarters(self, city_code: str, *, include_invalid: bool = False) -> dict[str, Any]:
        city = self._resolve_city(city_code)
        rows = self.quarters_by_city.get(city["city_code"], [])
        items = []
        for row in rows:
            report = self.reports[(row["city_code"], row["quarter"])]
            if not include_invalid and report["report_status"] == "invalid_current":
                continue
            items.append({
                "quarter": row["quarter"],
                "report_status": report["report_status"],
                "unavailable_reason": report["unavailable_reason"],
                "effective_records": row["effective_records"],
                "classified_records": row["classified_records"],
                "unclassified_records": row["unclassified_records"],
                "classification_coverage": report["classification_coverage"],
                "classification_status": row["classification_status"],
                "comparison_reason": report["comparison_reason"],
                "temporal_status": report["temporal_status"],
                "future_date_records": report["quality"]["future_date_records"],
                "max_observed_message_date": report["quality"]["max_observed_message_date"],
                "report_url": report_url(row["city_code"], row["quarter"]),
            })
        return {
            "schema_version": "1.1.0",
            "data_snapshot_id": self.data_snapshot_id,
            "city": {
                "admin_code": city.get("admin_code"),
                "city_key": city["city_code"],
                "name": city["name"],
                "province": city["province"],
                "level": city["level"],
                "confirmation": city["confirmation"],
            },
            "quarters": items,
            "include_invalid": include_invalid,
        }

    def report(self, city_code: str, quarter: str) -> dict[str, Any]:
        city = self._resolve_city(city_code)
        key = (city["city_code"], quarter)
        if key not in self.reports:
            raise QuarterNotFoundError(city_code, quarter)
        return self.reports[key]

    def data_release(self) -> dict[str, Any]:
        return {
            **self.release,
            "counts": {
                **self.release.get("counts", {}),
                "descriptive_reports": self.status_counts.get("descriptive", 0),
                "unavailable_reports": self.status_counts.get("unavailable", 0),
                "full_reports": self.status_counts.get("full", 0),
                "invalid_current_reports": self.status_counts.get("invalid_current", 0),
            },
            "artifacts": {
                "city_quarter": {"pattern": "city_quarter/*.parquet", "rows": len(self.quarter_rows)},
                "map_index": {"pattern": "map_index/*.parquet", "rows": len(self.city_rows)},
            },
            "report_status_counts": self.status_counts,
            "comparison_reason_counts": self.comparison_counts,
            "api": {
                "read_only": True,
                "endpoints": [
                    "/api/v1/map-index",
                    "/api/v1/cities",
                    "/api/v1/cities/{city_code}/quarters",
                    "/api/v1/cities/{city_code}/reports/{quarter}",
                    "/api/v1/data-release",
                    "/health",
                ],
            },
        }


__all__ = [
    "CityNotFoundError",
    "GoldDataError",
    "GoldStore",
    "QuarterNotFoundError",
]
