"""Deterministic, aggregate-only city-quarter statistics."""

from .core import (
    DEFAULT_TAXONOMY_STATUS,
    DEFAULT_TAXONOMY_VERSION,
    STATISTICS_VERSION,
    UNKNOWN_QUARTER,
    StatisticsError,
    build_report,
    delta_pp,
    is_period,
    normalize_quarter_row,
    period_sort_key,
    previous_quarter,
    proportion,
    quarter_bounds,
    relative_delta,
    stable_city_key,
    volume_grade,
)
from .gold import build_map_index, load_gold, snapshot_id_from_inputs
from .phase0 import build_phase0_gold
from .pipeline import build_pipeline_gold
from .store import CityNotFoundError, GoldDataError, GoldStore, QuarterNotFoundError

__all__ = [
    "CityNotFoundError",
    "DEFAULT_TAXONOMY_STATUS",
    "DEFAULT_TAXONOMY_VERSION",
    "GoldDataError",
    "GoldStore",
    "QuarterNotFoundError",
    "STATISTICS_VERSION",
    "StatisticsError",
    "UNKNOWN_QUARTER",
    "build_map_index",
    "build_phase0_gold",
    "build_pipeline_gold",
    "build_report",
    "delta_pp",
    "is_period",
    "load_gold",
    "normalize_quarter_row",
    "period_sort_key",
    "previous_quarter",
    "proportion",
    "quarter_bounds",
    "relative_delta",
    "snapshot_id_from_inputs",
    "stable_city_key",
    "volume_grade",
]
