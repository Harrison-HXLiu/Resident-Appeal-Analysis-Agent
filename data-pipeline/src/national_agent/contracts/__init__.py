"""Versioned JSON contracts for Phase 1 reports, map index, and messages."""

from __future__ import annotations

import json
from functools import lru_cache
from pathlib import Path
from typing import Any

CONTRACT_VERSION = "1.1.0"
CONTRACT_DIR = Path(__file__).resolve().parent
CONTRACT_NAMES = ("city_report", "map_index", "standard_message", "api_response")


@lru_cache(maxsize=4)
def load_contract(name: str) -> dict[str, Any]:
    """Load one bundled, standalone JSON Schema without touching raw data."""

    if name not in CONTRACT_NAMES:
        raise KeyError(f"unknown contract: {name}")
    with (CONTRACT_DIR / f"{name}_schema.json").open(encoding="utf-8") as handle:
        return json.load(handle)


def contract_path(name: str) -> Path:
    if name not in CONTRACT_NAMES:
        raise KeyError(f"unknown contract: {name}")
    return CONTRACT_DIR / f"{name}_schema.json"


__all__ = ["CONTRACT_VERSION", "CONTRACT_NAMES", "contract_path", "load_contract"]
