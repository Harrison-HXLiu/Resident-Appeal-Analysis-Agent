"""Structure tests for the frozen Phase 4 taxonomy (taxonomy_v1_frozen.yaml)."""

from __future__ import annotations

from pathlib import Path

import yaml

CONFIG = Path(__file__).resolve().parents[1] / "configs" / "taxonomy_v1_frozen.yaml"

EXPECTED_L1 = [
    "c01_housing",
    "c02_urban_planning_construction_renewal",
    "c03_urban_management",
    "c04_public_utilities",
    "c05_transport",
    "c06_education",
    "c07_healthcare",
    "c08_social_security_assistance",
    "c09_labor_employment_income",
    "c10_environmental_pollution",
    "c11_public_safety",
    "c12_market_regulation_consumer",
    "c13_finance",
    "c14_culture_sports_tourism",
    "c15_agriculture_rural",
    "c16_civil_affairs",
    "c17_government_services",
    "c18_other_comprehensive",
]


def _load() -> dict:
    return yaml.safe_load(CONFIG.read_text(encoding="utf-8"))


def test_frozen_taxonomy_has_18_l1_in_order() -> None:
    doc = _load()
    assert doc["taxonomy_status"] == "frozen"
    assert [label["label_id"] for label in doc["labels"]] == EXPECTED_L1


def test_frozen_taxonomy_l2_counts_and_sources() -> None:
    doc = _load()
    entries = [entry for label in doc["labels"] for entry in label["secondary"]]
    assert len(entries) == 126
    assert len({entry["l2_id"] for entry in entries}) == 126
    assert sum(1 for entry in entries if entry["source"] == "client") == 115
    assert sum(1 for entry in entries if entry["source"] == "data_research") == 11
    for label in doc["labels"]:
        assert label["l2_count"] == len(label["secondary"])


def test_frozen_taxonomy_l2_ids_follow_parent_prefix() -> None:
    doc = _load()
    for label in doc["labels"]:
        prefix = label["label_id"].split("_")[0] + "s"
        for entry in label["secondary"]:
            assert entry["l2_id"].startswith(prefix), (label["label_id"], entry["l2_id"])
