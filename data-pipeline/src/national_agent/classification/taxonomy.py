"""Versioned candidate taxonomy and Suzhou compatibility mapping.

The 18 level-one names are user-supplied.  Everything beyond those names is a
candidate and must not be presented as an approved client definition.
"""
from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path
from typing import Any, Mapping

import yaml

DEFAULT_TAXONOMY_PATH = Path(__file__).resolve().parents[3] / "configs" / "taxonomy.yaml"
REVIEW_STATUSES = frozenset({"weak_labeled", "pending_review", "approved", "rejected"})


class TaxonomyError(ValueError):
    """Invalid or unapproved taxonomy configuration."""


@dataclass(frozen=True)
class Label:
    label_id: str
    name: str
    label_name: str
    level: int
    parent_id: str | None
    definition_status: str
    definition: str
    include_examples: tuple[Any, ...]
    exclude_examples: tuple[Any, ...]
    ambiguous_labels: tuple[Any, ...]
    version: str
    approval_status: str
    candidate_scope: str
    candidate_secondary: tuple[dict[str, Any], ...]
    priority: int = 0
    department_basis: str = ""
    source_ref: str = ""
    inclusion_criteria: str = ""
    exclusion_criteria: str = ""
    adjacent_distinction: str = ""
    example_status: str = "unspecified"


@dataclass(frozen=True)
class SuzhouMapping:
    source_topic: str
    target_label_ids: tuple[str, ...]
    mapping_type: str
    status: str


class Taxonomy:
    def __init__(self, config: Mapping[str, Any]):
        self.config = dict(config)
        self.version = str(config["taxonomy_version"])
        self.status = str(config["taxonomy_status"])
        self.approval_status = str(config["approval_status"])
        self.labels = tuple(Label(**item) for item in config["labels"])
        if len(self.labels) != 18:
            raise TaxonomyError(f"expected exactly 18 candidate labels, got {len(self.labels)}")
        ids = [item.label_id for item in self.labels]
        if len(ids) != len(set(ids)):
            raise TaxonomyError("duplicate level-one label_id")
        if any(item.level != 1 or item.parent_id is not None for item in self.labels):
            raise TaxonomyError("all 18 labels must be level-one roots")
        if any(item.definition_status != "pending_approval" or item.approval_status != "pending_approval" for item in self.labels):
            raise TaxonomyError("candidate definitions must remain pending_approval")
        required_fields = ("label_name", "definition", "include_examples", "exclude_examples", "ambiguous_labels", "version", "approval_status")
        for index, label in enumerate(self.labels):
            for field in required_fields:
                if field not in config["labels"][index]:
                    raise TaxonomyError(f"{label.label_id} missing required field: {field}")
        secondary_ids: list[str] = []
        for label in self.labels:
            for secondary in label.candidate_secondary:
                if secondary.get("status") != "pending_approval" or secondary.get("approval_status") != "pending_approval":
                    raise TaxonomyError("secondary labels must remain pending_approval")
                for field in required_fields:
                    if field not in secondary:
                        raise TaxonomyError(f"{secondary.get('label_id')} missing required field: {field}")
                secondary_ids.append(secondary["label_id"])
        if len(secondary_ids) != len(set(secondary_ids)):
            raise TaxonomyError("duplicate secondary label_id")
        self.by_id = {item.label_id: item for item in self.labels}
        mapping = config["suzhou_mapping"]
        self.suzhou_mapping_version = str(mapping["mapping_version"])
        self.suzhou_mappings = tuple(SuzhouMapping(**item) for item in mapping["mappings"])
        if len(self.suzhou_mappings) != 13:
            raise TaxonomyError("expected exactly 13 Suzhou compatibility mappings")
        if len({item.source_topic for item in self.suzhou_mappings}) != 13:
            raise TaxonomyError("duplicate Suzhou source topic")
        for item in self.suzhou_mappings:
            unknown = set(item.target_label_ids) - set(ids)
            if unknown:
                raise TaxonomyError(f"unknown Suzhou mapping targets: {sorted(unknown)}")

    @classmethod
    def load(cls, path: str | Path = DEFAULT_TAXONOMY_PATH) -> "Taxonomy":
        with Path(path).open("r", encoding="utf-8") as handle:
            return cls(yaml.safe_load(handle))

    @property
    def label_ids(self) -> tuple[str, ...]:
        return tuple(item.label_id for item in self.labels)

    @property
    def names(self) -> tuple[str, ...]:
        return tuple(item.name for item in self.labels)

    def require_label(self, label_id: str) -> Label:
        try:
            return self.by_id[label_id]
        except KeyError as exc:
            raise TaxonomyError(f"unknown label_id: {label_id}") from exc

    def map_suzhou(self, source_topic: str | None) -> dict[str, Any]:
        """Map an explicitly identified Suzhou topic; never infer from raw_category."""
        value = "" if source_topic is None else str(source_topic).strip()
        for mapping in self.suzhou_mappings:
            if mapping.source_topic == value:
                return {
                    "source_topic": value,
                    "target_label_ids": list(mapping.target_label_ids),
                    "primary_label_id": mapping.target_label_ids[0],
                    "mapping_type": mapping.mapping_type,
                    "mapping_version": self.suzhou_mapping_version,
                    "mapping_status": mapping.status,
                    "is_gold": False,
                }
        return {
            "source_topic": value,
            "target_label_ids": [],
            "primary_label_id": None,
            "mapping_type": "unmapped",
            "mapping_version": self.suzhou_mapping_version,
            "mapping_status": "pending_review",
            "is_gold": False,
        }

    def dictionary_rows(self) -> list[dict[str, Any]]:
        rows: list[dict[str, Any]] = []
        for label in self.labels:
            rows.append({
                "taxonomy_version": self.version,
                "taxonomy_status": self.status,
                "label_id": label.label_id,
                "label_name": label.label_name,
                "name": label.name,
                "level": label.level,
                "parent_id": label.parent_id,
                "definition": label.definition,
                "include_examples": list(label.include_examples),
                "exclude_examples": list(label.exclude_examples),
                "ambiguous_labels": list(label.ambiguous_labels),
                "version": label.version,
                "approval_status": label.approval_status,
                "definition_status": label.definition_status,
                "candidate_scope": label.candidate_scope,
                "priority": label.priority,
                "department_basis": label.department_basis,
                "source_ref": label.source_ref,
                "inclusion_criteria": label.inclusion_criteria,
                "exclusion_criteria": label.exclusion_criteria,
                "adjacent_distinction": label.adjacent_distinction,
                "example_status": label.example_status,
                "is_gold": False,
            })
            for secondary in label.candidate_secondary:
                rows.append({
                    "taxonomy_version": self.version,
                    "taxonomy_status": self.status,
                    "label_id": secondary["label_id"],
                    "label_name": secondary["label_name"],
                    "name": secondary["name"],
                    "level": 2,
                    "parent_id": label.label_id,
                    "definition": secondary["definition"],
                    "include_examples": list(secondary["include_examples"]),
                    "exclude_examples": list(secondary["exclude_examples"]),
                    "ambiguous_labels": list(secondary["ambiguous_labels"]),
                    "version": secondary["version"],
                    "approval_status": secondary["approval_status"],
                    "definition_status": secondary["status"],
                    "candidate_scope": "",
                    "is_gold": False,
                })
        return rows


def validate_gold_labels(labels: Any, taxonomy: Taxonomy) -> None:
    """Only explicitly approved labels may be used to report accuracy."""
    import pandas as pd

    if not isinstance(labels, pd.Series):
        labels = pd.Series(labels)
    if labels.empty:
        raise ValueError("gold evaluation requires a non-empty approved label set")
    unknown = set(labels.unique()) - set(taxonomy.label_ids)
    if unknown:
        raise TaxonomyError(f"gold labels outside taxonomy: {sorted(unknown)}")
