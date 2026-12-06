"""Stable classification result contract shared by all backends."""
from __future__ import annotations

from dataclasses import asdict, dataclass, field
from typing import Any


@dataclass(frozen=True)
class ClassificationResult:
    label_id: str | None
    label_name: str | None
    score: float
    score_type: str
    threshold: float
    classification_status: str
    review_status: str
    model_version: str
    taxonomy_version: str
    backend: str
    reason: str
    candidate_labels: tuple[dict[str, Any], ...] = field(default_factory=tuple)
    secondary_label_ids: tuple[str, ...] = field(default_factory=tuple)
    reject_reason: str | None = None
    weak_label_only: bool = True
    is_gold: bool = False

    def to_dict(self) -> dict[str, Any]:
        value = asdict(self)
        value["candidate_labels"] = list(value["candidate_labels"])
        value["secondary_label_ids"] = list(value["secondary_label_ids"])
        return value


@dataclass(frozen=True)
class BatchPrediction:
    results: tuple[ClassificationResult, ...]
    elapsed_seconds: float
    backend: str
    model_version: str
