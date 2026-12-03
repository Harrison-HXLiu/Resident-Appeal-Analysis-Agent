"""Fail-closed local Embedding and DeepSeek adapters.

Phase 1 never downloads weights and never permits a paid/remote API call.
"""
from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path
from typing import Any, Protocol, Sequence
from urllib.parse import urlparse
import os

from .models import ClassificationResult
from .taxonomy import Taxonomy


class GateError(RuntimeError):
    """A required local/offline permission or asset is absent."""


class EmbeddingBackend(Protocol):
    def encode(self, texts: Sequence[str]) -> Any: ...


class DeepSeekTransport(Protocol):
    def complete_json(self, endpoint: str, payload: dict[str, Any]) -> dict[str, Any]: ...


@dataclass(frozen=True)
class GateStatus:
    backend: str
    status: str
    reason: str
    details: dict[str, Any]


def local_model_weights(path: str | Path) -> list[Path]:
    root = Path(path)
    if not root.exists() or not root.is_dir():
        raise GateError(f"local model directory does not exist: {root}")
    weights = sorted([
        item for item in root.iterdir()
        if item.is_file() and item.suffix.lower() in {".safetensors", ".bin", ".pt", ".pth", ".onnx"}
    ])
    if not weights:
        raise GateError(f"no local model weights in: {root}")
    return weights


class LocalEmbeddingBackend:
    """Loads only an explicitly supplied, already-installed local model."""
    def __init__(self, model_path: str | Path, *, allow_network: bool = False, batch_size: int = 32):
        if allow_network:
            raise GateError("Embedding network access is forbidden in Phase 1")
        self.model_path = Path(model_path)
        self.allow_network = False
        self.batch_size = batch_size
        self._model: Any = None
        self.model_version = f"local-embedding:{self.model_path.name}:unverified"

    @classmethod
    def gate(cls, model_path: str | Path | None) -> GateStatus:
        if not model_path:
            return GateStatus("local_embedding", "BLOCKED", "no_local_model_configured", {"downloads": 0, "network": False})
        try:
            weights = local_model_weights(model_path)
        except GateError as exc:
            return GateStatus("local_embedding", "BLOCKED", str(exc), {"downloads": 0, "network": False})
        return GateStatus("local_embedding", "READY_UNTESTED", "local_weights_present_runtime_validation_required", {
            "weights": [item.name for item in weights], "downloads": 0, "network": False,
        })

    def _load(self) -> Any:
        if self._model is not None:
            return self._model
        local_model_weights(self.model_path)
        os.environ["HF_HUB_OFFLINE"] = "1"
        os.environ["TRANSFORMERS_OFFLINE"] = "1"
        try:
            from sentence_transformers import SentenceTransformer
        except Exception as exc:
            raise GateError(f"sentence_transformers unavailable: {type(exc).__name__}: {exc}") from exc
        try:
            self._model = SentenceTransformer(
                str(self.model_path), local_files_only=True, trust_remote_code=False,
            )
        except Exception as exc:
            raise GateError(f"offline local model load failed: {type(exc).__name__}: {exc}") from exc
        return self._model

    def encode(self, texts: Sequence[str]) -> Any:
        if not texts:
            return []
        model = self._load()
        vectors = model.encode(list(texts), batch_size=self.batch_size, show_progress_bar=False, convert_to_numpy=True)
        return vectors

    def classify(self, texts: Sequence[str], taxonomy: Taxonomy, reference_embeddings: Any, reference_labels: Sequence[str]) -> list[ClassificationResult]:
        raise GateError("Embedding classification requires an approved reference set; interface reserved, Phase 1 untested")


class DeepSeekBackend:
    """Offline/local-endpoint-only interface. No remote HTTP implementation."""
    def __init__(self, endpoint: str | None = None, *, offline_approved: bool = False, transport: DeepSeekTransport | None = None, model: str = "local-deepseek"):
        self.endpoint = endpoint or os.environ.get("DEEPSEEK_LOCAL_ENDPOINT", "")
        self.offline_approved = offline_approved or os.environ.get("DEEPSEEK_OFFLINE_APPROVED", "").lower() == "true"
        self.transport = transport
        self.model = model
        self.threshold = 0.35
        self.model_version = f"deepseek-offline-interface:{model}:0.1.0"

    @classmethod
    def gate(cls, endpoint: str | None = None, *, offline_approved: bool = False, transport_present: bool = False) -> GateStatus:
        backend = cls(endpoint, offline_approved=offline_approved)
        if not backend.offline_approved:
            return GateStatus("deepseek", "BLOCKED", "offline_approval_not_granted", {"network_calls": 0})
        parsed = urlparse(backend.endpoint or "")
        if parsed.scheme not in {"http", "https"} or parsed.hostname not in {"127.0.0.1", "localhost", "::1"}:
            return GateStatus("deepseek", "BLOCKED", "only_loopback_local_endpoint_allowed", {"network_calls": 0})
        if backend.transport is None and not transport_present:
            return GateStatus("deepseek", "BLOCKED", "local_transport_not_configured", {"network_calls": 0})
        return GateStatus("deepseek", "READY_LOCAL_ONLY", "loopback_endpoint_and_offline_approval_present", {
            "endpoint": backend.endpoint, "network_calls": 0, "paid_api": False,
        })

    def _check_gate(self) -> None:
        status = self.gate(self.endpoint, offline_approved=self.offline_approved, transport_present=self.transport is not None)
        if status.status == "BLOCKED":
            raise GateError(status.reason)

    def classify(self, texts: Sequence[str], taxonomy: Taxonomy) -> list[ClassificationResult]:
        self._check_gate()
        if self.transport is None:
            raise GateError("local_transport_not_configured")
        from ..privacy.redaction import redact_text

        if len(texts) > 200:
            raise GateError("Phase 1 local batch limit is 200")
        payload = {
            "model": self.model,
            "taxonomy_version": taxonomy.version,
            "items": [{"id": index, "text": redact_text(text, limit=1200).text} for index, text in enumerate(texts)],
        }
        response = self.transport.complete_json(self.endpoint, payload)
        if not isinstance(response, dict) or not isinstance(response.get("items"), list):
            raise GateError("invalid local DeepSeek response schema")
        by_id = {item.get("id"): item for item in response["items"] if isinstance(item, dict)}
        results: list[ClassificationResult] = []
        for index, _ in enumerate(texts):
            item = by_id.get(index, {})
            label_id = item.get("label_id")
            if label_id not in taxonomy.label_ids:
                results.append(ClassificationResult(
                    label_id=None, label_name=None, score=0.0, score_type="not_scored",
                    threshold=self.threshold, classification_status="unclassified", review_status="pending_review",
                    model_version=self.model_version, taxonomy_version=taxonomy.version,
                    backend="deepseek_offline_interface", reason="invalid_or_missing_label", reject_reason="invalid_label",
                ))
                continue
            score = min(1.0, max(0.0, float(item.get("score", 0.0))))
            accepted = score >= self.threshold
            results.append(ClassificationResult(
                label_id=label_id if accepted else None,
                label_name=taxonomy.require_label(label_id).name if accepted else None,
                score=score, score_type="self_reported_not_calibrated",
                threshold=self.threshold,
                classification_status="weak_labeled" if accepted else "unclassified",
                review_status="weak_labeled" if accepted else "pending_review",
                model_version=self.model_version, taxonomy_version=taxonomy.version,
                backend="deepseek_offline_interface",
                reason="local_endpoint_response" if accepted else "below_threshold",
                reject_reason=None if accepted else "below_threshold",
            ))
        return results


def check_embedding_gate(model_path: str | Path | None = None) -> GateStatus:
    return LocalEmbeddingBackend.gate(model_path)


def check_deepseek_gate(endpoint: str | None = None, *, offline_approved: bool = False) -> GateStatus:
    return DeepSeekBackend.gate(endpoint, offline_approved=offline_approved)
