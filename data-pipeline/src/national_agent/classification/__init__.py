"""Candidate taxonomy, weak-label rules, local ML and offline gates."""
from .gates import DeepSeekBackend, GateError, LocalEmbeddingBackend, check_deepseek_gate, check_embedding_gate
from .models import ClassificationResult
from .rules import RuleClassifier
from .taxonomy import DEFAULT_TAXONOMY_PATH, Taxonomy

__all__ = [
    "ClassificationResult", "DeepSeekBackend", "DEFAULT_TAXONOMY_PATH", "GateError",
    "LocalEmbeddingBackend", "RuleClassifier", "Taxonomy", "check_deepseek_gate",
    "check_embedding_gate",
]
