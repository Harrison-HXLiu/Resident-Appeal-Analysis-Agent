"""Local TF-IDF character n-gram + LR/LinearSVC pipeline.

The NumPy backend is a portable sparse SGD fallback, not a claim of numerical
parity with scikit-learn. Weak labels may train the pipeline but may never be
used to claim classification accuracy.
"""
from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path
from typing import Any, Iterable, Sequence
import hashlib
import json
import math
import pickle
import re
import time

import numpy as np

from .models import ClassificationResult
from .taxonomy import Taxonomy, validate_gold_labels


class MLConfigurationError(ValueError):
    pass


class SparseMatrix:
    def __init__(self, indptr: np.ndarray, indices: np.ndarray, data: np.ndarray, shape: tuple[int, int]):
        self.indptr = indptr.astype(np.int64, copy=False)
        self.indices = indices.astype(np.int32, copy=False)
        self.data = data.astype(np.float32, copy=False)
        self.shape = shape

    def row(self, index: int) -> tuple[np.ndarray, np.ndarray]:
        start, end = self.indptr[index], self.indptr[index + 1]
        return self.indices[start:end], self.data[start:end]

    def __len__(self) -> int:
        return self.shape[0]


class NumpyTfidf:
    """Pure NumPy/Python sparse char n-gram TF-IDF; deterministic vocabulary."""
    def __init__(self, ngram_range: tuple[int, int] = (1, 3), min_df: int = 2, max_features: int = 30000):
        self.ngram_range = ngram_range
        self.min_df = min_df
        self.max_features = max_features
        self.vocabulary: dict[str, int] = {}
        self.idf = np.empty(0, dtype=np.float32)
        self.fitted = False

    @staticmethod
    def _ngrams(text: str, ngram_range: tuple[int, int]) -> Iterable[str]:
        value = re.sub(r"\s+", " ", str(text)).strip().lower()
        if not value:
            return
        for size in range(ngram_range[0], ngram_range[1] + 1):
            for index in range(max(0, len(value) - size + 1)):
                yield value[index:index + size]

    def fit(self, texts: Sequence[str]) -> "NumpyTfidf":
        from collections import Counter

        document_frequency: Counter[str] = Counter()
        for text in texts:
            document_frequency.update(set(self._ngrams(text, self.ngram_range)))
        eligible = [(term, count) for term, count in document_frequency.items() if count >= self.min_df]
        eligible.sort(key=lambda item: (-item[1], item[0]))
        eligible = eligible[: self.max_features]
        if not eligible:
            raise MLConfigurationError("no n-gram features survived min_df")
        self.vocabulary = {term: index for index, (term, _) in enumerate(eligible)}
        count = len(texts)
        self.idf = np.asarray([math.log((1 + count) / (1 + frequency)) + 1 for _, frequency in eligible], dtype=np.float32)
        self.fitted = True
        return self

    def transform(self, texts: Sequence[str]) -> SparseMatrix:
        if not self.fitted:
            raise MLConfigurationError("vectorizer is not fitted")
        from collections import Counter

        indptr = [0]
        indices: list[int] = []
        data: list[float] = []
        for text in texts:
            counts = Counter(term for term in self._ngrams(text, self.ngram_range) if term in self.vocabulary)
            if counts:
                columns = np.fromiter((self.vocabulary[term] for term in counts), dtype=np.int32)
                values = np.fromiter(counts.values(), dtype=np.float32)
                values = (1.0 + np.log(values)) * self.idf[columns]
                norm = float(np.sqrt(np.dot(values, values)))
                if norm:
                    values /= norm
                order = np.argsort(columns)
                indices.extend(columns[order].tolist())
                data.extend(values[order].tolist())
            indptr.append(len(indices))
        return SparseMatrix(np.asarray(indptr), np.asarray(indices), np.asarray(data), (len(texts), len(self.vocabulary)))


@dataclass
class NumpyLinearModel:
    classes: np.ndarray
    weights: np.ndarray
    bias: np.ndarray
    kind: str

    def decision_function(self, matrix: SparseMatrix) -> np.ndarray:
        output = np.empty((matrix.shape[0], len(self.classes)), dtype=np.float32)
        for row_index in range(matrix.shape[0]):
            columns, values = matrix.row(row_index)
            output[row_index] = self.weights[:, columns] @ values + self.bias
        return output


def _softmax_rows(values: np.ndarray) -> np.ndarray:
    shifted = values - values.max(axis=1, keepdims=True)
    exponentials = np.exp(shifted)
    return exponentials / exponentials.sum(axis=1, keepdims=True)


def _fit_numpy(matrix: SparseMatrix, labels: np.ndarray, classes: np.ndarray, kind: str, epochs: int, seed: int, learning_rate: float) -> NumpyLinearModel:
    rng = np.random.default_rng(seed)
    label_to_index = {label: index for index, label in enumerate(classes.tolist())}
    targets = np.asarray([label_to_index[str(label)] for label in labels], dtype=np.int32)
    weights = np.zeros((len(classes), matrix.shape[1]), dtype=np.float32)
    bias = np.zeros(len(classes), dtype=np.float32)
    regularization = 1e-5
    if kind == "logistic_regression":
        for _ in range(epochs):
            for row_index in rng.permutation(matrix.shape[0]):
                columns, values = matrix.row(row_index)
                probabilities = _softmax_rows((weights[:, columns] @ values + bias)[None, :])[0]
                probabilities[targets[row_index]] -= 1.0
                weights[:, columns] -= learning_rate * (probabilities[:, None] * values[None, :] + regularization * weights[:, columns])
                bias -= learning_rate * probabilities
    elif kind == "linear_svc":
        for class_index in range(len(classes)):
            binary_targets = (targets == class_index).astype(np.float32) * 2.0 - 1.0
            for _ in range(epochs):
                for row_index in rng.permutation(matrix.shape[0]):
                    columns, values = matrix.row(row_index)
                    margin = binary_targets[row_index] * (float(np.dot(weights[class_index, columns], values)) + bias[class_index])
                    if margin < 1.0:
                        step = learning_rate * binary_targets[row_index]
                        weights[class_index, columns] += step * values - learning_rate * regularization * weights[class_index, columns]
                        bias[class_index] += step
    else:
        raise MLConfigurationError(f"unsupported NumPy model kind: {kind}")
    return NumpyLinearModel(classes=classes, weights=weights, bias=bias, kind=kind)


class TfidfClassifier:
    """Pluggable local classifier with weak-label-only output semantics."""
    def __init__(self, taxonomy: Taxonomy, kind: str = "logistic_regression", backend: str = "auto", *, random_state: int = 42, threshold: float = 0.35):
        if kind not in {"logistic_regression", "linear_svc"}:
            raise MLConfigurationError("kind must be logistic_regression or linear_svc")
        if backend not in {"auto", "sklearn", "numpy"}:
            raise MLConfigurationError("backend must be auto, sklearn or numpy")
        self.taxonomy = taxonomy
        self.kind = kind
        self.requested_backend = backend
        self.backend = ""
        self.random_state = random_state
        self.threshold = threshold
        self.vectorizer: Any = None
        self.model: Any = None
        self.model_version = ""
        self.metadata: dict[str, Any] = {}

    def fit(self, texts: Sequence[str], labels: Sequence[str]) -> "TfidfClassifier":
        if len(texts) != len(labels) or len(texts) < 4:
            raise MLConfigurationError("need at least four aligned labeled rows")
        unique = sorted(set(labels))
        unknown = set(unique) - set(self.taxonomy.label_ids)
        if unknown:
            raise MLConfigurationError(f"unknown labels: {sorted(unknown)}")
        if len(unique) < 2:
            raise MLConfigurationError("weak-label training requires at least two classes")
        backend = self._select_backend()
        started = time.perf_counter()
        if backend == "sklearn":
            from sklearn.feature_extraction.text import TfidfVectorizer
            from sklearn.linear_model import LogisticRegression
            from sklearn.svm import LinearSVC

            self.vectorizer = TfidfVectorizer(
                analyzer="char", ngram_range=(1, 3), min_df=2, max_features=50000,
                sublinear_tf=True, lowercase=True, dtype=np.float32,
            )
            matrix = self.vectorizer.fit_transform(list(texts))
            if self.kind == "logistic_regression":
                self.model = LogisticRegression(max_iter=1000, class_weight="balanced", random_state=self.random_state)
            else:
                self.model = LinearSVC(class_weight="balanced", random_state=self.random_state, dual="auto")
            self.model.fit(matrix, np.asarray(labels))
        else:
            self.vectorizer = NumpyTfidf(ngram_range=(1, 3), min_df=2, max_features=30000)
            matrix = self.vectorizer.fit(list(texts))
            matrix = self.vectorizer.transform(list(texts))
            self.model = _fit_numpy(
                matrix, np.asarray(labels), np.asarray(unique), self.kind,
                epochs=30, seed=self.random_state, learning_rate=0.08,
            )
        self.backend = backend
        fingerprint = {
            "backend": backend, "kind": self.kind, "taxonomy": self.taxonomy.version,
            "features": int(matrix.shape[1]), "rows": len(texts), "classes": unique,
            "random_state": self.random_state,
        }
        digest = hashlib.sha256(json.dumps(fingerprint, ensure_ascii=False, sort_keys=True).encode("utf-8")).hexdigest()[:12]
        self.model_version = f"tfidf-char13-{self.kind}-{backend}-{digest}"
        self.metadata = {
            **fingerprint, "model_version": self.model_version,
            "fit_seconds": round(time.perf_counter() - started, 4),
            "weak_label_only": True, "accuracy_claimed": False,
            "implementation_difference": "NumPy backend uses sparse SGD; sklearn backend uses library solvers; numerical parity is not claimed.",
        }
        return self

    def _select_backend(self) -> str:
        if self.requested_backend == "numpy":
            return "numpy"
        if self.requested_backend == "sklearn":
            try:
                import sklearn  # noqa: F401
            except Exception as exc:
                raise MLConfigurationError(f"sklearn requested but unavailable: {type(exc).__name__}: {exc}") from exc
            return "sklearn"
        try:
            import sklearn  # noqa: F401
        except Exception:
            return "numpy"
        return "sklearn"

    def _check_fitted(self) -> None:
        if self.model is None or self.vectorizer is None:
            raise MLConfigurationError("classifier is not fitted")

    def predict_proba_or_decision(self, texts: Sequence[str]) -> tuple[np.ndarray, np.ndarray]:
        self._check_fitted()
        matrix = self.vectorizer.transform(list(texts))
        if self.backend == "sklearn":
            if self.kind == "logistic_regression":
                return self.model.predict_proba(matrix), self.model.classes_
            return self.model.decision_function(matrix), self.model.classes_
        values = self.model.decision_function(matrix)
        if self.kind == "logistic_regression":
            return _softmax_rows(values), self.model.classes
        return values, self.model.classes

    def predict(self, texts: Sequence[str]) -> list[ClassificationResult]:
        self._check_fitted()
        if not texts:
            return []
        values, classes = self.predict_proba_or_decision(texts)
        results: list[ClassificationResult] = []
        for text, row in zip(texts, values):
            if len(str(text).strip()) < 8:
                results.append(self._reject("empty_or_too_short"))
                continue
            best = int(np.argmax(row))
            score = float(row[best])
            if self.kind == "linear_svc":
                accepted = score >= self.threshold
                score_type = "decision_function_not_probability"
            else:
                accepted = score >= self.threshold
                score_type = "predicted_probability"
            label_id = str(classes[best]) if accepted else None
            candidates = tuple({
                "label_id": str(classes[index]),
                "label_name": self.taxonomy.require_label(str(classes[index])).name,
                "score": round(float(row[index]), 6),
            } for index in np.argsort(-row)[:3])
            results.append(ClassificationResult(
                label_id=label_id,
                label_name=self.taxonomy.require_label(label_id).name if label_id else None,
                score=round(score, 6), score_type=score_type, threshold=self.threshold,
                classification_status="weak_labeled" if accepted else "unclassified",
                review_status="weak_labeled" if accepted else "pending_review",
                model_version=self.model_version, taxonomy_version=self.taxonomy.version,
                backend=f"tfidf_{self.kind}_{self.backend}",
                reason="local_weak_label_model", candidate_labels=candidates,
                reject_reason=None if accepted else "below_threshold",
            ))
        return results

    def _reject(self, reason: str) -> ClassificationResult:
        return ClassificationResult(
            label_id=None, label_name=None, score=0.0, score_type="not_scored",
            threshold=self.threshold, classification_status="unclassified",
            review_status="pending_review", model_version=self.model_version,
            taxonomy_version=self.taxonomy.version, backend=f"tfidf_{self.kind}_{self.backend}",
            reason=reason, reject_reason=reason,
        )

    def save(self, path: str | Path) -> None:
        self._check_fitted()
        target = Path(path)
        target.parent.mkdir(parents=True, exist_ok=True)
        temporary = target.with_suffix(target.suffix + ".tmp")
        with temporary.open("wb") as handle:
            pickle.dump(self, handle, protocol=pickle.HIGHEST_PROTOCOL)
        temporary.replace(target)

    @classmethod
    def load(cls, path: str | Path, *, expected_sha256: str | None = None) -> "TfidfClassifier":
        # Pin artifacts to the locally recorded training manifest before unpickling.
        target = Path(path)
        if expected_sha256 is not None:
            actual_sha256 = hashlib.sha256(target.read_bytes()).hexdigest()
            if actual_sha256.lower() != str(expected_sha256).lower():
                raise MLConfigurationError(f"model artifact SHA256 mismatch: {target}")
        with target.open("rb") as handle:
            value = pickle.load(handle)
        if not isinstance(value, cls):
            raise MLConfigurationError("unsupported model artifact")
        return value


def evaluate_approved(predictions: Sequence[ClassificationResult], approved_labels: Sequence[str], taxonomy: Taxonomy) -> dict[str, Any]:
    """Accuracy metrics are permitted only for an explicitly approved gold set."""
    if len(predictions) != len(approved_labels):
        raise ValueError("prediction/gold length mismatch")
    validate_gold_labels(approved_labels, taxonomy)
    truth = [str(value) for value in approved_labels]
    predicted = [item.label_id or "__unclassified__" for item in predictions]
    labels = list(taxonomy.label_ids) + ["__unclassified__"]
    label_to_index = {label: index for index, label in enumerate(labels)}
    matrix = np.zeros((len(labels), len(labels)), dtype=np.int64)
    for actual, guess in zip(truth, predicted):
        matrix[label_to_index[actual], label_to_index[guess]] += 1
    per_label: dict[str, Any] = {}
    for label in labels:
        index = label_to_index[label]
        tp = int(matrix[index, index])
        predicted_count = int(matrix[:, index].sum())
        support = int(matrix[index, :].sum())
        precision = tp / predicted_count if predicted_count else 0.0
        recall = tp / support if support else 0.0
        f1 = 2 * precision * recall / (precision + recall) if precision + recall else 0.0
        per_label[label] = {"precision": precision, "recall": recall, "f1-score": f1, "support": support}
    return {
        "evaluation_status": "approved_gold_only",
        "is_gold": True,
        "n": len(truth),
        "accuracy": float(np.trace(matrix) / len(truth)),
        "per_label": per_label,
        "labels": labels,
        "confusion_matrix": matrix.tolist(),
        "metrics_backend": "pure_python_numpy",
    }
