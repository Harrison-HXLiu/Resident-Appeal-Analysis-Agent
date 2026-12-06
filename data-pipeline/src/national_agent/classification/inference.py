"""Resumable, cache-aware Phase 3 batch classification for pilot runs.

The runner never writes official national classifications. It is a technical
pipeline for authorized pilot data and always preserves weak-label provenance.
"""
from __future__ import annotations

import hashlib
import json
import math
import os
import time
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Iterable, Mapping, Protocol, Sequence

import pandas as pd

from .annotation import compute_model_input_hash
from .models import ClassificationResult
from .taxonomy import Taxonomy

CACHE_SCHEMA_VERSION = "phase3-classification-cache-1.0.0"
PIPELINE_VERSION = "phase3-batch-inference-1.0.0"


class Predictor(Protocol):
    model_version: str
    taxonomy: Taxonomy

    def predict(self, texts: Sequence[str]) -> list[ClassificationResult]:
        ...


@dataclass(frozen=True)
class BatchInferenceConfig:
    batch_size: int = 1000
    max_text_chars: int = 4000
    device: str = "cpu"
    preprocessing_version: str = "title-content-v1"
    inference_config_version: str = "tfidf-rule-pilot-1.0.0"

    def validate(self) -> None:
        if self.batch_size <= 0:
            raise ValueError("batch_size must be positive")
        if self.max_text_chars <= 0:
            raise ValueError("max_text_chars must be positive")
        if self.device not in {"cpu", "cuda", "auto"}:
            raise ValueError("device must be cpu, cuda or auto")


def _sha256(value: str) -> str:
    return hashlib.sha256(value.encode("utf-8")).hexdigest()


def cache_key(
    *,
    model_input_hash: str,
    model_version: str,
    taxonomy_version: str,
    privacy_version: str,
    preprocessing_version: str,
    inference_config_version: str,
    max_text_chars: int,
) -> str:
    return _sha256(json.dumps({
        "cache_schema_version": CACHE_SCHEMA_VERSION,
        "model_input_hash": model_input_hash,
        "model_version": model_version,
        "taxonomy_version": taxonomy_version,
        "privacy_version": privacy_version,
        "preprocessing_version": preprocessing_version,
        "inference_config_version": inference_config_version,
        "max_text_chars": max_text_chars,
    }, ensure_ascii=False, sort_keys=True))


def _text(row: Mapping[str, Any], limit: int) -> str:
    return f"{row.get('title_masked') or ''}\n{row.get('content_masked') or ''}".strip()[:limit]


def _confidence(result: ClassificationResult) -> float:
    score = float(result.score)
    if result.score_type == "decision_function_not_probability":
        # LinearSVC margins are unbounded; squash only for the storage contract.
        score = 1.0 / (1.0 + math.exp(-max(-30.0, min(30.0, score))))
    return round(max(0.0, min(1.0, score)), 6)


def _row_from_result(
    row: Mapping[str, Any], result: ClassificationResult, *, model_input_hash: str,
    privacy_version: str, run_id: str, cache_hit: bool,
) -> dict[str, Any]:
    status = "weak_labeled" if result.label_id else "unclassified"
    return {
        "message_id": str(row.get("message_id") or ""),
        "content_hash": row.get("content_hash"),
        "classification_input_hash": row.get("classification_input_hash"),
        "model_input_hash": model_input_hash,
        "topic_l1_id": result.label_id,
        "topic_l2_id": None,
        "ctype_normalized": None,
        "auxiliary_topic_ids": list(result.secondary_label_ids),
        "confidence": _confidence(result),
        "classification_status": status,
        "taxonomy_version": result.taxonomy_version,
        "model_version": result.model_version,
        "privacy_version": privacy_version,
        "classified_at": datetime.now(timezone.utc).isoformat(),
        "backend": result.backend,
        "classification_run_id": run_id,
        "weak_label_only": True,
        "is_gold": False,
        "cache_hit": cache_hit,
    }


class ClassificationBatchRunner:
    def __init__(self, predictor: Predictor, taxonomy: Taxonomy, config: BatchInferenceConfig):
        config.validate()
        self.predictor = predictor
        self.taxonomy = taxonomy
        self.config = config
        self.device_used = "cpu"
        self.degraded_batches = 0

    def _context(self, privacy_version: str) -> dict[str, Any]:
        return {
            "model_version": str(self.predictor.model_version),
            "taxonomy_version": str(self.taxonomy.version),
            "privacy_version": str(privacy_version),
            "preprocessing_version": self.config.preprocessing_version,
            "inference_config_version": self.config.inference_config_version,
            "max_text_chars": self.config.max_text_chars,
        }

    def _load_cache(self, path: Path) -> dict[str, dict[str, Any]]:
        cache: dict[str, dict[str, Any]] = {}
        if not path.is_file():
            return cache
        for line in path.read_text(encoding="utf-8").splitlines():
            if not line.strip():
                continue
            try:
                item = json.loads(line)
            except json.JSONDecodeError:
                continue
            key = str(item.get("cache_key") or "")
            if key:
                cache[key] = item
        return cache

    @staticmethod
    def _append_cache(path: Path, items: Sequence[Mapping[str, Any]]) -> None:
        if not items:
            return
        path.parent.mkdir(parents=True, exist_ok=True)
        with path.open("a", encoding="utf-8") as handle:
            for item in items:
                handle.write(json.dumps(dict(item), ensure_ascii=False, sort_keys=True) + "\n")
            handle.flush()
            os.fsync(handle.fileno())

    def _predict_batch(self, texts: Sequence[str]) -> list[ClassificationResult]:
        try:
            results = self.predictor.predict(texts)
            if len(results) != len(texts):
                raise ValueError(
                    f"predictor returned {len(results)} results for {len(texts)} texts"
                )
            return results
        except (MemoryError, RuntimeError) as exc:
            if "out of memory" not in str(exc).lower() and not isinstance(exc, MemoryError):
                raise
            self.degraded_batches += 1
            midpoint = max(1, len(texts) // 2)
            if midpoint == len(texts):
                raise
            left = self._predict_batch(texts[:midpoint])
            right = self._predict_batch(texts[midpoint:])
            return left + right

    def run(
        self,
        batches: Iterable[Sequence[Mapping[str, Any]]],
        output_dir: str | Path,
        *,
        run_id: str,
        cache_path: str | Path | None = None,
        checkpoint_path: str | Path | None = None,
        input_fingerprint: str | None = None,
    ) -> dict[str, Any]:
        output = Path(output_dir)
        shards = output / "shards"
        shards.mkdir(parents=True, exist_ok=True)
        cache_file = Path(cache_path) if cache_path else output / "classification_cache.jsonl"
        checkpoint_file = Path(checkpoint_path) if checkpoint_path else output / "checkpoint.json"
        cache = self._load_cache(cache_file)
        cache_hits = 0
        shard_files: list[str] = []
        started = time.perf_counter()
        state_id = _sha256(f"{run_id}|{input_fingerprint or ''}")
        checkpoint = {"next_batch": 0, "processed_rows": 0, "input_digest": state_id, "run_id": run_id, "input_fingerprint": input_fingerprint}
        if checkpoint_file.is_file():
            try:
                checkpoint = json.loads(checkpoint_file.read_text(encoding="utf-8"))
            except json.JSONDecodeError:
                checkpoint = {"next_batch": 0, "processed_rows": 0, "input_digest": state_id, "run_id": run_id, "input_fingerprint": input_fingerprint}
        if checkpoint.get("input_digest") != state_id:
            for stale in shards.glob("part-*.parquet"):
                stale.unlink()
            checkpoint = {"next_batch": 0, "processed_rows": 0, "input_digest": state_id, "run_id": run_id, "input_fingerprint": input_fingerprint}
        elif not checkpoint_file.is_file():
            for stale in shards.glob("part-*.parquet"):
                stale.unlink()
        processed = int(checkpoint.get("processed_rows", 0))
        for batch_index, rows in enumerate(batches):
            if batch_index < int(checkpoint.get("next_batch", 0)):
                continue
            rows = list(rows)
            if not rows:
                continue
            texts = [_text(row, self.config.max_text_chars) for row in rows]
            privacy_versions = [str(row.get("privacy_version") or "") for row in rows]
            model_hashes = [
                compute_model_input_hash(row.get("title_masked"), row.get("content_masked"), privacy)
                for row, privacy in zip(rows, privacy_versions)
            ]
            contexts = [self._context(privacy) for privacy in privacy_versions]
            keys = [
                cache_key(model_input_hash=hash_value, **context)
                for hash_value, context in zip(model_hashes, contexts)
            ]
            pending_positions = [position for position, key in enumerate(keys) if key not in cache]
            pending_results: dict[int, ClassificationResult] = {}
            new_cache_items: list[dict[str, Any]] = []
            if pending_positions:
                pending_texts = [texts[position] for position in pending_positions]
                predicted = self._predict_batch(pending_texts)
                for position, result in zip(pending_positions, predicted):
                    pending_results[position] = result
                    cache[keys[position]] = {
                        "cache_key": keys[position],
                        "schema_version": CACHE_SCHEMA_VERSION,
                        "model_input_hash": model_hashes[position],
                        **contexts[position],
                        "label_id": result.label_id,
                        "confidence": _confidence(result),
                        "classification_status": "weak_labeled" if result.label_id else "unclassified",
                        "backend": result.backend,
                        "score_type": result.score_type,
                    }
                    new_cache_items.append(cache[keys[position]])
                self._append_cache(cache_file, new_cache_items)
            output_rows: list[dict[str, Any]] = []
            for position, row in enumerate(rows):
                hit = position not in pending_results
                if hit:
                    cache_hits += 1
                result = pending_results.get(position)
                if result is None:
                    item = cache.get(keys[position], {})
                    # Old-context entries cannot reach this branch because the key contains context.
                    result = ClassificationResult(
                        label_id=item.get("label_id"), label_name=None,
                        score=float(item.get("confidence") or 0.0),
                        score_type="cached_confidence",
                        threshold=0.0,
                        classification_status=str(item.get("classification_status") or "unclassified"),
                        review_status="weak_labeled", model_version=self.predictor.model_version,
                        taxonomy_version=self.taxonomy.version, backend=str(item.get("backend") or "cache"),
                        reason="cache_hit", weak_label_only=True, is_gold=False,
                    )
                output_rows.append(_row_from_result(
                    row, result, model_input_hash=model_hashes[position],
                    privacy_version=privacy_versions[position], run_id=run_id, cache_hit=hit,
                ))
            shard = shards / f"part-{batch_index:06d}.parquet"
            pd.DataFrame(output_rows).to_parquet(shard, index=False)
            shard_files.append(str(shard))
            processed += len(rows)
            checkpoint = {"next_batch": batch_index + 1, "processed_rows": int(checkpoint.get("processed_rows", 0)) + len(rows), "input_digest": state_id, "run_id": run_id, "input_fingerprint": input_fingerprint}
            checkpoint_file.write_text(json.dumps(checkpoint, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
        elapsed = round(time.perf_counter() - started, 4)
        shard_files = sorted(str(path) for path in shards.glob("part-*.parquet"))
        manifest = {
            "schema_version": PIPELINE_VERSION,
            "status": "PILOT_ONLY_NOT_FORMAL_NATIONAL_CLASSIFICATION",
            "run_id": run_id,
            "input_fingerprint": input_fingerprint,
            "state_id": state_id,
            "model_version": self.predictor.model_version,
            "taxonomy_version": self.taxonomy.version,
            "privacy_version": sorted({str(item.get("privacy_version")) for item in cache.values() if item.get("privacy_version")}),
            "device": self.config.device,
            "device_used": self.device_used,
            "batch_size": self.config.batch_size,
            "processed_rows": processed,
            "cache_hits": cache_hits,
            "degraded_batches": self.degraded_batches,
            "shards": shard_files,
            "cache_path": str(cache_file),
            "checkpoint_path": str(checkpoint_file),
            "elapsed_seconds": elapsed,
            "formal_national_classification_authorized": False,
        }
        (output / "batch_inference_manifest.json").write_text(json.dumps(manifest, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
        return manifest
