from __future__ import annotations

import json
from pathlib import Path
from typing import Sequence

import pandas as pd
import pytest

from national_agent.classification.annotation import compute_model_input_hash
from national_agent.classification.inference import BatchInferenceConfig, ClassificationBatchRunner, cache_key
from national_agent.classification.models import ClassificationResult
from national_agent.classification.taxonomy import Taxonomy

ROOT = Path(__file__).resolve().parents[1]
TAXONOMY = ROOT / "configs" / "taxonomy_v1_candidate.yaml"


class FakePredictor:
    model_version = "fake-weak-model-1.0.0"

    def __init__(self, taxonomy: Taxonomy):
        self.taxonomy = taxonomy
        self.calls = 0

    def predict(self, texts: Sequence[str]) -> list[ClassificationResult]:
        self.calls += 1
        results = []
        for text in texts:
            label = "c04_public_utilities" if "水" in text else "c05_transport"
            results.append(ClassificationResult(
                label_id=label,
                label_name=self.taxonomy.require_label(label).name,
                score=0.8123, score_type="predicted_probability", threshold=0.35,
                classification_status="weak_labeled", review_status="weak_labeled",
                model_version=self.model_version, taxonomy_version=self.taxonomy.version,
                backend="fake", reason="test",
            ))
        return results


class OomPredictor(FakePredictor):
    def predict(self, texts: Sequence[str]) -> list[ClassificationResult]:
        if len(texts) > 1:
            raise RuntimeError("CUDA out of memory (simulated)")
        return super().predict(texts)


def _rows(count: int, privacy: str = "phase2-privacy-v0.2.2-candidate") -> list[dict]:
    return [
        {
            "message_id": f"m{index:04d}",
            "content_hash": f"hash-{index}",
            "title_masked": "停水投诉" if index % 2 == 0 else "道路问题",
            "content_masked": f"居民反映供水水压不足第{index}次" if index % 2 == 0 else f"公交道路拥堵第{index}次",
            "privacy_version": privacy,
            "classification_input_hash": f"input-{index}",
        }
        for index in range(count)
    ]


def _batches(rows: list[dict], size: int) -> list[list[dict]]:
    return [rows[start:start + size] for start in range(0, len(rows), size)]


def _cache_lines(path: Path) -> list[dict]:
    return [json.loads(line) for line in path.read_text(encoding="utf-8").splitlines() if line.strip()]


def test_runner_writes_shards_cache_and_is_idempotent(tmp_path: Path) -> None:
    taxonomy = Taxonomy.load(TAXONOMY)
    predictor = FakePredictor(taxonomy)
    runner = ClassificationBatchRunner(predictor, taxonomy, BatchInferenceConfig(batch_size=2))
    rows = _rows(5)
    manifest = runner.run(_batches(rows, 2), tmp_path, run_id="run-a")
    assert manifest["processed_rows"] == 5
    assert manifest["cache_hits"] == 0
    assert manifest["status"] == "PILOT_ONLY_NOT_FORMAL_NATIONAL_CLASSIFICATION"
    assert manifest["formal_national_classification_authorized"] is False
    frame = pd.concat([pd.read_parquet(path) for path in sorted((tmp_path / "shards").glob("part-*.parquet"))])
    assert len(frame) == 5
    assert set(frame["classification_status"]) == {"weak_labeled"}
    assert frame["is_gold"].eq(False).all()
    for _, row in frame.iterrows():
        source = next(item for item in rows if item["message_id"] == row["message_id"])
        expected = compute_model_input_hash(source["title_masked"], source["content_masked"], source["privacy_version"])
        assert row["model_input_hash"] == expected
        assert row["cache_hit"] == False  # noqa: E712
    cache_file = tmp_path / "classification_cache.jsonl"
    assert len(_cache_lines(cache_file)) == 5

    again = runner.run(_batches(rows, 2), tmp_path, run_id="run-a")
    assert again["processed_rows"] == 5
    assert len(_cache_lines(cache_file)) == 5
    assert len(list((tmp_path / "shards").glob("part-*.parquet"))) == 3
    assert predictor.calls == 3 + 0


def test_privacy_version_change_invalidates_cache(tmp_path: Path) -> None:
    taxonomy = Taxonomy.load(TAXONOMY)
    runner = ClassificationBatchRunner(FakePredictor(taxonomy), taxonomy, BatchInferenceConfig(batch_size=4))
    rows = _rows(4)
    runner.run(_batches(rows, 4), tmp_path, run_id="run-b")
    old_keys = {item["cache_key"] for item in _cache_lines(tmp_path / "classification_cache.jsonl")}
    changed = _rows(4, privacy="phase2-privacy-v9.9.9")
    runner.run(_batches(changed, 4), tmp_path, run_id="run-b2")
    items = _cache_lines(tmp_path / "classification_cache.jsonl")
    assert len(items) == 8
    assert old_keys < {item["cache_key"] for item in items}
    expected = cache_key(
        model_input_hash=compute_model_input_hash(changed[0]["title_masked"], changed[0]["content_masked"], changed[0]["privacy_version"]),
        model_version="fake-weak-model-1.0.0",
        taxonomy_version=taxonomy.version,
        privacy_version="phase2-privacy-v9.9.9",
        preprocessing_version="title-content-v1",
        inference_config_version="tfidf-rule-pilot-1.0.0",
        max_text_chars=4000,
    )
    assert expected in {item["cache_key"] for item in items}


def test_resume_skips_completed_batches(tmp_path: Path) -> None:
    taxonomy = Taxonomy.load(TAXONOMY)
    predictor = FakePredictor(taxonomy)
    runner = ClassificationBatchRunner(predictor, taxonomy, BatchInferenceConfig(batch_size=2))
    rows = _rows(4)
    first = runner.run(_batches(rows, 2)[:1], tmp_path, run_id="run-c")
    assert first["processed_rows"] == 2
    second = runner.run(_batches(rows, 2), tmp_path, run_id="run-c")
    assert second["processed_rows"] == 4
    assert len(list((tmp_path / "shards").glob("part-*.parquet"))) == 2
    assert predictor.calls == 2


def test_oom_degrades_to_single_row_batches(tmp_path: Path) -> None:
    taxonomy = Taxonomy.load(TAXONOMY)
    runner = ClassificationBatchRunner(OomPredictor(taxonomy), taxonomy, BatchInferenceConfig(batch_size=4))
    manifest = runner.run(_batches(_rows(4), 4), tmp_path, run_id="run-d")
    assert manifest["processed_rows"] == 4
    assert manifest["degraded_batches"] == 3
    frame = pd.read_parquet(tmp_path / "shards" / "part-000000.parquet")
    assert len(frame) == 4


def test_input_fingerprint_change_discards_stale_shards(tmp_path: Path) -> None:
    taxonomy = Taxonomy.load(TAXONOMY)
    runner = ClassificationBatchRunner(FakePredictor(taxonomy), taxonomy, BatchInferenceConfig(batch_size=2))
    runner.run(_batches(_rows(4), 2), tmp_path, run_id="run-e", input_fingerprint="input-a")
    assert len(list((tmp_path / "shards").glob("part-*.parquet"))) == 2
    replacement = _rows(2)
    replacement[0]["message_id"] = "replacement-0"
    replacement[1]["message_id"] = "replacement-1"
    manifest = runner.run(
        _batches(replacement, 2), tmp_path, run_id="run-e", input_fingerprint="input-b",
    )
    assert manifest["processed_rows"] == 2
    shards = sorted((tmp_path / "shards").glob("part-*.parquet"))
    assert len(shards) == 1
    frame = pd.read_parquet(shards[0])
    assert set(frame["message_id"]) == {"replacement-0", "replacement-1"}


class ShortPredictor(FakePredictor):
    def predict(self, texts: Sequence[str]) -> list[ClassificationResult]:
        return super().predict(texts)[:-1]


def test_predictor_output_mismatch_is_not_silently_accepted(tmp_path: Path) -> None:
    taxonomy = Taxonomy.load(TAXONOMY)
    runner = ClassificationBatchRunner(ShortPredictor(taxonomy), taxonomy, BatchInferenceConfig(batch_size=2))
    with pytest.raises(ValueError, match="predictor returned"):
        runner.run(_batches(_rows(2), 2), tmp_path, run_id="run-f")


def test_cache_key_includes_text_truncation_and_schema() -> None:
    values = dict(
        model_input_hash="hash", model_version="m1", taxonomy_version="t1",
        privacy_version="p1", preprocessing_version="prep", inference_config_version="cfg",
    )
    assert cache_key(**values, max_text_chars=4000) != cache_key(**values, max_text_chars=2000)
