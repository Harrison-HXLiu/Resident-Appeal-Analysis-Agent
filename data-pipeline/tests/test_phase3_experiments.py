from __future__ import annotations

from pathlib import Path

import pandas as pd

from national_agent.classification.experiments import (
    ExperimentConfig,
    evaluate_weak_predictions,
    run_weak_supervision_experiment,
)
from national_agent.classification.taxonomy import Taxonomy

ROOT = Path(__file__).resolve().parents[1]
TAXONOMY = ROOT / "configs" / "taxonomy_v1_candidate.yaml"


def _rows(labels: list[str], start: int) -> pd.DataFrame:
    texts = [
        "小区连续停水物业不处理请尽快维修供水设施",
        "道路破损严重路灯不亮居民夜间出行困难",
        "工地夜间施工噪音扰民扬尘污染严重",
        "医保报销手续繁琐窗口工作人员态度不好",
    ]
    return pd.DataFrame([
        {
            "message_id": f"m{start + index:04d}",
            "title_masked": "",
            "content_masked": texts[index % len(texts)],
            "weak_label_id": label,
            "dataset_split": "dev" if start == 0 else "validation",
        }
        for index, label in enumerate(labels)
    ])


def test_weak_metrics_are_explicitly_not_human_accuracy() -> None:
    taxonomy = Taxonomy.load(TAXONOMY)
    report = evaluate_weak_predictions(
        ["c01_housing", "c05_transport", "c05_transport"],
        ["c01_housing", "c01_housing", "c05_transport"],
        taxonomy,
        model_id="test",
    )
    assert report["evaluation_status"] == "weak_label_proxy_not_human_accuracy"
    assert report["human_accuracy_claimed"] is False
    assert report["n"] == 3
    assert report["accuracy"] == 0.666667
    assert report["coverage"] == 1.0
    assert len(report["confusion_matrix"]) == len(taxonomy.label_ids) + 1


def test_experiment_writes_reports_and_models(tmp_path: Path) -> None:
    taxonomy = Taxonomy.load(TAXONOMY)
    labels = ["c01_housing", "c05_transport", "c11_public_safety", "c10_environmental_pollution"] * 10
    dev = _rows(labels, 0)
    validation = _rows(labels[:20], 500)
    result = run_weak_supervision_experiment(
        dev, validation, taxonomy, tmp_path,
        ExperimentConfig(seed=1, random_state=1, max_text_chars=200),
    )
    assert result["status"] == "EXPERIMENTAL"
    assert result["golden_candidate_used"] is False
    assert {item["model_id"] for item in result["models"]} == {
        "rule_a", "rule_b", "tfidf_logreg", "tfidf_linearsvc",
    }
    assert (tmp_path / "model_comparison.csv").is_file()
    comparison = pd.read_csv(tmp_path / "model_comparison.csv")
    assert set(comparison["evaluation_status"]) == {"weak_label_proxy_not_human_accuracy"}
    assert comparison["human_accuracy_claimed"].eq(False).all()
    assert (tmp_path / "classification_metrics.json").is_file()
    assert (tmp_path / "CLASSIFICATION_EXPERIMENT_REPORT.md").is_file()
    assert (tmp_path / "tfidf_logreg.pkl").is_file()
    assert (tmp_path / "tfidf_linearsvc.pkl").is_file()
