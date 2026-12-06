"""Phase 3 weak-supervision classification experiments.

All metrics here are internal weak-label agreement diagnostics. They are not
human-accuracy claims and must never be presented as approved model quality.
The golden-candidate split is intentionally not read by this module.
"""
from __future__ import annotations

import hashlib
import json
import math
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Mapping, Sequence

import numpy as np
import pandas as pd

from .ml import TfidfClassifier
from .rules import RuleClassifier
from .taxonomy import Taxonomy

UNCLASSIFIED = "__unclassified__"
LOW_FREQUENCY_SUPPORT = 10


@dataclass(frozen=True)
class ExperimentConfig:
    seed: int = 20261203
    random_state: int = 42
    max_text_chars: int = 4000

    def validate(self) -> None:
        if self.max_text_chars <= 0:
            raise ValueError("max_text_chars must be positive")


def _text(row: Mapping[str, Any], limit: int) -> str:
    title = str(row.get("title_masked") or "")
    content = str(row.get("content_masked") or "")
    return f"{title}\n{content}".strip()[:limit]


def _labels(taxonomy: Taxonomy) -> list[str]:
    return list(taxonomy.label_ids) + [UNCLASSIFIED]


def evaluate_weak_predictions(
    truth: Sequence[str],
    predicted: Sequence[str | None],
    taxonomy: Taxonomy,
    *,
    model_id: str,
) -> dict[str, Any]:
    if len(truth) != len(predicted):
        raise ValueError("truth/prediction length mismatch")
    labels = _labels(taxonomy)
    index = {label: position for position, label in enumerate(labels)}
    matrix = np.zeros((len(labels), len(labels)), dtype=np.int64)
    for actual, guess in zip(truth, predicted):
        actual_label = actual if actual in index else UNCLASSIFIED
        guess_label = guess if guess in index else UNCLASSIFIED
        matrix[index[actual_label], index[guess_label]] += 1
    support = matrix.sum(axis=1)
    predicted_count = matrix.sum(axis=0)
    per_label: dict[str, Any] = {}
    for label in labels:
        position = index[label]
        tp = int(matrix[position, position])
        precision = tp / int(predicted_count[position]) if predicted_count[position] else 0.0
        recall = tp / int(support[position]) if support[position] else 0.0
        f1 = 2 * precision * recall / (precision + recall) if precision + recall else 0.0
        per_label[label] = {
            "precision": round(precision, 6), "recall": round(recall, 6),
            "f1": round(f1, 6), "support": int(support[position]),
            "predicted": int(predicted_count[position]),
        }
    active = [label for label in labels if support[index[label]] > 0]
    macro_f1 = float(np.mean([per_label[label]["f1"] for label in active])) if active else 0.0
    low_frequency = [
        label for label in taxonomy.label_ids
        if 0 < int(support[index[label]]) < LOW_FREQUENCY_SUPPORT
    ]
    low_frequency_macro = (
        float(np.mean([per_label[label]["f1"] for label in low_frequency])) if low_frequency else None
    )
    tp = int(np.trace(matrix))
    fp = int(matrix.sum(axis=0).sum() - tp)
    fn = int(matrix.sum(axis=1).sum() - tp)
    micro_precision = tp / (tp + fp) if tp + fp else 0.0
    micro_recall = tp / (tp + fn) if tp + fn else 0.0
    micro_f1 = 2 * micro_precision * micro_recall / (micro_precision + micro_recall) if micro_precision + micro_recall else 0.0
    total = int(matrix.sum())
    abstained = sum(1 for value in predicted if value not in index or value == UNCLASSIFIED)
    return {
        "model_id": model_id,
        "n": total,
        "coverage": round((total - abstained) / total, 6) if total else 0.0,
        "abstention_rate": round(abstained / total, 6) if total else 0.0,
        "accuracy": round(tp / total, 6) if total else 0.0,
        "macro_f1": round(macro_f1, 6),
        "low_frequency_support_threshold": LOW_FREQUENCY_SUPPORT,
        "low_frequency_label_count": len(low_frequency),
        "low_frequency_macro_f1": round(low_frequency_macro, 6) if low_frequency_macro is not None else None,
        "micro_precision": round(micro_precision, 6),
        "micro_recall": round(micro_recall, 6),
        "micro_f1": round(micro_f1, 6),
        "per_label": per_label,
        "labels": labels,
        "confusion_matrix": matrix.tolist(),
        "evaluation_status": "weak_label_proxy_not_human_accuracy",
        "human_accuracy_claimed": False,
    }


def _rule_predictions(taxonomy: Taxonomy, rows: Sequence[Mapping[str, Any]], rule: str, limit: int) -> list[str | None]:
    classifier = RuleClassifier(taxonomy, rule)
    return [classifier.classify(str(row.get("title_masked") or ""), str(row.get("content_masked") or "")).label_id for row in rows]


def _tfidf_predictions(taxonomy: Taxonomy, train_rows: Sequence[Mapping[str, Any]], eval_rows: Sequence[Mapping[str, Any]], kind: str, config: ExperimentConfig) -> tuple[TfidfClassifier, list[str | None]]:
    train_texts = [_text(row, config.max_text_chars) for row in train_rows]
    train_labels = [str(row.get("weak_label_id") or UNCLASSIFIED) for row in train_rows]
    keep = [index for index, label in enumerate(train_labels) if label in taxonomy.label_ids]
    if len(keep) < 4:
        raise ValueError("not enough weak-labeled development rows")
    classifier = TfidfClassifier(taxonomy, kind=kind, backend="sklearn", random_state=config.random_state)
    classifier.fit([train_texts[index] for index in keep], [train_labels[index] for index in keep])
    predictions = classifier.predict([_text(row, config.max_text_chars) for row in eval_rows])
    return classifier, [item.label_id for item in predictions]


def _expected_calibration_error(confidences: Sequence[float], correct: Sequence[bool], bins: int = 10) -> dict[str, Any]:
    values = np.asarray(confidences, dtype=np.float64)
    hits = np.asarray(correct, dtype=np.float64)
    if len(values) == 0:
        return {"ece": None, "bins": []}
    edges = np.linspace(0.0, 1.0, bins + 1)
    details = []
    ece = 0.0
    for lower, upper in zip(edges[:-1], edges[1:]):
        mask = (values >= lower) & (values < upper if upper < 1.0 else values <= upper)
        if not mask.any():
            continue
        average_confidence = float(values[mask].mean())
        accuracy = float(hits[mask].mean())
        weight = float(mask.mean())
        ece += weight * abs(accuracy - average_confidence)
        details.append({
            "lower": round(float(lower), 2), "upper": round(float(upper), 2),
            "count": int(mask.sum()), "average_confidence": round(average_confidence, 6),
            "accuracy_against_weak_label": round(accuracy, 6),
        })
    return {"ece": round(ece, 6), "bins": details, "status": "weak_label_proxy_uncalibrated"}


def _optional_encoder_status() -> dict[str, Any]:
    status: dict[str, Any] = {"run": False, "reason": "no local encoder weights registered", "downloads": False}
    try:
        import torch
    except Exception as exc:
        status["torch_error"] = f"{type(exc).__name__}: {exc}"
        return status
    cuda_available = False
    cuda_device = None
    try:
        cuda_available = bool(torch.cuda.is_available() and torch.cuda.device_count() > 0)
        if cuda_available:
            cuda_device = torch.cuda.get_device_name(0)
    except Exception as exc:  # tolerate device visibility changes after import
        status["cuda_error"] = f"{type(exc).__name__}: {exc}"
    status.update({
        "torch_version": torch.__version__,
        "cuda_available": cuda_available,
        "cuda_device": cuda_device,
    })
    if not cuda_available:
        status["reason"] = "CUDA unavailable or no visible device in approved interpreter"
        return status
    cache = Path.home() / ".cache" / "huggingface" / "hub"
    local_models = []
    if cache.is_dir():
        local_models = sorted(path.name for path in cache.glob("models--*") if path.is_dir())
    status["local_model_directories"] = local_models[:20]
    if not local_models:
        status["reason"] = "no local HuggingFace model cache; weights are not downloaded by policy"
    return status


def run_weak_supervision_experiment(
    dev: pd.DataFrame,
    validation: pd.DataFrame,
    taxonomy: Taxonomy,
    output_dir: str | Path,
    config: ExperimentConfig | None = None,
    annotation_manifest: Mapping[str, Any] | None = None,
) -> dict[str, Any]:
    config = config or ExperimentConfig()
    config.validate()
    if dev.empty or validation.empty:
        raise ValueError("development and validation splits must be non-empty")
    dev_rows = dev.to_dict("records")
    validation_rows = validation.to_dict("records")
    truth = [str(row.get("weak_label_id") or UNCLASSIFIED) for row in validation_rows]
    models: list[dict[str, Any]] = []
    artifacts: dict[str, Any] = {}
    output = Path(output_dir)
    output.mkdir(parents=True, exist_ok=True)

    for rule in ("A", "B"):
        started = time.perf_counter()
        predictions = _rule_predictions(taxonomy, validation_rows, rule, config.max_text_chars)
        elapsed = time.perf_counter() - started
        metrics = evaluate_weak_predictions(truth, predictions, taxonomy, model_id=f"rule_{rule.lower()}")
        metrics["backend"] = f"rule_{rule.lower()}"
        metrics["model_version"] = RuleClassifier(taxonomy, rule).model_version
        metrics["predict_seconds"] = round(elapsed, 4)
        metrics["rows_per_second"] = round(len(validation_rows) / elapsed, 2) if elapsed else None
        metrics["calibration"] = {"ece": None, "status": "not_applicable_rule_score_not_probability"}
        models.append(metrics)

    for kind, name in (("logistic_regression", "tfidf_logreg"), ("linear_svc", "tfidf_linearsvc")):
        classifier, predictions = _tfidf_predictions(taxonomy, dev_rows, validation_rows, kind, config)
        texts = [_text(row, config.max_text_chars) for row in validation_rows]
        started = time.perf_counter()
        classifier.predict(texts)
        elapsed = time.perf_counter() - started
        metrics = evaluate_weak_predictions(truth, predictions, taxonomy, model_id=name)
        metrics["backend"] = f"tfidf_{kind}_sklearn"
        metrics["model_version"] = classifier.model_version
        metrics["metadata"] = classifier.metadata
        metrics["predict_seconds"] = round(elapsed, 4)
        metrics["rows_per_second"] = round(len(validation_rows) / elapsed, 2) if elapsed else None
        if kind == "logistic_regression":
            values, classes = classifier.predict_proba_or_decision(texts)
            confidences = values.max(axis=1)
            guessed = [str(classes[int(index)]) for index in values.argmax(axis=1)]
            correct = [guess == actual for guess, actual in zip(guessed, truth)]
            metrics["calibration"] = _expected_calibration_error(confidences, correct)
        else:
            metrics["calibration"] = {"ece": None, "status": "not_applicable_margin_not_probability"}
        models.append(metrics)
        model_path = output / f"{name}.pkl"
        classifier.save(model_path)
        digest = hashlib.sha256(model_path.read_bytes()).hexdigest()
        artifacts[name] = {"path": str(model_path), "sha256": digest, "bytes": model_path.stat().st_size}

    comparison = pd.DataFrame([
        {
            "model_id": item["model_id"], "backend": item["backend"], "model_version": item["model_version"],
            "n": item["n"], "coverage": item["coverage"], "abstention_rate": item["abstention_rate"],
            "accuracy": item["accuracy"], "macro_f1": item["macro_f1"],
            "evaluation_status": "weak_label_proxy_not_human_accuracy",
            "human_accuracy_claimed": False,
            "low_frequency_label_count": item["low_frequency_label_count"],
            "low_frequency_macro_f1": item["low_frequency_macro_f1"],
            "predict_seconds": item["predict_seconds"], "rows_per_second": item["rows_per_second"],
            "calibration_ece": item["calibration"].get("ece"),
            "micro_precision": item["micro_precision"], "micro_recall": item["micro_recall"], "micro_f1": item["micro_f1"],
        }
        for item in models
    ])
    comparison.to_csv(output / "model_comparison.csv", index=False, encoding="utf-8-sig")
    for item in models:
        pd.DataFrame(
            item["confusion_matrix"], index=item["labels"], columns=item["labels"],
        ).to_csv(output / f"confusion_matrix_{item['model_id']}.csv", encoding="utf-8-sig")

    payload = {
        "schema_version": "phase3-classification-experiment-1.0.0",
        "status": "EXPERIMENTAL",
        "evaluation_status": "weak_label_proxy_not_human_accuracy",
        "human_accuracy_claimed": False,
        "golden_candidate_used": False,
        "golden_candidate_policy": "not read; reserved for human adjudication",
        "training_label_source": "rule_b_weak_labels_from_annotation_dev",
        "evaluation_label_source": "rule_b_weak_labels_from_annotation_validation",
        "taxonomy_version": taxonomy.version,
        "taxonomy_status": taxonomy.status,
        "taxonomy_approval_status": taxonomy.approval_status,
        "seed": config.seed,
        "random_state": config.random_state,
        "max_text_chars": config.max_text_chars,
        "development_rows": len(dev),
        "validation_rows": len(validation),
        "annotation_status": "PENDING_MANUAL_ANNOTATION",
        "annotation_manifest": {
            "status": (annotation_manifest or {}).get("status"),
            "manual_annotation_count": (annotation_manifest or {}).get("manual_annotation_count", 0),
            "counts": (annotation_manifest or {}).get("counts"),
        },
        "holdout_evaluation": {
            "status": "NOT_EVALUABLE_PENDING_HUMAN_GOLD",
            "cities": (annotation_manifest or {}).get("holdouts", {}).get("cities"),
            "quarter": (annotation_manifest or {}).get("holdouts", {}).get("quarter"),
            "reason": "留出城市/季度位于未标注黄金候选，未读取、未调参。",
        },
        "optional_models": _optional_encoder_status(),
        "compute_recommendation": {
            "phase3_selected": "CPU-only scikit-learn TF-IDF for reproducible pilot experiments.",
            "gpu_note": "RTX 4060 8GB can support a local encoder only after weights are approved and available offline; this run downloads nothing.",
            "not_run": ["local_encoder_embedding", "small_llm"],
        },
        "models": models,
        "artifacts": artifacts,
        "limitations": [
            "Development and validation labels are deterministic rule weak labels, not human annotations.",
            "Metrics measure agreement with the rule-derived labels, not real classification accuracy.",
            "Golden-candidate and cross-city/time rows are not evaluated or used for tuning.",
            "Taxonomy and label definitions remain candidate/pending approval.",
        ],
    }
    (output / "classification_metrics.json").write_text(json.dumps(payload, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    (output / "experiment_manifest.json").write_text(json.dumps({
        "schema_version": payload["schema_version"],
        "status": payload["status"],
        "evaluation_status": payload["evaluation_status"],
        "golden_candidate_used": False,
        "models": [item["model_id"] for item in models],
        "artifacts": artifacts,
    }, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    _write_report(output / "CLASSIFICATION_EXPERIMENT_REPORT.md", payload, comparison)
    return payload


def _write_report(path: Path, payload: Mapping[str, Any], comparison: pd.DataFrame) -> None:
    lines = [
        "# Phase 3 分类模型弱监督实验报告（候选）",
        "",
        f"状态：`{payload['status']}`；评估状态：`{payload['evaluation_status']}`。",
        "",
        "> 本报告的所有指标均为规则弱标签一致性诊断，不是人工准确率，也不构成正式全国分类质量结论。"
        "黄金测试候选未被读取、未被调参。",
        "",
        "## 数据与口径",
        "",
        f"- 开发集：{payload['development_rows']} 行（规则弱标签训练）。",
        f"- 验证集：{payload['validation_rows']} 行（规则弱标签评估）。",
        f"- 标签体系：`{payload['taxonomy_version']}`，状态 `{payload['taxonomy_status']}` / `{payload['taxonomy_approval_status']}`。",
        "- 输入：`title_masked + content_masked`；回复、城市、时间、平台不作为模型输入。",
        f"- 标注状态：`{payload['annotation_status']}`；人工标注数：{payload['annotation_manifest'].get('manual_annotation_count', 0)}。",
        f"- 黄金候选：未读取；留出评估状态 `{payload['holdout_evaluation']['status']}`。",
        "",
        "## 模型对比",
        "",
        "| 模型 | 覆盖率 | 拒识率 | Accuracy | Macro-F1 | Micro-F1 | 低频Macro-F1 | 行/秒 | ECE |",
        "| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |",
    ]
    for row in comparison.to_dict("records"):
        low = row["low_frequency_macro_f1"]
        ece = row["calibration_ece"]
        low_text = "N/A" if low is None or (isinstance(low, float) and math.isnan(low)) else f"{low:.4f}"
        ece_text = "N/A" if ece is None or (isinstance(ece, float) and math.isnan(ece)) else f"{ece:.4f}"
        lines.append(
            f"| {row['model_id']} | {row['coverage']:.4f} | {row['abstention_rate']:.4f} | "
            f"{row['accuracy']:.4f} | {row['macro_f1']:.4f} | {row['micro_f1']:.4f} | "
            f"{low_text} | {row['rows_per_second']} | {ece_text} |"
        )
    lines += ["", "## 分模型配置与版本", ""]
    for model in payload["models"]:
        metadata = model.get("metadata", {})
        lines.append(
            f"- `{model['model_id']}`：backend `{model['backend']}`，版本 `{model['model_version']}`，"
            f"特征 {metadata.get('features', '规则')}，随机种子 {metadata.get('random_state', 'N/A')}。"
        )
    lines += ["", "## 逐类指标", ""]
    for model in payload["models"]:
        lines += [f"### {model['model_id']}", "", "| 标签 | Precision | Recall | F1 | Support | Predicted |", "| --- | ---: | ---: | ---: | ---: | ---: |"]
        rows = sorted(model["per_label"].items(), key=lambda item: (-item[1]["support"], item[0]))
        for label, values in rows:
            if values["support"] == 0 and values["predicted"] == 0:
                continue
            lines.append(
                f"| {label} | {values['precision']:.4f} | {values['recall']:.4f} | "
                f"{values['f1']:.4f} | {values['support']} | {values['predicted']} |"
            )
        lines.append("")
    lines += ["## 置信度校准（弱标签代理）", ""]
    for model in payload["models"]:
        calibration = model["calibration"]
        lines.append(f"- `{model['model_id']}`：{calibration.get('status')}；ECE = {calibration.get('ece')}。")
    lines += [
        "",
        "## 城市/时间留出与低频类别",
        "",
        f"- 城市留出：{payload['holdout_evaluation']['cities']}；季度：{payload['holdout_evaluation']['quarter']}。",
        f"- 状态：`{payload['holdout_evaluation']['status']}`；原因：{payload['holdout_evaluation']['reason']}",
        f"- 低频定义为验证支持数 1–{LOW_FREQUENCY_SUPPORT}；低频 Macro-F1 见模型对比表，仅在支持数非零时计算。",
        "",
        "## 可选本地模型（D–F）",
        "",
        f"- 运行状态：{json.dumps(payload['optional_models'], ensure_ascii=False)}",
        "- 未下载任何权重；未调用外部 API；未向外部发送居民文本。",
        "",
        "## 计算建议",
        "",
        f"- {payload['compute_recommendation']['phase3_selected']}",
        f"- {payload['compute_recommendation']['gpu_note']}",
        f"- 未运行：{', '.join(payload['compute_recommendation']['not_run'])}。",
        "",
        "## 结论与限制",
        "",
        "- A–C 三类本地模型均实际训练/预测；由于训练和验证标签都来自同一规则族，指标不能解释为独立真实准确率。",
        "- Rule B 在验证集上接近满分是标签同源导致的循环一致性，不是模型泛化能力。",
        "- 城市留出、时间留出与真实置信度校准必须在人工黄金集冻结后重新评估。",
        "- 所有标签体系与业务口径仍为 candidate/pending_approval。",
        "",
        "## 复现",
        "",
        "```powershell",
        "$env:PYTHONNOUSERSITE = \"1\"",
        "$PY = \"<approved-python>\"",
        "& $PY -s -X utf8 scripts/classification_experiment.py --release <annotation_release> --output <experiment_dir>",
        "```",
        "",
    ]
    path.write_text("\n".join(lines), encoding="utf-8")
