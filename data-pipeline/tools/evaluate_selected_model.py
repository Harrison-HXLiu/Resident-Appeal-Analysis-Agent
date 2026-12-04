"""Gate 5.6: independent evaluation of the selected two-head checkpoint.

Reads model_training/best + annotation final parquet, evaluates on the
validation split and the held-out golden slice, and writes:

  model_evaluation/model_evaluation.json
  model_evaluation/confusion_matrices/l1_confusion.csv
  model_evaluation/confusion_matrices/l2_confusion.csv
  model_evaluation/selected_model_evaluation.md

All metrics are TEACHER_LABEL_AGREEMENT_NOT_HUMAN_ACCURACY.  ctype F1 is
NOT_AVAILABLE because no vetted ctype labels exist (ctype-candidate-1.0.0
is pending_approval and model input carries only raw platform categories).
"""

from __future__ import annotations

import os

import json
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

import numpy as np

ROOT = Path(os.environ.get("RADS_PROJECT_ROOT",
                    str(Path(__file__).resolve().parents[4])))
DELIV = ROOT / "_phase4_semantic_delivery"
OUT = DELIV / "model_evaluation"
CKPT = DELIV / "model_training" / "best"

sys.path.insert(0, str(DELIV / "tools"))

REJECTION_THRESHOLDS = (0.30, 0.50, 0.70)


def utcnow() -> str:
    return datetime.now(timezone.utc).isoformat()


def confusion_csv(y_true, y_pred, labels, path: Path) -> None:
    import csv
    index = {label: i for i, label in enumerate(labels)}
    matrix = np.zeros((len(labels), len(labels)), dtype=np.int64)
    for t, p in zip(y_true, y_pred):
        matrix[index[t], index[p]] += 1
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", newline="", encoding="utf-8-sig") as handle:
        writer = csv.writer(handle)
        writer.writerow(["true\\pred"] + labels)
        for label, row in zip(labels, matrix):
            writer.writerow([label] + row.tolist())


def per_class_report(y_true, y_pred, labels) -> dict:
    from sklearn.metrics import precision_recall_fscore_support
    precision, recall, f1, support = precision_recall_fscore_support(
        y_true, y_pred, labels=labels, zero_division=0)
    return {label: {"precision": round(float(p), 4), "recall": round(float(r), 4),
                    "f1": round(float(f), 4), "support": int(s)}
            for label, p, r, f, s in zip(labels, precision, recall, f1, support)}


def ece(y_true, y_pred, conf, bins: int = 10) -> float:
    total = len(y_true)
    value = 0.0
    edges = np.linspace(0.0, 1.0, bins + 1)
    conf = np.asarray(conf)
    correct = np.asarray([t == p for t, p in zip(y_true, y_pred)])
    for lo, hi in zip(edges[:-1], edges[1:]):
        mask = (conf > lo) & (conf <= hi) if lo > 0 else (conf >= lo) & (conf <= hi)
        if mask.sum():
            value += (mask.sum() / total) * abs(correct[mask].mean() - conf[mask].mean())
    return round(float(value), 4)


def main() -> int:
    import torch
    from national_model import load_checkpoint
    from train_l1_classifier import load_frame, split_frames, slice_masks

    OUT.mkdir(parents=True, exist_ok=True)
    model, tokenizer, config = load_checkpoint(CKPT)
    l1_labels, l2_labels = config["l1_labels"], config["l2_labels"]
    l1_set = set(l1_labels)

    df = load_frame()
    df = df.filter(df["l1_id"].is_not_null() & df["l2_name"].is_not_null() & df["l2_name"].ne(""))
    _, val, golden = split_frames(df)

    def predict(frame):
        texts = frame["text"].to_list()
        p1, p2, c1, c2 = [], [], [], []
        with torch.inference_mode():
            for start in range(0, len(texts), 64):
                enc = tokenizer(texts[start:start + 64], padding=True, truncation=True,
                                max_length=config["max_len"], return_tensors="pt").to("cuda")
                with torch.autocast("cuda", dtype=torch.float16):
                    logits1, logits2 = model(**enc)
                probs1 = logits1.float().softmax(dim=-1)
                conf1, idx1 = probs1.max(dim=-1)
                probs2 = logits2.float().softmax(dim=-1)
                conf2, idx2 = probs2.max(dim=-1)
                p1.extend(l1_labels[i] for i in idx1.cpu().tolist())
                p2.extend(l2_labels[i] for i in idx2.cpu().tolist())
                c1.extend(conf1.cpu().tolist())
                c2.extend(conf2.cpu().tolist())
        return p1, p2, c1, c2

    def evaluate(frame, tag: str) -> dict:
        t1 = frame["l1_id"].to_list()
        t2 = [f"{a}::{b}" for a, b in zip(t1, frame["l2_name"].to_list())]
        p1, p2, c1, c2 = predict(frame)
        from sklearn.metrics import accuracy_score, f1_score
        pair_legal = np.mean([p.split("::")[0] == a for p, a in zip(p2, p1)])
        hierarchy_conflicts = sum(1 for a, b in zip(p1, p2) if b.split("::")[0] != a)
        accepted = {}
        for threshold in REJECTION_THRESHOLDS:
            keep = [i for i, c in enumerate(c1) if c >= threshold]
            accepted[f"threshold_{threshold:.2f}"] = {
                "coverage": round(len(keep) / max(len(c1), 1), 4),
                "rejection_rate": round(1 - len(keep) / max(len(c1), 1), 4),
                "l1_accuracy_on_accepted": round(float(np.mean(
                    [t1[i] == p1[i] for i in keep])), 4) if keep else None,
            }
        result = {
            "tag": tag, "n": frame.height,
            "l1_accuracy": round(float(accuracy_score(t1, p1)), 4),
            "l1_macro_f1": round(float(f1_score(t1, p1, average="macro", zero_division=0)), 4),
            "l1_micro_f1": round(float(f1_score(t1, p1, average="micro", zero_division=0)), 4),
            "l2_macro_f1": round(float(f1_score(t2, p2, average="macro", zero_division=0)), 4),
            "l2_accuracy": round(float(accuracy_score(t2, p2)), 4),
            "l2_of_predicted_l1_share": round(float(pair_legal), 4),
            "free_head_l1_l2_conflict_rate": round(hierarchy_conflicts / max(len(p1), 1), 4),
            "l1_ece_10bin": ece(t1, p1, c1),
            "rejection_sweep": accepted,
            "l1_per_class": per_class_report(t1, p1, l1_labels),
            "l2_per_class_low_support": {
                label: row for label, row in per_class_report(t2, p2, l2_labels).items()
                if 0 < row["support"] < 20},
        }
        confusion_csv(t1, p1, l1_labels, OUT / "confusion_matrices" / f"{tag}_l1_confusion.csv")
        confusion_csv(t2, p2, l2_labels, OUT / "confusion_matrices" / f"{tag}_l2_confusion.csv")
        masks = slice_masks(frame)
        for name, mask in masks.items():
            keep = mask.to_list()
            sub_t = [y for y, k in zip(t1, keep) if k]
            sub_p = [y for y, k in zip(p1, keep) if k]
            if sub_t:
                result[f"{name}_l1_macro_f1"] = round(float(
                    f1_score(sub_t, sub_p, average="macro", zero_division=0)), 4)
                result[f"{name}_n"] = len(sub_t)
        return result

    started = time.time()
    val_metrics = evaluate(val, "val")
    golden_metrics = evaluate(golden, "golden")

    first = golden.head(100)
    run_a = predict(first)
    run_b = predict(first)
    deterministic = run_a[0] == run_b[0] and run_a[1] == run_b[1]

    report = {
        "evaluation_version": "phase4-model-evaluation-1.0.0",
        "generated_at_utc": utcnow(),
        "checkpoint": str(CKPT),
        "model_version": json.loads((DELIV / "model_training" / "model_training_manifest.json")
                                    .read_text(encoding="utf-8"))["model_version"],
        "label_status": "TEACHER_LABEL_AGREEMENT_NOT_HUMAN_ACCURACY",
        "manual_validation": "PENDING_MANUAL_VALIDATION",
        "ctype_f1": "NOT_AVAILABLE: ctype-candidate-1.0.0 pending_approval; no vetted ctype labels",
        "deterministic_repeat_inference": bool(deterministic),
        "val": val_metrics,
        "golden": golden_metrics,
        "elapsed_seconds": round(time.time() - started, 1),
    }
    (OUT / "model_evaluation.json").write_text(json.dumps(report, ensure_ascii=False, indent=1),
                                               encoding="utf-8")

    md = f"""# 选中模型独立评估（Gate 5.6）

- 评估时间（UTC）：{report['generated_at_utc']}
- 检查点：`{CKPT}`
- 标签口径：`TEACHER_LABEL_AGREEMENT_NOT_HUMAN_ACCURACY`；人工验证状态 `PENDING_MANUAL_VALIDATION`。
- ctype F1：不可用（ctype-candidate-1.0.0 待批准，无人工核验的 ctype 标签）。
- 重复推理确定性：{'是' if deterministic else '否'}。

## 验证集（n={val_metrics['n']}）

| 指标 | 数值 |
| --- | --- |
| 一级 Accuracy | {val_metrics['l1_accuracy']} |
| 一级 Macro-F1 | {val_metrics['l1_macro_f1']} |
| 一级 Micro-F1 | {val_metrics['l1_micro_f1']} |
| 二级 Macro-F1 | {val_metrics['l2_macro_f1']} |
| 二级 Accuracy | {val_metrics['l2_accuracy']} |
| 一级 ECE(10bin) | {val_metrics['l1_ece_10bin']} |
| 自由头层级冲突率 | {val_metrics['free_head_l1_l2_conflict_rate']} |

## 保留集（golden，n={golden_metrics['n']}）

| 指标 | 数值 |
| --- | --- |
| 一级 Macro-F1 | {golden_metrics['l1_macro_f1']} |
| 二级 Macro-F1 | {golden_metrics['l2_macro_f1']} |
| 城市留出 一级 Macro-F1 | {golden_metrics.get('cross_city_l1_macro_f1', 'N/A')} |
| 时间留出 一级 Macro-F1 | {golden_metrics.get('cross_time_l1_macro_f1', 'N/A')} |

## 拒识阈值扫描（验证集）

| 阈值 | 覆盖率 | 拒识率 | 接受集一级准确率 |
| --- | --- | --- | --- |
""" + "\n".join(
        f"| {k.replace('threshold_', '')} | {v['coverage']} | {v['rejection_rate']} | "
        f"{v['l1_accuracy_on_accepted']} |" for k, v in val_metrics["rejection_sweep"].items()) + """

## 说明

- 生产推理按预测一级主题屏蔽二级候选（`l2_of_predicted_l1_share`）；
  自由头的层级冲突率仅用于诊断，两者均记录。
- 低支持二级议题（support<20）清单见 model_evaluation.json。
- 混淆矩阵：`confusion_matrices/`（CSV）。
- 本评估基于教师标签一致性，不代表人工真实准确率。
"""
    (OUT / "selected_model_evaluation.md").write_text(md, encoding="utf-8")
    print(json.dumps({"eval_done": True,
                      "val_l1_macro_f1": val_metrics["l1_macro_f1"],
                      "golden_l1_macro_f1": golden_metrics["l1_macro_f1"]}, ensure_ascii=False))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
