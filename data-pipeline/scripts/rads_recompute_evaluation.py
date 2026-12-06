#!/usr/bin/env python3
"""Recompute the Phase 4.2 evaluation口径 from the frozen predictions.

Uses only existing predictions and reference labels. No model is trained or
re-run. Probability and hard-example groups are reported separately so the
hard-example oversampling cannot distort an overall estimate.
"""
from __future__ import annotations

import argparse
import json
import os
import sys
import time
from pathlib import Path

SCRIPT = Path(__file__).resolve()
PROJECT_ROOT = SCRIPT.parents[1]
sys.path.insert(0, str(PROJECT_ROOT / "src"))

import polars as pl  # noqa: E402
import yaml  # noqa: E402
from sklearn.metrics import accuracy_score, f1_score  # noqa: E402


def metrics(y_true: list[str], y_pred: list[str], labels: list[str] | None = None) -> dict:
    return {
        "n": len(y_true),
        "accuracy": round(float(accuracy_score(y_true, y_pred)), 4),
        "macro_f1": round(
            float(f1_score(y_true, y_pred, average="macro", labels=labels, zero_division=0)), 4
        ),
        "micro_f1": round(float(f1_score(y_true, y_pred, average="micro", zero_division=0)), 4),
        "macro_denominator": len(labels) if labels else len(set(y_true) | set(y_pred)),
    }


def support_filtered_macro(
    y_true: list[str], y_pred: list[str], min_support: int
) -> dict:
    counts: dict[str, int] = {}
    for y in y_true:
        counts[y] = counts.get(y, 0) + 1
    keep = sorted(k for k, v in counts.items() if v >= min_support)
    return {
        "min_support": min_support,
        "supported_classes": len(keep),
        "macro_f1": round(
            float(f1_score(y_true, y_pred, average="macro", labels=keep, zero_division=0)), 4
        ),
    }


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--data-root", required=True)
    parser.add_argument("--out", required=True)
    args = parser.parse_args(argv)

    root = Path(args.data_root).resolve()
    freeze = root / "02_ACTIVE" / "phase42_model_freeze"
    work = freeze / "test_v3" / "workbench"

    taxonomy = yaml.safe_load(
        (root / "02_ACTIVE" / "phase41_semantic_quality" / "taxonomy_v1_1" / "taxonomy_v1.1.yaml")
        .read_text(encoding="utf-8")
    )
    all_l2 = sorted(s["l2_id"] for label in taxonomy["labels"] for s in label["secondary"])
    all_l1 = sorted(str(label["label_id"]).split("_", 1)[0] for label in taxonomy["labels"])

    predictions = [
        json.loads(line)
        for line in (work / "teacher_predictions.jsonl").read_text(encoding="utf-8").splitlines()
        if line.strip()
    ]
    sample_map = pl.read_parquet(work / "private" / "sample_map.parquet")
    map_rows = {r["sample_id"]: r for r in sample_map.to_dicts()}

    exclusion: dict[str, int] = {}
    evaluable_ids: set[str] = set()
    group_of: dict[str, str] = {}
    for row in predictions:
        sid = row["sample_id"]
        status = row.get("annotation_status")
        quality = row.get("data_quality_status")
        if status != "completed":
            exclusion[f"annotation_status={status}"] = exclusion.get(f"annotation_status={status}", 0) + 1
            continue
        if quality != "ok":
            exclusion[f"data_quality_status={quality}"] = (
                exclusion.get(f"data_quality_status={quality}", 0) + 1
            )
            continue
        evaluable_ids.add(sid)
        group_of[sid] = map_rows.get(sid, {}).get("sample_type", "unknown")

    v3 = pl.read_parquet(freeze / "experiments" / "test_pred_Dplus_base.parquet").to_dicts()
    v2 = pl.read_parquet(freeze / "test_v3" / "V2_TEST_PREDICTIONS.parquet").to_dicts()

    v3_ids = {r["sample_id"] for r in v3}
    v2_ids = {r["sample_id"] for r in v2}
    label_agreement = all(
        next(r for r in v2 if r["sample_id"] == row["sample_id"])["true_l1"] == row["true_l1"]
        and next(r for r in v2 if r["sample_id"] == row["sample_id"])["true_l2"] == row["true_l2"]
        for row in v3
    )

    def evaluate(rows: list[dict]) -> dict:
        y1 = [r["true_l1"] for r in rows]
        p1 = [r["pred_l1"] for r in rows]
        y2 = [r["true_l2"] for r in rows]
        p2 = [r["pred_l2"] for r in rows]
        return {
            "l1": metrics(y1, p1, all_l1),
            "l1_support_ge3": support_filtered_macro(y1, p1, 3),
            "l2": metrics(y2, p2, all_l2),
            "l2_support_ge1": support_filtered_macro(y2, p2, 1),
            "l2_support_ge3": support_filtered_macro(y2, p2, 3),
            "l2_support_ge10": support_filtered_macro(y2, p2, 10),
        }

    groups = {
        "all": v3,
        "probability": [r for r in v3 if r["sample_type"] == "probability"],
        "hard": [r for r in v3 if r["sample_type"] == "hard"],
    }
    v3_metrics = {name: evaluate(rows) for name, rows in groups.items()}
    v2_metrics = {
        name: evaluate([r for r in v2 if r["sample_type"] == group])
        if name != "all"
        else evaluate(v2)
        for name, group in (("all", None), ("probability", "probability"), ("hard", "hard"))
    }

    payload = {
        "gate": "B3.1",
        "generated_at_utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
        "reference_source": "SAME_SOURCE_BLIND_REFERENCE",
        "manual_validation": "PENDING_MANUAL_VALIDATION",
        "selection_sha256": "5f45c6dbe62eac373a60470ca78e275ec2ed28d07a1310214baf8aaeed3a5d3b",
        "label_sha256": "3be12039ec038161bb663ade9c3f7ecaac68653273bdb4323b0535ab5a2cd4b9",
        "reference_rows": len(predictions),
        "evaluable_rows_from_reference": len(evaluable_ids),
        "prediction_rows_v3": len(v3),
        "prediction_rows_v2": len(v2),
        "sample_id_sets_equal": v3_ids == v2_ids,
        "evaluable_set_matches_predictions": v3_ids == evaluable_ids,
        "reference_labels_agree_between_v2_and_v3_files": label_agreement,
        "exclusion_reasons": exclusion,
        "group_sizes": {name: len(rows) for name, rows in groups.items()},
        "v3_selected_dplus_base": v3_metrics,
        "v2_frozen_model_d": v2_metrics,
        "taxonomy": {"l1_count": len(all_l1), "l2_count": len(all_l2)},
        "independent_blind_review": {
            "status": "NOT_RUN",
            "reason": (
                "本环境没有可用的独立高能力模型执行隐藏既有预测的盲评；"
                "按任务书如实记录，不伪造人工审核，也不阻塞产品开发。"
            ),
        },
        "post_selection_caveat": (
            "该评价集已参与模型选择守护，不能再描述为完全未参与模型选择的最终盲测。"
        ),
    }

    out = Path(args.out)
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(json.dumps(payload, ensure_ascii=False, indent=2), encoding="utf-8")
    print(json.dumps({k: payload[k] for k in ("reference_rows", "evaluable_rows_from_reference", "prediction_rows_v3", "sample_id_sets_equal", "evaluable_set_matches_predictions", "reference_labels_agree_between_v2_and_v3_files", "exclusion_reasons", "group_sizes")}, ensure_ascii=False, indent=2))
    print("v3 all:", json.dumps(payload["v3_selected_dplus_base"]["all"], ensure_ascii=False))
    print("v2 all:", json.dumps(payload["v2_frozen_model_d"]["all"], ensure_ascii=False))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
