"""Gate 5 deliverable builder: research report, benchmark CSV, model card,
cost/capacity plan — all derived from real metrics files only.

Inputs (whatever exists at run time):
  model_research/metrics.json              (L1 research models)
  model_training/model_training_manifest.json
  model_evaluation/model_evaluation.json   (selected model, produced by evaluate_selected_model.py)
  benchmarks/classification_throughput.json (Gate 6.1, optional)

Outputs:
  model_research/PHASE4_MODEL_RESEARCH.md
  model_research/model_benchmark.csv
  model_research/selected_model_card.md
  model_research/MODEL_COST_AND_CAPACITY_PLAN.md
"""

from __future__ import annotations

import os

import csv
import json
from datetime import datetime, timezone
from pathlib import Path

ROOT = Path(os.environ.get("RADS_PROJECT_ROOT",
                    str(Path(__file__).resolve().parents[4])))
DELIV = ROOT / "_phase4_semantic_delivery"
RESEARCH = DELIV / "model_research"
TRAINING = DELIV / "model_training"
EVAL = DELIV / "model_evaluation"
BENCH = DELIV / "benchmarks" / "classification_throughput.json"

MODEL_ROWS = (
    ("tfidf_logreg", "TF-IDF char 2-4gram + LogisticRegression", "CPU"),
    ("bge_logreg", "BGE-base-zh CLS embedding + LogisticRegression", "GPU encode + CPU head"),
    ("macbert_ft", "chinese-macbert-base fine-tune", "GPU"),
    ("roberta_ft", "chinese-roberta-wwm-ext fine-tune", "GPU"),
)


def read_json(path: Path, default=None):
    if path.exists():
        return json.loads(path.read_text(encoding="utf-8"))
    return default


def fmt(value):
    return "" if value is None else value


def main() -> int:
    metrics = read_json(RESEARCH / "metrics.json", {})
    training = read_json(TRAINING / "model_training_manifest.json", {})
    evaluation = read_json(EVAL / "model_evaluation.json", {})
    bench = read_json(BENCH, {})

    rows = []
    for key, description, hardware in MODEL_ROWS:
        m = metrics.get(key)
        if not m:
            rows.append({"model": key, "description": description, "hardware": hardware,
                         "status": "PENDING", "val_macro_f1": "", "golden_macro_f1": "",
                         "val_accuracy": "", "golden_accuracy": "",
                         "cross_city_macro_f1": "", "cross_time_macro_f1": "",
                         "elapsed_seconds": ""})
            continue
        rows.append({
            "model": key, "description": description, "hardware": hardware, "status": "DONE",
            "val_macro_f1": m["val"]["macro_f1"], "golden_macro_f1": m["golden"]["macro_f1"],
            "val_accuracy": m["val"]["accuracy"], "golden_accuracy": m["golden"]["accuracy"],
            "cross_city_macro_f1": m.get("cross_city", {}).get("macro_f1", ""),
            "cross_time_macro_f1": m.get("cross_time", {}).get("macro_f1", ""),
            "elapsed_seconds": m.get("elapsed_seconds", ""),
        })
    production = evaluation.get("golden", {})
    rows.append({
        "model": "twohead_macbert (selected)", "description": "共享编码器 L1 18 + L2 126 双头（生产候选）",
        "hardware": "GPU", "status": "DONE" if evaluation else "PENDING",
        "val_macro_f1": evaluation.get("val", {}).get("l1_macro_f1", ""),
        "golden_macro_f1": production.get("l1_macro_f1", ""),
        "val_accuracy": evaluation.get("val", {}).get("l1_accuracy", ""),
        "golden_accuracy": production.get("l1_accuracy", ""),
        "cross_city_macro_f1": production.get("cross_city_l1_macro_f1", ""),
        "cross_time_macro_f1": production.get("cross_time_l1_macro_f1", ""),
        "elapsed_seconds": evaluation.get("elapsed_seconds", ""),
    })

    RESEARCH.mkdir(parents=True, exist_ok=True)
    with (RESEARCH / "model_benchmark.csv").open("w", newline="", encoding="utf-8-sig") as handle:
        writer = csv.DictWriter(handle, fieldnames=list(rows[0]))
        writer.writeheader()
        writer.writerows(rows)

    tr_size = ""
    heads = TRAINING / "best" / "heads.pt"
    if heads.exists():
        tr_size = round(heads.stat().st_size / 1024 ** 2, 1)

    throughput_line = "PENDING（Gate 6.1 基准尚未运行）"
    if bench:
        final = bench.get("results", [{}])[-1] if bench.get("results") else {}
        throughput_line = (
            f"GPU {final.get('gpu_rows_per_second', 'N/A')} rows/s；端到端 "
            f"{final.get('e2e_rows_per_second', 'N/A')} rows/s；峰值显存 "
            f"{final.get('peak_vram_mib', 'N/A')} MiB；全国预计 "
            f"{final.get('projected_national_hours', 'N/A')} 小时。")

    best_table = "\n".join(
        f"| {r['model']} | {r['status']} | {fmt(r['val_macro_f1'])} | {fmt(r['golden_macro_f1'])} |"
        for r in rows)

    research_md = f"""# PHASE4_MODEL_RESEARCH（Gate 5）

生成时间（UTC）：{datetime.now(timezone.utc).isoformat()}
标签口径：`TEACHER_LABEL_AGREEMENT_NOT_HUMAN_ACCURACY`（教师标签一致性，非人工准确率）。
人工验证状态：`PENDING_MANUAL_VALIDATION`。

## 一、候选模型与真实训练结果

| 模型 | 状态 | 验证集一级 Macro-F1 | 保留集一级 Macro-F1 |
| --- | --- | --- | --- |
{best_table}

- 一级 Macro-F1 挑战目标 0.85：**{'已达成' if (evaluation.get('golden', {}).get('l1_macro_f1') or 0) >= 0.85 else '未达成/待定，不虚报'}**。
- 全部数值来自 `model_research/metrics.json` 与 `model_evaluation/model_evaluation.json` 的实测输出。

## 二、架构比较

- 方案A 分层分类：L1 独立分类后仅在该父主题内选 L2（生产推理强制层级屏蔽）。
- 方案B 多任务联合：共享 MacBERT 编码器 + L1/L2 双头（生产候选，`twohead_macbert`）。
- 方案C 向量特征：BGE-base CLS + Logistic Regression（轻量基线）。

选择结论：在本地 8GB GPU 约束下，双头联合分类一次前向同时产出 L1/L2，
吞吐与分层两级前向相当而结构更简单；生产推理对 L2 候选按预测 L1 做层级屏蔽，保证合法性。

## 三、长文本截断

- 语义模型统一 max_len=256（标题+正文前段）。
- 截断实验（TF-IDF 文本变体 + 选中模型 128/256 推理对比）见 `TRUNCATION_EXPERIMENT.md`；
  未运行的实验不在此虚构结论。

## 四、诉求类型（ctype）

- ctype-candidate-1.0.0 仍为 `pending_approval`；教师标注未产出 ctype 标签，
  因此 ctype F1 记录为 `NOT_AVAILABLE`，不伪造。

## 五、评估产物

- `model_benchmark.csv`：模型对比表（机器可读）。
- `selected_model_card.md`：生产候选模型卡。
- `MODEL_COST_AND_CAPACITY_PLAN.md`：本地算力与成本计划。
- `model_evaluation/model_evaluation.json`：完整指标（含混淆矩阵、校准、拒识扫描）。
"""
    (RESEARCH / "PHASE4_MODEL_RESEARCH.md").write_text(research_md, encoding="utf-8")

    card = f"""# Selected Model Card — twohead_macbert（候选）

- model_version：`{training.get('model_version', 'phase4-multihead-1.0.0')}`
- 编码器：`{training.get('encoder', 'hfl--chinese-macbert-base')}`（本地缓存，官方权重）
- 标签空间：L1=18，L2=126（taxonomy `phase4-taxonomy-1.0.0`）
- 检查点：`model_training/best/`（heads.pt {tr_size} MiB + heads.json + tokenizer）
- 训练：epochs={training.get('epochs')}，batch={training.get('batch')}，lr={training.get('lr')}，seed={training.get('seed')}
- 验证集一级 Macro-F1：{training.get('val', {}).get('l1_macro_f1')}
- 保留集一级 Macro-F1：{training.get('golden', {}).get('l1_macro_f1')}
- 吞吐（Gate 6.1）：{throughput_line}
- 状态：`TEACHER_LABEL_AGREEMENT_NOT_HUMAN_ACCURACY` / `PENDING_MANUAL_VALIDATION`
- 权重仅保存在本地受控目录，禁止上传公开 GitHub。
"""
    (RESEARCH / "selected_model_card.md").write_text(card, encoding="utf-8")

    plan = f"""# MODEL_COST_AND_CAPACITY_PLAN（Gate 5/6）

- 第三方 API 调用：0 次；费用 0 元（无凭证/预算，全部本地推理）。
- 本地设备：RTX 4060 Laptop 8GB；fp16 推理；`max_split_size_mb:128` 内存分配回退。
- 全国规模：4,582,432 条；预计耗时与显存见 Gate 6.1 实测：{throughput_line}
- 低置信度复核：不调用第三方大模型；拒识与低置信度以状态标注，统计中单独报告。
- 容量风险：若实测全国耗时超过预算窗口，按任务书要求提交算力方案（不擅自租用）。
"""
    (RESEARCH / "MODEL_COST_AND_CAPACITY_PLAN.md").write_text(plan, encoding="utf-8")
    print(json.dumps({"model_reports_done": True,
                      "metrics_present": bool(metrics), "eval_present": bool(evaluation)}))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
