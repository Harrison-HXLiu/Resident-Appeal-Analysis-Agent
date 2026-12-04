"""Gate 7: statistics denominator reconciliation + STATISTICS_POLICY_V1.0.

Decomposes the four-denominator cascade from frozen artifacts and verifies
every arithmetic identity deterministically.  Semantic-coverage fields are
read from the Gate 6 classification summary when present and marked
PENDING otherwise.

Inputs:
  _phase3_classification_statistics/BASELINE_FREEZE.json      canonical counts
  _phase3_classification_statistics/statistics_results/national_summary.json
  _phase3_classification_statistics/statistics_results/STATS_METRIC_REGISTRY.csv
  _phase26_recovery_v2/overlay/rads_phase2_overlay_v2/manifest.json
  _phase4_semantic_delivery/national_classification/classification_manifest.json (optional)

Outputs (statistics/):
  STATISTICS_POLICY_V1.0.md
  statistics_reconciliation.json
"""

from __future__ import annotations

import os

import csv
import json
from datetime import datetime, timezone
from pathlib import Path

ROOT = Path(os.environ.get("RADS_PROJECT_ROOT",
                    str(Path(__file__).resolve().parents[4])))
P3 = ROOT / "_phase3_classification_statistics"
OUT = ROOT / "_phase4_semantic_delivery" / "statistics"
BASELINE = P3 / "BASELINE_FREEZE.json"
SUMMARY = P3 / "statistics_results" / "national_summary.json"
REGISTRY = P3 / "statistics_results" / "STATS_METRIC_REGISTRY.csv"
OVERLAY_MANIFEST = ROOT / "_phase26_recovery_v2" / "overlay" / "rads_phase2_overlay_v2" / "manifest.json"
CLASSIFICATION = ROOT / "_phase4_semantic_delivery" / "national_classification" / "classification_manifest.json"


def utcnow() -> str:
    return datetime.now(timezone.utc).isoformat()


def main() -> int:
    OUT.mkdir(parents=True, exist_ok=True)
    baseline = json.loads(BASELINE.read_text(encoding="utf-8"))
    summary = json.loads(SUMMARY.read_text(encoding="utf-8"))
    overlay = json.loads(OVERLAY_MANIFEST.read_text(encoding="utf-8"))
    canonical = baseline["canonical_data"]
    raw = int(canonical["raw_observations"])
    current = int(canonical["current_messages"])
    input_rows = int(canonical["classification_input_rows"])
    excluded = int(canonical["invalid_text_excluded"])
    valid_text = int(summary["valid_text_messages"])
    valid_dated = int(summary["valid_dated_messages"])
    future = int(summary["future_date_messages"])
    within_cutoff = int(summary["within_cutoff_dated_messages"])
    unknown_date = int(summary["quality"]["unknown_date_messages"])
    unknown_city = int(summary["quality"]["unknown_city_messages"])
    overlay_rows = int(overlay.get("rows_written") or 0)

    checks = [
        {"check": "raw_minus_current_equals_non_current",
         "expression": f"{raw} - {current}",
         "expected": 724318, "actual": raw - current, "pass": raw - current == 724318},
        {"check": "current_minus_input_equals_invalid_excluded",
         "expression": f"{current} - {input_rows}",
         "expected": excluded, "actual": current - input_rows, "pass": current - input_rows == excluded},
        {"check": "input_minus_valid_text_equals_text_unusable",
         "expression": f"{input_rows} - {valid_text}",
         "expected": 14, "actual": input_rows - valid_text, "pass": input_rows - valid_text == 14},
        {"check": "input_minus_unknown_date_equals_valid_dated",
         "expression": f"{input_rows} - {unknown_date}",
         "expected": valid_dated, "actual": input_rows - unknown_date,
         "pass": input_rows - unknown_date == valid_dated},
        {"check": "future_dates_removed_from_cutoff_dated",
         "expression": f"{valid_dated} - {future}",
         "expected": within_cutoff, "actual": valid_dated - future,
         "pass": valid_dated - future == within_cutoff},
        {"check": "overlay_rows_equal_classification_input",
         "expression": "overlay manifest rows",
         "expected": input_rows, "actual": overlay_rows, "pass": overlay_rows == input_rows},
        {"check": "unknown_city_le_city_total",
         "expression": "unknown_city_messages <= input rows",
         "expected": True, "actual": unknown_city <= input_rows, "pass": unknown_city <= input_rows},
    ]

    metric_rows = []
    with REGISTRY.open("r", encoding="utf-8") as handle:
        for row in csv.DictReader(handle):
            metric_rows.append(row)

    semantic = None
    if CLASSIFICATION.exists():
        semantic = json.loads(CLASSIFICATION.read_text(encoding="utf-8"))
    semantic_status = ("AVAILABLE" if semantic else "PENDING_GATE6")

    reconciliation = {
        "reconciliation_version": "statistics-reconciliation-1.0.0",
        "generated_at_utc": utcnow(),
        "sources": {
            "baseline_freeze": str(BASELINE),
            "national_summary": str(SUMMARY),
            "overlay_manifest": str(OVERLAY_MANIFEST),
            "classification_manifest": str(CLASSIFICATION) if CLASSIFICATION.exists() else None,
        },
        "denominator_cascade": {
            "raw_observations": raw,
            "non_current_excluded": raw - current,
            "current_message_identities": current,
            "invalid_text_excluded": current - input_rows,
            "classification_input_rows": input_rows,
            "text_unusable_rows": input_rows - valid_text,
            "valid_text_messages": valid_text,
            "valid_dated_messages": valid_dated,
            "future_date_messages": future,
            "within_cutoff_dated_messages": within_cutoff,
        },
        "supporting_quality": {
            "unknown_city_messages": unknown_city,
            "unknown_date_messages": unknown_date,
            "city_count": summary.get("city_count"),
            "province_count": summary.get("province_count"),
            "observation_cutoff": summary.get("observation_cutoff"),
        },
        "semantic_coverage_status": semantic_status,
        "checks": checks,
        "verdict": "PASS" if all(c["pass"] for c in checks) else "FAIL",
    }
    (OUT / "statistics_reconciliation.json").write_text(
        json.dumps(reconciliation, ensure_ascii=False, indent=1), encoding="utf-8")

    c = reconciliation["denominator_cascade"]
    n_metrics = len(metric_rows)
    semantic_ok = (semantic.get("status_counts") or {}).get("ok") if semantic else None
    semantic_section = (
        f"- 语义分类覆盖：ok {semantic_ok} / 分类输入 {semantic.get('rows', input_rows)}"
        f"（valid_text 覆盖率 {semantic.get('coverage_of_valid_text', 'n/a')}），"
        f"模型 {semantic.get('model_version', 'n/a')}，审批状态 {semantic.get('approval_status', 'n/a')}。"
        if semantic else
        "- 语义分类覆盖：**PENDING_GATE6**（Gate 6 全国批量分类完成后回填；"
        "在回填前所有语义类指标不得对外发布）。"
    )
    doc = f"""# STATISTICS_POLICY_V1.0（RADS Phase 4 · Gate 7）

- 生成时间（UTC）：{utcnow()}
- 依据：Phase 3 `BASELINE_FREEZE.json`、`statistics_results/national_summary.json`、
  `STATS_METRIC_REGISTRY.csv`（{n_metrics} 项指标）与 overlay manifest。
- 对账结论：**{reconciliation['verdict']}**（{sum(1 for x in checks if x['pass'])}/{len(checks)} 项算术恒等式成立）。

## 一、四级分母级联（唯一权威口径）

| 层级 | 名称 | 数值 | 定义与排除 |
| --- | --- | --- | --- |
| L0 | 原始观察量 | {c['raw_observations']:,} | RC2 overlay 行数；含跨期重复，**不得**作为留言量发布 |
| L1 | 非当前身份排除 | {c['non_current_excluded']:,} | 历史重复不可在 RC2 内分离（`UNAVAILABLE_NOT_SEPARABLE_IN_RC2`） |
| L2 | 当前留言身份量 | {c['current_message_identities']:,} | 按 message_id 去重（`current-message-identity-s1`） |
| L3 | 分类输入行 | {c['classification_input_rows']:,} | 排除无效文本 {c['invalid_text_excluded']} 行 |
| L4 | 有效文本留言量 | {c['valid_text_messages']:,} | 再由 14 行空/不可用文本排除 |
| L5 | 日期可用（截断内）输入行 | {c['within_cutoff_dated_messages']:,} | 日期可用输入行 {c['valid_dated_messages']:,} − 未来日期 {c['future_date_messages']}（截断 {reconciliation['supporting_quality']['observation_cutoff']}） |

派生恒等式（全部经 `statistics_reconciliation.json` 程序复核）：
`{raw:,} − {current:,} = {raw-current:,}`；`{current:,} − {input_rows:,} = {excluded}`；
`{input_rows:,} − {valid_text:,} = 14`；overlay manifest rows = {overlay_rows:,}。

## 二、指标发布规则

1. 每个发布指标必须声明分子、分母及其所属层级（L2/L3/L4/L5），缺失声明不得发布。
2. 城市/省份/时间聚合一律以 L2 为总体，语义类指标以 L4 为基准分母，且必须同时报告覆盖率。
3. 未知城市 {reconciliation['supporting_quality']['unknown_city_messages']:,} 行、未知日期
   {reconciliation['supporting_quality']['unknown_date_messages']:,} 行为显式类别，不得静默丢弃。
4. 最小单元格 50（`min_cell`），低于阈值的城市×季度×主题组合按抑制规则合并或标注。
5. 未来日期 {future} 行与截断后样本一致性按 Phase 3 `validation.json` 复核。
6. 分类标签为 LLM 教师标签（`TEACHER_LABEL_AGREEMENT_NOT_HUMAN_ACCURACY`），
   在甲方验收前仅以 `candidate` 状态内部使用。

## 三、语义覆盖

{semantic_section}

## 四、版本与变更控制

- 去重版本 `current-message-identity-s1`；隐私合同 `phase2-privacy-v0.2.2-candidate`。
- 本政策版本 `STATISTICS_POLICY_V1.0.0`；任何口径变更须新版本号并重跑对账工具。
- 本政策为候选版本，不构成甲方对统计口径的最终批准。
"""
    (OUT / "STATISTICS_POLICY_V1.0.md").write_text(doc, encoding="utf-8")
    print(json.dumps({"verdict": reconciliation["verdict"],
                      "failed": [x["check"] for x in checks if not x["pass"]],
                      "semantic_status": semantic_status}, ensure_ascii=False))
    return 0 if reconciliation["verdict"] == "PASS" else 1


if __name__ == "__main__":
    raise SystemExit(main())
