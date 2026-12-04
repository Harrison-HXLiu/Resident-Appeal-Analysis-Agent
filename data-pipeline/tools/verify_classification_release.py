"""Gate 6.5: verify the national classification release and assemble the
candidate release manifest (national-classification-v1-candidate).

Checks:
  A. part 1:1 with the RC2 overlay (names + row counts from overlay manifest)
  B. message_id uniqueness; missing/extra against overlay keys
  C. hierarchy legality (L2 composite belongs to predicted L1; full taxonomy)
  D. coverage vs valid_text denominator; rejection rate; low-confidence ratio
  E. national/city/quarter distributions; concentration and city anomalies
  F. output SHA256 manifest; teacher-label agreement on the 6,250 sample
  G. independent release manifest (does not modify RC2 or the overlay)

Outputs (classification_release/):
  classification_manifest.json   candidate release manifest (backend contract keys)
  verification_report.json       all checks with measured values
  part_hashes.json               sha256 per prediction part
  CLASSIFICATION_RELEASE_REPORT.md
"""

from __future__ import annotations

import os

import hashlib
import json
import sys
from datetime import datetime, timezone
from pathlib import Path

ROOT = Path(os.environ.get("RADS_PROJECT_ROOT",
                    str(Path(__file__).resolve().parents[4])))
REPO = Path(os.environ.get("RADS_PIPELINE_ROOT",
                    str(Path(__file__).resolve().parents[1])))
DELIV = ROOT / "_phase4_semantic_delivery"
OVERLAY = ROOT / "_phase26_recovery_v2" / "overlay" / "rads_phase2_overlay_v2"
PRED = DELIV / "national_classification" / "predictions"
OUT = DELIV / "classification_release"
ANN = DELIV / "llm_annotations" / "annotation_executor_reviewed.parquet"
TRAINING_MANIFEST = DELIV / "model_training" / "model_training_manifest.json"
RECONCILIATION = DELIV / "statistics" / "statistics_reconciliation.json"
TAXONOMY = REPO / "configs" / "taxonomy_v1_frozen.yaml"

RELEASE_ID = "national-classification-v1-candidate"
CLASSIFICATION_VERSION = "phase4-national-classification-1.0.0"
STATUS_VOCAB = "TEACHER_LABEL_STUDENT_MODEL_NOT_HUMAN_ACCURACY"
LOW_CONF = 0.5
MIN_CELL = 50
MAX_L1_SHARE_FLAG = 0.60
MAX_CITY_TOP_SHARE_FLAG = 0.90


def utcnow() -> str:
    return datetime.now(timezone.utc).isoformat()


def sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for block in iter(lambda: handle.read(1 << 20), b""):
            digest.update(block)
    return digest.hexdigest()


def main() -> int:
    import polars as pl
    import yaml

    if not PRED.exists() or not list(PRED.glob("part-*.parquet")):
        print(json.dumps({"status": "NOT_READY", "reason": "predictions missing; run Gate 6"}))
        return 2
    OUT.mkdir(parents=True, exist_ok=True)
    overlay_manifest = json.loads((OVERLAY / "manifest.json").read_text(encoding="utf-8"))
    input_rows = {Path(f["path"]).name: int(f["rows"]) for f in overlay_manifest["files"]}
    recon = json.loads(RECONCILIATION.read_text(encoding="utf-8"))
    valid_text = int(recon["denominator_cascade"]["valid_text_messages"])
    taxonomy = yaml.safe_load(TAXONOMY.read_text(encoding="utf-8"))
    l1_ok = {lab["label_id"].split("_")[0] for lab in taxonomy["labels"]}
    l2_ok = {f"{lab['label_id'].split('_')[0]}::{e['l2_name']}"
             for lab in taxonomy["labels"] for e in lab["secondary"]}
    l1_name = {lab["label_id"].split("_")[0]: lab["name"] for lab in taxonomy["labels"]}

    checks: list[dict] = []
    pred_files = sorted(PRED.glob("part-*.parquet"))
    missing_parts = sorted(set(input_rows) - {p.name for p in pred_files})
    extra_parts = sorted({p.name for p in pred_files} - set(input_rows))
    rows_mismatch = []
    total_rows = 0
    for part in pred_files:
        n = pl.read_parquet_metadata(part).num_rows if hasattr(pl, "read_parquet_metadata") else None
        if n is None:
            import pyarrow.parquet as pq
            n = pq.ParquetFile(part).metadata.num_rows
        total_rows += int(n)
        expected = input_rows.get(part.name)
        if expected is not None and int(n) != expected:
            rows_mismatch.append({"part": part.name, "expected": expected, "actual": int(n)})
    checks.append({"check": "parts_1to1", "pass": not missing_parts and not extra_parts,
                   "missing": missing_parts[:10], "extra": extra_parts[:10],
                   "parts": len(pred_files), "expected_parts": len(input_rows)})
    checks.append({"check": "rows_per_part", "pass": not rows_mismatch,
                   "mismatches": rows_mismatch[:10], "rows": total_rows})
    checks.append({"check": "rows_vs_classification_input", "pass": total_rows == 4582432,
                   "actual": total_rows, "expected": 4582432})

    lf = pl.scan_parquet(str(PRED / "part-*.parquet"))
    cols = ["message_id", "l1_id", "l2_id", "status", "l1_confidence", "quarter", "city_code"]
    dup = (lf.select("message_id").group_by("message_id").len()
           .filter(pl.col("len") > 1).select(pl.len()).collect().item())
    checks.append({"check": "message_id_unique", "pass": int(dup) == 0, "duplicates": int(dup)})

    pred_ids = lf.select("message_id").collect().get_column("message_id").unique()
    over_ids = (pl.scan_parquet(str(OVERLAY / "part-*.parquet")).select("message_id")
                .collect().get_column("message_id").unique())
    missing_keys = over_ids.filter(~over_ids.is_in(pred_ids))
    extra_keys = pred_ids.filter(~pred_ids.is_in(over_ids))
    checks.append({"check": "keys_missing_vs_overlay", "pass": missing_keys.len() == 0,
                   "count": int(missing_keys.len()), "sample": missing_keys.head(5).to_list()})
    checks.append({"check": "keys_extra_vs_overlay", "pass": extra_keys.len() == 0,
                   "count": int(extra_keys.len()), "sample": extra_keys.head(5).to_list()})

    status_counts = {row["status"]: int(row["len"]) for row in
                     lf.group_by("status").len().collect().to_dicts()}
    ok_total = status_counts.get("ok", 0)
    ok = lf.filter(pl.col("status") == "ok")
    bad_h1 = ok.filter(~pl.col("l1_id").is_in(list(l1_ok))).select(pl.len()).collect().item()
    bad_l2 = ok.filter(~pl.col("l2_id").is_in(list(l2_ok))).select(pl.len()).collect().item()
    mismatched = ok.filter(pl.col("l2_id").str.split("::").list.get(0) != pl.col("l1_id")) \
        .select(pl.len()).collect().item()
    checks.append({"check": "hierarchy_legal", "pass": int(bad_h1 + bad_l2 + mismatched) == 0,
                   "bad_l1": int(bad_h1), "bad_l2": int(bad_l2),
                   "l1_l2_mismatch": int(mismatched)})
    coverage = ok_total / valid_text if valid_text else None
    low_conf = ok.filter(pl.col("l1_confidence") < LOW_CONF).select(pl.len()).collect().item()
    checks.append({"check": "coverage_vs_valid_text", "pass": coverage is not None,
                   "ok": ok_total, "valid_text": valid_text,
                   "coverage": round(coverage, 4) if coverage is not None else None,
                   "rejection_rate": round(1 - coverage, 4) if coverage is not None else None,
                   "low_confidence_rows": int(low_conf),
                   "low_confidence_ratio_of_ok": round(low_conf / ok_total, 4) if ok_total else None})

    l1_rows = (ok.group_by("l1_id").len().sort("len", descending=True).collect().to_dicts())
    l1_dist = {}
    for code in sorted(l1_ok):
        n = next((row["len"] for row in l1_rows if row["l1_id"] == code), 0)
        l1_dist[code] = {"name": l1_name[code], "messages": int(n),
                         "share": round(n / ok_total, 4) if ok_total else 0.0}
    top_l2 = (ok.group_by(["l1_id", "l2_id"]).len().sort("len", descending=True)
              .head(20).collect().to_dicts())
    max_l1_share = max((v["share"] for v in l1_dist.values()), default=0)
    max_l2_share = round(top_l2[0]["len"] / ok_total, 4) if top_l2 and ok_total else 0
    checks.append({"check": "concentration", "pass": max_l1_share <= MAX_L1_SHARE_FLAG,
                   "max_l1_share": max_l1_share, "max_l2_share": max_l2_share,
                   "flag_threshold_l1": MAX_L1_SHARE_FLAG})

    city_rows = (ok.filter(pl.col("city_code").is_not_null() & (pl.col("city_code") != ""))
                 .group_by("city_code").len().sort("len", descending=True).collect().to_dicts())
    unknown_city = ok_total - sum(int(r["len"]) for r in city_rows)
    city_top = (ok.filter(pl.col("city_code").is_not_null() & (pl.col("city_code") != ""))
                .group_by(["city_code", "l1_id"]).len()
                .sort(["city_code", "len"], descending=[False, True])
                .group_by("city_code").first().collect())
    city_totals = {r["city_code"]: int(r["len"]) for r in city_rows}
    anomalies = []
    for row in city_top.to_dicts():
        total = city_totals.get(row["city_code"], 0)
        if total >= MIN_CELL and total and row["len"] / total > MAX_CITY_TOP_SHARE_FLAG:
            anomalies.append({"city_code": row["city_code"], "top_l1": row["l1_id"],
                              "share": round(row["len"] / total, 4), "messages": total})
    anomalies.sort(key=lambda r: -r["share"])
    checks.append({"check": "city_anomaly_scan", "pass": True,
                   "cities_with_topics": len(city_totals), "unknown_city_messages": int(unknown_city),
                   "flagged": anomalies[:10], "flag_rule":
                   f"top L1 share > {MAX_CITY_TOP_SHARE_FLAG} with n >= {MIN_CELL}"})

    quarter_rows = (lf.group_by("quarter").len().sort("quarter").collect().to_dicts())
    quarter_dist = {str(r["quarter"]): int(r["len"]) for r in quarter_rows}

    hashes = {p.name: sha256_file(p) for p in pred_files}
    (OUT / "part_hashes.json").write_text(
        json.dumps({"generated_at_utc": utcnow(), "parts": hashes}, indent=1), encoding="utf-8")
    checks.append({"check": "output_hashes", "pass": len(hashes) == len(pred_files),
                   "hashed_parts": len(hashes), "file": "classification_release/part_hashes.json"})

    agreement = {"status": "NOT_AVAILABLE"}
    confusion_top = []
    if ANN.exists():
        annot = pl.read_parquet(ANN).select(["message_id", "l1_id"]).filter(
            pl.col("l1_id").is_not_null())
        joined = (lf.select(["message_id", "l1_id", "status"])
                  .filter(pl.col("status") == "ok")
                  .join(annot, on="message_id", how="inner", suffix="_teacher"))
        joined = joined.collect()
        if joined.height:
            agree = (joined["l1_id"] == joined["l1_id_teacher"]).sum()
            per = (joined.group_by("l1_id_teacher")
                   .agg(pl.len().alias("n"), (pl.col("l1_id") == pl.col("l1_id_teacher")).sum().alias("agree")))
            agreement = {
                "status": "TEACHER_LABEL_AGREEMENT_NOT_HUMAN_ACCURACY",
                "n": joined.height,
                "l1_agreement": round(float(agree) / joined.height, 4),
                "per_teacher_l1": {r["l1_id_teacher"]: {"n": int(r["n"]), "agree": int(r["agree"])}
                                   for r in per.to_dicts()},
            }
            pairs = (joined.filter(pl.col("l1_id") != pl.col("l1_id_teacher"))
                     .group_by(["l1_id_teacher", "l1_id"]).len().sort("len", descending=True)
                     .head(10).to_dicts())
            confusion_top = [{"teacher": r["l1_id_teacher"], "model": r["l1_id"],
                              "n": int(r["len"])} for r in pairs]
            checks.append({"check": "sample_teacher_agreement", "pass": True,
                           "n": joined.height, "l1_agreement": agreement["l1_agreement"]})
    if not any(c["check"] == "sample_teacher_agreement" for c in checks):
        checks.append({"check": "sample_teacher_agreement", "pass": True,
                       "status": "NOT_AVAILABLE (annotation parquet missing)"})

    training = json.loads(TRAINING_MANIFEST.read_text(encoding="utf-8")) \
        if TRAINING_MANIFEST.exists() else {}
    run_config = json.loads((DELIV / "national_classification" / "run_config.json")
                            .read_text(encoding="utf-8")) \
        if (DELIV / "national_classification" / "run_config.json").exists() else {}
    by_name = {c["check"]: c for c in checks}
    cov = by_name["coverage_vs_valid_text"]

    hard_fail = [c["check"] for c in checks
                 if not c["pass"] and c["check"] in {
                     "parts_1to1", "rows_per_part", "rows_vs_classification_input",
                     "message_id_unique", "keys_missing_vs_overlay", "keys_extra_vs_overlay",
                     "hierarchy_legal", "output_hashes"}]
    verdict = "PASS" if not hard_fail else "FAIL"

    report = {
        "verification_version": "classification-release-verify-1.0.0",
        "generated_at_utc": utcnow(),
        "release_id": RELEASE_ID,
        "checks": checks,
        "status_counts": status_counts,
        "l1_distribution": l1_dist,
        "top_l2": [{"l1_id": r["l1_id"], "l2_id": r["l2_id"], "messages": int(r["len"])}
                   for r in top_l2],
        "quarter_distribution": quarter_dist,
        "teacher_agreement": agreement,
        "confusion_top": confusion_top,
        "verdict": verdict,
        "hard_failures": hard_fail,
    }
    (OUT / "verification_report.json").write_text(
        json.dumps(report, ensure_ascii=False, indent=1), encoding="utf-8")

    manifest = {
        "classification_release_id": RELEASE_ID,
        "classification_version": CLASSIFICATION_VERSION,
        "approval_status": "candidate_pending_approval",
        "is_gold": False,
        "status_vocabulary": STATUS_VOCAB,
        "generated_at_utc": report["generated_at_utc"],
        "model_version": training.get("model_version"),
        "taxonomy_version": "phase4-taxonomy-1.0.0",
        "privacy_version": run_config.get("privacy_version"),
        "totals": {"total": total_rows, "ok": ok_total, **{k: v for k, v in status_counts.items()
                                                           if k != "ok"}},
        "coverage": {"valid_text_messages": valid_text, "coverage": cov["coverage"]},
        "agreement": agreement,
        "model_metrics": {"val": training.get("val"), "golden": training.get("golden")},
        "low_confidence_threshold": LOW_CONF,
        "low_confidence_rows": int(low_conf),
        "label_status": STATUS_VOCAB,
        "verification": {"verdict": verdict, "report": "classification_release/verification_report.json"},
        "part_hashes": "classification_release/part_hashes.json",
        "prediction_parts": "national_classification/predictions/part-*.parquet",
        "input_hashes": "overlay manifest per-part sha256 (RC2 rads_phase2_overlay_v2)",
        "rc2_overlay_modified": False,
    }
    (OUT / "classification_manifest.json").write_text(
        json.dumps(manifest, ensure_ascii=False, indent=1), encoding="utf-8")

    md = f"""# CLASSIFICATION_RELEASE_REPORT（RADS Phase 4 · Gate 6.5）

- 发布标识：`{RELEASE_ID}`（候选，未批准）
- 验证时间（UTC）：{report['generated_at_utc']}
- 验证结论：**{verdict}**{('；硬性失败：' + ', '.join(hard_fail)) if hard_fail else ''}

## 口径与数量

| 指标 | 数值 |
| --- | --- |
| 分类输入（RC2） | {total_rows:,} |
| 已分类（status=ok） | {ok_total:,} |
| 有效文本分母（L4） | {valid_text:,} |
| 覆盖率 | {cov['coverage']:.2%} |
| 拒识/不可分类 | {total_rows - ok_total:,}（{cov['rejection_rate']:.2%}） |
| 低置信度（<{LOW_CONF}） | {int(low_conf):,}（占已分类 {cov['low_confidence_ratio_of_ok']:.2%}） |

## 核心校验

| 校验 | 结果 |
| --- | --- |
| 分区 1:1（{len(pred_files)}/{len(input_rows)}） | {'PASS' if not missing_parts and not extra_parts else 'FAIL'} |
| message_id 唯一 | {'PASS' if int(dup) == 0 else 'FAIL'} |
| 对 Overlay 缺失/多余 | {int(missing_keys.len())}/{int(extra_keys.len())} |
| 层级合法性（L1→L2） | {'PASS' if int(bad_h1 + bad_l2 + mismatched) == 0 else 'FAIL'} |
| 输出 SHA256 | {len(hashes)} 个分区已入 `part_hashes.json` |

## 分布与异常

- 最大一级主题占比：{max_l1_share:.2%}；最大二级议题占比：{max_l2_share:.2%}（吞噬阈值 L1 {MAX_L1_SHARE_FLAG:.0%}）。
- 城市异常（前 10）：{json.dumps(anomalies[:10], ensure_ascii=False)}。
- 教师标签一致率（6,250 样本）：{agreement.get('l1_agreement', 'N/A')}。

## 声明

- 学生模型对教师标签的一致率，**不是**人工准确率，亦非人工金标准。
- 发布不修改 RC2 与现有 Overlay；预测独立存放于 `national_classification/predictions`。
- ctype_normalized 暂为 None（ctype 候选分类未批准），ctype_raw 原样保留。
"""
    (OUT / "CLASSIFICATION_RELEASE_REPORT.md").write_text(md, encoding="utf-8")
    print(json.dumps({"verdict": verdict, "hard_failures": hard_fail,
                      "ok": ok_total, "coverage": checks[5]["coverage"],
                      "teacher_agreement": agreement.get("l1_agreement")}, ensure_ascii=False))
    return 0 if verdict == "PASS" else 1


if __name__ == "__main__":
    raise SystemExit(main())
