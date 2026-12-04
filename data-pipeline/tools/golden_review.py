"""Gate 3.5: executor personal review of the golden (and hard) annotation labels.

The two Qwen passes produce teacher labels; before Gate 4/5 the executor agent
must review them row by row.  This tool exports a deterministic stratified
review batch (all high-risk strata in the golden split + a per-class sample),
then applies the executor's verdicts written to golden_review_verdicts.jsonl.

Status vocabulary is EXECUTOR_LLM_REVIEWED_NOT_HUMAN: this is an LLM review,
not human gold; PENDING_MANUAL_VALIDATION stays until real human review.

Usage:
  python golden_review.py --export
  python golden_review.py --apply
"""

from __future__ import annotations

import os

import argparse
import json
import random
from datetime import datetime, timezone
from pathlib import Path

ROOT = Path(os.environ.get("RADS_PROJECT_ROOT",
                    str(Path(__file__).resolve().parents[4])))
REPO = Path(os.environ.get("RADS_PIPELINE_ROOT",
                    str(Path(__file__).resolve().parents[1])))
DELIV = ROOT / "_phase4_semantic_delivery"
ANNOT = DELIV / "llm_annotations" / "annotation_llm_final.parquet"
SRC = ROOT / "_phase3_classification_statistics" / "annotation_release" / "annotation_all.parquet"
TAXONOMY = REPO / "configs" / "taxonomy_v1_frozen.yaml"
OUT_DIR = DELIV / "llm_annotations"
BATCH = OUT_DIR / "golden_review_batch.jsonl"
VERDICTS = OUT_DIR / "golden_review_verdicts.jsonl"
REVIEWED = OUT_DIR / "annotation_executor_reviewed.parquet"
MANIFEST = OUT_DIR / "golden_review_manifest.json"
REPORT = DELIV / "validation" / "GOLDEN_REVIEW_REPORT.md"

SEED = 20261204
TEXT_CHARS = 400
CAPS = {"unresolved": 100, "missing_l2": 150, "l1_disagree": 120,
        "invalid_side": 50, "agreed_ok_per_l1": 8, "non_golden_problem": 40}


def utcnow() -> str:
    return datetime.now(timezone.utc).isoformat()


def taxonomy() -> tuple[dict[str, str], dict[str, list[str]], dict[str, str]]:
    import yaml
    doc = yaml.safe_load(TAXONOMY.read_text(encoding="utf-8"))
    l1_names: dict[str, str] = {}
    l2_map: dict[str, list[str]] = {}
    l1_of_l2: dict[str, str] = {}
    for label in doc["labels"]:
        code = label["label_id"].split("_")[0]
        l1_names[code] = label["name"]
        l2_map[code] = [entry["l2_name"] for entry in label["secondary"]]
        for name in l2_map[code]:
            l1_of_l2[name] = code
    return l1_names, l2_map, l1_of_l2


def stratum_of(row: dict) -> str:
    l1, l2 = row.get("l1_id"), row.get("l2_name")
    agreement = row.get("agreement") or ""
    if not l1:
        return "unresolved"
    if not l2:
        return "missing_l2"
    if agreement == "l1_disagree":
        return "l1_disagree"
    if agreement in ("reviewer_invalid", "annotator_invalid"):
        return "invalid_side"
    return "agreed_ok"


def load_rows() -> list[dict]:
    import polars as pl
    annot = pl.read_parquet(ANNOT)
    texts = pl.read_parquet(SRC, columns=["message_id", "title_masked", "content_masked"])
    df = annot.join(texts, on="message_id", how="left")
    df = df.with_columns(
        (pl.col("title_masked").fill_null("") + "\n" + pl.col("content_masked").fill_null(""))
        .str.strip_chars().alias("text"))
    return df.to_dicts()


def export() -> int:
    rng = random.Random(SEED)
    rows = load_rows()
    for row in rows:
        row["stratum"] = stratum_of(row)
    golden = [r for r in rows if r.get("dataset_split") == "golden_candidate"]
    non_golden = [r for r in rows if r.get("dataset_split") != "golden_candidate"]

    picked: list[dict] = []

    def take(pool: list[dict], cap: int, tag: str) -> None:
        pool = sorted(pool, key=lambda r: r["message_id"])
        chosen = rng.sample(pool, min(cap, len(pool)))
        for row in chosen:
            row["pick_reason"] = tag
            picked.append(row)

    take([r for r in golden if r["stratum"] == "unresolved"], CAPS["unresolved"], "golden_unresolved")
    take([r for r in golden if r["stratum"] == "missing_l2"], CAPS["missing_l2"], "golden_missing_l2")
    take([r for r in golden if r["stratum"] == "l1_disagree"], CAPS["l1_disagree"], "golden_l1_disagree")
    take([r for r in golden if r["stratum"] == "invalid_side"], CAPS["invalid_side"], "golden_invalid_side")
    by_l1: dict[str, list[dict]] = {}
    for row in golden:
        if row["stratum"] == "agreed_ok":
            by_l1.setdefault(row["l1_id"], []).append(row)
    for code in sorted(by_l1):
        take(by_l1[code], CAPS["agreed_ok_per_l1"], "golden_agreed")
    take([r for r in non_golden if r["stratum"] != "agreed_ok"],
         CAPS["non_golden_problem"], "non_golden_problem")

    picked.sort(key=lambda r: (r["pick_reason"], r["l1_id"] or "", r["message_id"]))
    l1_names, l2_map, _ = taxonomy()
    OUT_DIR.mkdir(parents=True, exist_ok=True)
    with BATCH.open("w", encoding="utf-8") as handle:
        for idx, row in enumerate(picked, start=1):
            text = row.get("text") or ""
            clipped = text[:TEXT_CHARS] + ("…" if len(text) > TEXT_CHARS else "")
            record = {
                "idx": idx,
                "message_id": row["message_id"],
                "split": row.get("dataset_split"),
                "pick_reason": row["pick_reason"],
                "l1": row.get("l1_id"),
                "l1_name": l1_names.get(row.get("l1_id"), ""),
                "l2": row.get("l2_name"),
                "agreement": row.get("agreement"),
                "row_status": row.get("row_status"),
                "a_l1": row.get("annotator_l1"), "a_l2": row.get("annotator_l2"),
                "b_l1": row.get("reviewer_l1"), "b_l2": row.get("reviewer_l2"),
                "l2_options": l2_map.get(row.get("l1_id"), []),
                "text": clipped,
            }
            handle.write(json.dumps(record, ensure_ascii=False) + "\n")
    stats = {"batch_rows": len(picked), "seed": SEED}
    for reason in sorted({r["pick_reason"] for r in picked}):
        stats[reason] = sum(1 for r in picked if r["pick_reason"] == reason)
    print(json.dumps(stats, ensure_ascii=False), flush=True)
    return 0


def apply() -> int:
    import polars as pl
    if not VERDICTS.exists():
        raise SystemExit(f"verdict file missing: {VERDICTS}")
    l1_names, l2_map, l1_of_l2 = taxonomy()
    verdicts: dict[str, dict] = {}
    problems: list[str] = []
    for line in VERDICTS.read_text(encoding="utf-8").splitlines():
        if not line.strip():
            continue
        row = json.loads(line)
        mid = row.get("message_id")
        verdict = row.get("verdict")
        if verdict not in ("correct", "incorrect", "uncertain"):
            problems.append(f"{mid}: bad verdict {verdict}")
            continue
        if verdict == "incorrect":
            c_l1 = str(row.get("corrected_l1") or "")
            c_l2 = row.get("corrected_l2")
            if c_l1 not in l1_names:
                problems.append(f"{mid}: bad corrected_l1 {c_l1}")
                continue
            if c_l2 and c_l2 not in l2_map.get(c_l1, []):
                problems.append(f"{mid}: corrected_l2 {c_l2} not in {c_l1}")
                continue
        verdicts[mid] = row
    if problems:
        raise SystemExit(json.dumps({"invalid_verdicts": len(problems), "examples": problems[:8]},
                                    ensure_ascii=False))

    annotated = pl.read_parquet(ANNOT).to_dicts()
    reviewed_records = []
    review_counts = {"correct": 0, "incorrect": 0, "uncertain": 0, "not_reviewed": 0}
    transitions: dict[str, int] = {}
    for row in annotated:
        mid = row["message_id"]
        verdict = verdicts.get(mid)
        new_l1, new_l2 = row.get("l1_id"), row.get("l2_name")
        if verdict is None:
            status = "not_reviewed"
        else:
            status = verdict["verdict"]
            if status == "incorrect":
                c_l1 = verdict["corrected_l1"]
                c_l2 = verdict.get("corrected_l2") or None
                key = f"{row.get('l1_id')}/{row.get('l2_name')} -> {c_l1}/{c_l2}"
                transitions[key] = transitions.get(key, 0) + 1
                new_l1, new_l2 = c_l1, c_l2
        review_counts[status] += 1
        reviewed_records.append({
            **row,
            "pre_review_l1": row.get("l1_id"),
            "pre_review_l2": row.get("l2_name"),
            "l1_id": new_l1,
            "l2_name": new_l2,
            "executor_review": status,
            "executor_note": (verdict or {}).get("note"),
            "annotation_label_status": "llm_teacher_executor_reviewed_candidate",
            "is_gold": False,
            "manual_approval_claimed": False,
        })

    table = pl.DataFrame(reviewed_records, infer_schema_length=None)
    table.write_parquet(REVIEWED)

    golden_total = sum(1 for r in annotated if r.get("dataset_split") == "golden_candidate")
    golden_reviewed = sum(1 for r in annotated if r.get("dataset_split") == "golden_candidate"
                          and r["message_id"] in verdicts)
    corrected = review_counts["incorrect"]
    reviewed_n = sum(v for k, v in review_counts.items() if k != "not_reviewed")
    manifest = {
        "review_version": "phase4-golden-review-1.0.0",
        "generated_at_utc": utcnow(),
        "reviewer": "executor_agent_llm_in_context",
        "review_vocabulary": "EXECUTOR_LLM_REVIEWED_NOT_HUMAN",
        "is_gold": False,
        "manual_approval_claimed": False,
        "manual_validation": "PENDING_MANUAL_VALIDATION",
        "source_annotation": str(ANNOT),
        "reviewed_parquet": str(REVIEWED),
        "rows_total": len(annotated),
        "rows_reviewed": reviewed_n,
        "golden_total": golden_total,
        "golden_reviewed": golden_reviewed,
        "golden_review_coverage": round(golden_reviewed / max(golden_total, 1), 4),
        "verdict_counts": review_counts,
        "corrections_applied": corrected,
        "uncertain_kept_original": review_counts["uncertain"],
        "correction_transitions_top": dict(sorted(transitions.items(),
                                                  key=lambda kv: -kv[1])[:15]),
        "verdict": "PASS",
    }
    MANIFEST.write_text(json.dumps(manifest, ensure_ascii=False, indent=1), encoding="utf-8")

    lines = [
        "# GOLDEN_REVIEW_REPORT（Gate 3.5 · 执行方逐条审查）",
        "",
        f"- 生成时间（UTC）：{manifest['generated_at_utc']}",
        f"- 审查者：执行方 LLM（在上下文中逐条阅读脱敏文本）；词汇 "
        f"`EXECUTOR_LLM_REVIEWED_NOT_HUMAN`。",
        "- 重要声明：这是执行方 AI 审查，**不是**人工金标；人工质量验证仍为 PENDING_MANUAL_VALIDATION。",
        "",
        "## 覆盖与结果",
        "",
        f"- 标注总行 {manifest['rows_total']:,}；逐条审查 {manifest['rows_reviewed']:,} 行。",
        f"- 黄金集（golden_candidate）{golden_total:,} 行，其中审查 {golden_reviewed:,} 行"
        f"（覆盖率 {manifest['golden_review_coverage']:.2%}）。",
        f"- 判定分布：{review_counts}；修正 {corrected} 行，保留原判 {review_counts['correct']} 行，"
        f"存疑 {review_counts['uncertain']} 行。",
        "",
        "## 修正转移（Top 15）",
        "",
        "| 原标签 → 修正标签 | 行数 |",
        "| --- | --- |",
    ]
    for key, count in list(manifest["correction_transitions_top"].items()):
        lines.append(f"| {key} | {count} |")
    lines += ["", "## 口径说明", "",
              "- 未审查行保留教师标签（`executor_review=not_reviewed`），不冒充已审查。",
              "- 修正仅基于脱敏文本与冻结标签体系；修正明细在 `golden_review_verdicts.jsonl`。",
              "- 下游（人工审核包/模型训练）使用 `annotation_executor_reviewed.parquet`。", ""]
    REPORT.parent.mkdir(parents=True, exist_ok=True)
    REPORT.write_text("\n".join(lines), encoding="utf-8")
    print(json.dumps({"golden_reviewed": golden_reviewed, "golden_total": golden_total,
                      "verdict_counts": review_counts, "corrections": corrected,
                      "reviewed_parquet": str(REVIEWED)}, ensure_ascii=False), flush=True)
    return 0


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--export", action="store_true")
    parser.add_argument("--apply", action="store_true")
    args = parser.parse_args()
    if args.export:
        return export()
    if args.apply:
        return apply()
    raise SystemExit("use --export or --apply")


if __name__ == "__main__":
    raise SystemExit(main())
