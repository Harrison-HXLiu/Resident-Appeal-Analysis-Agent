"""Gate 1 privacy case scan.

Subcommands reproduce the per-case privacy ledger from persisted evidence:

- ``partition``: scan an overlay partition set row by row.  Per-column contract
  (``_independent_findings`` over title_masked/content_masked/reply_masked/
  ctype_raw) identifies single-column leaks.  The join contract concatenates
  only those four persisted text columns (metadata columns such as hashes and
  message ids are excluded — they are not model-input text and their hex runs
  produce pseudo-hits).  Rows whose findings exist only through the join are
  classified with the builder's ``_join_residual_class``.

- ``source_merge``: stream the overlay source (standard_observations, raw text)
  and the new overlay in row order and replicate the builder finalize audit:
  raw findings that survive in the serialised persisted row are residuals;
  each residual value is classified per-column vs substring vs non-text vs
  cross-column, and the repeated-name counter uses the builder formula
  ``raw_count > masked_count and value in serialised``.

- ``verify_ids``: locate a small message_id set in the new overlay and report
  each row's per-column/join signal state.

Raw PII values are never written; only truncated sha256 digests.
"""

from __future__ import annotations

import os

import argparse
import hashlib
import json
import sys
import time
from collections import Counter
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Iterator, Mapping, Sequence

import pyarrow.parquet as pq

REPO = Path(os.environ.get("RADS_PIPELINE_ROOT",
                    str(Path(__file__).resolve().parents[1])))
sys.path.insert(0, str(REPO / "src"))

from national_agent.phase25.privacy_review import (  # noqa: E402
    NAME_LABEL_RE,
    PERSISTED_TEXT_COLUMNS,
    _independent_findings,
    _join_residual_class,
)

ROOT = Path(os.environ.get("RADS_PROJECT_ROOT",
                    str(Path(__file__).resolve().parents[4])))
OLD_STAGING = ROOT / "_phase26_quality_closure" / ".overlay_rc2.staging-20261202T113333240926Z"
NEW_OVERLAY = ROOT / "_phase26_recovery_v2" / "overlay" / "rads_phase2_overlay_v2"
SOURCE_PARTS = ROOT / "warehouse" / "phase2_candidate" / "staging" / "phase2-history-v1" / "standard_observations"

PRIVACY_VERSION = "phase2-privacy-v0.2.2-candidate"
OUT_DIR = ROOT / "_phase4_semantic_delivery" / "privacy"


def utcnow() -> str:
    return datetime.now(timezone.utc).isoformat()


def value_digest(value: str) -> str:
    return hashlib.sha256(value.encode("utf-8")).hexdigest()[:16]


def case_id(prefix: str, seq: int) -> str:
    return f"{prefix}-{seq:06d}"


def _log(event: str, **fields: Any) -> None:
    print(json.dumps({"event": event, "at": utcnow(), **fields}, ensure_ascii=False), flush=True)


def _part_files(directory: Path) -> list[Path]:
    files = sorted(directory.glob("part-*.parquet"))
    if not files:
        raise SystemExit(f"no parts under {directory}")
    return files


def scan_partition(directory: Path, tag: str, output: Path, max_parts: int | None = None) -> dict[str, Any]:
    files = _part_files(directory)
    if max_parts:
        files = files[:max_parts]
    output.mkdir(parents=True, exist_ok=True)
    cases_path = output / f"{tag}_cases.jsonl"
    summary_path = output / f"{tag}_summary.json"
    heartbeat_path = output / f"{tag}_heartbeat.json"
    columns = ["message_id", "privacy_version", *PERSISTED_TEXT_COLUMNS]
    seq = 0
    counters: Counter[str] = Counter()
    records_cases = 0
    t0 = time.time()
    with cases_path.open("w", encoding="utf-8") as cases:
        for index, path in enumerate(files):
            parquet = pq.ParquetFile(path)
            available = set(parquet.schema_arrow.names)
            cols = [name for name in columns if name in available]
            for batch in parquet.iter_batches(batch_size=2048, columns=cols, use_threads=False):
                for row in batch.to_pylist():
                    counters["rows"] += 1
                    texts = [str(row.get(name) or "") for name in PERSISTED_TEXT_COLUMNS]
                    per_column: list[tuple[str, str, str]] = []  # (column, category, value)
                    for column, text in zip(PERSISTED_TEXT_COLUMNS, texts):
                        if not text:
                            continue
                        for category, value in _independent_findings(text):
                            per_column.append((column, category, value))
                    joined_text = "\n".join(texts)
                    joined = _independent_findings(joined_text) if joined_text else []
                    per_column_values = {value for _, _, value in per_column}
                    residual_values = [
                        (category, value) for category, value in joined
                        if value in joined_text and value not in per_column_values
                    ]
                    if residual_values:
                        counters["residual_values_total"] += len(residual_values)
                        by_category = Counter(category for category, _ in residual_values)
                        for category, count in by_category.items():
                            counters[f"residual_values_{category}"] += count
                    if per_column:
                        counters["rows_single_column"] += 1
                        by_category: dict[str, list[dict[str, str]]] = {}
                        for column, category, value in per_column:
                            by_category.setdefault(column, []).append(
                                {"category": category, "value_digest": value_digest(value)}
                            )
                            counters[f"values_single_column_{category}"] += 1
                        seq += 1
                        cases.write(json.dumps({
                            "issue_id": case_id(f"PRI-{tag}-LEAK", seq),
                            "message_id": row.get("message_id"),
                            "issue_type": "single_column_leak",
                            "fields": list(by_category),
                            "findings": by_category,
                            "privacy_version": row.get("privacy_version") or PRIVACY_VERSION,
                            "part": path.name,
                        }, ensure_ascii=False) + "\n")
                        records_cases += 1
                    elif residual_values:
                        counters["rows_join_artifact_only"] += 1
                        non_text_texts: list[str] = []
                        classes: dict[str, list[dict[str, str]]] = {}
                        for category, value in residual_values:
                            cls = _join_residual_class(value, per_column_values, texts, non_text_texts)
                            counters[f"values_{cls}"] += 1
                            classes.setdefault(cls, []).append(
                                {"category": category, "value_digest": value_digest(value)}
                            )
                        seq += 1
                        cases.write(json.dumps({
                            "issue_id": case_id(f"PRI-{tag}-JOIN", seq),
                            "message_id": row.get("message_id"),
                            "issue_type": "join_concat_artifact",
                            "classes": classes,
                            "privacy_version": row.get("privacy_version") or PRIVACY_VERSION,
                            "part": path.name,
                        }, ensure_ascii=False) + "\n")
                        records_cases += 1
            parquet.close()
            heartbeat_path.write_text(json.dumps({
                "tag": tag, "parts_done": index + 1, "parts_total": len(files),
                "rows": counters["rows"], "cases": records_cases,
                "elapsed_seconds": round(time.time() - t0, 1), "updated_at": utcnow(),
            }, ensure_ascii=False), encoding="utf-8")
            if (index + 1) % 100 == 0 or index + 1 == len(files):
                _log("partition_progress", tag=tag, parts=index + 1, parts_total=len(files),
                     rows=counters["rows"], cases=records_cases,
                     elapsed_seconds=round(time.time() - t0, 1))
    summary = {
        "tag": tag,
        "directory": str(directory),
        "parts_scanned": len(files),
        "rows_scanned": counters.pop("rows"),
        "case_records": records_cases,
        "counters": dict(sorted(counters.items())),
        "elapsed_seconds": round(time.time() - t0, 1),
        "finished_at": utcnow(),
        "raw_values_logged": False,
        "join_scope": list(PERSISTED_TEXT_COLUMNS),
    }
    summary_path.write_text(json.dumps(summary, ensure_ascii=False, indent=1), encoding="utf-8")
    return summary


def _source_stream(files: Sequence[Path]) -> Iterator[dict[str, Any]]:
    for path in files:
        parquet = pq.ParquetFile(path)
        for batch in parquet.iter_batches(
            batch_size=2048,
            columns=["message_id", "title", "content", "reply", "is_current", "valid_for_text_analysis"],
            use_threads=False,
        ):
            for row in batch.to_pylist():
                if not row.get("is_current") or not row.get("valid_for_text_analysis"):
                    continue
                yield row
        parquet.close()


def _overlay_stream(files: Sequence[Path]) -> Iterator[dict[str, Any]]:
    for path in files:
        parquet = pq.ParquetFile(path)
        for batch in parquet.iter_batches(batch_size=2048, use_threads=False):
            for row in batch.to_pylist():
                yield row
        parquet.close()


def _serialised(row: Mapping[str, Any]) -> str:
    return "\n".join(value for value in row.values() if isinstance(value, str))


def source_merge(output: Path) -> dict[str, Any]:
    output.mkdir(parents=True, exist_ok=True)
    residual_path = output / "join_residual_cases.jsonl"
    name_path = output / "name_residual_cases.jsonl"
    summary_path = output / "source_merge_summary.json"
    heartbeat_path = output / "source_merge_heartbeat.json"
    source_files = _part_files(SOURCE_PARTS)
    overlay_files = _part_files(NEW_OVERLAY)
    counters: Counter[str] = Counter()
    residual_categories: Counter[str] = Counter()
    record_classes_total: Counter[str] = Counter()
    seq = 0
    name_seq = 0
    t0 = time.time()
    with residual_path.open("w", encoding="utf-8") as residual_cases, name_path.open("w", encoding="utf-8") as name_cases:
        source_iter = _source_stream(source_files)
        overlay_iter = _overlay_stream(overlay_files)
        while True:
            try:
                source_row = next(source_iter)
            except StopIteration:
                break
            overlay_row = next(overlay_iter, None)
            if overlay_row is None:
                raise SystemExit("overlay stream exhausted before source stream")
            if source_row.get("message_id") != overlay_row.get("message_id"):
                raise SystemExit(
                    f"stream misalignment: {source_row.get('message_id')} != {overlay_row.get('message_id')}"
                )
            counters["rows"] += 1
            raw_text = "\n".join(str(source_row.get(name) or "") for name in ("title", "content", "reply"))
            raw_findings = _independent_findings(raw_text) if raw_text else []
            serialised = _serialised(overlay_row)
            residual = [(category, value) for category, value in raw_findings if value in serialised]
            repeated = [
                (category, value) for category, value in raw_findings
                if category == "name" and value in serialised
                and raw_text.count(value) > serialised.count(value)
            ]
            if residual:
                counters["records_with_residual_high_confidence_pii"] += 1
                per_column: list[tuple[str, str, str]] = []
                texts = [str(overlay_row.get(name) or "") for name in PERSISTED_TEXT_COLUMNS]
                for column, text in zip(PERSISTED_TEXT_COLUMNS, texts):
                    if not text:
                        continue
                    for category, value in _independent_findings(text):
                        per_column.append((column, category, value))
                if per_column:
                    counters["persisted_records_with_independent_pii_signals"] += 1
                persisted_values = {value for _, _, value in per_column}
                non_text_texts = [
                    str(value) for name, value in overlay_row.items()
                    if name not in PERSISTED_TEXT_COLUMNS and isinstance(value, str)
                ]
                classes: dict[str, list[dict[str, Any]]] = {}
                record_classes: set[str] = set()
                for category, value in residual:
                    cls = _join_residual_class(value, persisted_values, texts, non_text_texts)
                    counters[f"join_residual_values_{cls}"] += 1
                    record_classes.add(cls)
                    residual_categories[category] += 1
                    classes.setdefault(cls, []).append(
                        {"category": category, "value_digest": value_digest(value)}
                    )
                for cls in record_classes:
                    counters[f"join_residual_records_{cls}"] += 1
                    record_classes_total[cls] += 1
                seq += 1
                residual_cases.write(json.dumps({
                    "issue_id": case_id("PRI-join", seq),
                    "message_id": overlay_row.get("message_id"),
                    "issue_type": "join_residual",
                    "classes": classes,
                    "privacy_version": overlay_row.get("privacy_version"),
                }, ensure_ascii=False) + "\n")
            if repeated:
                counters["records_with_repeated_name_residual"] += 1
                name_seq += 1
                name_cases.write(json.dumps({
                    "issue_id": case_id("PRI-name", name_seq),
                    "message_id": overlay_row.get("message_id"),
                    "issue_type": "repeated_name_heuristic",
                    "findings": [
                        {"category": category, "value_digest": value_digest(value),
                         "raw_count": raw_text.count(value), "masked_count": serialised.count(value)}
                        for category, value in repeated
                    ],
                    "privacy_version": overlay_row.get("privacy_version"),
                }, ensure_ascii=False) + "\n")
            if counters["rows"] % 200000 == 0:
                heartbeat_path.write_text(json.dumps({
                    "rows": counters["rows"], "residual_records": seq, "name_records": name_seq,
                    "elapsed_seconds": round(time.time() - t0, 1), "updated_at": utcnow(),
                }, ensure_ascii=False), encoding="utf-8")
                _log("source_merge_progress", rows=counters["rows"], residual_records=seq,
                     name_records=name_seq, elapsed_seconds=round(time.time() - t0, 1))
    summary = {
        "rows_aligned": counters.pop("rows"),
        "records_with_residual_high_confidence_pii": counters["records_with_residual_high_confidence_pii"],
        "persisted_records_with_independent_pii_signals": counters["persisted_records_with_independent_pii_signals"],
        "join_residual_values_total": sum(v for k, v in counters.items() if k.startswith("join_residual_values_")),
        "join_residual_counts": dict(sorted((k, v) for k, v in counters.items() if k.startswith("join_residual_"))),
        "residual_by_category": dict(sorted(residual_categories.items())),
        "records_with_repeated_name_residual": counters["records_with_repeated_name_residual"],
        "elapsed_seconds": round(time.time() - t0, 1),
        "finished_at": utcnow(),
        "raw_values_logged": False,
    }
    summary_path.write_text(json.dumps(summary, ensure_ascii=False, indent=1), encoding="utf-8")
    return summary


def verify_ids(ids_path: Path, output: Path) -> dict[str, Any]:
    ids = {line.strip() for line in ids_path.read_text(encoding="utf-8").splitlines() if line.strip()}
    output.mkdir(parents=True, exist_ok=True)
    result_path = output / "verify_ids_result.json"
    found: dict[str, dict[str, Any]] = {}
    files = _part_files(NEW_OVERLAY)
    columns = ["message_id", "privacy_version", *PERSISTED_TEXT_COLUMNS]
    for path in files:
        parquet = pq.ParquetFile(path)
        available = set(parquet.schema_arrow.names)
        cols = [name for name in columns if name in available]
        for batch in parquet.iter_batches(batch_size=4096, columns=cols, use_threads=False):
            for row in batch.to_pylist():
                message_id = row.get("message_id")
                if message_id not in ids:
                    continue
                texts = [str(row.get(name) or "") for name in PERSISTED_TEXT_COLUMNS]
                per_column = []
                for column, text in zip(PERSISTED_TEXT_COLUMNS, texts):
                    if not text:
                        continue
                    for category, value in _independent_findings(text):
                        per_column.append({"column": column, "category": category,
                                           "value_digest": value_digest(value)})
                joined = _independent_findings("\n".join(texts))
                found[message_id] = {
                    "per_column_findings": per_column,
                    "joined_findings": len(joined),
                    "privacy_version": row.get("privacy_version"),
                    "part": path.name,
                }
        parquet.close()
    missing = sorted(ids - set(found))
    with_signals = sorted(key for key, value in found.items() if value["per_column_findings"])
    result = {
        "requested": len(ids),
        "found": len(found),
        "missing": missing[:200],
        "missing_count": len(missing),
        "rows_with_per_column_findings": with_signals[:200],
        "rows_with_per_column_findings_count": len(with_signals),
        "finished_at": utcnow(),
        "raw_values_logged": False,
    }
    result_path.write_text(json.dumps(result, ensure_ascii=False, indent=1), encoding="utf-8")
    return result


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest="command", required=True)

    p_part = sub.add_parser("partition")
    p_part.add_argument("--directory", required=True, choices=["old", "new"])
    p_part.add_argument("--tag", required=True)
    p_part.add_argument("--max-parts", type=int, default=None)
    p_part.add_argument("--output", default=str(OUT_DIR / "case_scan"))

    p_merge = sub.add_parser("source_merge")
    p_merge.add_argument("--output", default=str(OUT_DIR / "case_scan"))

    p_verify = sub.add_parser("verify_ids")
    p_verify.add_argument("--ids", required=True)
    p_verify.add_argument("--output", default=str(OUT_DIR / "case_scan"))

    args = parser.parse_args(argv)
    if args.command == "partition":
        directory = OLD_STAGING if args.directory == "old" else NEW_OVERLAY
        summary = scan_partition(directory, args.tag, Path(args.output), args.max_parts)
        _log("partition_done", **{key: summary[key] for key in ("tag", "rows_scanned", "case_records")})
    elif args.command == "source_merge":
        summary = source_merge(Path(args.output))
        _log("source_merge_done", **{key: summary[key] for key in (
            "rows_aligned", "records_with_residual_high_confidence_pii",
            "records_with_repeated_name_residual")})
    else:
        result = verify_ids(Path(args.ids), Path(args.output))
        _log("verify_done", **{key: result[key] for key in ("requested", "found", "rows_with_per_column_findings_count")})
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
