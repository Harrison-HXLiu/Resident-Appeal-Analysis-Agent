"""Streaming stratified weak-label pilot and leakage-safe grouped splits."""
from __future__ import annotations

from collections import Counter, defaultdict
from dataclasses import dataclass
from datetime import date, datetime
from pathlib import Path
from typing import Any, Iterable, Sequence
import hashlib
import heapq
import json
import math

import pandas as pd

from ..privacy.redaction import redact_text
from .rules import RuleClassifier
from .taxonomy import Taxonomy

REQUIRED_COLUMNS = ("message_id", "title", "body", "is_current")


class DatasetError(ValueError):
    pass


@dataclass(frozen=True)
class SplitConfig:
    target_rows: int = 2500
    max_candidates: int = 3000
    review_candidates: int = 400
    max_per_stratum: int = 100
    seed: int = 20261201
    train_fraction: float = 0.70
    validation_fraction: float = 0.15
    audit_date: date = date(2026, 12, 1)

    def validate(self) -> None:
        if not 2000 <= self.target_rows <= 3000:
            raise DatasetError("target_rows must be between 2000 and 3000")
        if not self.target_rows <= self.max_candidates <= 3000:
            raise DatasetError("max_candidates must cover target_rows and be <=3000")
        if not 300 <= self.review_candidates <= 500:
            raise DatasetError("review_candidates must be between 300 and 500")
        if self.review_candidates >= self.target_rows:
            raise DatasetError("review set must be smaller than pilot")
        if self.train_fraction + self.validation_fraction >= 1:
            raise DatasetError("invalid split fractions")


def input_scope_for_path(input_root: str | Path) -> str:
    """Stable evidence scope shared by dataset, training, and benchmarks."""
    path = Path(input_root)
    parts = tuple(part.lower() for part in path.parts)
    if "pipeline" in parts and "sample" in parts:
        return "pipeline_sample"
    normalized = path.as_posix().rstrip("/").lower()
    if normalized.endswith("warehouse/silver/messages") or normalized.endswith("warehouse/silver/messages/**"):
        return "pipeline_full"
    return "silver"


def discover_parquet(input_root: str | Path) -> list[Path]:
    root = Path(input_root)
    if root.is_file() and root.suffix == ".parquet":
        return [root]
    if not root.exists():
        raise DatasetError(f"silver parquet input does not exist: {root}")
    return sorted(root.glob("**/*.parquet"))


def _stable_priority(message_id: str, seed: int) -> float:
    digest = hashlib.sha256(f"{seed}:{message_id}".encode("utf-8")).digest()
    return int.from_bytes(digest[:8], "big") / 2**64


def _quarter(value: Any) -> str:
    if value is None or (isinstance(value, float) and math.isnan(value)):
        return "unknown"
    try:
        date = pd.Timestamp(value)
        return f"{date.year}Q{date.quarter}"
    except Exception:
        return "unknown"


def _has_future_flag(value: Any) -> bool:
    if value is None:
        return False
    if isinstance(value, str):
        return "future_message_date" in value
    if isinstance(value, (list, tuple, set)):
        return any(_has_future_flag(item) for item in value)
    try:
        return _has_future_flag(value.tolist())
    except AttributeError:
        return False


def _is_future_date(value: Any, audit_date: date) -> bool:
    if value is None or (isinstance(value, float) and math.isnan(value)):
        return False
    try:
        timestamp = pd.Timestamp(value)
        if pd.isna(timestamp):
            return False
        return timestamp.date() > audit_date
    except Exception:
        return False


def _redact(value: Any, limit: int = 2000) -> str:
    return redact_text(None if value is None else str(value), limit=limit).text


def stream_sample(
    parquet_paths: Sequence[Path],
    taxonomy: Taxonomy,
    config: SplitConfig = SplitConfig(),
    columns: Sequence[str] = (
        "record_id", "message_id", "source_observation_id", "platform_key",
        "source_city_code", "source_city_name", "message_date", "title", "body",
        "department", "raw_category", "content_hash", "identity_key", "version_no",
        "dedupe_reason", "is_current", "quality_flags",
    ),
) -> tuple[pd.DataFrame, dict[str, Any]]:
    """Priority-reservoir sample by city/platform/weak-label/quarter.

    Memory is bounded by number_of_strata * max_per_stratum plus Arrow batches.
    Raw text never enters evidence manifests; release text is locally redacted.
    """
    import pyarrow.parquet as pq

    config.validate()
    classifier = RuleClassifier(taxonomy, "B")
    heaps: dict[tuple[str, str, str, str], list[tuple[float, int, dict[str, Any]]]] = defaultdict(list)
    global_heap: list[tuple[float, int, dict[str, Any]]] = []
    sequence = 0
    scanned = 0
    nonempty = 0
    skipped_noncurrent = 0
    skipped_future_dates = 0
    strict_current_errors = 0
    duplicate_content_in_sample = 0
    files_scanned = 0
    for path in parquet_paths:
        parquet = pq.ParquetFile(path)
        missing = set(REQUIRED_COLUMNS) - set(parquet.schema_arrow.names)
        if missing:
            raise DatasetError(f"{path} missing required columns: {sorted(missing)}")
        available = [column for column in columns if column in parquet.schema_arrow.names]
        files_scanned += 1
        for batch in parquet.iter_batches(batch_size=2048, columns=available, use_threads=True):
            for row in batch.to_pylist():
                scanned += 1
                if row.get("is_current") is False:
                    skipped_noncurrent += 1
                    continue
                if row.get("is_current") is not True:
                    strict_current_errors += 1
                    raise DatasetError(
                        f"strict is_current validation failed in {path} at message_id={row.get('message_id')!r}: "
                        f"expected True, got {row.get('is_current')!r}"
                    )
                if _is_future_date(row.get("message_date"), config.audit_date) or _has_future_flag(row.get("quality_flags")):
                    skipped_future_dates += 1
                    continue
                result = classifier.classify(row.get("title"), row.get("body"))
                if result.classification_status == "unclassified":
                    continue
                nonempty += 1
                message_id = str(row.get("message_id") or f"missing:{sequence}")
                priority = _stable_priority(message_id, config.seed)
                stratum = (
                    str(row.get("source_city_code") or "unknown"),
                    str(row.get("platform_key") or "unknown"),
                    str(result.label_id),
                    _quarter(row.get("message_date")),
                )
                content_hash = str(row.get("content_hash") or hashlib.sha256(
                    f"{row.get('title') or ''}\n{row.get('body') or ''}".encode("utf-8")
                ).hexdigest()[:24])
                identity_key = str(row.get("identity_key") or content_hash)
                item = {
                    "record_id": row.get("record_id"), "message_id": row.get("message_id"),
                    "source_observation_id": row.get("source_observation_id"),
                    "platform_key": row.get("platform_key"), "source_city_code": row.get("source_city_code"),
                    "source_city_name": row.get("source_city_name"), "message_date": row.get("message_date"),
                    "department": row.get("department"), "raw_category": row.get("raw_category"),
                    "content_hash": content_hash, "identity_key": identity_key,
                    "version_no": row.get("version_no"), "dedupe_reason": row.get("dedupe_reason"),
                    "weak_label_id": result.label_id, "weak_label_name": result.label_name,
                    "weak_label_score": result.score, "rule_model_version": result.model_version,
                    "taxonomy_version": taxonomy.version, "review_status": "pending_review",
                    "is_gold": False, "weak_label_only": True,
                    "_title_raw": row.get("title"), "_body_raw": row.get("body"),
                    "sampling_priority": priority, "sample_sequence": sequence,
                }
                heap = heaps[stratum]
                entry = (priority, sequence, item)
                if len(heap) < config.max_per_stratum:
                    heapq.heappush(heap, entry)
                elif priority > heap[0][0]:
                    heapq.heapreplace(heap, entry)
                if len(global_heap) < config.max_candidates:
                    heapq.heappush(global_heap, entry)
                elif priority > global_heap[0][0]:
                    heapq.heapreplace(global_heap, entry)
                sequence += 1
    combined = [entry for heap in heaps.values() for entry in heap]
    combined.sort(key=lambda entry: (entry[0], entry[1]))
    selected: list[dict[str, Any]] = []
    seen_content: set[str] = set()
    seen_sequence: set[int] = set()
    # Fill from a global priority reservoir when stratum caps leave too few rows.
    fill_entries = sorted(global_heap, key=lambda entry: (entry[0], entry[1]))
    for _, _, item in combined + fill_entries:
        if item["sample_sequence"] in seen_sequence:
            continue
        seen_sequence.add(item["sample_sequence"])
        if item["content_hash"] in seen_content:
            duplicate_content_in_sample += 1
            continue
        seen_content.add(item["content_hash"])
        selected.append(item)
        if len(selected) >= config.max_candidates:
            break
    if not selected:
        raise DatasetError("no non-empty weakly labeled rows available")
    frame = pd.DataFrame(selected).drop(columns=["sampling_priority", "sample_sequence"])
    # Redact only retained rows; raw temporary columns never enter the release.
    frame["title_redacted"] = frame["_title_raw"].map(lambda value: _redact(value, 300))
    frame["body_redacted"] = frame["_body_raw"].map(lambda value: _redact(value, 2000))
    frame = frame.drop(columns=["_title_raw", "_body_raw"])
    manifest = {
        "status": "sampled" if len(frame) >= config.target_rows else "insufficient_rows_pending_pipeline",
        "input_parquet_files": files_scanned,
        "rows_scanned": scanned,
        "skipped_noncurrent_versions": skipped_noncurrent,
        "skipped_future_dates": skipped_future_dates,
        "audit_date": config.audit_date.isoformat(),
        "strict_current_errors": strict_current_errors,
        "strict_current_policy": "is_current must be explicitly True; False skipped; missing column or Null is an error",
        "nonempty_weak_labeled_rows": nonempty,
        "candidate_rows_after_content_dedupe": len(frame),
        "target_rows": config.target_rows,
        "duplicate_content_removed": duplicate_content_in_sample,
        "strata_count": len(heaps),
        "sampling_method": "SHA256 priority reservoir by city/platform/weak_label/quarter with global fill reservoir; content_hash dedupe",
        "seed": config.seed,
        "max_per_stratum": config.max_per_stratum,
        "weak_label_only": True,
        "is_gold": False,
        "review_status": "pending_review",
        "raw_text_in_evidence": False,
        "release_text_redacted": True,
    }
    return frame, manifest


def grouped_split(frame: pd.DataFrame, config: SplitConfig = SplitConfig()) -> tuple[dict[str, pd.DataFrame], dict[str, Any]]:
    """Reserve independent review candidates, then split by identity group."""
    config.validate()
    if frame.empty:
        raise DatasetError("cannot split empty frame")
    if "identity_key" not in frame or "content_hash" not in frame:
        raise DatasetError("identity_key and content_hash are required for leakage-safe split")
    work = frame.copy()
    work["_priority"] = work["message_id"].map(lambda value: _stable_priority(str(value), config.seed))
    groups = _identity_content_groups(work)
    ordered_groups = sorted(groups.items(), key=lambda item: min(work.loc[item[1], "_priority"]))
    review_indices: set[int] = set()
    skipped_oversized_groups = 0
    for _, indices in ordered_groups:
        if len(review_indices) >= config.review_candidates:
            break
        if len(review_indices) + len(indices) > 500:
            skipped_oversized_groups += 1
            continue
        review_indices.update(indices)
    if not 300 <= len(review_indices) <= 500:
        raise DatasetError(
            f"cannot reserve 300-500 whole review rows without identity/content leakage; got {len(review_indices)}"
        )
    review = work.loc[sorted(review_indices)].drop(columns=["_priority"]).copy()
    # The independent review candidate set is not a test gold set and is never trained on.
    remaining = work.loc[~work.index.isin(review_indices)].drop(columns=["_priority"]).copy()
    train_indices: list[int] = []
    validation_indices: list[int] = []
    test_indices: list[int] = []
    for group_key, indices in groups.items():
        if any(index in review_indices for index in indices):
            continue
        priority = _stable_priority(str(group_key), config.seed + 1)
        if priority < config.train_fraction:
            train_indices.extend(indices)
        elif priority < config.train_fraction + config.validation_fraction:
            validation_indices.extend(indices)
        else:
            test_indices.extend(indices)
    splits = {
        "train": remaining.loc[train_indices].copy(),
        "validation": remaining.loc[validation_indices].copy(),
        "test": remaining.loc[test_indices].copy(),
        "review_candidates": review,
    }
    split_sets = {name: set(item["identity_key"].astype(str)) for name, item in splits.items()}
    names = list(split_sets)
    overlaps = {
        f"{left}__{right}": len(split_sets[left] & split_sets[right])
        for index, left in enumerate(names) for right in names[index + 1:]
    }
    if any(overlaps.values()):
        raise DatasetError(f"identity group leakage detected: {overlaps}")
    manifest = {
        "rows": {name: len(item) for name, item in splits.items()},
        "review_candidates_actual_rows": len(review),
        "review_candidates_limit": 500,
        "review_oversized_groups_skipped": skipped_oversized_groups,
        "identity_groups": {name: len(split_sets[name]) for name, item in splits.items()},
        "identity_group_overlaps": overlaps,
        "content_hash_overlap_check": _content_overlap(splits),
        "split_method": "independent review reservation + SHA256 group assignment",
        "review_candidates_status": "pending_review",
        "review_candidates_is_gold": False,
        "all_weak_labels_is_gold": False,
        "accuracy_claim_permitted": False,
    }
    return splits, manifest


def _identity_content_groups(frame: pd.DataFrame) -> dict[str, list[int]]:
    """Union rows sharing either identity_key or content_hash before splitting."""
    parent = list(range(len(frame)))

    def find(index: int) -> int:
        while parent[index] != index:
            parent[index] = parent[parent[index]]
            index = parent[index]
        return index

    def union(left: int, right: int) -> None:
        left_root, right_root = find(left), find(right)
        if left_root != right_root:
            parent[right_root] = left_root

    first_identity: dict[str, int] = {}
    first_content: dict[str, int] = {}
    for position, (_, row) in enumerate(frame.iterrows()):
        identity = str(row["identity_key"])
        content = str(row["content_hash"])
        if identity in first_identity:
            union(position, first_identity[identity])
        else:
            first_identity[identity] = position
        if content in first_content:
            union(position, first_content[content])
        else:
            first_content[content] = position
    grouped: dict[int, list[int]] = defaultdict(list)
    index_labels = list(frame.index)
    for position, index in enumerate(index_labels):
        grouped[find(position)].append(index)
    return {f"group:{root:012d}": indices for root, indices in grouped.items()}


def _content_overlap(splits: dict[str, pd.DataFrame]) -> dict[str, int]:
    sets = {name: set(item["content_hash"].astype(str)) for name, item in splits.items()}
    names = list(sets)
    return {
        f"{left}__{right}": len(sets[left] & sets[right])
        for index, left in enumerate(names) for right in names[index + 1:]
    }


def validate_training_frame(frame: pd.DataFrame) -> None:
    """Reject pilot_all/test/review inputs before weak-label training."""
    if "split" not in frame.columns:
        raise DatasetError("training input must contain an explicit split column")
    split_values = set(frame["split"].dropna().astype(str))
    if split_values != {"train"}:
        raise DatasetError(f"training input must contain only split=train rows; got {sorted(split_values)}")


def write_pilot_release(
    splits: dict[str, pd.DataFrame],
    manifest: dict[str, Any],
    output_dir: str | Path,
) -> dict[str, Any]:
    target = Path(output_dir)
    target.mkdir(parents=True, exist_ok=True)
    files: dict[str, Any] = {}
    for name, frame in splits.items():
        path = target / f"{name}.parquet"
        output_frame = frame.assign(split=name)
        output_frame.to_parquet(path, index=False)
        files[name] = {
            "path": str(path), "rows": len(frame),
            "sha256": hashlib.sha256(path.read_bytes()).hexdigest(),
            "bytes": path.stat().st_size,
        }
    combined = pd.concat([frame.assign(split=name) for name, frame in splits.items()], ignore_index=True)
    combined.to_parquet(target / "pilot_all.parquet", index=False)
    all_path = target / "pilot_all.parquet"
    files["pilot_all"] = {
        "path": str(all_path), "rows": len(combined),
        "sha256": hashlib.sha256(all_path.read_bytes()).hexdigest(), "bytes": all_path.stat().st_size,
    }
    result = {**manifest, "files": files, "generated_at": datetime.now().astimezone().isoformat()}
    (target / "split_manifest.json").write_text(json.dumps(result, ensure_ascii=False, indent=2), encoding="utf-8")
    return result


def benchmark_rules(
    parquet_paths: Sequence[Path],
    taxonomy: Taxonomy,
    sizes: Sequence[int] = (10000, 100000),
    output_dir: str | Path | None = None,
    rule: str = "B",
) -> dict[str, Any]:
    """Measure real silver-data throughput; no synthetic data or accuracy claim."""
    from .benchmark import measure_real_throughput

    return measure_real_throughput(parquet_paths, taxonomy, sizes=sizes, output_dir=output_dir, rule=rule)
