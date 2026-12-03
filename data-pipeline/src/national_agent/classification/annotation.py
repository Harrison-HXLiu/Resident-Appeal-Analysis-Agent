"""Leakage-safe annotation release built only from the RC2 overlay contract.

The release keeps masked resident text in a controlled local directory. Public
evidence receives counts, hashes and aggregate checks only. Nothing here
creates manual approvals: every annotation row starts as ``pending``.
"""
from __future__ import annotations

from collections import Counter, defaultdict
from dataclasses import dataclass
from datetime import date, datetime, timezone
from pathlib import Path
from typing import Any, Iterable, Mapping, Sequence
import hashlib
import heapq
import json
import math
import re
import sys

import pandas as pd
import yaml

from .rules import RuleClassifier
from .taxonomy import Taxonomy

ANNOTATION_SCHEMA_VERSION = "annotation-release-1.0.0"
ANNOTATION_TABLE_VERSION = "annotation-table-1.0.0"
MODEL_INPUT_VERSION = "title-content-v1"
SIMHASH_MAX_HAMMING = 3
NEAR_DUP_MIN_JACCARD = 0.85
OVERLAY_COLUMNS = (
    "message_id", "content_hash", "title_masked", "content_masked", "city_code",
    "post_date", "ctype_raw", "schema_version", "cleaning_version", "classification_status",
    "reply_masked", "privacy_version", "classification_input_hash", "source_content_hash",
    "privacy_status",
)
OVERLAY_REQUIRED = tuple(OVERLAY_COLUMNS)

SPLITS = ("dev", "validation", "golden_candidate", "review_candidates", "low_frequency_supplement")
LEGACY_ROLE = "legacy_pilot_reused"
CROSS_CITY_ROLE = "cross_city_generalization"
CROSS_TIME_ROLE = "cross_time_generalization"
AMBIGUITY_ROLE = "ambiguity_or_rejection_candidate"
LOW_FREQUENCY_ROLE = "low_frequency_l2_candidate"


class AnnotationError(ValueError):
    pass


@dataclass(frozen=True)
class AnnotationBuildConfig:
    dev_rows: int = 3000
    validation_rows: int = 750
    golden_rows: int = 1600
    review_rows: int = 400
    low_frequency_rows: int = 500
    ambiguity_rows: int = 200
    cross_city_rows: int = 400
    cross_time_rows: int = 400
    seed: int = 20261203
    max_text_chars: int = 4000
    max_per_stratum: int = 1
    holdout_city_count: int = 6
    holdout_quarter: str = "2024Q3"
    min_holdout_city_rows: int = 20000
    buffer_multiplier: float = 1.5
    min_margin: float = 0.08

    def validate(self) -> None:
        values = {
            "dev_rows": self.dev_rows, "validation_rows": self.validation_rows,
            "golden_rows": self.golden_rows, "review_rows": self.review_rows,
            "low_frequency_rows": self.low_frequency_rows, "ambiguity_rows": self.ambiguity_rows,
            "cross_city_rows": self.cross_city_rows, "cross_time_rows": self.cross_time_rows,
        }
        if any(value < 0 for value in values.values()):
            raise AnnotationError("annotation row counts must be non-negative")
        if self.dev_rows < 1 or self.validation_rows < 1 or self.golden_rows < 1:
            raise AnnotationError("dev, validation and golden candidate rows must be positive")
        if self.review_rows > 500:
            raise AnnotationError("review candidates cannot exceed the historical 500-row ceiling")
        if self.buffer_multiplier < 1.0:
            raise AnnotationError("buffer_multiplier must be >= 1")
        if not 0 <= self.min_margin <= 1:
            raise AnnotationError("min_margin must be within [0, 1]")

    def pool_targets(self) -> dict[str, int]:
        factor = self.buffer_multiplier

        def sized(target: int, minimum_extra: int) -> int:
            if target <= 0:
                return 0
            return max(target + minimum_extra, int(math.ceil(target * factor)))

        return {
            "dev": sized(self.dev_rows, 1200),
            "validation": sized(self.validation_rows, 300),
            "golden": sized(self.golden_rows, 600),
            "low_frequency": sized(self.low_frequency_rows, 250),
            "cross_city": sized(self.cross_city_rows, 150),
            "cross_time": sized(self.cross_time_rows, 150),
            "ambiguity": sized(self.ambiguity_rows, 200),
        }


def _stable_priority(key: str, seed: int) -> float:
    digest = hashlib.sha256(f"{seed}:{key}".encode("utf-8")).digest()
    return int.from_bytes(digest[:8], "big") / 2**64


def _quarter(value: Any) -> str:
    if value is None:
        return "unknown"
    try:
        timestamp = pd.Timestamp(value)
        if pd.isna(timestamp):
            return "unknown"
        return f"{timestamp.year}Q{timestamp.quarter}"
    except Exception:
        return "unknown"


def _iso_date(value: Any) -> str | None:
    if value is None:
        return None
    try:
        timestamp = pd.Timestamp(value)
        if pd.isna(timestamp):
            return None
        return timestamp.date().isoformat()
    except Exception:
        return str(value)


def _sha256_text(text: str) -> str:
    return hashlib.sha256(text.encode("utf-8")).hexdigest()


def compute_classification_input_hash(
    row: Mapping[str, Any],
    title_masked: str,
    content_masked: str,
    reply_masked: str,
) -> str:
    payload = {
        "masked_text": {"title": title_masked, "content": content_masked, "reply": reply_masked},
        "city_code": row.get("city_code"),
        "post_date": row.get("post_date"),
        "ctype_raw": row.get("ctype_raw"),
        "schema_version": row.get("schema_version"),
        "cleaning_version": row.get("cleaning_version"),
        "privacy_version": row.get("privacy_version"),
    }
    return hashlib.sha256(json.dumps(payload, ensure_ascii=False, sort_keys=True, default=str).encode("utf-8")).hexdigest()


def compute_model_input_hash(title_masked: str, content_masked: str, privacy_version: str) -> str:
    payload = {
        "title_masked": title_masked,
        "content_masked": content_masked,
        "privacy_version": privacy_version,
        "model_input_version": MODEL_INPUT_VERSION,
    }
    return hashlib.sha256(json.dumps(payload, ensure_ascii=False, sort_keys=True, default=str).encode("utf-8")).hexdigest()


def _normalize_for_duplicate(text: str) -> str:
    value = re.sub(r"\[[^\]]{0,40}已脱敏\]", "", text)
    value = re.sub(r"\s+", "", value)
    value = re.sub(r"[0-9０-９]+", "", value)
    value = re.sub(r"[^\u4e00-\u9fffA-Za-z]", "", value)
    return value


def _fnv1a64(data: bytes) -> int:
    value = 1_469_598_103_934_665_603  # FNV-1a 64-bit offset basis
    for byte in data:
        value ^= byte
        value = (value * 1099511628211) & 0xFFFFFFFFFFFFFFFF
    return value


def _simhash64(text: str) -> str:
    normalized = _normalize_for_duplicate(text)[:2000]
    if len(normalized) < 3:
        return f"{_fnv1a64(normalized.encode('utf-8')):016x}"
    shingles = [normalized[index:index + 3] for index in range(len(normalized) - 2)]
    if len(shingles) > 1200:
        step = max(1, len(shingles) // 1200)
        shingles = shingles[::step][:1200]
    vector = [0] * 64
    for shingle in shingles:
        value = _fnv1a64(shingle.encode("utf-8"))
        for bit in range(64):
            vector[bit] += 1 if value & (1 << bit) else -1
    fingerprint = 0
    for bit, weight in enumerate(vector):
        if weight > 0:
            fingerprint |= 1 << bit
    return f"{fingerprint:016x}"


def _simhash_bands(fingerprint: str) -> tuple[str, ...]:
    return tuple(f"{index}:{fingerprint[index * 4:(index + 1) * 4]}" for index in range(4))


class _Reservoir:
    def __init__(self, capacity: int) -> None:
        if capacity < 0:
            raise AnnotationError("reservoir capacity must be non-negative")
        self.capacity = capacity
        self._heap: list[tuple[float, int, dict[str, Any]]] = []

    def add(self, priority: float, sequence: int, item: dict[str, Any]) -> None:
        if self.capacity == 0:
            return
        entry = (priority, sequence, item)
        if len(self._heap) < self.capacity:
            heapq.heappush(self._heap, entry)
        elif priority > self._heap[0][0]:
            heapq.heapreplace(self._heap, entry)

    def items(self) -> list[dict[str, Any]]:
        return [item for _, _, item in sorted(self._heap, key=lambda entry: (-entry[0], entry[1]))]


class _StratifiedReservoir:
    def __init__(self, per_stratum: int, global_capacity: int) -> None:
        self.per_stratum = max(1, per_stratum)
        self._strata: dict[tuple[Any, ...], list[tuple[float, int, dict[str, Any]]]] = defaultdict(list)
        self._global = _Reservoir(global_capacity)

    def add(self, key: tuple[Any, ...], priority: float, sequence: int, item: dict[str, Any]) -> None:
        heap = self._strata[key]
        entry = (priority, sequence, item)
        if len(heap) < self.per_stratum:
            heapq.heappush(heap, entry)
        elif priority > heap[0][0]:
            heapq.heapreplace(heap, entry)
        self._global.add(priority, sequence, item)

    def items(self) -> list[dict[str, Any]]:
        by_id: dict[str, dict[str, Any]] = {}
        for heap in self._strata.values():
            for _, _, item in heap:
                by_id[item["message_id"]] = item
        for item in self._global.items():
            by_id.setdefault(item["message_id"], item)
        return sorted(by_id.values(), key=lambda item: (-item["priority"], item["sequence"]))


def load_low_frequency_targets(path: str | Path) -> list[dict[str, Any]]:
    payload = yaml.safe_load(Path(path).read_text(encoding="utf-8"))
    targets = payload.get("targets") if isinstance(payload, dict) else None
    if not isinstance(targets, list) or not targets:
        raise AnnotationError("low-frequency config must contain a non-empty targets list")
    seen: set[str] = set()
    result: list[dict[str, Any]] = []
    for item in targets:
        label_id = str(item.get("label_id") or "").strip()
        name = str(item.get("name") or "").strip()
        terms = tuple(str(term).strip() for term in item.get("terms") or () if str(term).strip())
        if not label_id or not name or not terms:
            raise AnnotationError("each low-frequency target needs label_id, name and terms")
        if label_id in seen:
            raise AnnotationError(f"duplicate low-frequency label_id: {label_id}")
        seen.add(label_id)
        result.append({"label_id": label_id, "name": name, "terms": terms})
    return result


def _overlay_files(overlay_dir: str | Path) -> list[Path]:
    root = Path(overlay_dir)
    files = sorted(root.glob("part-*.parquet"))
    if not files:
        raise AnnotationError(f"no overlay parquet parts found under {root}")
    return files


def _read_overlay_manifest(overlay_dir: str | Path) -> dict[str, Any]:
    path = Path(overlay_dir) / "manifest.json"
    if not path.is_file():
        return {}
    return json.loads(path.read_text(encoding="utf-8"))


def scan_overlay_counts(overlay_dir: str | Path, legacy_ids: set[str]) -> dict[str, Any]:
    import pyarrow.parquet as pq

    city_counts: Counter[str] = Counter()
    quarter_counts: Counter[str] = Counter()
    city_legacy: Counter[str] = Counter()
    quarter_legacy: Counter[str] = Counter()
    rows = 0
    for path in _overlay_files(overlay_dir):
        parquet = pq.ParquetFile(path)
        for batch in parquet.iter_batches(batch_size=65536, columns=["message_id", "city_code", "post_date"], use_threads=True):
            values = batch.to_pydict()
            for message_id, city_code, post_date in zip(values["message_id"], values["city_code"], values["post_date"]):
                rows += 1
                if rows % 1_000_000 == 0:
                    print(f"annotation scan counts: rows={rows}", file=sys.stderr, flush=True)
                city = str(city_code or "unknown")
                quarter = _quarter(post_date)
                city_counts[city] += 1
                quarter_counts[quarter] += 1
                if message_id in legacy_ids:
                    city_legacy[city] += 1
                    quarter_legacy[quarter] += 1
    return {
        "rows": rows, "city_counts": city_counts, "quarter_counts": quarter_counts,
        "city_legacy": city_legacy, "quarter_legacy": quarter_legacy,
    }


def choose_holdouts(counts: Mapping[str, Any], config: AnnotationBuildConfig) -> dict[str, Any]:
    city_counts: Counter[str] = counts["city_counts"]
    city_legacy: Counter[str] = counts["city_legacy"]
    quarter_counts: Counter[str] = counts["quarter_counts"]
    quarter_legacy: Counter[str] = counts["quarter_legacy"]
    candidates = [
        city for city, count in city_counts.items()
        if city != "unknown" and count >= config.min_holdout_city_rows
    ]
    candidates.sort(key=lambda city: (city_legacy.get(city, 0), _stable_priority(f"holdout-city:{city}", config.seed + 101)))
    selected: list[str] = []
    covered = 0
    for city in candidates:
        selected.append(city)
        covered += city_counts[city]
        if len(selected) >= config.holdout_city_count and covered >= config.cross_city_rows * 2:
            break
    if not selected:
        raise AnnotationError("no city has enough rows for cross-city holdout")
    quarter_floor = max(config.cross_time_rows * 2, 200)
    if quarter_counts.get(config.holdout_quarter, 0) >= quarter_floor:
        quarter = config.holdout_quarter
        quarter_mode = "configured"
    else:
        quarter_candidates = [
            item for item, count in quarter_counts.items()
            if item != "unknown" and count >= quarter_floor
        ]
        if not quarter_candidates:
            raise AnnotationError("no quarter has enough rows for cross-time holdout")
        quarter_candidates.sort(key=lambda item: (quarter_legacy.get(item, 0), _stable_priority(f"holdout-quarter:{item}", config.seed + 202)))
        quarter = quarter_candidates[0]
        quarter_mode = "auto_selected"
    return {
        "cities": selected,
        "city_rows": {city: city_counts[city] for city in selected},
        "city_legacy_rows": {city: city_legacy.get(city, 0) for city in selected},
        "quarter": quarter,
        "quarter_rows": quarter_counts.get(quarter, 0),
        "quarter_legacy_rows": quarter_legacy.get(quarter, 0),
        "quarter_mode": quarter_mode,
    }


def _load_pilot(path: str | Path | None) -> tuple[pd.DataFrame | None, dict[str, dict[str, Any]], set[str]]:
    if path is None:
        return None, {}, set()
    target = Path(path)
    if not target.is_file():
        raise AnnotationError(f"historical pilot not found: {target}")
    frame = pd.read_parquet(target)
    required = {"message_id", "split", "title_redacted", "body_redacted", "weak_label_id", "weak_label_score", "rule_model_version", "taxonomy_version", "content_hash", "source_city_name", "message_date"}
    missing = required - set(frame.columns)
    if missing:
        raise AnnotationError(f"historical pilot missing columns: {sorted(missing)}")
    if frame["message_id"].astype(str).duplicated().any():
        raise AnnotationError("historical pilot contains duplicate message_id values")
    rows = {str(row.message_id): row._asdict() for row in frame.itertuples()}
    return frame, rows, set(rows)


def _entry(
    row: Mapping[str, Any], title: str, content: str, weak: Any, priority: float,
    sequence: int, l2_hits: Sequence[str], config: AnnotationBuildConfig,
) -> dict[str, Any]:
    candidates = list(weak.candidate_labels)
    scores = [float(item["score"]) for item in candidates]
    margin = (scores[0] - scores[1]) if len(scores) > 1 else 1.0
    return {
        "message_id": str(row.get("message_id")),
        "content_hash": str(row.get("content_hash") or ""),
        "classification_input_hash": str(row.get("classification_input_hash") or ""),
        "source_content_hash": str(row.get("source_content_hash") or ""),
        "privacy_version": str(row.get("privacy_version") or ""),
        "privacy_status": str(row.get("privacy_status") or ""),
        "schema_version": str(row.get("schema_version") or ""),
        "cleaning_version": str(row.get("cleaning_version") or ""),
        "city_code": str(row.get("city_code") or "unknown"),
        "post_date": _iso_date(row.get("post_date")),
        "quarter": _quarter(row.get("post_date")),
        "ctype_raw": str(row.get("ctype_raw") or "unknown"),
        "has_reply": bool(str(row.get("reply_masked") or "").strip()),
        "weak_label_id": str(weak.label_id or "__unclassified__"),
        "weak_label_name": str(weak.label_name or "未分类"),
        "weak_score": float(weak.score),
        "weak_margin": round(float(margin), 6),
        "weak_status": str(weak.classification_status),
        "weak_ambiguous": bool(weak.classification_status == "unclassified" or margin < config.min_margin),
        "weak_rule_model_version": str(weak.model_version),
        "weak_taxonomy_version": str(weak.taxonomy_version),
        "target_l2_ids": sorted(set(l2_hits)),
        "priority": float(priority),
        "sequence": int(sequence),
        "annotation_status": "pending",
        "manual_annotation_status": "not_started",
        "is_gold": False,
        "annotation_version": "",
        "preannotation_source": "rule_b_phase3_candidate" if weak.classification_status != "unclassified" else "none",
        "preannotation_is_gold": False,
        "preannotation_review_status": "pending_review",
    }


def _scan_and_collect(
    overlay_dir: str | Path,
    taxonomy: Taxonomy,
    pilot_by_id: Mapping[str, Mapping[str, Any]],
    holdouts: Mapping[str, Any],
    targets: Sequence[Mapping[str, Any]],
    config: AnnotationBuildConfig,
) -> dict[str, Any]:
    import pyarrow.parquet as pq

    classifier = RuleClassifier(taxonomy, "B")
    holdout_cities = set(holdouts["cities"])
    holdout_quarter = str(holdouts["quarter"])
    pool_targets = config.pool_targets()
    dev = _StratifiedReservoir(config.max_per_stratum, pool_targets["dev"] * 2)
    validation = _StratifiedReservoir(config.max_per_stratum, pool_targets["validation"] * 2)
    golden = _StratifiedReservoir(config.max_per_stratum, pool_targets["golden"] * 2)
    cross_city = _StratifiedReservoir(1, pool_targets["cross_city"] * 2)
    cross_time = _StratifiedReservoir(1, pool_targets["cross_time"] * 2)
    ambiguity = _Reservoir(pool_targets["ambiguity"] * 2)
    low_freq: dict[str, _Reservoir] = {target["label_id"]: _Reservoir(80) for target in targets}
    low_freq_fallback = _Reservoir(pool_targets["low_frequency"] * 2)

    legacy_rows: dict[str, dict[str, Any]] = {}
    legacy_text_status: Counter[str] = Counter()
    legacy_date_status: Counter[str] = Counter()
    legacy_content_hashes = {str(item.get("content_hash") or "") for item in pilot_by_id.values() if item.get("content_hash")}
    weak_counts: Counter[str] = Counter()
    city_counts: Counter[str] = Counter()
    quarter_counts: Counter[str] = Counter()
    ctype_counts: Counter[str] = Counter()
    rows_scanned = 0
    sequence = 0

    for path in _overlay_files(overlay_dir):
        parquet = pq.ParquetFile(path)
        missing = set(OVERLAY_REQUIRED) - set(parquet.schema_arrow.names)
        if missing:
            raise AnnotationError(f"{path.name} missing required overlay columns: {sorted(missing)}")
        for batch in parquet.iter_batches(batch_size=4096, columns=OVERLAY_COLUMNS, use_threads=True):
            for row in batch.to_pylist():
                rows_scanned += 1
                if rows_scanned % 500_000 == 0:
                    print(
                        f"annotation scan select: rows={rows_scanned} legacy={len(legacy_rows)}",
                        file=sys.stderr, flush=True,
                    )
                message_id = str(row.get("message_id") or "")
                if not message_id:
                    continue
                title = str(row.get("title_masked") or "")
                content = str(row.get("content_masked") or "")
                if not title.strip() and not content.strip():
                    continue
                ctype = str(row.get("ctype_raw") or "unknown")
                ctype_counts[ctype] += 1
                city = str(row.get("city_code") or "unknown")
                quarter = _quarter(row.get("post_date"))
                city_counts[city] += 1
                quarter_counts[quarter] += 1
                text = f"{title}\n{content}"
                l2_hits = [
                    target["label_id"] for target in targets
                    if any(term in text for term in target["terms"])
                ]
                if message_id in pilot_by_id:
                    pilot = pilot_by_id[message_id]
                    pilot_title = str(pilot.get("title_redacted") or "")
                    pilot_body = str(pilot.get("body_redacted") or "")
                    exact = title == pilot_title and content == pilot_body
                    prefix = bool(
                        (not pilot_title or title.startswith(pilot_title))
                        and (not pilot_body or content.startswith(pilot_body))
                    )
                    status = "current_text_match" if exact else ("prefix_truncated_match" if prefix else "expired_text_rebuilt")
                    legacy_text_status[status] += 1
                    pilot_date = _iso_date(pilot.get("message_date"))
                    current_date = _iso_date(row.get("post_date"))
                    if pilot_date is None or current_date is None:
                        date_status = "unknown_null_date"
                    elif pilot_date == current_date:
                        date_status = "same_date"
                    else:
                        date_status = "date_mismatch"
                    legacy_date_status[date_status] += 1
                    weak = classifier.classify(title, content)
                    weak_counts[str(weak.label_id or "__unclassified__")] += 1
                    priority = _stable_priority(f"legacy:{message_id}", config.seed)
                    entry = _entry(row, title, content, weak, priority, sequence, l2_hits, config)
                    sequence += 1
                    legacy_rows[message_id] = {
                        **entry,
                        "title_masked": title[: config.max_text_chars],
                        "content_masked": content[: config.max_text_chars],
                        "legacy_pilot_split": str(pilot.get("split") or ""),
                        "legacy_weak_label_id": str(pilot.get("weak_label_id") or ""),
                        "legacy_weak_score": float(pilot.get("weak_label_score") or 0.0),
                        "legacy_rule_model_version": str(pilot.get("rule_model_version") or ""),
                        "legacy_taxonomy_version": str(pilot.get("taxonomy_version") or ""),
                        "legacy_pilot_content_hash": str(pilot.get("content_hash") or ""),
                        "legacy_pilot_message_date": _iso_date(pilot.get("message_date")),
                        "legacy_pilot_source_city_name": str(pilot.get("source_city_name") or ""),
                        "legacy_text_status": status,
                        "legacy_date_status": date_status,
                        "legacy_hash_present": False,
                        "legacy_input_status": "expired_text_rebuilt" if status == "expired_text_rebuilt" else "current_overlay_reused",
                    }
                    continue
                content_hash = str(row.get("content_hash") or "")
                if content_hash and content_hash in legacy_content_hashes:
                    continue
                weak = classifier.classify(title, content)
                weak_key = str(weak.label_id or "__unclassified__")
                weak_counts[weak_key] += 1
                priority = _stable_priority(f"row:{message_id}", config.seed)
                entry = _entry(row, title, content, weak, priority, sequence, l2_hits, config)
                sequence += 1
                # Holdout rows must never enter the ambiguity pool: _select_pool
                # assigns ambiguity rows to dev, which would leak holdout cities
                # and quarters into tuning data.
                if city in holdout_cities:
                    cross_city.add((city, quarter, weak_key, ctype), priority, sequence, {**entry, "intended_split": "golden_candidate", "roles": [CROSS_CITY_ROLE]})
                    continue
                if quarter == holdout_quarter:
                    cross_time.add((city, weak_key), priority, sequence, {**entry, "intended_split": "golden_candidate", "roles": [CROSS_TIME_ROLE]})
                    continue
                if weak.classification_status == "unclassified" or entry["weak_ambiguous"]:
                    ambiguity.add(priority, sequence, entry)
                if l2_hits:
                    for target_id in l2_hits:
                        low_freq[target_id].add(priority, sequence, {**entry, "target_l2_ids": [target_id]})
                    low_freq_fallback.add(priority, sequence, entry)
                group_key = f"content:{content_hash}" if content_hash else f"message:{message_id}"
                bucket = _stable_priority(group_key, config.seed + 11)
                if bucket < 0.52:
                    dev.add((city, quarter, weak_key, ctype), priority, sequence, {**entry, "intended_split": "dev", "roles": ["new_stratified"]})
                elif bucket < 0.66:
                    validation.add((city, quarter, weak_key, ctype), priority, sequence, {**entry, "intended_split": "validation", "roles": ["new_stratified"]})
                elif bucket < 0.84:
                    golden.add((city, quarter, weak_key, ctype), priority, sequence, {**entry, "intended_split": "golden_candidate", "roles": ["new_stratified"]})
    return {
        "legacy_rows": legacy_rows,
        "legacy_text_status": legacy_text_status,
        "legacy_date_status": legacy_date_status,
        "legacy_content_hashes": legacy_content_hashes,
        "dev": dev.items(),
        "validation": validation.items(),
        "golden": golden.items(),
        "cross_city": cross_city.items(),
        "cross_time": cross_time.items(),
        "ambiguity": ambiguity.items(),
        "low_freq": {target_id: reservoir.items() for target_id, reservoir in low_freq.items()},
        "low_freq_fallback": low_freq_fallback.items(),
        "weak_counts": weak_counts,
        "city_counts": city_counts,
        "quarter_counts": quarter_counts,
        "ctype_counts": ctype_counts,
        "rows_scanned": rows_scanned,
    }


def _select_pool(collected: Mapping[str, Any], config: AnnotationBuildConfig) -> list[dict[str, Any]]:
    targets = config.pool_targets()
    pool: dict[str, dict[str, Any]] = {}
    seen_contents: set[str] = set()

    def add(item: dict[str, Any]) -> None:
        message_id = item["message_id"]
        content_hash = str(item.get("content_hash") or "")
        if message_id in pool:
            existing = pool[message_id]
            existing["roles"] = sorted(set(existing.get("roles", [])) | set(item.get("roles", [])))
            existing["target_l2_ids"] = sorted(set(existing.get("target_l2_ids", [])) | set(item.get("target_l2_ids", [])))
            return
        if content_hash and content_hash in seen_contents:
            return
        if content_hash:
            seen_contents.add(content_hash)
        pool[message_id] = {**item, "target_l2_ids": list(item.get("target_l2_ids") or [])}

    for message_id, row in collected["legacy_rows"].items():
        pilot_split = row.get("legacy_pilot_split")
        if pilot_split == "review_candidates":
            intended = "review_candidates"
            roles = ["historical_review_candidate", LEGACY_ROLE]
        elif row.get("city_code") in set(collected.get("holdout_cities", [])) or _quarter(row.get("post_date")) == collected.get("holdout_quarter"):
            intended = "golden_candidate"
            roles = ["legacy_holdout_overlap", LEGACY_ROLE]
        else:
            intended = "dev"
            roles = [LEGACY_ROLE]
        add({
            **row, "intended_split": intended, "roles": roles,
            "title_masked": str(row.get("title_masked") or "")[: config.max_text_chars],
            "content_masked": str(row.get("content_masked") or "")[: config.max_text_chars],
        })

    low_items: list[dict[str, Any]] = []
    per_target = {target_id: list(items) for target_id, items in collected["low_freq"].items()}
    while len(low_items) < targets["low_frequency"] and any(per_target.values()):
        for target_id in sorted(per_target):
            if per_target[target_id]:
                item = per_target[target_id].pop(0)
                low_items.append({**item, "intended_split": "low_frequency_supplement", "roles": [LOW_FREQUENCY_ROLE], "target_l2_ids": [target_id]})
                if len(low_items) >= targets["low_frequency"]:
                    break
    for item in collected["low_freq_fallback"]:
        if len(low_items) >= targets["low_frequency"]:
            break
        if not item.get("target_l2_ids"):
            continue
        low_items.append({**item, "intended_split": "low_frequency_supplement", "roles": [LOW_FREQUENCY_ROLE]})
    for item in low_items:
        add(item)

    for item in collected["cross_city"][: targets["cross_city"]]:
        add(item)
    for item in collected["cross_time"][: targets["cross_time"]]:
        add(item)
    for item in collected["ambiguity"][: targets["ambiguity"]]:
        add({**item, "intended_split": "dev", "roles": [AMBIGUITY_ROLE]})
    for item in collected["dev"][: targets["dev"]]:
        add(item)
    for item in collected["validation"][: targets["validation"]]:
        add(item)
    for item in collected["golden"][: targets["golden"]]:
        add(item)
    return list(pool.values())


def _fetch_rows(overlay_dir: str | Path, selected_ids: set[str], config: AnnotationBuildConfig) -> dict[str, dict[str, Any]]:
    import pyarrow.parquet as pq

    fetched: dict[str, dict[str, Any]] = {}
    duplicates: set[str] = set()
    rows_scanned = 0
    for path in _overlay_files(overlay_dir):
        parquet = pq.ParquetFile(path)
        for batch in parquet.iter_batches(batch_size=4096, columns=OVERLAY_COLUMNS, use_threads=True):
            for row in batch.to_pylist():
                rows_scanned += 1
                if rows_scanned % 1_000_000 == 0:
                    print(
                        f"annotation scan fetch: rows={rows_scanned} selected={len(fetched)}",
                        file=sys.stderr, flush=True,
                    )
                message_id = str(row.get("message_id") or "")
                if message_id not in selected_ids:
                    continue
                if message_id in fetched:
                    duplicates.add(message_id)
                    continue
                fetched[message_id] = row
    missing = selected_ids - set(fetched)
    if missing:
        raise AnnotationError(f"selected overlay rows disappeared or duplicated: missing={len(missing)} duplicates={len(duplicates)}")
    if duplicates:
        raise AnnotationError(f"selected overlay message_id duplicated across overlay parts: {len(duplicates)}")
    return fetched


def _attach_text_features(pool: Sequence[dict[str, Any]], fetched: Mapping[str, Mapping[str, Any]], config: AnnotationBuildConfig) -> list[dict[str, Any]]:
    result: list[dict[str, Any]] = []
    mismatches = 0
    for item in pool:
        message_id = item["message_id"]
        row = fetched[message_id]
        title = str(row.get("title_masked") or "")
        content = str(row.get("content_masked") or "")
        reply = str(row.get("reply_masked") or "")
        expected = str(row.get("classification_input_hash") or "")
        actual = compute_classification_input_hash(row, title, content, reply)
        if expected != actual:
            mismatches += 1
        model_hash = compute_model_input_hash(title, content, str(row.get("privacy_version") or ""))
        normalized = _normalize_for_duplicate(f"{title}\n{content}")
        fingerprint = _simhash64(f"{title}\n{content}")
        result.append({
            **item,
            # Preserve the exact hash basis: full masked text, raw overlay
            # metadata and the original post_date representation.
            "title_masked": title,
            "content_masked": content,
            "has_reply": bool(reply.strip()),
            "classification_input_hash": expected,
            "source_content_hash": row.get("source_content_hash"),
            "content_hash": row.get("content_hash"),
            "privacy_version": row.get("privacy_version"),
            "privacy_status": row.get("privacy_status"),
            "schema_version": row.get("schema_version"),
            "cleaning_version": row.get("cleaning_version"),
            "city_code": row.get("city_code"),
            "post_date": row.get("post_date"),
            "post_date_iso": _iso_date(row.get("post_date")),
            "ctype_raw": row.get("ctype_raw"),
            "model_input_hash": model_hash,
            "model_input_version": MODEL_INPUT_VERSION,
            "normalized_text_hash": _sha256_text(normalized),
            "simhash64": fingerprint,
            "simhash_bands": list(_simhash_bands(fingerprint)),
            "hash_verified": expected == actual,
        })
    if mismatches:
        raise AnnotationError(f"classification_input_hash verification failed for {mismatches} selected rows")
    return result


def _group_rows(rows: Sequence[dict[str, Any]]) -> dict[str, str]:
    parent = list(range(len(rows)))

    def find(index: int) -> int:
        while parent[index] != index:
            parent[index] = parent[parent[index]]
            index = parent[index]
        return index

    def union(left: int, right: int) -> None:
        left_root, right_root = find(left), find(right)
        if left_root != right_root:
            parent[right_root] = left_root

    first: dict[str, int] = {}
    bands: dict[str, list[int]] = defaultdict(list)
    shingle_cache: dict[int, frozenset[str] | None] = {}

    def shingles(index: int) -> frozenset[str] | None:
        if index in shingle_cache:
            return shingle_cache[index]
        row = rows[index]
        text = _normalize_for_duplicate(
            f"{row.get('title_masked') or ''}\n{row.get('content_masked') or ''}"
        )
        value = frozenset(text[position:position + 3] for position in range(max(0, len(text) - 2))) if len(text) >= 3 else None
        shingle_cache[index] = value
        return value

    def near_duplicate(left: int, right: int) -> bool:
        left_shingles, right_shingles = shingles(left), shingles(right)
        if not left_shingles or not right_shingles:
            return True
        union = left_shingles | right_shingles
        return len(left_shingles & right_shingles) / len(union) >= NEAR_DUP_MIN_JACCARD

    for index, row in enumerate(rows):
        keys = [
            f"content:{row.get('content_hash')}" if row.get("content_hash") else "",
            f"input:{row.get('classification_input_hash')}" if row.get("classification_input_hash") else "",
            f"text:{row.get('normalized_text_hash')}" if row.get("normalized_text_hash") else "",
        ]
        for key in keys:
            if not key:
                continue
            if key in first:
                union(index, first[key])
            else:
                first[key] = index
        for band in row.get("simhash_bands", []):
            bands[f"sim:{band}"].append(index)

    # A pair at Hamming distance <= 3 always shares at least one of four
    # 16-bit bands, so exact band buckets are sufficient candidates.
    for bucket in bands.values():
        if len(bucket) < 2:
            continue
        for left_position in range(len(bucket)):
            left = bucket[left_position]
            left_raw = str(rows[left].get("simhash64") or "")
            if not left_raw:
                continue
            left_value = int(left_raw, 16)
            for right_position in range(left_position + 1, len(bucket)):
                right = bucket[right_position]
                right_raw = str(rows[right].get("simhash64") or "")
                if not right_raw:
                    continue
                if (
                    (left_value ^ int(right_raw, 16)).bit_count() <= SIMHASH_MAX_HAMMING
                    and near_duplicate(left, right)
                ):
                    union(left, right)
    groups: dict[str, str] = {}
    for index, row in enumerate(rows):
        root = find(index)
        groups[row["message_id"]] = f"group:{root:08d}"
    return groups


def _choose_group_split(members: Sequence[dict[str, Any]]) -> str:
    roles = {role for item in members for role in item.get("roles", [])}
    intended = {item.get("intended_split") for item in members}
    # Historical review candidates are a fixed 400-row contract and must not be
    # displaced by a new cross-city/time neighbour in the same duplicate group.
    if "historical_review_candidate" in roles or "review_candidates" in intended:
        return "review_candidates"
    # Holdout groups must be isolated from every tuning split.  This rule
    # outranks legacy reuse so a legacy row that shares a duplicate group with
    # a cross-city/time candidate moves to golden instead of dragging the
    # holdout candidate into dev.
    if CROSS_CITY_ROLE in roles or CROSS_TIME_ROLE in roles or "legacy_holdout_overlap" in roles:
        return "golden_candidate"
    if LEGACY_ROLE in roles:
        return "dev"
    if "golden_candidate" in intended:
        return "golden_candidate"
    if "validation" in intended:
        return "validation"
    if "dev" in intended:
        return "dev"
    return "low_frequency_supplement"


def _trim_split(rows: list[dict[str, Any]], split: str, config: AnnotationBuildConfig) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    def priority_key(item: dict[str, Any]) -> tuple[int, float, int]:
        legacy = 1 if LEGACY_ROLE in item.get("roles", []) else 0
        return (-legacy, -float(item.get("priority", 0.0)), int(item.get("sequence", 0)))

    if split == "review_candidates":
        keep = [item for item in rows if "historical_review_candidate" in item.get("roles", [])]
        keep.sort(key=priority_key)
        keep = keep[: config.review_rows]
        kept_ids = {item["message_id"] for item in keep}
        return keep, [item for item in rows if item["message_id"] not in kept_ids]

    if split == "dev":
        legacy = [item for item in rows if LEGACY_ROLE in item.get("roles", [])]
        legacy_ids = {item["message_id"] for item in legacy}
        ambiguity = [item for item in rows if AMBIGUITY_ROLE in item.get("roles", []) and item["message_id"] not in legacy_ids]
        ambiguity_ids = {item["message_id"] for item in ambiguity}
        normal = [item for item in rows if item["message_id"] not in legacy_ids and item["message_id"] not in ambiguity_ids]
        legacy.sort(key=priority_key)
        ambiguity.sort(key=priority_key)
        normal.sort(key=priority_key)
        keep = legacy[: config.dev_rows]
        remaining = max(0, config.dev_rows - len(keep))
        keep.extend(ambiguity[: min(config.ambiguity_rows, remaining)])
        remaining = max(0, config.dev_rows - len(keep))
        keep.extend(normal[:remaining])
        kept_ids = {item["message_id"] for item in keep}
        return keep, [item for item in rows if item["message_id"] not in kept_ids]

    if split == "golden_candidate":
        legacy_holdout = [
            item for item in rows
            if LEGACY_ROLE in item.get("roles", []) and "legacy_holdout_overlap" in item.get("roles", [])
        ]
        legacy_holdout_ids = {item["message_id"] for item in legacy_holdout}
        cross = [
            item for item in rows
            if (CROSS_CITY_ROLE in item.get("roles", []) or CROSS_TIME_ROLE in item.get("roles", []))
            and item["message_id"] not in legacy_holdout_ids
        ]
        cross_ids = legacy_holdout_ids | {item["message_id"] for item in cross}
        legacy = [item for item in rows if LEGACY_ROLE in item.get("roles", []) and item["message_id"] not in cross_ids]
        legacy_ids = {item["message_id"] for item in legacy}
        ambiguity = [item for item in rows if AMBIGUITY_ROLE in item.get("roles", []) and item["message_id"] not in cross_ids and item["message_id"] not in legacy_ids]
        ambiguity_ids = {item["message_id"] for item in ambiguity}
        normal = [item for item in rows if item["message_id"] not in cross_ids and item["message_id"] not in legacy_ids and item["message_id"] not in ambiguity_ids]
        for group in (legacy_holdout, cross, legacy, ambiguity, normal):
            group.sort(key=priority_key)
        keep = legacy_holdout[: config.golden_rows]
        remaining = max(0, config.golden_rows - len(keep))
        keep.extend(cross[:remaining])
        remaining = max(0, config.golden_rows - len(keep))
        keep.extend(legacy[:remaining])
        remaining = max(0, config.golden_rows - len(keep))
        keep.extend(ambiguity[:remaining])
        remaining = max(0, config.golden_rows - len(keep))
        keep.extend(normal[:remaining])
        kept_ids = {item["message_id"] for item in keep}
        return keep, [item for item in rows if item["message_id"] not in kept_ids]

    if split == "low_frequency_supplement":
        by_target: dict[str, list[dict[str, Any]]] = defaultdict(list)
        for item in rows:
            for target_id in item.get("target_l2_ids", []) or ["unspecified"]:
                by_target[target_id].append(item)
        keep: list[dict[str, Any]] = []
        seen: set[str] = set()
        while len(keep) < config.low_frequency_rows and any(by_target.values()):
            for target_id in sorted(by_target):
                if not by_target[target_id]:
                    continue
                item = by_target[target_id].pop(0)
                if item["message_id"] in seen:
                    continue
                seen.add(item["message_id"])
                keep.append(item)
                if len(keep) >= config.low_frequency_rows:
                    break
        kept_ids = {item["message_id"] for item in keep}
        return keep, [item for item in rows if item["message_id"] not in kept_ids]

    rows.sort(key=priority_key)
    keep = rows[: config.validation_rows]
    kept_ids = {item["message_id"] for item in keep}
    return keep, [item for item in rows if item["message_id"] not in kept_ids]


def _finalize(rows: Sequence[dict[str, Any]], config: AnnotationBuildConfig) -> tuple[dict[str, list[dict[str, Any]]], dict[str, Any]]:
    groups = _group_rows(rows)
    members: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for item in rows:
        members[groups[item["message_id"]]].append(item)
    group_split = {group: _choose_group_split(items) for group, items in members.items()}
    for item in rows:
        item["assigned_split"] = group_split[groups[item["message_id"]]]
    candidates: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for item in rows:
        candidates[item["assigned_split"]].append(item)
    final: dict[str, list[dict[str, Any]]] = {}
    dropped: dict[str, int] = {}
    for split in SPLITS:
        keep, unused = _trim_split(candidates.get(split, []), split, config)
        final[split] = keep
        dropped[split] = len(unused)
    group_counts = Counter(group_split.values())
    reassigned = sum(1 for group, items in members.items() if len({item.get("intended_split") for item in items}) > 1)
    report = {
        "group_count": len(members),
        "group_split_counts": dict(sorted(group_counts.items())),
        "reassigned_groups": reassigned,
        "dropped_after_trim": dropped,
        "group_assignment_policy": "review > cross-city/time > golden > validation > dev > low-frequency; all group members follow one split",
    }
    return final, report


def _leakage_report(
    final: Mapping[str, list[dict[str, Any]]],
    holdout_cities: Sequence[str] = (),
    holdout_quarter: str | None = None,
) -> dict[str, Any]:
    all_rows = [item for rows in final.values() for item in rows]
    groups = _group_rows(all_rows)
    group_splits: dict[str, set[str]] = defaultdict(set)
    for split, rows in final.items():
        for item in rows:
            group_splits[groups[item["message_id"]]].add(split)
    overlap = sum(1 for splits in group_splits.values() if len(splits) > 1)
    group_sizes = Counter(groups.values())
    keys = {
        "content_hash": _key_overlap(final, "content_hash"),
        "classification_input_hash": _key_overlap(final, "classification_input_hash"),
        "normalized_text_hash": _key_overlap(final, "normalized_text_hash"),
        "simhash64": _key_overlap(final, "simhash64"),
    }
    holdout_set = set(holdout_cities)
    holdout_tuning = {
        split: sum(
            1 for item in final.get(split, [])
            if str(item.get("city_code") or "") in holdout_set
            or (holdout_quarter is not None and _quarter(item.get("post_date")) == holdout_quarter)
        )
        for split in ("dev", "validation")
    }
    return {
        "cross_split_group_overlaps": overlap,
        "key_overlaps": keys,
        "holdout_tuning_rows": holdout_tuning,
        "holdout_cities_checked": sorted(holdout_set),
        "holdout_quarter_checked": holdout_quarter,
        "simhash_hamming_threshold": SIMHASH_MAX_HAMMING,
        "near_duplicate_min_jaccard": NEAR_DUP_MIN_JACCARD,
        "group_count": len(group_sizes),
        "multi_member_groups": sum(1 for count in group_sizes.values() if count > 1),
        "status": "PASS" if overlap == 0 and not any(keys.values()) and not any(holdout_tuning.values()) else "FAIL",
    }


def _key_overlap(final: Mapping[str, list[dict[str, Any]]], column: str) -> int:
    owners: dict[str, set[str]] = defaultdict(set)
    for split, rows in final.items():
        for item in rows:
            value = str(item.get(column) or "")
            if value:
                owners[value].add(split)
    return sum(1 for splits in owners.values() if len(splits) > 1)


def _write_release(
    final: Mapping[str, list[dict[str, Any]]], manifest: dict[str, Any], output_dir: str | Path,
) -> dict[str, Any]:
    target = Path(output_dir)
    target.mkdir(parents=True, exist_ok=True)
    files: dict[str, Any] = {}
    all_frames: list[pd.DataFrame] = []
    for split in SPLITS:
        rows = final.get(split, [])
        frame = pd.DataFrame(rows)
        if frame.empty:
            frame = pd.DataFrame(columns=["message_id", "dataset_split"])
            frame["dataset_split"] = pd.Series(dtype="object")
        else:
            frame["dataset_split"] = split
            frame["sample_roles"] = frame["roles"].map(lambda value: "|".join(value) if isinstance(value, list) else str(value or ""))
            frame["target_l2_ids"] = frame["target_l2_ids"].map(lambda value: "|".join(value) if isinstance(value, list) else "")
            frame["simhash_bands"] = frame["simhash_bands"].map(lambda value: "|".join(value) if isinstance(value, list) else "")
            frame = frame.drop(columns=[
                column for column in (
                    "roles", "assigned_split", "simhash_bands", "reply_masked",
                    "pilot_title_redacted", "pilot_body_redacted",
                ) if column in frame.columns
            ])
        frame["dataset_split"] = split
        path = target / f"{split}.parquet"
        frame.to_parquet(path, index=False)
        files[split] = {"path": str(path), "rows": len(frame), "bytes": path.stat().st_size, "sha256": hashlib.sha256(path.read_bytes()).hexdigest()}
        all_frames.append(frame)
    combined = pd.concat(all_frames, ignore_index=True) if all_frames else pd.DataFrame()
    all_path = target / "annotation_all.parquet"
    combined.to_parquet(all_path, index=False)
    files["annotation_all"] = {"path": str(all_path), "rows": len(combined), "bytes": all_path.stat().st_size, "sha256": hashlib.sha256(all_path.read_bytes()).hexdigest()}
    template_columns = annotation_table_columns()
    template_path = target / "annotation_table_template.csv"
    pd.DataFrame(columns=template_columns).to_csv(template_path, index=False, encoding="utf-8-sig")
    files["annotation_table_template"] = {"path": str(template_path), "rows": 0, "bytes": template_path.stat().st_size, "sha256": hashlib.sha256(template_path.read_bytes()).hexdigest()}
    legacy_rows = [
        {
            "message_id": item["message_id"],
            "legacy_pilot_split": item.get("legacy_pilot_split", ""),
            "legacy_text_status": item.get("legacy_text_status", ""),
            "legacy_date_status": item.get("legacy_date_status", ""),
            "legacy_input_status": item.get("legacy_input_status", ""),
            "legacy_weak_label_id": item.get("legacy_weak_label_id", ""),
            "current_weak_label_id": item.get("weak_label_id", ""),
            "final_split": split,
        }
        for split, items in final.items() for item in items
        if LEGACY_ROLE in item.get("roles", [])
    ]
    legacy_path = target / "legacy_pilot_reconciliation.csv"
    pd.DataFrame(legacy_rows, columns=[
        "message_id", "legacy_pilot_split", "legacy_text_status", "legacy_date_status",
        "legacy_input_status", "legacy_weak_label_id", "current_weak_label_id", "final_split",
    ]).to_csv(legacy_path, index=False, encoding="utf-8-sig")
    files["legacy_pilot_reconciliation"] = {
        "path": str(legacy_path), "rows": len(legacy_rows),
        "bytes": legacy_path.stat().st_size, "sha256": hashlib.sha256(legacy_path.read_bytes()).hexdigest(),
    }
    result = {**manifest, "files": files}
    (target / "annotation_dataset_manifest.json").write_text(json.dumps(result, ensure_ascii=False, indent=2), encoding="utf-8")
    return result


def build_annotation_release(
    overlay_dir: str | Path,
    output_dir: str | Path,
    taxonomy: Taxonomy,
    pilot_path: str | Path | None,
    low_frequency_config: str | Path,
    config: AnnotationBuildConfig = AnnotationBuildConfig(),
) -> dict[str, Any]:
    config.validate()
    targets = load_low_frequency_targets(low_frequency_config)
    _, pilot_by_id, legacy_ids = _load_pilot(pilot_path)
    counts = scan_overlay_counts(overlay_dir, legacy_ids)
    holdouts = choose_holdouts(counts, config)
    overlay_manifest = _read_overlay_manifest(overlay_dir)
    collected = _scan_and_collect(overlay_dir, taxonomy, pilot_by_id, holdouts, targets, config)
    collected["holdout_cities"] = holdouts["cities"]
    collected["holdout_quarter"] = holdouts["quarter"]
    missing_legacy = legacy_ids - set(collected["legacy_rows"])
    if missing_legacy:
        raise AnnotationError(f"historical pilot message_ids missing from overlay: {len(missing_legacy)}")
    pool = _select_pool(collected, config)
    selected_ids = {item["message_id"] for item in pool}
    fetched = _fetch_rows(overlay_dir, selected_ids, config)
    rows = _attach_text_features(pool, fetched, config)
    final, group_report = _finalize(rows, config)
    for split, items in final.items():
        for item in items:
            item["dataset_split"] = split
    leakage = _leakage_report(final, holdouts["cities"], holdouts["quarter"])
    if leakage["status"] != "PASS":
        raise AnnotationError(f"leakage control failed: {json.dumps(leakage, ensure_ascii=False)}")
    now = datetime.now(timezone.utc).isoformat(timespec="seconds")
    release_id = f"phase3-annotation-{datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%SZ')}"
    final_counts = {split: len(items) for split, items in final.items()}
    role_counts = Counter(role for items in final.values() for item in items for role in (item.get("roles") or []))
    city_coverage = {split: len({item["city_code"] for item in items}) for split, items in final.items()}
    quarter_coverage = {split: len({_quarter(item.get("post_date")) for item in items}) for split, items in final.items()}
    weak_distribution = Counter(item.get("weak_label_id") for items in final.values() for item in items)
    low_target_counts = Counter(target_id for items in final.values() for item in items for target_id in (item.get("target_l2_ids") or []))
    legacy_final = [item for items in final.values() for item in items if LEGACY_ROLE in item.get("roles", [])]
    legacy_review_final = [item for item in legacy_final if "historical_review_candidate" in item.get("roles", [])]
    legacy_final_by_split = Counter(
        split for split, items in final.items() for item in items if LEGACY_ROLE in item.get("roles", [])
    )
    manifest: dict[str, Any] = {
        "schema_version": ANNOTATION_SCHEMA_VERSION,
        "annotation_table_version": ANNOTATION_TABLE_VERSION,
        "release_id": release_id,
        "generated_at_utc": now,
        "status": "PENDING_MANUAL_ANNOTATION",
        "annotation_status": "pending",
        "manual_annotation_count": 0,
        "manual_approval_claimed": False,
        "is_gold": False,
        "source": {
            "overlay_dir": str(Path(overlay_dir)),
            "overlay_manifest_sha256": hashlib.sha256((Path(overlay_dir) / "manifest.json").read_bytes()).hexdigest() if (Path(overlay_dir) / "manifest.json").is_file() else None,
            "overlay_files": len(_overlay_files(overlay_dir)),
            "overlay_rows_manifest": overlay_manifest.get("rows_written"),
            "rows_scanned": collected["rows_scanned"],
            "privacy_version": overlay_manifest.get("privacy_version", "phase2-privacy-v0.2.2-candidate"),
            "taxonomy_version": taxonomy.version,
            "taxonomy_status": taxonomy.status,
            "taxonomy_approval_status": taxonomy.approval_status,
            "model_input_version": MODEL_INPUT_VERSION,
        },
        "config": {
            "dev_rows": config.dev_rows, "validation_rows": config.validation_rows,
            "golden_rows": config.golden_rows, "review_rows": config.review_rows,
            "low_frequency_rows": config.low_frequency_rows, "ambiguity_rows": config.ambiguity_rows,
            "cross_city_rows": config.cross_city_rows, "cross_time_rows": config.cross_time_rows,
            "seed": config.seed, "buffer_multiplier": config.buffer_multiplier,
            "min_margin": config.min_margin,
        },
        "holdouts": holdouts,
        "counts": final_counts,
        "role_counts": dict(sorted(role_counts.items())),
        "coverage": {"cities": city_coverage, "quarters": quarter_coverage},
        "weak_label_distribution": dict(sorted(weak_distribution.items())),
        "low_frequency_target_counts": dict(sorted(low_target_counts.items())),
        "legacy_pilot": {
            "pilot_rows": len(pilot_by_id),
            "matched_overlay_rows": len(collected["legacy_rows"]),
            "missing_overlay_rows": len(missing_legacy),
            "final_rows": len(legacy_final),
            "dropped_after_group_or_trim": len(pilot_by_id) - len(legacy_final),
            "final_rows_by_split": dict(sorted(legacy_final_by_split.items())),
            "final_review_candidates": len(legacy_review_final),
            "text_status": dict(collected["legacy_text_status"]),
            "date_status": dict(collected["legacy_date_status"]),
            "classification_input_hash_present_in_pilot": False,
            "current_overlay_hash_recomputed": True,
            "stale_text_policy": "expired_text_rebuilt_from_current_overlay; legacy weak labels retained only as provenance",
        },
        "hash_verification": {
            "selected_rows": len(rows),
            "classifier_input_hash_matches": sum(1 for item in rows if item.get("hash_verified")),
            "classifier_input_hash_mismatches": sum(1 for item in rows if not item.get("hash_verified")),
            "model_input_hash_version": MODEL_INPUT_VERSION,
        },
        "leakage_control": {
            **group_report,
            **leakage,
            "keys_checked": ["message_id", "content_hash", "classification_input_hash", "normalized_text_hash", "simhash64/bands"],
            "holdout_policy": "cross-city and cross-time rows are reserved for golden candidates and excluded from dev/validation",
        },
        "split_policy": {
            "dev_usage": "weak-label development, rule/model fitting and error analysis",
            "validation_usage": "model selection and threshold tuning",
            "golden_candidate_usage": "untouched until human adjudication; never used for tuning",
            "golden_never_used_for_tuning": True,
            "review_candidates_are_not_gold": True,
            "same_duplicate_group_stays_in_one_split": True,
        },
        "annotation_workflow": {
            "annotator_count": 2,
            "adjudication_required_for_gold": True,
            "allowed_status": ["pending", "in_progress", "submitted", "adjudicated", "rejected"],
            "unknown_allowed": True,
            "not_applicable_allowed": True,
            "multi_topic_allowed": True,
            "confidence_scale": "0.0-1.0",
            "gold_requires_human_adjudication": True,
            "ai_preannotation_is_not_gold": True,
        },
        "data_handling": {
            "raw_text_in_public_evidence": False,
            "release_location": "controlled local annotation_release directory",
            "reply_used_as_input": False,
            "reply_presence_recorded_only": True,
            "privacy_version": overlay_manifest.get("privacy_version"),
        },
        "limitations": [
            "All labels and L2 candidates remain pending_approval; no manual annotation has been performed.",
            "Historical pilot text is partly stale relative to the current overlay privacy version; current overlay text is authoritative.",
            "Weak labels come from deterministic rules and are not accuracy evidence.",
            "The annotation release is not a gold test set until independent human adjudication is completed.",
        ],
    }
    return _write_release(final, manifest, output_dir)


def annotation_table_columns() -> list[str]:
    return [
        "message_id", "dataset_split", "annotator_id", "annotation_version", "annotation_round",
        "source_input_hash", "privacy_version", "primary_l1_id", "secondary_l1_ids",
        "primary_l2_id", "secondary_l2_ids", "ctype_gold", "multi_topic", "unknown",
        "not_applicable", "ambiguous", "confidence", "notes", "needs_adjudication",
        "annotation_status", "is_gold", "annotation_source", "created_at", "updated_at",
    ]


def export_annotation_tasks(
    release_dir: str | Path, output_dir: str | Path, include_preannotation: bool = False,
) -> dict[str, Any]:
    release = Path(release_dir)
    frame = pd.read_parquet(release / "annotation_all.parquet")
    output = Path(output_dir)
    output.mkdir(parents=True, exist_ok=True)
    base_columns = ["message_id", "title_masked", "content_masked", "city_code", "post_date", "ctype_raw", "dataset_split", "source_input_hash", "privacy_version"]
    if include_preannotation:
        base_columns += ["weak_label_id", "weak_label_name", "weak_score", "preannotation_source"]
    frame = frame.rename(columns={"classification_input_hash": "source_input_hash"})
    template = pd.DataFrame(columns=annotation_table_columns())
    files: dict[str, Any] = {}
    for annotator in ("annotator_a", "annotator_b"):
        tasks = frame[base_columns].copy()
        tasks["annotator_id"] = annotator
        tasks["annotation_version"] = ""
        tasks["annotation_round"] = 1
        for column in annotation_table_columns():
            if column not in tasks.columns:
                tasks[column] = ""
        tasks = tasks[annotation_table_columns()]
        path = output / f"{annotator}_tasks.csv"
        tasks.to_csv(path, index=False, encoding="utf-8-sig")
        files[annotator] = {"path": str(path), "rows": len(tasks), "bytes": path.stat().st_size, "sha256": hashlib.sha256(path.read_bytes()).hexdigest()}
    adjudication = template.copy()
    adjudication["adjudicator_id"] = ""
    path = output / "adjudication_template.csv"
    adjudication.to_csv(path, index=False, encoding="utf-8-sig")
    files["adjudication_template"] = {"path": str(path), "rows": 0, "bytes": path.stat().st_size, "sha256": hashlib.sha256(path.read_bytes()).hexdigest()}
    manifest = {
        "schema_version": "annotation-tasks-1.0.0",
        "release_id": json.loads((release / "annotation_dataset_manifest.json").read_text(encoding="utf-8")).get("release_id"),
        "include_preannotation": include_preannotation,
        "blind_policy": "preannotation hidden unless explicitly requested; AI preannotation is never gold",
        "annotators": ["annotator_a", "annotator_b"],
        "files": files,
    }
    (output / "annotation_tasks_manifest.json").write_text(json.dumps(manifest, ensure_ascii=False, indent=2), encoding="utf-8")
    return manifest


def validate_annotation_rows(annotations: pd.DataFrame, release_dir: str | Path, taxonomy: Taxonomy) -> dict[str, Any]:
    release = pd.read_parquet(Path(release_dir) / "annotation_all.parquet")
    release_lookup = {str(row.message_id): row for row in release.itertuples()}
    l1_ids = {label.label_id for label in taxonomy.labels}
    l2_parent = {secondary["label_id"]: label.label_id for label in taxonomy.labels for secondary in label.candidate_secondary}
    ctype_ids = {"ctype_complaint", "ctype_consultation", "ctype_suggestion", "ctype_help", "ctype_praise", "ctype_other"}
    required = {"message_id", "annotator_id", "annotation_version", "source_input_hash", "primary_l1_id", "ctype_gold", "confidence", "annotation_status", "is_gold", "annotation_source"}
    missing = required - set(annotations.columns)
    if missing:
        raise AnnotationError(f"annotation file missing columns: {sorted(missing)}")
    errors: list[dict[str, Any]] = []
    seen_pairs: set[tuple[str, str, str]] = set()
    for position, row in enumerate(annotations.to_dict("records")):
        message_id = str(row.get("message_id") or "")
        annotator = str(row.get("annotator_id") or "")
        version = str(row.get("annotation_version") or "")
        if message_id not in release_lookup:
            errors.append({"row": position, "code": "unknown_message_id", "message_id": message_id})
            continue
        source = release_lookup[message_id]
        if str(row.get("source_input_hash") or "") != str(source.classification_input_hash):
            errors.append({"row": position, "code": "input_hash_mismatch", "message_id": message_id})
        if str(row.get("privacy_version") or "") and str(row.get("privacy_version")) != str(source.privacy_version):
            errors.append({"row": position, "code": "privacy_version_mismatch", "message_id": message_id})
        if not annotator:
            errors.append({"row": position, "code": "missing_annotator", "message_id": message_id})
        if not version:
            errors.append({"row": position, "code": "missing_annotation_version", "message_id": message_id})
        pair = (message_id, annotator, version)
        if pair in seen_pairs:
            errors.append({"row": position, "code": "duplicate_annotation", "message_id": message_id})
        seen_pairs.add(pair)
        unknown = _truthy(row.get("unknown"))
        not_applicable = _truthy(row.get("not_applicable"))
        if unknown and not_applicable:
            errors.append({"row": position, "code": "unknown_and_not_applicable", "message_id": message_id})
        primary = str(row.get("primary_l1_id") or "").strip()
        if unknown or not_applicable:
            if primary:
                errors.append({"row": position, "code": "abstention_with_primary_label", "message_id": message_id})
        elif primary not in l1_ids:
            errors.append({"row": position, "code": "invalid_primary_l1", "message_id": message_id})
        primary_l2 = str(row.get("primary_l2_id") or "").strip()
        if primary_l2:
            if primary_l2 not in l2_parent:
                errors.append({"row": position, "code": "invalid_primary_l2", "message_id": message_id})
            elif primary and l2_parent[primary_l2] != primary:
                errors.append({"row": position, "code": "l2_parent_mismatch", "message_id": message_id})
        ctype = str(row.get("ctype_gold") or "").strip()
        if ctype and ctype not in ctype_ids:
            errors.append({"row": position, "code": "invalid_ctype", "message_id": message_id})
        try:
            confidence = float(row.get("confidence"))
            if not 0 <= confidence <= 1:
                raise ValueError
        except (TypeError, ValueError):
            errors.append({"row": position, "code": "invalid_confidence", "message_id": message_id})
        status = str(row.get("annotation_status") or "").strip()
        if status not in {"pending", "in_progress", "submitted", "adjudicated", "rejected"}:
            errors.append({"row": position, "code": "invalid_annotation_status", "message_id": message_id})
        if _truthy(row.get("is_gold")) and (status != "adjudicated" or str(row.get("annotation_source") or "") != "human"):
            errors.append({"row": position, "code": "gold_requires_human_adjudication", "message_id": message_id})
        if _truthy(row.get("is_gold")):
            adjudicator = str(row.get("adjudicator_id") or "").strip()
            if not adjudicator:
                errors.append({"row": position, "code": "gold_requires_named_adjudicator", "message_id": message_id})
            elif adjudicator == annotator:
                errors.append({"row": position, "code": "adjudicator_must_differ_from_annotator", "message_id": message_id})
    return {
        "status": "PASS" if not errors else "FAIL",
        "rows": len(annotations),
        "errors": errors,
        "error_count": len(errors),
    }


def _truthy(value: Any) -> bool:
    if isinstance(value, bool):
        return value
    return str(value).strip().lower() in {"1", "true", "yes", "y", "是"}


def compute_agreement(annotations: pd.DataFrame, taxonomy: Taxonomy) -> dict[str, Any]:
    frame = annotations.copy()
    frame["message_id"] = frame["message_id"].astype(str)
    frame["annotator_id"] = frame["annotator_id"].astype(str)
    if frame["annotator_id"].nunique() < 2:
        return {"status": "INSUFFICIENT_ANNOTATORS", "annotator_count": int(frame["annotator_id"].nunique())}
    pairs = []
    skipped_single_annotation = 0
    for message_id, group in frame.groupby("message_id"):
        distinct = group.drop_duplicates(subset=["annotator_id"], keep="first")
        if len(distinct) < 2:
            skipped_single_annotation += 1
            continue
        first = distinct.iloc[0]
        second = distinct.iloc[1]
        pairs.append((str(message_id), str(first["primary_l1_id"] or "__abstain__"), str(second["primary_l1_id"] or "__abstain__")))
    n = len(pairs)
    if n == 0:
        return {
            "status": "INSUFFICIENT_OVERLAP",
            "n": 0,
            "skipped_single_annotation": skipped_single_annotation,
            "note": "No message has annotations from two distinct annotators.",
        }
    observed = sum(1 for _, left, right in pairs if left == right) / n
    labels = sorted({value for _, left, right in pairs for value in (left, right)})
    expected = 0.0
    for label in labels:
        left_rate = sum(1 for _, left, _ in pairs if left == label) / n
        right_rate = sum(1 for _, _, right in pairs if right == label) / n
        expected += left_rate * right_rate
    kappa = (observed - expected) / (1 - expected) if expected < 1 else None
    kappa_status = "computed" if kappa is not None else "undefined_all_annotations_share_one_label"
    disagreements = [
        {"message_id": message_id, "annotator_a": left, "annotator_b": right}
        for message_id, left, right in pairs
        if left != right
    ]
    return {
        "status": "COMPUTED",
        "n": n,
        "skipped_single_annotation": skipped_single_annotation,
        "observed_agreement": round(observed, 6),
        "cohen_kappa_primary_l1": round(kappa, 6) if kappa is not None else None,
        "kappa_status": kappa_status,
        "disagreements": disagreements,
        "disagreement_count": len(disagreements),
        "note": "Agreement is computed from imported human annotations only; no labels are inferred or fabricated.",
    }


def freeze_golden_test(
    release_dir: str | Path,
    adjudication_path: str | Path,
    output_path: str | Path,
    taxonomy: Taxonomy,
    annotator_paths: Sequence[str | Path] = (),
) -> dict[str, Any]:
    release = Path(release_dir)
    golden = pd.read_parquet(release / "golden_candidate.parquet")
    if len(annotator_paths) < 2:
        raise AnnotationError("golden test freeze requires at least two independent annotator files")
    annotator_frames = []
    for path in annotator_paths:
        frame = pd.read_csv(path, dtype=str, keep_default_na=False)
        missing = {"message_id", "annotator_id"} - set(frame.columns)
        if missing:
            raise AnnotationError(f"annotator file {path} missing columns: {sorted(missing)}")
        annotator_frames.append(frame[["message_id", "annotator_id"]])
    annotation_sources = pd.concat(annotator_frames, ignore_index=True)
    annotation_sources["message_id"] = annotation_sources["message_id"].astype(str).str.strip()
    annotation_sources["annotator_id"] = annotation_sources["annotator_id"].astype(str).str.strip()
    annotation_sources = annotation_sources[(annotation_sources["message_id"] != "") & (annotation_sources["annotator_id"] != "")]
    annotators_by_message = annotation_sources.groupby("message_id")["annotator_id"].agg(lambda values: sorted(set(values))).to_dict()
    golden_ids = set(golden["message_id"].astype(str))
    insufficient = sorted(message_id for message_id in golden_ids if len(annotators_by_message.get(message_id, [])) < 2)
    if insufficient:
        raise AnnotationError(f"golden test freeze requires two distinct human annotators per message: {len(insufficient)} missing")
    adjudication = pd.read_csv(adjudication_path, dtype=str, keep_default_na=False)
    validation = validate_annotation_rows(adjudication, release, taxonomy)
    if validation["status"] != "PASS":
        raise AnnotationError(f"adjudication file validation failed: {validation['error_count']} errors")
    approved = adjudication[
        adjudication["annotation_status"].astype(str).str.strip().eq("adjudicated")
        & adjudication["is_gold"].map(_truthy)
        & adjudication["annotation_source"].astype(str).str.strip().eq("human")
    ].copy()
    approved_ids = set(approved["message_id"].astype(str))
    missing_ids = set(golden["message_id"].astype(str)) - approved_ids
    if missing_ids:
        raise AnnotationError(f"golden test cannot be frozen: {len(missing_ids)} candidates lack human adjudication")
    unblinded_adjudicators = sorted(
        str(row.message_id) for row in approved.itertuples()
        if str(getattr(row, "adjudicator_id", "") or "") in annotators_by_message.get(str(row.message_id), [])
    )
    if unblinded_adjudicators:
        raise AnnotationError(
            f"golden test cannot be frozen: {len(unblinded_adjudicators)} adjudicators also annotated the same message"
        )
    lookup = {str(row.message_id): row for row in approved.itertuples()}
    output_rows = []
    for row in golden.to_dict("records"):
        annotation = lookup[str(row["message_id"])]
        output_rows.append({
            **row,
            "gold_primary_l1_id": str(annotation.primary_l1_id),
            "gold_primary_l2_id": str(annotation.primary_l2_id or ""),
            "gold_ctype": str(annotation.ctype_gold or ""),
            "gold_confidence": float(annotation.confidence),
            "gold_annotation_version": str(annotation.annotation_version),
            "gold_annotator_or_adjudicator": str(getattr(annotation, "adjudicator_id", "") or annotation.annotator_id),
            "gold_status": "human_adjudicated",
            "is_gold": True,
        })
    frame = pd.DataFrame(output_rows)
    path = Path(output_path)
    path.parent.mkdir(parents=True, exist_ok=True)
    frame.to_parquet(path, index=False)
    manifest = {
        "status": "FROZEN",
        "rows": len(frame),
        "path": str(path),
        "sha256": hashlib.sha256(path.read_bytes()).hexdigest(),
        "human_adjudication_verified": True,
        "independent_annotators_verified": True,
        "annotator_file_count": len(annotator_paths),
        "note": "Frozen only after a complete adjudication file; this function does not create labels.",
    }
    (path.parent / "golden_test_manifest.json").write_text(json.dumps(manifest, ensure_ascii=False, indent=2), encoding="utf-8")
    return manifest
