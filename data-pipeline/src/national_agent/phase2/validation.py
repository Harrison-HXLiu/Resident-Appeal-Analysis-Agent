"""Phase 2 candidate-snapshot acceptance and local performance benchmarks.

This module is deterministic, CPU-only, and never trains models, calls APIs, or
mutates Phase 1 warehouse data. Checks that were not executed are never PASS.
"""
from __future__ import annotations

from collections import Counter
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Callable, Iterable, Mapping, Sequence
import csv
import json
import math
import os
import sqlite3
import time

import pyarrow.parquet as pq

from .runtime import parquet_paths, read_json, sha256_file, write_json_atomic

FALLBACK_CORE_FIELDS = (
    "record_id", "message_id", "source_observation_id", "source_file_id",
    "platform_key", "source_city_code", "message_date", "title", "body",
    "content_hash", "identity_key", "version_no", "pipeline_version",
    "mapping_version", "data_snapshot_id", "schema_version",
)
TEXT_FIELDS = ("title", "body", "reply_body", "text", "content", "reply", "department", "dept")
MASKED_TEXT_FIELDS = ("title_masked", "content_masked", "reply_masked", "department_masked")
DATASET_TRACE_FIELDS = {
    "classification_input": ("message_id", "content_hash"),
    "history_versions": ("source_observation_id", "message_id", "source_file_id"),
    "current_message_index": ("source_observation_id", "message_id", "source_file_id", "content_hash"),
    "standard_observations": ("source_observation_id", "message_id", "source_file_id", "content_hash"),
}
DATASET_ORDER = ("standard_observations", "current_message_index", "classification_input", "history_versions")
CUMULATIVE_COUNT_SCOPE = "cumulative_non_message_rows"
STATUS_ORDER = {"PASS": 0, "FAIL": 1, "REVIEW_REQUIRED": 2, "NOT_RUN": 3, "BLOCKED": 4}
NULL_POLICY_ALLOWED = {
    "null_if_unknown", "unknown", "preserve_null_status", "null_if_empty", "null",
    "always_null_in_mapping", "null_never_processing_time", "fallback_observation_id",
    "deterministic_source_file_locator_hash", "sha256_of_phase1_content_fields",
    "source_raw_hash", "partial_when_semantic_field_missing", "empty_array", "not_run",
    "unknown_never_internal_city_id", 1, False,
}


class ValidationError(ValueError):
    """Invalid validation invocation or snapshot layout."""


def _utc_now() -> str:
    return datetime.now(timezone.utc).isoformat()


def _empty(value: Any) -> bool:
    return value is None or value == ""


def _code_root() -> Path:
    """Distribution root containing src/, configs/ and tests/; name differs per checkout."""
    return Path(__file__).resolve().parents[3]


def _load_standard(project_root: Path) -> dict[str, Any] | None:
    try:
        from .standard import load_standard
        base = Path(project_root)
        for candidate in (base, base / "national-agent", _code_root()):
            if (candidate / "configs" / "rads_v1.json").is_file():
                return load_standard(candidate)
        return None
    except Exception:
        return None


def _core_fields(project_root: Path) -> tuple[str, ...]:
    standard = _load_standard(project_root)
    if standard:
        fields = standard.get("core_fields") or standard.get("CORE_FIELDS")
        if fields:
            return tuple(str(field) for field in fields)
    return FALLBACK_CORE_FIELDS


def _read_csv_ids(path: Path, column: str) -> set[str]:
    if not path.is_file():
        return set()
    with path.open("r", encoding="utf-8-sig", newline="") as handle:
        reader = csv.DictReader(handle)
        if not reader.fieldnames or column not in reader.fieldnames:
            return set()
        return {str(row[column]) for row in reader if row.get(column) not in (None, "")}


def _manifest_path(snapshot_dir: Path) -> Path | None:
    for name in ("manifest.json", "snapshot_manifest.json", "DATA_RELEASE_MANIFEST.json", "release.json"):
        path = snapshot_dir / name
        if path.is_file():
            return path
    return None


def _manifest_files(manifest: Mapping[str, Any]) -> list[dict[str, Any]]:
    raw = manifest.get("files", manifest.get("artifacts", []))
    if isinstance(raw, Mapping):
        raw = [{"path": path, **(value if isinstance(value, Mapping) else {})} for path, value in raw.items()]
    if not isinstance(raw, list):
        return []
    return [item for item in raw if isinstance(item, Mapping) and item.get("path")]


def _dataset_name(path: Path) -> str | None:
    return next((name for name in DATASET_TRACE_FIELDS if name in path.parts or path.stem == name), None)


def _trace_fields_for(path: Path) -> tuple[str, ...]:
    return DATASET_TRACE_FIELDS.get(_dataset_name(path) or "", ("record_id", "message_id", "source_observation_id", "source_file_id", "content_hash"))


def _required_fields_for(path: Path, core_fields: tuple[str, ...]) -> tuple[str, ...]:
    dataset = _dataset_name(path)
    if dataset == "classification_input":
        return ("message_id", "content_hash", "title_masked", "content_masked", "schema_version", "cleaning_version", "classification_status")
    if dataset == "current_message_index":
        return ("message_id", "content_hash", "version_no", "source_file_id")
    if dataset == "history_versions":
        return ("source_observation_id", "message_id", "version_no", "source_file_id", "is_current")
    return core_fields


def _check(status: str, summary: str, **details: Any) -> dict[str, Any]:
    return {"status": status, "summary": summary, **details}


def _overall(checks: Mapping[str, Mapping[str, Any]]) -> str:
    statuses = {item["status"] for item in checks.values()}
    if "FAIL" in statuses:
        return "FAIL"
    if "BLOCKED" in statuses:
        return "BLOCKED"
    if "REVIEW_REQUIRED" in statuses:
        return "REVIEW_REQUIRED"
    if "NOT_RUN" in statuses:
        return "NOT_RUN"
    return "PASS"


def _pointer_check(snapshot_dir: Path, *, expected_snapshot: Path | None = None, pre_publish: bool = False) -> dict[str, Any]:
    pointer = snapshot_dir / "CURRENT"
    if not pointer.is_file():
        return _check(
            "NOT_RUN", "CURRENT pointer not present", pointer=str(pointer),
            reason="pre_publish" if pre_publish else "no_current_pointer",
        )
    try:
        target = Path(pointer.read_text(encoding="utf-8").strip())
    except Exception as exc:
        return _check("FAIL", "CURRENT pointer unreadable", error_type=type(exc).__name__)
    if not target.is_absolute():
        target = snapshot_dir / target
    try:
        target.resolve().relative_to(snapshot_dir.resolve())
    except ValueError:
        return _check("FAIL", "CURRENT pointer escapes snapshot directory")
    matches_expected = expected_snapshot is None or target.resolve() == expected_snapshot.resolve()
    status = "PASS" if target.exists() and matches_expected else ("REVIEW_REQUIRED" if target.exists() else "FAIL")
    return _check(
        status, "CURRENT pointer target existence" if matches_expected else "CURRENT points to a different snapshot",
        target=str(target), exists=target.exists(), matches_requested_snapshot=matches_expected,
    )


def _hash_check(snapshot_dir: Path, manifest: Mapping[str, Any]) -> dict[str, Any]:
    entries = _manifest_files(manifest)
    if not entries:
        return _check("NOT_RUN", "manifest has no file hash entries")
    verified = 0
    expected_count = 0
    mismatches: list[str] = []
    for entry in entries:
        relative = str(entry["path"])
        path = Path(relative)
        if not path.is_absolute():
            path = snapshot_dir / path
        expected = entry.get("sha256")
        if not expected:
            continue
        expected_count += 1
        if not path.is_file():
            mismatches.append(relative)
            continue
        if sha256_file(path) == str(expected):
            verified += 1
        else:
            mismatches.append(relative)
    status = "NOT_RUN" if expected_count == 0 else ("PASS" if not mismatches and verified == expected_count else "FAIL")
    return _check(status, "manifest SHA256 verification", expected=expected_count, verified=verified, mismatches=mismatches[:20], mismatch_count=len(mismatches))


def _rollback_check(snapshot_dir: Path, manifest: Mapping[str, Any]) -> dict[str, Any]:
    candidates = [
        snapshot_dir / "rollback_validation.json",
        snapshot_dir / "release" / "rollback_validation.json",
        snapshot_dir.parent / "rollback_validation.json",
    ]
    for path in candidates:
        evidence = read_json(path)
        if isinstance(evidence, Mapping):
            status = str(evidence.get("status", "")).upper()
            if status in {"PASS", "PASSED"}:
                return _check("PASS", "rollback evidence present", evidence_path=str(path))
            if status in {"FAIL", "FAILED"}:
                return _check("FAIL", "rollback evidence reports failure", evidence_path=str(path))
            return _check("REVIEW_REQUIRED", "rollback evidence present but not approved", evidence_path=str(path))
    publication = manifest.get("publication", {})
    if isinstance(publication, Mapping) and publication.get("rollback_tested") is True:
        return _check("REVIEW_REQUIRED", "manifest claims rollback tested; independent evidence absent")
    return _check("NOT_RUN", "rollback not executed by validation", reason="no_rollback_evidence")


def _load_privacy_scanner() -> Callable[[Any], Any] | None:
    try:
        from ..privacy.redaction import contains_sensitive_patterns
        return contains_sensitive_patterns
    except Exception:
        return None


def _new_dataset_stats(core_fields: tuple[str, ...]) -> dict[str, Any]:
    return {
        "files": 0,
        "rows_total": 0,
        "rows_scanned": 0,
        "schemas": {},
        "fields": {
            field: {
                "applicability": "NOT_APPLICABLE",
                "arrow_type": None,
                "missing_count": None,
                "missing_denominator": None,
            }
            for field in core_fields
        },
        "null_or_empty_by_field": {},
        "unexpected_missing_by_field": {},
        "city_field_applicability": "NOT_APPLICABLE",
        "city_rows_checked": 0,
        "unknown_city_rows": 0,
        "missing_mapping_version": 0,
        "classification_status_applicability": "NOT_APPLICABLE",
        "classification_rows_checked": 0,
        "not_run_rows": 0,
        "classified_rows": 0,
        "invalid_rows": 0,
        "trace_missing_by_field": {},
        "unregistered_source_file_rows": 0,
        "incremental_batch_rows_accepted": 0,
        "incremental_batch_rows_hash_mismatch": 0,
        "incremental_batch_rows_hash_not_applicable": 0,
        "version_values": {},
    }


def _dataset_check_summary(stats: Mapping[str, Mapping[str, Any]]) -> dict[str, Any]:
    return {
        name: {key: value for key, value in item.items() if key not in {"schemas", "version_values"}}
        for name, item in stats.items()
    }


def _ensure_phase2_evidence_dir(
    evidence_dir: str | Path,
    *,
    project_root: str | Path | None = None,
    candidate_root: str | Path | None = None,
    phase1_warehouse: str | Path | None = None,
    state_dir: str | Path | None = None,
    formal_snapshot: str | Path | None = None,
) -> Path:
    root = Path(project_root).resolve() if project_root else Path(__file__).resolve().parents[4]
    evidence = Path(evidence_dir).resolve()
    protected = [root / "data", root / "__MACOSX", root / "warehouse", root / "_phase1_evidence", root / "_phase0_audit", root / "_upstream", root / "national-agent", _code_root()]
    if candidate_root is not None:
        protected.extend([Path(candidate_root).resolve() / "snapshots", Path(candidate_root).resolve() / "state"])
    if phase1_warehouse is not None:
        protected.append(Path(phase1_warehouse).resolve())
    if state_dir is not None:
        protected.append(Path(state_dir).resolve())
    if formal_snapshot is not None:
        protected.append(Path(formal_snapshot).resolve())
    for path in protected:
        resolved = path.resolve()
        if evidence == resolved or evidence.is_relative_to(resolved):
            raise ValueError(f"Phase 2 evidence must not enter protected formal path: {evidence}")
    evidence.mkdir(parents=True, exist_ok=True)
    return evidence


def validate_snapshot(
    snapshot_dir: str | Path,
    phase1_warehouse: str | Path,
    evidence_dir: str | Path,
    *,
    project_root: str | Path | None = None,
    max_rows: int | None = None,
) -> dict[str, Any]:
    """Validate a candidate snapshot and write PII-safe acceptance evidence.

    The function reads candidate and Phase 1 Parquet/CSV/JSON only. It does not
    publish, roll back, train, access network, or use GPU.
    """
    started = time.perf_counter()
    snapshot = Path(snapshot_dir).resolve()
    phase1 = Path(phase1_warehouse).resolve()
    root = Path(project_root).resolve() if project_root else Path(__file__).resolve().parents[4]
    evidence = _ensure_phase2_evidence_dir(
        evidence_dir, project_root=root, phase1_warehouse=phase1, formal_snapshot=snapshot,
    )
    if not snapshot.exists():
        result = {
            "generated_at": _utc_now(), "status": "BLOCKED", "snapshot_dir": str(snapshot),
            "phase1_warehouse": str(phase1), "evidence_dir": str(evidence),
            "checks": {"snapshot_presence": _check("BLOCKED", "candidate snapshot does not exist")},
            "raw_text_in_evidence": False, "network_used": False, "gpu_used": False,
        }
        write_json_atomic(evidence / "validation.json", result)
        _write_acceptance_md(evidence / "DATA_QUALITY_ACCEPTANCE.md", result)
        return result

    container = snapshot
    active_snapshot = snapshot
    if snapshot.parent.name == "snapshots" and _manifest_path(snapshot) is not None:
        container = snapshot.parent.parent
        active_snapshot = snapshot
    pointer = container / "CURRENT"
    if active_snapshot == container and pointer.is_file() and _manifest_path(container) is None:
        try:
            pointer_target = Path(pointer.read_text(encoding="utf-8").strip())
            if not pointer_target.is_absolute():
                pointer_target = container / pointer_target
            pointer_target.resolve().relative_to(container.resolve())
            active_snapshot = pointer_target
        except (OSError, ValueError):
            active_snapshot = container
    manifest_path = _manifest_path(active_snapshot)
    manifest = read_json(manifest_path, {}) if manifest_path else {}
    if not isinstance(manifest, Mapping):
        manifest = {}
    paths = parquet_paths(active_snapshot)
    phase1_paths = parquet_paths(phase1 / "silver" / "messages")
    core_fields = _core_fields(root)
    standard = _load_standard(root)
    field_policies = {str(item.get("name")): item.get("null_policy") for item in (standard or {}).get("fields", []) if isinstance(item, Mapping)}
    standard_validator = None
    if standard:
        try:
            from .standard import validate_standard_record
            standard_validator = validate_standard_record
        except Exception:
            standard_validator = None
    registry_path = phase1 / "manifests" / "source_file_registry.csv"
    registry_ids = _read_csv_ids(registry_path, "source_file_id")
    registry_applicable = manifest.get("phase1_registry_applicable") is not False
    registry_missing = bool(registry_applicable and not registry_ids)
    incremental_sources: dict[str, str] = {}
    incremental_source_entries = manifest.get("incremental_sources", [])
    if isinstance(incremental_source_entries, Sequence) and not isinstance(incremental_source_entries, (str, bytes)):
        for entry in incremental_source_entries:
            if not isinstance(entry, Mapping):
                continue
            source_file_id = entry.get("source_file_id")
            file_sha256 = entry.get("file_sha256")
            if source_file_id not in (None, "") and file_sha256 not in (None, ""):
                incremental_sources[str(source_file_id)] = str(file_sha256)
    pilot_path = phase1 / "releases" / "classification_pilot" / "pilot_all.parquet"
    pilot_ids: set[str] = set()
    if pilot_path.is_file():
        pilot_ids = _read_parquet_ids(pilot_path, "message_id")

    checks: dict[str, dict[str, Any]] = {}
    checks["record_destination"] = _check(
        "PASS", "candidate and Phase 1 destinations recorded",
        snapshot_dir=str(snapshot), phase1_warehouse=str(phase1), evidence_dir=str(evidence),
        phase1_mutation=False,
    )
    candidate_rows = 0
    candidate_bytes = 0
    phase1_rows = 0
    phase1_bytes = 0
    unreadable_paths: set[Path] = set()
    for path in phase1_paths:
        phase1_rows += pq.ParquetFile(path).metadata.num_rows
        phase1_bytes += path.stat().st_size
    dataset_stats = {name: _new_dataset_stats(core_fields) for name in DATASET_ORDER}
    for path in paths:
        candidate_bytes += path.stat().st_size
        dataset = _dataset_name(path)
        if dataset is not None:
            dataset_stats[dataset]["files"] += 1
        try:
            rows = pq.ParquetFile(path).metadata.num_rows
            candidate_rows += rows
            if dataset is not None:
                dataset_stats[dataset]["rows_total"] += rows
        except Exception as exc:
            unreadable_paths.add(path)
    checks["quantity"] = _check(
        "FAIL" if not paths or unreadable_paths else "PASS", "candidate Parquet inventory",
        candidate_files=len(paths), candidate_rows=candidate_rows, candidate_bytes=candidate_bytes,
        phase1_silver_files=len(phase1_paths), phase1_silver_rows=phase1_rows, phase1_silver_bytes=phase1_bytes,
        by_dataset={name: {"files": item["files"], "rows_total": item["rows_total"]} for name, item in dataset_stats.items()},
        unreadable_files=[str(path.relative_to(active_snapshot)) for path in unreadable_paths],
        row_count_final=not unreadable_paths,
    )

    null_counts: Counter[str] = Counter()
    unexpected_missing: Counter[str] = Counter()
    schema_missing: Counter[str] = Counter()
    schema_missing_by_dataset: dict[str, Counter[str]] = {name: Counter() for name in DATASET_ORDER}
    schemas: dict[str, list[str]] = {}
    mapping_unknown = 0
    mapping_version_missing = 0
    trace_missing: Counter[str] = Counter()
    trace_unregistered = 0
    incremental_batch_rows_accepted = 0
    incremental_batch_rows_hash_mismatch = 0
    incremental_batch_rows_hash_not_applicable = 0
    sensitive_rows = 0
    sensitive_flags: Counter[str] = Counter()
    internal_raw_pattern_rows = 0
    internal_raw_flags: Counter[str] = Counter()
    masked_scan_missing_rows = 0
    validity_empty = 0
    public_invalid = 0
    standard_invalid_rows = 0
    standard_errors: Counter[str] = Counter()
    version_values: dict[str, set[str]] = {name: set() for name in ("pipeline_version", "schema_version", "taxonomy_version", "data_snapshot_id")}
    classification_rows = 0
    classification_not_run = 0
    classification_invalid = 0
    classification_unmatched_pilot = 0
    classification_reasons: Counter[str] = Counter()
    contract_rows = 0
    contract_invalid = 0
    contract_error_codes: Counter[str] = Counter()
    contract_counts: Counter[str] = Counter()
    contract_paths: set[Path] = set()
    current_index: dict[str, dict[str, Any]] | Path | None = None
    contract_index_load_error: dict[str, str] | None = None
    contract_validation_attempted = False
    classification_validator = None
    try:
        from .contracts import CLASSIFICATION_REQUIRED_FIELDS, validate_classification_results
        classification_validator = validate_classification_results
        required_classification = set(CLASSIFICATION_REQUIRED_FIELDS)
        contract_paths = set()
        for path in paths:
            try:
                if required_classification <= set(pq.ParquetFile(path).schema_arrow.names):
                    contract_paths.add(path)
            except Exception:
                continue
        if contract_paths:
            index_dir = active_snapshot / "datasets" / "current_message_index"
            if index_dir.is_dir():
                current_index = index_dir
            else:
                index_paths = parquet_paths(active_snapshot / "datasets" / "current_message_index")
                if not index_paths and len(phase1_paths) == 1:
                    index_paths = phase1_paths
                if index_paths:
                    current_index = index_paths[0] if len(index_paths) == 1 else index_dir
            if current_index is None:
                contract_index_load_error = {"error_type": "MissingCurrentIndex"}
    except Exception as exc:
        contract_index_load_error = {"error_type": type(exc).__name__}
        contract_paths = set()
        current_index = None

    if contract_paths and current_index is not None and classification_validator is not None and contract_index_load_error is None:
        contract_validation_attempted = True
        index_adapter = None
        try:
            from .contracts import _load_current_index as load_contract_current_index
            index_adapter = load_contract_current_index(current_index)
            contract_result = classification_validator(
                _iter_contract_rows(sorted(contract_paths), max_rows), index_adapter,
                expected_taxonomy_version=manifest.get("taxonomy_version"),
                accepted_sink=lambda row: None, rejected_sink=lambda row: None,
            )
            contract_rows += int(contract_result.get("row_count", contract_result.get("accepted_row_count", 0) + contract_result.get("rejected_row_count", 0)))
            if not contract_result.get("valid"):
                rejected = contract_result.get("rejected_rows")
                contract_invalid += int(contract_result.get("rejected_row_count", len(rejected) if isinstance(rejected, list) else contract_result.get("row_count", 0)))
            for error in contract_result.get("errors", []):
                contract_error_codes[str(error.get("code", "unspecified"))] += 1
            for key in ("matched", "duplicates", "stale", "expired", "unmatched"):
                contract_counts[key] += int(contract_result.get(key, 0))
        except Exception as exc:
            contract_index_load_error = {"error_type": type(exc).__name__}
        finally:
            if index_adapter is not None and hasattr(index_adapter, "close"):
                index_adapter.close()
    scanned = 0
    contains_sensitive_patterns = _load_privacy_scanner()

    taxonomy_ids: set[str] = set()
    taxonomy_load_error: str | None = None
    taxonomy_path = next(
        (path for path in (root / "configs" / "taxonomy.yaml", root / "national-agent" / "configs" / "taxonomy.yaml", _code_root() / "configs" / "taxonomy.yaml") if path.is_file()),
        root / "configs" / "taxonomy.yaml",
    )
    if taxonomy_path.is_file():
        try:
            import yaml
            taxonomy_ids = {str(item["label_id"]) for item in yaml.safe_load(taxonomy_path.read_text(encoding="utf-8"))["labels"]}
        except Exception as exc:
            taxonomy_ids = set()
            taxonomy_load_error = type(exc).__name__

    current_key_db = sqlite3.connect("")
    current_key_db.execute("PRAGMA temp_store=FILE")
    current_key_db.execute("PRAGMA cache_size=-32768")
    current_key_db.execute("CREATE TABLE current_message_ids (message_id TEXT PRIMARY KEY) WITHOUT ROWID")
    current_key_db.execute("CREATE TABLE current_identity_keys (identity_key TEXT PRIMARY KEY) WITHOUT ROWID")
    current_key_db.execute("CREATE TABLE standard_observation_ids (observation_id TEXT PRIMARY KEY) WITHOUT ROWID")
    current_key_db.execute("CREATE TABLE history_observation_ids (observation_id TEXT PRIMARY KEY) WITHOUT ROWID")
    current_key_db.execute("CREATE TABLE standard_current_messages (message_id TEXT PRIMARY KEY) WITHOUT ROWID")
    current_message_missing_ids = 0
    current_message_duplicate_rows = 0
    current_message_distinct_ids = 0
    current_identity_missing_keys = 0
    current_identity_duplicate_rows = 0
    current_identity_distinct_keys = 0
    standard_observation_missing_ids = 0
    standard_observation_duplicate_rows = 0
    standard_observation_distinct_ids = 0
    history_observation_missing_ids = 0
    history_observation_duplicate_rows = 0
    history_observation_distinct_ids = 0
    standard_current_missing_ids = 0
    standard_current_duplicate_rows = 0
    standard_current_distinct_ids = 0

    for path in paths:
        if path in unreadable_paths:
            schemas[str(path.relative_to(active_snapshot))] = ["<unreadable>"]
            continue
        parquet = pq.ParquetFile(path)
        names = parquet.schema_arrow.names
        dataset = _dataset_name(path)
        ds = dataset_stats.get(dataset or "")
        relative_path = str(path.relative_to(active_snapshot))
        schemas[relative_path] = list(names)
        if ds is not None:
            ds["schemas"][relative_path] = list(names)
        required_fields = _required_fields_for(path, core_fields)
        for field in required_fields:
            if field not in names:
                schema_missing[field] += 1
                if ds is not None:
                    schema_missing_by_dataset[dataset][field] += 1
        if ds is not None:
            for field in core_fields:
                if field in names:
                    state = ds["fields"][field]
                    if state["applicability"] != "APPLICABLE":
                        state["missing_count"] = 0
                        state["missing_denominator"] = 0
                    state["applicability"] = "APPLICABLE"
                    state["arrow_type"] = str(parquet.schema_arrow.field(field).type)
            city_fields = [field for field in ("source_city_code", "city_code", "internal_city_id") if field in names]
            ds["city_field_applicability"] = "APPLICABLE" if city_fields else "NOT_APPLICABLE"
            ds["classification_status_applicability"] = "APPLICABLE" if "classification_status" in names else "NOT_APPLICABLE"
        columns = [field for field in core_fields if field in names]
        columns += [field for field in (*TEXT_FIELDS, *MASKED_TEXT_FIELDS, "valid_for", "eligible_for_public_case", "mapping_version", "mapping_status", "source_city_code", "source_file_id", "source_file_sha256", "identity_key", "label_id", "taxonomy_version", "classification_model_version", "model_version", "classification_status", "review_status", "status", "standard_version") if field in names and field not in columns]
        columns += [field for field in version_values if field in names and field not in columns]
        columns += [field for field in ("record_id", "message_id", "source_observation_id", "content_hash", "topic_l1_id", "topic_l2_id", "confidence", "classified_at", "is_current") if field in names and field not in columns]
        if path in contract_paths:
            columns = list(names)
        is_standard_dataset = dataset == "standard_observations"
        trace_fields = _trace_fields_for(path)
        for batch in parquet.iter_batches(batch_size=4096, columns=columns, use_threads=True):
            batch_rows = batch.to_pylist()
            batch_scanned = 0
            current_batch_ids: list[str] = []
            current_batch_identity_keys: list[str] = []
            standard_batch_observation_ids: list[str] = []
            history_batch_observation_ids: list[str] = []
            standard_batch_current_ids: list[str] = []
            for row in batch_rows:
                if max_rows is not None and scanned >= max_rows:
                    break
                scanned += 1
                batch_scanned += 1
                if dataset == "current_message_index":
                    current_message_id = row.get("message_id")
                    if current_message_id in (None, ""):
                        current_message_missing_ids += 1
                    else:
                        current_batch_ids.append(str(current_message_id))
                    current_identity_key = row.get("identity_key")
                    if current_identity_key in (None, ""):
                        current_identity_missing_keys += 1
                    else:
                        current_batch_identity_keys.append(str(current_identity_key))
                if dataset in {"standard_observations", "history_versions"}:
                    observation_id = row.get("source_observation_id")
                    if observation_id in (None, ""):
                        if dataset == "standard_observations":
                            standard_observation_missing_ids += 1
                        else:
                            history_observation_missing_ids += 1
                    elif dataset == "standard_observations":
                        standard_batch_observation_ids.append(str(observation_id))
                    else:
                        history_batch_observation_ids.append(str(observation_id))
                if dataset == "standard_observations" and row.get("is_current") is True:
                    message_id = row.get("message_id")
                    if message_id in (None, ""):
                        standard_current_missing_ids += 1
                    else:
                        standard_batch_current_ids.append(str(message_id))
                if ds is not None:
                    ds["rows_scanned"] += 1
                for field in core_fields:
                    if field in row and _empty(row.get(field)):
                        null_counts[field] += 1
                        if ds is not None and ds["fields"][field]["applicability"] == "APPLICABLE":
                            ds["fields"][field]["missing_count"] += 1
                            ds["null_or_empty_by_field"][field] = ds["fields"][field]["missing_count"]
                        if field in field_policies and field_policies[field] not in NULL_POLICY_ALLOWED:
                            unexpected_missing[field] += 1
                            if ds is not None and ds["fields"][field]["applicability"] == "APPLICABLE":
                                ds["unexpected_missing_by_field"][field] = ds["unexpected_missing_by_field"].get(field, 0) + 1
                city = row.get("source_city_code") if "source_city_code" in row else row.get("city_code")
                city_unknown = city is None or str(city).strip().lower() in {"", "unknown", "unknown_city", "未知"}
                if city_unknown:
                    mapping_unknown += 1
                if ds is not None and ds["city_field_applicability"] == "APPLICABLE":
                    dataset_city = city if city is not None else row.get("internal_city_id")
                    ds["city_rows_checked"] += 1
                    if dataset_city is None or str(dataset_city).strip().lower() in {"", "unknown", "unknown_city", "未知"}:
                        ds["unknown_city_rows"] += 1
                if "mapping_version" in row and _empty(row.get("mapping_version")):
                    mapping_version_missing += 1
                    if ds is not None:
                        ds["missing_mapping_version"] += 1
                for field in trace_fields:
                    if field not in row or _empty(row.get(field)):
                        trace_missing[field] += 1
                        if ds is not None:
                            ds["trace_missing_by_field"][field] = ds["trace_missing_by_field"].get(field, 0) + 1
                source_file_id = row.get("source_file_id")
                source_file_id_text = str(source_file_id) if source_file_id not in (None, "") else ""
                registered_incremental_hash = incremental_sources.get(source_file_id_text)
                incremental_hash_matches = bool(
                    registered_incremental_hash is not None
                    and row.get("source_file_sha256") not in (None, "")
                    and str(row.get("source_file_sha256")) == registered_incremental_hash
                )
                if registered_incremental_hash is not None:
                    if dataset == "history_versions":
                        incremental_batch_rows_accepted += 1
                        incremental_batch_rows_hash_not_applicable += 1
                        if ds is not None:
                            ds["incremental_batch_rows_accepted"] += 1
                            ds["incremental_batch_rows_hash_not_applicable"] += 1
                    elif incremental_hash_matches:
                        incremental_batch_rows_accepted += 1
                        if ds is not None:
                            ds["incremental_batch_rows_accepted"] += 1
                    else:
                        incremental_batch_rows_hash_mismatch += 1
                        trace_unregistered += 1
                        if ds is not None:
                            ds["incremental_batch_rows_hash_mismatch"] += 1
                            ds["unregistered_source_file_rows"] += 1
                elif registry_applicable and source_file_id_text and source_file_id_text not in registry_ids:
                    trace_unregistered += 1
                    if ds is not None:
                        ds["unregistered_source_file_rows"] += 1
                if contains_sensitive_patterns:
                    raw_flags: set[str] = set()
                    for field in TEXT_FIELDS:
                        if field in row:
                            raw_flags.update(contains_sensitive_patterns(row.get(field)))
                    masked_fields_present = [field for field in MASKED_TEXT_FIELDS if field in row]
                    masked_flags: set[str] = set()
                    for field in masked_fields_present:
                        masked_flags.update(contains_sensitive_patterns(row.get(field)))
                    if is_standard_dataset:
                        # L2 internal standardization may retain raw PII; only masked/projection fields are release-scanned.
                        if raw_flags:
                            internal_raw_pattern_rows += 1
                            internal_raw_flags.update(raw_flags)
                        if not masked_fields_present:
                            masked_scan_missing_rows += 1
                        flags = masked_flags
                    else:
                        # Classification/current-index/publish representations must not expose raw or masked PII.
                        flags = raw_flags | masked_flags
                    if flags:
                        sensitive_rows += 1
                        sensitive_flags.update(flags)
                valid_for = row.get("valid_for")
                if "valid_for" in row and not valid_for:
                    validity_empty += 1
                if "eligible_for_public_case" in row and row.get("eligible_for_public_case") is False:
                    public_invalid += 1
                if is_standard_dataset and standard_validator is not None:
                    errors = standard_validator(row, standard)
                    if errors:
                        standard_invalid_rows += 1
                        for error in errors:
                            text = str(error)
                            rule_id = text.split(":", 1)[0].split(" ", 1)[0]
                            standard_errors[rule_id or "unspecified_rule"] += 1
                for field in version_values:
                    if field in row and not _empty(row.get(field)):
                        value = str(row[field])
                        version_values[field].add(value)
                        if ds is not None:
                            ds["version_values"].setdefault(field, set()).add(value)
                if ds is not None and ds["classification_status_applicability"] == "APPLICABLE":
                    ds["classification_rows_checked"] += 1
                if row.get("classification_status") == "not_run":
                    classification_not_run += 1
                    if ds is not None and ds["classification_status_applicability"] == "APPLICABLE":
                        ds["not_run_rows"] += 1
                if "label_id" in row and not _empty(row.get("label_id")):
                    classification_rows += 1
                    if ds is not None:
                        ds["classified_rows"] += 1
                    label_id = str(row["label_id"])
                    reasons = []
                    if taxonomy_ids and label_id not in taxonomy_ids:
                        reasons.append("unknown_label")
                    if row.get("classification_status") == "unclassified":
                        reasons.append("unclassified_has_label")
                    if row.get("review_status") == "approved" and row.get("is_gold") is False:
                        reasons.append("approved_marked_non_gold")
                    if pilot_ids and row.get("message_id") not in (None, "") and str(row["message_id"]) not in pilot_ids:
                        classification_unmatched_pilot += 1
                    if reasons:
                        classification_invalid += 1
                        if ds is not None:
                            ds["invalid_rows"] += 1
                        classification_reasons.update(reasons)
            if current_batch_ids:
                before = current_key_db.total_changes
                current_key_db.executemany("INSERT OR IGNORE INTO current_message_ids VALUES (?)", [(value,) for value in current_batch_ids])
                inserted = current_key_db.total_changes - before
                current_message_distinct_ids += inserted
                current_message_duplicate_rows += len(current_batch_ids) - inserted
            if current_batch_identity_keys:
                before = current_key_db.total_changes
                current_key_db.executemany("INSERT OR IGNORE INTO current_identity_keys VALUES (?)", [(value,) for value in current_batch_identity_keys])
                inserted = current_key_db.total_changes - before
                current_identity_distinct_keys += inserted
                current_identity_duplicate_rows += len(current_batch_identity_keys) - inserted
            for table, values, counter_name, duplicate_name in (
                ("standard_observation_ids", standard_batch_observation_ids, "standard_observation_distinct_ids", "standard_observation_duplicate_rows"),
                ("history_observation_ids", history_batch_observation_ids, "history_observation_distinct_ids", "history_observation_duplicate_rows"),
                ("standard_current_messages", standard_batch_current_ids, "standard_current_distinct_ids", "standard_current_duplicate_rows"),
            ):
                if not values:
                    continue
                before = current_key_db.total_changes
                current_key_db.executemany(f"INSERT OR IGNORE INTO {table} VALUES (?)", [(value,) for value in values])
                inserted = current_key_db.total_changes - before
                if counter_name == "standard_observation_distinct_ids":
                    standard_observation_distinct_ids += inserted
                    standard_observation_duplicate_rows += len(values) - inserted
                elif counter_name == "history_observation_distinct_ids":
                    history_observation_distinct_ids += inserted
                    history_observation_duplicate_rows += len(values) - inserted
                else:
                    standard_current_distinct_ids += inserted
                    standard_current_duplicate_rows += len(values) - inserted
            if ds is not None:
                for field in core_fields:
                    if ds["fields"][field]["applicability"] == "APPLICABLE":
                        ds["fields"][field]["missing_denominator"] += batch_scanned
            if max_rows is not None and scanned >= max_rows:
                break

    current_key_db.close()
    current_rows_total = dataset_stats["current_message_index"]["rows_total"]
    checks["current_primary_key"] = _check(
        "NOT_RUN" if not current_rows_total else ("FAIL" if current_message_missing_ids or current_message_duplicate_rows else "PASS"),
        "current_message_index.message_id uniqueness and presence",
        rows_total=current_rows_total, rows_scanned=dataset_stats["current_message_index"]["rows_scanned"],
        distinct_message_ids=current_message_distinct_ids, duplicate_message_id_rows=current_message_duplicate_rows,
        missing_message_id_rows=current_message_missing_ids,
    )
    checks["current_identity_key"] = _check(
        "NOT_RUN" if not current_rows_total else ("FAIL" if current_identity_missing_keys or current_identity_duplicate_rows else "PASS"),
        "current_message_index.identity_key uniqueness and presence",
        rows_total=current_rows_total, rows_scanned=dataset_stats["current_message_index"]["rows_scanned"],
        distinct_identity_keys=current_identity_distinct_keys, duplicate_identity_key_rows=current_identity_duplicate_rows,
        missing_identity_key_rows=current_identity_missing_keys,
    )
    standard_rows_total = dataset_stats["standard_observations"]["rows_total"]
    history_rows_total = dataset_stats["history_versions"]["rows_total"]
    checks["DUP_STANDARD_PK"] = _check(
        "NOT_RUN" if not standard_rows_total else ("FAIL" if standard_observation_missing_ids or standard_observation_duplicate_rows else "PASS"),
        "standard_observations.source_observation_id uniqueness and presence",
        rows_total=standard_rows_total, rows_scanned=dataset_stats["standard_observations"]["rows_scanned"],
        distinct_source_observation_ids=standard_observation_distinct_ids,
        duplicate_source_observation_id_rows=standard_observation_duplicate_rows,
        missing_source_observation_id_rows=standard_observation_missing_ids,
    )
    checks["DUP_HISTORY_PK"] = _check(
        "NOT_RUN" if not history_rows_total else ("FAIL" if history_observation_missing_ids or history_observation_duplicate_rows else "PASS"),
        "history_versions.source_observation_id uniqueness and presence",
        rows_total=history_rows_total, rows_scanned=dataset_stats["history_versions"]["rows_scanned"],
        distinct_source_observation_ids=history_observation_distinct_ids,
        duplicate_source_observation_id_rows=history_observation_duplicate_rows,
        missing_source_observation_id_rows=history_observation_missing_ids,
    )
    checks["STANDARD_MULTI_CURRENT"] = _check(
        "NOT_RUN" if not standard_rows_total else ("FAIL" if standard_current_missing_ids or standard_current_duplicate_rows else "PASS"),
        "standard_observations has at most one is_current row per message_id",
        rows_total=standard_rows_total, rows_scanned=dataset_stats["standard_observations"]["rows_scanned"],
        distinct_current_message_ids=standard_current_distinct_ids,
        duplicate_current_message_id_rows=standard_current_duplicate_rows,
        missing_current_message_id_rows=standard_current_missing_ids,
    )
    for item in dataset_stats.values():
        for field, state in item["fields"].items():
            if state["applicability"] == "APPLICABLE":
                item["null_or_empty_by_field"].setdefault(field, 0)
        item["version_values"] = {field: sorted(values) for field, values in item["version_values"].items()}

    checks["schema"] = _check(
        "FAIL" if schema_missing else ("REVIEW_REQUIRED" if standard is None else "PASS"), "candidate required schema fields",
        required_fields=list(core_fields), missing_by_file=dict(schema_missing), schemas=schemas,
        missing_by_dataset={name: dict(counts) for name, counts in schema_missing_by_dataset.items() if counts},
        standard_loaded=standard is not None,
    )
    checks["validity"] = _check(
        "FAIL" if standard_invalid_rows else ("REVIEW_REQUIRED" if validity_empty or standard_validator is None else "PASS"), "standard record and task validity fields",
        rows_scanned=scanned, empty_valid_for=validity_empty, eligible_for_public_case_false=public_invalid,
        standard_config_loaded=standard is not None,
        standard_validator_used=standard_validator is not None, standard_invalid_rows=standard_invalid_rows,
        standard_rule_error_counts=dict(standard_errors),
        note="valid_for is task eligibility, not approval or gold status; eligible_for_public_case=false is a valid exclusion; unavailable standard rules never PASS",
    )
    checks["missingness"] = _check(
        "REVIEW_REQUIRED" if unexpected_missing else "PASS", "core-field null/empty counts with candidate null policies",
        null_or_empty_by_field=dict(null_counts), total_null_or_empty=sum(null_counts.values()),
        unexpected_missing_by_field=dict(unexpected_missing), null_policies_loaded=len(field_policies),
        count_scope=CUMULATIVE_COUNT_SCOPE,
        note="Legacy totals sum applicable fields across non-message dataset rows; use by_dataset[field].missing_denominator for rates.",
        by_dataset=_dataset_check_summary(dataset_stats),
    )
    checks["mapping"] = _check(
        "REVIEW_REQUIRED" if mapping_unknown or mapping_version_missing else "PASS", "city/version mapping coverage",
        unknown_city_rows=mapping_unknown, missing_mapping_version=mapping_version_missing,
        source_registry_ids_loaded=len(registry_ids),
        count_scope=CUMULATIVE_COUNT_SCOPE,
        note="Legacy unknown_city_rows retains the historical all-row cumulative semantics, including NOT_APPLICABLE representations; use by_dataset for applicable-only counts and denominators.",
        by_dataset=_dataset_check_summary(dataset_stats),
    )
    version_conflicts = {field: sorted(values) for field, values in version_values.items() if len(values) > 1}
    manifest_versions = {field: manifest.get(field) for field in version_values if field in manifest and field != "schema_version"}
    if "data_schema_version" in manifest:
        manifest_versions["schema_version"] = manifest.get("data_schema_version")
    manifest_mismatches = {
        field: value for field, value in manifest_versions.items()
        if version_values[field] and value not in (None, "") and str(value) not in version_values[field]
    }
    checks["version"] = _check(
        "FAIL" if version_conflicts or manifest_mismatches else "PASS", "snapshot/schema/pipeline/taxonomy version consistency",
        observed={field: sorted(values) for field, values in version_values.items()},
        conflicts=version_conflicts, manifest_mismatches=manifest_mismatches,
        by_dataset={name: item["version_values"] for name, item in dataset_stats.items()},
    )
    checks["traceability"] = _check(
        "FAIL" if trace_missing or trace_unregistered else ("REVIEW_REQUIRED" if registry_missing else "PASS"), "dataset-aware source identifiers and registry linkage",
        missing_by_field=dict(trace_missing), unregistered_source_file_rows=trace_unregistered,
        source_registry_path=str(registry_path), source_registry_applicable=registry_applicable,
        source_registry_missing=registry_missing,
        incremental_sources_registered=len(incremental_sources),
        incremental_batch_rows_accepted=incremental_batch_rows_accepted,
        incremental_batch_rows_hash_mismatch=incremental_batch_rows_hash_mismatch,
        incremental_batch_rows_hash_not_applicable=incremental_batch_rows_hash_not_applicable,
        source_registry_ids_loaded=len(registry_ids),
        required_by_dataset={name: list(fields) for name, fields in DATASET_TRACE_FIELDS.items()},
        by_dataset={name: {
            "rows_scanned": item["rows_scanned"],
            "trace_missing_by_field": item["trace_missing_by_field"],
            "unregistered_source_file_rows": item["unregistered_source_file_rows"],
            "incremental_batch_rows_accepted": item["incremental_batch_rows_accepted"],
            "incremental_batch_rows_hash_mismatch": item["incremental_batch_rows_hash_mismatch"],
            "incremental_batch_rows_hash_not_applicable": item["incremental_batch_rows_hash_not_applicable"],
        } for name, item in dataset_stats.items()},
        policy="classification_input requires message_id/content_hash only; history_versions requires source_observation_id/message_id/source_file_id and does not require content_hash.",
    )
    scan_status = "FAIL" if contains_sensitive_patterns is None else ("FAIL" if sensitive_rows else ("REVIEW_REQUIRED" if masked_scan_missing_rows else "PASS"))
    checks["sensitive_scan"] = _check(
        scan_status, "dataset-aware direct-identifier scan; values never emitted",
        rows_scanned=scanned, rows_with_patterns=sensitive_rows, flags=dict(sensitive_flags),
        internal_raw_pattern_rows=internal_raw_pattern_rows, internal_raw_flags=dict(internal_raw_flags),
        masked_scan_missing_rows=masked_scan_missing_rows,
        policy="standard_observations is L2 internal: raw title/content/reply PII is informational; masked fields are release-scanned. classification_input/current_index/publish data scan raw and masked fields and fail on matches.",
        residual_risk="pattern scan cannot prove absence of all personal or sensitive information",
    )
    has_classification = any({"label_id", "topic_l1", "classification_status"} & set(names) for names in schemas.values())
    if contract_index_load_error:
        classification_status = "FAIL"
    elif not has_classification or (classification_rows == 0 and classification_not_run > 0 and not contract_paths):
        classification_status = "NOT_RUN"
    elif classification_invalid or contract_invalid:
        classification_status = "FAIL"
    elif contract_paths and current_index is None:
        classification_status = "BLOCKED"
    else:
        classification_status = "PASS"
    checks["taxonomy"] = _check(
        "FAIL" if taxonomy_load_error else ("REVIEW_REQUIRED" if not taxonomy_path.is_file() else "PASS"),
        "taxonomy dependency availability", taxonomy_path=str(taxonomy_path),
        label_ids_loaded=len(taxonomy_ids), error_type=taxonomy_load_error,
    )
    checks["classification_contract_index"] = _check(
        "FAIL" if contract_index_load_error else ("PASS" if contract_validation_attempted else "NOT_RUN"),
        "classification current-index load and contract execution", error=contract_index_load_error,
        current_index_path=str(current_index) if isinstance(current_index, Path) else None,
        contract_paths=len(contract_paths),
    )
    checks["classification_writeback"] = _check(
        classification_status, "classification label/version/status consistency",
        classified_rows=classification_rows, not_run_rows=classification_not_run, invalid_rows=classification_invalid,
        reasons=dict(classification_reasons), unmatched_pilot_rows=classification_unmatched_pilot,
        taxonomy_ids_loaded=len(taxonomy_ids), pilot_ids_loaded=len(pilot_ids),
        contract_validator_used=contract_validation_attempted,
        contract_rows=contract_rows, contract_invalid_rows=contract_invalid,
        contract_error_codes=dict(contract_error_codes), contract_counts=dict(contract_counts),
        count_scope=CUMULATIVE_COUNT_SCOPE,
        note="Legacy not_run_rows sums all applicable dataset representations, not unique messages; history_versions is NOT_APPLICABLE when classification_status is absent.",
        by_dataset=_dataset_check_summary(dataset_stats),
    )
    checks["snapshot_hashes"] = _hash_check(active_snapshot, manifest)
    try:
        from .snapshot import verify_snapshot
    except Exception as exc:
        checks["snapshot_manifest_verification"] = _check(
            "NOT_RUN", "snapshot.verify_snapshot unavailable", error_type=type(exc).__name__,
        )
    else:
        try:
            if active_snapshot != container:
                snapshot_root = container
            elif active_snapshot.parent.name == "snapshots":
                snapshot_root = active_snapshot.parent.parent
            else:
                snapshot_root = active_snapshot.parent
            verified = verify_snapshot(snapshot_root, active_snapshot.name)
            checks["snapshot_manifest_verification"] = _check(
                "PASS" if verified.get("valid") else "FAIL", "snapshot.verify_snapshot result",
                valid=verified.get("valid"), counts=verified.get("counts"),
                manifest_sha256=verified.get("manifest_sha256"),
            )
        except Exception as exc:
            checks["snapshot_manifest_verification"] = _check(
                "FAIL", "snapshot.verify_snapshot rejected the candidate", error_type=type(exc).__name__,
            )
    checks["current_pointer"] = _pointer_check(
        container,
        expected_snapshot=active_snapshot if active_snapshot != container else None,
        pre_publish=active_snapshot != container and not (container / "CURRENT").is_file(),
    )
    checks["release_rollback"] = _rollback_check(active_snapshot, manifest)
    if active_snapshot != container and checks["release_rollback"]["status"] == "NOT_RUN":
        checks["release_rollback"] = _rollback_check(container, manifest)

    partial_scan = max_rows is not None and scanned < candidate_rows
    if partial_scan:
        for name in ("validity", "missingness", "mapping", "traceability", "sensitive_scan", "classification_writeback"):
            if checks[name]["status"] == "PASS":
                checks[name]["status"] = "REVIEW_REQUIRED"
                checks[name]["summary"] += " (partial row scan)"
                checks[name]["partial_scan"] = True
        for check_name in ("missingness", "mapping", "classification_writeback"):
            for item in checks[check_name].get("by_dataset", {}).values():
                if item["rows_scanned"] < item["rows_total"]:
                    item["partial_scan"] = True

    if snapshot == container and (container / "CURRENT").is_file():
        acceptance_scope = "candidate_root_current"
    elif active_snapshot != container and not (container / "CURRENT").is_file():
        acceptance_scope = "snapshot_content_pre_publish"
    else:
        acceptance_scope = "snapshot_content"
    result = {
        "generated_at": _utc_now(), "status": _overall(checks), "checks": checks,
        "snapshot_dir": str(snapshot), "candidate_root": str(container), "acceptance_scope": acceptance_scope,
        "phase1_warehouse": str(phase1), "evidence_dir": str(evidence),
        "manifest_path": str(manifest_path) if manifest_path else None,
        "candidate_files": len(paths), "candidate_rows": candidate_rows, "candidate_bytes": candidate_bytes,
        "phase1_silver_files": len(phase1_paths), "phase1_silver_rows": phase1_rows, "phase1_silver_bytes": phase1_bytes,
        "rows_scanned": scanned, "max_rows": max_rows, "partial_scan": partial_scan,
        "elapsed_seconds": round(time.perf_counter() - started, 6),
        "raw_text_in_evidence": False, "phase1_mutation": False,
        "model_training": False, "api_calls": False, "gpu_used": False, "network_used": False,
    }
    write_json_atomic(evidence / "validation.json", result)
    _write_acceptance_md(evidence / "DATA_QUALITY_ACCEPTANCE.md", result)
    return result


def _iter_contract_rows(paths: Sequence[Path], max_rows: int | None = None):
    scanned = 0
    for path in paths:
        parquet = pq.ParquetFile(path)
        for batch in parquet.iter_batches(batch_size=4096, use_threads=True):
            for row in batch.to_pylist():
                if max_rows is not None and scanned >= max_rows:
                    return
                scanned += 1
                yield row


def _load_current_index(paths: Sequence[Path]) -> dict[str, dict[str, Any]]:
    index: dict[str, dict[str, Any]] = {}
    columns = [field for field in ("record_id", "message_id", "content_hash", "version_no") if field in pq.ParquetFile(paths[0]).schema_arrow.names]
    for path in paths:
        parquet = pq.ParquetFile(path)
        available = [field for field in columns if field in parquet.schema_arrow.names]
        for batch in parquet.iter_batches(batch_size=65536, columns=available, use_threads=True):
            for row in batch.to_pylist():
                key = row.get("message_id") or row.get("record_id")
                if key not in (None, ""):
                    key = str(key)
                    if key in index:
                        raise ValidationError("duplicate message_id in current_message_index")
                    index[key] = row
    return index


def _evidence_status(value: Mapping[str, Any]) -> str:
    for key in ("status", "release_status", "result", "rollback"):
        item = value.get(key)
        if isinstance(item, Mapping):
            nested = _evidence_status(item)
            if nested != "NOT_RUN":
                return nested
        elif item is not None:
            text = str(item).upper()
            if text in {"PASS", "PASSED", "SUCCESS", "COMPLETED", "RELEASED", "PUBLISHED", "APPROVED"}:
                return "PASS"
            if text in {"FAIL", "FAILED", "FAILURE", "REJECTED", "ROLLED_BACK"}:
                return "FAIL"
            if text in {"REVIEW_REQUIRED", "REVIEW", "PENDING", "CANDIDATE", "PENDING_APPROVAL"}:
                return "REVIEW_REQUIRED"
    return "NOT_RUN"


def _evidence_snapshot_id(value: Mapping[str, Any]) -> str | None:
    for key in ("current_snapshot_id", "restored_snapshot_id", "snapshot_id", "snapshotId"):
        if value.get(key) not in (None, ""):
            return str(value[key])
    pointer = value.get("current_pointer")
    if pointer not in (None, ""):
        return Path(str(pointer)).name
    for key in ("snapshot", "release", "rollback", "rollback_drill"):
        item = value.get(key)
        if isinstance(item, Mapping):
            found = _evidence_snapshot_id(item)
            if found:
                return found
    return None


def _rollback_evidence_matches(value: Mapping[str, Any], snapshot_id: str) -> bool | None:
    for key in ("current_snapshot_id", "restored_snapshot_id"):
        if value.get(key) not in (None, ""):
            return str(value[key]) == str(snapshot_id)
    pointer = value.get("current_pointer")
    if pointer not in (None, ""):
        return Path(str(pointer)).name == str(snapshot_id)
    if value.get("snapshot_id") not in (None, ""):
        return str(value["snapshot_id"]) == str(snapshot_id)
    for key in ("rollback", "rollback_drill", "final_verification"):
        item = value.get(key)
        if isinstance(item, Mapping):
            matched = _rollback_evidence_matches(item, snapshot_id)
            if matched is not None:
                return matched
    return None


CONTENT_OPTIONAL_NOT_RUN = {"release_rollback", "classification_writeback", "classification_contract_index", "current_pointer"}
CONTENT_ALLOWED_REVIEWS = {"mapping", "current_pointer"}


def snapshot_content_status(validation_result: Mapping[str, Any]) -> dict[str, Any]:
    """Evaluate pre-publish content without treating post-drill NOT_RUN as failure."""
    checks = validation_result.get("checks")
    if not isinstance(checks, Mapping) or not checks:
        return {"status": "BLOCKED", "blocking_checks": ["validation_checks_missing"], "allowed_reviews": [], "production_approved": False}
    blockers: list[dict[str, str]] = []
    allowed_reviews: list[dict[str, str]] = []
    optional_not_run = set(CONTENT_OPTIONAL_NOT_RUN)
    quantity = checks.get("quantity", {}) if isinstance(checks, Mapping) else {}
    by_dataset = quantity.get("by_dataset", {}) if isinstance(quantity, Mapping) else {}
    dataset_checks = {
        "DUP_STANDARD_PK": "standard_observations", "STANDARD_MULTI_CURRENT": "standard_observations",
        "DUP_HISTORY_PK": "history_versions", "current_primary_key": "current_message_index",
        "current_identity_key": "current_message_index",
    }
    for check_name, dataset_name in dataset_checks.items():
        dataset_info = by_dataset.get(dataset_name, {}) if isinstance(by_dataset, Mapping) else {}
        if isinstance(dataset_info, Mapping) and int(dataset_info.get("rows_total") or 0) == 0:
            optional_not_run.add(check_name)
    for name, value in checks.items():
        item = value if isinstance(value, Mapping) else {}
        status = str(item.get("status", "NOT_RUN")).upper()
        if status in {"FAIL", "BLOCKED"}:
            blockers.append({"check": str(name), "status": status})
        elif status == "NOT_RUN" and name not in optional_not_run:
            blockers.append({"check": str(name), "status": status})
        elif status == "REVIEW_REQUIRED":
            if name in CONTENT_ALLOWED_REVIEWS:
                allowed_reviews.append({"check": str(name), "status": status})
            else:
                blockers.append({"check": str(name), "status": status})
    status = "BLOCKED" if blockers else ("REVIEW_REQUIRED" if allowed_reviews else "PASS")
    return {"status": status, "blocking_checks": blockers, "allowed_reviews": allowed_reviews, "production_approved": False}


def validate_release(
    candidate_root: str | Path,
    snapshot_id: str,
    evidence_dir: str | Path,
    prior_validation: Mapping[str, Any] | str | Path | None = None,
    *,
    release_manifest: Mapping[str, Any] | None = None,
    rollback_evidence: Mapping[str, Any] | None = None,
) -> dict[str, Any]:
    """Lightweight post-drill release checks without rescanning snapshot rows.

    ``prior_validation`` is referenced, never re-executed or counted as a new
    PASS. The root coordinator combines its content status with this release
    status explicitly.
    """
    started = time.perf_counter()
    root = Path(candidate_root).resolve()
    evidence = _ensure_phase2_evidence_dir(evidence_dir, candidate_root=root)
    expected_snapshot = root / "snapshots" / str(snapshot_id)
    expected_manifest_sha256 = sha256_file(expected_snapshot / "manifest.json") if (expected_snapshot / "manifest.json").is_file() else None
    checks: dict[str, dict[str, Any]] = {}

    pointer = root / "CURRENT"
    if not pointer.is_file():
        checks["current_pointer"] = _check("NOT_RUN", "CURRENT pointer not present", reason="pre_publish")
    else:
        try:
            target = Path(pointer.read_text(encoding="utf-8").strip())
            if not target.is_absolute():
                target = root / target
            target.resolve().relative_to(root.resolve())
            matches = target.resolve() == expected_snapshot.resolve()
            checks["current_pointer"] = _check(
                "PASS" if matches and expected_snapshot.exists() else "FAIL",
                "CURRENT points to requested snapshot" if matches else "CURRENT does not point to requested snapshot",
                target=str(target), expected=str(expected_snapshot), matches_requested_snapshot=matches,
            )
        except Exception as exc:
            checks["current_pointer"] = _check("FAIL", "CURRENT pointer invalid", error_type=type(exc).__name__)

    try:
        from .snapshot import verify_snapshot
    except Exception as exc:
        checks["snapshot_verification"] = _check("NOT_RUN", "snapshot.verify_snapshot unavailable", error_type=type(exc).__name__)
    else:
        try:
            verified = verify_snapshot(root, str(snapshot_id))
            checks["snapshot_verification"] = _check(
                "PASS" if verified.get("valid") else "FAIL", "snapshot.verify_snapshot result",
                valid=verified.get("valid"), counts=verified.get("counts"),
                manifest_sha256=verified.get("manifest_sha256"),
            )
        except Exception as exc:
            checks["snapshot_verification"] = _check("FAIL", "snapshot.verify_snapshot rejected release", error_type=type(exc).__name__)

    project_root = Path(__file__).resolve().parents[4]
    release_root = root.parent / "phase2_releases"
    rollback_candidates = [
        root / "rollback_validation.json", root / "release" / "rollback_validation.json",
        root / "release_drill_results" / "rollback_validation.json",
        root / "release_drill_results.json",
        release_root / "rollback_validation.json",
        release_root / "release_drill_results" / "rollback_validation.json",
        release_root / "release_drill_results.json",
        project_root / "_phase2_data_evidence" / "validation" / "rollback_validation.json",
        project_root / "_phase2_data_evidence" / "validation" / "release_drill_results" / "rollback_validation.json",
        project_root / "_phase2_data_evidence" / "validation" / "release_drill_results.json",
        project_root / "_phase2_data_evidence" / "release" / "release_drill_results.json",
        project_root / "_phase2_data_evidence" / "release" / "BACKUP_AND_RECOVERY.json",
        project_root / "_phase2_data_evidence" / "release" / "rollback_validation.json",
    ]
    project_candidate = (project_root / "warehouse" / "phase2_candidate").resolve()
    if root.resolve() != project_candidate:
        rollback_candidates = [path for path in rollback_candidates if not path.resolve().is_relative_to(project_root.resolve())]
    rollback_evidence_result = ("<memory>", dict(rollback_evidence)) if isinstance(rollback_evidence, Mapping) else None
    if rollback_evidence_result is None:
        for path in rollback_candidates:
            value = read_json(path, None)
            if isinstance(value, Mapping):
                rollback_evidence_result = (path, value)
                break
    if rollback_evidence_result is None:
        checks["rollback_evidence"] = _check("NOT_RUN", "no rollback evidence found", searched=[str(path) for path in rollback_candidates])
    else:
        path, value = rollback_evidence_result
        status = _evidence_status(value)
        evidence_match = _rollback_evidence_matches(value, str(snapshot_id))
        root_match = Path(str(value.get("candidate_root"))).resolve() == root if value.get("candidate_root") not in (None, "") else None
        hash_match = value.get("manifest_sha256") == expected_manifest_sha256 if value.get("manifest_sha256") not in (None, "") and expected_manifest_sha256 else None
        if evidence_match is False or root_match is False or hash_match is False:
            status = "FAIL"
        elif status == "PASS" and (evidence_match is None or root_match is None or hash_match is None):
            status = "FAIL"
        checks["rollback_evidence"] = _check(
            status, "rollback drill evidence", evidence_path=str(path),
            evidence_snapshot_id=_evidence_snapshot_id(value), matches_requested_snapshot=evidence_match,
            candidate_root_match=root_match, manifest_sha256_match=hash_match,
        )

    manifest_candidates = [
        release_root / "DATA_RELEASE_MANIFEST.json",
        root / "DATA_RELEASE_MANIFEST.json",
        project_root / "_phase2_data_evidence" / "release" / "DATA_RELEASE_MANIFEST.json",
        project_root / "_phase2_data_evidence" / "validation" / "DATA_RELEASE_MANIFEST.json",
        project_root / "warehouse" / "phase2_releases" / "DATA_RELEASE_MANIFEST.json",
    ]
    if root.resolve() != project_candidate:
        manifest_candidates = [path for path in manifest_candidates if not path.resolve().is_relative_to(project_root.resolve())]
    manifest_path = None
    manifest = dict(release_manifest) if isinstance(release_manifest, Mapping) else None
    if manifest is None:
        manifest_path = next((path for path in manifest_candidates if path.is_file()), None)
        manifest = read_json(manifest_path, {}) if manifest_path else None
    if manifest is None:
        checks["release_manifest"] = _check("NOT_RUN", "DATA_RELEASE_MANIFEST.json not present", searched=[str(path) for path in manifest_candidates])
    elif not isinstance(manifest, Mapping):
        checks["release_manifest"] = _check("FAIL", "release manifest is not an object", manifest_path=str(manifest_path))
    else:
        manifest_snapshot = _evidence_snapshot_id(manifest)
        manifest_status = _evidence_status(manifest)
        root_match = Path(str(manifest.get("candidate_root"))).resolve() == root if manifest.get("candidate_root") not in (None, "") else None
        hash_match = manifest.get("manifest_sha256") == expected_manifest_sha256 if manifest.get("manifest_sha256") not in (None, "") and expected_manifest_sha256 else None
        if manifest_snapshot != str(snapshot_id) or root_match is False or hash_match is False:
            status = "FAIL"
        elif manifest_status == "FAIL":
            status = "FAIL"
        elif manifest_status == "PASS" and root_match is True and hash_match is True:
            status = "PASS"
        else:
            status = "REVIEW_REQUIRED"
        checks["release_manifest"] = _check(
            status, "release manifest binding and status", manifest_path=str(manifest_path),
            snapshot_id=manifest_snapshot, manifest_status=_evidence_status(manifest),
            candidate_root_match=root_match, manifest_sha256_match=hash_match,
        )

    prior_source = None
    prior_sha256 = None
    prior_status = "NOT_RUN"
    prior_snapshot_match = None
    prior_content_status = "NOT_RUN"
    if prior_validation is not None:
        if isinstance(prior_validation, Mapping):
            prior = dict(prior_validation)
        else:
            prior_source = str(Path(prior_validation).resolve())
            prior_sha256 = sha256_file(Path(prior_validation))
            prior = read_json(Path(prior_validation), {})
            if not isinstance(prior, Mapping):
                prior = {}
        prior_status = str(prior.get("status", "NOT_RUN")).upper()
        prior_content = snapshot_content_status(prior)
        prior_content_status = prior_content["status"]
        prior_snapshot = prior.get("snapshot_dir")
        prior_root = prior.get("candidate_root")
        if prior_snapshot not in (None, ""):
            prior_snapshot_match = Path(str(prior_snapshot)).resolve() == expected_snapshot.resolve()
        elif prior_root not in (None, ""):
            prior_snapshot_match = Path(str(prior_root)).resolve() == root.resolve()
        checks["prior_validation_binding"] = _check(
            "PASS" if prior_snapshot_match is True else ("FAIL" if prior_snapshot_match is False else "REVIEW_REQUIRED"),
            "prior content validation corresponds to requested snapshot",
            prior_snapshot_dir=prior_snapshot, prior_candidate_root=prior_root,
            prior_validation_sha256=prior_sha256,
        )
        explicit_approved = prior.get("production_approved") is True or (
            isinstance(prior.get("content_acceptance"), Mapping) and prior["content_acceptance"].get("status") == "PASS"
        )
        if explicit_approved and not isinstance(prior.get("checks"), Mapping):
            prior_content_status = "PASS"
        if prior_content_status == "PASS" and (prior_status == "PASS" or explicit_approved):
            prior_acceptance_status = "PASS"
        elif prior_content_status == "REVIEW_REQUIRED" and prior_content.get("allowed_reviews") and (prior_status in {"PASS", "REVIEW_REQUIRED"} or explicit_approved):
            prior_acceptance_status = "REVIEW_REQUIRED"
        else:
            prior_acceptance_status = "FAIL"
        checks["prior_content_acceptance"] = _check(
            prior_acceptance_status, "prior content validation is acceptable for release",
            prior_status=prior_status, content_gate_status=prior_content_status,
            allowed_reviews=prior_content.get("allowed_reviews", []),
            blocking_checks=prior_content.get("blocking_checks", []),
        )

    manifest_prior_hash = manifest.get("prior_validation_sha256") if isinstance(manifest, Mapping) else None
    if prior_source is not None:
        checks["prior_validation_hash_binding"] = _check(
            "PASS" if manifest_prior_hash not in (None, "") and str(manifest_prior_hash) == prior_sha256 else "FAIL",
            "release manifest prior-validation hash matches the referenced file",
            expected_sha256=str(manifest_prior_hash) if manifest_prior_hash not in (None, "") else None,
            actual_sha256=prior_sha256,
        )
    elif manifest_prior_hash not in (None, ""):
        checks["prior_validation_hash_binding"] = _check(
            "FAIL", "release manifest prior hash cannot be verified without a prior validation file",
            expected_sha256=str(manifest_prior_hash), actual_sha256=None,
        )

    result = {
        "generated_at": _utc_now(), "status": _overall(checks), "checks": checks,
        "candidate_root": str(root), "snapshot_id": str(snapshot_id), "evidence_dir": str(evidence),
        "acceptance_scope": "post_drill_release",
        "prior_validation": {
            "status": prior_status, "source": prior_source, "snapshot_match": prior_snapshot_match,
            "sha256": prior_sha256, "content_gate_status": prior_content_status,
            "executed": False, "counted_as_new_pass": False,
            "note": "content acceptance is referenced only; root must merge it with this release result",
        },
        "content_acceptance": {
            "status": prior_status, "executed": False, "counted_as_new_pass": False,
        },
        "new_pass_count": sum(1 for name, item in checks.items() if item["status"] == "PASS" and name not in {"prior_validation_binding", "prior_content_acceptance"}),
        "elapsed_seconds": round(time.perf_counter() - started, 6),
        "row_rescan_performed": False, "raw_text_in_evidence": False,
        "phase1_mutation": False, "model_training": False, "api_calls": False,
        "gpu_used": False, "network_used": False,
    }
    write_json_atomic(evidence / "release_validation.json", result)
    return result


def _read_parquet_ids(path: Path, column: str) -> set[str]:
    parquet = pq.ParquetFile(path)
    if column not in parquet.schema_arrow.names:
        return set()
    values: set[str] = set()
    for batch in parquet.iter_batches(batch_size=65536, columns=[column], use_threads=True):
        values.update(str(value) for value in batch.column(0).to_pylist() if value not in (None, ""))
    return values


def _write_acceptance_md(path: Path, result: Mapping[str, Any]) -> None:
    lines = [
        "# Phase 2 数据质量验收", "",
        f"- 生成时间：{result.get('generated_at')}",
        f"- 总结论：**{result.get('status')}**",
        f"- candidate：`{result.get('snapshot_dir')}`",
        f"- Phase 1：`{result.get('phase1_warehouse')}`",
        f"- candidate文件/行/字节：{result.get('candidate_files')} / {result.get('candidate_rows')} / {result.get('candidate_bytes')}",
        "", "未运行项保持 NOT_RUN/BLOCKED，不标记 PASS。敏感扫描只输出计数，不输出原文或匹配值。", "",
        "| 检查 | 状态 | 摘要 |", "|---|---|---|",
    ]
    for name, item in result.get("checks", {}).items():
        summary = str(item.get("summary", "")).replace("|", "\\|")
        lines.append(f"| {name} | {item.get('status')} | {summary} |")
    lines += ["", "完整机器可读证据见 `validation.json`。本验收不执行发布、回滚、模型训练、API调用或GPU推理。", ""]
    path.write_text("\n".join(lines), encoding="utf-8")


def _peak_rss_mb() -> float | None:
    try:
        import psutil
        info = psutil.Process(os.getpid()).memory_info()
        value = getattr(info, "peak_wset", None) or info.rss
        return float(value) / 1024**2
    except Exception:
        return None


def _tree_bytes(root: Path | None) -> int | None:
    if root is None:
        return None
    path = Path(root)
    if path.is_file():
        return path.stat().st_size
    if not path.exists():
        return None
    return sum(item.stat().st_size for item in path.rglob("*") if item.is_file())


def _rows_from_result(result: Any, fallback: int | None) -> int | None:
    if isinstance(result, Mapping):
        for key in ("rows_processed", "rows", "records", "row_count", "output_rows"):
            value = result.get(key)
            if isinstance(value, (int, float)) and not isinstance(value, bool):
                return int(value)
    return fallback


def benchmark_processing(
    function: Callable[..., Any],
    *args: Any,
    total_rows: int | None = None,
    evidence_dir: str | Path | None = None,
    baseline: Mapping[str, Any] | str | Path | None = None,
    input_paths: Sequence[str | Path] | None = None,
    output_dir: str | Path | None = None,
    **kwargs: Any,
) -> dict[str, Any]:
    """Measure a local processing callable and compare with a Phase 1 baseline."""
    if not callable(function):
        raise ValidationError("function must be callable")
    root = Path(__file__).resolve().parents[4]
    evidence = _ensure_phase2_evidence_dir(evidence_dir or root / "_phase2_data_evidence" / "benchmarks", project_root=root)
    input_bytes = sum(Path(path).stat().st_size for path in (input_paths or []) if Path(path).is_file())
    output_bytes_before = (_tree_bytes(Path(output_dir)) or 0) if output_dir else None
    started = time.perf_counter()
    result = function(*args, **kwargs)
    elapsed = time.perf_counter() - started
    output_bytes_after = _tree_bytes(Path(output_dir)) if output_dir else None
    peak_rss_mb = _peak_rss_mb()
    rows = _rows_from_result(result, total_rows)
    if isinstance(baseline, (str, Path)):
        baseline = read_json(Path(baseline), {})
    if baseline is None:
        baseline_path = root / "_phase1_evidence" / "pipeline" / "performance.json"
        baseline = read_json(baseline_path, {})
    baseline = baseline if isinstance(baseline, Mapping) else {}
    baseline_rps = baseline.get("records_per_sec")
    rps = rows / elapsed if rows is not None and elapsed > 0 else None
    comparison = {
        "baseline_source": "phase1_performance.json" if baseline else None,
        "baseline_records_per_sec": baseline_rps,
        "phase2_records_per_sec": round(rps, 3) if rps is not None else None,
        "rps_ratio": round(rps / float(baseline_rps), 4) if rps is not None and baseline_rps else None,
        "baseline_peak_memory_mb": baseline.get("peak_memory_sampled_mb"),
        "comparison_note": "different workload boundaries; ratio is descriptive, not a controlled performance claim",
    }
    report = {
        "generated_at": _utc_now(), "status": "MEASURED", "function": getattr(function, "__name__", type(function).__name__),
        "rows_processed": rows, "elapsed_seconds": round(elapsed, 6),
        "records_per_sec": round(rps, 3) if rps is not None else None,
        "peak_rss_mb": round(peak_rss_mb, 2) if peak_rss_mb is not None else None,
        "memory_measurement": "psutil peak_wset when available; otherwise current RSS, not tracemalloc",
        "input_bytes": input_bytes, "output_bytes_before": output_bytes_before,
        "output_bytes_after": output_bytes_after,
        "output_bytes_delta": output_bytes_after - output_bytes_before if output_bytes_after is not None and output_bytes_before is not None else None,
        "phase1_comparison": comparison, "accuracy_claimed": False,
        "gpu_used": False, "network_used": False, "model_training": False,
    }
    write_json_atomic(evidence / "processing_benchmark.json", report)
    lines = [
        "# Phase 2 处理性能基准", "", f"- 状态：{report['status']}",
        f"- 函数：`{report['function']}`", f"- 行数：{rows}", f"- 耗时：{report['elapsed_seconds']}秒",
        f"- 吞吐：{report['records_per_sec']}行/秒", f"- peak RSS：{report['peak_rss_mb']}MB",
        f"- 输出字节增量：{report['output_bytes_delta']}", "",
        f"Phase1基线吞吐：{baseline_rps}行/秒；比值：{comparison['rps_ratio']}。",
        "", comparison["comparison_note"], "",
        "本基准不训练模型、不调用API、不使用GPU，不宣称准确率。", "",
    ]
    (evidence / "processing_benchmark.md").write_text("\n".join(lines), encoding="utf-8")
    return report


def measure_storage_metrics(root: str | Path, evidence_dir: str | Path | None = None) -> dict[str, Any]:
    """Measure file/Parquet storage without writing storage_report.md."""
    storage_root = Path(root)
    project_root = Path(__file__).resolve().parents[4]
    evidence = _ensure_phase2_evidence_dir(evidence_dir or project_root / "_phase2_data_evidence" / "benchmarks", project_root=project_root)
    if not storage_root.exists():
        report = {"generated_at": _utc_now(), "status": "BLOCKED", "root": str(storage_root), "reason": "root_not_found"}
        write_json_atomic(evidence / "storage_metrics.json", report)
        return report
    files = [path for path in storage_root.rglob("*") if path.is_file()]
    by_suffix: Counter[str] = Counter()
    bytes_by_suffix: Counter[str] = Counter()
    parquet_files = 0
    parquet_rows = 0
    compressed_bytes = 0
    column_compressed_bytes = 0
    column_uncompressed_bytes = 0
    for path in files:
        suffix = path.suffix.lower() or "[none]"
        size = path.stat().st_size
        by_suffix[suffix] += 1
        bytes_by_suffix[suffix] += size
        if suffix == ".parquet":
            parquet_files += 1
            metadata = pq.ParquetFile(path).metadata
            parquet_rows += metadata.num_rows
            for row_group in range(metadata.num_row_groups):
                group = metadata.row_group(row_group)
                compressed_bytes += group.total_byte_size
                for column_index in range(group.num_columns):
                    column = group.column(column_index)
                    column_compressed_bytes += int(column.total_compressed_size or 0)
                    column_uncompressed_bytes += int(column.total_uncompressed_size or 0)
    report = {
        "generated_at": _utc_now(), "status": "MEASURED", "root": str(storage_root),
        "files": len(files), "bytes": sum(bytes_by_suffix.values()),
        "files_by_suffix": dict(by_suffix), "bytes_by_suffix": dict(bytes_by_suffix),
        "parquet_files": parquet_files, "parquet_rows": parquet_rows,
        "parquet_total_byte_size": compressed_bytes,
        "parquet_column_bytes_compressed": column_compressed_bytes,
        "parquet_column_bytes_uncompressed": column_uncompressed_bytes,
        "compression_ratio": round(column_uncompressed_bytes / column_compressed_bytes, 4) if column_compressed_bytes else None,
        "compression_ratio_note": "ratio uses Parquet column compressed/uncompressed sizes; file bytes also include footer/metadata",
        "small_file_threshold_bytes": 1024 * 1024,
        "small_parquet_files": sum(1 for path in files if path.suffix.lower() == ".parquet" and path.stat().st_size < 1024 * 1024),
        "gpu_used": False, "network_used": False,
    }
    write_json_atomic(evidence / "storage_metrics.json", report)
    return report
