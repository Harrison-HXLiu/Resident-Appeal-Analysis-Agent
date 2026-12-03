# -*- coding: utf-8 -*-
"""Phase 2.5 Gate 1 file-lineage and D2 dedupe hardening.

The module is deliberately read-only with respect to Phase 2.  It reads the
candidate-001 snapshot and existing dedupe evidence, writes only below the
Phase 2.5 overnight dedupe directory, and never emits raw message text, raw
URLs, raw external IDs, or exception messages.  D2 tiers are review candidates;
no tier is automatically merged into a formal snapshot.
"""
from __future__ import annotations

import os
import re

# Set these before importing Polars/PyArrow.  The delegated run is single-worker.
for _name in (
    "POLARS_MAX_THREADS",
    "OMP_NUM_THREADS",
    "MKL_NUM_THREADS",
    "NUMEXPR_NUM_THREADS",
    "OPENBLAS_NUM_THREADS",
    "VECLIB_MAXIMUM_THREADS",
):
    os.environ[_name] = "1"
os.environ.setdefault("CUDA_VISIBLE_DEVICES", "")
os.environ.setdefault("PYTHONNOUSERSITE", "1")

import csv
import ctypes
import gc
import hashlib
import heapq
import json
import shutil
import subprocess
import sys
import tempfile
import time
from collections import Counter, defaultdict
from contextlib import contextmanager
from datetime import date, datetime
from pathlib import Path
from typing import Any, Iterable, Iterator
from urllib.parse import parse_qsl, urlsplit
from zoneinfo import ZoneInfo

sys.dont_write_bytecode = True

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.dataset as ds
import pyarrow.parquet as pq
import polars as pl

from national_agent.pipeline.normalization import normalize_link
from national_agent.registries.common import read_csv, stable_hash
from national_agent.phase25.safety import ensure_safe_output_path, output_directory_lock

try:  # PyArrow exposes this in current supported versions.
    pa.set_cpu_count(1)
    pa.set_io_thread_count(1)
except AttributeError:
    pass

PROJECT_ROOT = Path(__file__).resolve().parents[4]
DEFAULT_SNAPSHOT = PROJECT_ROOT / "warehouse" / "phase2_candidate" / "snapshots" / "rads-v1.0-candidate-001"
DEFAULT_OUTPUT = PROJECT_ROOT / "_phase25_overnight" / "dedupe"
DEFAULT_EVIDENCE = PROJECT_ROOT / "_phase2_data_evidence" / "dedupe"
DEFAULT_REGISTRY = PROJECT_ROOT / "warehouse" / "manifests"
CUTOFF = datetime(2026, 12, 2, 7, 30, tzinfo=ZoneInfo("Asia/Shanghai"))
GIB = 1024**3
RESERVE_BYTES = 26 * GIB
EXPERIMENT_BUDGET_BYTES = 12 * GIB
MAX_BATCH_ROWS = 1000
MAX_GROUP_FILES = 32
BUCKET_COUNT = 64
BUCKET_INDEX_VERSION = 2
MAX_BUCKET_PENDING_ROWS = 65536
FINAL_OUTPUT_NAMES = (
    "FILE_LINEAGE_REPORT.md",
    "file_overlap_matrix.csv",
    "source_lineage_graph.json",
    "dedupe_candidate_tiers.csv",
    "dedupe_scenario_summary.csv",
    "city_quarter_dedupe_impact.csv",
    "dedupe_review_priority.csv",
    "gate1_summary.json",
)
GENERATED_FINAL_OUTPUT_NAMES = tuple(
    name for name in FINAL_OUTPUT_NAMES
    if name not in {"file_overlap_matrix.csv", "dedupe_candidate_tiers.csv"}
)
STAGE_ARTIFACTS = {
    "dataset_reconciliation": ("dataset_reconciliation.json",),
    "file_matrix": ("file_overlap_matrix.csv", "file_stats.parquet", "file_matrix_summary.json"),
    "url_scope": ("url_scope_risk.csv", "url_scope_summary.json"),
    "d2_analysis": ("dedupe_candidate_tiers.csv", "d2_analysis_state.json", "existing_review_tier_map.json"),
    "final_outputs": FINAL_OUTPUT_NAMES,
}

KEY_SCHEMA = pa.schema(
    [
        ("source_observation_id", pa.string()),
        ("message_id", pa.string()),
        ("source_file_id", pa.string()),
        ("source_role", pa.string()),
        ("source_city_code", pa.string()),
        ("official_city_code", pa.string()),
        ("city_name", pa.string()),
        ("platform_id", pa.string()),
        ("source_id", pa.string()),
        ("external_id_hash", pa.string()),
        ("identity_key_hash", pa.string()),
        ("identity_key_type", pa.string()),
        ("raw_hash", pa.string()),
        ("content_hash", pa.string()),
        ("title_hash", pa.string()),
        ("body_hash", pa.string()),
        ("title_body_hash", pa.string()),
        ("reply_hash", pa.string()),
        ("message_date", pa.date32()),
        ("reply_date", pa.date32()),
        ("quarter", pa.string()),
        ("is_current", pa.bool_()),
        ("version_no", pa.int32()),
        ("source_order", pa.int64()),
        ("source_rank", pa.int32()),
        ("url_raw_hash", pa.string()),
        ("url_hash", pa.string()),
        ("url_host", pa.string()),
        ("url_path_shape_hash", pa.string()),
        ("url_path_segment_count", pa.int16()),
        ("url_query_names", pa.string()),
        ("url_query_names_hash", pa.string()),
        ("url_id_param_names", pa.string()),
        ("url_id_value_hash", pa.string()),
        ("url_terminal_id_hash", pa.string()),
        ("url_normalization_changed", pa.bool_()),
        ("unstable_original_link", pa.bool_()),
    ]
)
KEY_COLUMNS = list(KEY_SCHEMA.names)

MATRIX_FIELDS = [
    "left_source_file_id",
    "right_source_file_id",
    "left_source_role",
    "right_source_role",
    "left_city_codes",
    "right_city_codes",
    "left_platform_ids",
    "right_platform_ids",
    "left_records",
    "right_records",
    "left_current_records",
    "right_current_records",
    "left_distinct_content",
    "right_distinct_content",
    "content_intersection",
    "content_left_coverage",
    "content_right_coverage",
    "content_jaccard",
    "external_id_intersection",
    "url_intersection",
    "identity_intersection",
    "title_body_intersection",
    "body_intersection",
    "reply_hash_intersection",
    "content_date_consistent_groups",
    "content_reply_consistent_groups",
    "content_title_body_consistent_groups",
    "content_count_mismatch_groups",
    "identity_version_groups",
    "identity_date_version_groups",
    "identity_reply_version_groups",
    "identity_max_date_span_days",
    "left_date_min",
    "left_date_max",
    "right_date_min",
    "right_date_max",
    "date_range_overlap_days",
    "left_time_coverage",
    "right_time_coverage",
    "same_city",
    "same_platform",
    "city_scope_conflict",
    "platform_scope_conflict",
    "mapping_evidence_edge",
    "lineage_evidence_types",
    "pair_origin",
    "relationship",
    "relationship_subtype",
    "confidence",
    "risk_score",
    "risk_flags",
    "auto_merge",
    "scenario_status",
]

TIER_FIELDS = [
    "group_id",
    "content_hash",
    "tier",
    "lineage_class",
    "tier_reason",
    "risk_score",
    "review_priority",
    "candidate_records",
    "source_file_count",
    "source_file_ids",
    "source_roles",
    "role_pattern",
    "city_count",
    "platform_count",
    "city_quarter_count",
    "message_date_count",
    "reply_date_count",
    "reply_hash_count",
    "title_hash_count",
    "body_hash_count",
    "title_body_hash_count",
    "identity_key_type_count",
    "external_id_distinct",
    "external_id_file_pairs",
    "shared_external_id",
    "url_distinct",
    "url_file_pairs",
    "shared_url",
    "mapping_pair_evidence",
    "exact_export_pair_evidence",
    "exact_coverage_complete",
    "insufficient_exact_coverage",
    "scope_known",
    "unknown_scope",
    "insufficient_evidence",
    "message_date_min",
    "message_date_max",
    "metadata_consistent",
    "cross_scope",
    "large_group",
    "auto_merge",
    "scenario_status",
    "proposed_action",
]

SCENARIO_FIELDS = [
    "scenario_id",
    "scenario_definition",
    "promoted_tiers",
    "scope",
    "dimension_key",
    "d1_records",
    "candidate_records_promoted",
    "candidate_groups_promoted",
    "scenario_removed_records",
    "records_after_scenario",
    "reduction_pct",
    "cross_scope_groups",
    "cross_scope_records",
    "auto_merge",
    "scenario_status",
]

CITY_QUARTER_FIELDS = [
    "city_code",
    "city_name",
    "quarter",
    "d0_observations",
    "d1_current_records",
    "d2_candidate_records",
    "d2_candidate_groups",
    "tier_a_records",
    "tier_a_groups",
    "tier_b_records",
    "tier_b_groups",
    "tier_c_records",
    "tier_c_groups",
    "tier_u_records",
    "tier_u_groups",
    "cross_city_quarter_records",
    "cross_city_quarter_groups",
    "a_current_removed",
    "a_current_records_after",
    "b_plus_d2_minus_a_removed",
    "b_plus_d2_minus_a_records_after",
    "c_plus_d2_minus_b_removed",
    "c_plus_d2_minus_b_records_after",
    "impacted_source_files",
    "impacted_platforms",
    "auto_merge",
    "scenario_status",
]

REVIEW_FIELDS = [
    "review_id",
    "record_type",
    "priority",
    "risk_score",
    "group_id",
    "identity_key_hash",
    "tier",
    "relationship",
    "candidate_stage",
    "candidate_records",
    "source_file_count",
    "city_count",
    "platform_count",
    "city_quarter_count",
    "date_span_days",
    "content_versions",
    "reply_versions",
    "domain_count",
    "domains",
    "path_shape_count",
    "path_shape_hashes",
    "query_signature_count",
    "query_parameter_names",
    "id_parameter_names",
    "id_scope_risk",
    "raw_url_variant_count",
    "left_source_file_id",
    "right_source_file_id",
    "evidence",
    "recommended_action",
    "existing_review_pair_id",
    "review_status",
    "auto_merge",
]

URL_SIMPLE_KEYS = ("external_id_hash", "url_hash", "title_body_hash", "body_hash", "reply_hash")


def _now() -> str:
    return datetime.now(CUTOFF.tzinfo).isoformat(timespec="seconds")


def _sha(value: str | None, length: int = 32) -> str | None:
    if value is None or value == "":
        return None
    return hashlib.sha256(str(value).encode("utf-8", errors="replace")).hexdigest()[:length]


def _quarter(value: date | None) -> str:
    if value is None:
        return "unknown_quarter"
    return f"{value.year}-Q{(value.month - 1) // 3 + 1}"


def _date_text(value: date | None) -> str:
    return value.isoformat() if value else ""


def _json_dump_atomic(path: Path, payload: Any) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    fd, temp_name = tempfile.mkstemp(prefix=path.name + ".", suffix=".tmp", dir=path.parent)
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as handle:
            json.dump(payload, handle, ensure_ascii=False, indent=2, sort_keys=True)
            handle.write("\n")
        os.replace(temp_name, path)
    except BaseException:
        try:
            os.unlink(temp_name)
        except FileNotFoundError:
            pass
        raise


def _read_json(path: Path, default: Any = None) -> Any:
    if not path.is_file():
        return default
    return json.loads(path.read_text(encoding="utf-8"))


@contextmanager
def _atomic_csv(path: Path, fieldnames: list[str]) -> Iterator[csv.DictWriter]:
    path.parent.mkdir(parents=True, exist_ok=True)
    fd, temp_name = tempfile.mkstemp(prefix=path.name + ".", suffix=".tmp", dir=path.parent)
    try:
        with os.fdopen(fd, "w", encoding="utf-8", newline="") as handle:
            writer = csv.DictWriter(handle, fieldnames=fieldnames, extrasaction="ignore")
            writer.writeheader()
            yield writer
        os.replace(temp_name, path)
    except BaseException:
        try:
            os.unlink(temp_name)
        except FileNotFoundError:
            pass
        raise


def _write_csv(path: Path, rows: Iterable[dict[str, Any]], fieldnames: list[str], *,
               guard: ResourceGuard | None = None) -> None:
    if guard is not None:
        # Conservative bounded estimate; generators still receive a minimum guard.
        row_count = len(rows) if hasattr(rows, "__len__") else 0
        guard.check_write("write_csv", row_count * 512)
    with _atomic_csv(path, fieldnames) as writer:
        for row in rows:
            writer.writerow(row)


class SafeLog:
    """JSONL progress log that accepts only controlled scalar fields."""

    def __init__(self, path: Path) -> None:
        path.parent.mkdir(parents=True, exist_ok=True)
        self.path = path

    def event(self, event: str, **fields: Any) -> None:
        payload: dict[str, Any] = {"timestamp": _now(), "event": event}
        for key, value in fields.items():
            if isinstance(value, (int, float, bool)) or value is None:
                payload[key] = value
            elif isinstance(value, (list, tuple, set)):
                payload[key] = len(value)
            elif isinstance(value, Path):
                payload[key] = value.name
            else:
                # Never log arbitrary strings or exception text.
                payload[key] = _sha(str(value), 16)
        with self.path.open("a", encoding="utf-8") as handle:
            handle.write(json.dumps(payload, ensure_ascii=False, sort_keys=True) + "\n")


class Checkpoint:
    def __init__(self, path: Path) -> None:
        self.path = path
        self.state = _read_json(path, {"version": 1, "completed_stages": [], "keys": {}})

    def save(self) -> None:
        self.state["updated_at"] = _now()
        _json_dump_atomic(self.path, self.state)

    def stage_done(self, stage: str) -> bool:
        return stage in self.state.setdefault("completed_stages", [])

    def mark_stage(self, stage: str) -> None:
        stages = self.state.setdefault("completed_stages", [])
        if stage not in stages:
            stages.append(stage)
        self.save()


class ResourcePause(RuntimeError):
    """Raised when the lead-mandated available-memory pause threshold is hit."""


class SnapshotMismatchError(RuntimeError):
    """Raised when a resume checkpoint is bound to another snapshot signature."""


class SnapshotBindingRequiredError(RuntimeError):
    """Raised when an old unbound checkpoint needs explicit binding or a new directory."""


class _MemoryStatusEx(ctypes.Structure):
    _fields_ = [
        ("dwLength", ctypes.c_ulong),
        ("dwMemoryLoad", ctypes.c_ulong),
        ("ullTotalPhys", ctypes.c_ulonglong),
        ("ullAvailPhys", ctypes.c_ulonglong),
        ("ullTotalPageFile", ctypes.c_ulonglong),
        ("ullAvailPageFile", ctypes.c_ulonglong),
        ("ullTotalVirtual", ctypes.c_ulonglong),
        ("ullAvailVirtual", ctypes.c_ulonglong),
        ("ullAvailExtendedVirtual", ctypes.c_ulonglong),
    ]


def _available_memory_bytes() -> int | None:
    return _system_memory_metrics().get("available_physical_bytes")


def _system_memory_metrics() -> dict[str, int | None]:
    if sys.platform != "win32":
        return {
            "total_physical_bytes": None,
            "available_physical_bytes": None,
            "available_commit_bytes": None,
        }
    status = _MemoryStatusEx()
    status.dwLength = ctypes.sizeof(status)
    if not ctypes.windll.kernel32.GlobalMemoryStatusEx(ctypes.byref(status)):
        return {
            "total_physical_bytes": None,
            "available_physical_bytes": None,
            "available_commit_bytes": None,
        }
    return {
        "total_physical_bytes": int(status.ullTotalPhys),
        "available_physical_bytes": int(status.ullAvailPhys),
        "available_commit_bytes": int(status.ullAvailPageFile),
    }


class _ProcessMemoryCounters(ctypes.Structure):
    _fields_ = [
        ("cb", ctypes.c_ulong),
        ("PageFaultCount", ctypes.c_ulong),
        ("PeakWorkingSetSize", ctypes.c_size_t),
        ("WorkingSetSize", ctypes.c_size_t),
        ("QuotaPeakPagedPoolUsage", ctypes.c_size_t),
        ("QuotaPagedPoolUsage", ctypes.c_size_t),
        ("QuotaPeakNonPagedPoolUsage", ctypes.c_size_t),
        ("QuotaNonPagedPoolUsage", ctypes.c_size_t),
        ("PagefileUsage", ctypes.c_size_t),
        ("PeakPagefileUsage", ctypes.c_size_t),
        ("PrivateUsage", ctypes.c_size_t),
    ]


def _process_memory_metrics() -> dict[str, int]:
    if sys.platform != "win32":
        return {}
    counters = _ProcessMemoryCounters()
    counters.cb = ctypes.sizeof(counters)
    try:
        kernel32 = ctypes.windll.kernel32
        psapi = ctypes.windll.psapi
        kernel32.GetCurrentProcess.restype = ctypes.c_void_p
        psapi.GetProcessMemoryInfo.argtypes = [ctypes.c_void_p, ctypes.c_void_p, ctypes.c_ulong]
        psapi.GetProcessMemoryInfo.restype = ctypes.c_int
        ok = psapi.GetProcessMemoryInfo(
            kernel32.GetCurrentProcess(),
            ctypes.byref(counters),
            counters.cb,
        )
    except AttributeError:
        return {}
    if not ok:
        return {}
    return {
        "private_bytes": int(counters.PrivateUsage),
        "peak_working_set_bytes": int(counters.PeakWorkingSetSize),
        "commit_bytes": int(counters.PrivateUsage + counters.PagefileUsage),
    }


class _ProcessEntry32W(ctypes.Structure):
    _fields_ = [
        ("dwSize", ctypes.c_ulong),
        ("cntUsage", ctypes.c_ulong),
        ("th32ProcessID", ctypes.c_ulong),
        ("th32DefaultHeapID", ctypes.c_size_t),
        ("th32ModuleID", ctypes.c_ulong),
        ("cntThreads", ctypes.c_ulong),
        ("th32ParentProcessID", ctypes.c_ulong),
        ("pcPriClassBase", ctypes.c_long),
        ("dwFlags", ctypes.c_ulong),
        ("szExeFile", ctypes.c_wchar * 260),
    ]


def _process_tree_memory_metrics() -> dict[str, int]:
    current = _process_memory_metrics()
    if sys.platform != "win32":
        return {"process_count": 1, **current}
    kernel32 = ctypes.windll.kernel32
    psapi = ctypes.windll.psapi
    kernel32.CreateToolhelp32Snapshot.argtypes = [ctypes.c_ulong, ctypes.c_ulong]
    kernel32.CreateToolhelp32Snapshot.restype = ctypes.c_void_p
    entry_pointer = ctypes.POINTER(_ProcessEntry32W)
    kernel32.Process32FirstW.argtypes = [ctypes.c_void_p, entry_pointer]
    kernel32.Process32NextW.argtypes = [ctypes.c_void_p, entry_pointer]
    kernel32.OpenProcess.argtypes = [ctypes.c_ulong, ctypes.c_int, ctypes.c_ulong]
    kernel32.OpenProcess.restype = ctypes.c_void_p
    kernel32.CloseHandle.argtypes = [ctypes.c_void_p]
    psapi.GetProcessMemoryInfo.argtypes = [ctypes.c_void_p, ctypes.c_void_p, ctypes.c_ulong]
    snapshot = kernel32.CreateToolhelp32Snapshot(0x00000002, 0)
    if snapshot in (None, ctypes.c_void_p(-1).value):
        return {"process_count": 1, **current}
    processes: dict[int, int] = {}
    try:
        entry = _ProcessEntry32W()
        entry.dwSize = ctypes.sizeof(entry)
        valid = kernel32.Process32FirstW(snapshot, ctypes.byref(entry))
        while valid:
            processes[int(entry.th32ProcessID)] = int(entry.th32ParentProcessID)
            valid = kernel32.Process32NextW(snapshot, ctypes.byref(entry))
    finally:
        kernel32.CloseHandle(snapshot)
    root = os.getpid()
    tree = {root}
    changed = True
    while changed:
        changed = False
        for pid, parent in processes.items():
            if parent in tree and pid not in tree:
                tree.add(pid)
                changed = True
    totals = {name: 0 for name in ("private_bytes", "peak_working_set_bytes", "commit_bytes")}
    measured = 0
    for pid in sorted(tree):
        handle = kernel32.OpenProcess(0x1000, False, pid)
        if not handle:
            continue
        try:
            counters = _ProcessMemoryCounters()
            counters.cb = ctypes.sizeof(counters)
            if psapi.GetProcessMemoryInfo(handle, ctypes.byref(counters), counters.cb):
                totals["private_bytes"] += int(counters.PrivateUsage)
                totals["peak_working_set_bytes"] += int(counters.PeakWorkingSetSize)
                totals["commit_bytes"] += int(counters.PrivateUsage + counters.PagefileUsage)
                measured += 1
        finally:
            kernel32.CloseHandle(handle)
    return {"process_count": len(tree), "measured_process_count": measured, **totals}


def _safe_remove_tree(path: Path, parent: Path) -> None:
    resolved = path.resolve()
    if resolved.parent != parent.resolve() or resolved == parent.resolve():
        raise RuntimeError("unsafe_temp_directory_cleanup")
    if resolved.exists():
        shutil.rmtree(resolved)


def _file_sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        while True:
            chunk = handle.read(1024 * 1024)
            if not chunk:
                break
            digest.update(chunk)
    return digest.hexdigest()


def _snapshot_signature(snapshot: Path) -> dict[str, Any]:
    """Bind resume state to the manifest and every standard-input file signature."""
    snapshot = snapshot.resolve()
    manifest_path = snapshot / "manifest.json"
    manifest_bytes = manifest_path.read_bytes()
    manifest = json.loads(manifest_bytes.decode("utf-8"))
    entries = [
        entry for entry in manifest.get("files", [])
        if str(entry.get("path", "")).startswith("datasets/standard_observations/")
    ]
    entries.sort(key=lambda entry: str(entry["path"]))
    actual_paths = sorted(
        path.relative_to(snapshot).as_posix()
        for path in (snapshot / "datasets" / "standard_observations").glob("*.parquet")
    )
    manifest_paths = [str(entry["path"]) for entry in entries]
    if actual_paths != manifest_paths:
        raise RuntimeError("snapshot_file_set_mismatch")
    files: list[dict[str, Any]] = []
    for entry in entries:
        relative = str(entry["path"])
        path = snapshot / relative
        stat = path.stat()
        files.append({
            "path": relative,
            "sha256": str(entry["sha256"]),
            "size": int(stat.st_size),
            "mtime_ns": int(stat.st_mtime_ns),
        })
    return {
        "snapshot_id": manifest.get("snapshot_id", snapshot.name),
        "manifest_sha256": hashlib.sha256(manifest_bytes).hexdigest(),
        "input_rows": sum(int(entry.get("rows", 0)) for entry in entries),
        "input_files": files,
    }


def _keys_artifacts_complete(output_dir: Path, checkpoint: Checkpoint) -> bool:
    key_state = checkpoint.state.get("keys", {})
    return (
        key_state.get("status") == "completed"
        and (output_dir / "keys_summary.json").is_file()
        and any((output_dir / "keys").glob("part-*.parquet"))
    )


def _key_part_matches(path: Path, info: dict[str, Any], input_file: str) -> bool:
    try:
        stat = path.stat()
        rows = pq.ParquetFile(path).metadata.num_rows
    except (OSError, pa.ArrowException):
        return False
    return (
        info.get("input_file") == input_file
        and int(info.get("rows", -1)) == int(rows)
        and int(info.get("bytes", -1)) == int(stat.st_size)
        and int(info.get("mtime_ns", -1)) == int(stat.st_mtime_ns)
    )


def _backfill_key_parts(snapshot: Path, output_dir: Path, checkpoint: Checkpoint) -> None:
    """Attach part metadata to a confirmed legacy checkpoint without re-reading raw rows."""
    files = sorted((snapshot / "datasets" / "standard_observations").glob("*.parquet"))
    parts: dict[str, dict[str, Any]] = {}
    for index, input_path in enumerate(files):
        output_path = output_dir / "keys" / f"part-{index:05d}.parquet"
        try:
            rows = pq.ParquetFile(output_path).metadata.num_rows
            stat = output_path.stat()
        except (OSError, pa.ArrowException) as exc:
            raise SnapshotBindingRequiredError("legacy_key_part_missing_or_corrupt") from exc
        parts[output_path.name] = {
            "input_file": input_path.name,
            "rows": int(rows),
            "bytes": int(stat.st_size),
            "mtime_ns": int(stat.st_mtime_ns),
        }
    key_state = checkpoint.state.setdefault("keys", {})
    key_state["parts"] = parts
    key_state["rows"] = sum(int(item["rows"]) for item in parts.values())
    checkpoint.save()


def _validate_key_parts(snapshot: Path, output_dir: Path, checkpoint: Checkpoint) -> int:
    """Drop missing/corrupt completed parts so only their input files are re-extracted."""
    files = sorted((snapshot / "datasets" / "standard_observations").glob("*.parquet"))
    keys_dir = output_dir / "keys"
    key_state = checkpoint.state.setdefault("keys", {})
    previous_parts = key_state.get("parts", {})
    completed = set(key_state.get("completed_files", []))
    valid_parts: dict[str, dict[str, Any]] = {}
    invalid_count = 0
    expected_names: set[str] = set()
    for index, input_path in enumerate(files):
        output_path = keys_dir / f"part-{index:05d}.parquet"
        expected_names.add(output_path.name)
        info = previous_parts.get(output_path.name)
        if (
            isinstance(info, dict)
            and output_path.is_file()
            and _key_part_matches(output_path, info, input_path.name)
        ):
            valid_parts[output_path.name] = info
        else:
            invalid_count += 1
            completed.discard(input_path.name)
            output_path.unlink(missing_ok=True)
    for path in keys_dir.glob("part-*.parquet"):
        if path.name not in expected_names:
            path.unlink(missing_ok=True)
    for path in keys_dir.glob("*.tmp.parquet"):
        path.unlink(missing_ok=True)
    key_state["parts"] = valid_parts
    key_state["completed_files"] = sorted(completed)
    key_state["rows"] = sum(int(item["rows"]) for item in valid_parts.values())
    key_state["status"] = "completed" if len(valid_parts) == len(files) else "in_progress"
    checkpoint.save()
    return invalid_count


def _bind_checkpoint_snapshot(
    snapshot: Path,
    output_dir: Path,
    checkpoint: Checkpoint,
    *,
    bind_existing_checkpoint: bool,
) -> dict[str, Any]:
    signature = _snapshot_signature(snapshot)
    bound = checkpoint.state.get("snapshot_binding")
    if bound is not None:
        if bound != signature:
            raise SnapshotMismatchError("snapshot_or_input_signature_mismatch_use_new_output_directory")
        return signature
    if _keys_artifacts_complete(output_dir, checkpoint):
        if not bind_existing_checkpoint:
            raise SnapshotBindingRequiredError("unbound_checkpoint_requires_explicit_bind_or_new_output_directory")
        summary = _read_json(output_dir / "keys_summary.json", {})
        expected_names = {Path(item["path"]).name for item in signature["input_files"]}
        completed_names = set(checkpoint.state.get("keys", {}).get("completed_files", []))
        actual_key_count = len(list((output_dir / "keys").glob("part-*.parquet")))
        if (
            int(summary.get("input_files", -1)) != len(signature["input_files"])
            or int(summary.get("rows", -1)) != int(signature["input_rows"])
            or actual_key_count != len(signature["input_files"])
            or completed_names != expected_names
        ):
            raise SnapshotBindingRequiredError("unbound_checkpoint_artifacts_do_not_match_snapshot")
        _backfill_key_parts(snapshot, output_dir, checkpoint)
    checkpoint.state["snapshot_binding"] = signature
    checkpoint.save()
    return signature


def _ensure_bucket_generation(output_dir: Path, checkpoint: Checkpoint) -> bool:
    """Invalidate bucket-derived stages when the deterministic partition count changes."""
    previous = checkpoint.state.get("bucket_count")
    previous_version = checkpoint.state.get("bucket_index_version")
    bucket_stages = ("dataset_reconciliation", "file_matrix", "d2_analysis", "final_outputs")
    stages = set(checkpoint.state.get("completed_stages", []))
    hashes = checkpoint.state.setdefault("stage_artifact_hashes", {})
    changed = previous != BUCKET_COUNT or previous_version != BUCKET_INDEX_VERSION
    force_new = False
    if changed:
        had_bucket_stages = (
            previous is not None
            or previous_version is not None
            or bool(stages.intersection(bucket_stages))
        )
        if had_bucket_stages:
            _safe_remove_tree(output_dir / "work", output_dir)
            for stage in bucket_stages:
                stages.discard(stage)
                hashes.pop(stage, None)
            force_new = True
        checkpoint.state["previous_bucket_count"] = previous
        checkpoint.state["previous_bucket_index_version"] = previous_version
        checkpoint.state["bucket_count"] = BUCKET_COUNT
        checkpoint.state["bucket_index_version"] = BUCKET_INDEX_VERSION
        checkpoint.state["completed_stages"] = sorted(stages)
        checkpoint.save()
    return force_new


def _new_generation_id() -> str:
    return datetime.now(ZoneInfo("UTC")).strftime("%Y%m%dT%H%M%S") + "-" + _sha(str(time.time_ns()), 8)


def _existing_final_outputs(output_dir: Path) -> list[str]:
    return [name for name in FINAL_OUTPUT_NAMES if (output_dir / name).is_file()]


def _write_run_status(
    output_dir: Path,
    generation: str,
    signature: dict[str, Any],
    status: str,
    **fields: Any,
) -> None:
    payload = {
        "generation": generation,
        "snapshot_id": signature["snapshot_id"],
        "manifest_sha256": signature["manifest_sha256"],
        "bucket_count": BUCKET_COUNT,
        "status": status,
        "updated_at": _now(),
    }
    payload.update(fields)
    _json_dump_atomic(output_dir / "RUN_STATUS.json", payload)


def _start_run_generation(
    output_dir: Path,
    checkpoint: Checkpoint,
    signature: dict[str, Any],
    *,
    resume: bool,
    force_new: bool = False,
) -> str:
    previous = _read_json(output_dir / "RUN_STATUS.json", {})
    reusable = (
        resume
        and not force_new
        and previous.get("snapshot_id") == signature["snapshot_id"]
        and previous.get("manifest_sha256") == signature["manifest_sha256"]
        and previous.get("status") in {"RUNNING", "PAUSED", "COMPLETED"}
        and bool(previous.get("generation"))
    )
    if reusable:
        generation = str(previous["generation"])
    else:
        generation = _new_generation_id()
        for name in GENERATED_FINAL_OUTPUT_NAMES:
            path = output_dir / name
            if path.parent.resolve() != output_dir.resolve():
                raise RuntimeError("unsafe_final_output_cleanup")
            path.unlink(missing_ok=True)
    checkpoint.state["generation"] = generation
    checkpoint.save()
    _write_run_status(output_dir, generation, signature, "RUNNING")
    return generation


def _now_local() -> datetime:
    """Current wall clock.  Tests may monkeypatch this to exercise the gate."""
    return datetime.now(CUTOFF.tzinfo)


def _deadline_reached(now: datetime | None = None, deadline: datetime | None = None) -> bool:
    """Deadline gate. Tests pass an explicit clock and deadline."""
    return (now or _now_local()) >= (deadline or CUTOFF)


_GPU_METRICS_CACHE: tuple[float, dict[str, int]] | None = None


def _gpu_memory_metrics() -> dict[str, int]:
    global _GPU_METRICS_CACHE
    now = time.monotonic()
    if _GPU_METRICS_CACHE and now - _GPU_METRICS_CACHE[0] < 30:
        return _GPU_METRICS_CACHE[1]
    metrics: dict[str, int] = {}
    try:
        completed = subprocess.run(
            ["nvidia-smi", "--query-gpu=memory.used,memory.total", "--format=csv,noheader,nounits"],
            capture_output=True, text=True, timeout=5, check=False,
        )
        if completed.returncode == 0:
            used, total = completed.stdout.strip().splitlines()[0].split(",")
            metrics = {"used_mib": int(used.strip()), "total_mib": int(total.strip())}
    except (OSError, ValueError, IndexError, subprocess.SubprocessError):
        pass
    _GPU_METRICS_CACHE = (now, metrics)
    return metrics


class ResourceGuard:
    def __init__(
        self,
        output_dir: Path,
        *,
        now: datetime | None = None,
        deadline: datetime | None = None,
        disk_floor_bytes: int = RESERVE_BYTES,
        memory_floor_bytes: int = int(2.5 * GIB),
        output_budget_bytes: int = EXPERIMENT_BUDGET_BYTES,
    ) -> None:
        self.output_dir = output_dir.resolve()
        self.now = now
        self.deadline = deadline
        self.disk_floor_bytes = disk_floor_bytes
        self.memory_floor_bytes = memory_floor_bytes
        self.output_budget_bytes = output_budget_bytes

    def check(self, phase: str) -> None:
        if _deadline_reached(self.now, self.deadline):
            raise RuntimeError("cutoff_reached_no_new_long_task")
        free = shutil.disk_usage(self.output_dir).free
        temp_free = shutil.disk_usage(tempfile.gettempdir()).free
        if free < self.disk_floor_bytes:
            raise RuntimeError("disk_reserve_would_be_breached")
        if temp_free < self.disk_floor_bytes:
            raise RuntimeError("temporary_volume_reserve_would_be_breached")
        system_memory = _system_memory_metrics()
        available_memory = _available_memory_bytes()
        if available_memory is not None and available_memory < self.memory_floor_bytes:
            raise ResourcePause("available_memory_below_configured_floor")
        output_bytes = sum(path.stat().st_size for path in self.output_dir.rglob("*") if path.is_file())
        if output_bytes > self.output_budget_bytes:
            raise RuntimeError("experiment_output_budget_exceeded")
        self.last = {
            "phase": phase,
            "checked_at": _now(),
            "free_bytes": free,
            "temporary_volume_free_bytes": temp_free,
            "available_memory_bytes": available_memory,
            "system_memory": system_memory,
            "output_bytes": output_bytes,
            "disk_floor_bytes": self.disk_floor_bytes,
            "memory_floor_bytes": self.memory_floor_bytes,
            "process_memory": _process_memory_metrics(),
            "process_tree_memory": _process_tree_memory_metrics(),
            "gpu_memory": _gpu_memory_metrics(),
        }
        with (self.output_dir / "resource_monitor.jsonl").open("a", encoding="utf-8") as handle:
            handle.write(json.dumps(self.last, ensure_ascii=False, sort_keys=True) + "\n")

    def check_write(self, phase: str, additional_bytes: int) -> None:
        self.check(phase)
        if additional_bytes < 0:
            raise ValueError("additional_bytes_must_be_non_negative")
        if (
            shutil.disk_usage(self.output_dir).free - additional_bytes < self.disk_floor_bytes
            or shutil.disk_usage(tempfile.gettempdir()).free - additional_bytes < self.disk_floor_bytes
        ):
            raise RuntimeError("disk_reserve_would_be_breached_by_write")

    def snapshot(self) -> dict[str, Any]:
        free = shutil.disk_usage(self.output_dir).free
        system_memory = _system_memory_metrics()
        available_memory = _available_memory_bytes()
        output_bytes = sum(path.stat().st_size for path in self.output_dir.rglob("*") if path.is_file())
        return {
            "checked_at": _now(),
            "free_bytes": free,
            "free_gib": round(free / GIB, 3),
            "temporary_volume_free_bytes": shutil.disk_usage(tempfile.gettempdir()).free,
            "available_memory_bytes": available_memory,
            "available_memory_gib": round(available_memory / GIB, 3) if available_memory is not None else None,
            "system_memory": system_memory,
            "reserve_bytes": self.disk_floor_bytes,
            "memory_floor_bytes": self.memory_floor_bytes,
            "experiment_output_bytes": output_bytes,
            "experiment_budget_bytes": self.output_budget_bytes,
            "process_memory": _process_memory_metrics(),
            "process_tree_memory": _process_tree_memory_metrics(),
            "gpu_memory": _gpu_memory_metrics(),
            "configured_workers": 1,
            "configured_batch_rows": MAX_BATCH_ROWS,
            "target_peak_memory_gib": 1.5,
        }


def _log_stage_resources(log: SafeLog, phase: str) -> None:
    gc.collect()
    log.event("process_memory", phase=phase, **_process_memory_metrics())


def _url_features(raw_url: str | None) -> dict[str, Any]:
    empty = {
        "url_raw_hash": None,
        "url_hash": None,
        "url_host": None,
        "url_path_shape_hash": None,
        "url_path_segment_count": None,
        "url_query_names": None,
        "url_query_names_hash": None,
        "url_id_param_names": None,
        "url_id_value_hash": None,
        "url_terminal_id_hash": None,
        "url_normalization_changed": False,
    }
    if not raw_url:
        return empty
    normalized = normalize_link(raw_url)
    if not normalized:
        return empty
    try:
        parts = urlsplit(normalized)
    except ValueError:
        return empty
    host = (parts.hostname or "").lower() or None
    segments = [segment for segment in parts.path.split("/") if segment]
    template_segments: list[str] = []
    for segment in segments:
        if segment.isdigit():
            template_segments.append("{digits}")
        elif len(segment) >= 12 and all(char in "0123456789abcdefABCDEF" for char in segment):
            template_segments.append("{hex}")
        else:
            template_segments.append(segment.lower())
    path_template = "/" + "/".join(template_segments)
    try:
        query_pairs = parse_qsl(parts.query, keep_blank_values=True)
    except ValueError:
        query_pairs = []
    query_names = sorted({key.lower().replace("-", "_") for key, _ in query_pairs})
    stable_id_names = {
        "id", "message_id", "messageid", "msg_id", "msgid", "notice_id", "noticeid",
        "article_id", "articleid", "content_id", "contentid", "docid", "newsid", "wid", "sid",
    }
    id_names = sorted({name for name in query_names if name in stable_id_names or name.endswith("_id") or name.endswith("id")})
    id_values = sorted((key.lower(), value) for key, value in query_pairs if key.lower().replace("-", "_") in id_names)
    terminal = segments[-1] if segments else ""
    return {
        "url_raw_hash": _sha(raw_url),
        "url_hash": _sha(normalized),
        "url_host": host,
        "url_path_shape_hash": _sha(path_template, 24),
        "url_path_segment_count": len(segments),
        "url_query_names": "|".join(query_names) or None,
        "url_query_names_hash": _sha("|".join(query_names), 24) if query_names else None,
        "url_id_param_names": "|".join(id_names) or None,
        "url_id_value_hash": _sha(json.dumps(id_values, ensure_ascii=False), 32) if id_values else None,
        "url_terminal_id_hash": _sha(terminal, 32) if terminal else None,
        "url_normalization_changed": raw_url.strip() != normalized,
    }


def _row_to_key(row: dict[str, Any]) -> dict[str, Any]:
    title = row.get("title") or ""
    body = row.get("content") or ""
    reply = row.get("reply") or ""
    message_date = row.get("message_date")
    quality_flags = row.get("quality_flags") or []
    values = {
        "source_observation_id": row.get("source_observation_id"),
        "message_id": row.get("message_id"),
        "source_file_id": row.get("source_file_id"),
        "source_role": row.get("source_role"),
        "source_city_code": row.get("internal_city_id"),
        "official_city_code": row.get("city_code"),
        "city_name": row.get("city"),
        "platform_id": row.get("platform_id"),
        "source_id": row.get("source_id"),
        "external_id_hash": _sha(row.get("external_id")),
        "identity_key_hash": _sha(row.get("identity_key")),
        "identity_key_type": row.get("identity_key_type"),
        "raw_hash": row.get("raw_hash"),
        "content_hash": row.get("content_hash"),
        "title_hash": _sha(title) if title else None,
        "body_hash": _sha(body) if body else None,
        "title_body_hash": _sha(title + "\n" + body) if body else None,
        "reply_hash": _sha(reply) if reply else None,
        "message_date": message_date,
        "reply_date": row.get("reply_date"),
        "quarter": _quarter(message_date),
        "is_current": bool(row.get("is_current")),
        "version_no": int(row.get("version_no") or 1),
        "source_order": int(row.get("source_order") or 0),
        "source_rank": int(row.get("source_rank") or 0),
        "unstable_original_link": "unstable_original_link" in quality_flags,
    }
    values.update(_url_features(row.get("source_url")))
    return values


def _extract_standard_keys(snapshot: Path, output_dir: Path, checkpoint: Checkpoint, log: SafeLog, guard: ResourceGuard, max_retries: int) -> dict[str, Any]:
    guard.check("keys")
    input_dir = snapshot / "datasets" / "standard_observations"
    files = sorted(input_dir.glob("*.parquet"))
    if not files:
        raise RuntimeError("standard_observations_missing")
    keys_dir = output_dir / "keys"
    keys_dir.mkdir(parents=True, exist_ok=True)
    key_state = checkpoint.state.setdefault("keys", {})
    completed = set(key_state.get("completed_files", []))
    columns = [
        "source_observation_id", "message_id", "source_file_id", "source_role", "internal_city_id",
        "city_code", "city", "platform_id", "source_id", "external_id", "identity_key", "identity_key_type",
        "raw_hash", "content_hash", "title", "content", "reply", "message_date", "reply_date", "is_current",
        "version_no", "source_order", "source_rank", "source_url", "quality_flags",
    ]
    total_rows = int(key_state.get("rows", 0))
    started = time.perf_counter()
    for index, path in enumerate(files, start=1):
        output_path = keys_dir / f"part-{index - 1:05d}.parquet"
        part_info = key_state.get("parts", {}).get(output_path.name)
        if (
            path.name in completed
            and isinstance(part_info, dict)
            and _key_part_matches(output_path, part_info, path.name)
        ):
            continue
        guard.check("keys")
        last_error: BaseException | None = None
        for attempt in range(1, max_retries + 1):
            temp_path = output_path.with_suffix(".tmp.parquet")
            try:
                parquet_file = pq.ParquetFile(path)
                writer = pq.ParquetWriter(temp_path, KEY_SCHEMA, compression="zstd")
                file_rows = 0
                try:
                    for batch in parquet_file.iter_batches(batch_size=MAX_BATCH_ROWS, columns=columns, use_threads=False):
                        rows = [_row_to_key(row) for row in batch.to_pylist()]
                        if rows:
                            table = pa.Table.from_pylist(rows, schema=KEY_SCHEMA)
                            guard.check_write("keys_batch", table.nbytes)
                            writer.write_table(table)
                            file_rows += len(rows)
                finally:
                    writer.close()
                os.replace(temp_path, output_path)
                completed.add(path.name)
                stat = output_path.stat()
                key_state.setdefault("parts", {})[output_path.name] = {
                    "input_file": path.name,
                    "rows": int(file_rows),
                    "bytes": int(stat.st_size),
                    "mtime_ns": int(stat.st_mtime_ns),
                }
                key_state["completed_files"] = sorted(completed)
                key_state["rows"] = total_rows + file_rows
                key_state["last_file_index"] = index
                total_rows += file_rows
                checkpoint.save()
                last_error = None
                break
            except BaseException as exc:  # retry only the current immutable input file
                last_error = exc
                try:
                    temp_path.unlink(missing_ok=True)
                except OSError:
                    pass
                log.event("keys_file_retry", file_index=index, attempt=attempt, error_type=type(exc).__name__)
                if attempt >= max_retries:
                    break
        if last_error is not None:
            key_state["status"] = "failed"
            checkpoint.save()
            raise RuntimeError("keys_file_failed_after_retries") from last_error
        if index % 25 == 0 or index == len(files):
            log.event("keys_progress", file_index=index, files_total=len(files), rows_total=total_rows, elapsed_sec=round(time.perf_counter() - started, 1))
    if len(completed) != len(files) or len(key_state.get("parts", {})) != len(files):
        key_state["status"] = "in_progress"
        checkpoint.save()
        raise RuntimeError("key_part_set_incomplete_after_extraction")
    key_state["status"] = "completed"
    key_state["rows"] = total_rows
    checkpoint.save()
    result = {
        "input_files": len(files),
        "rows": total_rows,
        "elapsed_sec": round(time.perf_counter() - started, 1),
        "output_bytes": sum(path.stat().st_size for path in keys_dir.glob("*.parquet")),
        "configured_workers": 1,
        "configured_batch_rows": MAX_BATCH_ROWS,
        "use_threads": False,
    }
    _json_dump_atomic(output_dir / "keys_summary.json", result)
    log.event("keys_completed", **result)
    return result


def _dataset_count(path: Path) -> int:
    return sum(pq.ParquetFile(file).metadata.num_rows for file in path.glob("*.parquet"))


def _null_safe_ne(left_column: str, right_column: str) -> pl.Expr:
    left = pl.col(left_column)
    right = pl.col(right_column)
    return (left.is_null() != right.is_null()) | (
        left.is_not_null() & right.is_not_null() & (left != right)
    )


def _reconcile_datasets(snapshot: Path, output_dir: Path, checkpoint: Checkpoint, log: SafeLog, guard: ResourceGuard) -> dict[str, Any]:
    guard.check("dataset_reconciliation")
    root = snapshot / "datasets"
    counts = {
        "standard_observations": _dataset_count(root / "standard_observations"),
        "history_versions": _dataset_count(root / "history_versions"),
        "current_message_index": _dataset_count(root / "current_message_index"),
        "classification_input": _dataset_count(root / "classification_input"),
    }
    work_root = output_dir / "work" / "reconciliation"
    _safe_remove_tree(work_root, output_dir / "work")

    std_hist_columns = ["source_observation_id", "message_id", "identity_key", "version_no", "is_current", "source_file_id"]
    std_dir = work_root / "standard_history_left"
    hist_dir = work_root / "standard_history_right"
    _bucket_input_dataset(root / "standard_observations", std_hist_columns, "source_observation_id", std_dir)
    _bucket_input_dataset(root / "history_versions", std_hist_columns, "source_observation_id", hist_dir)
    std_hist_missing = hist_std_missing = compare_std_hist = 0
    for bucket in range(BUCKET_COUNT):
        guard.check("dataset_reconciliation")
        left = pl.read_parquet(std_dir / f"bucket-{bucket:02d}.parquet")
        right = pl.read_parquet(hist_dir / f"bucket-{bucket:02d}.parquet")
        std_hist_missing += left.join(right.select("source_observation_id"), on="source_observation_id", how="anti").height
        hist_std_missing += right.join(left.select("source_observation_id"), on="source_observation_id", how="anti").height
        compare_std_hist += int(left.join(right, on="source_observation_id", how="inner", suffix="_history").select(
            (
                _null_safe_ne("message_id", "message_id_history")
                | _null_safe_ne("identity_key", "identity_key_history")
                | _null_safe_ne("version_no", "version_no_history")
                | _null_safe_ne("is_current", "is_current_history")
                | _null_safe_ne("source_file_id", "source_file_id_history")
            ).sum().alias("mismatches")
        ).item() or 0)
        del left, right
    _safe_remove_tree(std_dir, work_root)
    _safe_remove_tree(hist_dir, work_root)

    current_columns = ["source_observation_id", "content_hash", "identity_key", "source_file_id", "city_code", "source_role"]
    std_cur_dir = work_root / "standard_current_left"
    cur_dir = work_root / "current_index_right"
    _bucket_input_dataset(root / "standard_observations", current_columns, "source_observation_id", std_cur_dir, current_only=True)
    _bucket_input_dataset(root / "current_message_index", current_columns, "source_observation_id", cur_dir)
    cur_std_missing = cur_missing_std = cur_mismatches = 0
    for bucket in range(BUCKET_COUNT):
        guard.check("dataset_reconciliation")
        left = pl.read_parquet(std_cur_dir / f"bucket-{bucket:02d}.parquet")
        right = pl.read_parquet(cur_dir / f"bucket-{bucket:02d}.parquet")
        cur_std_missing += left.join(right.select("source_observation_id"), on="source_observation_id", how="anti").height
        cur_missing_std += right.join(left.select("source_observation_id"), on="source_observation_id", how="anti").height
        cur_mismatches += int(left.join(right, on="source_observation_id", how="inner", suffix="_index").select(
            (
                _null_safe_ne("content_hash", "content_hash_index")
                | _null_safe_ne("identity_key", "identity_key_index")
                | _null_safe_ne("source_file_id", "source_file_id_index")
                | _null_safe_ne("city_code", "city_code_index")
                | _null_safe_ne("source_role", "source_role_index")
            ).sum().alias("mismatches")
        ).item() or 0)
        del left, right
    _safe_remove_tree(std_cur_dir, work_root)
    _safe_remove_tree(cur_dir, work_root)

    message_columns = ["message_id", "content_hash"]
    cur_msg_dir = work_root / "current_message_left"
    cls_dir = work_root / "classification_right"
    _bucket_input_dataset(root / "current_message_index", message_columns, "message_id", cur_msg_dir)
    _bucket_input_dataset(root / "classification_input", message_columns, "message_id", cls_dir)
    cls_missing_from_current = cls_extra = cls_mismatches = 0
    for bucket in range(BUCKET_COUNT):
        guard.check("dataset_reconciliation")
        left = pl.read_parquet(cur_msg_dir / f"bucket-{bucket:02d}.parquet")
        right = pl.read_parquet(cls_dir / f"bucket-{bucket:02d}.parquet")
        cls_missing_from_current += left.join(right.select("message_id"), on="message_id", how="anti").height
        cls_extra += right.join(left.select("message_id"), on="message_id", how="anti").height
        cls_mismatches += int(left.join(right, on="message_id", how="inner", suffix="_classification").select(
            _null_safe_ne("content_hash", "content_hash_classification").sum().alias("mismatches")
        ).item() or 0)
        del left, right
    _safe_remove_tree(cur_msg_dir, work_root)
    _safe_remove_tree(cls_dir, work_root)
    _safe_remove_tree(work_root, output_dir / "work")

    result = {
        "counts": counts,
        "standard_history": {"missing_in_history": std_hist_missing, "extra_in_history": hist_std_missing, "field_mismatches": compare_std_hist},
        "standard_current_index": {"current_missing_in_index": cur_std_missing, "index_missing_in_standard_current": cur_missing_std, "field_mismatches": cur_mismatches},
        "current_classification": {"current_missing_in_classification": cls_missing_from_current, "classification_extra": cls_extra, "content_hash_mismatches": cls_mismatches},
        "classification_gap_note": "classification_input is an eligibility subset; a non-zero gap is reported, not repaired",
        "comparison_method": f"{BUCKET_COUNT} disk-backed key buckets; per-bucket joins only; no national in-memory join",
    }
    _json_dump_atomic(output_dir / "dataset_reconciliation.json", result)
    checkpoint.mark_stage("dataset_reconciliation")
    log.event("dataset_reconciliation_completed", **counts)
    return result


def _bucket_index(value: str) -> int:
    if not value:
        return 0
    prefix = value[:8]
    if len(prefix) == 8 and all(char in "0123456789abcdefABCDEF" for char in prefix):
        primary = int(value[0], 16)
        refinement = 16 * (int(value[1], 16) // 4)
        return (primary + refinement) % BUCKET_COUNT
    return hashlib.sha256(value.encode("utf-8", errors="replace")).digest()[0] % BUCKET_COUNT


class _BucketWriters:
    def __init__(self, directory: Path, schema: pa.Schema, guard: ResourceGuard | None = None) -> None:
        self.guard = guard
        directory.mkdir(parents=True, exist_ok=True)
        self.directory = directory
        self.schema = schema
        self.writers: list[Any] = []
        self.pending: list[list[pa.RecordBatch]] = [[] for _ in range(BUCKET_COUNT)]
        self.pending_rows = [0] * BUCKET_COUNT
        self.pending_total_rows = 0
        # Bound the aggregate buffer, not each bucket independently.  A per-bucket
        # 50k threshold allowed roughly 3.2 million buffered rows at 64 buckets.
        self.pending_limit_per_bucket = max(1000, 50000 // BUCKET_COUNT)
        for index in range(BUCKET_COUNT):
            self.writers.append(pq.ParquetWriter(directory / f"bucket-{index:02d}.parquet", schema, compression="snappy"))

    def add(self, batch: pa.RecordBatch, key_column: str) -> None:
        values = batch.column(batch.schema.get_field_index(key_column)).to_pylist()
        indices = pa.array([_bucket_index(value) if value else 0 for value in values], type=pa.int8())
        for bucket in range(BUCKET_COUNT):
            selected = pc.filter(batch, pc.equal(indices, bucket))
            if selected.num_rows:
                if self.pending_total_rows + selected.num_rows > MAX_BUCKET_PENDING_ROWS:
                    self.flush_all()
                self.pending[bucket].append(selected)
                self.pending_rows[bucket] += selected.num_rows
                self.pending_total_rows += selected.num_rows
                if self.pending_rows[bucket] >= self.pending_limit_per_bucket:
                    self.flush(bucket)

    def flush(self, bucket: int) -> None:
        if self.pending[bucket]:
            table = pa.Table.from_batches(self.pending[bucket]).cast(self.schema)
            if self.guard is not None:
                self.guard.check_write(f"bucket_write_{bucket}", table.nbytes)
            self.writers[bucket].write_table(table)
            self.pending_total_rows -= self.pending_rows[bucket]
            self.pending[bucket].clear()
            self.pending_rows[bucket] = 0

    def flush_all(self) -> None:
        for bucket in range(BUCKET_COUNT):
            self.flush(bucket)

    def close(self) -> None:
        self.flush_all()
        for writer in self.writers:
            writer.close()


def _bucket_input_dataset(input_dir: Path, columns: list[str], key_column: str, work_dir: Path, *, current_only: bool = False) -> None:
    _safe_remove_tree(work_dir, work_dir.parent)
    first = sorted(input_dir.glob("*.parquet"))[0]
    source_schema = pq.ParquetFile(first).schema_arrow
    schema = pa.schema([source_schema.field(name) for name in columns])
    scan_columns = columns + (["is_current"] if current_only else [])
    dataset = ds.dataset(str(input_dir), format="parquet")
    writers = _BucketWriters(work_dir, schema)
    try:
        for batch in dataset.to_batches(columns=scan_columns, batch_size=MAX_BATCH_ROWS, use_threads=False):
            if current_only:
                batch = pc.filter(batch, pc.equal(batch.column(batch.schema.get_field_index("is_current")), True))
                batch = batch.select(columns)
            if batch.num_rows:
                writers.add(batch, key_column)
        writers.close()
    finally:
        writers.close()


def _iter_key_batches(keys_dir: Path, columns: list[str]) -> Iterator[pa.RecordBatch]:
    dataset = ds.dataset(str(keys_dir), format="parquet")
    yield from dataset.to_batches(columns=columns, batch_size=MAX_BATCH_ROWS, use_threads=False)


def _new_pair_counter() -> dict[tuple[str, str], dict[str, int]]:
    return {}


def _add_pair(counter: dict[tuple[str, str], dict[str, int]], left: str, right: str, **increments: int) -> None:
    if left == right:
        return
    pair = (left, right) if left < right else (right, left)
    target = counter.setdefault(pair, {})
    for key, value in increments.items():
        target[key] = target.get(key, 0) + int(value)


def _consume_file_groups(groups: pl.DataFrame, key_column: str, mode: str, counter: dict[tuple[str, str], dict[str, int]]) -> tuple[int, int]:
    shared_groups = 0
    starred = 0
    for row in groups.iter_rows(named=True):
        files = sorted(str(item) for item in row["files"])
        shared_groups += 1
        if len(files) > MAX_GROUP_FILES:
            starred += 1
            anchor = files[0]
            pairs = [(anchor, other) for other in files[1:]]
        else:
            pairs = [(files[i], files[j]) for i in range(len(files)) for j in range(i + 1, len(files))]
        if mode == "content":
            file_counts = {str(item["source_file_id"]): int(item["count"]) for item in row.get("file_counts", [])}
        elif mode == "identity":
            increments = {
                "intersection": 1,
                "version_groups": int(row["content_hash_count"] > 1),
                "date_version_groups": int(row["message_date_count"] > 1),
                "reply_version_groups": int(row["reply_hash_count"] > 1),
                "max_date_span_days": int(row["date_span_days"] or 0),
            }
        else:
            increments = {"intersection": 1}
        for left, right in pairs:
            if mode == "content":
                pair_increments = {
                    "intersection": 1,
                    "date_consistent": int(row["message_date_count"] <= 1),
                    "reply_consistent": int(row["reply_hash_count"] <= 1),
                    "title_body_consistent": int(row["title_body_hash_count"] <= 1),
                    "count_mismatch_groups": int(file_counts.get(left, 0) != file_counts.get(right, 0)),
                }
            else:
                pair_increments = increments
            _add_pair(counter, left, right, **pair_increments)
    return shared_groups, starred


def _run_key_bucket_pass(
    output_dir: Path,
    key_column: str,
    mode: str,
    log: SafeLog,
    guard: ResourceGuard,
) -> tuple[dict[tuple[str, str], dict[str, int]], dict[str, int], dict[str, int]]:
    guard.check(f"bucket_{key_column}")
    work_dir = output_dir / "work" / key_column
    _safe_remove_tree(work_dir, output_dir / "work")
    if mode == "content":
        columns = [key_column, "source_file_id", "message_date", "reply_hash", "title_body_hash", "body_hash"]
    elif mode == "identity":
        columns = [key_column, "source_file_id", "content_hash", "message_date", "reply_hash"]
    else:
        columns = [key_column, "source_file_id"]
    schema = pa.schema([KEY_SCHEMA.field(name) for name in columns])
    writers = _BucketWriters(work_dir, schema, guard)
    started = time.perf_counter()
    rows = 0
    try:
        for batch in _iter_key_batches(output_dir / "keys", columns):
            guard.check(f"bucket_batch_{key_column}")
            writers.add(batch, key_column)
            rows += batch.num_rows
        writers.close()
        counter: dict[tuple[str, str], dict[str, int]] = {}
        file_distinct: Counter[str] = Counter()
        shared_groups = 0
        starred_groups = 0
        for bucket in range(BUCKET_COUNT):
            guard.check(f"bucket_{key_column}")
            frame = pl.read_parquet(work_dir / f"bucket-{bucket:02d}.parquet")
            if frame.height == 0:
                continue
            frame = frame.filter(pl.col(key_column).is_not_null())
            if frame.height == 0:
                continue
            per_file = frame.group_by("source_file_id").agg(pl.col(key_column).n_unique().alias("distinct"))
            for item in per_file.iter_rows(named=True):
                file_distinct[item["source_file_id"]] += int(item["distinct"])
            if mode == "content":
                groups = frame.group_by(key_column).agg(
                    pl.col("source_file_id").unique().sort().alias("files"),
                    pl.col("source_file_id").value_counts().alias("file_counts"),
                    pl.col("message_date").n_unique().alias("message_date_count"),
                    pl.col("reply_hash").drop_nulls().n_unique().alias("reply_hash_count"),
                    pl.col("title_body_hash").drop_nulls().n_unique().alias("title_body_hash_count"),
                    pl.col("body_hash").drop_nulls().n_unique().alias("body_hash_count"),
                ).filter(pl.col("files").list.len() > 1)
            elif mode == "identity":
                groups = frame.group_by(key_column).agg(
                    pl.col("source_file_id").unique().sort().alias("files"),
                    pl.col("content_hash").n_unique().alias("content_hash_count"),
                    pl.col("message_date").n_unique().alias("message_date_count"),
                    pl.col("reply_hash").drop_nulls().n_unique().alias("reply_hash_count"),
                    (pl.col("message_date").max() - pl.col("message_date").min()).dt.total_days().alias("date_span_days"),
                ).filter(pl.col("files").list.len() > 1)
            else:
                groups = frame.group_by(key_column).agg(
                    pl.col("source_file_id").unique().sort().alias("files"),
                ).filter(pl.col("files").list.len() > 1)
            group_count, starred = _consume_file_groups(groups, key_column, mode, counter)
            shared_groups += group_count
            starred_groups += starred
            del frame, groups
        return counter, dict(file_distinct), {"shared_groups": shared_groups, "starred_groups": starred_groups, "rows_scanned": rows}
    finally:
        writers.close()
        _safe_remove_tree(work_dir, output_dir / "work")


def _base_file_stat(source_file_id: str) -> dict[str, Any]:
    return {
        "source_file_id": source_file_id,
        "observations": 0,
        "current_records": 0,
        "source_roles": set(),
        "source_city_codes": set(),
        "platform_ids": set(),
        "date_min": None,
        "date_max": None,
    }


def _update_date_stat(stat: dict[str, Any], value: date | None) -> None:
    if value is None:
        return
    if stat["date_min"] is None or value < stat["date_min"]:
        stat["date_min"] = value
    if stat["date_max"] is None or value > stat["date_max"]:
        stat["date_max"] = value


def _collect_file_base_stats(output_dir: Path) -> tuple[dict[str, dict[str, Any]], dict[str, Any]]:
    stats: dict[str, dict[str, Any]] = {}
    d1_national = 0
    d1_city_quarter: Counter[str] = Counter()
    d1_platform: Counter[str] = Counter()
    d1_file: Counter[str] = Counter()
    d0_city_quarter: Counter[str] = Counter()
    columns = ["source_file_id", "source_role", "source_city_code", "platform_id", "message_date", "quarter", "is_current"]
    for batch in _iter_key_batches(output_dir / "keys", columns):
        for row in batch.to_pylist():
            file_id = row["source_file_id"]
            stat = stats.get(file_id)
            if stat is None:
                stat = _base_file_stat(file_id)
                stats[file_id] = stat
            stat["observations"] += 1
            stat["source_roles"].add(row["source_role"] or "unknown")
            stat["source_city_codes"].add(row["source_city_code"] or "unknown")
            stat["platform_ids"].add(row["platform_id"] or "unknown")
            _update_date_stat(stat, row["message_date"])
            city = row["source_city_code"] or "unknown"
            quarter = row["quarter"] or "unknown_quarter"
            d0_city_quarter[f"{city}|{quarter}"] += 1
            if row["is_current"]:
                stat["current_records"] += 1
                d1_national += 1
                d1_city_quarter[f"{city}|{quarter}"] += 1
                d1_platform[row["platform_id"] or "unknown"] += 1
                d1_file[file_id] += 1
    return stats, {
        "d1_national": d1_national,
        "d1_city_quarter": dict(d1_city_quarter),
        "d1_platform": dict(d1_platform),
        "d1_file": dict(d1_file),
        "d0_city_quarter": dict(d0_city_quarter),
    }


def _load_registry(registry_dir: Path) -> list[dict[str, Any]]:
    rows = read_csv(registry_dir / "source_file_registry.csv")
    mapping = {row["source_file_id"]: row for row in read_csv(registry_dir / "source_city_mapping.csv")}
    for row in rows:
        row["source_rank"] = int(row.get("source_rank") or 0)
        row["actual_records"] = int(row.get("actual_records") or 0)
        row["mapping_review_status"] = mapping.get(row["source_file_id"], {}).get("review_status", "unknown")
    return rows


def _load_lineage_edges(evidence_dir: Path) -> tuple[set[tuple[str, str]], dict[tuple[str, str], set[str]]]:
    mapping_pairs: set[tuple[str, str]] = set()
    evidence_types: dict[tuple[str, str], set[str]] = defaultdict(set)
    path = evidence_dir / "source_lineage.csv"
    with path.open("r", encoding="utf-8-sig", newline="") as handle:
        for row in csv.DictReader(handle):
            left = row.get("source_file_id") or ""
            right = row.get("related_file_id") or ""
            if not left or not right or left == right:
                continue
            pair = tuple(sorted((left, right)))
            evidence_types[pair].add(row.get("evidence_type") or "unknown")
            if row.get("evidence_type") == "mapping_evidence_path":
                mapping_pairs.add(pair)
    return mapping_pairs, evidence_types


def _raw_summary_roles(left_role: str, right_role: str) -> bool:
    roles = {left_role, right_role}
    return "summary_dataset" in roles and bool(roles & {"jsonl_primary", "crawler_data", "standalone"})


def _classify_pair(row: dict[str, Any]) -> None:
    content = int(row["content_intersection"])
    identity = int(row["identity_intersection"])
    left_distinct = int(row["left_distinct_content"])
    right_distinct = int(row["right_distinct_content"])
    mapping_edge = bool(row["mapping_evidence_edge"])
    raw_summary = _raw_summary_roles(row["left_source_role"], row["right_source_role"])
    metadata_conflict = (
        int(row["content_date_consistent_groups"]) < content
        or int(row["content_reply_consistent_groups"]) < content
        or int(row["content_title_body_consistent_groups"]) < content
    )
    exact_sets = content > 0 and content == left_distinct == right_distinct
    exact_rows = exact_sets and int(row["left_records"]) == int(row["right_records"]) and int(row.get("content_count_mismatch_groups", 0)) == 0
    if row["pair_origin"] == "independent_control":
        relationship, subtype, confidence = "independent", "no_shared_analytic_key_same_city_platform_control", "medium"
    elif int(row["identity_version_groups"]) > 0 and (content == 0 or identity > content) and not exact_rows:
        relationship, subtype, confidence = "historical_update", "shared_identity_with_content_versions", "high"
    elif exact_rows:
        if raw_summary:
            relationship, subtype, confidence = "raw_summary", "exact_duplicate_export", "high"
        else:
            relationship, subtype, confidence = "exact_duplicate_export", "equal_content_set_and_row_count", "high"
    elif content > 0 and raw_summary:
        relationship, subtype, confidence = "raw_summary", "partial_or_row_count_difference", "medium"
    elif content > 0:
        if content == min(left_distinct, right_distinct):
            subtype = "left_content_subset" if left_distinct < right_distinct else "right_content_subset"
        else:
            subtype = "partial_content_overlap"
        relationship, confidence = "partial_coverage", "medium"
    elif identity > 0 or int(row["external_id_intersection"]) > 0 or int(row["url_intersection"]) > 0:
        relationship, subtype, confidence = "unknown", "identity_overlap_without_content_overlap", "low"
    elif int(row["title_body_intersection"]) > 0 or int(row["body_intersection"]) > 0:
        relationship, subtype, confidence = "unknown", "text_block_overlap_only", "low"
    else:
        relationship, subtype, confidence = "unknown", "mapping_only_or_insufficient_evidence", "low"
    risk = 0
    flags: list[str] = []
    if row["city_scope_conflict"]:
        risk += 35
        flags.append("cross_city")
    if row["platform_scope_conflict"]:
        risk += 30
        flags.append("cross_platform")
    if metadata_conflict:
        risk += 40
        flags.append("metadata_conflict")
    if int(row["identity_version_groups"]) > 0:
        risk += 15
        flags.append("identity_versions")
    if relationship in {"unknown", "independent"}:
        risk += 10
        flags.append("not_identity_proof")
    row.update({
        "relationship": relationship,
        "relationship_subtype": subtype,
        "confidence": confidence,
        "risk_score": risk,
        "risk_flags": "|".join(sorted(set(flags))),
        "auto_merge": "false",
        "scenario_status": "candidate_only_not_applied",
    })


def _build_file_matrix(output_dir: Path, evidence_dir: Path, registry_dir: Path, checkpoint: Checkpoint, log: SafeLog, guard: ResourceGuard) -> dict[str, Any]:
    guard.check("file_matrix")
    stats, dimensions = _collect_file_base_stats(output_dir)
    pair_counters: dict[str, dict[tuple[str, str], dict[str, int]]] = {}
    file_distinct: dict[str, dict[str, int]] = defaultdict(dict)
    pass_summaries: dict[str, Any] = {}
    for key in URL_SIMPLE_KEYS + ("identity_key_hash", "content_hash"):
        mode = "identity" if key == "identity_key_hash" else "content" if key == "content_hash" else "simple"
        counter, distinct, summary = _run_key_bucket_pass(output_dir, key, mode, log, guard)
        pair_counters[key] = counter
        for file_id, value in distinct.items():
            file_distinct[file_id][key] = value
        pass_summaries[key] = summary
        log.event("bucket_pass_completed", key=key, mode=mode, **summary)
    mapping_pairs, lineage_evidence = _load_lineage_edges(evidence_dir)
    candidate_pairs = set(mapping_pairs)
    for key, counter in pair_counters.items():
        if key != "reply_hash":  # reply text is weak evidence and never creates a file pair alone
            candidate_pairs.update(counter)
    registry = _load_registry(registry_dir)
    registry_by_id = {row["source_file_id"]: row for row in registry}
    observed_ids = sorted(stats)
    controls: list[tuple[str, str]] = []
    buckets: dict[tuple[str, str], list[str]] = defaultdict(list)
    for file_id in observed_ids:
        stat = stats[file_id]
        if stat["observations"] == 0:
            continue
        for city in sorted(stat["source_city_codes"]):
            for platform in sorted(stat["platform_ids"]):
                buckets[(city, platform)].append(file_id)
    for key in sorted(buckets):
        files = sorted(set(buckets[key]))
        if len(files) < 2:
            continue
        proposals = [(files[i], files[i + 1]) for i in range(len(files) - 1)]
        proposals.append((files[0], files[-1]))
        for left, right in proposals:
            pair = tuple(sorted((left, right)))
            if pair in candidate_pairs:
                continue
            controls.append(pair)
            if len(controls) >= 500:
                break
        if len(controls) >= 500:
            break
    rows: list[dict[str, Any]] = []
    relationship_counts: Counter[str] = Counter()
    file_relationship_counts: dict[str, Counter[str]] = defaultdict(Counter)
    for pair in sorted(candidate_pairs | set(controls), key=lambda item: (item[0], item[1])):
        left_id, right_id = pair
        left = stats.get(left_id, _base_file_stat(left_id))
        right = stats.get(right_id, _base_file_stat(right_id))
        left_registry = registry_by_id.get(left_id, {})
        right_registry = registry_by_id.get(right_id, {})
        left_role = left_registry.get("source_role") or (sorted(left["source_roles"])[0] if left["source_roles"] else "unknown")
        right_role = right_registry.get("source_role") or (sorted(right["source_roles"])[0] if right["source_roles"] else "unknown")
        content_values = pair_counters["content_hash"].get(pair, {})
        identity_values = pair_counters["identity_key_hash"].get(pair, {})
        content_intersection = int(content_values.get("intersection", 0))
        left_distinct = int(file_distinct[left_id].get("content_hash", 0))
        right_distinct = int(file_distinct[right_id].get("content_hash", 0))
        union = left_distinct + right_distinct - content_intersection
        left_min, left_max = left["date_min"], left["date_max"]
        right_min, right_max = right["date_min"], right["date_max"]
        overlap_days = 0
        if left_min and left_max and right_min and right_max:
            start = max(left_min, right_min)
            end = min(left_max, right_max)
            overlap_days = max(0, (end - start).days + 1)
        left_span = (left_max - left_min).days + 1 if left_min and left_max else 0
        right_span = (right_max - right_min).days + 1 if right_min and right_max else 0
        left_cities = sorted(left["source_city_codes"])
        right_cities = sorted(right["source_city_codes"])
        left_platforms = sorted(left["platform_ids"])
        right_platforms = sorted(right["platform_ids"])
        city_overlap = bool(set(left_cities) & set(right_cities))
        platform_overlap = bool(set(left_platforms) & set(right_platforms))
        row = {
            "left_source_file_id": left_id,
            "right_source_file_id": right_id,
            "left_source_role": left_role,
            "right_source_role": right_role,
            "left_city_codes": "|".join(left_cities),
            "right_city_codes": "|".join(right_cities),
            "left_platform_ids": "|".join(left_platforms),
            "right_platform_ids": "|".join(right_platforms),
            "left_records": left["observations"],
            "right_records": right["observations"],
            "left_current_records": left["current_records"],
            "right_current_records": right["current_records"],
            "left_distinct_content": left_distinct,
            "right_distinct_content": right_distinct,
            "content_intersection": content_intersection,
            "content_left_coverage": round(content_intersection / left_distinct, 6) if left_distinct else 0,
            "content_right_coverage": round(content_intersection / right_distinct, 6) if right_distinct else 0,
            "content_jaccard": round(content_intersection / union, 6) if union else 0,
            "external_id_intersection": int(pair_counters["external_id_hash"].get(pair, {}).get("intersection", 0)),
            "url_intersection": int(pair_counters["url_hash"].get(pair, {}).get("intersection", 0)),
            "identity_intersection": int(identity_values.get("intersection", 0)),
            "title_body_intersection": int(pair_counters["title_body_hash"].get(pair, {}).get("intersection", 0)),
            "body_intersection": int(pair_counters["body_hash"].get(pair, {}).get("intersection", 0)),
            "reply_hash_intersection": int(pair_counters["reply_hash"].get(pair, {}).get("intersection", 0)),
            "content_date_consistent_groups": int(content_values.get("date_consistent", 0)),
            "content_reply_consistent_groups": int(content_values.get("reply_consistent", 0)),
            "content_title_body_consistent_groups": int(content_values.get("title_body_consistent", 0)),
            "content_count_mismatch_groups": int(content_values.get("count_mismatch_groups", 0)),
            "identity_version_groups": int(identity_values.get("version_groups", 0)),
            "identity_date_version_groups": int(identity_values.get("date_version_groups", 0)),
            "identity_reply_version_groups": int(identity_values.get("reply_version_groups", 0)),
            "identity_max_date_span_days": int(identity_values.get("max_date_span_days", 0)),
            "left_date_min": _date_text(left_min),
            "left_date_max": _date_text(left_max),
            "right_date_min": _date_text(right_min),
            "right_date_max": _date_text(right_max),
            "date_range_overlap_days": overlap_days,
            "left_time_coverage": round(overlap_days / left_span, 6) if left_span else 0,
            "right_time_coverage": round(overlap_days / right_span, 6) if right_span else 0,
            "same_city": str(city_overlap).lower(),
            "same_platform": str(platform_overlap).lower(),
            "city_scope_conflict": str(bool(left_cities and right_cities and not city_overlap)).lower(),
            "platform_scope_conflict": str(bool(left_platforms and right_platforms and not platform_overlap)).lower(),
            "mapping_evidence_edge": str(pair in mapping_pairs).lower(),
            "lineage_evidence_types": "|".join(sorted(lineage_evidence.get(pair, set()))),
            "pair_origin": "independent_control" if pair in controls else "hash_or_lineage_candidate",
        }
        _classify_pair(row)
        rows.append(row)
        relationship_counts[row["relationship"]] += 1
        file_relationship_counts[left_id][row["relationship"]] += 1
        file_relationship_counts[right_id][row["relationship"]] += 1
    rows.sort(key=lambda row: (-int(row["risk_score"]), row["relationship"], row["left_source_file_id"], row["right_source_file_id"]))
    _write_csv(output_dir / "file_overlap_matrix.csv", rows, MATRIX_FIELDS, guard=guard)
    file_rows = []
    for source in registry:
        file_id = source["source_file_id"]
        stat = stats.get(file_id, _base_file_stat(file_id))
        file_rows.append({
            "source_file_id": file_id,
            "relative_path": source["relative_path"],
            "source_role": source["source_role"],
            "registry_city_code": source.get("city_code") or "unknown",
            "registry_platform_key": source.get("platform_key") or "unknown",
            "source_rank": source["source_rank"],
            "mapping_review_status": source["mapping_review_status"],
            "observations": stat["observations"],
            "current_records": stat["current_records"],
            "source_city_codes": "|".join(sorted(stat["source_city_codes"])),
            "platform_ids": "|".join(sorted(stat["platform_ids"])),
            "date_min": _date_text(stat["date_min"]),
            "date_max": _date_text(stat["date_max"]),
            "distinct_external_id": int(file_distinct[file_id].get("external_id_hash", 0)),
            "distinct_url": int(file_distinct[file_id].get("url_hash", 0)),
            "distinct_identity": int(file_distinct[file_id].get("identity_key_hash", 0)),
            "distinct_content": int(file_distinct[file_id].get("content_hash", 0)),
            "distinct_title_body": int(file_distinct[file_id].get("title_body_hash", 0)),
            "distinct_body": int(file_distinct[file_id].get("body_hash", 0)),
            "distinct_reply": int(file_distinct[file_id].get("reply_hash", 0)),
            "relationship_counts": dict(sorted(file_relationship_counts[file_id].items())),
        })
    file_stats = pl.DataFrame(file_rows)
    guard.check_write("write_file_stats_parquet", max(1, int(file_stats.estimated_size()) * 2))
    file_stats.write_parquet(output_dir / "file_stats.parquet", compression="zstd")
    summary = {
        "registry_files": len(registry),
        "observed_files": len(observed_ids),
        "candidate_pairs": len(candidate_pairs),
        "independent_controls": len(controls),
        "matrix_rows": len(rows),
        "relationship_counts": dict(sorted(relationship_counts.items())),
        "bucket_passes": pass_summaries,
        "max_group_file_cap": MAX_GROUP_FILES,
        "pair_policy": "file pairs are emitted only from shared hash buckets or explicit lineage edges; no nationwide all-pairs row comparison",
        "dimensions": dimensions,
    }
    _json_dump_atomic(output_dir / "file_matrix_summary.json", summary)
    checkpoint.mark_stage("file_matrix")
    log.event("file_matrix_completed", matrix_rows=len(rows), candidate_pairs=len(candidate_pairs), independent_controls=len(controls))
    return summary


def _role_pattern(roles: list[str]) -> str:
    roles = sorted(set(roles))
    if len(roles) == 1:
        return "same_role:" + roles[0]
    if len(roles) == 2:
        return "|".join(roles)
    return "multi_role"


def _key_file_pair_count_expr(key_column: str) -> pl.Expr:
    return (
        pl.when(pl.col(key_column).is_not_null())
        .then(pl.struct(key_column, "source_file_id"))
        .otherwise(None)
        .drop_nulls()
        .n_unique()
    )


def _unknown_value_count_expr(column: str) -> pl.Expr:
    return (
        pl.col(column).is_null()
        | (pl.col(column).fill_null("").str.to_lowercase() == "unknown")
    ).sum()


def _pair_evidence_cover(files: list[str], evidence_pairs: set[tuple[str, str]]) -> bool:
    """Require every file to be covered and the evidence graph to be connected."""
    if len(files) < 2:
        return False
    adjacency: dict[str, set[str]] = {file_id: set() for file_id in files}
    for index, left in enumerate(files):
        for right in files[index + 1:]:
            if (left, right) in evidence_pairs:
                adjacency[left].add(right)
                adjacency[right].add(left)
    if any(not adjacency[file_id] for file_id in files):
        return False
    visited: set[str] = set()
    stack = [files[0]]
    while stack:
        current = stack.pop()
        if current in visited:
            continue
        visited.add(current)
        stack.extend(adjacency[current] - visited)
    return len(visited) == len(files)


def _tier_for_group(row: dict[str, Any], mapping_pairs: set[tuple[str, str]], exact_pairs: set[tuple[str, str]]) -> dict[str, Any]:
    files = sorted(str(item) for item in row["source_file_ids"])
    roles = sorted(str(item) for item in row["source_roles"])
    pairs = [(files[i], files[j]) for i in range(len(files)) for j in range(i + 1, len(files))]
    mapping_evidence = _pair_evidence_cover(files, mapping_pairs)
    has_exact_edge = any(pair in exact_pairs for pair in pairs)
    exact_coverage_complete = _pair_evidence_cover(files, exact_pairs)
    insufficient_exact_coverage = has_exact_edge and not exact_coverage_complete
    shared_external = int(row["external_id_distinct"] or 0) == 1 and int(row["external_id_file_pairs"] or 0) == len(files)
    shared_url = int(row["url_distinct"] or 0) == 1 and int(row["url_file_pairs"] or 0) == len(files)
    strong_shared = shared_external or shared_url
    city_unknown_records = int(row.get("city_unknown_records", 0) or 0)
    platform_unknown_records = int(row.get("platform_unknown_records", 0) or 0)
    quarter_unknown_records = int(row.get("quarter_unknown_records", 0) or 0)
    scope_known = city_unknown_records == 0 and platform_unknown_records == 0 and quarter_unknown_records == 0
    same_city = int(row["city_count"]) == 1 and city_unknown_records == 0
    same_platform = int(row["platform_count"]) == 1 and platform_unknown_records == 0
    same_city_quarter = int(row["city_quarter_count"]) == 1 and quarter_unknown_records == 0 and city_unknown_records == 0
    same_scope = scope_known and same_city and same_platform and same_city_quarter
    metadata_consistent = all(int(row[name] or 0) <= 1 for name in (
        "message_date_count", "reply_date_count", "reply_hash_count", "title_hash_count", "body_hash_count", "title_body_hash_count",
    ))
    raw_summary = "summary_dataset" in roles and bool(set(roles) & {"jsonl_primary", "crawler_data", "standalone"})
    cross_scope = not same_scope
    unknown_scope = not scope_known
    large_group = int(row["candidate_records"]) > 50
    mixed_identity = int(row["identity_key_type_count"]) > 1
    insufficient_evidence = not (strong_shared or exact_coverage_complete or mapping_evidence)
    if unknown_scope:
        lineage_class = "unknown"
    elif cross_scope and not strong_shared:
        lineage_class = "independent"
    elif raw_summary and (mapping_evidence or strong_shared or same_scope):
        lineage_class = "raw_summary"
    elif strong_shared or exact_coverage_complete:
        lineage_class = "exact_duplicate_export"
    elif mapping_evidence:
        lineage_class = "partial_coverage"
    else:
        lineage_class = "unknown"
    if unknown_scope or cross_scope or not metadata_consistent or large_group:
        tier = "C"
    elif same_scope and metadata_consistent and (
        strong_shared or exact_coverage_complete or (raw_summary and mapping_evidence)
    ):
        tier = "A"
    elif same_scope and metadata_consistent and (raw_summary or mapping_evidence) and not large_group:
        tier = "B"
    else:
        tier = "U"
    reasons: list[str] = []
    if shared_external:
        reasons.append("shared_external_id_across_files")
    if shared_url:
        reasons.append("shared_normalized_url_across_files")
    if mapping_evidence:
        reasons.append("explicit_mapping_edge")
    if exact_coverage_complete:
        reasons.append("exact_export_graph_connected_full_coverage")
    if insufficient_exact_coverage:
        reasons.append("insufficient_exact_coverage")
    if raw_summary:
        reasons.append("raw_summary_roles")
    if unknown_scope:
        reasons.append("unknown_scope")
    if cross_scope:
        reasons.append("cross_city_platform_or_quarter")
    if not metadata_consistent:
        reasons.append("metadata_conflict")
    if large_group:
        reasons.append("large_content_group")
    if mixed_identity:
        reasons.append("mixed_identity_types")
    if insufficient_evidence:
        reasons.append("insufficient_independent_evidence")
    risk = 0
    if unknown_scope:
        risk += 50
    if insufficient_exact_coverage:
        risk += 20
    if not same_city:
        risk += 40
    if not same_platform:
        risk += 35
    if not same_city_quarter:
        risk += 20
    if not metadata_consistent:
        risk += 50
    if large_group:
        risk += 20
    if mixed_identity:
        risk += 10
    if not strong_shared:
        risk += 10
    priority = "P0" if tier == "C" and risk >= 70 else "P1" if tier in {"C", "U"} else "P2"
    action = {
        "A": "candidate_current_after_human_review",
        "B": "review_lineage_before_any_merge",
        "C": "do_not_merge_scope_and_metadata_review",
        "U": "manual_review_insufficient_evidence",
    }[tier]
    return {
        "group_id": "D2_" + str(row["content_hash"])[:24],
        "tier": tier,
        "lineage_class": lineage_class,
        "tier_reason": "|".join(reasons),
        "risk_score": risk,
        "review_priority": priority,
        "role_pattern": _role_pattern(roles),
        "shared_external_id": str(shared_external).lower(),
        "shared_url": str(shared_url).lower(),
        "mapping_pair_evidence": str(mapping_evidence).lower(),
        "exact_export_pair_evidence": str(exact_coverage_complete).lower(),
        "exact_coverage_complete": str(exact_coverage_complete).lower(),
        "insufficient_exact_coverage": str(insufficient_exact_coverage).lower(),
        "scope_known": str(scope_known).lower(),
        "unknown_scope": str(unknown_scope).lower(),
        "insufficient_evidence": str(insufficient_evidence).lower(),
        "metadata_consistent": str(metadata_consistent).lower(),
        "cross_scope": str(cross_scope).lower(),
        "large_group": str(large_group).lower(),
        "proposed_action": action,
        "auto_merge": "false",
        "scenario_status": "candidate_only_not_applied",
    }


def _scope_counter_update(counter: dict[str, dict[str, list[int]]], dimension: str, tier: str, records: int, groups: int, removed: int, cross_records: int, cross_groups: int) -> None:
    target = counter.setdefault(dimension, {}).setdefault(tier, [0, 0, 0, 0, 0])
    target[0] += int(records)
    target[1] += int(groups)
    target[2] += int(removed)
    target[3] += int(cross_records)
    target[4] += int(cross_groups)


def _update_scope_counters(recs: pl.DataFrame, scope: str, counter: dict[str, dict[str, list[int]]]) -> None:
    if scope == "national":
        dimension = pl.lit("ALL").alias("dimension_key")
        cross = ((pl.col("city_count") > 1) | (pl.col("platform_count") > 1)).alias("cross_flag")
    elif scope == "city_quarter":
        dimension = pl.concat_str([pl.col("source_city_code").fill_null("unknown"), pl.lit("|"), pl.col("quarter").fill_null("unknown_quarter")]).alias("dimension_key")
        cross = (pl.col("city_quarter_count") > 1).alias("cross_flag")
    elif scope == "platform":
        dimension = pl.col("platform_id").fill_null("unknown").alias("dimension_key")
        cross = (pl.col("platform_count") > 1).alias("cross_flag")
    else:
        dimension = pl.col("source_file_id").alias("dimension_key")
        cross = (pl.col("source_file_count") > 1).alias("cross_flag")
    grouped = recs.group_by([dimension, "content_hash", "tier", cross]).agg(pl.len().alias("n"))
    summary = grouped.group_by(["dimension_key", "tier", "cross_flag"]).agg(
        pl.col("n").sum().alias("records"),
        pl.len().alias("groups"),
        (pl.col("n") - 1).sum().alias("removed"),
    )
    for row in summary.iter_rows(named=True):
        cross_flag = bool(row["cross_flag"])
        _scope_counter_update(
            counter,
            row["dimension_key"],
            row["tier"],
            row["records"],
            row["groups"],
            row["removed"],
            row["records"] if cross_flag else 0,
            row["groups"] if cross_flag else 0,
        )


def _load_existing_review(evidence_dir: Path) -> list[dict[str, str]]:
    with (evidence_dir / "dedupe_review_pairs.csv").open("r", encoding="utf-8-sig", newline="") as handle:
        return list(csv.DictReader(handle))


def _analyze_d2(output_dir: Path, evidence_dir: Path, checkpoint: Checkpoint, log: SafeLog, guard: ResourceGuard) -> dict[str, Any]:
    guard.check("d2_analysis")
    matrix_path = output_dir / "file_overlap_matrix.csv"
    exact_pairs: set[tuple[str, str]] = set()
    with matrix_path.open("r", encoding="utf-8-sig", newline="") as handle:
        for row in csv.DictReader(handle):
            if row["relationship"] == "exact_duplicate_export":
                exact_pairs.add(tuple(sorted((row["left_source_file_id"], row["right_source_file_id"]))))
    mapping_pairs, _ = _load_lineage_edges(evidence_dir)
    existing_review = _load_existing_review(evidence_dir)
    existing_d2 = {row["group_id"]: row for row in existing_review if row.get("candidate_stage") == "D2_EXACT_CONTENT_CROSS_FILE_CANDIDATE"}
    work_dir = output_dir / "work" / "d2_content"
    _safe_remove_tree(work_dir, output_dir / "work")
    columns = [
        "content_hash", "source_file_id", "source_role", "source_city_code", "platform_id", "quarter",
        "message_date", "reply_date", "reply_hash", "title_hash", "body_hash", "title_body_hash",
        "identity_key_type", "external_id_hash", "url_hash",
    ]
    schema = pa.schema([KEY_SCHEMA.field(name) for name in columns])
    writers = _BucketWriters(work_dir, schema)
    started = time.perf_counter()
    current_rows = 0
    try:
        for batch in _iter_key_batches(output_dir / "keys", columns + ["is_current"]):
            is_current = pc.equal(batch.column(batch.schema.get_field_index("is_current")), True)
            has_content = pc.is_valid(batch.column(batch.schema.get_field_index("content_hash")))
            current_batch = pc.filter(batch, pc.and_(is_current, has_content))
            if current_batch.num_rows:
                writers.add(current_batch.select(columns), "content_hash")
                current_rows += current_batch.num_rows
        writers.close()
        tier_counts: Counter[str] = Counter()
        tier_records: Counter[str] = Counter()
        lineage_counts: Counter[str] = Counter()
        insufficient_exact_coverage_count = 0
        unknown_scope_count = 0
        insufficient_evidence_count = 0
        scope_counters: dict[str, dict[str, dict[str, list[int]]]] = {scope: {} for scope in ("national", "city_quarter", "platform", "source_file")}
        city_tier: dict[str, dict[str, list[int]]] = defaultdict(dict)
        city_files: dict[str, set[str]] = defaultdict(set)
        city_platforms: dict[str, set[str]] = defaultdict(set)
        review_tier_map: dict[str, str] = {}
        top_d2_examples: list[tuple[int, str, dict[str, Any]]] = []
        total_groups = 0
        total_candidate_records = 0
        temp_csv = output_dir / "dedupe_candidate_tiers.tmp.csv"
        with temp_csv.open("w", encoding="utf-8", newline="") as handle:
            writer = csv.DictWriter(handle, fieldnames=TIER_FIELDS, extrasaction="ignore")
            writer.writeheader()
            for bucket in range(BUCKET_COUNT):
                guard.check("d2_analysis")
                frame = pl.read_parquet(work_dir / f"bucket-{bucket:02d}.parquet")
                if frame.height == 0:
                    continue
                ext_pairs = _key_file_pair_count_expr("external_id_hash").alias("external_id_file_pairs")
                url_pairs = _key_file_pair_count_expr("url_hash").alias("url_file_pairs")
                groups = frame.group_by("content_hash").agg(
                    pl.len().alias("candidate_records"),
                    pl.col("source_file_id").n_unique().alias("source_file_count"),
                    pl.col("source_file_id").unique().sort().alias("source_file_ids"),
                    pl.col("source_role").unique().sort().alias("source_roles"),
                    pl.col("source_city_code").n_unique().alias("city_count"),
                    pl.col("platform_id").n_unique().alias("platform_count"),
                    pl.struct("source_city_code", "quarter").n_unique().alias("city_quarter_count"),
                    _unknown_value_count_expr("source_city_code").alias("city_unknown_records"),
                    _unknown_value_count_expr("platform_id").alias("platform_unknown_records"),
                    _unknown_value_count_expr("quarter").alias("quarter_unknown_records"),
                    pl.col("message_date").n_unique().alias("message_date_count"),
                    pl.col("reply_date").n_unique().alias("reply_date_count"),
                    pl.col("reply_hash").drop_nulls().n_unique().alias("reply_hash_count"),
                    pl.col("title_hash").drop_nulls().n_unique().alias("title_hash_count"),
                    pl.col("body_hash").drop_nulls().n_unique().alias("body_hash_count"),
                    pl.col("title_body_hash").drop_nulls().n_unique().alias("title_body_hash_count"),
                    pl.col("identity_key_type").n_unique().alias("identity_key_type_count"),
                    pl.col("external_id_hash").drop_nulls().n_unique().alias("external_id_distinct"),
                    ext_pairs,
                    pl.col("url_hash").drop_nulls().n_unique().alias("url_distinct"),
                    url_pairs,
                    pl.col("message_date").min().alias("message_date_min"),
                    pl.col("message_date").max().alias("message_date_max"),
                ).filter((pl.col("candidate_records") > 1) & (pl.col("source_file_count") > 1))
                enriched_rows = []
                for group_row in groups.iter_rows(named=True):
                    enriched = {**group_row, **_tier_for_group(group_row, mapping_pairs, exact_pairs)}
                    enriched_rows.append(enriched)
                    tier_counts[enriched["tier"]] += 1
                    tier_records[enriched["tier"]] += int(enriched["candidate_records"])
                    lineage_counts[enriched["lineage_class"]] += 1
                    insufficient_exact_coverage_count += int(enriched["insufficient_exact_coverage"] == "true")
                    unknown_scope_count += int(enriched["unknown_scope"] == "true")
                    insufficient_evidence_count += int(enriched["insufficient_evidence"] == "true")
                    total_groups += 1
                    total_candidate_records += int(enriched["candidate_records"])
                    if enriched["group_id"] in existing_d2:
                        review_tier_map[enriched["group_id"]] = enriched["tier"]
                    if enriched["tier"] in {"C", "U"}:
                        example = {key: enriched.get(key) for key in (
                            "group_id", "content_hash", "tier", "lineage_class", "risk_score", "candidate_records",
                            "source_file_count", "city_count", "platform_count", "city_quarter_count", "tier_reason",
                        )}
                        example["source_file_ids"] = "|".join(enriched["source_file_ids"])
                        item = (int(enriched["risk_score"]), enriched["group_id"], example)
                        if len(top_d2_examples) < 500:
                            heapq.heappush(top_d2_examples, item)
                        elif item[:2] > top_d2_examples[0][:2]:
                            heapq.heapreplace(top_d2_examples, item)
                if enriched_rows:
                    # CSV uses only scalar/safe fields; lists are joined hashes.
                    for enriched in enriched_rows:
                        csv_row = dict(enriched)
                        csv_row["source_file_ids"] = "|".join(enriched["source_file_ids"])
                        csv_row["source_roles"] = "|".join(enriched["source_roles"])
                        csv_row["message_date_min"] = _date_text(enriched["message_date_min"])
                        csv_row["message_date_max"] = _date_text(enriched["message_date_max"])
                        writer.writerow(csv_row)
                    meta = pl.DataFrame([
                        {key: enriched[key] for key in ("content_hash", "group_id", "tier", "city_count", "platform_count", "city_quarter_count", "source_file_count")}
                        for enriched in enriched_rows
                    ])
                    recs = frame.join(meta, on="content_hash", how="inner")
                    for scope in scope_counters:
                        _update_scope_counters(recs, scope, scope_counters[scope])
                    city = recs.group_by(["source_city_code", "quarter", "tier"]).agg(
                        pl.len().alias("records"),
                        pl.col("content_hash").n_unique().alias("groups"),
                        pl.col("source_file_id").unique().alias("file_ids"),
                        pl.col("platform_id").unique().alias("platform_ids"),
                    )
                    for item in city.iter_rows(named=True):
                        key = f"{item['source_city_code'] or 'unknown'}|{item['quarter'] or 'unknown_quarter'}"
                        target = city_tier.setdefault(key, {}).setdefault(item["tier"], [0, 0])
                        target[0] += int(item["records"])
                        target[1] += int(item["groups"])
                        city_files[key].update(str(value) for value in item["file_ids"])
                        city_platforms[key].update(str(value) for value in item["platform_ids"])
                    del meta, recs, city
                log.event("d2_bucket_completed", bucket=bucket, groups_in_bucket=len(enriched_rows), groups_total=total_groups, elapsed_sec=round(time.perf_counter() - started, 1))
                del frame, groups, enriched_rows
        os.replace(temp_csv, output_dir / "dedupe_candidate_tiers.csv")
    finally:
        writers.close()
        _safe_remove_tree(work_dir, output_dir / "work")
    expected = _read_json(evidence_dir / "dedupe_analysis_summary.json", {})
    if expected and (total_groups != int(expected.get("d2_candidate_groups", -1)) or total_candidate_records != int(expected.get("d2_candidate_records", -1))):
        raise RuntimeError("d2_recomputation_mismatch")
    city_tier_serial = {
        key: {tier: [values[0], values[1]] for tier, values in tiers.items()}
        for key, tiers in city_tier.items()
    }
    top_examples = [item[2] for item in sorted(top_d2_examples, key=lambda item: (-item[0], item[1]))]
    state = {
        "current_rows": current_rows,
        "d2_candidate_groups": total_groups,
        "d2_candidate_records": total_candidate_records,
        "tier_group_counts": dict(sorted(tier_counts.items())),
        "tier_record_counts": dict(sorted(tier_records.items())),
        "lineage_class_group_counts": dict(sorted(lineage_counts.items())),
        "insufficient_exact_coverage_groups": insufficient_exact_coverage_count,
        "unknown_scope_groups": unknown_scope_count,
        "insufficient_evidence_groups": insufficient_evidence_count,
        "scope_counters": scope_counters,
        "city_tier": city_tier_serial,
        "city_impacted_files": {key: len(values) for key, values in city_files.items()},
        "city_impacted_platforms": {key: len(values) for key, values in city_platforms.items()},
        "existing_review_count": len(existing_review),
        "existing_d2_review_count": len(existing_d2),
        "existing_d2_review_tiers": dict(sorted(Counter(review_tier_map.values()).items())),
        "existing_d2_review_unmatched": sorted(set(existing_d2) - set(review_tier_map)),
        "top_d2_examples": top_examples,
        "auto_merge": False,
        "scenario_status": "candidate_only_not_applied",
    }
    _json_dump_atomic(output_dir / "d2_analysis_state.json", state)
    checkpoint.mark_stage("d2_analysis")
    log.event("d2_analysis_completed", groups=total_groups, records=total_candidate_records, tier_groups=dict(tier_counts))
    return state


def _url_scope_analysis(output_dir: Path, evidence_dir: Path, checkpoint: Checkpoint, log: SafeLog, guard: ResourceGuard) -> dict[str, Any]:
    guard.check("url_scope")
    columns = [
        "identity_key_hash", "identity_key_type", "source_file_id", "source_city_code", "platform_id",
        "content_hash", "title_body_hash", "reply_hash", "message_date", "url_raw_hash", "url_hash",
        "url_host", "url_path_shape_hash", "url_path_segment_count", "url_query_names_hash", "url_query_names",
        "url_id_param_names", "url_id_value_hash", "url_terminal_id_hash", "url_normalization_changed",
    ]
    lazy_rows = (
        pl.scan_parquet(str(output_dir / "keys" / "*.parquet"))
        .filter(pl.col("identity_key_type") == "original_link")
        .select(columns)
    )
    summary_lazy = lazy_rows.group_by("identity_key_hash").agg(
        pl.len().alias("candidate_records"),
        pl.col("source_file_id").n_unique().alias("source_file_count"),
        pl.col("source_city_code").n_unique().alias("city_count"),
        pl.col("platform_id").n_unique().alias("platform_count"),
        pl.col("url_host").drop_nulls().n_unique().alias("domain_count"),
        pl.col("url_path_shape_hash").drop_nulls().n_unique().alias("path_shape_count"),
        pl.col("url_query_names_hash").drop_nulls().n_unique().alias("query_signature_count"),
        pl.col("url_raw_hash").drop_nulls().n_unique().alias("raw_url_variant_count"),
        pl.col("url_id_value_hash").drop_nulls().n_unique().alias("id_value_count"),
        pl.col("url_terminal_id_hash").drop_nulls().n_unique().alias("terminal_id_count"),
        pl.col("content_hash").n_unique().alias("content_versions"),
        pl.col("title_body_hash").drop_nulls().n_unique().alias("title_body_versions"),
        pl.col("reply_hash").drop_nulls().n_unique().alias("reply_versions"),
        pl.col("message_date").n_unique().alias("message_date_versions"),
        pl.col("message_date").min().alias("message_date_min"),
        pl.col("message_date").max().alias("message_date_max"),
    )
    # Only aggregated identity groups are materialized, never the filtered
    # observation-level frame.  The details join is also lazy and streaming.
    summary = summary_lazy.collect(engine="streaming")
    identity_groups = summary.height
    observations = int(sum(summary.get_column("candidate_records").to_list()))
    violations_lazy = summary_lazy.filter((pl.col("city_count") > 1) | (pl.col("platform_count") > 1))
    violations = violations_lazy.collect(engine="streaming")
    violation_observations = int(sum(violations.get_column("candidate_records").to_list()))
    details = (
        lazy_rows.join(violations.lazy().select("identity_key_hash"), on="identity_key_hash", how="semi")
        .group_by("identity_key_hash")
        .agg(
            pl.col("url_host").drop_nulls().unique().sort().alias("domains"),
            pl.col("url_path_shape_hash").drop_nulls().unique().sort().alias("path_shape_hashes"),
            pl.col("url_query_names").drop_nulls().unique().sort().alias("query_parameter_names"),
            pl.col("url_id_param_names").drop_nulls().unique().sort().alias("id_parameter_names"),
        )
        .collect(engine="streaming")
    )
    violations = violations.join(details, on="identity_key_hash", how="left")
    rows: list[dict[str, Any]] = []
    for item in violations.iter_rows(named=True):
        cross_city = int(item["city_count"]) > 1
        cross_platform = int(item["platform_count"]) > 1
        explicit_id = bool(item["id_parameter_names"])
        id_scope_risk = "explicit_id_reused_across_scope" if explicit_id else "url_reused_across_scope_without_explicit_id_parameter"
        risk_flags = []
        if cross_city:
            risk_flags.append("cross_city")
        if cross_platform:
            risk_flags.append("cross_platform")
        if int(item["domain_count"]) > 1:
            risk_flags.append("domain_alias")
        if int(item["path_shape_count"]) > 1:
            risk_flags.append("path_variant")
        if int(item["query_signature_count"]) > 1:
            risk_flags.append("query_variant")
        if int(item["raw_url_variant_count"]) > 1:
            risk_flags.append("raw_url_normalization_variants")
        if int(item["content_versions"]) > 1:
            risk_flags.append("content_versions")
        if int(item["reply_versions"]) > 1 or int(item["message_date_versions"]) > 1:
            risk_flags.append("metadata_versions")
        score = 40 * cross_city + 35 * cross_platform + 20 * (int(item["content_versions"]) > 1) + 15 * (int(item["raw_url_variant_count"]) > 1)
        rows.append({
            "review_id": "url_" + str(item["identity_key_hash"])[:24],
            "record_type": "url_scope",
            "priority": "P0" if score >= 75 else "P1",
            "risk_score": score,
            "group_id": "",
            "identity_key_hash": item["identity_key_hash"],
            "tier": "",
            "relationship": "url_scope_reuse",
            "candidate_stage": "D1_ORIGINAL_LINK_SCOPE",
            "candidate_records": item["candidate_records"],
            "source_file_count": item["source_file_count"],
            "city_count": item["city_count"],
            "platform_count": item["platform_count"],
            "city_quarter_count": "",
            "date_span_days": (item["message_date_max"] - item["message_date_min"]).days if item["message_date_max"] and item["message_date_min"] else 0,
            "content_versions": item["content_versions"],
            "reply_versions": item["reply_versions"],
            "domain_count": item["domain_count"],
            "domains": "|".join(item["domains"] or []),
            "path_shape_count": item["path_shape_count"],
            "path_shape_hashes": "|".join(item["path_shape_hashes"] or []),
            "query_signature_count": item["query_signature_count"],
            "query_parameter_names": "|".join(item["query_parameter_names"] or []),
            "id_parameter_names": "|".join(item["id_parameter_names"] or []),
            "id_scope_risk": id_scope_risk,
            "raw_url_variant_count": item["raw_url_variant_count"],
            "evidence": "shared_normalized_original_link_across_platform_or_city",
            "recommended_action": "review_platform_city_and_id_scope_before_any_merge",
            "review_status": "pending_human_review",
            "auto_merge": "false",
        })
    rows.sort(key=lambda row: (-int(row["risk_score"]), row["identity_key_hash"]))
    _write_csv(output_dir / "url_scope_risk.csv", rows, REVIEW_FIELDS, guard=guard)
    domain_counts: Counter[str] = Counter()
    query_counts: Counter[str] = Counter()
    id_counts: Counter[str] = Counter()
    for row in rows:
        domain_counts.update(filter(None, row["domains"].split("|")))
        query_counts.update(filter(None, row["query_parameter_names"].split("|")))
        id_counts.update(filter(None, row["id_parameter_names"].split("|")))
    existing = _read_json(evidence_dir / "dedupe_scope_checks.json", {}).get("original_link", {})
    result = {
        "identity_groups": identity_groups,
        "observations": observations,
        "scope_violation_groups": len(rows),
        "scope_violation_observations": violation_observations,
        "cross_city_groups": sum(int(row["city_count"]) > 1 for row in rows),
        "cross_platform_groups": sum(int(row["platform_count"]) > 1 for row in rows),
        "cross_city_and_platform_groups": sum(int(row["city_count"]) > 1 and int(row["platform_count"]) > 1 for row in rows),
        "raw_url_variant_groups": sum(int(row["raw_url_variant_count"]) > 1 for row in rows),
        "domain_alias_groups": sum(int(row["domain_count"]) > 1 for row in rows),
        "path_variant_groups": sum(int(row["path_shape_count"]) > 1 for row in rows),
        "query_variant_groups": sum(int(row["query_signature_count"]) > 1 for row in rows),
        "explicit_id_parameter_groups": sum(bool(row["id_parameter_names"]) for row in rows),
        "content_version_groups": sum(int(row["content_versions"]) > 1 for row in rows),
        "metadata_version_groups": sum(int(row["reply_versions"]) > 1 or int(row["date_span_days"]) > 0 for row in rows),
        "top_domains": domain_counts.most_common(20),
        "top_query_parameter_names": query_counts.most_common(20),
        "top_id_parameter_names": id_counts.most_common(20),
        "existing_phase2_scope_checks": existing,
        "reproduced_existing_4885": len(rows) == 4885 and int(existing.get("scope_violation_groups", -1)) == 4885 and violation_observations == int(existing.get("scope_violation_observations", -1)) == 24198,
        "privacy": "raw URLs and ID values are hashed; only public hostnames, query-parameter names, and path-shape hashes are emitted",
    }
    _json_dump_atomic(output_dir / "url_scope_summary.json", result)
    checkpoint.mark_stage("url_scope")
    log.event("url_scope_completed", identity_groups=identity_groups, observations=observations, violation_groups=len(rows), violation_observations=violation_observations)
    return result


def _scenario_definitions() -> list[dict[str, str]]:
    return [
        {
            "scenario_id": "baseline_D1",
            "scenario_definition": "Phase1 D1 current; no D2 tier promoted",
            "promoted_tiers": "",
        },
        {
            "scenario_id": "A_current",
            "scenario_definition": "Promote A to candidate-current; B/C/U remain review candidates",
            "promoted_tiers": "A",
        },
        {
            "scenario_id": "B_plus_D2_minus_A",
            "scenario_definition": "Cumulative: promote A+B; remaining D2 candidate set is C+U (D2 minus A/B)",
            "promoted_tiers": "A|B",
        },
        {
            "scenario_id": "C_plus_D2_minus_B",
            "scenario_definition": "Cumulative sensitivity only: promote A+B+C; U remains; C is not approved for automatic merge",
            "promoted_tiers": "A|B|C",
        },
    ]


def _tier_values(counter: dict[str, list[int]], tiers: tuple[str, ...]) -> list[int]:
    totals = [0, 0, 0, 0, 0]
    for tier in tiers:
        values = counter.get(tier, [0, 0, 0, 0, 0])
        for index in range(5):
            totals[index] += int(values[index])
    return totals


def _build_scenario_outputs(output_dir: Path, state: dict[str, Any]) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    dimensions = _read_json(output_dir / "file_matrix_summary.json", {}).get("dimensions", {})
    d1_maps = {
        "national": {"ALL": int(dimensions.get("d1_national", 0))},
        "city_quarter": dimensions.get("d1_city_quarter", {}),
        "platform": dimensions.get("d1_platform", {}),
        "source_file": dimensions.get("d1_file", {}),
    }
    scenarios = _scenario_definitions()
    scenario_rows: list[dict[str, Any]] = []
    for scenario in scenarios:
        tiers = tuple(filter(None, scenario["promoted_tiers"].split("|")))
        for scope in ("national", "city_quarter", "platform", "source_file"):
            counters = state["scope_counters"][scope]
            keys = set(d1_maps[scope]) | set(counters)
            for dimension in sorted(keys):
                values = _tier_values(counters.get(dimension, {}), tiers)
                d1 = int(d1_maps[scope].get(dimension, 0))
                removed = values[2]
                scenario_rows.append({
                    "scenario_id": scenario["scenario_id"],
                    "scenario_definition": scenario["scenario_definition"],
                    "promoted_tiers": scenario["promoted_tiers"],
                    "scope": scope,
                    "dimension_key": dimension,
                    "d1_records": d1,
                    "candidate_records_promoted": values[0],
                    "candidate_groups_promoted": values[1],
                    "scenario_removed_records": removed,
                    "records_after_scenario": d1 - removed,
                    "reduction_pct": round(100 * removed / d1, 6) if d1 else 0,
                    "cross_scope_groups": values[4],
                    "cross_scope_records": values[3],
                    "auto_merge": "false",
                    "scenario_status": "scenario_only_not_applied",
                })
    city_rows: list[dict[str, Any]] = []
    d0 = dimensions.get("d0_city_quarter", {})
    d1 = dimensions.get("d1_city_quarter", {})
    city_tier = state["city_tier"]
    all_city_keys = set(d0) | set(d1) | set(city_tier)
    for key in sorted(all_city_keys):
        city, quarter = key.split("|", 1)
        tiers = city_tier.get(key, {})
        a = tiers.get("A", [0, 0, 0, 0])
        b = tiers.get("B", [0, 0, 0, 0])
        c = tiers.get("C", [0, 0, 0, 0])
        u = tiers.get("U", [0, 0, 0, 0])
        d1_count = int(d1.get(key, 0))
        a_removed = a[0] - a[1]
        ab_removed = a_removed + b[0] - b[1]
        abc_removed = ab_removed + c[0] - c[1]
        city_rows.append({
            "city_code": city,
            "city_name": "",
            "quarter": quarter,
            "d0_observations": int(d0.get(key, 0)),
            "d1_current_records": d1_count,
            "d2_candidate_records": a[0] + b[0] + c[0] + u[0],
            "d2_candidate_groups": a[1] + b[1] + c[1] + u[1],
            "tier_a_records": a[0], "tier_a_groups": a[1],
            "tier_b_records": b[0], "tier_b_groups": b[1],
            "tier_c_records": c[0], "tier_c_groups": c[1],
            "tier_u_records": u[0], "tier_u_groups": u[1],
            "cross_city_quarter_records": "",
            "cross_city_quarter_groups": "",
            "a_current_removed": a_removed,
            "a_current_records_after": d1_count - a_removed,
            "b_plus_d2_minus_a_removed": ab_removed,
            "b_plus_d2_minus_a_records_after": d1_count - ab_removed,
            "c_plus_d2_minus_b_removed": abc_removed,
            "c_plus_d2_minus_b_records_after": d1_count - abc_removed,
            "impacted_source_files": int(state.get("city_impacted_files", {}).get(key, 0)),
            "impacted_platforms": int(state.get("city_impacted_platforms", {}).get(key, 0)),
            "auto_merge": "false",
            "scenario_status": "scenario_only_not_applied",
        })
    # Fill cross-city-quarter metrics from the city-quarter scope counters.
    for row in city_rows:
        key = f"{row['city_code']}|{row['quarter']}"
        values = _tier_values(state["scope_counters"]["city_quarter"].get(key, {}), ("A", "B", "C", "U"))
        row["cross_city_quarter_records"] = values[3]
        row["cross_city_quarter_groups"] = values[4]
    return scenario_rows, city_rows


def _build_review_priority(output_dir: Path, state: dict[str, Any], evidence_dir: Path, registry_dir: Path) -> list[dict[str, Any]]:
    rows: list[dict[str, Any]] = []
    with (output_dir / "url_scope_risk.csv").open("r", encoding="utf-8-sig", newline="") as handle:
        rows.extend(csv.DictReader(handle))
    for example in state.get("top_d2_examples", []):
        rows.append({
            "review_id": "d2risk_" + example["group_id"][3:15],
            "record_type": "d2_tier_risk",
            "priority": "P0" if example["tier"] == "C" else "P1",
            "risk_score": example["risk_score"],
            "group_id": example["group_id"],
            "tier": example["tier"],
            "relationship": example["lineage_class"],
            "candidate_stage": "D2_EXACT_CONTENT_CROSS_FILE_CANDIDATE",
            "candidate_records": example["candidate_records"],
            "source_file_count": example["source_file_count"],
            "city_count": example["city_count"],
            "platform_count": example["platform_count"],
            "city_quarter_count": example["city_quarter_count"],
            "left_source_file_id": (example.get("source_file_ids") or "").split("|")[0],
            "evidence": example["tier_reason"],
            "recommended_action": "do_not_merge_scope_and_metadata_review" if example["tier"] == "C" else "manual_review_insufficient_evidence",
            "review_status": "pending_human_review",
            "auto_merge": "false",
        })
    file_cases: list[tuple[int, str, dict[str, Any]]] = []
    with (output_dir / "file_overlap_matrix.csv").open("r", encoding="utf-8-sig", newline="") as handle:
        for row in csv.DictReader(handle):
            if row["relationship"] not in {"historical_update", "unknown"} and row["city_scope_conflict"] != "true" and row["platform_scope_conflict"] != "true":
                continue
            item = (int(row["risk_score"]), row["left_source_file_id"] + "|" + row["right_source_file_id"], row)
            if len(file_cases) < 200:
                heapq.heappush(file_cases, item)
            elif item[:2] > file_cases[0][:2]:
                heapq.heapreplace(file_cases, item)
    file_cases.sort(key=lambda item: (-item[0], item[1]))
    for index, (_, _, row) in enumerate(file_cases, start=1):
        rows.append({
            "review_id": f"file_{index:04d}",
            "record_type": "file_lineage_risk",
            "priority": "P0" if int(row["risk_score"]) >= 70 else "P1",
            "risk_score": row["risk_score"],
            "relationship": row["relationship"],
            "candidate_records": row["content_intersection"],
            "source_file_count": 2,
            "left_source_file_id": row["left_source_file_id"],
            "right_source_file_id": row["right_source_file_id"],
            "content_versions": row["identity_version_groups"],
            "reply_versions": row["identity_reply_version_groups"],
            "evidence": row["risk_flags"] or row["relationship_subtype"],
            "recommended_action": "review_version_direction_and_scope_before_any_merge",
            "review_status": "pending_human_review",
            "auto_merge": "false",
        })
    existing = _load_existing_review(evidence_dir)
    tier_by_group = {example["group_id"]: example["tier"] for example in state.get("top_d2_examples", [])}
    # The complete mapping for the 240 reused pairs is stored separately by D2 analysis.
    reused_map = _read_json(output_dir / "existing_review_tier_map.json", {})
    for row in existing:
        tier = reused_map.get(row["group_id"], "")
        rows.append({
            "review_id": row["review_pair_id"],
            "record_type": "reused_existing_review",
            "priority": "P0" if tier == "C" else "P1" if tier in {"C", "U"} else "P2",
            "risk_score": 70 if tier == "C" else 40 if tier == "U" else 10,
            "group_id": row["group_id"],
            "tier": tier,
            "relationship": row["role_pattern"],
            "candidate_stage": row["candidate_stage"],
            "candidate_records": "",
            "source_file_count": 2,
            "left_source_file_id": row["left_source_file_id"],
            "right_source_file_id": row["right_source_file_id"],
            "evidence": "reused_existing_240_no_new_text_sampling",
            "recommended_action": row["proposed_action"],
            "existing_review_pair_id": row["review_pair_id"],
            "review_status": row["review_status"],
            "auto_merge": "false",
        })
    priority_order = {"P0": 0, "P1": 1, "P2": 2}
    rows.sort(key=lambda row: (priority_order.get(row["priority"], 9), -int(row["risk_score"]), row["record_type"], row["review_id"]))
    return rows


def _md_table(headers: list[str], rows: list[list[Any]]) -> str:
    lines = ["| " + " | ".join(headers) + " |", "|" + "|".join(["---"] * len(headers)) + "|"]
    lines.extend("| " + " | ".join(str(value) for value in row) + " |" for row in rows)
    return "\n".join(lines)


def _validate_outputs(output_dir: Path, state: dict[str, Any], url_summary: dict[str, Any]) -> dict[str, Any]:
    required = FINAL_OUTPUT_NAMES[:-1]
    missing = [name for name in required if not (output_dir / name).is_file()]
    if missing:
        raise RuntimeError("required_outputs_missing")
    tier_counts: Counter[str] = Counter()
    tier_records: Counter[str] = Counter()
    tier_rows = 0
    with (output_dir / "dedupe_candidate_tiers.csv").open("r", encoding="utf-8-sig", newline="") as handle:
        for row in csv.DictReader(handle):
            tier_rows += 1
            tier_counts[row["tier"]] += 1
            tier_records[row["tier"]] += int(row["candidate_records"])
            if row["auto_merge"] != "false":
                raise RuntimeError("tier_auto_merge_flag_invalid")
    if tier_rows != state["d2_candidate_groups"] or dict(tier_counts) != state["tier_group_counts"] or dict(tier_records) != state["tier_record_counts"]:
        raise RuntimeError("tier_csv_count_mismatch")
    url_rows = 0
    reused_rows = 0
    with (output_dir / "dedupe_review_priority.csv").open("r", encoding="utf-8-sig", newline="") as handle:
        for row in csv.DictReader(handle):
            if row["record_type"] == "url_scope":
                url_rows += 1
            if row["record_type"] == "reused_existing_review":
                reused_rows += 1
            if row["auto_merge"] != "false":
                raise RuntimeError("review_auto_merge_flag_invalid")
    if url_rows != url_summary["scope_violation_groups"]:
        raise RuntimeError("url_review_count_mismatch")
    if reused_rows != state["existing_review_count"]:
        raise RuntimeError("existing_review_reuse_count_mismatch")
    scenario_rows = 0
    with (output_dir / "dedupe_scenario_summary.csv").open("r", encoding="utf-8-sig", newline="") as handle:
        for row in csv.DictReader(handle):
            scenario_rows += 1
            if int(row["records_after_scenario"]) != int(row["d1_records"]) - int(row["scenario_removed_records"]):
                raise RuntimeError("scenario_arithmetic_mismatch")
            if int(row["records_after_scenario"]) < 0:
                raise RuntimeError("scenario_negative_records")
    city_rows = 0
    with (output_dir / "city_quarter_dedupe_impact.csv").open("r", encoding="utf-8-sig", newline="") as handle:
        for row in csv.DictReader(handle):
            city_rows += 1
            d1 = int(row["d1_current_records"])
            if int(row["a_current_records_after"]) != d1 - int(row["a_current_removed"]):
                raise RuntimeError("city_scenario_arithmetic_mismatch")
    privacy_patterns = [
        re.compile(r"https?://", re.IGNORECASE),
        re.compile(r"[A-Z0-9._%+-]+@[A-Z0-9.-]+\.[A-Z]{2,}", re.IGNORECASE),
        re.compile(r"(?<![0-9A-Fa-f])1[3-9]\d{9}(?![0-9A-Fa-f])"),
        re.compile(r"(?<![0-9A-Fa-f])\d{17}[\dXx](?![0-9A-Fa-f])"),
    ]
    for name in ("FILE_LINEAGE_REPORT.md", "run.log"):
        text = (output_dir / name).read_text(encoding="utf-8")
        if any(pattern.search(text) for pattern in privacy_patterns):
            raise RuntimeError("privacy_pattern_detected")
    graph = _read_json(output_dir / "source_lineage_graph.json", {})
    if graph.get("metadata", {}).get("auto_merge") is not False:
        raise RuntimeError("graph_auto_merge_flag_invalid")
    resources = ResourceGuard(output_dir).snapshot()
    if resources["free_bytes"] < RESERVE_BYTES or resources["experiment_output_bytes"] > EXPERIMENT_BUDGET_BYTES:
        raise RuntimeError("resource_budget_validation_failed")
    return {
        "status": "passed",
        "required_files": len(required),
        "tier_rows": tier_rows,
        "tier_group_counts": dict(sorted(tier_counts.items())),
        "tier_record_counts": dict(sorted(tier_records.items())),
        "url_scope_rows": url_rows,
        "reused_existing_review_rows": reused_rows,
        "scenario_rows": scenario_rows,
        "city_quarter_rows": city_rows,
        "privacy_scan": "passed_no_raw_url_email_phone_or_id_pattern_in_report_or_log",
        "resources": resources,
    }


def _artifact_hashes(output_dir: Path, names: Iterable[str]) -> dict[str, str]:
    return {name: _file_sha256(output_dir / name) for name in names}


def _stage_artifacts_valid(output_dir: Path, checkpoint: Checkpoint, stage: str) -> bool:
    names = STAGE_ARTIFACTS[stage]
    expected = checkpoint.state.get("stage_artifact_hashes", {}).get(stage, {})
    if set(expected) != set(names):
        return False
    for name in names:
        path = output_dir / name
        if not path.is_file():
            return False
        try:
            if _file_sha256(path) != expected[name]:
                return False
        except OSError:
            return False
    return True


def _record_stage_artifacts(output_dir: Path, checkpoint: Checkpoint, stage: str) -> None:
    hashes = checkpoint.state.setdefault("stage_artifact_hashes", {})
    hashes[stage] = _artifact_hashes(output_dir, STAGE_ARTIFACTS[stage])
    checkpoint.save()


def _write_final_outputs(output_dir: Path, evidence_dir: Path, registry_dir: Path, checkpoint: Checkpoint, log: SafeLog, guard: ResourceGuard) -> dict[str, Any]:
    guard.check("final_outputs")
    # All analytic stages are complete.  Retain the bound keys for audit and
    # resume; only transient bucket work directories are removed.
    _safe_remove_tree(output_dir / "work", output_dir)
    log.event("bucket_work_cleaned", keys_retained=True, work_removed=True)
    state = _read_json(output_dir / "d2_analysis_state.json")
    matrix_summary = _read_json(output_dir / "file_matrix_summary.json")
    reconciliation = _read_json(output_dir / "dataset_reconciliation.json")
    url_summary = _read_json(output_dir / "url_scope_summary.json")
    resources = guard.snapshot()
    scenario_rows, city_rows = _build_scenario_outputs(output_dir, state)
    # City names are safe registry metadata, not message text.
    registry = _load_registry(registry_dir)
    city_names = {row.get("city_code"): row.get("city_name") for row in registry if row.get("city_code")}
    for row in city_rows:
        row["city_name"] = city_names.get(row["city_code"], "unknown")
    _write_csv(output_dir / "dedupe_scenario_summary.csv", scenario_rows, SCENARIO_FIELDS, guard=guard)
    _write_csv(output_dir / "city_quarter_dedupe_impact.csv", city_rows, CITY_QUARTER_FIELDS, guard=guard)
    review_rows = _build_review_priority(output_dir, state, evidence_dir, registry_dir)
    _write_csv(output_dir / "dedupe_review_priority.csv", review_rows, REVIEW_FIELDS, guard=guard)
    file_stats = pl.read_parquet(output_dir / "file_stats.parquet")
    with (output_dir / "file_overlap_matrix.csv").open("r", encoding="utf-8-sig", newline="") as handle:
        matrix = list(csv.DictReader(handle))
    graph_files = []
    for row in file_stats.to_dicts():
        counts = row.pop("relationship_counts", {}) or {}
        graph_files.append({**row, "relationship_counts": counts})
    graph = {
        "metadata": {
            "snapshot_id": checkpoint.state["snapshot_binding"]["snapshot_id"],
            "generated_at": _now(),
            "phase": "2.5_gate1",
            "auto_merge": False,
            "privacy": "No raw message text, raw URL, raw external ID, or raw exception text is emitted. Controlled raw-line evidence directory was not created because it was not needed.",
            "comparison_policy": "Hash/inverted file-pair buckets only; max 32 files per shared-key group with deterministic star for larger groups; no nationwide row all-pairs comparison.",
            "resources": resources,
        },
        "dataset_reconciliation": reconciliation,
        "files": graph_files,
        "edges": matrix,
        "file_matrix_summary": matrix_summary,
        "d2": {
            "candidate_groups": state["d2_candidate_groups"],
            "candidate_records": state["d2_candidate_records"],
            "tier_group_counts": state["tier_group_counts"],
            "tier_record_counts": state["tier_record_counts"],
            "lineage_class_group_counts": state["lineage_class_group_counts"],
            "insufficient_exact_coverage_groups": state["insufficient_exact_coverage_groups"],
            "unknown_scope_groups": state["unknown_scope_groups"],
            "insufficient_evidence_groups": state["insufficient_evidence_groups"],
            "existing_review_count": state["existing_review_count"],
            "existing_d2_review_tiers": state["existing_d2_review_tiers"],
            "auto_merge": False,
        },
        "url_scope_risk": url_summary,
        "scenario_national": [row for row in scenario_rows if row["scope"] == "national"],
    }
    _json_dump_atomic(output_dir / "source_lineage_graph.json", graph)
    national = [row for row in scenario_rows if row["scope"] == "national"]
    top_city = sorted(city_rows, key=lambda row: (-int(row["c_plus_d2_minus_b_removed"]), row["city_code"], row["quarter"]))[:15]
    top_files = sorted(
        [row for row in scenario_rows if row["scope"] == "source_file" and row["scenario_id"] == "C_plus_D2_minus_B"],
        key=lambda row: -int(row["scenario_removed_records"]),
    )[:15]
    relationship_table = _md_table(
        ["文件对关系", "数量"],
        [[key, value] for key, value in sorted(matrix_summary["relationship_counts"].items())],
    )
    tier_table = _md_table(
        ["D2层级", "候选组", "候选记录", "解释"],
        [
            [tier, state["tier_group_counts"].get(tier, 0), state["tier_record_counts"].get(tier, 0), {
                "A": "作用域已知且同城市/平台/季度、元数据一致；共享编号/URL覆盖全组，或exact证据图覆盖全部文件且连通，或显式原始-汇总谱系连通覆盖",
                "B": "作用域已知且同城市/平台/季度、元数据一致，具原始-汇总或连通谱系证据，但缺少A级全组强证据",
                "C": "作用域未知、跨城市/平台/季度、元数据冲突或大组；仅情景敏感性，不自动合并",
                "U": "证据不足或同角色内容碰撞；人工复核",
            }[tier]]
            for tier in ("A", "B", "C", "U")
        ],
    )
    scenario_table = _md_table(
        ["情景", "晋级层级", "D1", "候选记录", "候选组", "情景减少", "情景后", "跨作用域组"],
        [[row["scenario_id"], row["promoted_tiers"] or "none", row["d1_records"], row["candidate_records_promoted"], row["candidate_groups_promoted"], row["scenario_removed_records"], row["records_after_scenario"], row["cross_scope_groups"]] for row in national],
    )
    url_table = _md_table(
        ["URL专项指标", "数量"],
        [
            ["稳定URL身份组", url_summary["identity_groups"]],
            ["稳定URL观测", url_summary["observations"]],
            ["跨平台/城市组（复现Phase2 4,885）", url_summary["scope_violation_groups"]],
            ["跨平台/城市观测", url_summary["scope_violation_observations"]],
            ["跨城市组", url_summary["cross_city_groups"]],
            ["跨平台组", url_summary["cross_platform_groups"]],
            ["原始URL规范化变体组", url_summary["raw_url_variant_groups"]],
            ["显式ID参数组", url_summary["explicit_id_parameter_groups"]],
            ["同URL多内容版本组", url_summary["content_version_groups"]],
        ],
    )
    city_table = _md_table(
        ["城市码", "季度", "D0", "D1", "D2候选记录", "A情景减少", "A+B情景减少", "A+B+C情景减少"],
        [[row["city_code"], row["quarter"], row["d0_observations"], row["d1_current_records"], row["d2_candidate_records"], row["a_current_removed"], row["b_plus_d2_minus_a_removed"], row["c_plus_d2_minus_b_removed"]] for row in top_city],
    )
    file_table = _md_table(
        ["来源文件ID", "D1", "A+B+C情景减少", "情景后"],
        [[row["dimension_key"], row["d1_records"], row["scenario_removed_records"], row["records_after_scenario"]] for row in top_files],
    )
    false_merge_rows = []
    with (output_dir / "url_scope_risk.csv").open("r", encoding="utf-8-sig", newline="") as handle:
        url_examples = list(csv.DictReader(handle))[:10]
    for row in url_examples:
        false_merge_rows.append([
            row["identity_key_hash"], "URL-scope", row["candidate_records"], row["city_count"], row["platform_count"],
            f"{row['id_scope_risk']};domains={row['domain_count']};query={row['query_parameter_names'] or 'none'}",
        ])
    for example in state.get("top_d2_examples", [])[:12]:
        false_merge_rows.append([
            example["group_id"], "D2-" + example["tier"], example["candidate_records"], example["city_count"], example["platform_count"], example["tier_reason"],
        ])
    false_merge_table = _md_table(["哈希组ID", "类型", "记录", "城市数", "平台数", "风险依据"], false_merge_rows)
    unresolved = []
    if reconciliation["current_classification"]["current_missing_in_classification"]:
        unresolved.append(f"classification_input 较 current_message_index 少 {reconciliation['current_classification']['current_missing_in_classification']} 条；需确认资格过滤口径。")
    if reconciliation["current_classification"]["content_hash_mismatches"]:
        unresolved.append(f"classification_input 存在 {reconciliation['current_classification']['content_hash_mismatches']} 条 content_hash 不一致。")
    if not url_summary["reproduced_existing_4885"]:
        unresolved.append("URL专项未同时复现Phase2的4,885组/24,198观测，需核对平台/城市字段映射。")
    unresolved.extend([
        "D2-A/B/C/U均为候选分级；A_current等情景未写入正式snapshot/CURRENT/state。",
        "文件对independent仅为同城市/平台、无共享分析键的有限对照，不构成语义独立性证明。",
        "历史更新方向仍须结合来源优先级与时间复核；source_rank优先级不等同于时间最新。",
        "未新增原文抽样；复用既有240组复核。若需受控行证据，只能后续在dedupe/controlled_local保存并限制访问。",
    ])
    report = f"""# Phase 2.5 Gate 1：文件谱系与D2精确去重收口

> 基线：`rads-v1.0-candidate-001`；分支：`phase26-quality-closure`；基线提交：`0547113`，恢复检查点：`1a94d58`。本报告仅使用候选快照、既有谱系与D2证据；未修改正式snapshot/CURRENT/state或`_phase2_data_evidence`。所有D2分级与情景均为**候选/情景，不自动归并**。

## 1. 执行摘要

- 四数据集对账：standard_observations **{reconciliation['counts']['standard_observations']:,}**、history_versions **{reconciliation['counts']['history_versions']:,}**、current_message_index **{reconciliation['counts']['current_message_index']:,}**、classification_input **{reconciliation['counts']['classification_input']:,}**。
- 文件谱系矩阵：**{matrix_summary['matrix_rows']:,}** 个文件对；其中哈希/谱系候选对 **{matrix_summary['candidate_pairs']:,}**、有限独立对照 **{matrix_summary['independent_controls']:,}**。未做全国记录两两比较。
- D2复算：**{state['d2_candidate_groups']:,} 组 / {state['d2_candidate_records']:,} 条**，与Phase2既有D2数量一致。
- D2分级：A **{state['tier_group_counts'].get('A', 0):,}** 组、B **{state['tier_group_counts'].get('B', 0):,}** 组、C **{state['tier_group_counts'].get('C', 0):,}** 组、U **{state['tier_group_counts'].get('U', 0):,}** 组。
- D2证据门槛：exact覆盖不足 **{state['insufficient_exact_coverage_groups']:,}** 组、未知城市/平台/季度作用域 **{state['unknown_scope_groups']:,}** 组、独立证据不足 **{state['insufficient_evidence_groups']:,}** 组。
- URL专项：复现跨平台/城市稳定URL组 **{url_summary['scope_violation_groups']:,}**、观测 **{url_summary['scope_violation_observations']:,}**；只输出域名、参数名与哈希，不输出原始URL/编号值。
- 复用既有 **{state['existing_review_count']}** 组复核，未重新抽取原文样本。

## 2. 四数据集一致性

{_md_table(['数据集', '行数'], [[key, value] for key, value in reconciliation['counts'].items()])}

- standard ↔ history：history缺失 {reconciliation['standard_history']['missing_in_history']}，history多余 {reconciliation['standard_history']['extra_in_history']}，字段不一致 {reconciliation['standard_history']['field_mismatches']}。
- standard当前 ↔ current_message_index：索引缺失 {reconciliation['standard_current_index']['current_missing_in_index']}，索引多余 {reconciliation['standard_current_index']['index_missing_in_standard_current']}，字段不一致 {reconciliation['standard_current_index']['field_mismatches']}。
- current_message_index ↔ classification_input：分类输入少 {reconciliation['current_classification']['current_missing_in_classification']}，分类输入多余 {reconciliation['current_classification']['classification_extra']}，content_hash不一致 {reconciliation['current_classification']['content_hash_mismatches']}。该差异只报告，不修复。

## 3. 文件级谱系方法与结果

每个文件计算：观测/当前记录数、编号/URL/身份/标题正文/正文/回复哈希的distinct数、日期范围、城市与平台集合。文件对只从共享哈希桶或显式谱系边产生，并计算：

- 编号、URL、身份、content_hash、title+body、body、reply_hash交集；
- content交集的双向包含率与Jaccard；
- 共享content组的日期/回复/标题正文一致性；
- 共享身份组的内容版本、日期版本、回复版本与最大日期跨度；
- 文件日期范围重叠天数、双向时间覆盖率、城市/平台作用域冲突。

共享键组超过{MAX_GROUP_FILES}个文件时采用确定星形保守展开并计数，避免组合爆炸；本运行超过上限的组数见`source_lineage_graph.json`。

{relationship_table}

关系判定优先级：历史更新（共享身份且内容版本变化）→ 完全重复导出/原始-汇总精确导出 → 原始-汇总 → 部分覆盖 → 独立对照 → 未知。完全重复导出要求content distinct集合、行数及每个content_hash的行数多重集均一致。内容相同不等于身份相同；独立对照也不等于语义独立证明。

## 4. D2-A/B/C/U候选分级

{tier_table}

- A：同城市、平台、季度且日期/回复/标题正文一致；需共享编号或规范化URL、精确导出文件对，或显式原始-汇总谱系。
- B：同作用域且元数据一致，有原始-汇总或谱系证据，但缺少A级共享强编号/URL。
- C：跨城市/平台/季度、元数据冲突或大组；只做敏感性情景，禁止自动合并。
- U：证据不足、同角色内容碰撞或混合身份类型。

谱系类别组数：`{state['lineage_class_group_counts']}`。

既有240组复核中D2组的新分级分布：`{state['existing_d2_review_tiers']}`；未匹配组数：{len(state['existing_d2_review_unmatched'])}。复核ID与优先级见`dedupe_review_priority.csv`，未复制或新采样原文。

## 5. 4,885 URL跨平台/城市专项

{url_table}

- 跨城市组 {url_summary['cross_city_groups']:,}；跨平台组 {url_summary['cross_platform_groups']:,}；同时跨城市和平台 {url_summary['cross_city_and_platform_groups']:,}。
- 域名别名组 {url_summary['domain_alias_groups']:,}；路径形状变体组 {url_summary['path_variant_groups']:,}；查询参数签名变体组 {url_summary['query_variant_groups']:,}。
- 原始URL规范化变体组 {url_summary['raw_url_variant_groups']:,}；显式ID参数组 {url_summary['explicit_id_parameter_groups']:,}；同URL多内容版本组 {url_summary['content_version_groups']:,}。
- 常见查询参数名：`{url_summary['top_query_parameter_names']}`；常见ID参数名：`{url_summary['top_id_parameter_names']}`。
- 判定：稳定URL是全局身份候选，但跨平台/城市复用可能是来源映射错误、门户别名、模板或ID作用域冲突；必须复核，不能直接判错或自动合并。

## 6. A/B/C累计情景影响（不应用）

情景定义：`A_current`仅晋级A；`B_plus_D2_minus_A`累计晋级A+B，剩余D2为C+U；`C_plus_D2_minus_B`累计晋级A+B+C，仅U剩余。最后一项只是敏感性情景，不代表C获批。

{scenario_table}

全国/城市季度/平台/来源文件四个作用域的完整结果见`dedupe_scenario_summary.csv`。城市季度表按“每组在每个城市季度内保留1条”计算，跨城市季度组另列，避免把全国去重减少量误当成城市季度减少量。

### 城市季度影响Top 15

{city_table}

### 来源文件影响Top 15（A+B+C情景）

{file_table}

## 7. 误合并风险案例（仅哈希与计数）

{false_merge_table}

完整URL 4,885组、D2-C/U高风险组、文件历史更新/作用域冲突，以及既有240组复核优先级见`dedupe_review_priority.csv`。所有案例均未包含原文、原始URL或原始编号值。

## 8. 资源、检查点与隐私

- 单worker；PyArrow/Polars线程均设为1；批大小 {MAX_BATCH_ROWS}；目标峰值内存<=1.5GiB。
- keys逐文件检查点、有限重试、异常退出；哈希分桶临时目录在处理后删除。
- 运行时E盘free **{resources['free_gib']} GiB**，保留线 **25 GiB**；本目录新增 **{round(resources['experiment_output_bytes'] / GIB, 3)} GiB**，预算 **12 GiB**。
- 未创建`controlled_local`：本任务无需保存受控原文行证据。报告、图、CSV与日志均不含真实原文/PII。

## 9. 未解决项与建议

{chr(10).join('- ' + item for item in unresolved)}

## 10. 证据索引

- [FILE_LINEAGE_REPORT.md](FILE_LINEAGE_REPORT.md)
- [file_overlap_matrix.csv](file_overlap_matrix.csv)
- [source_lineage_graph.json](source_lineage_graph.json)
- [dedupe_candidate_tiers.csv](dedupe_candidate_tiers.csv)
- [dedupe_scenario_summary.csv](dedupe_scenario_summary.csv)
- [city_quarter_dedupe_impact.csv](city_quarter_dedupe_impact.csv)
- [dedupe_review_priority.csv](dedupe_review_priority.csv)

复现命令（显式Python与环境）：

```powershell
$env:PYTHONNOUSERSITE='1'
$env:PYTHONPATH='src'
$env:CUDA_VISIBLE_DEVICES=''
& python -s -X utf8 -m national_agent.phase25.dedupe_hardening --output '<OUTPUT_ROOT>\dedupe' --execution-window '<CONFIG_ROOT>\execution_window.json' --bind-existing-checkpoint
```
"""
    (output_dir / "FILE_LINEAGE_REPORT.md").write_text(report, encoding="utf-8")
    summary = {
        "generated_at": _now(),
        "status": "completed_candidates_not_applied",
        "d2_candidate_groups": state["d2_candidate_groups"],
        "d2_candidate_records": state["d2_candidate_records"],
        "tier_group_counts": state["tier_group_counts"],
        "tier_record_counts": state["tier_record_counts"],
        "insufficient_exact_coverage_groups": state["insufficient_exact_coverage_groups"],
        "unknown_scope_groups": state["unknown_scope_groups"],
        "insufficient_evidence_groups": state["insufficient_evidence_groups"],
        "file_matrix_rows": matrix_summary["matrix_rows"],
        "relationship_counts": matrix_summary["relationship_counts"],
        "url_scope_violation_groups": url_summary["scope_violation_groups"],
        "url_scope_violation_observations": url_summary["scope_violation_observations"],
        "existing_review_count": state["existing_review_count"],
        "scenario_national": national,
        "unresolved_items": unresolved,
        "resources": resources,
        "auto_merge": False,
    }
    validation = _validate_outputs(output_dir, state, url_summary)
    summary["validation"] = validation
    _json_dump_atomic(output_dir / "gate1_summary.json", summary)
    checkpoint.mark_stage("final_outputs")
    log.event("gate1_completed", d2_groups=state["d2_candidate_groups"], d2_records=state["d2_candidate_records"], url_groups=url_summary["scope_violation_groups"], review_rows=len(review_rows), validation="passed")
    return summary


def _run_locked(
    *,
    snapshot: Path = DEFAULT_SNAPSHOT,
    output_dir: Path = DEFAULT_OUTPUT,
    evidence_dir: Path = DEFAULT_EVIDENCE,
    registry_dir: Path = DEFAULT_REGISTRY,
    max_retries: int = 2,
    resume: bool = True,
    stage: str = "all",
    bind_existing_checkpoint: bool = False,
    execution_window: dict[str, Any] | None = None,
) -> dict[str, Any]:
    output_dir = output_dir.resolve()
    log = SafeLog(output_dir / "run.log")
    checkpoint = Checkpoint(output_dir / "checkpoint.json")
    window = execution_window or {}
    deadline_value = window.get("deadline")
    deadline = datetime.fromisoformat(str(deadline_value).replace("Z", "+00:00")) if deadline_value else None
    if deadline is not None and deadline.tzinfo is None:
        deadline = deadline.replace(tzinfo=CUTOFF.tzinfo)
    guard = ResourceGuard(
        output_dir,
        deadline=deadline,
        disk_floor_bytes=int(window.get("disk_floor_bytes", RESERVE_BYTES)),
        memory_floor_bytes=int(window.get("memory_floor_bytes", int(2.5 * GIB))),
        output_budget_bytes=int(window.get("scratch_budget_bytes", EXPERIMENT_BUDGET_BYTES)),
    )
    if not resume:
        checkpoint.state = {"version": 1, "completed_stages": [], "keys": {}, "execution_window": window}
        _safe_remove_tree(output_dir / "work", output_dir)
    else:
        checkpoint.state["execution_window"] = window
    signature = _bind_checkpoint_snapshot(
        snapshot,
        output_dir,
        checkpoint,
        bind_existing_checkpoint=bind_existing_checkpoint,
    )
    force_new_bucket_generation = _ensure_bucket_generation(output_dir, checkpoint)
    generation = _start_run_generation(output_dir, checkpoint, signature, resume=resume, force_new=force_new_bucket_generation)
    checkpoint.state["status"] = "running"
    checkpoint.save()
    log.event("run_started", generation=generation, snapshot=snapshot.name, resume=resume, max_retries=max_retries, stage=stage)
    _log_stage_resources(log, "run_started")
    try:
        if (
            stage == "all"
            and resume
            and checkpoint.stage_done("final_outputs")
            and _stage_artifacts_valid(output_dir, checkpoint, "final_outputs")
        ):
            summary = _read_json(output_dir / "gate1_summary.json", {})
            _write_run_status(output_dir, generation, signature, "COMPLETED")
            log.event("run_completed", status=summary.get("status", "completed"))
            return summary
        if stage in {"all", "keys"}:
            key_state = checkpoint.state.get("keys", {})
            if not resume:
                _safe_remove_tree(output_dir / "keys", output_dir)
                checkpoint.state["keys"] = {}
                checkpoint.save()
            elif key_state.get("parts"):
                invalid_parts = _validate_key_parts(snapshot, output_dir, checkpoint)
                log.event("key_parts_validated", invalid_parts=invalid_parts)
            elif key_state.get("completed_files"):
                _safe_remove_tree(output_dir / "keys", output_dir)
                checkpoint.state["keys"] = {}
                checkpoint.save()
            keys_result = _extract_standard_keys(snapshot, output_dir, checkpoint, log, guard, max_retries)
            if stage == "keys":
                log.event("keys_stage_finished", rows=keys_result["rows"])
                _write_run_status(output_dir, generation, signature, "KEYS_COMPLETED")
                return {"status": "keys_completed", **keys_result}
        if not (resume and checkpoint.stage_done("dataset_reconciliation") and _stage_artifacts_valid(output_dir, checkpoint, "dataset_reconciliation")):
            _reconcile_datasets(snapshot, output_dir, checkpoint, log, guard)
            _record_stage_artifacts(output_dir, checkpoint, "dataset_reconciliation")
            _log_stage_resources(log, "dataset_reconciliation")
        if not (resume and checkpoint.stage_done("file_matrix") and _stage_artifacts_valid(output_dir, checkpoint, "file_matrix")):
            log.event("stage_artifact_invalid", stage="file_matrix")
            _build_file_matrix(output_dir, evidence_dir, registry_dir, checkpoint, log, guard)
            _record_stage_artifacts(output_dir, checkpoint, "file_matrix")
            _log_stage_resources(log, "file_matrix")
        if not (resume and checkpoint.stage_done("url_scope") and _stage_artifacts_valid(output_dir, checkpoint, "url_scope")):
            log.event("stage_artifact_invalid", stage="url_scope")
            _url_scope_analysis(output_dir, evidence_dir, checkpoint, log, guard)
            _record_stage_artifacts(output_dir, checkpoint, "url_scope")
            _log_stage_resources(log, "url_scope")
        d2_path = output_dir / "dedupe_candidate_tiers.csv"
        review_map_path = output_dir / "existing_review_tier_map.json"
        if not (resume and checkpoint.stage_done("d2_analysis") and _stage_artifacts_valid(output_dir, checkpoint, "d2_analysis")):
            log.event("stage_artifact_invalid", stage="d2_analysis")
            _analyze_d2(output_dir, evidence_dir, checkpoint, log, guard)
            # Rebuild the complete 240-pair map from the final CSV without loading raw text.
            existing = _load_existing_review(evidence_dir)
            wanted = {row["group_id"] for row in existing}
            found: dict[str, str] = {}
            with d2_path.open("r", encoding="utf-8-sig", newline="") as handle:
                for row in csv.DictReader(handle):
                    if row["group_id"] in wanted:
                        found[row["group_id"]] = row["tier"]
            _json_dump_atomic(review_map_path, found)
            _record_stage_artifacts(output_dir, checkpoint, "d2_analysis")
            _log_stage_resources(log, "d2_analysis")
        if not (resume and checkpoint.stage_done("final_outputs") and _stage_artifacts_valid(output_dir, checkpoint, "final_outputs")):
            log.event("stage_artifact_invalid", stage="final_outputs")
            summary = _write_final_outputs(output_dir, evidence_dir, registry_dir, checkpoint, log, guard)
            _record_stage_artifacts(output_dir, checkpoint, "final_outputs")
            _log_stage_resources(log, "final_outputs")
        else:
            summary = _read_json(output_dir / "gate1_summary.json", {})
        _write_run_status(output_dir, generation, signature, "COMPLETED")
        log.event("run_completed", status=summary.get("status", "completed"))
        return summary
    except ResourcePause as exc:
        checkpoint.state["status"] = "paused_available_memory"
        checkpoint.state["paused_at"] = _now()
        checkpoint.save()
        _log_stage_resources(log, "paused_available_memory")
        _write_run_status(
            output_dir,
            generation,
            signature,
            "PAUSED",
            reason=str(exc),
            process_memory=_process_memory_metrics(),
        )
        log.event("run_paused", reason=_sha(str(exc), 16))
        return {"status": "paused_available_memory", "reason": str(exc)}
    except BaseException as exc:
        checkpoint.state["status"] = "failed"
        checkpoint.state["failed_at"] = _now()
        checkpoint.state["error_type"] = type(exc).__name__
        checkpoint.save()
        _log_stage_resources(log, "failed")
        _write_run_status(
            output_dir,
            generation,
            signature,
            "FAILED",
            error_type=type(exc).__name__,
            stale_final_outputs=_existing_final_outputs(output_dir),
            process_memory=_process_memory_metrics(),
        )
        log.event("run_failed", error_type=type(exc).__name__)
        raise


def run(
    *,
    snapshot: Path = DEFAULT_SNAPSHOT,
    output_dir: Path = DEFAULT_OUTPUT,
    evidence_dir: Path = DEFAULT_EVIDENCE,
    registry_dir: Path = DEFAULT_REGISTRY,
    max_retries: int = 2,
    resume: bool = True,
    stage: str = "all",
    bind_existing_checkpoint: bool = False,
    execution_window: dict[str, Any] | None = None,
) -> dict[str, Any]:
    with output_directory_lock(output_dir) as locked_dir:
        return _run_locked(
            snapshot=snapshot,
            output_dir=locked_dir,
            evidence_dir=evidence_dir,
            registry_dir=registry_dir,
            max_retries=max_retries,
            resume=resume,
            stage=stage,
            bind_existing_checkpoint=bind_existing_checkpoint,
            execution_window=execution_window,
        )


def main() -> None:
    import argparse

    parser = argparse.ArgumentParser(description="Phase 2.5 Gate 1 file-lineage and D2 dedupe hardening")
    parser.add_argument("--snapshot", type=Path, default=DEFAULT_SNAPSHOT)
    parser.add_argument("--output", type=Path, default=DEFAULT_OUTPUT)
    parser.add_argument("--evidence", type=Path, default=DEFAULT_EVIDENCE)
    parser.add_argument("--registry", type=Path, default=DEFAULT_REGISTRY)
    parser.add_argument("--max-retries", type=int, default=2)
    parser.add_argument("--stage", choices=("all", "keys", "analysis"), default="all")
    parser.add_argument("--no-resume", action="store_true")
    parser.add_argument("--bind-existing-checkpoint", action="store_true")
    parser.add_argument("--execution-window", type=Path, help="JSON run_id/deadline/resource limits")
    args = parser.parse_args()
    execution_window = json.loads(args.execution_window.read_text(encoding="utf-8")) if args.execution_window else None
    try:
        summary = run(
            snapshot=args.snapshot,
            output_dir=args.output,
            evidence_dir=args.evidence,
            registry_dir=args.registry,
            max_retries=max(1, min(3, args.max_retries)),
            resume=not args.no_resume,
            stage=args.stage,
            bind_existing_checkpoint=args.bind_existing_checkpoint,
            execution_window=execution_window,
        )
    except (SnapshotMismatchError, SnapshotBindingRequiredError) as exc:
        message = (
            "snapshot_or_input_signature_mismatch_use_new_output_directory"
            if isinstance(exc, SnapshotMismatchError)
            else "unbound_checkpoint_requires_bind_flag_or_new_output_directory"
        )
        print(json.dumps({"status": "failed", "error_type": type(exc).__name__, "message": message}, ensure_ascii=False))
        raise SystemExit(1) from None
    except BaseException as exc:
        # Never print exception text: upstream errors can contain values/paths.
        print(json.dumps({"status": "failed", "error_type": type(exc).__name__}, ensure_ascii=False))
        raise SystemExit(1) from None
    print(json.dumps(summary, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
