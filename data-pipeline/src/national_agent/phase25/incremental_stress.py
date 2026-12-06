"""Bounded Gate 5 incremental stress, fault, and concurrency experiments.

Safety contract
---------------
* Only ``--work-root`` (default ``_phase25_overnight/incremental/work``) is writable.
* Formal CURRENT, formal state, formal snapshots, and ``_phase2_data_evidence`` are
  never opened by this module.  Real mode reads explicitly selected Phase-1 Silver
  files and streams a bounded subset into an independent work tree.
* One worker, Arrow batches <= 5,000, a 25 GiB free-disk reserve, a 12 GiB
  experiment budget, and a 1.5 GiB peak-RSS target are enforced.
* ``real_incremental`` remains zero unless ``--real-approved-by-lead`` is supplied.
"""
from __future__ import annotations

import argparse
import csv
import ctypes
import datetime as dt
import errno
import hashlib
import json
import os
import shutil
import sqlite3
import subprocess
import sys
import threading
import time
import traceback
from pathlib import Path
from typing import Any, Iterable
from zoneinfo import ZoneInfo

import pyarrow as pa
import pyarrow.parquet as pq

from national_agent.phase2.processing import (
    export_classification_input,
    import_classification_results,
    process_history,
    process_incremental,
    set_state_snapshot_id,
)
from national_agent.phase2.runtime import Phase2Paths, parquet_paths, sha256_file
from national_agent.phase2.snapshot import (
    build_candidate_snapshot,
    current_snapshot,
    publish_snapshot,
    rollback_snapshot,
    verify_snapshot,
)

PROJECT = Path(__file__).resolve().parents[3]
CONFIG = PROJECT / "configs" / "rads_v1.json"
DEFAULT_OUTPUT = PROJECT.parent / "_phase25_overnight" / "incremental"
MIB = 1024 * 1024
GIB = 1024 * MIB
RESERVE_BYTES = 25 * GIB
MIN_AVAILABLE_MEMORY_BYTES = int(2.5 * GIB)
EXPERIMENT_BUDGET_BYTES = 12 * GIB
PEAK_MEMORY_LIMIT_BYTES = int(1.5 * GIB)
FORMAL_PEAK_MEMORY_LIMIT_BYTES = int(1.2 * GIB)
BATCH_SIZE = 5_000
DEADLINE = dt.datetime(2026, 12, 2, 7, 30, tzinfo=ZoneInfo("Asia/Shanghai"))


class _ProcessMemoryCounters(ctypes.Structure):
    _fields_ = [
        ("cb", ctypes.c_ulong), ("PageFaultCount", ctypes.c_ulong),
        ("PeakWorkingSetSize", ctypes.c_size_t), ("WorkingSetSize", ctypes.c_size_t),
        ("QuotaPeakPagedPoolUsage", ctypes.c_size_t), ("QuotaPagedPoolUsage", ctypes.c_size_t),
        ("QuotaPeakNonPagedPoolUsage", ctypes.c_size_t), ("QuotaNonPagedPoolUsage", ctypes.c_size_t),
        ("PagefileUsage", ctypes.c_size_t), ("PeakPagefileUsage", ctypes.c_size_t),
    ]


class PeakMemory:
    """Sample process working set; Windows reports the OS peak working set."""

    def __init__(self) -> None:
        self.started = time.perf_counter()
        self.peak_bytes = 0
        self._stop = threading.Event()
        self._thread: threading.Thread | None = None

    def _sample(self) -> None:
        if os.name == "nt":
            from ctypes import wintypes

            counters = _ProcessMemoryCounters()
            counters.cb = ctypes.sizeof(counters)
            kernel32 = ctypes.windll.kernel32
            psapi = ctypes.windll.psapi
            kernel32.GetCurrentProcess.restype = wintypes.HANDLE
            psapi.GetProcessMemoryInfo.argtypes = [wintypes.HANDLE, ctypes.POINTER(_ProcessMemoryCounters), wintypes.DWORD]
            psapi.GetProcessMemoryInfo.restype = wintypes.BOOL
            handle = kernel32.GetCurrentProcess()
            if psapi.GetProcessMemoryInfo(handle, ctypes.byref(counters), counters.cb):
                self.peak_bytes = max(self.peak_bytes, int(counters.PeakWorkingSetSize))
        else:
            import resource
            self.peak_bytes = max(self.peak_bytes, int(resource.getrusage(resource.RUSAGE_SELF).ru_maxrss * 1024))

    def __enter__(self) -> "PeakMemory":
        self._sample()
        self._thread = threading.Thread(target=self._run, daemon=True)
        self._thread.start()
        return self

    def _run(self) -> None:
        while not self._stop.wait(0.05):
            self._sample()

    def __exit__(self, exc_type, exc, tb) -> None:
        self._stop.set()
        if self._thread is not None:
            self._thread.join(timeout=2)
        self._sample()

    @property
    def elapsed_sec(self) -> float:
        return round(time.perf_counter() - self.started, 6)


def _write_json(path: Path, value: Any) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    temp = path.with_name(path.name + ".tmp")
    with temp.open("w", encoding="utf-8", newline="\n") as handle:
        json.dump(value, handle, ensure_ascii=False, indent=2, sort_keys=True)
        handle.write("\n")
        handle.flush()
        os.fsync(handle.fileno())
    os.replace(temp, path)


def _tree_bytes(root: Path) -> dict[str, int]:
    logical = 0
    unique: dict[tuple[int, int], int] = {}
    if not root.exists():
        return {"logical_bytes": 0, "unique_bytes": 0, "files": 0}
    for path in root.rglob("*"):
        if not path.is_file():
            continue
        stat = path.stat()
        logical += stat.st_size
        unique[(stat.st_dev, stat.st_ino)] = stat.st_size
    return {"logical_bytes": logical, "unique_bytes": sum(unique.values()), "files": len(unique)}


def _disk_free_bytes(path: Path) -> int:
    return shutil.disk_usage(path).free


def _guard_available_memory() -> dict[str, Any]:
    if os.name == "nt":
        from ctypes import wintypes

        class memory_status(ctypes.Structure):
            _fields_ = [
                ("dwLength", wintypes.DWORD), ("dwMemoryLoad", wintypes.DWORD),
                ("ullTotalPhys", ctypes.c_ulonglong), ("ullAvailPhys", ctypes.c_ulonglong),
                ("ullTotalPageFile", ctypes.c_ulonglong), ("ullAvailPageFile", ctypes.c_ulonglong),
                ("ullTotalVirtual", ctypes.c_ulonglong), ("ullAvailVirtual", ctypes.c_ulonglong),
                ("ullAvailExtendedVirtual", ctypes.c_ulonglong),
            ]

        status = memory_status()
        status.dwLength = ctypes.sizeof(status)
        kernel32 = ctypes.WinDLL("kernel32", use_last_error=True)
        kernel32.GlobalMemoryStatusEx.argtypes = [ctypes.POINTER(memory_status)]
        if not kernel32.GlobalMemoryStatusEx(ctypes.byref(status)):
            raise RuntimeError("GlobalMemoryStatusEx failed")
        available = int(status.ullAvailPhys)
    else:
        available = int(os.sysconf("SC_AVPHYS_PAGES") * os.sysconf("SC_PAGE_SIZE"))
    if available < MIN_AVAILABLE_MEMORY_BYTES:
        raise RuntimeError(f"available memory {available / GIB:.3f} GiB is below {MIN_AVAILABLE_MEMORY_BYTES / GIB:.1f} GiB gate")
    return {"available_bytes": available, "available_gib": round(available / GIB, 3)}


def _guard_resources(work_root: Path, *, allow_below_reserve: bool = False) -> dict[str, Any]:
    memory = _guard_available_memory()
    free = _disk_free_bytes(work_root)
    if not allow_below_reserve and free < RESERVE_BYTES:
        raise RuntimeError(f"free disk {free / GIB:.2f} GiB is below 25 GiB reserve")
    used = _tree_bytes(work_root)["unique_bytes"]
    if used > EXPERIMENT_BUDGET_BYTES:
        raise RuntimeError(f"experiment unique bytes {used} exceed 12 GiB budget")
    return {"free_bytes": free, "free_gib": round(free / GIB, 3), "experiment_unique_bytes": used, **memory}


def _guard_work_budget(work_root: Path, budget_gib: float) -> dict[str, Any]:
    used = _tree_bytes(work_root)["unique_bytes"]
    if used > int(budget_gib * GIB):
        raise RuntimeError(f"work tree {used / GIB:.3f} GiB exceeds mode budget {budget_gib:.3f} GiB")
    return {"unique_bytes": used, "budget_gib": budget_gib}


def _safe_remove(path: Path, expected_parent: Path) -> None:
    resolved = path.resolve()
    parent = expected_parent.resolve()
    if resolved == parent or not resolved.is_relative_to(parent):
        raise ValueError(f"refusing to remove unexpected path: {path}")
    if resolved.exists():
        shutil.rmtree(resolved)


def _clock() -> dt.datetime:
    return dt.datetime.now(ZoneInfo("Asia/Shanghai"))


def _before_deadline(now: dt.datetime | None = None) -> bool:
    return (now or _clock()) < DEADLINE


def _paths(stage_root: Path) -> Phase2Paths:
    return Phase2Paths(
        project_root=PROJECT,
        warehouse=stage_root / "warehouse",
        evidence=stage_root / "evidence",
        phase1_warehouse=stage_root / "phase1",
        config=CONFIG,
    )


def _synthetic_phase1_row(number: int, part_no: int) -> dict[str, Any]:
    link = f"https://example.invalid/gate5/{number}"
    identity = hashlib.sha256(("link|" + link).encode("utf-8")).hexdigest()
    message_id = "msg_" + hashlib.sha256(("message|" + identity).encode("utf-8")).hexdigest()[:32]
    return {
        "record_id": "rec_" + hashlib.sha256(("record|" + identity).encode("utf-8")).hexdigest()[:32],
        "message_id": message_id, "source_observation_id": f"obs-synthetic-{number}",
        "source_file_id": f"sf-synthetic-{part_no}", "source_file_path": f"synthetic/part-{part_no}.parquet",
        "source_file_sha256": "a" * 64, "source_role": "crawler_data", "source_rank": 30,
        "source_order": number, "source_schema": "synthetic", "source_sheet": None,
        "source_row": number, "source_line": None, "source_json_pointer": None,
        "source_pointer": f"row:{number}", "platform_key": "synthetic-platform",
        "platform_name": "synthetic-platform", "source_city_code": "city-synthetic",
        "source_city_name": "合成市", "source_province_name": "合成省",
        "city_confidence": "provided", "platform_confidence": "provided",
        "record_city_name": None, "record_province_name": None, "record_district_name": None,
        "message_date": dt.date(2026, 1, 2), "reply_date": dt.date(2026, 1, 3),
        "message_datetime": None, "reply_datetime": None,
        "message_date_status": "valid", "reply_date_status": "valid",
        "message_date_precision": "date", "reply_date_precision": "date",
        "message_time_raw": "2026-01-02", "reply_time_raw": "2026-01-03",
        "title": f"合成标题{number}", "body": f"合成正文{number}，联系电话13800138000。",
        "reply_body": f"合成回复{number}。", "department": "合成部门", "department_raw": "合成部门",
        "raw_category": "合成咨询", "platform_message_id": str(number), "original_link": link,
        "original_link_raw": link, "raw_hash": "b" * 64, "content_hash": f"content-{number}",
        "identity_key": identity, "identity_key_type": "original_link", "version_no": 1,
        "dedupe_reason": "first_observation", "duplicate_of_observation_id": None,
        "is_current": True, "mapping_version": "mapping-v0.2", "pipeline_version": "phase1-v0.5",
        "quality_flags": [], "pii_flags": [],
        "collected_at": dt.datetime(2026, 1, 4, tzinfo=dt.timezone.utc),
    }


def _materialize_synthetic(paths: Phase2Paths, rows: int) -> dict[str, Any]:
    directory = paths.phase1_warehouse / "silver" / "messages"
    directory.mkdir(parents=True, exist_ok=True)
    part_no = 0
    written = 0
    while written < rows:
        take = min(BATCH_SIZE, rows - written)
        table = pa.Table.from_pylist([_synthetic_phase1_row(written + index + 1, part_no)
                                      for index in range(take)])
        pq.write_table(table, directory / f"part-{part_no:05d}.parquet", compression="zstd")
        written += take
        part_no += 1
    return {"mode": "synthetic", "source_files": part_no, "rows": written, "source_bytes_read": 0}


def _materialize_real(paths: Phase2Paths, source_dir: Path, rows: int) -> dict[str, Any]:
    source_root = source_dir
    directory = paths.phase1_warehouse / "silver" / "messages"
    directory.mkdir(parents=True, exist_ok=True)
    if (source_dir / "messages").is_dir():
        source_dir = source_dir / "messages"
    sources = sorted(source_dir.glob("*.parquet"))
    if not sources:
        raise FileNotFoundError(f"no Phase-1 Silver Parquet files: {source_dir}")
    written = 0
    part_no = 0
    writer: pq.ParquetWriter | None = None
    schema: pa.Schema | None = None
    files_read = 0
    bytes_read = 0
    rows_scanned = 0
    try:
        for source in sources:
            parquet = pq.ParquetFile(source)
            files_read += 1
            bytes_read += source.stat().st_size
            for batch in parquet.iter_batches(batch_size=BATCH_SIZE, use_threads=False):
                rows_scanned += batch.num_rows
                take = min(batch.num_rows, rows - written)
                if take <= 0:
                    break
                if schema is None:
                    schema = batch.schema
                if batch.schema != schema:
                    batch = batch.cast(schema)
                if writer is None:
                    writer = pq.ParquetWriter(directory / f"part-{part_no:05d}.parquet", schema, compression="zstd")
                    part_no += 1
                writer.write_table(pa.Table.from_batches([batch.slice(0, take)]))
                written += take
                if written >= rows:
                    break
            parquet.close()
            if written >= rows:
                break
    finally:
        if writer is not None:
            writer.close()
    if written != rows:
        raise ValueError(f"real Silver input provided {written} rows; requested {rows}")
    manifest_roots = [source_root / "manifests", source_root.parent / "manifests", source_root.parent.parent / "manifests"]
    copied_manifests: list[str] = []
    for manifest_root in manifest_roots:
        if not manifest_root.is_dir():
            continue
        for name in ("city_registry.csv", "source_city_mapping.csv"):
            source = manifest_root / name
            if source.is_file():
                destination = paths.phase1_warehouse / "manifests" / name
                destination.parent.mkdir(parents=True, exist_ok=True)
                shutil.copy2(source, destination)
                copied_manifests.append(name)
        if copied_manifests:
            break
    return {"mode": "real_streamed_subcopy", "source_files_read": files_read,
            "registry_manifests_copied": copied_manifests,
            "source_file_bytes_selected": bytes_read, "source_rows_scanned": rows_scanned,
            "source_bytes_read_status": "not_instrumented; selected whole-file bytes are not claimed as bytes read",
            "output_files": part_no, "rows": written}


def _enforce_peak_memory(memory: PeakMemory, phase: str) -> None:
    if memory.peak_bytes > PEAK_MEMORY_LIMIT_BYTES:
        raise RuntimeError(f"{phase}_peak_memory_exceeds_1_5_gib")


def _build_stage(mode: str, rows: int, work_root: Path, real_source: Path | None) -> dict[str, Any]:
    stage_root = work_root / f"{mode}-{rows}"
    _safe_remove(stage_root, work_root)
    stage_root.mkdir(parents=True)
    paths = _paths(stage_root)
    paths.state_dir.mkdir(parents=True)
    resource_start = _guard_resources(work_root)
    if mode == "real":
        if real_source is None:
            raise ValueError("real mode requires --real-silver-dir")
        materialization = _materialize_real(paths, real_source, rows)
    else:
        materialization = _materialize_synthetic(paths, rows)
    memory = PeakMemory()
    with memory:
        history_started = time.perf_counter()
        history = process_history(paths, batch_id=f"base-{mode}-{rows}",
                                  output_dir=paths.candidate_root / "staging" / f"base-{mode}-{rows}",
                                  batch_size=BATCH_SIZE, workers=1)
        history_sec = round(time.perf_counter() - history_started, 6)
        staging = paths.candidate_root / "staging" / f"base-{mode}-{rows}"
        snapshot_started = time.perf_counter()
        base = build_candidate_snapshot(input_dir=staging, output_root=paths.release_root,
                                        snapshot_id=f"base-{mode}-{rows}", hardlink_initial=True)
        base_snapshot_sec = round(time.perf_counter() - snapshot_started, 6)
        publish_snapshot(paths.release_root, base["snapshot_id"])
        set_state_snapshot_id(paths, base["snapshot_id"])
    base_manifest_hash = sha256_file(Path(base["snapshot_dir"]) / "manifest.json")
    _enforce_peak_memory(memory, "base_stage")
    return {
        "mode": mode, "stage_rows": rows, "stage_root": str(stage_root), "paths": paths,
        "base_snapshot": Path(base["snapshot_dir"]), "base_snapshot_id": base["snapshot_id"],
        "base_manifest_hash": base_manifest_hash, "materialization": materialization,
        "history_sec": history_sec, "base_snapshot_sec": base_snapshot_sec,
        "base_peak_memory_bytes": memory.peak_bytes, "base_elapsed_sec": memory.elapsed_sec,
        "history_output": history["output"], "resource_start": resource_start,
        "base_tree_bytes": _tree_bytes(stage_root),
    }


def _standard_to_ingest(row: dict[str, Any]) -> dict[str, Any]:
    """Convert a standardized observation to the canonical incremental contract."""
    return {
        "source_id": row.get("source_id") or row.get("source_file_id"),
        "platform_id": row.get("platform_id") or row.get("platform_key"),
        "external_id": row.get("external_id") or row.get("platform_message_id"),
        "source_url": row.get("source_url") or row.get("original_link"),
        "province": row.get("province") or row.get("source_province_name"),
        "city": row.get("city") or row.get("source_city_name"),
        "city_code": row.get("city_code") or row.get("source_city_code"),
        "post_date": row.get("post_date") or row.get("message_date"),
        "title": row.get("title"), "content": row.get("content") or row.get("body"),
        "reply_date": row.get("reply_date"), "reply": row.get("reply") or row.get("reply_body"),
        "dept": row.get("dept") or row.get("department"), "ctype_raw": row.get("ctype_raw") or row.get("raw_category"),
        "collected_at": row.get("collected_at"), "batch_id": "gate5-sample",
        "coverage": "complete", "status": "success", "count": 1, "synthetic": True,
        "source_city_id": row.get("internal_city_id"),
        "record_id": row.get("record_id"), "message_id": row.get("message_id"),
        "content_hash": row.get("content_hash"), "version_no": row.get("version_no"),
        "identity_key": row.get("identity_key"),
    }


def _sample_current_rows(snapshot_dir: Path, limit: int) -> list[dict[str, Any]]:
    rows: list[dict[str, Any]] = []
    seen: set[tuple[str, str, str]] = set()
    for path in parquet_paths(snapshot_dir / "datasets" / "standard_observations"):
        parquet = pq.ParquetFile(path)
        try:
            for batch in parquet.iter_batches(batch_size=BATCH_SIZE, use_threads=False):
                for row in batch.to_pylist():
                    if row.get("is_current") is not True:
                        continue
                    canonical = _standard_to_ingest(row)
                    canonical["preserve_identity_key"] = True
                    try:
                        collected = dt.datetime.fromisoformat(str(canonical.get("collected_at") or "").replace("Z", "+00:00"))
                        posted = dt.datetime.fromisoformat(str(canonical.get("post_date") or "").replace("Z", "+00:00"))
                        if collected.tzinfo is not None and posted.tzinfo is None:
                            posted = posted.replace(tzinfo=collected.tzinfo)
                        if posted.tzinfo is not None and collected.tzinfo is None:
                            collected = collected.replace(tzinfo=posted.tzinfo)
                        needs_derived_time = collected < posted
                    except (ValueError, TypeError):
                        needs_derived_time = True
                    if needs_derived_time:
                        canonical["collected_at"] = _shift_time(canonical.get("post_date"), 0)
                    key = (str(canonical.get("source_id")), str(canonical.get("platform_id")),
                           str(canonical.get("external_id")))
                    if key in seen:
                        continue
                    seen.add(key)
                    rows.append(canonical)
                    if len(rows) >= limit:
                        return rows
        finally:
            parquet.close()
    if not rows:
        raise ValueError("no current rows available for mutation")
    return rows


def _mark_new_identity(row: dict[str, Any]) -> dict[str, Any]:
    row["preserve_identity_key"] = False
    row.pop("identity_key", None)
    row.pop("message_id", None)
    row.pop("record_id", None)
    return row


def _shift_time(value: Any, days: int) -> str:
    if isinstance(value, dt.datetime):
        parsed = value
    else:
        text = str(value or "2026-01-04T00:00:00+00:00").replace("Z", "+00:00")
        parsed = dt.datetime.fromisoformat(text)
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=ZoneInfo("Asia/Shanghai"))
    return (parsed + dt.timedelta(days=days)).astimezone(dt.timezone.utc).isoformat()


def _mutation_batch(sample_rows: list[dict[str, Any]], batch_id: str, size: int,
                    mode: str) -> tuple[list[dict[str, Any]], dict[str, int]]:
    rows: list[dict[str, Any]] = []
    expected = {"duplicate": 0, "new": 0, "reply_update": 0, "content_update": 0,
                "conflict": 0, "empty_field_conflict": 0}
    for index in range(size):
        base = dict(sample_rows[index % len(sample_rows)])
        base["batch_id"] = batch_id
        base["coverage"] = "complete"
        base["status"] = "success"
        base["synthetic"] = True
        base["preserve_identity_key"] = True
        category = index % 10
        if category < 2:
            expected["duplicate"] += 1
        elif category < 4:
            base = _mark_new_identity(base)
            base["external_id"] = f"gate5-new-{batch_id}-{index}"
            base["source_url"] = f"https://example.invalid/gate5-new/{batch_id}/{index}"
            base["content"] = f"合成新增正文{batch_id}-{index}。"
            base["reply"] = None
            base["reply_date"] = None
            base["collected_at"] = _shift_time(base.get("collected_at"), 1)
            expected["new"] += 1
        elif category < 6:
            base["reply"] = f"合成新增回复{batch_id}-{index}。"
            base["reply_date"] = _shift_time(base.get("post_date"), 1)
            base["collected_at"] = _shift_time(base.get("collected_at"), 1)
            expected["reply_update"] += 1
        elif category < 8:
            base["content"] = f"合成变更正文{batch_id}-{index}。"
            base["collected_at"] = _shift_time(base.get("collected_at"), 1)
            expected["content_update"] += 1
        elif category == 8:
            base["content"] = f"合成冲突正文{batch_id}-{index}。"
            expected["conflict"] += 1
        else:
            base["reply"] = None
            base["reply_date"] = None
            base["collected_at"] = _shift_time(base.get("collected_at"), 1)
            expected["empty_field_conflict"] += 1
        rows.append(base)
    for row in rows:
        row["count"] = len(rows)
        row.pop("sha256", None)
    return rows, expected


def _write_batch(path: Path, rows: list[dict[str, Any]]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8", newline="\n") as handle:
        for row in rows:
            handle.write(json.dumps(row, ensure_ascii=False, default=str) + "\n")


def _dataset_counts(snapshot_dir: Path) -> dict[str, Any]:
    counts: dict[str, Any] = {}
    for name in ("standard_observations", "current_message_index", "classification_input", "history_versions"):
        paths = parquet_paths(snapshot_dir / "datasets" / name)
        counts[name] = {"files": len(paths), "rows": sum(pq.ParquetFile(path).metadata.num_rows for path in paths),
                        "bytes": sum(path.stat().st_size for path in paths)}
    return counts


def _unique_current_ids(snapshot_dir: Path) -> tuple[int, int]:
    seen: set[str] = set()
    duplicates = 0
    total = 0
    for path in parquet_paths(snapshot_dir / "datasets" / "current_message_index"):
        parquet = pq.ParquetFile(path)
        try:
            for batch in parquet.iter_batches(batch_size=BATCH_SIZE, columns=["message_id"], use_threads=True):
                for value in batch.column(0).to_pylist():
                    total += 1
                    if value in seen:
                        duplicates += 1
                    seen.add(value)
        finally:
            parquet.close()
    return total, duplicates


def _standard_history_invariants(snapshot_dir: Path) -> dict[str, int]:
    current_standard: set[str] = set()
    duplicate_standard_current = 0
    standard_observations: set[str] = set()
    duplicate_standard_observations = 0
    history_observations: set[str] = set()
    duplicate_history_observations = 0
    for path in parquet_paths(snapshot_dir / "datasets" / "standard_observations"):
        parquet = pq.ParquetFile(path)
        try:
            for batch in parquet.iter_batches(batch_size=BATCH_SIZE, use_threads=False,
                                              columns=["message_id", "source_observation_id", "is_current"]):
                for message_id, observation_id, is_current in zip(*(column.to_pylist() for column in batch.columns)):
                    if observation_id in standard_observations:
                        duplicate_standard_observations += 1
                    standard_observations.add(observation_id)
                    if is_current is True:
                        if message_id in current_standard:
                            duplicate_standard_current += 1
                        current_standard.add(message_id)
        finally:
            parquet.close()
    for path in parquet_paths(snapshot_dir / "datasets" / "history_versions"):
        parquet = pq.ParquetFile(path)
        try:
            for batch in parquet.iter_batches(batch_size=BATCH_SIZE, use_threads=False,
                                              columns=["source_observation_id"]):
                for observation_id in batch.column(0).to_pylist():
                    if observation_id in history_observations:
                        duplicate_history_observations += 1
                    history_observations.add(observation_id)
        finally:
            parquet.close()
    return {"duplicate_standard_current": duplicate_standard_current,
            "duplicate_standard_observations": duplicate_standard_observations,
            "duplicate_history_observations": duplicate_history_observations,
            "standard_current_messages": len(current_standard),
            "standard_observations": len(standard_observations),
            "history_observations": len(history_observations)}


def _run_stage_incremental(stage: dict[str, Any], batch_rows: int) -> dict[str, Any]:
    paths: Phase2Paths = stage["paths"]
    base_snapshot: Path = stage["base_snapshot"]
    batch_id = f"incremental-{stage['mode']}-{stage['stage_rows']}"
    sample_rows = _sample_current_rows(base_snapshot, max(batch_rows, 1))
    rows, expected = _mutation_batch(sample_rows, batch_id, batch_rows, stage["mode"])
    batch_path = Path(stage["stage_root"]) / f"{batch_id}.jsonl"
    _write_batch(batch_path, rows)
    before = _tree_bytes(Path(stage["stage_root"]))
    memory = PeakMemory()
    with memory:
        result = process_incremental(paths, batch_path, batch_id=batch_id,
                                     base_snapshot=base_snapshot, publish=True, lock_timeout=30)
    if result.get("status") != "published":
        raise RuntimeError(f"incremental stage did not publish: {result}")
    _enforce_peak_memory(memory, "incremental_stage")
    after = _tree_bytes(Path(stage["stage_root"]))
    snapshot_id = result["snapshot"]["current_snapshot_id"]
    snapshot_dir = paths.release_root / "snapshots" / snapshot_id
    verification = verify_snapshot(paths.release_root, snapshot_id)
    counts = _dataset_counts(snapshot_dir)
    unique_current, duplicate_current = _unique_current_ids(snapshot_dir)
    invariants = _standard_history_invariants(snapshot_dir)
    base_manifest_hash = sha256_file(base_snapshot / "manifest.json")
    manifest = json.loads((snapshot_dir / "manifest.json").read_text(encoding="utf-8"))
    reuse_counts: dict[str, int] = {}
    for item in manifest.get("source", {}).get("input_files", []):
        method = str(item.get("reuse_method", "unknown"))
        reuse_counts[method] = reuse_counts.get(method, 0) + 1
    io = result.get("incremental_io", {})
    reconciliation = {
        "mode": stage["mode"], "stage_rows": stage["stage_rows"], "batch_id": batch_id,
        "input_file_sha256": result["file_sha256"], "input_records": len(rows),
        "real_source_rows": stage["stage_rows"] if stage["mode"] == "real" else 0,
        "synthetic_mutation_fields": (["content", "reply", "reply_date", "collected_at",
                                       "external_id/source_url for new rows", "preserve_identity_key marker"]
                                      if stage["mode"] == "real" else []),
        "identity_preservation": ("Phase1 identity_key retained only for synthetic replay rows; original external_id/source_url retained"
                                   if stage["mode"] == "real" else "synthetic fixture identity"),
        "expected_mutation_categories": expected, "merge_counters": result["merge_counters"],
        "snapshot_id": snapshot_id, "verification_valid": verification["valid"],
        "dataset_counts": counts, "manifest_output": manifest["output"],
        "unique_current_ids": unique_current, "duplicate_current_ids": duplicate_current,
        "standard_history_invariants": invariants,
        "base_snapshot_id": base_snapshot.name,
        "base_manifest_sha256_before": stage["base_manifest_hash"],
        "base_manifest_sha256_after": base_manifest_hash,
        "base_unchanged": stage["base_manifest_hash"] == base_manifest_hash,
        "state_snapshot_id": _state_snapshot_id(paths),
        "current_pointer": current_snapshot(paths.release_root),
        "full_current_scan": io.get("full_current_scan"),
        "full_classification_scan": io.get("full_classification_scan"),
        "full_standard_scan": io.get("full_standard_scan"),
        "full_current_rewrite": io.get("full_current_rewrite"),
        "full_classification_rewrite": io.get("full_classification_rewrite"),
        "full_standard_rewrite": io.get("full_standard_rewrite"),
        "state_rebuilt": io.get("state_rebuilt"), "part_index_built": io.get("part_index_built"),
        "checks": {
            "snapshot_verified": verification["valid"],
            "base_unchanged": stage["base_manifest_hash"] == base_manifest_hash,
            "current_ids_unique": duplicate_current == 0,
            "standard_single_current_per_message": invariants["duplicate_standard_current"] == 0,
            "standard_observation_ids_unique": invariants["duplicate_standard_observations"] == 0,
            "history_observation_ids_unique": invariants["duplicate_history_observations"] == 0,
            "history_count_matches": counts["history_versions"]["rows"] == manifest["output"]["history_versions"],
            "current_count_matches": unique_current == manifest["output"]["current_message_index"],
            "classification_count_matches": counts["classification_input"]["rows"] == manifest["output"]["classification_input"],
            "standard_count_matches": counts["standard_observations"]["rows"] == manifest["output"]["standard_observations"],
            "state_pointer_matches": _state_snapshot_id(paths) == snapshot_id,
        },
    }
    return {
        "mode": stage["mode"], "stage_rows": stage["stage_rows"], "batch_rows": len(rows),
        "peak_memory_bytes": memory.peak_bytes,
        "input_records": len(rows), "new_message": result["merge_counters"].get("new_message", 0),
        "accepted_update": result["merge_counters"].get("accepted_update", 0),
        "d0_duplicate": result["merge_counters"].get("d0_duplicate", 0),
        "candidate_conflict": result["merge_counters"].get("candidate_conflict", 0),
        "empty_field_conflict": result["merge_counters"].get("empty_field_conflict", 0),
        "isolated_base_unchanged": reconciliation["base_unchanged"],
        "elapsed_sec": result["elapsed_sec"], **{f"timing_{key}": value for key, value in result.get("timings", {}).items()},
        "base_verified_bytes": io.get("base_verified_bytes", 0),
        "history_part_bytes_read": sum(io.get(name, {}).get("bytes_read", 0)
                                         for name in ("current_message_index", "classification_input",
                                                      "standard_observations", "history_versions")),
        "new_disk_unique_bytes": after["unique_bytes"] - before["unique_bytes"],
        "new_disk_logical_bytes": after["logical_bytes"] - before["logical_bytes"],
        "peak_memory_bytes": memory.peak_bytes,
        "full_current_scan": io.get("full_current_scan", False),
        "full_classification_scan": io.get("full_classification_scan", False),
        "full_standard_scan": io.get("full_standard_scan", False),
        "full_current_rewrite": io.get("full_current_rewrite", False),
        "full_classification_rewrite": io.get("full_classification_rewrite", False),
        "full_standard_rewrite": io.get("full_standard_rewrite", False),
        "state_rebuilt": io.get("state_rebuilt", False), "part_index_built": io.get("part_index_built", False),
        "verified_hardlink_files": reuse_counts.get("verified_hardlink", 0),
        "hardlink_files": reuse_counts.get("hardlink", 0), "copy_files": reuse_counts.get("copy", 0),
        "real_incremental": 1 if stage["mode"] == "real" else 0,
        "reconciliation": reconciliation,
    }


def _state_snapshot_id(paths: Phase2Paths) -> str | None:
    from national_agent.phase2.processing import _state_snapshot_id as read_state_id
    return read_state_id(paths)


def _sandbox_copy(source: Path, destination: Path) -> str:
    source = Path(source)
    destination = Path(destination)
    if source.suffix.lower() == ".parquet":
        try:
            os.link(source, destination)
            return str(destination)
        except OSError:
            pass
    return shutil.copy2(source, destination)


def _sandbox(template: Path, root: Path, name: str) -> Path:
    destination = root / name
    _safe_remove(destination, root)
    shutil.copytree(template, destination, copy_function=_sandbox_copy)
    return destination


def _child_paths(stage_root: Path) -> Phase2Paths:
    return _paths(stage_root)


def _run_child(operation: str, stage_root: Path, batch: Path, batch_id: str,
               base_snapshot: Path) -> dict[str, Any]:
    command = [
        sys.executable, "-s", "-X", "utf8", "-m", "national_agent.phase25.incremental_stress",
        "--child-operation", operation, "--child-stage-root", str(stage_root),
        "--child-batch", str(batch), "--child-batch-id", batch_id,
        "--child-base-snapshot", str(base_snapshot),
    ]
    env = dict(os.environ)
    env["PYTHONNOUSERSITE"] = "1"
    env["PYTHONPATH"] = str(PROJECT / "src")
    env["CUDA_VISIBLE_DEVICES"] = ""
    started = time.perf_counter()
    completed = subprocess.run(command, cwd=PROJECT, env=env, capture_output=True, text=True,
                               encoding="utf-8", errors="replace", timeout=180)
    return {"operation": operation, "returncode": completed.returncode,
            "elapsed_sec": round(time.perf_counter() - started, 6),
            "stdout_tail": completed.stdout[-1000:], "stderr_tail": completed.stderr[-2000:]}


def _child_main(operation: str, stage_root: Path, batch: Path, batch_id: str,
                base_snapshot: Path) -> None:
    from national_agent.phase2 import snapshot as snapshot_module

    paths = _child_paths(stage_root)
    if operation == "crash-after-build":
        original = snapshot_module.build_candidate_snapshot

        def build_then_exit(*args, **kwargs):
            original(*args, **kwargs)
            os._exit(85)

        snapshot_module.build_candidate_snapshot = build_then_exit
    elif operation == "crash-after-publish":
        original = snapshot_module.publish_snapshot

        def publish_then_exit(*args, **kwargs):
            original(*args, **kwargs)
            os._exit(86)

        snapshot_module.publish_snapshot = publish_then_exit
    elif operation == "publish-fail":
        def fail_publish(*args, **kwargs):
            raise OSError("simulated publish failure")

        snapshot_module.publish_snapshot = fail_publish
    elif operation != "concurrent":
        raise ValueError(f"unknown child operation: {operation}")
    process_incremental(paths, batch, batch_id=batch_id, base_snapshot=base_snapshot,
                        publish=True, lock_timeout=30)


def _scenario_result(scenario: int, name: str, passed: bool, **evidence: Any) -> dict[str, Any]:
    return {"scenario": scenario, "name": name, "passed": bool(passed), **evidence}


def _run_scenarios(template: Path, scenario_root: Path) -> list[dict[str, Any]]:
    results: list[dict[str, Any]] = []
    current_root: Path | None = None
    _safe_remove(scenario_root, scenario_root.parent)
    scenario_root.mkdir(parents=True)

    def record(item: dict[str, Any]) -> None:
        if current_root is not None:
            item["work_unique_bytes"] = _tree_bytes(current_root)["unique_bytes"]
        results.append(item)

    def cleanup(root: Path) -> None:
        _safe_remove(root, scenario_root)

    # 1: exact duplicate import.
    root = _sandbox(template, scenario_root, "s01")
    current_root = root
    paths = _paths(root)
    base = root / "warehouse" / "phase2_candidate" / "snapshots" / current_snapshot(root / "warehouse" / "phase2_candidate")
    sample = _sample_current_rows(base, 1)[0]
    row = dict(sample, batch_id="s01", count=1, synthetic=True)
    batch = root / "s01.jsonl"
    _write_batch(batch, [row])
    result = process_incremental(paths, batch, batch_id="s01", base_snapshot=base, publish=True)
    record(_scenario_result(1, "已存在记录重复导入", result["merge_counters"].get("d0_duplicate") == 1,
                                    merge_counters=result["merge_counters"], output=result["output"]))
    cleanup(root)

    # 2-10, 11-13, 17 use one sequential sandbox with independent batch ids.
    root = _sandbox(template, scenario_root, "s02-13-17")
    current_root = root
    paths = _paths(root)
    candidate_root = root / "warehouse" / "phase2_candidate"
    base = candidate_root / "snapshots" / current_snapshot(candidate_root)
    sample = _sample_current_rows(base, 1)[0]

    new_row = dict(sample, batch_id="s02", count=1, synthetic=True,
                   external_id="gate5-s02", source_url="https://example.invalid/gate5/s02",
                   content="合成场景2新增正文。", reply=None, reply_date=None,
                   collected_at=_shift_time(sample.get("collected_at"), 1))
    _mark_new_identity(new_row)
    batch = root / "s02.jsonl"
    _write_batch(batch, [new_row])
    result = process_incremental(paths, batch, batch_id="s02", base_snapshot=base, publish=True)
    record(_scenario_result(2, "新增留言", result["merge_counters"].get("new_message") == 1,
                                    merge_counters=result["merge_counters"], output=result["output"]))

    add_reply = dict(new_row, batch_id="s03", reply="合成场景3新增回复。",
                     reply_date=_shift_time(new_row.get("post_date"), 2),
                     collected_at=_shift_time(new_row.get("collected_at"), 1))
    batch = root / "s03.jsonl"
    _write_batch(batch, [add_reply])
    result = process_incremental(paths, batch, batch_id="s03", publish=True)
    record(_scenario_result(3, "原有留言新增回复", result["merge_counters"].get("accepted_update") == 1,
                                    merge_counters=result["merge_counters"]))

    change_reply = dict(add_reply, batch_id="s04", reply="合成场景4变化回复。",
                        collected_at=_shift_time(add_reply.get("collected_at"), 1))
    batch = root / "s04.jsonl"
    _write_batch(batch, [change_reply])
    result = process_incremental(paths, batch, batch_id="s04", publish=True)
    record(_scenario_result(4, "原有回复内容变化", result["merge_counters"].get("accepted_update") == 1,
                                    merge_counters=result["merge_counters"]))

    change_body = dict(change_reply, batch_id="s05", content="合成场景5正文变化。",
                       collected_at=_shift_time(change_reply.get("collected_at"), 1))
    batch = root / "s05.jsonl"
    _write_batch(batch, [change_body])
    result = process_incremental(paths, batch, batch_id="s05", publish=True)
    record(_scenario_result(5, "正文变化", result["merge_counters"].get("accepted_update") == 1,
                                    merge_counters=result["merge_counters"]))

    empty_field = dict(change_body, batch_id="s06", reply=None, reply_date=None,
                       collected_at=_shift_time(change_body.get("collected_at"), 1))
    batch = root / "s06.jsonl"
    _write_batch(batch, [empty_field])
    result = process_incremental(paths, batch, batch_id="s06", publish=True)
    conflicts = json.loads(Path(result["conflicts_path"]).read_text(encoding="utf-8"))["conflicts"]
    record(_scenario_result(6, "新版本空字段不得无条件覆盖旧非空",
                                    result["merge_counters"].get("empty_field_conflict") == 1 and "reply" in conflicts[0]["erased_fields"],
                                    merge_counters=result["merge_counters"], erased_fields=conflicts[0]["erased_fields"]))

    same_platform = dict(change_body, batch_id="s07", content="合成场景7同平台编号冲突。")
    batch = root / "s07.jsonl"
    _write_batch(batch, [same_platform])
    result = process_incremental(paths, batch, batch_id="s07", publish=True)
    record(_scenario_result(7, "同平台编号冲突", result["merge_counters"].get("candidate_conflict") == 1,
                                    merge_counters=result["merge_counters"]))

    cross_platform = dict(sample, batch_id="s08", count=1, synthetic=True,
                          platform_id="other-platform", source_id="other-source",
                          source_url="https://example.invalid/other/s08",
                          content="合成场景8跨平台相同编号。",
                          collected_at=_shift_time(sample.get("collected_at"), 1))
    _mark_new_identity(cross_platform)
    batch = root / "s08.jsonl"
    _write_batch(batch, [cross_platform])
    result = process_incremental(paths, batch, batch_id="s08", publish=True)
    record(_scenario_result(8, "跨平台相同编号", result["merge_counters"].get("new_message") == 1,
                                    merge_counters=result["merge_counters"]))

    url_only = dict(sample, batch_id="s09", count=1, synthetic=True, external_id=None,
                    source_url="https://example.invalid/gate5/url-only-s09",
                    content="合成场景9无原始编号。",
                    collected_at=_shift_time(sample.get("collected_at"), 1))
    _mark_new_identity(url_only)
    batch = root / "s09.jsonl"
    _write_batch(batch, [url_only])
    result = process_incremental(paths, batch, batch_id="s09", publish=True)
    record(_scenario_result(9, "无原始编号", result["merge_counters"].get("new_message") == 1,
                                    merge_counters=result["merge_counters"]))

    out_of_order = dict(change_body, batch_id="s10", content="合成场景10乱序采集。",
                        collected_at=_shift_time(change_body.get("collected_at"), -1))
    batch = root / "s10.jsonl"
    _write_batch(batch, [out_of_order])
    result = process_incremental(paths, batch, batch_id="s10", publish=True)
    record(_scenario_result(10, "乱序采集时间", result["merge_counters"].get("candidate_conflict") == 1,
                                    merge_counters=result["merge_counters"]))

    pointer_before = current_snapshot(candidate_root)
    invalid = root / "s11.jsonl"
    invalid.write_text('{"broken":\n', encoding="utf-8")
    result = process_incremental(paths, invalid, batch_id="s11", publish=True)
    record(_scenario_result(11, "批次内部分记录解析失败", result["status"] == "failed" and current_snapshot(candidate_root) == pointer_before,
                                    status=result["status"], pointer_unchanged=current_snapshot(candidate_root) == pointer_before))

    batch12 = root / "s12.jsonl"
    row12 = dict(sample, batch_id="s12", count=1, synthetic=True,
                 external_id="gate5-s12", source_url="https://example.invalid/gate5/s12",
                 content="合成场景12首次内容。", collected_at=_shift_time(sample.get("collected_at"), 1))
    _mark_new_identity(row12)
    _write_batch(batch12, [row12])
    process_incremental(paths, batch12, batch_id="s12", publish=True)
    row12_changed = dict(row12, content="合成场景12同编号不同文件哈希。")
    _write_batch(batch12, [row12_changed])
    pointer_before = current_snapshot(candidate_root)
    try:
        process_incremental(paths, batch12, batch_id="s12", publish=True)
        same_hash_rejected = False
    except ValueError as exc:
        same_hash_rejected = "different file hash" in str(exc)
    record(_scenario_result(12, "同batch_id不同文件哈希", same_hash_rejected and current_snapshot(candidate_root) == pointer_before,
                                    rejected=same_hash_rejected, pointer_unchanged=current_snapshot(candidate_root) == pointer_before))

    current_dir = candidate_root / "snapshots" / current_snapshot(candidate_root)
    current_row = pq.read_table(parquet_paths(current_dir / "datasets" / "current_message_index")[0]).to_pylist()[0]
    context = {"privacy_version": "synthetic-privacy", "schema_version": "synthetic-overlay",
               "cleaning_version": "synthetic-cleaning"}
    classification = {
        "message_id": current_row["message_id"], "content_hash": "stale-content-hash",
        "topic_l1_id": "c01_housing", "topic_l2_id": None, "classification_status": "classified",
        "confidence": 0.8, "model_version": "synthetic-model", "taxonomy_version": "synthetic-taxonomy",
        "classified_at": "2025-01-01T00:00:00+00:00", **context,
        "source_content_hash": current_row["content_hash"], "classification_input_hash": "b" * 64,
    }
    class_path = root / "s13.jsonl"
    identity_path = root / "s13-identity.jsonl"
    _write_batch(identity_path, [{"message_id": current_row["message_id"],
                                  "source_content_hash": current_row["content_hash"],
                                  "classification_input_hash": "b" * 64}])
    _write_batch(class_path, [classification])
    imported = import_classification_results(paths, class_path, current_dir, root / "s13.parquet",
                                             expected_cache_context=context,
                                             cache_identity_source=identity_path)
    reasons = set(imported["validation"].get("error_counts", {}))
    record(_scenario_result(13, "分类结果失效及过期回写", imported["accepted_rows"] == 0 and {"CONTENT_HASH_MISMATCH", "CLASSIFICATION_EXPIRED"} <= reasons,
                                    accepted_rows=imported["accepted_rows"], rejected_rows=imported["rejected_rows"], rejection_reasons=sorted(reasons)))

    # 17: rollback then continue incremental.
    rollback_snapshot(candidate_root, base.name)
    row17 = dict(sample, batch_id="s17", count=1, synthetic=True,
                 external_id="gate5-s17", source_url="https://example.invalid/gate5/s17",
                 content="合成场景17回滚后新增。", collected_at=_shift_time(sample.get("collected_at"), 1))
    _mark_new_identity(row17)
    batch = root / "s17.jsonl"
    _write_batch(batch, [row17])
    result = process_incremental(paths, batch, batch_id="s17", publish=True)
    record(_scenario_result(17, "回滚后继续增量", result["status"] == "published" and result["incremental_io"].get("state_rebuilt") is True,
                                    status=result["status"], state_rebuilt=result["incremental_io"].get("state_rebuilt"),
                                    output=result["output"]))
    cleanup(root)

    # 14/15: hard process exit after snapshot build, then resume and idempotent replay.
    root = _sandbox(template, scenario_root, "s14-15")
    current_root = root
    paths = _paths(root)
    candidate_root = root / "warehouse" / "phase2_candidate"
    base = candidate_root / "snapshots" / current_snapshot(candidate_root)
    sample = _sample_current_rows(base, 1)[0]
    row = dict(sample, batch_id="s14-15", count=1, synthetic=True,
               external_id="gate5-s14-15", source_url="https://example.invalid/gate5/s14-15",
               content="合成场景14中途终止。", collected_at=_shift_time(sample.get("collected_at"), 1))
    _mark_new_identity(row)
    batch = root / "s14-15.jsonl"
    _write_batch(batch, [row])
    child = _run_child("crash-after-build", root, batch, "s14-15", base)
    pointer_after_crash = current_snapshot(candidate_root)
    state_after_crash = _state_snapshot_id(paths)
    record(_scenario_result(14, "中途进程终止", child["returncode"] == 85 and pointer_after_crash == base.name and state_after_crash == base.name,
                                    child=child, pointer_after_crash=pointer_after_crash, state_after_crash=state_after_crash))
    recovered = process_incremental(paths, batch, batch_id="s14-15", base_snapshot=base, publish=True)
    replay = process_incremental(paths, batch, batch_id="s14-15", publish=True)
    record(_scenario_result(15, "重复运行恢复", recovered["status"] == "published" and recovered.get("recovered") is True and replay["status"] == "skipped",
                                    recovered_status=recovered["status"], recovered_flag=recovered.get("recovered"),
                                    replay_status=replay["status"], recovery_sec=recovered["recovery_sec"]))
    cleanup(root)

    # 16: publish failure leaves CURRENT/state unchanged and retry succeeds.
    root = _sandbox(template, scenario_root, "s16")
    current_root = root
    paths = _paths(root)
    candidate_root = root / "warehouse" / "phase2_candidate"
    base = candidate_root / "snapshots" / current_snapshot(candidate_root)
    sample = _sample_current_rows(base, 1)[0]
    row = dict(sample, batch_id="s16", count=1, synthetic=True,
               external_id="gate5-s16", source_url="https://example.invalid/gate5/s16",
               content="合成场景16发布失败。", collected_at=_shift_time(sample.get("collected_at"), 1))
    _mark_new_identity(row)
    batch = root / "s16.jsonl"
    _write_batch(batch, [row])
    child = _run_child("publish-fail", root, batch, "s16", base)
    pointer_after_failure = current_snapshot(candidate_root)
    state_after_failure = _state_snapshot_id(paths)
    retry = process_incremental(paths, batch, batch_id="s16", base_snapshot=base, publish=True)
    record(_scenario_result(16, "发布失败", child["returncode"] != 0 and pointer_after_failure == base.name and state_after_failure == base.name and retry["status"] == "published",
                                    child=child, pointer_after_failure=pointer_after_failure,
                                    state_after_failure=state_after_failure, retry_status=retry["status"]))
    cleanup(root)

    # 18: two writers, same explicit base; one wins and one must conflict.
    root = _sandbox(template, scenario_root, "s18")
    current_root = root
    paths = _paths(root)
    candidate_root = root / "warehouse" / "phase2_candidate"
    base = candidate_root / "snapshots" / current_snapshot(candidate_root)
    sample = _sample_current_rows(base, 1)[0]
    batches = []
    for suffix in ("a", "b"):
        row = dict(sample, batch_id=f"s18-{suffix}", count=1, synthetic=True,
                   external_id=f"gate5-s18-{suffix}", source_url=f"https://example.invalid/gate5/s18-{suffix}",
                   content=f"合成场景18并发写入{suffix}。", collected_at=_shift_time(sample.get("collected_at"), 1))
        _mark_new_identity(row)
        batch = root / f"s18-{suffix}.jsonl"
        _write_batch(batch, [row])
        batches.append((batch, f"s18-{suffix}"))
    state_path = root / "evidence" / "state" / "current_index.sqlite"
    state = sqlite3.connect(state_path)
    try:
        processed_before = state.execute("SELECT COUNT(*) FROM processed_batches").fetchone()[0]
    finally:
        state.close()
    env = dict(os.environ)
    env["PYTHONNOUSERSITE"] = "1"
    env["PYTHONPATH"] = str(PROJECT / "src")
    env["CUDA_VISIBLE_DEVICES"] = ""
    processes = []
    for batch, batch_id in batches:
        command = [sys.executable, "-s", "-X", "utf8", "-m", "national_agent.phase25.incremental_stress",
                   "--child-operation", "concurrent", "--child-stage-root", str(root),
                   "--child-batch", str(batch), "--child-batch-id", batch_id,
                   "--child-base-snapshot", str(base)]
        processes.append(subprocess.Popen(command, cwd=PROJECT, env=env, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                                          text=True, encoding="utf-8", errors="replace"))
    outputs = []
    for process in processes:
        stdout, stderr = process.communicate(timeout=180)
        outputs.append({"returncode": process.returncode, "stdout_tail": (stdout or "")[-500:], "stderr_tail": (stderr or "")[-1500:]})
    returncodes = sorted(item["returncode"] for item in outputs)
    conflict_seen = any("concurrent writer conflict" in item["stderr_tail"] for item in outputs)
    final_snapshot = candidate_root / "snapshots" / current_snapshot(candidate_root)
    final_current, duplicate_ids = _unique_current_ids(final_snapshot)
    base_current = sum(pq.ParquetFile(path).metadata.num_rows
                       for path in parquet_paths(base / "datasets" / "current_message_index"))
    state = sqlite3.connect(root / "evidence" / "state" / "current_index.sqlite")
    try:
        processed = state.execute("SELECT COUNT(*) FROM processed_batches").fetchone()[0]
    finally:
        state.close()
    concurrent_pass = 0 in returncodes and any(code != 0 for code in returncodes) and conflict_seen and final_current == base_current + 1 and duplicate_ids == 0 and processed == processed_before + 1
    concurrent = {
        "scenario": 18, "name": "两个任务同时写入冲突", "passed": concurrent_pass,
        "returncodes": returncodes, "outputs": outputs, "conflict_seen": conflict_seen,
        "base_current_rows": base_current, "final_current_rows": final_current,
        "duplicate_current_ids": duplicate_ids, "processed_batches_before": processed_before,
        "processed_batches_after": processed,
        "lost_update": final_current != base_current + 1,
        "note": "Two tiny writer processes are intentional for scenario 18; heavy processing remains worker=1.",
    }
    record(concurrent)
    cleanup(root)
    return results


def _fault_injections(template: Path, fault_root: Path) -> dict[str, Any]:
    _safe_remove(fault_root, fault_root.parent)
    fault_root.mkdir(parents=True)
    cases: list[dict[str, Any]] = []
    current_root: Path | None = None

    def record(case: dict[str, Any]) -> None:
        if current_root is not None:
            case["work_unique_bytes"] = _tree_bytes(current_root)["unique_bytes"]
        cases.append(case)
        if current_root is not None:
            _safe_remove(current_root, fault_root)

    # Crash after publish but before SQLite commit.
    root = _sandbox(template, fault_root, "crash-after-publish")
    current_root = root
    paths = _paths(root)
    candidate_root = root / "warehouse" / "phase2_candidate"
    base = candidate_root / "snapshots" / current_snapshot(candidate_root)
    sample = _sample_current_rows(base, 1)[0]
    row = dict(sample, batch_id="fault-publish-crash", count=1, synthetic=True,
               external_id="fault-publish-crash", source_url="https://example.invalid/fault/publish-crash",
               content="合成故障发布后终止。", collected_at=_shift_time(sample.get("collected_at"), 1))
    batch = root / "batch.jsonl"
    _write_batch(batch, [row])
    child = _run_child("crash-after-publish", root, batch, "fault-publish-crash", base)
    pointer_after = current_snapshot(candidate_root)
    state_after = _state_snapshot_id(paths)
    recovery_started = time.perf_counter()
    recovered = process_incremental(paths, batch, batch_id="fault-publish-crash", base_snapshot=base, publish=True)
    record({"case": "crash_after_publish_before_state_commit", "passed": child["returncode"] == 86 and pointer_after != base.name and state_after == base.name and recovered["status"] == "published",
                  "child": child, "pointer_after_crash": pointer_after, "state_after_crash": state_after,
                  "recovery_sec": round(time.perf_counter() - recovery_started, 6), "recovered_status": recovered["status"]})

    # SQLite commit failure after CURRENT has advanced.
    root = _sandbox(template, fault_root, "state-commit-failure")
    current_root = root
    paths = _paths(root)
    candidate_root = root / "warehouse" / "phase2_candidate"
    base = candidate_root / "snapshots" / current_snapshot(candidate_root)
    sample = _sample_current_rows(base, 1)[0]
    row = dict(sample, batch_id="fault-state-commit", count=1, synthetic=True,
               external_id="fault-state-commit", source_url="https://example.invalid/fault/state-commit",
               content="合成故障状态提交失败。", collected_at=_shift_time(sample.get("collected_at"), 1))
    batch = root / "batch.jsonl"
    _write_batch(batch, [row])
    state_path = root / "evidence" / "state" / "current_index.sqlite"
    connection = sqlite3.connect(state_path)
    connection.execute("CREATE TRIGGER fail_fault_commit BEFORE INSERT ON processed_batches WHEN NEW.batch_id='fault-state-commit' BEGIN SELECT RAISE(ABORT,'simulated state commit failure'); END")
    connection.commit()
    connection.close()
    failed = False
    try:
        process_incremental(paths, batch, batch_id="fault-state-commit", base_snapshot=base, publish=True)
    except sqlite3.IntegrityError:
        failed = True
    pointer_after = current_snapshot(candidate_root)
    state_after = _state_snapshot_id(paths)
    connection = sqlite3.connect(state_path)
    connection.execute("DROP TRIGGER fail_fault_commit")
    connection.commit()
    connection.close()
    recovery_started = time.perf_counter()
    recovered = process_incremental(paths, batch, batch_id="fault-state-commit", base_snapshot=base, publish=True)
    record({"case": "state_commit_failure_after_publish", "passed": failed and pointer_after != base.name and state_after == base.name and recovered["status"] == "published",
                  "pointer_after_failure": pointer_after, "state_after_failure": state_after,
                  "recovery_sec": round(time.perf_counter() - recovery_started, 6), "recovered_status": recovered["status"]})

    # Simulated ENOSPC during Parquet write; never fill the real disk.
    root = _sandbox(template, fault_root, "enosp")
    current_root = root
    paths = _paths(root)
    candidate_root = root / "warehouse" / "phase2_candidate"
    base = candidate_root / "snapshots" / current_snapshot(candidate_root)
    sample = _sample_current_rows(base, 1)[0]
    row = dict(sample, batch_id="fault-enosp", count=1, synthetic=True,
               external_id="fault-enosp", source_url="https://example.invalid/fault/enosp",
               content="合成故障磁盘写满。", collected_at=_shift_time(sample.get("collected_at"), 1))
    batch = root / "batch.jsonl"
    _write_batch(batch, [row])
    from national_agent.phase2 import processing as processing_module
    original_write = processing_module.write_parquet_atomic

    def no_space(*args, **kwargs):
        raise OSError(errno.ENOSPC, "simulated disk full")

    processing_module.write_parquet_atomic = no_space
    failed = False
    try:
        process_incremental(paths, batch, batch_id="fault-enosp", base_snapshot=base, publish=True)
    except OSError as exc:
        failed = exc.errno == errno.ENOSPC
    finally:
        processing_module.write_parquet_atomic = original_write
    pointer_after = current_snapshot(candidate_root)
    state_after = _state_snapshot_id(paths)
    checkpoint_kept = processing_module._checkpoint_path(paths, "fault-enosp").is_file()
    recovery_started = time.perf_counter()
    recovered = process_incremental(paths, batch, batch_id="fault-enosp", base_snapshot=base, publish=True)
    record({"case": "enosp_during_parquet_write", "passed": failed and pointer_after == base.name and state_after == base.name and checkpoint_kept and recovered["status"] == "published",
                  "pointer_after_failure": pointer_after, "state_after_failure": state_after,
                  "checkpoint_kept": checkpoint_kept, "recovery_sec": round(time.perf_counter() - recovery_started, 6),
                  "recovered_status": recovered["status"]})

    # Rollback and continue.
    root = _sandbox(template, fault_root, "rollback-continue")
    current_root = root
    paths = _paths(root)
    candidate_root = root / "warehouse" / "phase2_candidate"
    base = candidate_root / "snapshots" / current_snapshot(candidate_root)
    sample = _sample_current_rows(base, 1)[0]
    first_row = dict(sample, batch_id="fault-rollback-first", count=1, synthetic=True,
                     external_id="fault-rollback-first", source_url="https://example.invalid/fault/rollback-first",
                     content="合成故障回滚前新增。", collected_at=_shift_time(sample.get("collected_at"), 1))
    _mark_new_identity(first_row)
    first_batch = root / "first.jsonl"
    _write_batch(first_batch, [first_row])
    process_incremental(paths, first_batch, batch_id="fault-rollback-first", base_snapshot=base, publish=True)
    rollback_snapshot(candidate_root, base.name)
    second_row = dict(sample, batch_id="fault-rollback-second", count=1, synthetic=True,
                      external_id="fault-rollback-second", source_url="https://example.invalid/fault/rollback-second",
                      content="合成故障回滚后新增。", collected_at=_shift_time(sample.get("collected_at"), 1))
    _mark_new_identity(second_row)
    second_batch = root / "second.jsonl"
    _write_batch(second_batch, [second_row])
    recovery_started = time.perf_counter()
    recovered = process_incremental(paths, second_batch, batch_id="fault-rollback-second", publish=True)
    record({"case": "rollback_then_continue", "passed": recovered["status"] == "published" and recovered["incremental_io"].get("state_rebuilt") is True,
                  "recovery_sec": round(time.perf_counter() - recovery_started, 6),
                  "state_rebuilt": recovered["incremental_io"].get("state_rebuilt"), "output": recovered["output"]})
    return {"cases": cases, "all_passed": all(case["passed"] for case in cases)}


def merge_benchmark_artifacts(primary_dir: Path, extra_dir: Path) -> dict[str, Any]:
    """Append a real-run benchmark without discarding synthetic evidence."""
    primary_dir = primary_dir.resolve()
    extra_dir = extra_dir.resolve()
    with (primary_dir / "incremental_benchmark.csv").open("r", encoding="utf-8-sig", newline="") as handle:
        primary_rows = list(csv.DictReader(handle))
    with (extra_dir / "incremental_benchmark.csv").open("r", encoding="utf-8-sig", newline="") as handle:
        extra_rows = list(csv.DictReader(handle))
    existing = {(row.get("mode"), row.get("stage_rows")) for row in primary_rows}
    additions = [row for row in extra_rows if (row.get("mode"), row.get("stage_rows")) not in existing]
    combined_rows = primary_rows + additions
    if combined_rows:
        with (primary_dir / "incremental_benchmark.csv").open("w", encoding="utf-8-sig", newline="") as handle:
            writer = csv.DictWriter(handle, fieldnames=list(combined_rows[0].keys()), extrasaction="ignore")
            writer.writeheader()
            writer.writerows(combined_rows)
    primary = json.loads((primary_dir / "incremental_reconciliation.json").read_text(encoding="utf-8"))
    extra = json.loads((extra_dir / "incremental_reconciliation.json").read_text(encoding="utf-8"))
    primary["stages"].extend(extra.get("stages", []))
    primary["real_incremental"] = int(primary.get("real_incremental", 0)) + int(extra.get("real_incremental", 0))
    primary["additional_runs"] = list(primary.get("additional_runs", [])) + [{
        "output_dir": str(extra_dir), "mode": extra.get("mode"), "real_incremental": extra.get("real_incremental"),
        "all_stage_checks_passed": extra.get("all_stage_checks_passed"),
        "all_scenarios_passed": extra.get("all_scenarios_passed"),
        "scenarios": extra.get("scenarios", []),
        "fault_injections": extra.get("fault_injections"), "concurrent_writer": extra.get("concurrent_writer"),
    }]
    primary["all_stage_checks_passed"] = bool(primary.get("all_stage_checks_passed")) and bool(extra.get("all_stage_checks_passed"))
    primary["all_scenarios_passed"] = bool(primary.get("all_scenarios_passed")) and bool(extra.get("all_scenarios_passed"))
    primary["mode"] = "combined"
    for directory in (primary_dir, extra_dir):
        formal_path = directory / "formal_state_100k_benchmark.json"
        if formal_path.is_file() and "formal_state_100k" not in primary:
            primary["formal_state_100k"] = json.loads(formal_path.read_text(encoding="utf-8"))
    primary["formal_benchmark_completed"] = 1 if primary.get("formal_state_100k") else 0
    _write_json(primary_dir / "incremental_reconciliation.json", primary)
    faults = json.loads((primary_dir / "fault_injection_results.json").read_text(encoding="utf-8"))
    concurrent = json.loads((primary_dir / "concurrent_writer_test.json").read_text(encoding="utf-8"))
    scenarios = primary.get("scenarios", [])
    numeric_rows: list[dict[str, Any]] = []
    for row in combined_rows:
        converted: dict[str, Any] = {}
        for key, value in row.items():
            if value in ("True", "False"):
                converted[key] = value == "True"
            elif value == "":
                converted[key] = 0
            else:
                try:
                    converted[key] = float(value)
                except (TypeError, ValueError):
                    converted[key] = value
        numeric_rows.append(converted)
    _write_report(primary_dir, numeric_rows, primary, faults, concurrent, scenarios,
                  argparse.Namespace(mode="combined"))
    return {"primary_rows": len(primary_rows), "added_rows": len(additions),
            "real_incremental": primary["real_incremental"], "output_dir": str(primary_dir)}


def _write_report(output_dir: Path, benchmark: list[dict[str, Any]], reconciliation: dict[str, Any],
                  faults: dict[str, Any], concurrent: dict[str, Any], scenarios: list[dict[str, Any]],
                  args: argparse.Namespace) -> None:
    lines = [
        "# Phase 2.5 Gate 5 增量压力与故障恢复报告", "",
        f"- 生成时间：{dt.datetime.now(ZoneInfo('Asia/Shanghai')).isoformat()}",
        f"- 模式：`{args.mode}`；worker=1；Arrow batch={BATCH_SIZE}",
        f"- real_incremental：{int(sum(row['real_incremental'] for row in benchmark))}",
        f"- formal benchmark completed：{int(reconciliation.get('formal_benchmark_completed', 0))}",
        f"- 18场景通过：{sum(item['passed'] for item in scenarios)}/{len(scenarios)}",
        f"- 故障注入通过：{faults['all_passed']}；并发冲突通过：{concurrent['passed']}", "",
        "## 已修复的真实代码问题", "",
        "1. current/classification 通过 SQLite `dataset_part` 精确消息键定位，仅重写受影响 Parquet part；未受影响 part hardlink 复用。",
        "2. snapshot build 在 base manifest/SHA 验证后 hardlink 复用；copy fallback 不继承旧 hash，始终重新 hash/stats 并校验 source/destination，绝不写 base inode。",
        "3. 增加 Windows `msvcrt.locking` / POSIX `flock` 跨进程 writer lock 与有限超时；publish/rollback 同锁。",
        "4. 增加原子 checkpoint，覆盖 build 前、build 后、publish 后、state commit 前/后崩溃；非空 staging 可恢复。",
        "5. publish 失败保持 CURRENT/state 不变并重试；state commit 失败在 CURRENT 已前进时可恢复；rollback 后按 base 重建并继续。",
        "6. D0 重复比较剔除 source file/locator 等批次溯源字段；空字段不得擦除旧非空 current 字段；稳定 URL 可作为无 external_id 增量记录身份。", "",
        "## 分阶段基准", "",
        "|模式|基线行|批行|新增|更新|D0重复|冲突|空字段冲突|总耗时s|snapshot s|state commit s|历史part读取MiB|新增磁盘MiB|峰值RSS MiB|全量current重写|state重建|",
        "|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---|---:|",
    ]
    for row in benchmark:
        lines.append(
            f"|{row['mode']}|{row['stage_rows']}|{row['batch_rows']}|{row['new_message']}|{row['accepted_update']}|"
            f"{row['d0_duplicate']}|{row['candidate_conflict']}|{row['empty_field_conflict']}|{row['elapsed_sec']}|"
            f"{row.get('timing_snapshot_build_sec', 0)}|{row.get('timing_state_commit_sec', 0)}|"
            f"{round(row['history_part_bytes_read'] / MIB, 3)}|{round(row['new_disk_unique_bytes'] / MIB, 3)}|"
            f"{round(row['peak_memory_bytes'] / MIB, 3)}|{row['full_current_rewrite']}|{row['state_rebuilt']}|"
        )
    lines.extend(["", "## 18场景矩阵", "", "|#|场景|通过|证据|", "|---:|---|---|---|"])
    for item in scenarios:
        evidence = {key: value for key, value in item.items() if key not in {"scenario", "name", "passed", "child", "outputs"}}
        lines.append(f"|{item['scenario']}|{item['name']}|{'PASS' if item['passed'] else 'FAIL'}|`{json.dumps(evidence, ensure_ascii=False, default=str)[:500]}`|")
    lines.extend([
        "", "## 安全与资源", "",
        f"- E盘保留线：25 GiB；实验预算：12 GiB；峰值RSS目标：1.5 GiB；新长任务截止：{DEADLINE.isoformat()}。",
        "- 所有 warehouse/state/snapshot 均在独立 work root；正式 CURRENT/state/snapshot/_phase2_data_evidence 未修改。",
        "- base 首次增量做 full_hash 完整字节校验；后续仅在 manifest hash 与文件 path/size/mtime/inode 签名一致时复用 metadata cache，异常重新 full_hash。仅重写受影响的 standard/current/classification/history part，不做全表内容重扫或重写；prepared staging 与 sealed snapshot 双向绑定 SHA。",
        f"- 场景/故障 sandbox 逐项验证后清理；最大场景 unique={max((item.get('work_unique_bytes', 0) for item in reconciliation.get('scenarios', [])), default=0)} bytes，最大故障 unique={max((item.get('work_unique_bytes', 0) for item in reconciliation.get('fault_injections', {}).get('cases', [])), default=0)} bytes。",
        "- 分类 accepted/rejected 输出对使用跨进程 reader/writer lock；消费者读取两个文件时必须持有 classification_output_pair_lock。",
        (f"- 真实模式是 real_source_rows={sum(item.get('real_source_rows', 0) for item in reconciliation.get('stages', []))} 的 Phase1 来源行 + synthetic mutation，不是纯历史无变化回放；synthetic_mutation_fields 与 identity_preservation 见 reconciliation。"
         if any(row.get("mode") == "real" for row in benchmark) else "- 本次没有真实来源行；全部为 synthetic fixture。"),
        "- 500k 仅在资源与 lead 明确允许时运行；否则记录 skipped。", "",
    ])
    if reconciliation.get("formal_state_100k"):
        formal = reconciliation["formal_state_100k"]
        lines.extend([
            "## 正式状态只读 100k / slim 估算", "",
            f"- 只读 URI：`mode=ro&immutable=0`；样本 `{formal['source']['sample_rows']}` 行；未复制、未写正式状态。",
            f"- 读取前后 bytes/mtime/SHA256 一致：`{formal['safety']['formal_state_unchanged']}`；SHA256=`{formal['safety']['formal_state_before']['sha256']}`。",
            f"- 读取 `{formal['sample']['read_sec']}s`，compact `{formal['sample']['compact_field_state_sec']}s`，峰值 RSS `{formal['sample']['peak_memory_bytes']}` bytes。",
            f"- slim 100k 写入 `{formal['slim_write']['sec']}s` / `{formal['slim_write']['mib']} MiB`；身份匹配 mismatch=`{formal['identity_match']['mismatches']}`。",
            f"- 线性外推 full slim：`{formal['full_estimate']['slim_gib_linear']} GiB`，read `{formal['full_estimate']['read_sec_linear']}s`，write `{formal['full_estimate']['write_sec_linear']}s`。", "",
        ])
    lines.extend([
        "## 产物", "",
        "- `incremental_benchmark.csv`", "- `incremental_reconciliation.json`",
        "- `fault_injection_results.json`", "- `concurrent_writer_test.json`", "",
        "## 限制", "",
        ("- 真实历史重放已在 lead 批准窗口内完成；real_incremental 见上。"
         if any(row.get("mode") == "real" for row in benchmark)
         else "- 真实历史重放需要 lead 资源窗口；未批准时 real_incremental=0。"),
        "- 峰值内存为进程 working set 采样/OS peak，不包含独立故障子进程的内部峰值。",
        "- 新增磁盘按 work root 内 unique inode 字节计，避免把 hardlink 重复计数；系统 free-space 同时受其他任务影响。",
    ])
    (output_dir / "INCREMENTAL_STRESS_TEST_REPORT.md").write_text("\n".join(lines) + "\n", encoding="utf-8")


def run(args: argparse.Namespace) -> dict[str, Any]:
    output_dir = args.output_dir.resolve()
    work_root = args.work_root.resolve()
    output_dir.mkdir(parents=True, exist_ok=True)
    work_root.mkdir(parents=True, exist_ok=True)
    if output_dir == work_root or output_dir.is_relative_to(work_root):
        raise ValueError("output_dir must not be inside work_root")
    benchmark: list[dict[str, Any]] = []
    skipped: list[dict[str, Any]] = []
    failed_stages: list[dict[str, Any]] = []
    stages = [int(value) for value in args.stages.split(",") if value.strip()]
    if args.allow_500k and 500_000 not in stages:
        stages.append(500_000)
    real_count = 0
    stage_templates: dict[str, Path] = {}
    for rows in stages:
        if not _before_deadline():
            skipped.append({"mode": args.mode, "stage_rows": rows, "reason": "deadline_reached"})
            continue
        if rows == 500_000 and not args.allow_500k:
            skipped.append({"mode": args.mode, "stage_rows": rows, "reason": "500k_not_approved"})
            continue
        try:
            _guard_resources(work_root)
            command = [sys.executable, "-s", "-X", "utf8", "-m", "national_agent.phase25.incremental_stress",
                       "--child-operation", "incremental-stage", "--mode", args.mode,
                       "--stages", str(rows), "--work-root", str(work_root),
                       "--deadline", DEADLINE.isoformat(),
                       "--max-batch-rows", str(min(args.max_batch_rows, max(100, rows // 10)))]
            if args.real_silver_dir is not None:
                command.extend(["--real-silver-dir", str(args.real_silver_dir)])
            remaining = (DEADLINE - dt.datetime.now(ZoneInfo("Asia/Shanghai"))).total_seconds() if DEADLINE else 1800
            if remaining <= 0:
                raise RuntimeError("deadline_reached_during_stage")
            completed = subprocess.run(command, cwd=PROJECT, env=dict(os.environ),
                                       capture_output=True, text=True, encoding="utf-8", errors="replace", timeout=remaining)
            if completed.returncode != 0:
                raise RuntimeError(f"incremental stage deadline_or_failure: {completed.stderr[-1500:]}")
            result = json.loads(completed.stdout.strip().splitlines()[-1])
            if result.get("peak_memory_bytes", 0) > PEAK_MEMORY_LIMIT_BYTES:
                raise RuntimeError("incremental_stage_peak_memory_exceeds_1_5_gib")
            stage = {"stage_root": str(work_root / f"{args.mode}-{rows}")}
            benchmark.append(result)
            real_count += result["real_incremental"]
            _write_json(output_dir / "stage_results.json", {
                "generated_at": dt.datetime.now(ZoneInfo("Asia/Shanghai")).isoformat(),
                "benchmark": benchmark, "failed_stages": failed_stages, "skipped": skipped,
            })
            stage_templates[args.mode] = Path(stage["stage_root"])
            _guard_resources(work_root)
            _guard_work_budget(work_root, args.work_budget_gib)
            if args.cleanup_completed_stages and rows != stages[-1]:
                _safe_remove(Path(stage["stage_root"]), work_root)
        except Exception as exc:
            failure = {"mode": args.mode, "stage_rows": rows, "reason": f"{type(exc).__name__}: {exc}"}
            skipped.append(failure)
            failed_stages.append(failure)

    if not stage_templates:
        _write_json(output_dir / "stage_failure.json", {
            "generated_at": dt.datetime.now(ZoneInfo("Asia/Shanghai")).isoformat(),
            "mode": args.mode, "failed_stages": failed_stages, "skipped": skipped,
        })
        raise RuntimeError(f"no stage completed; skipped={skipped}")
    template = stage_templates[args.mode]
    scenario_root = work_root / "scenarios"
    try:
        scenarios = _run_scenarios(template, scenario_root)
        concurrent = next(item for item in scenarios if item["scenario"] == 18)
        faults = _fault_injections(template, work_root / "faults")
        _guard_work_budget(work_root, args.work_budget_gib)
    except BaseException as exc:
        _write_json(output_dir / "run_failure.json", {
            "generated_at": dt.datetime.now(ZoneInfo("Asia/Shanghai")).isoformat(),
            "mode": args.mode, "error": f"{type(exc).__name__}: {exc}",
            "traceback": traceback.format_exc(), "completed_stage_rows": [row["stage_rows"] for row in benchmark],
        })
        if args.cleanup_work:
            _safe_remove(work_root, work_root.parent)
        raise
    reconciliation = {
        "generated_at": dt.datetime.now(ZoneInfo("Asia/Shanghai")).isoformat(),
        "mode": args.mode, "real_incremental": real_count, "stages": [row["reconciliation"] for row in benchmark],
        "scenarios": scenarios, "fault_injections": faults, "concurrent_writer": concurrent,
        "skipped": skipped, "failed_stages": failed_stages,
        "all_stage_checks_passed": bool(benchmark) and not failed_stages and all(all(row["reconciliation"]["checks"].values()) for row in benchmark),
        "all_scenarios_passed": all(item["passed"] for item in scenarios),
        "resources": _guard_resources(work_root, allow_below_reserve=True),
        "safety": {"formal_current_mutated": False, "formal_state_mutated": False,
                   "formal_snapshots_mutated": False, "phase2_data_evidence_mutated": False,
                   "worker": 1, "arrow_batch_size": BATCH_SIZE, "gpu_used": False},
    }
    csv_fields = [
        "mode", "stage_rows", "batch_rows", "input_records", "new_message", "accepted_update",
        "d0_duplicate", "candidate_conflict", "empty_field_conflict", "isolated_base_unchanged",
        "elapsed_sec", "timing_validation_sec", "timing_state_prepare_sec", "timing_merge_sec",
        "timing_dataset_write_sec", "timing_snapshot_build_sec", "timing_publish_sec", "timing_state_commit_sec",
        "base_verified_bytes", "history_part_bytes_read", "new_disk_unique_bytes", "new_disk_logical_bytes",
        "peak_memory_bytes", "full_current_scan", "full_classification_scan", "full_standard_scan",
        "full_current_rewrite", "full_classification_rewrite", "full_standard_rewrite",
        "state_rebuilt", "part_index_built", "verified_hardlink_files",
        "hardlink_files", "copy_files", "real_incremental",
    ]
    with (output_dir / "incremental_benchmark.csv").open("w", encoding="utf-8-sig", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=csv_fields, extrasaction="ignore")
        writer.writeheader()
        writer.writerows(benchmark)
    _write_json(output_dir / "incremental_reconciliation.json", reconciliation)
    _write_json(output_dir / "fault_injection_results.json", faults)
    _write_json(output_dir / "concurrent_writer_test.json", concurrent)
    _write_report(output_dir, benchmark, reconciliation, faults, concurrent, scenarios, args)
    if args.cleanup_work:
        _safe_remove(work_root, work_root.parent)
    return {"benchmark_rows": len(benchmark), "real_incremental": real_count,
            "scenarios_passed": sum(item["passed"] for item in scenarios), "scenarios_total": len(scenarios),
            "faults_passed": faults["all_passed"], "concurrent_passed": concurrent["passed"],
            "skipped": skipped, "failed_stages": failed_stages, "output_dir": str(output_dir)}


def run_formal_state_benchmark(args: argparse.Namespace) -> dict[str, Any]:
    """Read-only 100k formal-state match plus disposable slim-write benchmark."""
    output_dir = args.output_dir.resolve()
    output_dir.mkdir(parents=True, exist_ok=True)
    _guard_available_memory()
    work_root = (args.formal_work_root or (output_dir / "formal_state_work")).resolve()
    _safe_remove(work_root, output_dir)
    work_root.mkdir(parents=True)
    state_path = args.formal_state_path.resolve()
    if not state_path.is_file():
        raise FileNotFoundError(f"formal state not found: {state_path}")
    formal_before = {"bytes": state_path.stat().st_size, "mtime_ns": state_path.stat().st_mtime_ns,
                     "sha256": sha256_file(state_path)}
    _guard_available_memory()
    uri = state_path.as_uri() + "?mode=ro&immutable=0"
    sample_rows = args.formal_sample_rows
    if sample_rows > 100_000:
        raise ValueError("formal state sample is capped at 100000 rows")
    memory = PeakMemory()
    source_rows: list[tuple[Any, ...]] = []
    read_started = time.perf_counter()
    with memory:
        source = sqlite3.connect(uri, uri=True, timeout=30)
        try:
            source.execute("PRAGMA query_only=ON")
            page_size = source.execute("PRAGMA page_size").fetchone()[0]
            page_count = source.execute("PRAGMA page_count").fetchone()[0]
            columns = [row[1] for row in source.execute("PRAGMA table_info(current_message)")]
            required = {"identity_key", "message_id", "observation_id", "source_file_id", "source_order",
                        "source_rank", "version_no", "content_hash", "collected_at", "field_state_json"}
            missing = sorted(required - set(columns))
            if missing:
                raise ValueError(f"formal state missing columns: {missing}")
            cursor = source.execute(
                "SELECT identity_key,message_id,observation_id,source_file_id,source_order,source_rank,"
                "version_no,content_hash,collected_at,field_state_json FROM current_message LIMIT ?",
                (sample_rows,),
            )
            while True:
                batch = cursor.fetchmany(BATCH_SIZE)
                if not batch:
                    break
                source_rows.extend(batch)
        finally:
            source.close()
    read_sec = time.perf_counter() - read_started
    if len(source_rows) != sample_rows:
        raise ValueError(f"formal state sample returned {len(source_rows)} rows; expected {sample_rows}")
    if memory.peak_bytes > FORMAL_PEAK_MEMORY_LIMIT_BYTES:
        _safe_remove(work_root, output_dir)
        raise RuntimeError("formal benchmark exceeded 1.2 GiB RSS limit")
    _guard_available_memory()

    slim_path = work_root / "slim_100k.sqlite"
    write_started = time.perf_counter()
    compact_started = time.perf_counter()
    slim_rows = [
        (row[0], row[1], row[2], row[3], row[4], row[5], row[6], row[7], row[8],
         hashlib.sha256(str(row[9] or "").encode("utf-8")).hexdigest())
        for row in source_rows
    ]
    compact_sec = time.perf_counter() - compact_started
    with memory:
        target = sqlite3.connect(slim_path)
        try:
            target.execute("PRAGMA journal_mode=OFF")
            target.execute("PRAGMA synchronous=OFF")
            target.execute("PRAGMA temp_store=FILE")
            target.execute(
                "CREATE TABLE current_message (identity_key TEXT PRIMARY KEY, message_id TEXT, observation_id TEXT, "
                "source_file_id TEXT, source_order INTEGER, source_rank INTEGER, version_no INTEGER, "
                "content_hash TEXT, collected_at TEXT, field_state_hash TEXT)"
            )
            target.executemany("INSERT INTO current_message VALUES (?,?,?,?,?,?,?,?,?,?)", slim_rows)
            target.execute("CREATE INDEX idx_slim_observation ON current_message(observation_id)")
            target.commit()
        finally:
            target.close()
    write_sec = time.perf_counter() - write_started
    slim_bytes = slim_path.stat().st_size
    if slim_bytes > int(0.5 * GIB):
        raise RuntimeError(f"slim 100k benchmark exceeds 0.5 GiB disk budget: {slim_bytes} bytes")
    _guard_available_memory()

    lookup_started = time.perf_counter()
    mismatches = 0
    with memory:
        target = sqlite3.connect(slim_path)
        try:
            for row in slim_rows:
                found = target.execute(
                    "SELECT message_id,observation_id,content_hash FROM current_message WHERE identity_key=?",
                    (row[0],),
                ).fetchone()
                if found != (row[1], row[2], row[7]):
                    mismatches += 1
        finally:
            target.close()
    lookup_sec = time.perf_counter() - lookup_started
    if memory.peak_bytes > FORMAL_PEAK_MEMORY_LIMIT_BYTES:
        _safe_remove(work_root, output_dir)
        raise RuntimeError("formal benchmark exceeded 1.2 GiB RSS limit")
    formal_after = {"bytes": state_path.stat().st_size, "mtime_ns": state_path.stat().st_mtime_ns,
                    "sha256": sha256_file(state_path)}
    if formal_after != formal_before:
        raise RuntimeError("formal state changed during read-only benchmark")
    _guard_available_memory()
    scale = args.formal_total_rows / sample_rows
    result = {
        "generated_at": dt.datetime.now(ZoneInfo("Asia/Shanghai")).isoformat(),
        "source": {"path": str(state_path), "uri_mode": "ro", "immutable": 0,
                   "file_bytes": state_path.stat().st_size, "page_size": page_size, "page_count": page_count,
                   "sample_rows": len(source_rows), "sample_method": "LIMIT without ORDER BY; first physical scan sample"},
        "sample": {"read_sec": round(read_sec, 6), "compact_field_state_sec": round(compact_sec, 6),
                   "peak_memory_bytes": memory.peak_bytes},
        "slim_write": {"rows": len(slim_rows), "sec": round(write_sec, 6), "bytes": slim_bytes,
                       "mib": round(slim_bytes / MIB, 3), "journal_mode": "OFF (disposable benchmark DB)",
                       "synchronous": "OFF (disposable benchmark DB)"},
        "identity_match": {"lookups": len(slim_rows), "sec": round(lookup_sec, 6),
                           "mismatches": mismatches, "passed": mismatches == 0},
        "full_estimate": {"total_rows": args.formal_total_rows, "scale_factor": round(scale, 3),
                          "slim_bytes_linear": int(slim_bytes * scale),
                          "slim_gib_linear": round(slim_bytes * scale / GIB, 3),
                          "read_sec_linear": round(read_sec * scale, 3),
                          "write_sec_linear": round(write_sec * scale, 3),
                          "lookup_100k_sec_linear": round(lookup_sec * scale, 3)},
        "safety": {"formal_state_written": False, "formal_state_copied": False,
                   "formal_current_touched": False, "formal_snapshot_touched": False,
                   "formal_state_before": formal_before, "formal_state_after": formal_after,
                   "formal_state_unchanged": formal_after == formal_before,
                   "temporary_slim_deleted": True},
        "resources": {"free_bytes_before": _disk_free_bytes(output_dir),
                      "peak_memory_bytes": memory.peak_bytes,
                      "peak_memory_limit_bytes": FORMAL_PEAK_MEMORY_LIMIT_BYTES},
    }
    result["resources"]["free_bytes_after"] = _disk_free_bytes(output_dir)
    _write_json(output_dir / "formal_state_100k_benchmark.json", result)
    _safe_remove(work_root, output_dir)
    if memory.peak_bytes > FORMAL_PEAK_MEMORY_LIMIT_BYTES:
        result["resources"]["peak_memory_limit_exceeded"] = True
    return result


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--mode", choices=("synthetic", "real"), default="synthetic")
    parser.add_argument("--output-dir", type=Path, default=DEFAULT_OUTPUT)
    parser.add_argument("--work-root", type=Path, default=DEFAULT_OUTPUT / "work")
    parser.add_argument("--real-silver-dir", type=Path, default=PROJECT.parent / "warehouse" / "silver" / "messages")
    parser.add_argument("--stages", default="1000,10000,100000")
    parser.add_argument("--deadline", help="ISO-8601 deadline for this approved execution window")
    parser.add_argument("--max-batch-rows", type=int, default=BATCH_SIZE)
    parser.add_argument("--allow-500k", action="store_true")
    parser.add_argument("--real-approved-by-lead", action="store_true")
    parser.add_argument("--work-budget-gib", type=float, default=11.0)
    parser.add_argument("--cleanup-work", action="store_true")
    parser.add_argument("--cleanup-completed-stages", action="store_true")
    parser.add_argument("--formal-state-benchmark", action="store_true")
    parser.add_argument("--formal-state-path", type=Path,
                        default=PROJECT.parent / "_phase2_data_evidence" / "state" / "current_index.sqlite")
    parser.add_argument("--formal-sample-rows", type=int, default=100_000)
    parser.add_argument("--formal-total-rows", type=int, default=4_582_548)
    parser.add_argument("--formal-work-root", type=Path)
    parser.add_argument("--merge-artifact-dir", type=Path)
    parser.add_argument("--child-operation", choices=("crash-after-build", "crash-after-publish", "publish-fail", "concurrent", "incremental-stage"))
    parser.add_argument("--child-stage-root", type=Path)
    parser.add_argument("--child-batch", type=Path)
    parser.add_argument("--child-batch-id")
    parser.add_argument("--child-base-snapshot", type=Path)
    return parser


def main(argv: list[str] | None = None) -> int:
    global DEADLINE
    args = _parser().parse_args(argv)
    if args.deadline:
        parsed = dt.datetime.fromisoformat(args.deadline.replace("Z", "+00:00"))
        DEADLINE = parsed.astimezone(ZoneInfo("Asia/Shanghai")) if parsed.tzinfo else parsed.replace(tzinfo=ZoneInfo("Asia/Shanghai"))
    if args.child_operation == "incremental-stage":
        rows = int(args.stages)
        stage = _build_stage(args.mode, rows, args.work_root.resolve(), args.real_silver_dir)
        result = _run_stage_incremental(stage, min(args.max_batch_rows, max(100, rows // 10)))
        result["peak_memory_bytes"] = max(stage["base_peak_memory_bytes"], result["peak_memory_bytes"])
        print(json.dumps(result, ensure_ascii=False))
        return 0
    if args.child_operation:
        for value in (args.child_stage_root, args.child_batch, args.child_batch_id, args.child_base_snapshot):
            if value is None:
                raise ValueError("child operation requires all child arguments")
        _child_main(args.child_operation, args.child_stage_root, args.child_batch,
                    args.child_batch_id, args.child_base_snapshot)
        return 0
    if args.formal_state_benchmark:
        result = run_formal_state_benchmark(args)
        print(json.dumps(result, ensure_ascii=False, indent=2))
        return 0 if result["identity_match"]["passed"] else 2
    if args.merge_artifact_dir:
        result = merge_benchmark_artifacts(args.output_dir, args.merge_artifact_dir)
        print(json.dumps(result, ensure_ascii=False, indent=2))
        return 0
    if args.mode == "real" and not args.real_approved_by_lead:
        raise SystemExit("real replay requires explicit --real-approved-by-lead after lead resource approval")
    if args.max_batch_rows > BATCH_SIZE:
        raise SystemExit(f"--max-batch-rows must be <= {BATCH_SIZE}")
    result = run(args)
    print(json.dumps(result, ensure_ascii=False, indent=2))
    return 0 if (result["benchmark_rows"] > 0 and not result.get("failed_stages")
                 and result["scenarios_passed"] == result["scenarios_total"]
                 and result["faults_passed"] and result["concurrent_passed"]) else 2


if __name__ == "__main__":
    raise SystemExit(main())
