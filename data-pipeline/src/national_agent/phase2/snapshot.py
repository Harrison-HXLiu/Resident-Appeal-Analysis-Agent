"""Immutable Phase 2 candidate snapshots with atomic publication and rollback.

The candidate tree is deliberately independent from Phase 1.  Builds are sealed
under ``snapshots/<snapshot_id>`` and become visible only after an atomic
``CURRENT`` pointer replacement.  No function in this module writes to Phase 1.
"""
from __future__ import annotations

import hashlib
import json
import os
import re
import shutil
import tempfile
import threading
import time
import uuid
from contextlib import contextmanager
from pathlib import Path
from typing import Any, Iterable, Iterator, Mapping, Sequence

import pyarrow as pa
import pyarrow.parquet as pq

from .runtime import parquet_paths, read_json, sha256_file, utc_now, write_json_atomic

DATASET_NAMES = (
    "standard_observations",
    "current_message_index",
    "classification_input",
    "history_versions",
)
SNAPSHOT_ID_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$")
POINTER_NAME = "CURRENT"
PROJECT_ROOT = Path(__file__).resolve().parents[4]
PHASE1_ROOTS = tuple((PROJECT_ROOT / path).resolve() for path in ("warehouse/gold", "warehouse/gold_api", "warehouse/releases"))


class SnapshotError(RuntimeError):
    """Raised when a candidate snapshot is invalid or cannot be published."""


_LOCK_STATE = threading.local()


def _lock_renew(descriptor: int) -> None:
    """Acquire one non-blocking OS lock, retrying only at the caller's boundary."""
    if os.name == "nt":
        import msvcrt

        os.lseek(descriptor, 0, os.SEEK_SET)
        try:
            msvcrt.locking(descriptor, msvcrt.LK_NBLCK, 1)
        except OSError:
            return False
        return True
    import fcntl

    try:
        fcntl.flock(descriptor, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except OSError:
        return False
    return True


def _lock_release(descriptor: int) -> None:
    if os.name == "nt":
        import msvcrt

        os.lseek(descriptor, 0, os.SEEK_SET)
        msvcrt.locking(descriptor, msvcrt.LK_UNLCK, 1)
    else:
        import fcntl

        fcntl.flock(descriptor, fcntl.LOCK_UN)


@contextmanager
def candidate_writer_lock(root: Path | str, *, timeout: float = 30.0) -> Iterator[Path]:
    """Hold the candidate root's cross-process writer lock.

    Windows uses ``msvcrt.locking`` and POSIX uses ``flock``.  The lock file is
    intentionally never unlinked: unlinking a locked inode would allow a second
    writer to lock a different path and defeat mutual exclusion.  Acquisition is
    re-entrant in one thread so ``process_incremental`` can call the atomic
    publish/rollback helpers while holding the same writer critical section.
    """
    if timeout < 0:
        raise ValueError("lock timeout must be nonnegative")
    candidate_root = Path(root).resolve()
    candidate_root.mkdir(parents=True, exist_ok=True)
    lock_path = candidate_root / ".phase2-writer.lock"
    active = getattr(_LOCK_STATE, "active", None)
    if active and active[0] == lock_path:
        depth = active[1] + 1
        _LOCK_STATE.active = (lock_path, depth)
        try:
            yield candidate_root
        finally:
            if depth == 1:
                _LOCK_STATE.active = None
            else:
                _LOCK_STATE.active = (lock_path, depth - 1)
        return

    descriptor = os.open(lock_path, os.O_RDWR | os.O_CREAT, 0o600)
    acquired = False
    try:
        if os.fstat(descriptor).st_size == 0:
            os.write(descriptor, b"\0")
        deadline = time.monotonic() + float(timeout)
        while True:
            if _lock_renew(descriptor):
                acquired = True
                break
            if time.monotonic() >= deadline:
                raise TimeoutError(f"timed out acquiring candidate writer lock: {lock_path}")
            time.sleep(0.05)
        _LOCK_STATE.active = (lock_path, 1)
        yield candidate_root
    finally:
        if acquired:
            _lock_release(descriptor)
        _LOCK_STATE.active = None
        os.close(descriptor)


def _canonical_json(value: Any) -> str:
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":"))


def _safe_snapshot_id(snapshot_id: str) -> str:
    if not isinstance(snapshot_id, str) or not SNAPSHOT_ID_RE.fullmatch(snapshot_id):
        raise SnapshotError(f"invalid snapshot_id: {snapshot_id!r}")
    return snapshot_id


def _ensure_candidate_root(path: Path | str) -> Path:
    root = Path(path).resolve()
    for phase1 in PHASE1_ROOTS:
        if root == phase1 or root.is_relative_to(phase1):
            raise SnapshotError(f"Phase 2 candidate must not write inside Phase 1: {root}")
    return root


def _snapshot_dir(root: Path, snapshot_id: str) -> Path:
    return root / "snapshots" / _safe_snapshot_id(snapshot_id)


def _relative_file(path: Path, root: Path) -> str:
    return path.relative_to(root).as_posix()


def _safe_relative_path(value: str) -> Path:
    path = Path(value)
    if path.is_absolute() or ".." in path.parts or "\\" in value:
        raise SnapshotError(f"unsafe snapshot path: {value!r}")
    return path


def _fsync_path(path: Path) -> None:
    with path.open("r+b") as handle:
        os.fsync(handle.fileno())


def _parquet_stats(path: Path) -> dict[str, Any]:
    parquet = pq.ParquetFile(path)
    metadata = parquet.metadata
    codecs: dict[str, int] = {}
    compressed = 0
    uncompressed = 0
    max_rows_per_group = 0
    for group_index in range(metadata.num_row_groups):
        group = metadata.row_group(group_index)
        max_rows_per_group = max(max_rows_per_group, group.num_rows)
        for column_index in range(group.num_columns):
            column = group.column(column_index)
            codec = str(column.compression)
            codecs[codec] = codecs.get(codec, 0) + 1
            compressed += int(column.total_compressed_size or 0)
            uncompressed += int(column.total_uncompressed_size or 0)
    return {
        "rows": int(metadata.num_rows),
        "row_groups": int(metadata.num_row_groups),
        "max_rows_per_row_group": int(max_rows_per_group),
        "compression": codecs,
        "column_bytes_compressed": int(compressed),
        "column_bytes_uncompressed": int(uncompressed),
    }


def _file_record(
    path: Path,
    snapshot_root: Path,
    *,
    known_sha256: str | None = None,
    known_stats: Mapping[str, Any] | None = None,
) -> dict[str, Any]:
    stats = dict(known_stats) if known_stats is not None else _parquet_stats(path)
    return {
        "path": _relative_file(path, snapshot_root),
        "bytes": path.stat().st_size,
        "sha256": known_sha256 or sha256_file(path),
        "rows": stats["rows"],
        "row_groups": stats["row_groups"],
        "max_rows_per_row_group": stats["max_rows_per_row_group"],
        "compression": stats["compression"],
        "column_bytes_compressed": stats["column_bytes_compressed"],
        "column_bytes_uncompressed": stats["column_bytes_uncompressed"],
    }


def _aggregate_hash(files: Sequence[Mapping[str, Any]]) -> str:
    material = [{"path": str(item["path"]), "sha256": str(item["sha256"])} for item in files]
    return hashlib.sha256(_canonical_json(material).encode("utf-8")).hexdigest()


def _partition_columns(relative_paths: Iterable[str]) -> list[str]:
    columns: set[str] = set()
    for value in relative_paths:
        for part in Path(value).parts[:-1]:
            if "=" in part:
                columns.add(part.split("=", 1)[0])
    return sorted(columns)


def _collect_directory(dataset: str, directory: Path) -> list[tuple[str, Path, Path]]:
    files = parquet_paths(directory)
    if not files:
        raise SnapshotError(f"dataset {dataset!r} has no parquet files: {directory}")
    return [(dataset, path, path.relative_to(directory)) for path in files]


def _partition_summary(records: Sequence[Mapping[str, Any]]) -> list[dict[str, Any]]:
    partitions: dict[str, dict[str, Any]] = {}
    for record in records:
        key = "/".join(part for part in Path(str(record["path"])).parts if "=" in part) or "__unpartitioned__"
        item = partitions.setdefault(key, {"partition": key, "files": 0, "rows": 0, "bytes": 0})
        item["files"] += 1
        item["rows"] += int(record["rows"])
        item["bytes"] += int(record["bytes"])
    return sorted(partitions.values(), key=lambda item: item["partition"])


def _collect_value(dataset: str, value: Any) -> list[tuple[str, Path, Path]]:
    if isinstance(value, (str, Path)):
        path = Path(value)
        if path.is_dir():
            return _collect_directory(dataset, path)
        if not path.is_file():
            raise SnapshotError(f"input file does not exist: {path}")
        return [(dataset, path, Path(path.name))]
    if isinstance(value, Sequence):
        result: list[tuple[str, Path, Path]] = []
        for item in value:
            result.extend(_collect_value(dataset, item))
        return result
    raise SnapshotError(f"unsupported input value for dataset {dataset!r}: {type(value).__name__}")


def _discover_inputs(
    input_paths: Mapping[str, Any] | Path | str | Sequence[Path] | None,
    input_dir: Path | str | None,
) -> tuple[dict[str, list[tuple[str, Path, Path]]], Path | None]:
    discovered: dict[str, list[tuple[str, Path, Path]]] = {}
    source_dir: Path | None = None
    if input_dir is not None:
        source_dir = Path(input_dir).resolve()
        if not source_dir.is_dir():
            raise SnapshotError(f"input_dir does not exist: {source_dir}")
        for dataset in DATASET_NAMES:
            directories = [path for path in source_dir.rglob(dataset) if path.is_dir()]
            if source_dir.name == dataset:
                directories = [source_dir]
            for directory in directories:
                discovered.setdefault(dataset, []).extend(_collect_directory(dataset, directory))
    elif isinstance(input_paths, (str, Path)):
        source_dir = Path(input_paths).resolve()
        if not source_dir.is_dir():
            raise SnapshotError(f"input_dir does not exist: {source_dir}")
        for dataset in DATASET_NAMES:
            directories = [path for path in source_dir.rglob(dataset) if path.is_dir()]
            if source_dir.name == dataset:
                directories = [source_dir]
            for directory in directories:
                discovered.setdefault(dataset, []).extend(_collect_directory(dataset, directory))
    elif isinstance(input_paths, Mapping):
        for dataset, value in input_paths.items():
            if dataset not in DATASET_NAMES:
                raise SnapshotError(f"unknown dataset name: {dataset!r}")
            discovered.setdefault(dataset, []).extend(_collect_value(dataset, value))
    elif input_paths is not None:
        for path in input_paths:
            path = Path(path)
            dataset = path.name if path.is_dir() else path.parent.name
            if dataset not in DATASET_NAMES:
                raise SnapshotError(f"cannot infer dataset for input file: {path}")
            discovered.setdefault(dataset, []).extend(_collect_value(dataset, path))
    if not discovered:
        raise SnapshotError("no candidate parquet datasets were found")
    for dataset, entries in list(discovered.items()):
        unique: list[tuple[str, Path, Path]] = []
        seen: set[Path] = set()
        for entry in entries:
            resolved = entry[1].resolve()
            if resolved not in seen:
                seen.add(resolved)
                unique.append(entry)
        discovered[dataset] = unique
    return discovered, source_dir


def _snapshot_id_from_manifest(manifest: Mapping[str, Any], datasets: Mapping[str, Sequence[Mapping[str, Any]]]) -> str:
    provided = manifest.get("snapshot_id")
    if provided:
        return _safe_snapshot_id(str(provided))
    material = {
        "datasets": {
            name: {"paths": dataset["paths"], "sha256": dataset["sha256"]}
            for name, dataset in sorted(datasets.items())
        },
        "manifest": {key: value for key, value in manifest.items() if key not in {"snapshot_id", "created_at"}},
    }
    digest = hashlib.sha256(_canonical_json(material).encode("utf-8")).hexdigest()
    return f"phase2-{digest[:20]}"


def _verify_snapshot_dir(
    snapshot_dir: Path,
    expected_snapshot_id: str | None = None,
    *,
    known_file_hashes: Mapping[str, str] | None = None,
) -> dict[str, Any]:
    manifest_path = snapshot_dir / "manifest.json"
    if not manifest_path.is_file():
        raise SnapshotError(f"snapshot manifest not found: {manifest_path}")
    manifest = read_json(manifest_path)
    if not isinstance(manifest, dict):
        raise SnapshotError("snapshot manifest must be a JSON object")
    snapshot_id = _safe_snapshot_id(str(manifest.get("snapshot_id", "")))
    if expected_snapshot_id is not None and snapshot_id != expected_snapshot_id:
        raise SnapshotError(f"snapshot_id mismatch: expected {expected_snapshot_id}, found {snapshot_id}")
    files = manifest.get("files")
    datasets = manifest.get("datasets")
    if not isinstance(files, list) or not isinstance(datasets, dict) or not datasets:
        raise SnapshotError("manifest requires files[] and datasets{}")
    expected_paths: set[str] = set()
    total_rows = 0
    total_bytes = 0
    dataset_results: dict[str, Any] = {}
    for record in files:
        if not isinstance(record, dict) or not record.get("path"):
            raise SnapshotError("manifest file entries require path")
        relative = str(record["path"])
        if relative in expected_paths:
            raise SnapshotError(f"duplicate manifest file path: {relative}")
        expected_paths.add(relative)
        path = snapshot_dir / _safe_relative_path(relative)
        if not path.is_file():
            raise SnapshotError(f"snapshot file missing: {relative}")
        if path.stat().st_size != record.get("bytes"):
            raise SnapshotError(f"snapshot file size mismatch: {relative}")
        expected_hash = record.get("sha256")
        if known_file_hashes is not None and relative in known_file_hashes:
            if known_file_hashes[relative] != expected_hash:
                raise SnapshotError(f"known snapshot file sha256 mismatch: {relative}")
        elif sha256_file(path) != expected_hash:
            raise SnapshotError(f"snapshot file sha256 mismatch: {relative}")
        stats = _parquet_stats(path)
        if stats["rows"] != record.get("rows"):
            raise SnapshotError(f"snapshot file row-count mismatch: {relative}")
        total_rows += int(record["rows"])
        total_bytes += int(record["bytes"])
    actual_paths = {
        _relative_file(path, snapshot_dir)
        for path in (snapshot_dir / "datasets").rglob("*.parquet")
        if path.is_file()
    }
    if actual_paths != expected_paths:
        missing = sorted(expected_paths - actual_paths)
        extra = sorted(actual_paths - expected_paths)
        raise SnapshotError(f"snapshot file set mismatch: missing={missing}, extra={extra}")
    for name, dataset in datasets.items():
        if name not in DATASET_NAMES or not isinstance(dataset, dict):
            raise SnapshotError(f"invalid dataset manifest: {name!r}")
        dataset_files = [record for record in files if str(record["path"]).startswith(f"datasets/{name}/")]
        rows = sum(int(record["rows"]) for record in dataset_files)
        size = sum(int(record["bytes"]) for record in dataset_files)
        if rows != dataset.get("rows") or size != dataset.get("bytes"):
            raise SnapshotError(f"dataset aggregate mismatch: {name}")
        if _aggregate_hash(dataset_files) != dataset.get("sha256"):
            raise SnapshotError(f"dataset aggregate hash mismatch: {name}")
        if [record["path"] for record in dataset_files] != dataset.get("paths"):
            raise SnapshotError(f"dataset path list mismatch: {name}")
        dataset_results[name] = {"rows": rows, "bytes": size, "files": len(dataset_files)}
    counts = manifest.get("counts", {})
    if counts.get("files") != len(files) or counts.get("total_rows") != total_rows or counts.get("total_bytes") != total_bytes:
        raise SnapshotError("manifest aggregate counts do not match sealed files")
    if counts.get("datasets") != len(datasets):
        raise SnapshotError("manifest dataset count mismatch")
    return {
        "valid": True,
        "snapshot_id": snapshot_id,
        "snapshot_dir": str(snapshot_dir),
        "manifest_path": str(manifest_path),
        "manifest_sha256": sha256_file(manifest_path),
        "counts": {"datasets": len(datasets), "files": len(files), "total_rows": total_rows, "total_bytes": total_bytes},
        "datasets": dataset_results,
    }


def verify_snapshot(root: Path | str, snapshot_id: str) -> dict[str, Any]:
    """Verify a sealed candidate snapshot without changing any pointer."""

    candidate_root = Path(root).resolve()
    snapshot_dir = _snapshot_dir(candidate_root, snapshot_id)
    if not snapshot_dir.is_dir():
        raise SnapshotError(f"snapshot does not exist: {snapshot_id}")
    return _verify_snapshot_dir(snapshot_dir, snapshot_id)


def build_candidate_snapshot(
    input_paths: Mapping[str, Any] | Path | str | Sequence[Path] | None = None,
    output_root: Path | str = "warehouse/phase2_candidate",
    manifest: Mapping[str, Any] | None = None,
    *,
    input_dir: Path | str | None = None,
    snapshot_id: str | None = None,
    reuse_from: Path | str | None = None,
    reuse_verification: Mapping[str, Any] | None = None,
    precomputed_file_hashes: Mapping[str, str] | None = None,
    hardlink_initial: bool = False,
) -> dict[str, Any]:
    """Seal processing Parquet into an independent candidate snapshot.

    ``input_dir`` may point at ``staging/<batch>`` or a dataset directory.  A
    mapping of dataset names to files/directories is also accepted.  The build
    never changes ``CURRENT``; call :func:`publish_snapshot` explicitly.

    When ``reuse_from`` names an already sealed snapshot, unchanged files are
    verified against that snapshot and then hard-linked into the new immutable
    snapshot.  New/rewritten files are hashed once.  A same-volume hardlink is
    never opened for writing; cross-volume/unsupported filesystems fall back to
    a verified copy.  ``reuse_verification`` may carry a verification just
    produced by the caller to avoid hashing the base twice in one operation.
    ``hardlink_initial`` is for disposable staging that is never modified after
    sealing; it still hashes and inspects every destination before publication.
    """

    candidate_root = _ensure_candidate_root(output_root)
    reuse_records: dict[str, Mapping[str, Any]] = {}
    if reuse_from is not None:
        reuse_dir = Path(reuse_from).resolve()
        if reuse_verification is None:
            reuse_verification = _verify_snapshot_dir(reuse_dir)
        if not reuse_verification.get("valid"):
            raise SnapshotError("reuse_from snapshot verification is not valid")
        if Path(str(reuse_verification.get("snapshot_dir", ""))).resolve() != reuse_dir:
            raise SnapshotError("reuse_verification does not match reuse_from")
        reuse_manifest = read_json(reuse_dir / "manifest.json", {})
        for record in reuse_manifest.get("files", []):
            if isinstance(record, dict) and record.get("path"):
                reuse_records[str(record["path"])] = record
    supplied_manifest = dict(manifest or {})
    if snapshot_id is not None:
        supplied_manifest["snapshot_id"] = _safe_snapshot_id(snapshot_id)
    discovered, source_dir = _discover_inputs(input_paths, input_dir)
    if manifest is None and source_dir is not None and (source_dir / "batch_manifest.json").is_file():
        staged_manifest = read_json(source_dir / "batch_manifest.json")
        if not isinstance(staged_manifest, dict):
            raise SnapshotError("staged batch_manifest.json must be a JSON object")
        supplied_manifest = {**staged_manifest, **supplied_manifest}
    if source_dir is not None and candidate_root == source_dir or source_dir is not None and candidate_root.is_relative_to(source_dir):
        raise SnapshotError("candidate output must not be inside the processing input directory")

    candidate_root.mkdir(parents=True, exist_ok=True)
    snapshots = candidate_root / "snapshots"
    snapshots.mkdir(parents=True, exist_ok=True)
    staging = Path(tempfile.mkdtemp(prefix=".staging-", dir=candidate_root))
    try:
        source_files: list[dict[str, Any]] = []
        dataset_manifests: dict[str, Any] = {}
        all_records: list[dict[str, Any]] = []
        sealed_records: dict[str, dict[str, Any]] = {}
        for dataset in DATASET_NAMES:
            entries = discovered.get(dataset, [])
            if not entries:
                continue
            dataset_dir = staging / "datasets" / dataset
            records: list[dict[str, Any]] = []
            destinations: set[Path] = set()
            for _, source_path, relative in entries:
                destination = dataset_dir / relative
                if destination in destinations:
                    raise SnapshotError(f"duplicate destination for dataset {dataset}: {relative}")
                destinations.add(destination)
                destination.parent.mkdir(parents=True, exist_ok=True)
                snapshot_relative = destination.relative_to(staging).as_posix()
                base_record = reuse_records.get(snapshot_relative)
                source_stat = source_path.stat()
                source_signature = (source_stat.st_size, source_stat.st_mtime_ns, source_stat.st_ino)
                reuse_method = "copy"
                known_hash: str | None = None
                known_stats: Mapping[str, Any] | None = None
                if reuse_from is not None:
                    try:
                        os.link(source_path, destination)
                        reuse_method = "hardlink"
                    except OSError:
                        shutil.copyfile(source_path, destination)
                        reuse_method = "copy"
                elif hardlink_initial:
                    try:
                        os.link(source_path, destination)
                        reuse_method = "hardlink"
                    except OSError:
                        shutil.copyfile(source_path, destination)
                        reuse_method = "copy"
                else:
                    shutil.copyfile(source_path, destination)
                if reuse_method == "copy":
                    _fsync_path(destination)
                destination_stat = destination.stat()
                expected_base_hash = str(base_record["sha256"]) if base_record is not None else None
                if reuse_method == "hardlink":
                    if not os.path.samefile(source_path, destination):
                        raise SnapshotError(f"hardlink verification failed: {source_path}")
                    if base_record is not None:
                        base_path = reuse_dir / _safe_relative_path(str(base_record["path"]))
                        if not base_path.is_file() or not os.path.samefile(base_path, destination):
                            # A rewritten part may reuse the same relative path;
                            # it must be treated as new content, not as the base.
                            base_record = None
                            expected_base_hash = None
                elif base_record is not None:
                    # Copy fallback never inherits trust or an expected hash from
                    # the base record.  Always hash/inspect the new destination;
                    # this is correct for both unchanged copies and same-path
                    # rewritten parts and cannot falsely reuse an old hash.
                    base_record = None
                    expected_base_hash = None
                if base_record is not None:
                    if destination_stat.st_size != base_record.get("bytes"):
                        raise SnapshotError(f"reused snapshot file size mismatch: {source_path}")
                    known_hash = expected_base_hash
                    known_stats = base_record
                    reuse_method = "verified_hardlink" if reuse_method == "hardlink" else "verified_copy"
                else:
                    if ((reuse_from is not None or hardlink_initial) and reuse_method == "hardlink"
                            and precomputed_file_hashes and snapshot_relative in precomputed_file_hashes):
                        known_hash = str(precomputed_file_hashes[snapshot_relative])
                    else:
                        known_hash = sha256_file(destination)
                    if reuse_from is not None and reuse_method == "copy":
                        source_hash = sha256_file(source_path)
                        if source_hash != known_hash:
                            raise SnapshotError(f"copy fallback sha256 mismatch: {source_path}")
                        reuse_method = "verified_copy"
                    known_stats = _parquet_stats(destination)
                    if hardlink_initial:
                        if reuse_method == "hardlink":
                            reuse_method = "verified_hardlink_initial"
                        elif reuse_method == "copy":
                            if sha256_file(source_path) != known_hash:
                                raise SnapshotError(f"initial copy sha256 mismatch: {source_path}")
                            reuse_method = "verified_copy_initial"
                    if expected_base_hash is not None and known_hash != expected_base_hash:
                        raise SnapshotError(f"rewritten snapshot file sha256 mismatch: {source_path}")
                after_stat = source_path.stat()
                if (after_stat.st_size, after_stat.st_mtime_ns, after_stat.st_ino) != source_signature:
                    raise SnapshotError(f"input changed while sealing: {source_path}")
                source_files.append({
                    "dataset": dataset,
                    "path": str(source_path.resolve()),
                    "bytes": destination_stat.st_size,
                    "sha256": known_hash,
                    "rows": int(known_stats["rows"]),
                    "reuse_method": reuse_method,
                })
                sealed_records[snapshot_relative] = _file_record(
                    destination,
                    staging,
                    known_sha256=known_hash,
                    known_stats=known_stats,
                )
            for destination in sorted(destinations):
                records.append(sealed_records[destination.relative_to(staging).as_posix()])
            records.sort(key=lambda item: item["path"])
            all_records.extend(records)
            dataset_manifests[dataset] = {
                "paths": [record["path"] for record in records],
                "files": len(records),
                "rows": sum(record["rows"] for record in records),
                "bytes": sum(record["bytes"] for record in records),
                "sha256": _aggregate_hash(records),
                "compression": sorted({codec for record in records for codec in record["compression"]}),
                "partition_columns": _partition_columns(record["path"] for record in records),
            }
        if not all_records:
            raise SnapshotError("no parquet files were copied into the candidate snapshot")
        snapshot_id = _snapshot_id_from_manifest(supplied_manifest, dataset_manifests)
        source = dict(supplied_manifest.get("source", {}))
        source.update({
            "input_dir": str(source_dir) if source_dir else None,
            "phase1_snapshot_id": supplied_manifest.get("phase1_snapshot_id") or supplied_manifest.get("source_snapshot_id") or source.get("phase1_snapshot_id") or source.get("source_snapshot_id"),
            "phase1_mutated": False,
            "input_files": source_files,
        })
        supplied_counts = supplied_manifest.get("counts") if isinstance(supplied_manifest.get("counts"), dict) else {}
        output_metadata = supplied_manifest.get("output")
        if output_metadata is None:
            output_metadata = {
                key: value for key, value in supplied_counts.items()
                if key not in {"datasets", "files", "total_rows", "total_bytes"}
            }
        sealed_manifest = {
            **supplied_manifest,
            "schema_version": "1.0.0",
            "snapshot_id": snapshot_id,
            "created_at": supplied_manifest.get("created_at") or utc_now(),
            "status": "candidate",
            "source": source,
            "datasets": dataset_manifests,
            "files": sorted(all_records, key=lambda item: item["path"]),
            "counts": {
                **supplied_counts,
                "datasets": len(dataset_manifests),
                "files": len(all_records),
                "total_rows": sum(record["rows"] for record in all_records),
                "total_bytes": sum(record["bytes"] for record in all_records),
            },
            "output": output_metadata,
        }
        write_json_atomic(staging / "manifest.json", sealed_manifest)
        known_file_hashes = {record["path"]: record["sha256"] for record in all_records}
        verification = _verify_snapshot_dir(staging, snapshot_id, known_file_hashes=known_file_hashes)
        target = _snapshot_dir(candidate_root, snapshot_id)
        if target.exists():
            existing = verify_snapshot(candidate_root, snapshot_id)
            existing_manifest = read_json(target / "manifest.json")
            comparable_new = {key: value for key, value in sealed_manifest.items() if key != "created_at"}
            comparable_existing = {key: value for key, value in existing_manifest.items() if key != "created_at"}
            if comparable_existing != comparable_new:
                raise SnapshotError(f"snapshot already exists with different content: {snapshot_id}")
            return {"snapshot_id": snapshot_id, "snapshot_dir": str(target), "manifest": existing_manifest, "verification": existing, "published": False}
        os.replace(staging, target)
        return {
            "snapshot_id": snapshot_id,
            "snapshot_dir": str(target),
            "manifest": sealed_manifest,
            "verification": _verify_snapshot_dir(target, snapshot_id, known_file_hashes=known_file_hashes),
            "published": False,
        }
    finally:
        if staging.exists():
            shutil.rmtree(staging, ignore_errors=True)


def _write_current_atomic(root: Path, snapshot_id: str) -> None:
    root.mkdir(parents=True, exist_ok=True)
    pointer = root / POINTER_NAME
    descriptor, temp_name = tempfile.mkstemp(prefix=".CURRENT.", suffix=".tmp", dir=root)
    try:
        with os.fdopen(descriptor, "w", encoding="utf-8", newline="\n") as handle:
            handle.write(f"snapshots/{_safe_snapshot_id(snapshot_id)}\n")
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(temp_name, pointer)
    except BaseException:
        try:
            os.unlink(temp_name)
        except FileNotFoundError:
            pass
        raise


def current_snapshot(root: Path | str) -> str | None:
    pointer = Path(root) / POINTER_NAME
    if not pointer.is_file():
        return None
    value = pointer.read_text(encoding="utf-8").strip()
    if not value.startswith("snapshots/"):
        raise SnapshotError("CURRENT pointer must reference snapshots/<snapshot_id>")
    snapshot_id = value.split("/", 1)[1]
    return _safe_snapshot_id(snapshot_id)


def publish_snapshot(root: Path | str, snapshot_id: str) -> dict[str, Any]:
    """Atomically publish a verified candidate; failures leave CURRENT unchanged."""

    candidate_root = _ensure_candidate_root(root)
    with candidate_writer_lock(candidate_root, timeout=30.0):
        verification = verify_snapshot(candidate_root, snapshot_id)
        previous = current_snapshot(candidate_root)
        _write_current_atomic(candidate_root, snapshot_id)
        return {
            "operation": "publish",
            "previous_snapshot_id": previous,
            "current_snapshot_id": snapshot_id,
            "published_at": utc_now(),
            "verification": verification,
        }


def rollback_snapshot(root: Path | str, snapshot_id: str) -> dict[str, Any]:
    """Atomically roll CURRENT back to a verified older candidate snapshot."""

    candidate_root = _ensure_candidate_root(root)
    with candidate_writer_lock(candidate_root, timeout=30.0):
        verification = verify_snapshot(candidate_root, snapshot_id)
        previous = current_snapshot(candidate_root)
        _write_current_atomic(candidate_root, snapshot_id)
        return {
            "operation": "rollback",
            "previous_snapshot_id": previous,
            "current_snapshot_id": snapshot_id,
            "rolled_back_at": utc_now(),
            "verification": verification,
        }


def build_storage_report(
    snapshot_dir: Path | str,
    output_json: Path | str | None = None,
    output_md: Path | str | None = None,
    *,
    batch_size: int = 50_000,
) -> dict[str, Any]:
    """Measure Parquet storage, compression, partitioning, small files, and batch memory."""

    directory = Path(snapshot_dir).resolve()
    manifest = read_json(directory / "manifest.json")
    if not isinstance(manifest, dict):
        raise SnapshotError("storage report requires a snapshot manifest")
    dataset_reports: dict[str, Any] = {}
    smallest: list[dict[str, Any]] = []
    for name, dataset in manifest["datasets"].items():
        records = [record for record in manifest["files"] if record["path"].startswith(f"datasets/{name}/")]
        codecs: dict[str, int] = {}
        row_groups = 0
        compressed_column_bytes = 0
        uncompressed_column_bytes = 0
        sample_rows = 0
        sample_nbytes = 0
        sample_file = None
        sample_record = max(records, key=lambda record: int(record["rows"])) if records else None
        for record in records:
            for codec, count in record["compression"].items():
                codecs[codec] = codecs.get(codec, 0) + count
            row_groups += record["row_groups"]
            compressed_column_bytes += record["column_bytes_compressed"]
            uncompressed_column_bytes += record["column_bytes_uncompressed"]
            smallest.append({"path": record["path"], "bytes": record["bytes"], "rows": record["rows"]})
        if sample_record is not None:
            parquet = pq.ParquetFile(directory / sample_record["path"])
            batch = next(parquet.iter_batches(batch_size=batch_size, use_threads=True), None)
            if batch is not None:
                sample_rows = batch.num_rows
                sample_nbytes = int(batch.nbytes)
                sample_file = sample_record["path"]
        size = sum(record["bytes"] for record in records)
        sizes = sorted(int(record["bytes"]) for record in records)
        partitions = _partition_summary(records)
        dataset_reports[name] = {
            "files": len(records),
            "rows": dataset["rows"],
            "bytes": size,
            "mib": round(size / (1024 * 1024), 3),
            "row_groups": row_groups,
            "compression": codecs,
            "column_bytes_compressed": compressed_column_bytes,
            "column_bytes_uncompressed": uncompressed_column_bytes,
            "compression_ratio": round(uncompressed_column_bytes / compressed_column_bytes, 3) if compressed_column_bytes else None,
            "partition_columns": dataset["partition_columns"],
            "partitioning_status": "hive_partitioned" if dataset["partition_columns"] else "unpartitioned",
            "partition_count": len(partitions),
            "partitions": partitions,
            "small_files_under_1mib": sum(record["bytes"] < 1024 * 1024 for record in records),
            "small_files_under_10mib": sum(record["bytes"] < 10 * 1024 * 1024 for record in records),
            "average_file_bytes": round(size / len(records), 3) if records else 0,
            "file_size_bytes": {
                "min": sizes[0] if sizes else 0,
                "p50": sizes[int((len(sizes) - 1) * 0.50)] if sizes else 0,
                "p95": sizes[int((len(sizes) - 1) * 0.95)] if sizes else 0,
                "max": sizes[-1] if sizes else 0,
            },
            "memory_read": {
                "batch_size": batch_size,
                "sample_batch_rows": sample_rows,
                "sample_batch_n_bytes": sample_nbytes,
                "estimated_batch_n_bytes": round(sample_nbytes * batch_size / sample_rows) if sample_rows else 0,
                "sample_file": sample_file,
                "method": "Arrow RecordBatch.nbytes for the first streamed batch of the largest Parquet file; excludes process RSS and Python object overhead.",
            },
        }
    total_bytes = manifest["counts"]["total_bytes"]
    source_files = manifest.get("source", {}).get("input_files", [])
    source_bytes = sum(int(item.get("bytes", 0)) for item in source_files)
    disk = shutil.disk_usage(directory)
    files_under_1mib = sum(item["small_files_under_1mib"] for item in dataset_reports.values())
    files_under_10mib = sum(item["small_files_under_10mib"] for item in dataset_reports.values())
    report = {
        "schema_version": "1.0.0",
        "snapshot_id": manifest["snapshot_id"],
        "generated_at": utc_now(),
        "totals": {
            "datasets": manifest["counts"]["datasets"],
            "files": manifest["counts"]["files"],
            "rows": manifest["counts"]["total_rows"],
            "files_under_1mib": files_under_1mib,
            "files_under_10mib": files_under_10mib,
            "pct_files_under_1mib": round(files_under_1mib / manifest["counts"]["files"] * 100, 3),
            "pct_files_under_10mib": round(files_under_10mib / manifest["counts"]["files"] * 100, 3),
            "row_groups": sum(item["row_groups"] for item in dataset_reports.values()),
            "bytes": total_bytes,
            "mib": round(total_bytes / (1024 * 1024), 3),
            "gib": round(total_bytes / (1024 * 1024 * 1024), 3),
            "source_bytes": source_bytes,
            "candidate_bytes": total_bytes,
            "byte_copy_fidelity": source_bytes == total_bytes,
            "disk": {
                "total_bytes": int(disk.total),
                "used_bytes": int(disk.used),
                "free_bytes": int(disk.free),
                "free_gib": round(disk.free / (1024 * 1024 * 1024), 3),
            },
        },
        "datasets": dataset_reports,
        "smallest_files": sorted(smallest, key=lambda item: item["bytes"])[:20],
        "recommendations": [
            "保持snapshot不可变；新批次写入staging，验证后原子切换CURRENT。",
            "current_message_index建议按quarter或source_platform分区，并在单分区内合并小文件。",
            "standard_observations与history_versions保留来源分区键，避免跨分区重复扫描。",
            "读取端使用Arrow streaming batch，不从4.5M级index一次性物化为Python dict。",
            "压缩保留zstd；定期比较压缩比、行组大小与查询选择性后再调整。",
        ],
    }
    if output_json is not None:
        write_json_atomic(Path(output_json), report)
    if output_md is not None:
        _write_storage_markdown(Path(output_md), report)
    return report


def _write_storage_markdown(path: Path, report: Mapping[str, Any]) -> None:
    lines = [
        "# Phase 2 Candidate 存储与读取报告",
        "",
        f"- snapshot：`{report['snapshot_id']}`",
        f"- 生成时间：`{report['generated_at']}`",
        f"- 总量：{report['totals']['rows']:,} 行，{report['totals']['files']} 文件，{report['totals']['mib']} MiB",
        f"- 源/候选字节：{report['totals']['source_bytes']:,} / {report['totals']['candidate_bytes']:,}；逐字节复制={report['totals']['byte_copy_fidelity']}",
        f"- 磁盘可用：{report['totals']['disk']['free_gib']} GiB / 总容量 {round(report['totals']['disk']['total_bytes'] / (1024 ** 3), 3)} GiB",
        f"- 小文件：<1MiB {report['totals']['files_under_1mib']:,}/{report['totals']['files']:,} ({report['totals']['pct_files_under_1mib']}%)；<10MiB {report['totals']['files_under_10mib']:,} ({report['totals']['pct_files_under_10mib']}%)",
        "",
        "## 数据集",
        "",
        "| 数据集 | 行数 | 文件 | MiB | 行组 | 压缩 | 分区状态 | 分区数 | <1MiB文件 | 50k batch估算 |",
        "|---|---:|---:|---:|---:|---|---|---:|---:|---:|",
    ]
    for name, item in report["datasets"].items():
        lines.append(
            f"| {name} | {item['rows']:,} | {item['files']} | {item['mib']} | {item['row_groups']} | "
            f"{','.join(item['compression']) or 'unknown'} | {item['partitioning_status']} | {item['partition_count']} | "
            f"{item['small_files_under_1mib']} | {item['memory_read']['estimated_batch_n_bytes']:,} bytes |"
        )
    lines.extend([
        "",
        "## 文件大小分布",
        "",
        "| 数据集 | min | p50 | p95 | max |",
        "|---|---:|---:|---:|---:|",
    ])
    for name, item in report["datasets"].items():
        distribution = item["file_size_bytes"]
        lines.append(f"| {name} | {distribution['min']:,} | {distribution['p50']:,} | {distribution['p95']:,} | {distribution['max']:,} |")
    lines.extend([
        "",
        "## 小文件",
        "",
        "以下为最小的最多20个文件；小于1MiB/10MiB的统计见JSON报告。",
        "",
    ])
    for item in report["smallest_files"][:10]:
        lines.append(f"- `{item['path']}`：{item['bytes']:,} bytes，{item['rows']:,} rows")
    lines.extend(["", "## 建议", ""])
    lines.extend(f"- {item}" for item in report["recommendations"])
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text("\n".join(lines) + "\n", encoding="utf-8")


def write_backup_restore_plan(path: Path | str, snapshot_id: str, candidate_root: Path | str) -> dict[str, Any]:
    """Write a candidate-only backup/restore runbook."""

    output = Path(path)
    root = Path(candidate_root)
    plan = {
        "schema_version": "1.0.0",
        "snapshot_id": _safe_snapshot_id(snapshot_id),
        "candidate_root": str(root.resolve()),
        "phase1_mutated": False,
        "created_at": utc_now(),
        "backup_objects": [
            "warehouse/phase2_candidate/snapshots/<snapshot_id>/",
            "warehouse/phase2_candidate/CURRENT",
            "_phase2_data_evidence/release/",
        ],
        "restore_steps": [
            "停止Phase2候选消费者，并记录当前CURRENT指向。",
            "将快照、CURRENT与release证据复制到新的候选根目录；不要覆盖Phase1。",
            "调用verify_snapshot(new_root, snapshot_id)校验文件集合、SHA-256、字节数与行数。",
            "核对DATA_RELEASE_MANIFEST.json中的manifest哈希与验证结果。",
            "调用publish_snapshot(new_root, snapshot_id)原子切换新根CURRENT。",
            "重启消费者并执行六项只读健康检查；异常时rollback_snapshot(new_root, previous_snapshot_id)。",
        ],
    }
    write_json_atomic(output, plan)
    output.with_suffix(".md").write_text(
        "\n".join([
            "# Phase 2 Candidate 备份与恢复方案",
            "",
            f"- 快照：`{snapshot_id}`",
            f"- 候选根：`{root.resolve()}`",
            "- 本方案只操作 Phase 2 candidate，不修改 Phase 1 gold/releases。",
            "",
            "## 备份对象",
            "",
            *[f"- `{item}`" for item in plan["backup_objects"]],
            "",
            "## Windows 备份示例",
            "",
            "```powershell",
            "robocopy warehouse\\phase2_candidate <backup>\\phase2_candidate /E /COPY:DAT /DCOPY:DAT /R:2 /W:1",
            "robocopy _phase2_data_evidence\\release <backup>\\release /E /COPY:DAT /DCOPY:DAT /R:2 /W:1",
            "```",
            "",
            "## 恢复步骤",
            "",
            *[f"{index}. {step}" for index, step in enumerate(plan["restore_steps"], 1)],
            "",
        ]),
        encoding="utf-8",
    )
    return plan


def build_data_release_manifest(
    candidate_root: Path | str,
    release_root: Path | str,
    *,
    storage_report: Path | str | None = None,
    backup_restore_plan: Path | str | None = None,
    phase1_snapshot_id: str | None = None,
    lock_timeout: float = 30.0,
) -> dict[str, Any]:
    """Bind the release manifest to one stable CURRENT under the writer lock."""
    root = _ensure_candidate_root(candidate_root)
    with candidate_writer_lock(root, timeout=lock_timeout):
        return _build_data_release_manifest_unlocked(
            root, release_root, storage_report=storage_report,
            backup_restore_plan=backup_restore_plan, phase1_snapshot_id=phase1_snapshot_id,
        )


def _build_data_release_manifest_unlocked(
    candidate_root: Path | str,
    release_root: Path | str,
    *,
    storage_report: Path | str | None,
    backup_restore_plan: Path | str | None,
    phase1_snapshot_id: str | None,
) -> dict[str, Any]:
    root = _ensure_candidate_root(candidate_root)
    releases = _ensure_candidate_root(release_root)
    snapshot_id = current_snapshot(root)
    if snapshot_id is None:
        raise SnapshotError("CURRENT pointer is missing")
    verification = verify_snapshot(root, snapshot_id)
    snapshot_dir = _snapshot_dir(root, snapshot_id)
    manifest_path = snapshot_dir / "manifest.json"
    result = {
        "schema_version": "1.0.0",
        "release_id": f"phase2-candidate-{snapshot_id}",
        "status": "candidate",
        "created_at": utc_now(),
        "data_snapshot_id": snapshot_id,
        "phase1_snapshot_id": phase1_snapshot_id,
        "candidate_root": str(root),
        "current_pointer": f"snapshots/{snapshot_id}",
        "snapshot_manifest": {
            "path": str(manifest_path),
            "sha256": sha256_file(manifest_path),
            "bytes": manifest_path.stat().st_size,
        },
        "verification": verification,
        "datasets": verification["datasets"],
        "counts": verification["counts"],
        "phase1_mutated": False,
        "raw_data_scanned": False,
        "llm_called": False,
        "storage_report": _evidence_reference(storage_report),
        "backup_restore_plan": _evidence_reference(backup_restore_plan),
    }
    output = releases / "DATA_RELEASE_MANIFEST.json"
    write_json_atomic(output, result)
    return result


def _evidence_reference(path: Path | str | None) -> dict[str, Any] | None:
    if path is None:
        return None
    value = Path(path)
    if not value.is_file():
        raise SnapshotError(f"evidence file not found: {value}")
    return {"path": str(value.resolve()), "bytes": value.stat().st_size, "sha256": sha256_file(value)}


__all__ = [
    "DATASET_NAMES",
    "SnapshotError",
    "build_candidate_snapshot",
    "candidate_writer_lock",
    "build_data_release_manifest",
    "build_storage_report",
    "current_snapshot",
    "publish_snapshot",
    "rollback_snapshot",
    "verify_snapshot",
    "write_backup_restore_plan",
]
