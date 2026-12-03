"""Shared deterministic runtime helpers for the Phase 2 data module.

This module deliberately has no AI, network, GPU, or Phase 1 mutation dependencies.
"""
from __future__ import annotations

import datetime as dt
import hashlib
import json
import os
import tempfile
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Iterable, Iterator

import pyarrow as pa
import pyarrow.parquet as pq


def utc_now() -> str:
    return dt.datetime.now(dt.timezone.utc).isoformat()


def sha256_file(path: Path, chunk_size: int = 1024 * 1024) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        while True:
            chunk = handle.read(chunk_size)
            if not chunk:
                break
            digest.update(chunk)
    return digest.hexdigest()


def read_json(path: Path, default: Any = None) -> Any:
    if not path.is_file():
        return default
    with path.open("r", encoding="utf-8") as handle:
        return json.load(handle)


def write_json_atomic(path: Path, value: Any) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    descriptor, temp_name = tempfile.mkstemp(prefix=f".{path.name}.", suffix=".tmp", dir=path.parent)
    try:
        with os.fdopen(descriptor, "w", encoding="utf-8", newline="\n") as handle:
            json.dump(value, handle, ensure_ascii=False, indent=2, sort_keys=True)
            handle.write("\n")
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(temp_name, path)
    except BaseException:
        try:
            os.unlink(temp_name)
        except FileNotFoundError:
            pass
        raise


def write_parquet_atomic(path: Path, table: pa.Table, compression: str = "zstd") -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    descriptor, temp_name = tempfile.mkstemp(prefix=f".{path.name}.", suffix=".tmp", dir=path.parent)
    os.close(descriptor)
    temp_path = Path(temp_name)
    try:
        pq.write_table(table, temp_path, compression=compression)
        with temp_path.open("r+b") as handle:
            os.fsync(handle.fileno())
        os.replace(temp_path, path)
    except BaseException:
        try:
            temp_path.unlink()
        except FileNotFoundError:
            pass
        raise


def iter_parquet_batches(
    paths: Iterable[Path], *, columns: list[str] | None = None, batch_size: int = 50_000
) -> Iterator[pa.RecordBatch]:
    for path in sorted(paths):
        parquet = pq.ParquetFile(path)
        if columns is not None:
            missing = [name for name in columns if name not in parquet.schema_arrow.names]
            if missing:
                raise ValueError(f"Parquet schema missing {missing}: {path}")
        for batch in parquet.iter_batches(batch_size=batch_size, columns=columns, use_threads=True):
            yield batch


def rows_as_dicts(batch: pa.RecordBatch) -> Iterator[dict[str, Any]]:
    for row in batch.to_pylist():
        yield row


def parquet_paths(directory: Path) -> list[Path]:
    if not directory.exists():
        return []
    return sorted(path for path in directory.rglob("*.parquet") if path.is_file())


def parquet_rows_and_bytes(paths: Iterable[Path]) -> tuple[int, int]:
    rows = 0
    total_bytes = 0
    for path in paths:
        metadata = pq.ParquetFile(path).metadata
        rows += metadata.num_rows
        total_bytes += path.stat().st_size
    return rows, total_bytes


def file_inventory(paths: Iterable[Path], root: Path) -> list[dict[str, Any]]:
    result: list[dict[str, Any]] = []
    for path in sorted(paths):
        if not path.is_file():
            continue
        metadata = pq.ParquetFile(path).metadata if path.suffix.lower() == ".parquet" else None
        result.append(
            {
                "path": path.relative_to(root).as_posix() if path.is_relative_to(root) else str(path),
                "bytes": path.stat().st_size,
                "sha256": sha256_file(path),
                "rows": metadata.num_rows if metadata is not None else None,
            }
        )
    return result


@dataclass(frozen=True)
class Phase2Paths:
    project_root: Path
    warehouse: Path
    evidence: Path
    phase1_warehouse: Path
    config: Path

    @classmethod
    def from_args(cls, project_root: Path, warehouse: Path | None = None, evidence: Path | None = None,
                  config: Path | None = None) -> "Phase2Paths":
        root = project_root.resolve()
        warehouse_path = (warehouse or root / "warehouse").resolve()
        evidence_path = (evidence or root / "_phase2_data_evidence").resolve()
        protected_roots = [
            (root / name).resolve()
            for name in ("data", "__MACOSX", "_phase0_audit", "_phase1_evidence", "_upstream", "national-agent")
        ] + [Path(__file__).resolve().parents[3]]
        default_warehouse = (root / "warehouse").resolve()
        for label, target in (("warehouse", warehouse_path), ("evidence", evidence_path)):
            if any(target == protected or target.is_relative_to(protected) for protected in protected_roots):
                raise ValueError(f"Phase 2 {label} must not enter protected data/evidence/code paths: {target}")
            if target.is_relative_to(default_warehouse) and target != default_warehouse:
                raise ValueError(f"Phase 2 {label} must not reuse a Phase 1 warehouse subdirectory: {target}")
        if evidence_path.is_relative_to(warehouse_path) or warehouse_path.is_relative_to(evidence_path):
            raise ValueError("Phase 2 warehouse and evidence directories must be separate")
        config_candidates = [root / "configs" / "rads_v1.json", root / "national-agent" / "configs" / "rads_v1.json", Path(__file__).resolve().parents[3] / "configs" / "rads_v1.json"]
        default_config = next((item for item in config_candidates if item.is_file()), config_candidates[0])
        return cls(
            project_root=root,
            warehouse=warehouse_path,
            evidence=evidence_path,
            phase1_warehouse=default_warehouse,
            config=(config or default_config).resolve(),
        )

    @property
    def candidate_root(self) -> Path:
        return self.warehouse / "phase2_candidate"

    @property
    def release_root(self) -> Path:
        """Candidate snapshot/pointer root; Phase 1 releases remain untouched."""
        return self.candidate_root

    @property
    def state_dir(self) -> Path:
        return self.evidence / "state"

    @property
    def runs_dir(self) -> Path:
        return self.evidence / "runs"


def ensure_phase2_dirs(paths: Phase2Paths) -> None:
    for directory in (paths.evidence, paths.state_dir, paths.runs_dir, paths.candidate_root, paths.release_root):
        directory.mkdir(parents=True, exist_ok=True)


def error_result(command: str, error: BaseException) -> dict[str, Any]:
    """Return a PII-safe structured error; messages never include record content."""
    return {
        "command": command,
        "status": "failed",
        "error_type": type(error).__name__,
        "error": str(error)[:1000],
        "finished_at": utc_now(),
    }
