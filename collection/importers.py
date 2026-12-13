"""Streaming readers for authorized CSV/XLSX/JSONL/Parquet batches.

Row-level checkpoints make imports resumable without loss: the checkpoint is
keyed by the file SHA-256 and stores the number of fully processed rows. A
crashed import resumes at the next row; already-counted rows are never
double-committed because warehouse batch commits are idempotent by batch_id.
"""
from __future__ import annotations

import csv
import hashlib
import json
from dataclasses import dataclass, field
from datetime import datetime
from pathlib import Path
from typing import Any, Iterator, Mapping
from zoneinfo import ZoneInfo

from .models import ImportSourceSpec
from .normalize import canonicalize_row, parse_datetime, validate_canonical_record
from .privacy import scrub_record


def file_sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with Path(path).open("rb") as handle:
        for block in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(block)
    return digest.hexdigest()


def _read_csv(path: Path) -> Iterator[dict[str, Any]]:
    for encoding in ("utf-8-sig", "gbk"):
        try:
            with path.open("r", encoding=encoding, newline="") as handle:
                reader = csv.DictReader(handle)
                for row in reader:
                    yield dict(row)
            return
        except UnicodeDecodeError:
            continue


def _read_jsonl(path: Path) -> Iterator[dict[str, Any]]:
    with path.open("r", encoding="utf-8-sig") as handle:
        for line in handle:
            line = line.strip()
            if not line:
                continue
            yield json.loads(line)


def _read_xlsx(path: Path, sheet: str | None = None) -> Iterator[dict[str, Any]]:
    from openpyxl import load_workbook
    workbook = load_workbook(filename=path, read_only=True, data_only=True)
    try:
        worksheet = workbook[sheet] if sheet else workbook.worksheets[0]
        rows = worksheet.iter_rows(values_only=True)
        header = None
        for values in rows:
            if header is None:
                header = [str(value).strip() if value is not None else "" for value in values]
                continue
            if values is None or all(value is None for value in values):
                continue
            yield {header[i]: values[i] for i in range(min(len(header), len(values))) if header[i]}
    finally:
        workbook.close()


def _read_parquet(path: Path, chunk_size: int) -> Iterator[dict[str, Any]]:
    import pyarrow.parquet as pq
    handle = pq.ParquetFile(path)
    for batch in handle.iter_batches(batch_size=max(1, chunk_size)):
        for row in batch.to_pylist():
            yield row


def iter_rows(path: Path, chunk_size: int = 5000, sheet: str | None = None) -> Iterator[dict[str, Any]]:
    suffix = Path(path).suffix.lower()
    if suffix == ".csv":
        yield from _read_csv(Path(path))
    elif suffix in (".jsonl", ".ndjson"):
        yield from _read_jsonl(Path(path))
    elif suffix in (".xlsx", ".xlsm"):
        yield from _read_xlsx(Path(path), sheet)
    elif suffix == ".parquet":
        yield from _read_parquet(Path(path), chunk_size)
    else:
        raise ValueError(f"unsupported batch format: {suffix}")


@dataclass
class ImportFileResult:
    source_id: str
    path: str
    file_sha256: str
    records: list[dict[str, Any]] = field(default_factory=list)
    quarantine: list[dict[str, Any]] = field(default_factory=list)
    errors: list[dict[str, Any]] = field(default_factory=list)
    rows_done: int = 0
    privacy_filtered: int = 0
    interrupted: bool = False


def import_file(path: Path, spec: ImportSourceSpec, *, batch_id: str | None = None,
                collected_at: str | None = None, checkpoint: Mapping[str, Any] | None = None,
                chunk_size: int = 5000, sheet: str | None = None,
                row_offset: int = 0, abort_after_rows: int | None = None,
                fixed_overrides: Mapping[str, str] | None = None) -> ImportFileResult:
    """Import one file; returns valid records plus quarantine evidence.

    ``checkpoint`` streams are keyed ``file:<sha256>`` with ``rows_done``.
    The caller persists the returned ``rows_done`` after each committed chunk.
    """
    path = Path(path)
    sha = file_sha256(path)
    if batch_id is None:
        batch_id = f"batch-{sha[:16]}"
    if collected_at is None:
        collected_at = datetime.now(ZoneInfo("Asia/Shanghai")).isoformat()
    stream = dict((checkpoint or {}).get("streams", {}).get(f"file:{sha}", {}))
    skip = max(int(stream.get("rows_done", 0)), int(row_offset))
    fixed = dict(spec.fixed_fields)
    fixed.update(fixed_overrides or {})
    result = ImportFileResult(spec.source_id, str(path), sha)
    seen_ids: set[str] = set()
    processed = 0
    for index, row in enumerate(iter_rows(path, chunk_size=chunk_size, sheet=sheet)):
        if index < skip:
            continue
        if abort_after_rows is not None and processed >= abort_after_rows:
            result.interrupted = True
            break
        processed += 1
        result.rows_done = index + 1
        source_row = row
        if spec.id_strategy == "content_date":
            from .normalize import resolve_columns
            probe = resolve_columns(row, spec.field_map)
            stem = "|".join(str(probe.get(key) or "") for key in ("title", "content", "post_date"))
            digest = hashlib.sha256(stem.encode("utf-8")).hexdigest()[:24]
            source_row = {**row, "external_id": f"legacy:{digest}"}
        record, errors = canonicalize_row(
            source_row, source_id=spec.source_id, platform_id=spec.source_id,
            batch_id=batch_id, collected_at=collected_at, fixed=fixed,
            field_map=spec.field_map, synthetic=spec.synthetic,
            coverage=spec.batch_coverage, status=spec.batch_status,
            id_strategy=spec.id_strategy)
        if not errors:
            record, _hits = scrub_record(record)
            from .normalize import refresh_hashes
            refresh_hashes(record)
            if record.get("privacy_filtered"):
                result.privacy_filtered += 1
            if record["record_key"] in seen_ids:
                errors = ["DUPLICATE_EXTERNAL_ID"]
            elif validate_canonical_record(record):
                errors = validate_canonical_record(record)
        if errors:
            result.quarantine.append({
                "source_id": spec.source_id, "file_sha256": sha, "row_index": index,
                "codes": sorted(set(errors)), "content_retained": False,
            })
            continue
        seen_ids.add(record["record_key"])
        result.records.append(record)
    if not result.interrupted and result.rows_done < skip:
        result.rows_done = skip
    return result


def validate_batch_file(path: Path) -> dict[str, Any]:
    """Strict Task-8 batch validation; errors never echo cell values."""
    path = Path(path)
    sha = file_sha256(path)
    try:
        rows = list(iter_rows(path))
    except Exception as exc:
        return {"valid": False, "errors": [{"code": "READ_ERROR", "pointer": str(path)}],
                "warnings": [], "record_count": 0, "batch_id": None, "file_sha256": sha,
                "detail": type(exc).__name__}
    errors: list[dict[str, Any]] = []
    batch_ids: set[str] = set()
    declared: dict[str, tuple[int, str, str]] = {}
    seen: dict[str, int] = {}
    for index, row in enumerate(rows):
        try:
            batch_id = str(row.get("batch_id") or "")
            canonical, row_errors = canonicalize_row(
                row, source_id=str(row.get("source_id") or "unknown"),
                platform_id=str(row.get("platform_id") or "unknown"),
                batch_id=batch_id, collected_at=str(row.get("collected_at") or ""),
                coverage=str(row.get("coverage") or "unknown"),
                status=str(row.get("status") or "partial"),
                synthetic=bool(row.get("synthetic", False)))
            row_errors.extend(validate_canonical_record({**row, "sha256": row.get("sha256", canonical["sha256"])}))
        except Exception:
            row_errors = ["BAD_ROW"]
            canonical = {"record_key": f"bad:{index}", "batch_id": ""}
        if row_errors:
            errors.append({"code": row_errors[0], "pointer": f"line:{index + 1}"})
        key = canonical["record_key"]
        if key in seen:
            errors.append({"code": "DUPLICATE_RECORD", "pointer": f"line:{index + 1}",
                           "first_pointer": f"line:{seen[key] + 1}"})
        else:
            seen[key] = index
        batch_id = canonical["batch_id"]
        if batch_id:
            batch_ids.add(batch_id)
            signature = (int(row.get("count") or 1), canonical["coverage"], canonical["status"])
            if batch_id in declared and declared[batch_id] != signature:
                errors.append({"code": "BATCH_META_CONFLICT", "pointer": f"line:{index + 1}"})
            declared.setdefault(batch_id, signature)
    if not rows:
        errors.append({"code": "EMPTY_BATCH", "pointer": "file"})
    batch_id_out = batch_ids.pop() if len(batch_ids) == 1 else None
    return {
        "valid": not errors, "errors": errors, "warnings": [],
        "record_count": len(rows), "batch_id": batch_id_out,
        "file_sha256": sha,
        "batches": sorted(batch_ids | ({batch_id_out} if batch_id_out else set())),
    }
