"""Phase-2 Task-8 batch and classification handoff contracts (offline only).

No scheduling, network calls, model execution, or production database writes.
Canonical ingest names follow Task 8; legacy Phase-1/early-Phase-2 names are
accepted as aliases but canonical outputs use the new names.
"""
from __future__ import annotations

import datetime as dt
import hashlib
import json
import math
import os
import re
import sqlite3
import tempfile
from collections import Counter, defaultdict
from pathlib import Path
from typing import Any, Callable, Iterable, Mapping, Sequence
from urllib.parse import urlparse

SCHEMA_VERSION = "phase2-handoff-v2"
CLASSIFICATION_SCHEMA_VERSION = "phase2-classification-v3"
DEFAULT_MAX_AGE_DAYS = 90
SHA256_RE = re.compile(r"^[0-9a-fA-F]{64}$")

INGEST_CANONICAL_FIELDS = (
    "source_id", "platform_id", "external_id", "source_url", "province", "city", "city_code",
    "post_date", "title", "content", "reply_date", "reply", "dept", "ctype_raw",
    "collected_at", "batch_id", "coverage", "status", "count", "synthetic",
)
INGEST_REQUIRED_FIELDS = INGEST_CANONICAL_FIELDS
INGEST_NULLABLE_FIELDS = ("reply_date", "reply", "dept", "ctype_raw")
INGEST_OPTIONAL_FIELDS = (
    "district", "topic_l1", "topic_l2", "sha256", "record_id", "message_id",
    "content_hash", "version_no", "identity_key",
)
INGEST_FIELDS = INGEST_CANONICAL_FIELDS + INGEST_OPTIONAL_FIELDS
INGEST_STATUSES = {"success", "partial", "failed", "blocked"}
INGEST_COVERAGES = {"complete", "partial", "unknown", "blocked"}
INGEST_ALIASES = {
    "source": "source_id", "platform": "platform_id", "url": "source_url",
    "message_time": "post_date", "text": "content", "reply_text": "reply",
    "department": "dept", "category": "ctype_raw", "internal_city_id": "city_code",
}

CLASSIFICATION_CANONICAL_FIELDS = (
    "message_id", "content_hash", "topic_l1_id", "topic_l2_id", "classification_status",
    "confidence", "model_version", "taxonomy_version", "classified_at",
)
CLASSIFICATION_REQUIRED_FIELDS = CLASSIFICATION_CANONICAL_FIELDS
CLASSIFICATION_CACHE_FIELDS = (
    "source_content_hash", "classification_input_hash", "privacy_version",
    "schema_version", "cleaning_version",
)
CLASSIFICATION_GLOBAL_CACHE_FIELDS = ("privacy_version", "schema_version", "cleaning_version")
CLASSIFICATION_MESSAGE_CACHE_FIELDS = ("source_content_hash", "classification_input_hash")
_STRICT_CACHE_IDENTITY = object()
CLASSIFICATION_OUTPUT_FIELDS = CLASSIFICATION_CANONICAL_FIELDS + ("classification_run_id",) + CLASSIFICATION_CACHE_FIELDS


def classification_output_schema():
    """Fixed safe output schema; raw input columns can never leak into Parquet."""
    import pyarrow as pa
    return pa.schema([
        pa.field("message_id", pa.string()), pa.field("content_hash", pa.string()),
        pa.field("topic_l1_id", pa.string()), pa.field("topic_l2_id", pa.string()),
        pa.field("classification_status", pa.string()), pa.field("confidence", pa.float64()),
        pa.field("model_version", pa.string()), pa.field("taxonomy_version", pa.string()),
        pa.field("classified_at", pa.string()), pa.field("classification_run_id", pa.string()),
        pa.field("source_content_hash", pa.string()), pa.field("classification_input_hash", pa.string()),
        pa.field("privacy_version", pa.string()), pa.field("schema_version", pa.string()),
        pa.field("cleaning_version", pa.string()),
    ])

CLASSIFICATION_STATUSES = {"classified", "unclassified", "needs_review", "weak_labeled", "approved_gold"}
CLASSIFICATION_OPTIONAL_FIELDS = (
    "record_id", "label_id", "label_name", "score", "score_type", "threshold",
    "review_status", "backend", "reason", "classification_run_id", "weak_label_only", "is_gold",
)


def _json_default(value: Any) -> Any:
    if isinstance(value, (dt.datetime, dt.date)):
        return value.isoformat()
    if isinstance(value, Path):
        return str(value)
    if isinstance(value, bytes):
        return value.decode("utf-8")
    raise TypeError(f"not JSON serializable: {type(value).__name__}")


def _canonical_json(value: Any) -> str:
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":"), default=_json_default)


def compute_record_sha256(row: Mapping[str, Any]) -> str:
    """Optional record fingerprint over canonical content fields, excluding itself.

    File-level provenance is always validate_batch()['file_sha256']; the two
    hashes must not be confused. New Task-8 batches may omit record sha256.
    """
    fields = ("source_id", "platform_id", "external_id", "source_url", "province", "city", "city_code",
              "post_date", "title", "content", "reply_date", "reply", "dept", "ctype_raw")
    payload = {field: row.get(field) for field in fields}
    return hashlib.sha256(_canonical_json(payload).encode("utf-8")).hexdigest()


def file_sha256(path: str | Path) -> str:
    digest = hashlib.sha256()
    with Path(path).open("rb") as handle:
        for chunk in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def _parse_time(value: Any, *, require_timezone: bool = False) -> dt.datetime:
    if isinstance(value, dt.datetime):
        result = value
    elif isinstance(value, dt.date):
        result = dt.datetime.combine(value, dt.time())
    elif isinstance(value, str) and value.strip():
        text = value.strip()
        if text.endswith("Z"):
            text = text[:-1] + "+00:00"
        result = dt.datetime.fromisoformat(text)
    else:
        raise ValueError("missing or non-text timestamp")
    if require_timezone and (result.tzinfo is None or result.utcoffset() is None):
        raise ValueError("timestamp must include a timezone")
    if result.tzinfo is None:
        from zoneinfo import ZoneInfo
        result = result.replace(tzinfo=ZoneInfo("Asia/Shanghai"))
    return result


def _valid_identity_key(value: Any) -> bool:
    return isinstance(value, str) and re.fullmatch(r"[0-9a-f]{64}", value.strip().lower()) is not None


def _nonempty_text(value: Any) -> bool:
    return isinstance(value, str) and bool(value.strip())


def _canonicalize_ingest(row: Mapping[str, Any]) -> dict[str, Any]:
    canonical = dict(row)
    for old, new in INGEST_ALIASES.items():
        if new not in canonical and old in canonical:
            canonical[new] = canonical[old]
        canonical.pop(old, None)
    return canonical


def adapt_phase1_silver(row: Mapping[str, Any]) -> dict[str, Any]:
    """Adapt a Phase-1 silver/collection row to Task-8 canonical ingest names."""
    extension = row.get("raw_extension") or {}
    if isinstance(extension, str):
        try:
            extension = json.loads(extension)
        except json.JSONDecodeError:
            extension = {}
    if not isinstance(extension, Mapping):
        extension = {}
    raw_json = row.get("raw_extension_json")
    if raw_json:
        try:
            parsed = json.loads(raw_json)
            if isinstance(parsed, Mapping):
                extension = {**parsed, **extension}
        except json.JSONDecodeError:
            pass
    coverage = row.get("coverage") or "unknown"
    status = row.get("status") if row.get("status") in INGEST_STATUSES else (
        "partial" if coverage != "complete" else "success")
    return {
        "source_id": row.get("source_file_id") or row.get("source_id") or extension.get("source_id"),
        "platform_id": row.get("platform_key") or row.get("platform_name"),
        "external_id": row.get("platform_message_id") or extension.get("external_id"),
        "source_url": row.get("original_link") or extension.get("source_url"),
        "province": row.get("source_province_name"),
        "city": row.get("source_city_name"), "city_code": row.get("source_city_code"),
        "post_date": row.get("message_datetime") or row.get("message_time_raw") or row.get("message_date"),
        "title": row.get("title"), "content": row.get("body"),
        "reply_date": row.get("reply_datetime") or row.get("reply_time_raw") or row.get("reply_date"),
        "reply": row.get("reply_body"), "dept": row.get("department"), "ctype_raw": row.get("raw_category"),
        "collected_at": extension.get("ingested_at") or row.get("collected_at"),
        "batch_id": row.get("batch_id") or f"phase1:{row.get('source_file_id') or 'unknown'}",
        "coverage": coverage, "status": status, "count": row.get("count") if row.get("count") is not None else 1,
        "synthetic": bool(row.get("synthetic", False)),
        "record_id": row.get("record_id"), "message_id": row.get("message_id"),
        "content_hash": row.get("content_hash"), "version_no": row.get("version_no"),
        "identity_key": row.get("identity_key"),
    }


def _looks_like_phase1(row: Mapping[str, Any]) -> bool:
    return bool(row.get("pipeline_version") or row.get("raw_extension_json")
                or row.get("source_observation_id") or "raw_extension" in row)


def _read_batch(path: Path) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    rows: list[dict[str, Any]] = []
    errors: list[dict[str, Any]] = []
    if path.is_dir():
        import pyarrow.dataset as ds
        scanner = ds.dataset(str(path), format="parquet").scanner(batch_size=4096)
        for batch in scanner.to_batches():
            rows.extend(batch.to_pylist())
    elif path.suffix.lower() == ".jsonl":
        with path.open("r", encoding="utf-8", errors="strict", newline="") as handle:
            for line_no, line in enumerate(handle, 1):
                if not line.strip():
                    continue
                try:
                    value = json.loads(line)
                    if not isinstance(value, dict):
                        raise ValueError("JSONL row must be an object")
                    rows.append(value)
                except (json.JSONDecodeError, ValueError) as exc:
                    errors.append({"code": "INVALID_JSONL", "pointer": f"line:{line_no}",
                                   "message": f"{type(exc).__name__}: {exc}"})
    elif path.suffix.lower() == ".parquet":
        import pyarrow.parquet as pq
        parquet = pq.ParquetFile(path)
        try:
            for batch in parquet.iter_batches(batch_size=4096):
                rows.extend(batch.to_pylist())
        finally:
            parquet.close()
    else:
        errors.append({"code": "UNSUPPORTED_FORMAT", "pointer": "file",
                       "message": "only .jsonl, .parquet and Parquet directories are supported"})
    return rows, errors


def load_batch(path: str | Path) -> list[dict[str, Any]]:
    """Read canonical Task-8 records; root performs normalize/identity/merge."""
    try:
        rows, errors = _read_batch(Path(path))
    except (OSError, UnicodeError, ValueError) as exc:
        raise ValueError(f"batch read failed: {exc}") from exc
    if errors:
        raise ValueError(f"batch read failed: {errors}")
    return [adapt_phase1_silver(row) if _looks_like_phase1(row) else _canonicalize_ingest(row) for row in rows]


def load_batch_bytes(data: bytes, suffix: str) -> list[dict[str, Any]]:
    """Parse the exact verified byte snapshot, eliminating path-based TOCTOU."""
    rows: list[dict[str, Any]] = []
    if suffix.lower() == ".jsonl":
        for line_no, line in enumerate(data.decode("utf-8").splitlines(), 1):
            if not line.strip():
                continue
            try:
                value = json.loads(line)
                if not isinstance(value, dict):
                    raise ValueError("JSONL row must be an object")
                rows.append(value)
            except (json.JSONDecodeError, ValueError) as exc:
                raise ValueError(f"batch read failed at line:{line_no}: {exc}") from exc
    elif suffix.lower() == ".parquet":
        import io
        import pyarrow.parquet as pq
        rows = pq.read_table(io.BytesIO(data)).to_pylist()
    else:
        raise ValueError("batch read failed: only .jsonl and .parquet byte streams are supported")
    return [adapt_phase1_silver(row) if _looks_like_phase1(row) else _canonicalize_ingest(row) for row in rows]


def load_classification_results(path: str | Path) -> list[dict[str, Any]]:
    """Read classification JSONL/Parquet rows for subsequent validation."""
    try:
        rows, errors = _read_batch(Path(path))
    except (OSError, UnicodeError, ValueError) as exc:
        raise ValueError(f"classification result read failed: {exc}") from exc
    if errors:
        raise ValueError(f"classification result read failed: {errors}")
    return rows


def iter_classification_results(path: str | Path, *, batch_size: int = 5_000) -> Iterable[dict[str, Any]]:
    """Stream classification rows without materializing the full input list."""
    path = Path(path)
    if path.is_dir() or path.suffix.lower() == ".parquet":
        import pyarrow.parquet as pq
        paths = sorted(path.rglob("*.parquet")) if path.is_dir() else [path]
        for part in paths:
            parquet = pq.ParquetFile(part)
            try:
                for batch in parquet.iter_batches(batch_size=batch_size, use_threads=False):
                    yield from batch.to_pylist()
            finally:
                parquet.close()
        return
    if path.suffix.lower() == ".jsonl":
        with path.open("r", encoding="utf-8", errors="strict") as handle:
            for line_no, line in enumerate(handle, 1):
                if not line.strip():
                    continue
                try:
                    value = json.loads(line)
                    if not isinstance(value, dict):
                        raise ValueError("classification row must be an object")
                except (json.JSONDecodeError, ValueError) as exc:
                    raise ValueError(f"classification result read failed at line:{line_no}: {exc}") from exc
                yield value
        return
    raise ValueError("classification result read failed: only .jsonl and .parquet are supported")


def _row_errors(
    row: Mapping[str, Any],
    pointer: str,
    *,
    allow_missing_external_id: bool = False,
) -> tuple[list[dict[str, Any]], list[str]]:
    errors: list[dict[str, Any]] = []
    missing: list[str] = []

    def fail(code: str, field: str | None = None) -> None:
        # Never include field values or raw text in validation evidence.
        errors.append({"code": code, "pointer": pointer, "field": field})

    provided_identity = (allow_missing_external_id and row.get("synthetic") is True
                         and _valid_identity_key(row.get("identity_key")))
    for field in INGEST_REQUIRED_FIELDS:
        if field not in row or row[field] is None or (isinstance(row[field], str) and not row[field].strip()):
            if field in INGEST_NULLABLE_FIELDS and field in row:
                continue
            if field == "external_id" and allow_missing_external_id and (_nonempty_text(row.get("source_url")) or provided_identity):
                continue
            if field == "source_url" and provided_identity:
                continue
            missing.append(field)
            fail("MISSING_REQUIRED", field)
    if missing:
        return errors, missing
    for field in ("source_id", "platform_id", "external_id", "source_url", "province", "city", "city_code",
                  "title", "content", "batch_id"):
        if field == "external_id" and allow_missing_external_id and not _nonempty_text(row.get(field)):
            continue
        if field == "source_url" and provided_identity and not _nonempty_text(row.get(field)):
            continue
        if not _nonempty_text(row[field]):
            fail("INVALID_TEXT", field)
    if not isinstance(row["synthetic"], bool):
        fail("INVALID_BOOLEAN", "synthetic")
    if not isinstance(row["count"], int) or isinstance(row["count"], bool) or row["count"] < 1:
        fail("INVALID_COUNT", "count")
    if row["status"] not in INGEST_STATUSES:
        fail("INVALID_STATUS", "status")
    if row["coverage"] not in INGEST_COVERAGES:
        fail("INVALID_COVERAGE", "coverage")
    if row["status"] in {"failed", "blocked"}:
        fail("NON_SUCCESS_BATCH_STATUS", "status")
    if row["status"] == "success" and row["coverage"] != "complete":
        fail("SUCCESS_WITH_INCOMPLETE_COVERAGE", "coverage")
    if _nonempty_text(row.get("source_url")):
        try:
            parsed = urlparse(row["source_url"])
            if parsed.scheme not in {"http", "https"} or not parsed.netloc:
                fail("INVALID_URL", "source_url")
        except (ValueError, TypeError):
            fail("INVALID_URL", "source_url")
    if allow_missing_external_id:
        from national_agent.pipeline.normalization import is_stable_link, normalize_link
        stable_link = is_stable_link(normalize_link(row.get("source_url")))
        if not _nonempty_text(row.get("external_id")) and not stable_link and not provided_identity:
            fail("MISSING_STRONG_IDENTITY", "source_url")
        platform_known = str(row.get("platform_id") or "").strip().lower() not in {"", "unknown", "未知"}
        source_known = str(row.get("source_id") or "").strip().lower() not in {"", "unknown", "未知"}
        if not stable_link and not provided_identity and not platform_known and not source_known:
            fail("MISSING_STRONG_IDENTITY", "platform_id")
    times: dict[str, dt.datetime] = {}
    for field, required_tz in (("post_date", False), ("collected_at", True)):
        try:
            times[field] = _parse_time(row[field], require_timezone=required_tz)
        except (ValueError, TypeError):
            fail("INVALID_TIMESTAMP", field)
    if row.get("reply_date") is not None:
        try:
            times["reply_date"] = _parse_time(row["reply_date"])
        except (ValueError, TypeError):
            fail("INVALID_TIMESTAMP", "reply_date")
    if "reply_date" in times and "post_date" in times and times["reply_date"] < times["post_date"]:
        fail("REPLY_BEFORE_MESSAGE", "reply_date")
    if "collected_at" in times and "post_date" in times and times["collected_at"] < times["post_date"]:
        fail("COLLECTED_BEFORE_MESSAGE", "collected_at")
    if row.get("sha256") is not None:
        if not SHA256_RE.fullmatch(str(row["sha256"])):
            fail("INVALID_SHA256", "sha256")
        elif str(row["sha256"]).lower() != compute_record_sha256(row):
            fail("SHA256_MISMATCH", "sha256")
    if row.get("content_hash") is not None and not _nonempty_text(row["content_hash"]):
        fail("INVALID_TEXT", "content_hash")
    if row.get("record_id") is not None and not _nonempty_text(row["record_id"]):
        fail("INVALID_TEXT", "record_id")
    if isinstance(row.get("version_no"), int) and not isinstance(row["version_no"], bool) and row["version_no"] < 1:
        fail("INVALID_VERSION", "version_no")
    return errors, missing


def validate_batch(path: str | Path, *, allow_missing_external_id: bool = False) -> dict[str, Any]:
    """Validate one UTF-8 JSONL/Parquet batch; file SHA256 is file-level only.

    ``allow_missing_external_id`` is intended for the incremental processor,
    where a stable source URL can provide identity.  The default handoff
    contract remains strict for existing callers.
    """
    batch_path = Path(path)
    result: dict[str, Any] = {
        "schema_version": SCHEMA_VERSION, "valid": False, "status": "READ_ERROR",
        "path": str(batch_path), "file_sha256": "", "batch_id": None,
        "record_count": 0, "batch_count": 0, "batches": {}, "errors": [],
        "warnings": [], "missing_fields": {}, "duplicates": [], "checks": {}, "network_used": False,
    }
    try:
        if batch_path.is_dir():
            # A dataset directory has no single file byte stream; hash its sorted part files.
            digest = hashlib.sha256()
            for part in sorted(item for item in batch_path.rglob("*.parquet") if item.is_file()):
                digest.update(part.relative_to(batch_path).as_posix().encode("utf-8"))
                digest.update(file_sha256(part).encode("ascii"))
            result["file_sha256"] = digest.hexdigest()
        else:
            result["file_sha256"] = file_sha256(batch_path)
        rows, read_errors = _read_batch(batch_path)
    except Exception as exc:
        result["errors"].append({"code": "READ_ERROR", "pointer": "file",
                                 "message": f"{type(exc).__name__}: {exc}"})
        return result
    result["record_count"] = len(rows)
    result["errors"].extend(read_errors)
    canonical_rows: list[dict[str, Any]] = []
    phase1_count = 0
    for index, original in enumerate(rows, 1):
        if _looks_like_phase1(original):
            row = adapt_phase1_silver(original)
            phase1_count += 1
        else:
            row = _canonicalize_ingest(original)
        canonical_rows.append(row)
        errors, missing = _row_errors(
            row, f"row:{index}", allow_missing_external_id=allow_missing_external_id
        )
        result["errors"].extend(errors)
        if missing:
            result["missing_fields"][f"row:{index}"] = missing
    if phase1_count:
        result["warnings"].append({"code": "PHASE1_ADAPTED", "count": phase1_count})
    grouped: dict[str, list[dict[str, Any]]] = defaultdict(list)
    seen: dict[tuple[str, str, str], int] = {}
    for index, row in enumerate(canonical_rows, 1):
        batch_id = row.get("batch_id")
        if _nonempty_text(batch_id):
            grouped[batch_id].append(row)
        key = (str(row.get("source_id") or "").strip().lower(), str(row.get("platform_id") or "").strip().lower(),
               str(row.get("external_id") or "").strip())
        if all(part and part != "None" for part in key):
            if key in seen:
                result["duplicates"].append({"code": "DUPLICATE_EXTERNAL_ID", "pointer": f"row:{index}",
                                             "first_pointer": f"row:{seen[key]}", "key": list(key)})
            else:
                seen[key] = index
    for batch_id, batch_rows in grouped.items():
        counts = {row.get("count") for row in batch_rows}
        coverages = {row.get("coverage") for row in batch_rows}
        statuses = {row.get("status") for row in batch_rows}
        for values, code in ((counts, "BATCH_COUNT_CONFLICT"), (coverages, "BATCH_COVERAGE_CONFLICT"),
                             (statuses, "BATCH_STATUS_CONFLICT")):
            if len(values) != 1:
                result["errors"].append({"code": code, "pointer": f"batch:{batch_id}"})
        declared = next(iter(counts)) if len(counts) == 1 else None
        if isinstance(declared, int) and len(batch_rows) > declared:
            result["errors"].append({"code": "BATCH_COUNT_EXCEEDED", "pointer": f"batch:{batch_id}"})
        if isinstance(declared, int) and len(batch_rows) < declared:
            result["warnings"].append({"code": "BATCH_COUNT_SHORT", "pointer": f"batch:{batch_id}",
                                       "observed": len(batch_rows), "declared": declared})
        result["batches"][batch_id] = {
            "record_count": len(batch_rows), "declared_count": declared,
            "coverage": next(iter(coverages)) if len(coverages) == 1 else None,
            "status": next(iter(statuses)) if len(statuses) == 1 else None,
        }
    result["batch_id"] = next(iter(grouped)) if len(grouped) == 1 else None
    if len(grouped) > 1:
        result["warnings"].append({"code": "MULTIPLE_BATCH_IDS", "count": len(grouped)})
    result["batch_count"] = len(grouped)
    result["duplicate_count"] = len(result["duplicates"])
    result["checks"] = {
        "utf8_jsonl_or_parquet_read": not read_errors,
        "required_fields": not result["missing_fields"], "unique_external_ids": not result["duplicates"],
        "sha256": not any(error["code"] == "SHA256_MISMATCH" for error in result["errors"]),
        "timestamps": not any(error["code"] in {"INVALID_TIMESTAMP", "REPLY_BEFORE_MESSAGE", "COLLECTED_BEFORE_MESSAGE"}
                              for error in result["errors"]),
        "batch_metadata_consistent": not any(error["code"].startswith("BATCH_") for error in result["errors"]),
    }
    result["valid"] = not result["errors"] and bool(rows)
    result["status"] = "VALID" if result["valid"] else "INVALID"
    if not rows and not read_errors:
        result["errors"].append({"code": "EMPTY_BATCH", "pointer": "file"})
    return result


class _DiskCurrentIndex:
    """Temporary SQLite lookup index; memory is bounded by one Arrow batch."""
    def __init__(self, path: Path):
        self._temporary = tempfile.TemporaryDirectory(prefix="phase2-current-index-")
        self._connection = sqlite3.connect(str(Path(self._temporary.name) / "index.sqlite"))
        self._connection.execute("PRAGMA journal_mode=OFF")
        self._connection.execute("PRAGMA synchronous=OFF")
        self._connection.execute("PRAGMA temp_store=FILE")
        self._connection.execute("CREATE TABLE current_index (key TEXT PRIMARY KEY, payload TEXT NOT NULL)")
        buffer: list[tuple[str, str]] = []
        try:
            for row in _iter_current_index_rows(path):
                key = row.get("message_id") or row.get("record_id")
                if not key:
                    continue
                buffer.append((str(key), json.dumps(dict(row), default=_json_default, sort_keys=True)))
                if len(buffer) >= 5_000:
                    self._insert_buffer(buffer)
                    buffer.clear()
            if buffer:
                self._insert_buffer(buffer)
            self._connection.commit()
        except BaseException:
            self.close()
            raise

    def _insert_buffer(self, buffer: list[tuple[str, str]]) -> None:
        try:
            self._connection.executemany("INSERT INTO current_index VALUES (?,?)", buffer)
        except sqlite3.IntegrityError as exc:
            raise ValueError("current index contains duplicate message_id/record_id keys") from exc

    def get(self, key: str) -> dict[str, Any] | None:
        row = self._connection.execute("SELECT payload FROM current_index WHERE key=?", (str(key),)).fetchone()
        return json.loads(row[0]) if row else None

    def close(self) -> None:
        connection = getattr(self, "_connection", None)
        if connection is not None:
            connection.close()
            self._connection = None
        temporary = getattr(self, "_temporary", None)
        if temporary is not None:
            temporary.cleanup()
            self._temporary = None

    def __del__(self):
        self.close()


def _iter_current_index_rows(path: Path):
    if path.is_dir():
        import pyarrow.parquet as pq
        paths = sorted(path.rglob("*.parquet"))
    elif path.suffix.lower() == ".parquet":
        import pyarrow.parquet as pq
        paths = [path]
    else:
        rows, errors = _read_batch(path)
        if errors:
            raise ValueError(f"current index read failed: {errors}")
        yield from rows
        return
    required = {"message_id", "record_id", "content_hash", "version_no"}
    for part in paths:
        parquet = pq.ParquetFile(part)
        try:
            columns = [name for name in parquet.schema_arrow.names if name in required]
            for batch in parquet.iter_batches(batch_size=5_000, use_threads=False, columns=columns):
                yield from batch.to_pylist()
        finally:
            parquet.close()


def _load_current_index(current_index: Mapping[str, Any] | Sequence[Mapping[str, Any]] | str | Path) -> Any:
    if isinstance(current_index, (str, Path)):
        return _DiskCurrentIndex(Path(current_index))
    rows = list(current_index.values()) if isinstance(current_index, Mapping) else list(current_index)
    index: dict[str, dict[str, Any]] = {}
    for row in rows:
        key = row.get("message_id") or row.get("record_id")
        if key:
            key = str(key)
            if key in index:
                raise ValueError("current index contains duplicate message_id/record_id keys")
            index[key] = dict(row)
    return index


def _canonicalize_classification(row: Mapping[str, Any]) -> dict[str, Any]:
    canonical = {field: row.get(field) for field in CLASSIFICATION_CANONICAL_FIELDS}
    if canonical["topic_l1_id"] is None:
        canonical["topic_l1_id"] = row.get("label_id")
    if canonical["confidence"] is None:
        canonical["confidence"] = row.get("score")
    if "classification_run_id" in row:
        canonical["classification_run_id"] = row["classification_run_id"]
    for field in CLASSIFICATION_CACHE_FIELDS:
        if field in row:
            canonical[field] = row[field]
    return canonical


class _DiskCacheIdentity:
    """Disk-backed expected per-message cache identity, bounded by one Arrow batch."""

    def __init__(self, source: str | Path):
        source = Path(source)
        if source.is_dir():
            paths = sorted(source.rglob("*.parquet")) + sorted(source.rglob("*.jsonl"))
        elif source.suffix.lower() == ".parquet":
            paths = [source]
        elif source.suffix.lower() == ".jsonl":
            paths = [source]
        else:
            raise ValueError("cache identity source must be Parquet, JSONL, or a directory")
        if not paths:
            raise ValueError("cache identity source contains no Parquet/JSONL files")
        self._temporary = tempfile.TemporaryDirectory(prefix="phase2-cache-identity-")
        self._connection = sqlite3.connect(str(Path(self._temporary.name) / "identity.sqlite"))
        self._connection.execute("PRAGMA journal_mode=OFF")
        self._connection.execute("PRAGMA synchronous=OFF")
        self._connection.execute("PRAGMA temp_store=FILE")
        self._connection.execute(
            "CREATE TABLE cache_identity (message_id TEXT PRIMARY KEY, "
            "source_content_hash TEXT, classification_input_hash TEXT)"
        )
        buffer: list[tuple[str, str | None, str | None]] = []
        try:
            for path in paths:
                for row in self._iter_rows(path):
                    message_id = row.get("message_id")
                    if message_id is None or str(message_id) == "":
                        raise ValueError("cache identity source contains missing message_id")
                    buffer.append((str(message_id), row.get("source_content_hash"),
                                   row.get("classification_input_hash")))
                    if len(buffer) >= 5_000:
                        self._insert_buffer(buffer)
                        buffer.clear()
            if buffer:
                self._insert_buffer(buffer)
            self._connection.commit()
        except BaseException:
            self.close()
            raise

    @staticmethod
    def _iter_rows(path: Path):
        if path.suffix.lower() == ".parquet":
            import pyarrow.parquet as pq
            parquet = pq.ParquetFile(path)
            try:
                required = {"message_id", "source_content_hash", "classification_input_hash"}
                missing = required - set(parquet.schema_arrow.names)
                if missing:
                    raise ValueError(f"cache identity source missing fields: {sorted(missing)}")
                for batch in parquet.iter_batches(batch_size=5_000, use_threads=False, columns=list(required)):
                    yield from batch.to_pylist()
            finally:
                parquet.close()
        else:
            with path.open("r", encoding="utf-8-sig") as handle:
                for line in handle:
                    if line.strip():
                        yield json.loads(line)

    def _insert_buffer(self, buffer: list[tuple[str, str | None, str | None]]) -> None:
        try:
            self._connection.executemany("INSERT INTO cache_identity VALUES (?,?,?)", buffer)
        except sqlite3.IntegrityError as exc:
            raise ValueError("cache identity source contains duplicate message_id") from exc

    def get(self, message_id: str) -> tuple[str | None, str | None] | None:
        return self._connection.execute(
            "SELECT source_content_hash, classification_input_hash FROM cache_identity WHERE message_id=?",
            (message_id,),
        ).fetchone()

    def close(self) -> None:
        connection = getattr(self, "_connection", None)
        if connection is not None:
            connection.close()
            self._connection = None
        temporary = getattr(self, "_temporary", None)
        if temporary is not None:
            temporary.cleanup()
            self._temporary = None

    def __del__(self):
        self.close()


def validate_classification_results(
    rows: Iterable[Mapping[str, Any] | Any],
    current_index: Mapping[str, Any] | Sequence[Mapping[str, Any]] | str | Path,
    *,
    reference_now: dt.datetime | str | None = None,
    max_age_days: int = DEFAULT_MAX_AGE_DAYS,
    expected_taxonomy_version: str | None = None,
    expected_model_version: str | None = None,
    expected_cache_context: Mapping[str, str] | None = None,
    cache_identity_source: str | Path | None = None,
    accepted_sink: Callable[[dict[str, Any]], None] | None = None,
    rejected_sink: Callable[[dict[str, Any]], None] | None = None,
) -> dict[str, Any]:
    """Validate Task-8 rows; strict cache checks require an external identity source.

    ``cache_identity_source=None`` is an explicit legacy-test escape hatch.  The
    global context contains only version fields; per-message hashes come from the
    disk-backed identity source and the current index, never from the batch itself.
    """
    if max_age_days < 0:
        raise ValueError("max_age_days must be nonnegative")
    if expected_cache_context is not None:
        unsupported = set(expected_cache_context) - set(CLASSIFICATION_GLOBAL_CACHE_FIELDS)
        if unsupported:
            raise ValueError(f"unsupported cache identity fields: {sorted(unsupported)}")
        for field, value in expected_cache_context.items():
            if not isinstance(value, str) or not value.strip():
                raise ValueError(f"expected cache context must contain nonempty strings: {field}")
    strict_cache = cache_identity_source is not None
    if strict_cache and cache_identity_source is _STRICT_CACHE_IDENTITY:
        raise ValueError("strict cache validation requires cache_identity_source")
    cache_identity = _DiskCacheIdentity(cache_identity_source) if strict_cache else None
    now = _parse_time(reference_now) if reference_now is not None else dt.datetime.now(dt.timezone.utc)
    owns_index = not isinstance(current_index, _DiskCurrentIndex)
    try:
        index = _load_current_index(current_index) if owns_index else current_index
    except BaseException:
        if cache_identity is not None:
            cache_identity.close()
        raise
    result: dict[str, Any] = {
        "schema_version": CLASSIFICATION_SCHEMA_VERSION, "valid": False, "status": "INVALID",
        "row_count": 0, "matched": 0, "duplicates": 0, "stale": 0, "expired": 0, "unmatched": 0,
        "accepted_row_count": 0, "rejected_row_count": 0, "error_count": 0, "error_counts": {},
        "accepted_rows": [], "rejected_rows": [], "errors": [], "warnings": [], "checks": {},
        "reference_now": now.isoformat(), "max_age_days": max_age_days, "network_used": False,
    }
    seen_temp = tempfile.TemporaryDirectory(prefix="phase2-classification-seen-")
    seen = sqlite3.connect(str(Path(seen_temp.name) / "seen.sqlite"))
    seen.execute("PRAGMA journal_mode=OFF")
    seen.execute("PRAGMA synchronous=OFF")
    seen.execute("CREATE TABLE seen (message_id TEXT PRIMARY KEY)")
    error_counts: Counter[str] = Counter()
    for row_no, raw in enumerate(rows, 1):
        original = raw.to_dict() if hasattr(raw, "to_dict") else dict(raw)
        row = _canonicalize_classification(original)
        result["row_count"] += 1
        pointer = f"row:{row_no}"
        row_errors: list[dict[str, Any]] = []

        def fail(code: str, field: str | None = None) -> None:
            error = {"code": code, "pointer": pointer, "field": field}
            row_errors.append(error)
            result["error_count"] += 1
            error_counts[code] += 1
            if len(result["errors"]) < 1_000:
                result["errors"].append(error)

        for field in CLASSIFICATION_REQUIRED_FIELDS:
            if field in {"topic_l1_id", "topic_l2_id"} and field in row and row[field] is None:
                continue
            if field not in row or row[field] is None or (isinstance(row[field], str) and not row[field].strip()):
                fail("MISSING_REQUIRED", field)
        message_id = str(row.get("message_id") or "")
        inserted = seen.execute("INSERT OR IGNORE INTO seen VALUES (?)", (message_id,)).rowcount
        if inserted == 0:
            result["duplicates"] += 1
            fail("DUPLICATE_MESSAGE_ID", "message_id")
        if row.get("topic_l1_id") is not None and original.get("label_id") is not None and row["topic_l1_id"] != original["label_id"]:
            fail("ALIAS_CONFLICT", "topic_l1_id")
        if row.get("confidence") is not None and original.get("score") is not None:
            try:
                if float(row["confidence"]) != float(original["score"]):
                    fail("ALIAS_CONFLICT", "confidence")
            except (TypeError, ValueError):
                fail("INVALID_CONFIDENCE", "confidence")
        current = index.get(message_id)
        if current is None and original.get("record_id"):
            current = index.get(str(original["record_id"]))
        if current is None:
            result["unmatched"] += 1
            fail("MESSAGE_NOT_IN_CURRENT_INDEX", "message_id")
        else:
            result["matched"] += 1
            if row.get("content_hash") != current.get("content_hash"):
                fail("CONTENT_HASH_MISMATCH", "content_hash")
                result["stale"] += 1
            if original.get("version_no") is not None and current.get("version_no") is not None:
                try:
                    if int(original["version_no"]) != int(current["version_no"]):
                        fail("VERSION_MISMATCH", "version_no")
                        result["stale"] += 1
                except (TypeError, ValueError):
                    fail("INVALID_VERSION", "version_no")
        status = row.get("classification_status")
        if status not in CLASSIFICATION_STATUSES:
            fail("INVALID_CLASSIFICATION_STATUS", "classification_status")
        if status == "unclassified" and row.get("topic_l1_id") is not None:
            fail("UNCLASSIFIED_HAS_TOPIC", "topic_l1_id")
        if status not in {None, "unclassified"} and not row.get("topic_l1_id"):
            fail("CLASSIFIED_WITHOUT_TOPIC", "topic_l1_id")
        try:
            confidence = float(row.get("confidence"))
            if not math.isfinite(confidence) or not 0 <= confidence <= 1:
                fail("CONFIDENCE_OUT_OF_RANGE", "confidence")
        except (TypeError, ValueError):
            fail("INVALID_CONFIDENCE", "confidence")
        if original.get("threshold") is not None:
            try:
                threshold = float(original["threshold"])
                if not math.isfinite(threshold) or not 0 <= threshold <= 1:
                    fail("THRESHOLD_OUT_OF_RANGE", "threshold")
            except (TypeError, ValueError):
                fail("INVALID_THRESHOLD", "threshold")
        if original.get("is_gold") is True and status != "approved_gold":
            fail("GOLD_NOT_PERMITTED", "is_gold")
        if status == "weak_labeled" and original.get("weak_label_only") is False:
            fail("WEAK_LABEL_FLAG_CONFLICT", "weak_label_only")
        try:
            classified_at = _parse_time(row.get("classified_at"), require_timezone=True)
            age_days = (now - classified_at).total_seconds() / 86400
            if age_days < 0:
                fail("CLASSIFIED_IN_FUTURE", "classified_at")
            elif age_days > max_age_days:
                result["expired"] += 1
                fail("CLASSIFICATION_EXPIRED", "classified_at")
        except (ValueError, TypeError):
            fail("INVALID_TIMESTAMP", "classified_at")
        if expected_taxonomy_version and row.get("taxonomy_version") != expected_taxonomy_version:
            fail("TAXONOMY_VERSION_MISMATCH", "taxonomy_version")
        if expected_model_version and row.get("model_version") != expected_model_version:
            fail("MODEL_VERSION_MISMATCH", "model_version")
        if strict_cache or expected_cache_context is not None:
            missing_context = [field for field in CLASSIFICATION_CACHE_FIELDS if not row.get(field)]
            for field in missing_context:
                fail("MISSING_CACHE_IDENTITY", field)
            if missing_context:
                result["stale"] += 1
            else:
                for field, expected in (expected_cache_context or {}).items():
                    if row[field] != expected:
                        fail("CACHE_IDENTITY_MISMATCH", field)
                        result["stale"] += 1
                if strict_cache:
                    expected_identity = cache_identity.get(message_id)
                    if expected_identity is None:
                        fail("MISSING_CACHE_IDENTITY", "message_id")
                        result["stale"] += 1
                    else:
                        for field, expected in zip(CLASSIFICATION_MESSAGE_CACHE_FIELDS, expected_identity):
                            if row[field] != expected:
                                fail("CACHE_IDENTITY_MISMATCH", field)
                                result["stale"] += 1
                        if (current is not None and row["source_content_hash"] != current.get("content_hash")
                                and row["source_content_hash"] == expected_identity[0]):
                            fail("CACHE_IDENTITY_MISMATCH", "source_content_hash")
                            result["stale"] += 1
                    if not SHA256_RE.fullmatch(str(row["classification_input_hash"])):
                        fail("INVALID_CACHE_IDENTITY", "classification_input_hash")
                        result["stale"] += 1
        if row_errors:
            # Rejected output contains canonical contract fields and reason codes only.
            rejected = {field: row.get(field) for field in CLASSIFICATION_CANONICAL_FIELDS}
            rejected["rejection_reasons"] = sorted({error["code"] for error in row_errors})
            result["rejected_row_count"] += 1
            if rejected_sink is not None:
                rejected_sink(rejected)
            else:
                result["rejected_rows"].append(rejected)
        else:
            result["accepted_row_count"] += 1
            if accepted_sink is not None:
                accepted_sink(row)
            else:
                result["accepted_rows"].append(row)
    result["accepted"] = result["accepted_rows"]
    result["rejected"] = result["rejected_rows"]
    result["error_counts"] = dict(error_counts)
    result["errors_truncated"] = result["error_count"] > len(result["errors"])
    invalid_confidence_prefixes = ("CONFIDENCE", "INVALID_CONFIDENCE", "INVALID_CLASSIFICATION", "UNCLASSIFIED",
                                   "CLASSIFIED_WITHOUT", "GOLD", "WEAK_LABEL", "ALIAS_CONFLICT")
    result["checks"] = {
        "required_fields": error_counts.get("MISSING_REQUIRED", 0) == 0,
        "message_association": result["unmatched"] == 0, "content_and_version_current": result["stale"] == 0,
        "unique_messages": result["duplicates"] == 0, "not_expired": result["expired"] == 0,
        "valid_confidence_and_status": not any(code.startswith(invalid_confidence_prefixes) for code in error_counts),
        "cache_identity_current": (not strict_cache and expected_cache_context is None) or not any(
            code.startswith(("MISSING_CACHE_IDENTITY", "CACHE_IDENTITY_MISMATCH", "INVALID_CACHE_IDENTITY"))
            for code in error_counts
        ),
    }
    result["valid"] = result["error_count"] == 0 and result["row_count"] > 0
    if result["row_count"] == 0:
        result["errors"].append({"code": "EMPTY_CLASSIFICATION_BATCH", "pointer": "file"})
    result["status"] = "VALID" if result["valid"] else "REVIEW_REQUIRED"
    seen.close()
    seen_temp.cleanup()
    if owns_index and hasattr(index, "close"):
        index.close()
    if cache_identity is not None:
        cache_identity.close()
    return result


def synthetic_ingest_row(**overrides: Any) -> dict[str, Any]:
    """Return a clearly synthetic Task-8 row; never represents a real appeal."""
    row = {
        "source_id": "synthetic-source", "platform_id": "demo-platform", "external_id": "demo-001",
        "source_url": "https://example.invalid/letters/demo-001", "province": "合成省份", "city": "合成城市",
        "city_code": "demo-city", "post_date": "2026-01-02T03:04:05+08:00",
        "reply_date": "2026-01-03T04:05:06+08:00", "title": "合成测试标题",
        "content": "这是一条完全合成的测试诉求正文，不代表任何真实居民或真实事件。",
        "reply": "这是一条合成测试回复。", "dept": "合成测试部门", "ctype_raw": "合成咨询",
        "collected_at": "2026-01-04T00:00:00+00:00", "batch_id": "demo-batch-001",
        "coverage": "complete", "status": "success", "count": 1, "synthetic": True,
    }
    row.update(overrides)
    if "sha256" in row:
        row["sha256"] = compute_record_sha256(row)
    return row
