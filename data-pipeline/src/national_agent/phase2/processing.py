"""CPU-only Phase 2 standardization and candidate dataset construction."""
from __future__ import annotations

import collections
import contextlib
import csv
import datetime as dt
import hashlib
import json
import os
import re
import shutil
import sqlite3
import tempfile
import time
from pathlib import Path
from typing import Any, Iterable

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

from .contracts import _STRICT_CACHE_IDENTITY
from .runtime import (
    Phase2Paths,
    iter_parquet_batches,
    parquet_paths,
    read_json,
    rows_as_dicts,
    sha256_file,
    utc_now,
    write_json_atomic,
    write_parquet_atomic,
)

_SAFE_BATCH_ID = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$")

def classification_output_pair_lock(output_path: Path, timeout: float = 30.0):
    """Reader/writer lock for the accepted Parquet + rejected JSON output pair.

    Consumers must hold this context while reading both files; writers hold the
    same cross-process lock across both atomic replacements.
    """
    return _classification_pair_lock(output_path, timeout=timeout)


@contextlib.contextmanager
def _classification_pair_lock(output_path: Path, timeout: float = 30.0):
    """Cross-process lock for atomic accepted/rejected output-pair replacement."""
    lock_path = output_path.with_name(output_path.name + ".pair.lock")
    handle = lock_path.open("a+b")
    deadline = time.perf_counter() + timeout
    acquired = False
    try:
        if handle.tell() == 0:
            handle.write(b"0")
            handle.flush()
        handle.seek(0)
        while True:
            try:
                if os.name == "nt":
                    import msvcrt
                    handle.seek(0)
                    msvcrt.locking(handle.fileno(), msvcrt.LK_NBLCK, 1)
                else:
                    import fcntl
                    fcntl.flock(handle.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
                acquired = True
                break
            except OSError:
                if time.perf_counter() >= deadline:
                    raise TimeoutError(f"timed out locking classification output pair: {output_path}")
                time.sleep(0.02)
        yield
    finally:
        try:
            if acquired:
                handle.seek(0)
                if os.name == "nt":
                    import msvcrt
                    msvcrt.locking(handle.fileno(), msvcrt.LK_UNLCK, 1)
                else:
                    import fcntl
                    fcntl.flock(handle.fileno(), fcntl.LOCK_UN)
        finally:
            handle.close()


def _safe_staging_component(value: str) -> str:
    value = str(value)
    if _SAFE_BATCH_ID.fullmatch(value) and ".." not in value:
        return value
    return "batch-" + hashlib.sha256(value.encode("utf-8")).hexdigest()[:16]


def _safe_staging_dir(paths: Phase2Paths, batch_id: str, output_dir: Path | None) -> Path:
    staging_root = (paths.candidate_root / "staging").resolve()
    component = _safe_staging_component(batch_id)
    resolved = Path(output_dir).resolve() if output_dir is not None else (staging_root / component).resolve()
    if resolved == staging_root or not resolved.is_relative_to(staging_root):
        raise ValueError(f"staging output_dir must remain under {staging_root}")
    return resolved


def _fsync_path(path: Path) -> None:
    with path.open("r+b") as handle:
        os.fsync(handle.fileno())


def _merged_incremental_sources(base_sources: Any, current_source: dict[str, Any]) -> list[dict[str, Any]]:
    merged: dict[str, dict[str, Any]] = {}
    for source in base_sources if isinstance(base_sources, list) else []:
        if isinstance(source, dict) and source.get("source_file_id"):
            merged[str(source["source_file_id"])] = dict(source)
    merged[str(current_source["source_file_id"])] = dict(current_source)
    return [merged[key] for key in sorted(merged)]


def _load_city_identity_aliases(paths: Phase2Paths) -> dict[str, str]:
    """Load only the isolated Phase-1 registry; ambiguous names stay unresolved."""
    root = paths.phase1_warehouse / "manifests"
    scoped: dict[str, set[str]] = {}
    global_names: dict[str, set[str]] = {}
    for name, fields in (("city_registry.csv", ("city_name", "normalized_city")),
                         ("source_city_mapping.csv", ("city_name",))):
        path = root / name
        if not path.is_file():
            continue
        with path.open("r", encoding="utf-8-sig", newline="") as handle:
            for row in csv.DictReader(handle):
                city_code = str(row.get("city_code") or "").strip()
                province = str(row.get("province_name") or "").strip()
                if not city_code:
                    continue
                for field in fields:
                    value = str(row.get(field) or "").strip()
                    if not value:
                        continue
                    global_names.setdefault(value, set()).add(city_code)
                    scoped.setdefault(f"{province}\0{value}", set()).add(city_code)
    aliases = {key: next(iter(codes)) for key, codes in scoped.items() if len(codes) == 1}
    aliases.update({key: next(iter(codes)) for key, codes in global_names.items() if len(codes) == 1})
    return aliases


CORE_FIELDS = [
    "source_id", "external_id", "source_url", "province", "city", "city_code",
    "post_date", "title", "content", "reply_date", "reply", "dept", "ctype_raw",
    "topic_l1", "topic_l2", "collected_at",
]
VALIDITY_FIELDS = [
    "valid_for_text_analysis", "valid_for_time_statistics", "valid_for_city_statistics",
    "valid_for_reply_statistics", "eligible_for_public_case",
]
INDEX_FIELDS = [
    "message_id", "observation_id", "source_observation_id", "source_id", "external_id", "source_url", "province",
    "city", "city_code", "post_date", "reply_date", "ctype_raw", "content_hash", "identity_key",
    "identity_key_type", "version_no", "is_current", "mapping_status", "quality_flags",
    "classification_status", "schema_version", "cleaning_version", "ingested_at", "batch_id",
    "source_file_id", "source_row_locator", "source_rank", "source_order", "source_file_sha256",
    "source_role", "record_province_name", "record_city_name", "record_district_name",
    "message_date_status", "reply_date_status", "message_date_precision", "reply_date_precision",
    "official_admin_code", "valid_for_text_analysis", "valid_for_time_statistics",
    "valid_for_city_statistics", "valid_for_reply_statistics", "eligible_for_public_case",
]
CLASSIFICATION_FIELDS = [
    "message_id", "content_hash", "title_masked", "content_masked", "city_code", "post_date",
    "ctype_raw", "schema_version", "cleaning_version", "classification_status",
]
VERSION_FIELDS = [
    "source_observation_id", "message_id", "identity_key", "identity_key_type", "version_no",
    "is_current", "dedupe_reason", "duplicate_of_observation_id", "source_file_id", "source_order",
]


def _dataset_schema(name: str) -> pa.Schema:
    from .standard import STANDARD_ARROW_SCHEMA
    fields = {
        "standard_observations": STANDARD_ARROW_SCHEMA.names,
        "current_message_index": INDEX_FIELDS,
        "classification_input": CLASSIFICATION_FIELDS,
        "history_versions": VERSION_FIELDS,
    }[name]
    return pa.schema([STANDARD_ARROW_SCHEMA.field(field) for field in fields], metadata=STANDARD_ARROW_SCHEMA.metadata)


def _canonical_field_hash(value: Any) -> str | None:
    if value is None or value == "":
        return None
    payload = json.dumps(value, ensure_ascii=False, sort_keys=True, default=str, separators=(",", ":"))
    return hashlib.sha256(payload.encode("utf-8")).hexdigest()


def _load_official_codes(paths: Phase2Paths) -> dict[str, str]:
    path = paths.evidence / "master_data" / "official_admin_mapping.csv"
    if not path.is_file():
        return {}
    codes: dict[str, str] = {}
    with path.open("r", encoding="utf-8-sig", newline="") as handle:
        for row in csv.DictReader(handle):
            internal = str(row.get("internal_city_id") or row.get("internal_city_code") or "").strip()
            code = str(row.get("official_admin_code") or "").strip()
            if internal and code and code.lower() != "unknown":
                codes[internal] = code
    return codes


def _apply_official_mapping(row: dict[str, Any], official_codes: dict[str, str]) -> None:
    internal = str(row.get("internal_city_id") or "unknown")
    code = official_codes.get(internal)
    if code:
        row["official_admin_code"] = code
        row["city_code"] = code
    else:
        row["official_admin_code"] = None
        row["city_code"] = "unknown"
        flags = list(row.get("quality_flags") or [])
        if "official_admin_code_unknown" not in flags:
            flags.append("official_admin_code_unknown")
        row["quality_flags"] = sorted(set(flags))


def _field_state(row: dict[str, Any]) -> str:
    # Provenance locators change on every import and must not turn a D0 replay
    # into a content update.  Identity/content fields define duplicate state.
    fields = [field for field in CORE_FIELDS if field != "collected_at"] + ["platform_id", "internal_city_id"]
    return json.dumps({field: _canonical_field_hash(row.get(field)) for field in fields}, sort_keys=True, separators=(",", ":"))


def _comparable_field_state(value: str | None) -> dict[str, Any]:
    state = json.loads(value or "{}")
    # Ignore legacy provenance keys written by earlier state builds.
    return {key: item for key, item in state.items()
            if key not in {"source_file_id", "source_row_locator", "collected_at"}}


def _table(rows: list[dict[str, Any]], schema: pa.Schema | None = None) -> pa.Table:
    if schema is None:
        return pa.Table.from_pylist(rows)
    try:
        return pa.Table.from_pylist(rows, schema=schema)
    except (pa.ArrowException, TypeError, ValueError) as exc:
        for field in schema:
            try:
                pa.array([row.get(field.name) for row in rows], type=field.type)
            except (pa.ArrowException, TypeError, ValueError) as field_error:
                raise ValueError(f"cannot convert field {field.name} to {field.type}: {type(field_error).__name__}") from field_error
        raise ValueError(f"standard table conversion failed: {type(exc).__name__}") from exc


def _write_part(writer: pq.ParquetWriter, table: pa.Table, schema: pa.Schema | None) -> pa.Schema:
    if writer is None:
        raise RuntimeError("Parquet writer is not initialized")
    if schema is not None and not table.schema.equals(schema):
        table = table.cast(schema)
    writer.write_table(table)
    return table.schema


def _process_file_worker(
    path: Path,
    output_dir: Path,
    file_no: int,
    standard: dict[str, Any],
    official_codes: dict[str, str],
    audit_date: dt.date,
    ingested_at_dt: dt.datetime,
    batch_id: str,
    batch_size: int,
) -> dict[str, Any]:
    """Process one immutable Phase 1 Parquet file in an isolated CPU process."""
    from .privacy import redact_record
    from .standard import map_phase1_row
    from .validity import derive_validity

    quality: collections.Counter[str] = collections.Counter()
    missing: collections.Counter[str] = collections.Counter()
    date_status: collections.Counter[str] = collections.Counter()
    mapping_status: collections.Counter[str] = collections.Counter()
    validity_counts: collections.Counter[str] = collections.Counter()
    source_counts: collections.Counter[str] = collections.Counter()
    dedupe_counts: collections.Counter[str] = collections.Counter()
    identity_types: collections.Counter[str] = collections.Counter()
    total_rows = 0
    current_rows = 0
    classification_rows = 0
    writers: dict[str, pq.ParquetWriter] = {}
    output_files: dict[str, Path] = {}
    try:
        for batch in iter_parquet_batches([path], batch_size=batch_size):
            standard_rows: list[dict[str, Any]] = []
            index_rows: list[dict[str, Any]] = []
            class_rows: list[dict[str, Any]] = []
            version_rows: list[dict[str, Any]] = []
            for raw in rows_as_dicts(batch):
                row = map_phase1_row(raw, standard, include_masked=False)
                _apply_official_mapping(row, official_codes)
                row["ingested_at"] = ingested_at_dt
                row["batch_id"] = batch_id
                row["collected_at"] = raw.get("collected_at")
                masked, pii_flags = redact_record({field: row.get(field) for field in ("title", "content", "reply", "dept")})
                for field in ("title_masked", "content_masked", "reply_masked"):
                    row[field] = masked.get(field)
                row["department_masked"] = masked.get("dept") if row.get("dept") not in (None, "") else None
                row["quality_flags"] = sorted(set(list(row.get("quality_flags") or []) + list(pii_flags)))
                row["pii_flags"] = sorted(set(pii_flags))
                validity = derive_validity(row, audit_date)
                row.update({field: validity[field] for field in VALIDITY_FIELDS})
                for field in CORE_FIELDS:
                    if row.get(field) is None or row.get(field) == "":
                        missing[field] += 1
                for field in VALIDITY_FIELDS:
                    if row.get(field) is True:
                        validity_counts[field] += 1
                for flag in row["quality_flags"]:
                    quality[str(flag)] += 1
                for field in ("message_date_status", "reply_date_status"):
                    date_status[f"{field}:{row.get(field)}"] += 1
                mapping_status[str(row.get("mapping_status"))] += 1
                source_counts[str(raw.get("source_role"))] += 1
                dedupe_counts[str(raw.get("dedupe_reason"))] += 1
                identity_types[str(row.get("identity_key_type"))] += 1
                standard_rows.append(row)
                version_rows.append({field: row.get(field) for field in VERSION_FIELDS})
                if row.get("is_current") is True:
                    current_rows += 1
                    index_rows.append({field: row.get(field) for field in INDEX_FIELDS})
                    if row.get("valid_for_text_analysis") is True:
                        classification_rows += 1
                        class_rows.append({field: row.get(field) for field in CLASSIFICATION_FIELDS})
                total_rows += 1

            for name, rows in (
                ("standard_observations", standard_rows),
                ("current_message_index", index_rows),
                ("classification_input", class_rows),
                ("history_versions", version_rows),
            ):
                if not rows:
                    continue
                table = _table(rows, schema=_dataset_schema(name))
                if name not in writers:
                    part = output_dir / name / f"part-{file_no - 1:05d}.parquet"
                    part.parent.mkdir(parents=True, exist_ok=True)
                    writers[name] = pq.ParquetWriter(part, table.schema, compression="zstd")
                    output_files[name] = part
                _write_part(writers[name], table, table.schema)
    finally:
        for writer in writers.values():
            writer.close()
        for output_file in output_files.values():
            _fsync_path(output_file)
    return {
        "file_no": file_no,
        "source_file": path.name,
        "rows": total_rows,
        "current_rows": current_rows,
        "classification_rows": classification_rows,
        "output_files": {name: str(value) for name, value in output_files.items()},
        "quality": dict(quality), "missing": dict(missing), "date_status": dict(date_status),
        "mapping_status": dict(mapping_status), "validity": dict(validity_counts),
        "source_roles": dict(source_counts), "dedupe_reasons": dict(dedupe_counts),
        "identity_key_types": dict(identity_types),
    }


def _merge_worker_counts(
    result: dict[str, Any],
    quality: collections.Counter[str], missing: collections.Counter[str], date_status: collections.Counter[str],
    mapping_status: collections.Counter[str], validity_counts: collections.Counter[str],
    source_counts: collections.Counter[str], dedupe_counts: collections.Counter[str],
    identity_types: collections.Counter[str], output_files: dict[str, list[Path]],
) -> None:
    for target, key in (
        (quality, "quality"), (missing, "missing"), (date_status, "date_status"),
        (mapping_status, "mapping_status"), (validity_counts, "validity"),
        (source_counts, "source_roles"), (dedupe_counts, "dedupe_reasons"),
        (identity_types, "identity_key_types"),
    ):
        target.update(result.get(key, {}))
    for name, value in result.get("output_files", {}).items():
        output_files[name].append(Path(value))


def process_history(
    paths: Phase2Paths,
    *,
    output_dir: Path | None = None,
    batch_id: str | None = None,
    audit_date: dt.date | None = None,
    batch_size: int = 50_000,
    max_files: int | None = None,
    workers: int = 6,
    lock_timeout: float = 30.0,
) -> dict[str, Any]:
    """Serialize full-history staging and state replacement with all writers."""
    from .snapshot import candidate_writer_lock
    with candidate_writer_lock(paths.release_root, timeout=lock_timeout):
        return _process_history_unlocked(
            paths, output_dir=output_dir, batch_id=batch_id, audit_date=audit_date,
            batch_size=batch_size, max_files=max_files, workers=workers,
        )


def _process_history_unlocked(
    paths: Phase2Paths,
    *,
    output_dir: Path | None = None,
    batch_id: str | None = None,
    audit_date: dt.date | None = None,
    batch_size: int = 50_000,
    max_files: int | None = None,
    workers: int = 6,
) -> dict[str, Any]:
    """Transform Phase 1 Silver observations into a RADS candidate staging dataset.

    Phase 1 assets are read-only. Full text is stored once in standard_observations;
    current_message_index and history_versions contain pointers/derived fields only.
    """
    from .privacy import redact_record
    from .standard import STANDARD_ARROW_SCHEMA, load_standard, map_phase1_row
    from .validity import audit_date_from_config, derive_validity

    started = time.perf_counter()
    batch_id = batch_id or ("phase2-history-" + dt.datetime.now(dt.timezone.utc).strftime("%Y%m%dT%H%M%SZ"))
    output_dir = _safe_staging_dir(paths, batch_id, output_dir)
    if output_dir.exists() and any(output_dir.iterdir()):
        raise FileExistsError(
            f"staging directory must be empty: {output_dir}; process-history has no checkpoint. "
            "Confirm no process is using it, then move/delete this staging directory or choose a new output_dir. "
            "Automatic deletion is intentionally disabled."
        )
    output_dir.mkdir(parents=True, exist_ok=True)
    standard = load_standard(paths.project_root, paths.config)
    official_codes = _load_official_codes(paths)
    audit_date = audit_date or audit_date_from_config(standard)
    ingested_at_dt = dt.datetime.now(dt.timezone.utc)
    ingested_at = ingested_at_dt.isoformat()
    input_paths = parquet_paths(paths.phase1_warehouse / "silver" / "messages")
    if max_files is not None:
        input_paths = input_paths[:max_files]
    if not input_paths:
        raise FileNotFoundError("Phase 1 Silver observations not found")

    quality: collections.Counter[str] = collections.Counter()
    missing: collections.Counter[str] = collections.Counter()
    date_status: collections.Counter[str] = collections.Counter()
    mapping_status: collections.Counter[str] = collections.Counter()
    validity_counts: collections.Counter[str] = collections.Counter()
    source_counts: collections.Counter[str] = collections.Counter()
    dedupe_counts: collections.Counter[str] = collections.Counter()
    identity_types: collections.Counter[str] = collections.Counter()
    total_rows = 0
    current_rows = 0
    classification_rows = 0
    output_files: dict[str, list[Path]] = {name: [] for name in (
        "standard_observations", "current_message_index", "classification_input", "history_versions"
    )}
    workers = max(1, min(int(workers), len(input_paths)))
    if workers == 1:
        results = (
            _process_file_worker(path, output_dir, file_no, standard, official_codes, audit_date,
                                 ingested_at_dt, batch_id, batch_size)
            for file_no, path in enumerate(input_paths, 1)
        )
        for result in results:
            _merge_worker_counts(result, quality, missing, date_status, mapping_status, validity_counts,
                                 source_counts, dedupe_counts, identity_types, output_files)
            total_rows += result["rows"]
            current_rows += result["current_rows"]
            classification_rows += result["classification_rows"]
            if result["file_no"] % 50 == 0 or result["file_no"] == len(input_paths):
                print(json.dumps({"stage": "standardize", "files": result["file_no"], "total_files": len(input_paths), "rows": total_rows}, ensure_ascii=False), flush=True)
    else:
        from concurrent.futures import ProcessPoolExecutor, as_completed
        with ProcessPoolExecutor(max_workers=workers) as executor:
            futures = [
                executor.submit(_process_file_worker, path, output_dir, file_no, standard, official_codes,
                                audit_date, ingested_at_dt, batch_id, batch_size)
                for file_no, path in enumerate(input_paths, 1)
            ]
            for future in as_completed(futures):
                result = future.result()
                _merge_worker_counts(result, quality, missing, date_status, mapping_status, validity_counts,
                                     source_counts, dedupe_counts, identity_types, output_files)
                total_rows += result["rows"]
                current_rows += result["current_rows"]
                classification_rows += result["classification_rows"]
                if result["file_no"] % 25 == 0 or result["file_no"] == len(input_paths):
                    print(json.dumps({"stage": "standardize", "files": result["file_no"], "total_files": len(input_paths), "rows": total_rows, "workers": workers}, ensure_ascii=False), flush=True)

    if total_rows == 0:
        raise ValueError("no observations were standardized")
    for name in output_files:
        if not output_files[name]:
            raise ValueError(f"no rows produced for required logical asset: {name}")

    manifest = {
        "batch_id": batch_id,
        "batch_type": "historical_phase1_reuse",
        "status": "staged",
        "schema_version": standard.get("schema_version", "RADS-V1.0-candidate"),
        "cleaning_version": standard.get("cleaning_version", "RADS-CLEAN-1.0-candidate"),
        "observation_cutoff": audit_date.isoformat(),
        "official_admin_codes_available": len(official_codes),
        "workers": workers,
        "ingested_at": ingested_at,
        "input": {"phase1_silver_files": len(input_paths), "observations": total_rows},
        "output": {
            "standard_observations": total_rows,
            "current_message_index": current_rows,
            "classification_input": classification_rows,
            "history_versions": total_rows,
        },
        "quality_flags": dict(sorted(quality.items())),
        "missing_fields": {field: missing[field] for field in CORE_FIELDS},
        "date_status": dict(sorted(date_status.items())),
        "mapping_status": dict(sorted(mapping_status.items())),
        "validity": {field: validity_counts[field] for field in VALIDITY_FIELDS},
        "source_roles": dict(sorted(source_counts.items())),
        "dedupe_reasons": dict(sorted(dedupe_counts.items())),
        "identity_key_types": dict(sorted(identity_types.items())),
        "full_text_storage_policy": "full text once in standard_observations; current index and version relations are pointers only",
        "classification_policy": "masked text only; topic_l1/topic_l2 null; not_run",
        "elapsed_sec": round(time.perf_counter() - started, 3),
    }
    write_json_atomic(output_dir / "batch_manifest.json", manifest)
    write_json_atomic(output_dir / "quality_summary.json", {
        "quality_flags": manifest["quality_flags"], "missing_fields": manifest["missing_fields"],
        "date_status": manifest["date_status"], "mapping_status": manifest["mapping_status"],
        "validity": manifest["validity"],
    })
    if max_files is None:
        _build_state(paths, output_dir, preserve_processed_batches=False)
    else:
        manifest["incremental_state_built"] = False
        manifest["incremental_state_note"] = "bounded smoke test does not replace full incremental state"
        write_json_atomic(output_dir / "batch_manifest.json", manifest)
    return manifest


def _snapshot_file_signatures(snapshot_dir: Path) -> list[dict[str, Any]]:
    records: list[dict[str, Any]] = []
    for path in sorted((snapshot_dir / "datasets").rglob("*.parquet")):
        if not path.is_file():
            continue
        stat = path.stat()
        records.append({"path": path.relative_to(snapshot_dir).as_posix(), "bytes": stat.st_size,
                        "mtime_ns": stat.st_mtime_ns, "inode": stat.st_ino})
    return records


def _cache_snapshot_verification(connection: sqlite3.Connection, snapshot_id: str,
                                 snapshot_dir: Path, verification: dict[str, Any]) -> None:
    payload = {
        "snapshot_id": snapshot_id,
        "manifest_sha256": verification["manifest_sha256"],
        "verification": verification,
        "files": _snapshot_file_signatures(snapshot_dir),
    }
    connection.execute("CREATE TABLE IF NOT EXISTS state_meta (key TEXT PRIMARY KEY, value TEXT)")
    connection.execute("INSERT OR REPLACE INTO state_meta VALUES ('verified_snapshot_cache', ?)",
                       (json.dumps(payload, ensure_ascii=False, sort_keys=True),))


def _verify_base_snapshot(paths: Phase2Paths, connection: sqlite3.Connection,
                          base_snapshot: Path) -> tuple[dict[str, Any], str]:
    """Use a stat-validated cache only after this state has verified the base."""
    from .snapshot import verify_snapshot

    manifest_hash = sha256_file(base_snapshot / "manifest.json")
    row = connection.execute("SELECT value FROM state_meta WHERE key='verified_snapshot_cache'").fetchone()
    if row:
        try:
            cache = json.loads(row[0])
            if cache.get("snapshot_id") == base_snapshot.name and cache.get("manifest_sha256") == manifest_hash:
                expected = {item["path"]: item for item in cache.get("files", [])}
                actual = {item["path"]: item for item in _snapshot_file_signatures(base_snapshot)}
                if expected == actual:
                    verification = dict(cache["verification"])
                    verification["snapshot_dir"] = str(base_snapshot)
                    verification["verification_mode"] = "metadata_cache"
                    verification["full_hash_verified_this_call"] = False
                    return verification, "metadata_cache"
        except (KeyError, TypeError, ValueError, json.JSONDecodeError):
            pass
    verification = verify_snapshot(paths.release_root, base_snapshot.name)
    if Path(verification["snapshot_dir"]).resolve() != base_snapshot:
        raise ValueError("base snapshot verification path mismatch")
    verification["verification_mode"] = "full_hash"
    verification["full_hash_verified_this_call"] = True
    connection.commit()
    _cache_snapshot_verification(connection, base_snapshot.name, base_snapshot, verification)
    connection.commit()
    return verification, "full_hash"


def snapshot_dataset_hashes(snapshot_dir: Path | str) -> dict[str, str]:
    """Return sealed dataset hashes, or ``{}`` when the manifest is unavailable."""
    manifest = read_json(Path(snapshot_dir) / "manifest.json", {})
    datasets = manifest.get("datasets", {}) if isinstance(manifest, dict) else {}
    return {
        str(name): str(meta.get("sha256"))
        for name, meta in datasets.items()
        if isinstance(meta, dict) and meta.get("sha256")
    }


def _dataset_part_path(path: Path, snapshot_dir: Path) -> str:
    return path.relative_to(snapshot_dir).as_posix()


def _rebuild_part_index(connection: sqlite3.Connection, snapshot_dir: Path) -> int:
    """Populate exact message-id to Parquet-part pointers from a sealed snapshot."""
    connection.execute(
        "CREATE TABLE IF NOT EXISTS dataset_part ("
        "message_id TEXT PRIMARY KEY, current_part_path TEXT, classification_part_path TEXT, "
        "standard_part_path TEXT, history_part_path TEXT)"
    )
    connection.execute("DELETE FROM dataset_part")
    count = 0
    upsert = (
        "INSERT INTO dataset_part(message_id,current_part_path,classification_part_path,standard_part_path,history_part_path) "
        "VALUES (?,?,?,?,?) ON CONFLICT(message_id) DO UPDATE SET "
        "current_part_path=COALESCE(excluded.current_part_path,dataset_part.current_part_path), "
        "classification_part_path=COALESCE(excluded.classification_part_path,dataset_part.classification_part_path), "
        "standard_part_path=COALESCE(excluded.standard_part_path,dataset_part.standard_part_path), "
        "history_part_path=COALESCE(excluded.history_part_path,dataset_part.history_part_path)"
    )
    connection.execute(
        "CREATE TABLE IF NOT EXISTS history_observation_part ("
        "observation_id TEXT PRIMARY KEY, message_id TEXT, history_part_path TEXT)"
    )
    connection.execute("DELETE FROM history_observation_part")
    for dataset in ("current_message_index", "classification_input", "standard_observations", "history_versions"):
        dataset_dir = _dataset_dir(snapshot_dir, dataset)
        for path in parquet_paths(dataset_dir):
            relative = path.relative_to(dataset_dir).as_posix()
            if dataset == "standard_observations":
                columns = ["message_id", "is_current"]
            elif dataset == "history_versions":
                columns = ["source_observation_id", "message_id"]
            else:
                columns = ["message_id"]
            for batch in iter_parquet_batches([path], columns=columns, batch_size=5_000):
                values = []
                history_values = []
                for row in rows_as_dicts(batch):
                    if dataset == "standard_observations" and row.get("is_current") is not True:
                        continue
                    values.append((
                        row["message_id"],
                        relative if dataset == "current_message_index" else None,
                        relative if dataset == "classification_input" else None,
                        relative if dataset == "standard_observations" else None,
                        relative if dataset == "history_versions" else None,
                    ))
                    if dataset == "history_versions":
                        history_values.append((row["source_observation_id"], row["message_id"], relative))
                connection.executemany(upsert, values)
                if history_values:
                    connection.executemany("INSERT OR REPLACE INTO history_observation_part VALUES (?,?,?)", history_values)
                count += len(values)
    connection.execute("CREATE TABLE IF NOT EXISTS state_meta (key TEXT PRIMARY KEY, value TEXT)")
    connection.execute("INSERT OR REPLACE INTO state_meta VALUES ('part_index_snapshot_id', ?)", (snapshot_dir.name,))
    connection.commit()
    return count


def _ensure_part_index(connection: sqlite3.Connection, snapshot_dir: Path) -> dict[str, Any]:
    has_table = connection.execute(
        "SELECT 1 FROM sqlite_master WHERE type='table' AND name='dataset_part'"
    ).fetchone()
    indexed_snapshot = None
    if has_table:
        columns = {row[1] for row in connection.execute("PRAGMA table_info(dataset_part)")}
        if "standard_part_path" not in columns:
            connection.execute("ALTER TABLE dataset_part ADD COLUMN standard_part_path TEXT")
        if "history_part_path" not in columns:
            connection.execute("ALTER TABLE dataset_part ADD COLUMN history_part_path TEXT")
        has_history_table = connection.execute(
            "SELECT 1 FROM sqlite_master WHERE type='table' AND name='history_observation_part'"
        ).fetchone()
        if "standard_part_path" not in columns or "history_part_path" not in columns or not has_history_table:
            connection.commit()
            has_table = False
        row = connection.execute("SELECT value FROM state_meta WHERE key='part_index_snapshot_id'").fetchone()
        indexed_snapshot = row[0] if row else None
    if has_table and indexed_snapshot == snapshot_dir.name:
        count = connection.execute("SELECT COUNT(*) FROM dataset_part").fetchone()[0]
        return {"part_index_rows": int(count), "part_index_built": False, "part_index_snapshot_id": indexed_snapshot}
    count = _rebuild_part_index(connection, snapshot_dir)
    return {"part_index_rows": count, "part_index_built": True, "part_index_snapshot_id": snapshot_dir.name}


def _build_state(paths: Phase2Paths, snapshot_dir: Path, snapshot_id: str | None = None,
                 *, preserve_processed_batches: bool = True) -> dict[str, Any]:
    """Build a disk-backed incremental matching index without duplicating full text.

    The database is built in a disposable temp file with journaling disabled for
    speed.  It is never used until it has been closed and atomically replaced;
    a crash therefore leaves either the old complete state or no replacement.
    Normal incremental commits use SQLite's default durable journal/synchronous
    settings.  Processed batch ids survive content rebuilds after rollback.
    """
    state_path = paths.state_dir / "current_index.sqlite"
    temp_path = paths.state_dir / "current_index.sqlite.tmp"
    processed_batches: list[tuple[Any, ...]] = []
    if preserve_processed_batches and state_path.is_file():
        old = sqlite3.connect(str(state_path))
        try:
            exists = old.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='processed_batches'").fetchone()
            if exists:
                processed_batches = old.execute("SELECT batch_id,file_sha256,snapshot_id,processed_at FROM processed_batches").fetchall()
        finally:
            old.close()
    if temp_path.exists():
        temp_path.unlink()
    connection = sqlite3.connect(str(temp_path))
    count = 0
    part_count = 0
    try:
        connection.execute("PRAGMA journal_mode=OFF")
        connection.execute("PRAGMA synchronous=OFF")
        connection.execute("PRAGMA temp_store=FILE")
        connection.execute(
            "CREATE TABLE current_message (identity_key TEXT PRIMARY KEY, message_id TEXT, observation_id TEXT, "
            "source_file_id TEXT, source_order INTEGER, source_rank INTEGER, version_no INTEGER, content_hash TEXT, "
            "field_state_json TEXT, collected_at TEXT)"
        )
        connection.execute("CREATE TABLE state_meta (key TEXT PRIMARY KEY, value TEXT)")
        connection.execute("INSERT INTO state_meta VALUES ('snapshot_id', ?)", (snapshot_id or "",))
        connection.execute("CREATE TABLE processed_batches (batch_id TEXT PRIMARY KEY, file_sha256 TEXT, snapshot_id TEXT, processed_at TEXT)")
        # current_message_index remains authoritative after incremental updates.
        # Incremental writes mark superseded standard/history rows non-current;
        # the disk-backed key table also protects legacy snapshots without holding
        # millions of observation ids in a Python set.
        connection.execute("CREATE TABLE _current_observation (observation_id TEXT PRIMARY KEY)")
        connection.execute("CREATE TABLE _standard_batch (observation_id TEXT PRIMARY KEY, is_current INTEGER)")
        current_buffer: list[tuple[str]] = []
        for path in parquet_paths(_dataset_dir(snapshot_dir, "current_message_index")):
            for batch in iter_parquet_batches([path], columns=["observation_id"], batch_size=5_000):
                current_buffer.extend((value,) for value in batch.column(0).to_pylist())
                if len(current_buffer) >= 5_000:
                    connection.executemany("INSERT OR IGNORE INTO _current_observation VALUES (?)", current_buffer)
                    current_buffer.clear()
        if current_buffer:
            connection.executemany("INSERT OR IGNORE INTO _current_observation VALUES (?)", current_buffer)
        buffer: list[tuple[Any, ...]] = []
        for batch in iter_parquet_batches(parquet_paths(_dataset_dir(snapshot_dir, "standard_observations")), batch_size=5_000):
            connection.execute("DELETE FROM _standard_batch")
            connection.executemany(
                "INSERT INTO _standard_batch VALUES (?,?)",
                [(row["source_observation_id"], int(row.get("is_current") is True))
                 for row in rows_as_dicts(batch)],
            )
            matched_ids = {
                row[0] for row in connection.execute(
                    "SELECT b.observation_id FROM _standard_batch b "
                    "JOIN _current_observation c ON c.observation_id=b.observation_id WHERE b.is_current=1"
                )
            }
            for row in rows_as_dicts(batch):
                if row.get("is_current") is not True or row.get("source_observation_id") not in matched_ids:
                    continue
                buffer.append((
                    row.get("identity_key"), row.get("message_id"), row.get("source_observation_id"),
                    row.get("source_file_id"), row.get("source_order"), row.get("source_rank"),
                    row.get("version_no"), row.get("content_hash"), _field_state(row), row.get("collected_at"),
                ))
                count += 1
                if len(buffer) >= 5_000:
                    connection.executemany("INSERT INTO current_message VALUES (?,?,?,?,?,?,?,?,?,?)", buffer)
                    buffer.clear()
        if buffer:
            connection.executemany("INSERT INTO current_message VALUES (?,?,?,?,?,?,?,?,?,?)", buffer)
        connection.execute("DROP TABLE _standard_batch")
        connection.execute("DROP TABLE _current_observation")
        connection.commit()
        connection.execute("CREATE INDEX idx_current_observation ON current_message(observation_id)")
        if processed_batches:
            connection.executemany("INSERT INTO processed_batches VALUES (?,?,?,?)", processed_batches)
        part_count = _rebuild_part_index(connection, snapshot_dir)
        connection.commit()
    finally:
        connection.close()
    with temp_path.open("r+b") as handle:
        os.fsync(handle.fileno())
    temp_path.replace(state_path)
    return {"current_messages_indexed": count, "part_index_rows": part_count,
            "state_path": str(state_path), "state_bytes": state_path.stat().st_size}


def rebuild_incremental_state(paths: Phase2Paths, snapshot_dir: Path, *,
                             preserve_processed_batches: bool = True,
                             lock_timeout: float = 30.0) -> dict[str, Any]:
    """Rebuild state under the writer lock; direct rebuild preserves batch history."""
    from .snapshot import candidate_writer_lock
    snapshot_dir = Path(snapshot_dir).resolve()
    with candidate_writer_lock(paths.release_root, timeout=lock_timeout):
        return _rebuild_incremental_state_unlocked(
            paths, snapshot_dir, preserve_processed_batches=preserve_processed_batches
        )


def _rebuild_incremental_state_unlocked(paths: Phase2Paths, snapshot_dir: Path, *,
                                        preserve_processed_batches: bool) -> dict[str, Any]:
    return _build_state(paths, snapshot_dir / "datasets", snapshot_id=snapshot_dir.name,
                        preserve_processed_batches=preserve_processed_batches)


def prune_processed_batches_to_snapshot(paths: Phase2Paths, target: Path | str, *,
                                       lock_timeout: float = 30.0) -> dict[str, Any]:
    """Keep replay ids only for snapshots in target's base-snapshot lineage."""
    from .snapshot import candidate_writer_lock
    target = Path(target).resolve()
    with candidate_writer_lock(paths.release_root, timeout=lock_timeout):
        return _prune_processed_batches_to_snapshot_unlocked(paths, target)


def _batch_lineage_status(paths: Phase2Paths, target: Path, batch_id: str, file_sha256: str) -> str | None:
    current = target.resolve()
    seen: set[str] = set()
    lineage_included = False
    while True:
        if current.name in seen:
            raise RuntimeError("snapshot base lineage contains a cycle")
        seen.add(current.name)
        manifest_path = current / "manifest.json"
        if not manifest_path.is_file():
            raise RuntimeError(f"snapshot lineage manifest missing: {current}")
        manifest = read_json(manifest_path, {})
        if manifest.get("batch_type") == "incremental_candidate" and not manifest.get("incremental_sources"):
            raise RuntimeError(f"incremental snapshot lineage source registry missing: {current}")
        included = False
        for source in manifest.get("incremental_sources", []):
            if source.get("batch_id") == batch_id:
                if source.get("file_sha256") != file_sha256:
                    raise ValueError("batch_id already exists in snapshot lineage with a different file hash")
                included = True
        lineage_included = lineage_included or included
        base_value = manifest.get("base_snapshot")
        if not base_value:
            return "included" if lineage_included else None
        base = Path(base_value)
        if not base.is_absolute():
            base = paths.release_root / "snapshots" / base
        current = base.resolve()


def _prune_processed_batches_to_snapshot_unlocked(paths: Phase2Paths, target: Path) -> dict[str, Any]:
    lineage: set[str] = set()
    batch_ids: set[str] = set()
    current = target
    while True:
        if current.name in lineage:
            raise RuntimeError("snapshot base lineage contains a cycle")
        lineage.add(current.name)
        manifest_path = current / "manifest.json"
        if not manifest_path.is_file():
            raise RuntimeError(f"snapshot lineage manifest missing: {current}")
        manifest = read_json(manifest_path, {})
        if manifest.get("batch_type") == "incremental_candidate" and not manifest.get("incremental_sources"):
            raise RuntimeError(f"incremental snapshot lineage source registry missing: {current}")
        for source in manifest.get("incremental_sources", []):
            if source.get("batch_id"):
                batch_ids.add(str(source["batch_id"]))
        base_value = manifest.get("base_snapshot")
        if not base_value:
            break
        base = Path(base_value)
        if not base.is_absolute():
            base = paths.release_root / "snapshots" / base
        base = base.resolve()
        if not base.is_dir():
            raise RuntimeError(f"snapshot lineage base missing: {base}")
        current = base
    state_path = paths.state_dir / "current_index.sqlite"
    if not state_path.is_file():
        return {"state_path": str(state_path), "lineage_snapshots": sorted(lineage),
                "kept_batch_ids": sorted(batch_ids), "pruned": 0, "status": "not_present"}
    connection = sqlite3.connect(str(state_path))
    try:
        connection.execute("CREATE TABLE IF NOT EXISTS processed_batches (batch_id TEXT PRIMARY KEY, file_sha256 TEXT, snapshot_id TEXT, processed_at TEXT)")
        existing_rows = connection.execute("SELECT batch_id,file_sha256 FROM processed_batches").fetchall()
        prune_rows = [(row[0], row[1]) for row in existing_rows if row[0] not in batch_ids]
        prune_ids = [row[0] for row in prune_rows]
        connection.executemany("DELETE FROM processed_batches WHERE batch_id=?", [(value,) for value in prune_ids])
        connection.commit()
    finally:
        connection.close()
    cleaned_staging: list[str] = []
    staging_root = (paths.candidate_root / "staging").resolve()
    for pruned_id, file_sha256 in prune_rows:
        staging = (staging_root / _safe_staging_component(pruned_id)).resolve()
        if staging.parent != staging_root or not staging.exists():
            continue
        marker = staging / "batch_manifest.json"
        if marker.is_file():
            manifest = read_json(marker, {})
            if manifest.get("batch_id") != pruned_id or manifest.get("input", {}).get("file_sha256") != file_sha256:
                raise RuntimeError(f"refusing to clean unverified pruned staging: {staging}")
        elif any(staging.iterdir()):
            raise RuntimeError(f"refusing to clean pruned staging without manifest: {staging}")
        shutil.rmtree(staging)
        cleaned_staging.append(str(staging))
    return {"state_path": str(state_path), "lineage_snapshots": sorted(lineage),
            "kept_batch_ids": sorted(batch_ids), "pruned_batch_ids": sorted(prune_ids),
            "pruned": len(prune_ids), "cleaned_staging": cleaned_staging, "status": "pruned"}


def _ensure_skip_state_binding(paths: Phase2Paths, base_snapshot: Path) -> None:
    state_path = paths.state_dir / "current_index.sqlite"
    if not state_path.is_file():
        from .snapshot import verify_snapshot
        verification = verify_snapshot(paths.release_root, base_snapshot.name)
        if not verification.get("valid"):
            raise RuntimeError("cannot skip batch: base snapshot verification failed and state is absent")
        return
    if _state_snapshot_id(paths) != base_snapshot.name:
        raise RuntimeError("state snapshot binding is stale; rebuild state before idempotent skip")


def _state_snapshot_id(paths: Phase2Paths) -> str | None:
    state_path = paths.state_dir / "current_index.sqlite"
    if not state_path.is_file():
        return None
    connection = sqlite3.connect(str(state_path))
    try:
        exists = connection.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='state_meta'").fetchone()
        if not exists:
            return None
        row = connection.execute("SELECT value FROM state_meta WHERE key='snapshot_id'").fetchone()
        return row[0] if row else None
    finally:
        connection.close()


def set_state_snapshot_id(paths: Phase2Paths, snapshot_id: str, *,
                          lock_timeout: float = 30.0) -> dict[str, Any]:
    """Update state metadata under the writer lock for identical sealed content."""
    from .snapshot import candidate_writer_lock
    with candidate_writer_lock(paths.release_root, timeout=lock_timeout):
        return _set_state_snapshot_id_unlocked(paths, snapshot_id)


def _set_state_snapshot_id_unlocked(paths: Phase2Paths, snapshot_id: str) -> dict[str, Any]:
    state_path = paths.state_dir / "current_index.sqlite"
    if not state_path.is_file():
        raise FileNotFoundError("incremental state missing; run process-history first")
    connection = sqlite3.connect(str(state_path))
    try:
        connection.execute("CREATE TABLE IF NOT EXISTS state_meta (key TEXT PRIMARY KEY, value TEXT)")
        connection.execute("INSERT OR REPLACE INTO state_meta VALUES ('snapshot_id', ?)", (snapshot_id,))
        connection.execute("INSERT OR REPLACE INTO state_meta VALUES ('part_index_snapshot_id', ?)", (snapshot_id,))
        connection.commit()
    finally:
        connection.close()
    return {"snapshot_id": snapshot_id, "state_path": str(state_path), "content_rebuild_required": False}


def _coerce_collected_at(value: Any) -> dt.datetime | None:
    if value is None or value == "":
        return None
    if isinstance(value, dt.datetime):
        result = value
    else:
        text = str(value).strip().replace("Z", "+00:00")
        result = dt.datetime.fromisoformat(text)
    if result.tzinfo is None:
        from zoneinfo import ZoneInfo
        result = result.replace(tzinfo=ZoneInfo("Asia/Shanghai"))
    return result.astimezone(dt.timezone.utc)


def _hash_text(value: str) -> str:
    return hashlib.sha256(value.encode("utf-8")).hexdigest()


def _phase1_row_from_batch(raw: dict[str, Any], *, batch_id: str, batch_sha256: str,
                           source_order: int, source_rank: int, audit_date: dt.date,
                           official_to_internal: dict[str, str] | None = None,
                           city_aliases: dict[str, str] | None = None) -> dict[str, Any]:
    from national_agent.pipeline.normalization import is_stable_link, normalize_link, parse_temporal

    platform_value = raw.get("platform_id")
    if str(platform_value or "").strip().lower() in {"", "unknown", "未知"}:
        platform_value = raw.get("source_id")
    platform = str(platform_value or "").strip().lower() or "unknown"
    official_city = str(raw.get("city_code") or "").strip()
    if official_city.lower() in {"unknown", "未知"}:
        official_city = ""
    city_name = str(raw.get("city") or "").strip()
    province = str(raw.get("province") or "").strip() or "unknown"
    provided_city = str(raw.get("internal_city_id") or raw.get("source_city_id") or "").strip()
    if provided_city.lower() in {"unknown", "未知"}:
        provided_city = ""
    city_code = (provided_city or (official_to_internal or {}).get(official_city) or
                 (city_aliases or {}).get(f"{province}\0{city_name}") or
                 (city_aliases or {}).get(f"{province}\0{provided_city}") or
                 (city_aliases or {}).get(city_name) or (city_aliases or {}).get(provided_city) or "unknown")
    external_id_value = raw.get("external_id")
    external_id = None if external_id_value is None else str(external_id_value).strip() or None
    message_time = parse_temporal(raw.get("post_date"), audit_date)
    reply_time = parse_temporal(raw.get("reply_date"), audit_date)
    link_raw = raw.get("source_url")
    link = normalize_link(link_raw)
    raw_hash = _hash_text(json.dumps(raw, ensure_ascii=False, sort_keys=True, default=str, separators=(",", ":")))
    source_file_id = f"batch:{batch_id}"
    source_observation_id = "obs_" + _hash_text(f"{batch_id}|{source_order}|{raw_hash}")[:32]
    normalized_city_scope = re.sub(r"\s+", "", city_name)
    if normalized_city_scope.endswith("市"):
        normalized_city_scope = normalized_city_scope[:-1]
    if city_code != "unknown":
        city_scope = city_code
    elif official_city:
        city_scope = f"official:{official_city}"
    else:
        city_scope = f"unknown:{province}:{normalized_city_scope or 'unknown'}"
    quality_flags = ["unresolved_city_scope"] if city_code == "unknown" and city_name else []
    if city_code == "unknown" and official_city and "internal_mapping_unresolved" not in quality_flags:
        quality_flags.append("internal_mapping_unresolved")
    provided_identity = (str(raw.get("identity_key") or "").strip().lower()
                         if raw.get("preserve_identity_key") is True and raw.get("synthetic") is True else "")
    if re.fullmatch(r"[0-9a-f]{64}", provided_identity):
        identity_key = provided_identity
        identity_type = "provided_identity_key"
    else:
        if link and is_stable_link(link):
            basis = "link|" + link
            identity_type = "original_link"
        elif external_id and platform != "unknown":
            basis = f"platform_id|{platform}|{city_scope}|{external_id}"
            identity_type = "platform_message_id"
        else:
            basis = f"source_raw|{source_file_id}|{raw_hash}"
            identity_type = "source_raw_hash"
        identity_key = _hash_text(basis)
    message_id = "msg_" + _hash_text("message|" + identity_key)[:32]
    content_payload = json.dumps([
        raw.get("title"), raw.get("content"), raw.get("reply"), raw.get("dept"),
        raw.get("post_date"), raw.get("reply_date"), raw.get("ctype_raw"),
    ], ensure_ascii=False, sort_keys=True, default=str)
    return {
        "record_id": "rec_" + _hash_text("record|" + identity_key)[:32],
        "message_id": message_id,
        "source_observation_id": source_observation_id,
        "source_file_id": source_file_id,
        "source_file_path": None,
        "source_file_sha256": batch_sha256,
        "source_role": "incremental",
        "source_rank": source_rank,
        "source_order": source_order,
        "source_schema": "rads_ingest_v1",
        "source_sheet": None,
        "source_row": source_order,
        "source_line": source_order,
        "source_json_pointer": f"/{source_order - 1}",
        "source_pointer": f"batch:{batch_id}:row:{source_order}",
        "platform_key": platform,
        "platform_name": platform,
        "source_city_code": city_code,
        "source_city_name": raw.get("city"),
        "source_province_name": raw.get("province"),
        "city_confidence": "provided" if city_code != "unknown" else "unknown",
        "platform_confidence": "provided" if platform != "unknown" else "unknown",
        "record_city_name": raw.get("city"),
        "record_province_name": raw.get("province"),
        "record_district_name": raw.get("district"),
        "message_date": message_time["parsed_date"],
        "reply_date": reply_time["parsed_date"],
        "message_datetime": message_time["parsed_datetime"],
        "reply_datetime": reply_time["parsed_datetime"],
        "message_date_status": message_time["status"],
        "reply_date_status": reply_time["status"],
        "message_date_precision": message_time["precision"],
        "reply_date_precision": reply_time["precision"],
        "message_time_raw": message_time["raw"],
        "reply_time_raw": reply_time["raw"],
        "title": raw.get("title"),
        "body": raw.get("content"),
        "reply_body": raw.get("reply"),
        "department": raw.get("dept"),
        "department_raw": raw.get("dept"),
        "raw_category": raw.get("ctype_raw"),
        "platform_message_id": external_id,
        "original_link": link,
        "original_link_raw": link_raw,
        "raw_hash": raw_hash,
        "content_hash": _hash_text(content_payload),
        "identity_key": identity_key,
        "identity_key_type": identity_type,
        "raw_extension_json": (json.dumps({"raw_official_city_code": official_city}, sort_keys=True)
                               if official_city and city_code == "unknown" else None),
        "version_no": 1,
        "dedupe_reason": "first_observation",
        "duplicate_of_observation_id": None,
        "is_current": True,
        "mapping_version": "mapping-v0.2",
        "pipeline_version": "phase2-incremental-candidate",
        "collected_at": raw.get("collected_at"),
        "batch_id": batch_id,
        "quality_flags": quality_flags,
    }


def _link_or_copy(source: Path, destination: Path) -> None:
    destination.parent.mkdir(parents=True, exist_ok=True)
    try:
        os.link(source, destination)
    except OSError:
        shutil.copy2(source, destination)


def _dataset_dir(snapshot_dir: Path, name: str) -> Path:
    datasets = snapshot_dir / "datasets"
    if datasets.is_dir():
        return datasets / name
    nested = snapshot_dir / name
    return nested if nested.is_dir() else snapshot_dir


def _append_parquet(output_dir: Path, name: str, rows: list[dict[str, Any]], schema: pa.Schema | None = None) -> Path | None:
    if not rows:
        return None
    output_dir.mkdir(parents=True, exist_ok=True)
    path = output_dir / f"part-incremental-{_hash_text(json.dumps(rows[0], sort_keys=True, default=str))[:12]}.parquet"
    write_parquet_atomic(path, _table(rows, schema=schema))
    return path


def _copy_dataset(base_snapshot: Path, staging: Path, name: str,
                  excluded_relative_paths: set[str] | None = None) -> dict[str, Any]:
    """Hardlink/copy unaffected parts without opening any base file for writing."""
    excluded = excluded_relative_paths or set()
    dataset_dir = _dataset_dir(base_snapshot, name)
    copied: list[Path] = []
    hardlinked = 0
    copied_bytes = 0
    linked_bytes = 0
    for source in parquet_paths(dataset_dir):
        dataset_relative = source.relative_to(dataset_dir).as_posix()
        if dataset_relative in excluded:
            continue
        destination = staging / name / source.relative_to(dataset_dir)
        _link_or_copy(source, destination)
        copied.append(destination)
        size = source.stat().st_size
        if os.path.samefile(source, destination):
            hardlinked += 1
            linked_bytes += size
        else:
            copied_bytes += size
    return {"files": len(copied), "hardlinked_files": hardlinked, "copied_files": len(copied) - hardlinked,
            "hardlinked_bytes": linked_bytes, "copied_bytes": copied_bytes}


def _part_groups_for_messages(connection: sqlite3.Connection, dataset: str,
                              message_ids: set[str]) -> dict[str, set[str]]:
    column = {
        "current_message_index": "current_part_path",
        "classification_input": "classification_part_path",
        "standard_observations": "standard_part_path",
        "history_versions": "history_part_path",
    }[dataset]
    groups: dict[str, set[str]] = {}
    ordered = sorted(message_ids)
    for offset in range(0, len(ordered), 500):
        chunk = ordered[offset:offset + 500]
        placeholders = ",".join("?" for _ in chunk)
        rows = connection.execute(
            f"SELECT message_id,{column} FROM dataset_part WHERE message_id IN ({placeholders})", chunk
        ).fetchall()
        for message_id, part_path in rows:
            if part_path:
                groups.setdefault(str(part_path), set()).add(str(message_id))
    return groups


def _rewrite_affected_parts(base_snapshot: Path, staging: Path, name: str,
                            message_ids: set[str], connection: sqlite3.Connection, *,
                            mark_non_current: bool = False) -> dict[str, Any]:
    """Rewrite only exact parts named by the persisted message-id part index."""
    groups = _part_groups_for_messages(connection, name, message_ids)
    metrics = _copy_dataset(base_snapshot, staging, name, set(groups))
    metrics.update({"parts_scanned": 0, "parts_rewritten": 0, "rows_read": 0, "rows_written": 0,
                    "bytes_read": 0, "bytes_written": 0})
    dataset_dir = _dataset_dir(base_snapshot, name)
    for part_relative in sorted(groups):
        relative = Path(part_relative)
        if relative.is_absolute() or ".." in relative.parts:
            raise ValueError(f"unsafe dataset part path: {part_relative}")
        source = dataset_dir / relative
        if not source.is_file():
            raise FileNotFoundError(f"indexed dataset part missing: {source}")
        destination = staging / name / relative
        destination.parent.mkdir(parents=True, exist_ok=True)
        temp_path = destination.with_name(destination.name + ".rewrite.tmp")
        writer: pq.ParquetWriter | None = None
        affected = groups[part_relative]
        rows_read = 0
        rows_written = 0
        try:
            for batch in iter_parquet_batches([source], batch_size=5_000):
                rows_read += batch.num_rows
                mask = pc.is_in(batch.column(batch.schema.get_field_index("message_id")),
                                value_set=pa.array(sorted(affected), type=pa.string()))
                if mark_non_current:
                    current_index = batch.schema.get_field_index("is_current")
                    updated_current = pc.if_else(mask, False, batch.column(current_index))
                    output_batch = batch.set_column(current_index, batch.schema.field(current_index), updated_current)
                else:
                    output_batch = batch.filter(pc.invert(mask))
                if output_batch.num_rows == 0:
                    continue
                if writer is None:
                    writer = pq.ParquetWriter(temp_path, output_batch.schema, compression="zstd")
                writer.write_table(pa.Table.from_batches([output_batch]))
                rows_written += output_batch.num_rows
        finally:
            if writer is not None:
                writer.close()
        if temp_path.exists():
            os.replace(temp_path, destination)
            _fsync_path(destination)
        metrics["parts_scanned"] += 1
        metrics["parts_rewritten"] += int(temp_path.exists() or rows_written > 0)
        metrics["rows_read"] += rows_read
        metrics["rows_written"] += rows_written
        metrics["bytes_read"] += source.stat().st_size
        if destination.exists():
            metrics["bytes_written"] += destination.stat().st_size
    return metrics


def _rewrite_history_updates(base_snapshot: Path, staging: Path,
                             updates: dict[str, tuple[str, str]],
                             connection: sqlite3.Connection) -> dict[str, Any]:
    """Mark superseded base history events in place without inserting duplicates."""
    groups: dict[str, set[str]] = {}
    ordered = sorted(updates)
    for offset in range(0, len(ordered), 500):
        chunk = ordered[offset:offset + 500]
        placeholders = ",".join("?" for _ in chunk)
        rows = connection.execute(
            f"SELECT observation_id,history_part_path FROM history_observation_part WHERE observation_id IN ({placeholders})",
            chunk,
        ).fetchall()
        for observation_id, part_path in rows:
            if not part_path:
                raise RuntimeError(f"history part index missing for observation: {observation_id}")
            groups.setdefault(str(part_path), set()).add(str(observation_id))
    found = {observation_id for values in groups.values() for observation_id in values}
    missing = set(updates) - found
    if missing:
        raise RuntimeError(f"history observation part index missing for {len(missing)} superseded observations")
    metrics = _copy_dataset(base_snapshot, staging, "history_versions", set(groups))
    metrics.update({"parts_scanned": 0, "parts_rewritten": 0, "rows_read": 0, "rows_written": 0,
                    "bytes_read": 0, "bytes_written": 0})
    dataset_dir = _dataset_dir(base_snapshot, "history_versions")
    for part_relative in sorted(groups):
        relative = Path(part_relative)
        if relative.is_absolute() or ".." in relative.parts:
            raise ValueError(f"unsafe history part path: {part_relative}")
        source = dataset_dir / relative
        if not source.is_file():
            raise FileNotFoundError(f"indexed history part missing: {source}")
        destination = staging / "history_versions" / relative
        destination.parent.mkdir(parents=True, exist_ok=True)
        temp_path = destination.with_name(destination.name + ".rewrite.tmp")
        writer: pq.ParquetWriter | None = None
        affected = groups[part_relative]
        rows_read = 0
        try:
            for batch in iter_parquet_batches([source], batch_size=5_000):
                rows_read += batch.num_rows
                observation_index = batch.schema.get_field_index("source_observation_id")
                observation_values = batch.column(observation_index).to_pylist()
                mask = pc.is_in(batch.column(observation_index),
                                value_set=pa.array(sorted(affected), type=pa.string()))
                duplicate_index = batch.schema.get_field_index("duplicate_of_observation_id")
                duplicate_values = [updates[value][1] if value in updates else batch.column(duplicate_index)[index].as_py()
                                    for index, value in enumerate(observation_values)]
                current_index = batch.schema.get_field_index("is_current")
                reason_index = batch.schema.get_field_index("dedupe_reason")
                output_batch = batch.set_column(duplicate_index, batch.schema.field(duplicate_index),
                                                pc.if_else(mask, pa.array(duplicate_values, type=pa.string()),
                                                           batch.column(duplicate_index)))
                output_batch = output_batch.set_column(current_index, output_batch.schema.field(current_index),
                                                       pc.if_else(mask, False, output_batch.column(current_index)))
                output_batch = output_batch.set_column(reason_index, output_batch.schema.field(reason_index),
                                                       pc.if_else(mask, pa.array(["superseded_content"] * batch.num_rows, type=pa.string()),
                                                                  output_batch.column(reason_index)))
                if writer is None:
                    writer = pq.ParquetWriter(temp_path, output_batch.schema, compression="zstd")
                writer.write_table(pa.Table.from_batches([output_batch]))
        finally:
            if writer is not None:
                writer.close()
        if temp_path.exists():
            os.replace(temp_path, destination)
            _fsync_path(destination)
        metrics["parts_scanned"] += 1
        metrics["parts_rewritten"] += 1
        metrics["rows_read"] += rows_read
        metrics["rows_written"] += rows_read
        metrics["bytes_read"] += source.stat().st_size
        metrics["bytes_written"] += destination.stat().st_size
    return metrics


def _current_snapshot(paths: Phase2Paths) -> Path:
    pointer = paths.release_root / "CURRENT"
    if not pointer.is_file():
        raise FileNotFoundError("no candidate CURRENT pointer; build and publish a snapshot first")
    target = (paths.release_root / pointer.read_text(encoding="utf-8").strip()).resolve()
    if not target.is_relative_to(paths.release_root.resolve()):
        raise ValueError("candidate CURRENT pointer escapes release root")
    return target


def _checkpoint_path(paths: Phase2Paths, batch_id: str) -> Path:
    directory = paths.state_dir / "incremental_checkpoints"
    return directory / (hashlib.sha256(batch_id.encode("utf-8")).hexdigest() + ".json")


def _checkpoint_safe(value: Any) -> Any:
    if isinstance(value, (dt.datetime, dt.date)):
        return value.isoformat()
    if isinstance(value, Path):
        return str(value)
    if isinstance(value, dict):
        return {str(key): _checkpoint_safe(item) for key, item in value.items()}
    if isinstance(value, (list, tuple)):
        return [_checkpoint_safe(item) for item in value]
    return value


def _write_checkpoint(paths: Phase2Paths, batch_id: str, checkpoint: dict[str, Any]) -> Path:
    path = _checkpoint_path(paths, batch_id)
    write_json_atomic(path, _checkpoint_safe(checkpoint))
    return path


def _remove_checkpoint(paths: Phase2Paths, batch_id: str) -> None:
    _checkpoint_path(paths, batch_id).unlink(missing_ok=True)


def _staging_file_signatures(output_dir: Path, base_snapshot: Path) -> list[dict[str, Any]]:
    """Hash new staging files once; reuse verified base hashes for hardlinks."""
    base_records = {
        record["path"]: record
        for record in read_json(base_snapshot / "manifest.json", {}).get("files", [])
        if isinstance(record, dict) and record.get("path")
    }
    records: list[dict[str, Any]] = []
    for path in sorted(output_dir.rglob("*")):
        if not path.is_file():
            continue
        stat = path.stat()
        relative = path.relative_to(output_dir).as_posix()
        snapshot_relative = relative
        if relative.startswith("standard_observations/") or relative.startswith("current_message_index/") \
                or relative.startswith("classification_input/") or relative.startswith("history_versions/"):
            dataset, _, remainder = relative.partition("/")
            snapshot_relative = f"datasets/{dataset}/{remainder}"
        base_record = base_records.get(snapshot_relative)
        reused = False
        if base_record is not None and path.suffix.lower() == ".parquet":
            base_path = base_snapshot / base_record["path"]
            reused = base_path.is_file() and os.path.samefile(base_path, path)
        records.append({
            "path": relative, "bytes": stat.st_size, "mtime_ns": stat.st_mtime_ns, "inode": stat.st_ino,
            "sha256": str(base_record["sha256"]) if reused else sha256_file(path),
            "hash_source": "verified_base_hardlink" if reused else "new_file",
        })
    return records


def _verify_staging_checkpoint(output_dir: Path, base_snapshot: Path,
                               records: list[dict[str, Any]]) -> None:
    expected = {record["path"]: record for record in records}
    actual_paths = {path.relative_to(output_dir).as_posix() for path in output_dir.rglob("*") if path.is_file()}
    if set(expected) != actual_paths:
        raise RuntimeError("prepared checkpoint staging file set changed")
    for relative, record in expected.items():
        path = output_dir / relative
        stat = path.stat()
        if stat.st_size != record["bytes"] or stat.st_mtime_ns != record["mtime_ns"] or stat.st_ino != record["inode"]:
            raise RuntimeError(f"prepared checkpoint staging signature changed: {relative}")
        if record.get("hash_source") == "new_file" and sha256_file(path) != record["sha256"]:
            raise RuntimeError(f"prepared checkpoint staging sha256 changed: {relative}")
        if record.get("hash_source") == "verified_base_hardlink":
            snapshot_relative = relative
            if relative.split("/", 1)[0] in {"standard_observations", "current_message_index", "classification_input", "history_versions"}:
                dataset, _, remainder = relative.partition("/")
                snapshot_relative = f"datasets/{dataset}/{remainder}"
            base_path = base_snapshot / snapshot_relative
            if not base_path.is_file() or not os.path.samefile(base_path, path):
                raise RuntimeError(f"prepared checkpoint base hardlink changed: {relative}")


def _verify_sealed_checkpoint(snapshot_dir: Path, staging_records: list[dict[str, Any]]) -> None:
    sealed = {
        record["path"]: record.get("sha256")
        for record in read_json(snapshot_dir / "manifest.json", {}).get("files", [])
        if isinstance(record, dict) and record.get("path")
    }
    expected_paths: set[str] = set()
    for record in staging_records:
        relative = record["path"]
        if not relative.endswith(".parquet"):
            continue
        dataset, _, remainder = relative.partition("/")
        snapshot_relative = f"datasets/{dataset}/{remainder}"
        expected_paths.add(snapshot_relative)
        if sealed.get(snapshot_relative) != record["sha256"]:
            raise RuntimeError(f"sealed snapshot does not match prepared checkpoint: {snapshot_relative}")
        sealed_path = snapshot_dir / snapshot_relative
        if sha256_file(sealed_path) != record["sha256"]:
            raise RuntimeError(f"sealed snapshot content changed after prepared checkpoint: {snapshot_relative}")
    if set(sealed) != expected_paths:
        raise RuntimeError("sealed snapshot Parquet file set does not match prepared checkpoint")


def _reset_incomplete_staging(paths: Phase2Paths, output_dir: Path) -> None:
    """Remove only an owned incomplete staging tree after verifying its path."""
    staging_root = (paths.candidate_root / "staging").resolve()
    resolved = output_dir.resolve()
    if resolved == staging_root or not resolved.is_relative_to(staging_root):
        raise ValueError(f"refusing to reset unexpected staging path: {output_dir}")
    if resolved.exists():
        shutil.rmtree(resolved)
    resolved.mkdir(parents=True, exist_ok=True)


def process_incremental(
    paths: Phase2Paths,
    batch_path: Path,
    *,
    batch_id: str | None = None,
    audit_date: dt.date | None = None,
    base_snapshot: Path | None = None,
    output_dir: Path | None = None,
    publish: bool = False,
    lock_timeout: float = 30.0,
) -> dict[str, Any]:
    """Merge a validated batch into a new candidate snapshot without mutating the base.

    The operation is serialized by a cross-process candidate writer lock.  An
    atomic checkpoint makes staging resumable across crashes, including the
    publish-before-state-commit window.  State advances only after a successful
    sealed snapshot and, when requested, a successful atomic publish.
    """
    from .contracts import load_batch_bytes, validate_batch
    from .privacy import redact_record
    from .snapshot import (
        build_candidate_snapshot,
        candidate_writer_lock,
        current_snapshot,
        publish_snapshot,
        verify_snapshot,
    )
    from .standard import load_standard, map_phase1_row
    from .validity import audit_date_from_config, derive_validity

    started = time.perf_counter()
    validation = validate_batch(batch_path, allow_missing_external_id=True)
    if not validation.get("valid", False):
        return {"status": "failed", "validation": validation, "exit_code": 2}
    if len(validation.get("batches", {})) != 1:
        validation["valid"] = False
        validation["errors"].append({"code": "MULTIPLE_BATCH_IDS", "pointer": "file", "field": "batch_id"})
        return {"status": "failed", "validation": validation, "exit_code": 2}
    timings = {"validation_sec": round(time.perf_counter() - started, 6)}
    batch_path = Path(batch_path).resolve()
    batch_sha256 = validation["file_sha256"]
    batch_id = batch_id or validation.get("batch_id") or (
        "phase2-incremental-" + dt.datetime.now(dt.timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    )
    output_dir = _safe_staging_dir(paths, batch_id, output_dir)
    checkpoint_file = _checkpoint_path(paths, batch_id)
    prior_checkpoint = read_json(checkpoint_file, None)
    if base_snapshot is None:
        base_snapshot = Path(prior_checkpoint["base_snapshot"]) if prior_checkpoint else _current_snapshot(paths)
    base_snapshot = Path(base_snapshot).resolve()
    if not base_snapshot.is_dir():
        raise FileNotFoundError(f"base snapshot not found: {base_snapshot}")
    output_dir = Path(output_dir or (paths.candidate_root / "staging" / batch_id)).resolve()
    state_path = paths.state_dir / "current_index.sqlite"
    if not state_path.is_file():
        raise FileNotFoundError("incremental state missing; run process-history first")

    with candidate_writer_lock(paths.release_root, timeout=lock_timeout):
        verified_batch_bytes = batch_path.read_bytes()
        if hashlib.sha256(verified_batch_bytes).hexdigest() != batch_sha256:
            raise ValueError("batch file changed after validation; refusing to stage unverified input")
        if _batch_lineage_status(paths, base_snapshot, batch_id, batch_sha256) == "included":
            _ensure_skip_state_binding(paths, base_snapshot)
            return {"status": "skipped", "batch_id": batch_id, "file_sha256": batch_sha256,
                    "reason": "batch already included in base snapshot lineage"}
        connection = sqlite3.connect(str(state_path), timeout=lock_timeout)
        connection.execute("PRAGMA busy_timeout=%d" % max(1, int(lock_timeout * 1000)))
        try:
            connection.execute("CREATE TABLE IF NOT EXISTS processed_batches (batch_id TEXT PRIMARY KEY, file_sha256 TEXT, snapshot_id TEXT, processed_at TEXT)")
            existing_batch = connection.execute("SELECT file_sha256 FROM processed_batches WHERE batch_id=?", (batch_id,)).fetchone()
            if existing_batch:
                if existing_batch[0] != batch_sha256:
                    raise ValueError("batch_id already processed with a different file hash")
                _ensure_skip_state_binding(paths, base_snapshot)
                _remove_checkpoint(paths, batch_id)
                return {"status": "skipped", "batch_id": batch_id, "file_sha256": batch_sha256,
                        "reason": "idempotent batch replay"}

            checkpoint = read_json(checkpoint_file, None)
            if checkpoint is not None:
                if checkpoint.get("batch_id") != batch_id or checkpoint.get("file_sha256") != batch_sha256:
                    raise ValueError("checkpoint does not match batch id/file hash")
                if bool(checkpoint.get("publish")) != bool(publish):
                    raise ValueError("checkpoint publish mode does not match retry")
                checkpoint_base = Path(checkpoint["base_snapshot"]).resolve()
                checkpoint_output = Path(checkpoint["output_dir"]).resolve()
                if checkpoint_base != base_snapshot or checkpoint_output != output_dir:
                    raise ValueError("checkpoint base/output does not match retry")
                if checkpoint.get("status") == "processing":
                    _reset_incomplete_staging(paths, output_dir)
                    checkpoint = None
                elif checkpoint.get("status") == "committed":
                    raise RuntimeError("committed checkpoint is missing its processed_batches transaction")

            state_rebuilt = False
            if checkpoint is None:
                if output_dir.exists() and any(output_dir.iterdir()):
                    raise FileExistsError(f"staging directory must be empty or have a resumable checkpoint: {output_dir}")
                pointer_id = current_snapshot(paths.release_root)
                if pointer_id not in (None, base_snapshot.name):
                    raise RuntimeError(
                        f"concurrent writer conflict: CURRENT={pointer_id}, requested base={base_snapshot.name}"
                    )
                if _state_snapshot_id(paths) != base_snapshot.name:
                    connection.close()
                    rebuild_incremental_state(paths, base_snapshot)
                    connection = sqlite3.connect(str(state_path), timeout=lock_timeout)
                    connection.execute("PRAGMA busy_timeout=%d" % max(1, int(lock_timeout * 1000)))
                    connection.execute("CREATE TABLE IF NOT EXISTS processed_batches (batch_id TEXT PRIMARY KEY, file_sha256 TEXT, snapshot_id TEXT, processed_at TEXT)")
                    state_rebuilt = True
                part_index_info = _ensure_part_index(connection, base_snapshot)
                base_verification, base_verification_mode = _verify_base_snapshot(paths, connection, base_snapshot)
                timings["state_prepare_sec"] = round(time.perf_counter() - started - timings["validation_sec"], 6)
                output_dir.mkdir(parents=True, exist_ok=True)
                checkpoint = {
                    "version": 1, "status": "processing", "batch_id": batch_id,
                    "file_sha256": batch_sha256, "base_snapshot": str(base_snapshot),
                    "output_dir": str(output_dir), "publish": bool(publish),
                    "state_rebuilt": state_rebuilt, "part_index_info": part_index_info,
                    "base_verification": base_verification, "base_verification_mode": base_verification_mode,
                }
                _write_checkpoint(paths, batch_id, checkpoint)

                standard = load_standard(paths.project_root, paths.config)
                official_codes = _load_official_codes(paths)
                official_to_internal = {code: internal for internal, code in official_codes.items() if code}
                city_aliases = _load_city_identity_aliases(paths)
                audit_date = audit_date or audit_date_from_config(standard)
                source_rank = int(standard.get("incremental_source_rank", 5))
                ingested_at_dt = dt.datetime.now(dt.timezone.utc)
                ingested_at = ingested_at_dt.isoformat()
                records = load_batch_bytes(verified_batch_bytes, batch_path.suffix)
                base_manifest = read_json(base_snapshot / "manifest.json", {})
                base_output = base_manifest.get("output", {})
                new_observations: list[dict[str, Any]] = []
                history_events: list[dict[str, Any]] = []
                conflict_records: list[dict[str, Any]] = []
                history_updates: dict[str, tuple[str, str]] = {}
                replaced_message_ids: set[str] = set()
                superseded_base_message_ids: set[str] = set()
                current_by_message: dict[str, dict[str, Any]] = {}
                classification_by_message: dict[str, dict[str, Any]] = {}
                state_by_identity: dict[str, tuple[Any, ...]] = {}
                overlay: dict[str, tuple[Any, ...]] = {}
                counters: collections.Counter[str] = collections.Counter()
                merge_started = time.perf_counter()

                for source_order, raw in enumerate(records, 1):
                    phase1_row = _phase1_row_from_batch(
                        raw, batch_id=batch_id, batch_sha256=batch_sha256, source_order=source_order,
                        source_rank=source_rank, audit_date=audit_date,
                        official_to_internal=official_to_internal, city_aliases=city_aliases,
                    )
                    row = map_phase1_row(phase1_row, standard, include_masked=False)
                    _apply_official_mapping(row, official_codes)
                    row.update({
                        "message_id": phase1_row["message_id"],
                        "source_observation_id": phase1_row["source_observation_id"],
                        "observation_id": phase1_row["source_observation_id"],
                        "identity_key": phase1_row["identity_key"],
                        "identity_key_type": phase1_row["identity_key_type"],
                        "content_hash": phase1_row["content_hash"],
                        "source_file_id": phase1_row["source_file_id"],
                        "source_row_locator": phase1_row["source_pointer"],
                        "source_rank": source_rank, "source_order": source_order,
                        "source_file_sha256": batch_sha256, "source_role": "incremental",
                        "ingested_at": ingested_at_dt, "batch_id": batch_id,
                        "collected_at": _coerce_collected_at(raw.get("collected_at")),
                    })
                    masked, pii_flags = redact_record({field: row.get(field) for field in ("title", "content", "reply", "dept")})
                    for field in ("title_masked", "content_masked", "reply_masked"):
                        row[field] = masked.get(field)
                    row["quality_flags"] = sorted(set(list(row.get("quality_flags") or []) + list(pii_flags)))
                    validity = derive_validity(row, audit_date)
                    row.update({field: validity[field] for field in VALIDITY_FIELDS})
                    identity = row["identity_key"]
                    old = overlay.get(identity)
                    old_from_base = False
                    if old is None:
                        old = connection.execute(
                            "SELECT message_id,observation_id,source_file_id,source_order,source_rank,version_no,content_hash,field_state_json,collected_at "
                            "FROM current_message WHERE identity_key=?", (identity,),
                        ).fetchone()
                        old_from_base = old is not None
                    if old is None:
                        row["version_no"] = 1
                        row["is_current"] = True
                        row["dedupe_reason"] = "first_observation"
                        counters["new_message"] += 1
                        accept = True
                    else:
                        old_state = _comparable_field_state(old[7])
                        new_state = _comparable_field_state(_field_state(row))
                        changed_fields = sorted(
                            key for key in set(old_state) | set(new_state)
                            if old_state.get(key) != new_state.get(key)
                        )
                        erased_fields = sorted(
                            key for key in changed_fields
                            if old_state.get(key) is not None and new_state.get(key) is None
                        )
                        if not changed_fields:
                            row["version_no"] = int(old[5])
                            row["is_current"] = False
                            row["dedupe_reason"] = "exact_duplicate_current"
                            row["duplicate_of_observation_id"] = old[1]
                            counters["d0_duplicate"] += 1
                            accept = False
                        else:
                            new_collected = str(row.get("collected_at") or "")
                            old_collected = str(old[8] or "")
                            if erased_fields:
                                reason = "empty_field_would_erase_current"
                                accept = False
                            elif source_rank < int(old[4]):
                                reason = "higher_source_priority"
                                accept = True
                            elif source_rank == int(old[4]) and new_collected and old_collected and new_collected > old_collected:
                                reason = "later_collected_at"
                                accept = True
                            elif source_rank == int(old[4]) and row["source_file_id"] == old[2] and source_order > int(old[3]):
                                reason = "later_source_order"
                                accept = True
                            else:
                                reason = "unresolved_conflict"
                                accept = False
                            row["version_no"] = int(old[5]) + (1 if accept else 0)
                            row["is_current"] = accept
                            row["dedupe_reason"] = "updated_current" if accept else "candidate_conflict_unresolved"
                            if not accept:
                                row["duplicate_of_observation_id"] = old[1]
                                conflict_records.append({
                                    "message_id": row["message_id"], "identity_key": identity,
                                    "current_observation_id": old[1],
                                    "candidate_observation_id": row["source_observation_id"],
                                    "candidate_content_hash": row["content_hash"],
                                    "current_content_hash": old[6], "changed_fields": changed_fields,
                                    "erased_fields": erased_fields, "reason": reason,
                                    "resolution": "candidate_conflict_unresolved", "auto_merged": False,
                                })
                            counters["accepted_update" if accept else "candidate_conflict"] += 1
                            counters[f"change:{reason}"] += 1
                            if erased_fields:
                                counters["empty_field_conflict"] += 1
                            if accept:
                                if old_from_base:
                                    superseded_base_message_ids.add(old[0])
                                    history_updates[str(old[1])] = (str(old[0]), str(row["source_observation_id"]))
                    new_observations.append(row)
                    history_events.append({field: row.get(field) for field in VERSION_FIELDS})
                    if row.get("is_current") is True:
                        replaced_message_ids.add(row["message_id"])
                        current_by_message[row["message_id"]] = {field: row.get(field) for field in INDEX_FIELDS}
                        class_row = {field: row.get(field) for field in CLASSIFICATION_FIELDS}
                        if row.get("valid_for_text_analysis") is True:
                            classification_by_message[row["message_id"]] = class_row
                        else:
                            classification_by_message.pop(row["message_id"], None)
                        state_value = (
                            identity, row["message_id"], row["source_observation_id"], row["source_file_id"],
                            row["source_order"], source_rank, row["version_no"], row["content_hash"],
                            _field_state(row), row.get("collected_at"),
                        )
                        state_by_identity[identity] = state_value
                        overlay[identity] = (
                            row["message_id"], row["source_observation_id"], row["source_file_id"],
                            row["source_order"], source_rank, row["version_no"], row["content_hash"],
                            _field_state(row), row.get("collected_at"),
                        )
                    counters["input_records"] += 1
                    for flag in row["quality_flags"]:
                        counters[f"quality:{flag}"] += 1

                timings["merge_sec"] = round(time.perf_counter() - merge_started, 6)
                dataset_started = time.perf_counter()
                new_current = list(current_by_message.values())
                new_classification = list(classification_by_message.values())
                state_updates = list(state_by_identity.values())
                final_observation_ids = {row["source_observation_id"] for row in new_current}
                final_observation_by_message = {row["message_id"]: row["source_observation_id"] for row in new_current}
                superseded_within_batch = {
                    row["source_observation_id"]: final_observation_by_message[row["message_id"]]
                    for row in new_observations
                    if row.get("is_current") is True and row["source_observation_id"] not in final_observation_ids
                }
                if superseded_within_batch:
                    for row in new_observations:
                        if row["source_observation_id"] in superseded_within_batch:
                            row["is_current"] = False
                            row["dedupe_reason"] = "superseded_within_batch"
                            row["duplicate_of_observation_id"] = superseded_within_batch[row["source_observation_id"]]
                    for event in history_events:
                        if event.get("source_observation_id") in superseded_within_batch:
                            event["is_current"] = False
                            event["dedupe_reason"] = "superseded_within_batch"
                            event["duplicate_of_observation_id"] = superseded_within_batch[event["source_observation_id"]]
                io_metrics = {"history_versions": _rewrite_history_updates(
                    base_snapshot, output_dir, history_updates, connection
                )}
                io_metrics["standard_observations"] = _rewrite_affected_parts(
                    base_snapshot, output_dir, "standard_observations", replaced_message_ids, connection,
                    mark_non_current=True,
                )
                io_metrics["current_message_index"] = _rewrite_affected_parts(
                    base_snapshot, output_dir, "current_message_index", replaced_message_ids, connection
                )
                io_metrics["classification_input"] = _rewrite_affected_parts(
                    base_snapshot, output_dir, "classification_input", replaced_message_ids, connection
                )
                standard_delta = _append_parquet(output_dir / "standard_observations", "standard_observations",
                                                 new_observations, _dataset_schema("standard_observations"))
                current_delta = _append_parquet(output_dir / "current_message_index", "current_message_index",
                                                new_current, _dataset_schema("current_message_index"))
                class_delta = _append_parquet(output_dir / "classification_input", "classification_input",
                                              new_classification, _dataset_schema("classification_input"))
                history_delta = _append_parquet(output_dir / "history_versions", "history_versions", history_events,
                                                _dataset_schema("history_versions"))
                timings["dataset_write_sec"] = round(time.perf_counter() - dataset_started, 6)
                part_updates: list[tuple[Any, ...]] = []
                history_observation_updates: list[tuple[Any, ...]] = []
                if current_delta is not None:
                    current_relative = current_delta.relative_to(output_dir / "current_message_index").as_posix()
                    class_relative = class_delta.relative_to(output_dir / "classification_input").as_posix() if class_delta is not None else None
                    standard_relative = standard_delta.relative_to(output_dir / "standard_observations").as_posix()
                    history_relative = history_delta.relative_to(output_dir / "history_versions").as_posix()
                    for row in new_current:
                        part_updates.append((
                            row["message_id"], current_relative,
                            class_relative if row["message_id"] in classification_by_message else None,
                            standard_relative, history_relative,
                        ))
                        history_observation_updates.append((
                            row["source_observation_id"], row["message_id"], history_relative,
                        ))

                current_count = int(base_output.get("current_message_index", 0)) - len(superseded_base_message_ids) + len(new_current)
                class_paths = parquet_paths(output_dir / "classification_input")
                classification_count = sum(pq.ParquetFile(path).metadata.num_rows for path in class_paths)
                write_json_atomic(output_dir / "conflicts.json", {
                    "batch_id": batch_id, "conflict_count": len(conflict_records), "conflicts": conflict_records,
                })
                manifest = {
                    "batch_id": batch_id, "batch_type": "incremental_candidate", "status": "staged",
                    "schema_version": standard.get("schema_version", "RADS-V1.0-candidate"),
                    "cleaning_version": standard.get("cleaning_version", "RADS-CLEAN-1.0-candidate"),
                    "observation_cutoff": audit_date.isoformat(), "ingested_at": ingested_at,
                    "base_snapshot": base_snapshot.name,
                    "input": {"file": str(batch_path), "file_sha256": batch_sha256, "records": len(records)},
                    "incremental_sources": _merged_incremental_sources(
                        read_json(base_snapshot / "manifest.json", {}).get("incremental_sources", []),
                        {"source_file_id": f"batch:{batch_id}", "batch_id": batch_id,
                         "file_sha256": batch_sha256, "records": len(records)},
                    ),
                    "output": {
                        "standard_observations": int(base_output.get("standard_observations", 0)) + len(new_observations),
                        "current_message_index": current_count, "classification_input": classification_count,
                        "history_versions": int(base_output.get("history_versions", 0)) + len(history_events),
                    },
                    "merge_counters": dict(sorted(counters.items())),
                    "unresolved_conflict_count": len(conflict_records),
                    "unresolved_conflict_policy": "retain observation and candidate relation; do not replace current message; empty fields never erase non-empty current fields",
                    "full_text_storage_policy": "verified base parts are hardlinked/copied once; only affected standard/current/classification/history parts are rewritten; delta appended",
                    "incremental_io": {
                        **io_metrics, "full_current_scan": False, "full_classification_scan": False,
                        "full_standard_scan": False, "full_current_rewrite": False,
                        "full_classification_rewrite": False, "full_standard_rewrite": False,
                        "state_rebuilt": state_rebuilt, "part_index_built": part_index_info["part_index_built"],
                        "base_verified_bytes": base_verification["counts"]["total_bytes"],
                        "base_verified_files": base_verification["counts"]["files"],
                        "base_verification_mode": base_verification_mode,
                        "base_full_hash_verified_this_call": base_verification.get("full_hash_verified_this_call", False),
                        "standard_delta_written": standard_delta is not None,
                        "current_delta_written": current_delta is not None,
                        "classification_delta_written": class_delta is not None,
                    },
                    "elapsed_sec": round(time.perf_counter() - started, 3),
                }
                write_json_atomic(output_dir / "batch_manifest.json", manifest)
                staging_records = _staging_file_signatures(output_dir, base_snapshot)
                checkpoint.update({
                    "status": "prepared", "manifest": manifest, "state_updates": state_updates,
                    "staging_files": staging_records,
                    "part_updates": part_updates, "history_observation_updates": history_observation_updates,
                    "conflict_count": len(conflict_records), "timings": timings,
                })
                _write_checkpoint(paths, batch_id, checkpoint)
            else:
                timings = dict(checkpoint.get("timings", timings))
                if _state_snapshot_id(paths) != base_snapshot.name:
                    connection.close()
                    rebuild_incremental_state(paths, base_snapshot)
                    connection = sqlite3.connect(str(state_path), timeout=lock_timeout)
                    connection.execute("PRAGMA busy_timeout=%d" % max(1, int(lock_timeout * 1000)))
                    connection.execute("CREATE TABLE IF NOT EXISTS processed_batches (batch_id TEXT PRIMARY KEY, file_sha256 TEXT, snapshot_id TEXT, processed_at TEXT)")
                part_index_info = _ensure_part_index(connection, base_snapshot)
                base_verification, base_verification_mode = _verify_base_snapshot(paths, connection, base_snapshot)
                _verify_staging_checkpoint(output_dir, base_snapshot, checkpoint.get("staging_files", []))
                manifest = checkpoint["manifest"]
                state_updates = checkpoint.get("state_updates", [])
                part_updates = checkpoint.get("part_updates", [])
                history_observation_updates = checkpoint.get("history_observation_updates", [])

            build_started = time.perf_counter()
            snapshot = None
            snapshot_id = checkpoint.get("snapshot_id")
            if snapshot_id:
                candidate_dir = paths.release_root / "snapshots" / snapshot_id
                if candidate_dir.is_dir():
                    snapshot = {
                        "snapshot_id": snapshot_id, "snapshot_dir": str(candidate_dir),
                        "manifest": read_json(candidate_dir / "manifest.json", {}),
                        "verification": verify_snapshot(paths.release_root, snapshot_id), "published": False,
                    }
            if snapshot is None:
                precomputed_hashes: dict[str, str] = {}
                for record in checkpoint.get("staging_files", []):
                    relative = record["path"]
                    if relative.endswith(".parquet"):
                        dataset, _, remainder = relative.partition("/")
                        precomputed_hashes[f"datasets/{dataset}/{remainder}"] = record["sha256"]
                snapshot = build_candidate_snapshot(
                    input_dir=output_dir, output_root=paths.release_root, manifest=manifest,
                    reuse_from=base_snapshot, reuse_verification=base_verification,
                    precomputed_file_hashes=precomputed_hashes,
                )
            _verify_sealed_checkpoint(Path(snapshot["snapshot_dir"]), checkpoint.get("staging_files", []))
            snapshot_id = snapshot["snapshot_id"]
            timings["snapshot_build_sec"] = round(time.perf_counter() - build_started, 6)
            checkpoint["snapshot_id"] = snapshot_id
            checkpoint["status"] = "snapshot_built"
            _write_checkpoint(paths, batch_id, checkpoint)

            if publish:
                publish_started = time.perf_counter()
                pointer_id = current_snapshot(paths.release_root)
                publish_already_completed = pointer_id == snapshot_id
                if publish_already_completed:
                    snapshot = {
                        "operation": "publish", "previous_snapshot_id": base_snapshot.name,
                        "current_snapshot_id": snapshot_id, "published_at": utc_now(),
                        "verification": snapshot["verification"], "publish_already_completed": True,
                    }
                elif pointer_id in (None, base_snapshot.name):
                    snapshot = publish_snapshot(paths.release_root, snapshot_id)
                else:
                    raise RuntimeError(
                        f"cannot publish recovered snapshot: CURRENT={pointer_id}, base={base_snapshot.name}"
                    )
                timings["publish_sec"] = round(time.perf_counter() - publish_started, 6)
                commit_started = time.perf_counter()
                with connection:
                    connection.executemany(
                        "INSERT OR REPLACE INTO current_message VALUES (?,?,?,?,?,?,?,?,?,?)", state_updates
                    )
                    if part_updates:
                        connection.executemany(
                            "INSERT INTO dataset_part(message_id,current_part_path,classification_part_path,standard_part_path,history_part_path) VALUES (?,?,?,?,?) "
                            "ON CONFLICT(message_id) DO UPDATE SET "
                            "current_part_path=excluded.current_part_path, "
                            "classification_part_path=excluded.classification_part_path, "
                            "standard_part_path=excluded.standard_part_path, "
                            "history_part_path=excluded.history_part_path",
                            part_updates,
                        )
                    if history_observation_updates:
                        connection.executemany(
                            "INSERT OR REPLACE INTO history_observation_part VALUES (?,?,?)",
                            history_observation_updates,
                        )
                    connection.execute(
                        "INSERT INTO processed_batches VALUES (?,?,?,?)",
                        (batch_id, batch_sha256, snapshot_id, utc_now()),
                    )
                    connection.execute("INSERT OR REPLACE INTO state_meta VALUES ('snapshot_id', ?)", (snapshot_id,))
                    connection.execute("INSERT OR REPLACE INTO state_meta VALUES ('part_index_snapshot_id', ?)", (snapshot_id,))
                    _cache_snapshot_verification(
                        connection, snapshot_id, paths.release_root / "snapshots" / snapshot_id,
                        snapshot["verification"],
                    )
                timings["state_commit_sec"] = round(time.perf_counter() - commit_started, 6)
                checkpoint["status"] = "committed"
                _write_checkpoint(paths, batch_id, checkpoint)
                _remove_checkpoint(paths, batch_id)
            else:
                checkpoint["status"] = "staged"
                _write_checkpoint(paths, batch_id, checkpoint)

            return {
                "status": "published" if publish else "staged", "batch_id": batch_id,
                "file_sha256": batch_sha256, "snapshot": snapshot,
                "merge_counters": manifest["merge_counters"], "output": manifest["output"],
                "unresolved_conflict_count": int(checkpoint.get("conflict_count", manifest.get("unresolved_conflict_count", 0))),
                "conflicts_path": str(output_dir / "conflicts.json"),
                "incremental_io": manifest.get("incremental_io", {}),
                "timings": timings,
                "recovered": prior_checkpoint is not None,
                "recovery_sec": round(time.perf_counter() - started, 3),
                "elapsed_sec": round(time.perf_counter() - started, 3),
            }
        finally:
            connection.close()


def _ensure_classification_output_safe(output_path: Path, snapshot_dir: Path,
                                       paths: Phase2Paths | None = None) -> Path:
    resolved = Path(output_path).resolve()
    protected = [Path(snapshot_dir).resolve()]
    if paths is not None:
        protected.extend([paths.phase1_warehouse.resolve(), paths.evidence.resolve(), paths.state_dir.resolve()])
    for root in protected:
        if resolved == root or resolved.is_relative_to(root):
            raise ValueError(f"classification output must not overwrite protected data: {resolved}")
    return resolved


def export_classification_input(snapshot_dir: Path, output_path: Path, *,
                                paths: Phase2Paths | None = None) -> dict[str, Any]:
    """Export only masked classification fields; raw title/content/reply are forbidden."""
    snapshot_dir = Path(snapshot_dir).resolve()
    output_path = _ensure_classification_output_safe(Path(output_path), snapshot_dir, paths)
    source_paths = parquet_paths(_dataset_dir(snapshot_dir, "classification_input"))
    if not source_paths:
        raise FileNotFoundError("classification_input dataset not found")
    output_path.parent.mkdir(parents=True, exist_ok=True)
    descriptor, temp_name = tempfile.mkstemp(prefix=output_path.name + ".", suffix=".tmp", dir=output_path.parent)
    os.close(descriptor)
    temp_path = Path(temp_name)
    writer: pq.ParquetWriter | None = None
    rows = 0
    try:
        try:
            for batch in iter_parquet_batches(source_paths, columns=CLASSIFICATION_FIELDS, batch_size=50_000):
                forbidden = set(batch.schema.names) & {"title", "content", "reply", "body", "reply_body"}
                if forbidden:
                    raise ValueError(f"raw text columns forbidden in classification export: {sorted(forbidden)}")
                if writer is None:
                    writer = pq.ParquetWriter(temp_path, batch.schema, compression="zstd")
                writer.write_table(pa.Table.from_batches([batch]))
                rows += batch.num_rows
        finally:
            if writer is not None:
                writer.close()
        if writer is None:
            source_schema = pq.ParquetFile(source_paths[0]).schema_arrow
            empty_schema = pa.schema([source_schema.field(name) for name in CLASSIFICATION_FIELDS],
                                     metadata=source_schema.metadata)
            pq.write_table(pa.Table.from_batches([], schema=empty_schema), temp_path, compression="zstd")
            with temp_path.open("r+b") as handle:
                os.fsync(handle.fileno())
    except BaseException:
        if temp_path.exists():
            temp_path.unlink()
        raise
    _fsync_path(temp_path)
    with _classification_pair_lock(output_path):
        if temp_path.exists():
            os.replace(temp_path, output_path)
        output_hash = sha256_file(output_path)
    return {"status": "ok", "output": str(output_path), "rows": rows, "raw_text_exported": False,
            "fields": CLASSIFICATION_FIELDS, "sha256": output_hash}


def import_classification_results(paths: Phase2Paths, input_path: Path, snapshot_dir: Path, output_path: Path,
                                  *, expected_cache_context: dict[str, str] | None = None,
                                  cache_identity_source: str | Path | object = _STRICT_CACHE_IDENTITY) -> dict[str, Any]:
    """Stream validation into fixed-schema accepted Parquet and rejected JSON.

    Production callers must supply all global cache versions and external per-message hashes.
    """
    from .contracts import (
        CLASSIFICATION_GLOBAL_CACHE_FIELDS, CLASSIFICATION_OUTPUT_FIELDS, classification_output_schema,
        iter_classification_results, validate_classification_results,
    )

    output_path = _ensure_classification_output_safe(Path(output_path), Path(snapshot_dir), paths)
    if cache_identity_source is _STRICT_CACHE_IDENTITY or cache_identity_source is None:
        raise ValueError("strict classification import requires cache_identity_source")
    if expected_cache_context is None or set(expected_cache_context) != set(CLASSIFICATION_GLOBAL_CACHE_FIELDS):
        raise ValueError("strict classification import requires privacy, schema, and cleaning versions")
    output_path.parent.mkdir(parents=True, exist_ok=True)
    rejected_path = output_path.with_suffix(".rejected.json")
    schema = classification_output_schema()
    accepted_fd, accepted_name = tempfile.mkstemp(prefix=output_path.name + ".", suffix=".tmp", dir=output_path.parent)
    os.close(accepted_fd)
    accepted_temp = Path(accepted_name)
    rejected_fd, rejected_name = tempfile.mkstemp(prefix=rejected_path.name + ".", suffix=".tmp", dir=rejected_path.parent)
    os.close(rejected_fd)
    rejected_temp = Path(rejected_name)
    writer: pq.ParquetWriter | None = None
    buffer: list[dict[str, Any]] = []
    rejected_count = 0

    def output_row(row: dict[str, Any]) -> dict[str, Any]:
        result = {field: row.get(field) for field in CLASSIFICATION_OUTPUT_FIELDS}
        if isinstance(result.get("classified_at"), (dt.datetime, dt.date)):
            result["classified_at"] = result["classified_at"].isoformat()
        return result

    def accepted_sink(row: dict[str, Any]) -> None:
        nonlocal buffer
        buffer.append(output_row(row))
        if len(buffer) >= 5_000:
            writer.write_table(pa.Table.from_pylist(buffer, schema=schema))
            buffer.clear()

    try:
        writer = pq.ParquetWriter(accepted_temp, schema, compression="zstd")
        with rejected_temp.open("w", encoding="utf-8") as rejected_handle:
            rejected_handle.write('{"rejected":[')
            first_rejected = True

            def rejected_sink(row: dict[str, Any]) -> None:
                nonlocal rejected_count, first_rejected
                if not first_rejected:
                    rejected_handle.write(",")
                rejected_handle.write(json.dumps(row, ensure_ascii=False, default=str))
                first_rejected = False
                rejected_count += 1

            validation = validate_classification_results(
                iter_classification_results(input_path),
                _dataset_dir(Path(snapshot_dir), "current_message_index"),
                accepted_sink=accepted_sink, rejected_sink=rejected_sink,
                expected_cache_context=expected_cache_context,
                cache_identity_source=cache_identity_source,
            )
            rejected_handle.write(f'],"count":{rejected_count}}}')
            rejected_handle.flush()
            os.fsync(rejected_handle.fileno())
        if buffer:
            writer.write_table(pa.Table.from_pylist(buffer, schema=schema))
            buffer.clear()
        writer.close()
        writer = None
        _fsync_path(accepted_temp)
        with _classification_pair_lock(output_path):
            os.replace(accepted_temp, output_path)
            os.replace(rejected_temp, rejected_path)
    except BaseException:
        if writer is not None:
            writer.close()
        accepted_temp.unlink(missing_ok=True)
        rejected_temp.unlink(missing_ok=True)
        raise
    return {"status": "ok" if validation.get("valid", False) else "review_required",
            "input_rows": validation["row_count"], "accepted_rows": validation["accepted_row_count"],
            "rejected_rows": validation["rejected_row_count"], "output": str(output_path),
            "rejected_output": str(rejected_path), "validation": validation, "model_training_performed": False}
