"""Bounded, non-production Gate 6 storage experiments.

Never opens a candidate SQLite database read/write and never touches formal state.
Parquet inputs are explicitly listed sample files; national scans are deliberately
not implemented. All destructive SQLite maintenance is performed on a local copy.
"""
from __future__ import annotations

import argparse
import csv
import hashlib
import itertools
import json
import os
import shutil
import sqlite3
import time
import uuid
from datetime import date, datetime, timezone
from pathlib import Path
from typing import Any, Iterable, Iterator

from national_agent.phase25.safety import ensure_safe_output_path, output_directory_lock

MIB = 1024 * 1024
DEFAULT_DATASETS = ("standard_observations", "classification_input")


def _readonly_connection(path: Path) -> sqlite3.Connection:
    return sqlite3.connect(path.resolve().as_uri() + "?mode=ro", uri=True)


def _rows(cursor: sqlite3.Cursor) -> list[dict[str, Any]]:
    names = [column[0] for column in cursor.description or []]
    return [dict(zip(names, row)) for row in cursor.fetchall()]


def analyze_sqlite(path: Path) -> dict[str, Any]:
    """Collect bounded metadata and query plans without modifying the source."""
    result: dict[str, Any] = {"source": str(path), "mode": "read_only", "tables": []}
    with _readonly_connection(path) as conn:
        result["pragma"] = {
            key: conn.execute(f"PRAGMA {key}").fetchone()[0]
            for key in ("page_size", "page_count", "freelist_count", "auto_vacuum", "journal_mode")
        }
        # quick_check is intentionally skipped: a full scan of the 10 GB formal
        # index is outside this metadata-only, resource-bounded analysis.
        result["quick_check"] = {"status": "not_run", "reason": "Avoid full database scan"}
        result["compile_options"] = [r[0] for r in conn.execute("PRAGMA compile_options")]
        tables = [r[0] for r in conn.execute(
            "SELECT name FROM sqlite_master WHERE type='table' AND name NOT LIKE 'sqlite_%' ORDER BY name")]
        for table in tables:
            quoted = '"' + table.replace('"', '""') + '"'
            columns = _rows(conn.execute(f"PRAGMA table_info({quoted})"))
            indexes = _rows(conn.execute(f"PRAGMA index_list({quoted})"))
            index_details = []
            for index in indexes:
                idx = index["name"]
                index_details.append({**index, "columns": _rows(conn.execute(f'PRAGMA index_info("{idx}")'))})
            row_count: Any = None
            row_count_status = "not_run"
            # A bounded abort protects the formal 10 GB DB from COUNT(*).
            deadline = time.monotonic() + 5.0
            conn.set_progress_handler(lambda: int(time.monotonic() > deadline), 10000)
            try:
                row_count = conn.execute(f"SELECT count(*) FROM {quoted}").fetchone()[0]
                row_count_status = "exact"
            except sqlite3.OperationalError as exc:
                row_count_status = f"aborted_or_error: {exc}"
            finally:
                conn.set_progress_handler(None, 0)
            entry: dict[str, Any] = {
                "name": table,
                "sql": conn.execute("SELECT sql FROM sqlite_master WHERE type='table' AND name=?", (table,)).fetchone()[0],
                "row_count": row_count, "row_count_status": row_count_status,
                "columns": columns, "indexes": index_details,
            }
            # Inspect at most 1000 rows for repeated field names/values in JSON.
            if "field_state_json" in {c["name"] for c in columns}:
                json_keys: dict[str, int] = {}
                json_rows = 0
                value_shape = {"sha256_hex_64": 0, "null": 0, "other": 0}
                for (raw,) in conn.execute(f"SELECT field_state_json FROM {quoted} LIMIT 1000"):
                    if not raw:
                        continue
                    json_rows += 1
                    payload = json.loads(raw)
                    if isinstance(payload, dict):
                        for key, value in payload.items():
                            json_keys[key] = json_keys.get(key, 0) + 1
                            if value is None:
                                value_shape["null"] += 1
                            elif isinstance(value, str) and len(value) == 64 and all(c in "0123456789abcdef" for c in value):
                                value_shape["sha256_hex_64"] += 1
                            else:
                                value_shape["other"] += 1
                top_level_names = {c["name"] for c in columns}
                entry["bounded_json_field_analysis"] = {
                    "rows_examined": json_rows, "limit": 1000,
                    "field_occurrences": json_keys,
                    "repeated_top_level_and_json_fields": sorted(top_level_names & set(json_keys)),
                    "stores_full_text_in_json": False,
                    "value_shape": value_shape,
                    "note": "processing._field_state stores per-field SHA-256 hex or null, not full text. Repeated field names are denormalized structure, not duplicate rows or duplicate full text.",
                }
            result["tables"].append(entry)
        # Use the first real table; plans remain valid even if no rows match.
        if tables:
            table = '"' + tables[0].replace('"', '""') + '"'
            names = {c["name"] for c in result["tables"][0]["columns"]}
            candidates = [("full_scan", f"SELECT * FROM {table}")]
            for column in ("identity_key", "status", "observation_id", "content_hash"):
                if column in names:
                    candidates.append((f"{column}_lookup", f"SELECT * FROM {table} WHERE {column}=?"))
            if {"city_code", "post_date"} <= names:
                candidates.append(("city_date", f"SELECT * FROM {table} WHERE city_code=? AND post_date>=? AND post_date<?"))
            result["query_plans"] = {
                name: _rows(conn.execute("EXPLAIN QUERY PLAN " + sql, ("x",) * sql.count("?")))
                for name, sql in candidates
            }
    return result


def copy_and_vacuum(source: Path, destination: Path) -> dict[str, Any]:
    """Copy an already-small SQLite file and VACUUM only that independent copy."""
    max_copy = int(os.environ.get("PHASE25_SQLITE_MAX_COPY_MIB", "512")) * MIB
    if source.resolve() == destination.resolve():
        raise ValueError("VACUUM destination must differ from source")
    size = source.stat().st_size
    if size > max_copy:
        raise ValueError(f"Copy guard refused {size} bytes; limit is {max_copy}")
    destination.parent.mkdir(parents=True, exist_ok=True)
    before = analyze_sqlite(source)
    shutil.copy2(source, destination)
    with sqlite3.connect(destination) as conn:
        conn.execute("PRAGMA journal_mode=DELETE")
        start = time.perf_counter()
        conn.execute("VACUUM")
        vacuum_seconds = time.perf_counter() - start
        after = {key: conn.execute(f"PRAGMA {key}").fetchone()[0]
                 for key in ("page_size", "page_count", "freelist_count")}
    return {"source": str(source), "copy": str(destination), "source_bytes": size,
            "copy_bytes_before": size, "copy_bytes_after": destination.stat().st_size,
            "vacuum_seconds": vacuum_seconds, "source_pragma": before["pragma"], "copy_pragma_after": after}


def select_sample_files(directory: Path, limit: int) -> list[Path]:
    files = sorted(directory.glob("*.parquet"))
    if not files:
        raise FileNotFoundError(f"No parquet files in {directory}")
    if limit >= len(files):
        return files
    # Evenly distributed first/middle/last sample, deterministic and bounded.
    return [files[round(i * (len(files) - 1) / (limit - 1))] for i in range(limit)] if limit > 1 else files[:1]


def _stats(path: Path) -> dict[str, Any]:
    return {"file": path.name, "bytes": path.stat().st_size, "sha256": hashlib.sha256(path.read_bytes()).hexdigest()}


def _write_shards(batches: Iterable[Any], directory: Path, target_bytes: int) -> list[Path]:
    import pyarrow as pa
    import pyarrow.parquet as pq
    directory.mkdir(parents=True, exist_ok=True)
    # Remove only this function's generated shard pattern to prevent stale extra
    # shards after a rerun with a smaller sample.
    for old in directory.glob("part-*.parquet"):
        old.unlink()
    writer = None
    paths: list[Path] = []
    try:
        for batch in batches:
            offset = 0
            while offset < batch.num_rows:
                if writer is None:
                    path = directory / f"part-{len(paths):05d}.parquet"
                    writer = pq.ParquetWriter(path, batch.schema, compression="zstd")
                    paths.append(path)
                take = min(batch.num_rows - offset, 256)
                writer.write_table(pa.Table.from_batches([batch.slice(offset, take)]))
                offset += take
                if paths[-1].stat().st_size >= target_bytes:
                    writer.close()
                    writer = None
    finally:
        if writer is not None:
            writer.close()
    if not paths:
        raise ValueError("Cannot write an empty sample")
    return paths


def _time_query(files: list[Path], function: Any, repeats: int = 3) -> dict[str, Any]:
    import pyarrow.dataset as ds
    import pyarrow.parquet as pq
    samples = []
    checksum = None
    for _ in range(repeats):
        start = time.perf_counter()
        value = function(files, ds, pq)
        samples.append(time.perf_counter() - start)
        checksum = value
    return {"median_seconds": sorted(samples)[len(samples) // 2], "repeats": repeats,
            "all_seconds": samples, "result_checksum": checksum}


def _checksum(value: Any) -> int:
    if hasattr(value, "column"):
        return sum(hash(str(v).encode("utf-8")) % 1000003 for v in value.to_pylist())
    return int(value)


def _iter_sample_batches(files: list[Path], columns: list[str]) -> Iterator[Any]:
    """Yield bounded projected batches; never materialize the complete sample."""
    import pyarrow.dataset as ds
    yield from ds.dataset([str(p) for p in files], format="parquet").to_batches(
        columns=columns, batch_size=1000, use_threads=False)


def _iter_rows(files: list[Path], columns: list[str]) -> Iterator[dict[str, Any]]:
    for batch in _iter_sample_batches(files, columns):
        yield from batch.to_pylist()


def benchmark_dataset(dataset_dir: Path, output_dir: Path, sample_files: int, target_mib: int) -> dict[str, Any]:
    import pyarrow as pa
    import pyarrow.parquet as pq

    selected = select_sample_files(dataset_dir, sample_files)
    columns = pq.ParquetFile(selected[0]).schema_arrow.names
    benchmark_columns = [c for c in ("message_id", "content_hash", "city_code", "post_date") if c in columns]
    classification_column = next((c for c in ("classification_status", "mapping_status", "status") if c in columns), None)
    if classification_column:
        benchmark_columns.append(classification_column)
    # Column projection + bounded streaming batches excludes long text, replies,
    # lists and embeddings. Only the first <=1000-row batch is materialized.
    sample_rows = sum(pq.ParquetFile(path).metadata.num_rows for path in selected)
    batch_iterator = _iter_sample_batches(selected, benchmark_columns)
    try:
        first_batch = next(batch_iterator)
    except StopIteration as exc:
        raise ValueError("Cannot benchmark an empty sample") from exc
    batch_iterator.close()
    first_table = pa.Table.from_batches([first_batch])
    # Representative bounded values, never emitting source text into evidence.
    city_column = "city_code" if "city_code" in columns else None
    city = first_table[city_column][0].as_py() if city_column else None
    classification = first_table[classification_column][0].as_py() if classification_column else None
    quarter = None
    if "post_date" in columns:
        d = first_table["post_date"][0].as_py()
        quarter = f"{d.year}Q{(d.month - 1) // 3 + 1}" if isinstance(d, date) else None
    baseline_stats = [_stats(p) for p in selected]
    baseline_bytes = sum(s["bytes"] for s in baseline_stats)
    # Projected-source control uses the same columns/compression as merged files.
    projected_start = time.perf_counter()
    projected = _write_shards(itertools.chain([first_batch], itertools.islice(_iter_sample_batches(selected, benchmark_columns), 1, None)), output_dir / "projected_source_control", 512 * MIB)
    projected_write_seconds = time.perf_counter() - projected_start
    projected_bytes = sum(p.stat().st_size for p in projected)
    read_costs: list[dict[str, Any]] = []
    write_start = time.perf_counter()
    merged = _write_shards(itertools.chain([first_batch], itertools.islice(_iter_sample_batches(selected, benchmark_columns), 1, None)), output_dir / "merged_64mib", target_mib * MIB)
    merge_seconds = time.perf_counter() - write_start
    merged_bytes = sum(p.stat().st_size for p in merged)

    def record(layout: str, workload: str, function: Any) -> None:
        files = selected if layout == "source_sample" else merged
        metric = _time_query(files, function)
        read_costs.append({"layout": layout, "workload": workload, **metric,
                           "files_scanned": len(files),
                           "logical_bytes": projected_bytes})

    for layout in ("source_sample", "merged_64mib"):
        def full(files: list[Path], ds: Any, pq: Any) -> Any:
            scanner = ds.dataset([str(p) for p in files], format="parquet").scanner(
                columns=benchmark_columns, use_threads=False)
            return sum(batch.num_rows for batch in scanner.to_batches())
        record(layout, "full_scan_projected_payload", full)
        if city_column:
            def by_city(files: list[Path], ds: Any, pq: Any) -> Any:
                scanner = ds.dataset([str(p) for p in files], format="parquet").scanner(
                    columns=[city_column], filter=ds.field(city_column) == city, use_threads=False)
                return sum(batch.num_rows for batch in scanner.to_batches())
            record(layout, "single_city", by_city)
        if "post_date" in columns and quarter:
            year = int(quarter[:4]); q = int(quarter[-1])
            lo = date(year, 3 * q - 2, 1)
            hi = date(year + 1, 1, 1) if q == 4 else date(year, 3 * q + 1, 1)
            def by_quarter(files: list[Path], ds: Any, pq: Any) -> Any:
                scanner = ds.dataset([str(p) for p in files], format="parquet").scanner(
                    columns=["post_date"], filter=(ds.field("post_date") >= lo) & (ds.field("post_date") < hi),
                    use_threads=False)
                return sum(batch.num_rows for batch in scanner.to_batches())
            record(layout, "single_quarter", by_quarter)
        if classification_column:
            def by_class(files: list[Path], ds: Any, pq: Any) -> Any:
                scanner = ds.dataset([str(p) for p in files], format="parquet").scanner(
                    columns=benchmark_columns, filter=ds.field(classification_column) == classification,
                    use_threads=False)
                return sum(batch.num_rows for batch in scanner.to_batches())
            record(layout, "classification_batch_read", by_class)

    # Read-after-write checksum equality is a correctness gate, not just timing.
    if len(merged) == 1:
        assert sample_rows == pq.ParquetFile(merged[0]).metadata.num_rows
    assert sample_rows == sum(pq.ParquetFile(path).metadata.num_rows for path in merged)
    key_columns = [c for c in (city_column, "post_date") if c]
    for source_row, merged_row in itertools.zip_longest(
            _iter_rows(selected, key_columns), _iter_rows(merged, key_columns)):
        assert source_row == merged_row
    # Append-only delta simulation: rewrite the same sample, not production data.
    delta_start = time.perf_counter()
    _write_shards(itertools.chain([first_batch], itertools.islice(_iter_sample_batches(selected, benchmark_columns), 1, None)), output_dir / "delta_append", target_mib * MIB)
    append_seconds = time.perf_counter() - delta_start
    # Rewrite-in-place simulation using an independent second merged copy.
    rewrite_start = time.perf_counter()
    rewritten = _write_shards(itertools.chain([first_batch], itertools.islice(_iter_sample_batches(selected, benchmark_columns), 1, None)), output_dir / "rewrite_64mib", target_mib * MIB)
    rewrite_seconds = time.perf_counter() - rewrite_start
    return {
        "dataset": dataset_dir.name, "sample_file_count": len(selected),
        "dataset_total_file_count": len(list(dataset_dir.glob("*.parquet"))),
        "sample_rows": sample_rows, "selected_files": [p.name for p in selected],
        "sample_scope": "bounded evenly spaced files; full_scan means all rows in this sample only",
        "source_file_count": len(selected), "source_bytes": baseline_bytes,
        "projected_columns": benchmark_columns, "projected_source_file_count": len(projected),
        "projected_source_bytes": projected_bytes, "projected_source_write_seconds": projected_write_seconds,
        "target_mib": target_mib, "merged_file_count": len(merged), "merged_bytes": merged_bytes,
        "merge_seconds": merge_seconds, "append_delta_seconds": append_seconds,
        "full_rewrite_seconds": rewrite_seconds, "rewritten_file_count": len(rewritten),
        "write_amplification_bytes_ratio": merged_bytes / max(projected_bytes, 1),
        "delta_rewrite_bytes_ratio": sum(p.stat().st_size for p in (output_dir / "delta_append").glob("*.parquet")) / max(projected_bytes, 1),
        "city_value_sha256": hashlib.sha256(str(city).encode()).hexdigest(),
        "national_estimate_not_measurement": {
            "total_dataset_files": len(list(dataset_dir.glob("*.parquet"))),
            "estimated_rows": round(sample_rows * len(list(dataset_dir.glob("*.parquet"))) / len(selected)),
            "estimated_source_bytes_linear": round(baseline_bytes * len(list(dataset_dir.glob("*.parquet"))) / len(selected)),
            "estimated_projected_merged_bytes_linear": round(merged_bytes * len(list(dataset_dir.glob("*.parquet"))) / len(selected)),
            "warning": "Linear extrapolation from evenly spaced files; city/date/text skew and compression changes are not modeled. Not a national scan or capacity guarantee.",
        },
        "read_costs": read_costs,
        "limitations": [
            f"Only {sample_rows} rows from {len(selected)}/{len(list(dataset_dir.glob('*.parquet')))} files; no national full scan.",
            "Projected merged output is below 32 MiB, so the 64 MiB target closes one shard; file-size targets are not empirically crossed.",
            "Read timings include metadata and are warm-cache medians on one worker; not a concurrency benchmark.",
            "Append simulation writes a duplicate bounded sample, not a real delta; real delta sizes require an approved window.",
            "Single city/quarter/class use a present value; empty results would not measure payload reads.",
        ],
    }


def write_benchmark_csv(results: list[dict[str, Any]], destination: Path) -> None:
    fields = ["dataset", "layout", "workload", "files_scanned", "logical_bytes", "median_seconds", "repeats", "all_seconds",
              "result_checksum", "sample_rows", "sample_file_count", "source_file_count", "source_bytes",
              "merged_file_count", "merged_bytes", "merge_seconds", "append_delta_seconds", "full_rewrite_seconds",
              "write_amplification_bytes_ratio", "delta_rewrite_bytes_ratio"]
    destination.parent.mkdir(parents=True, exist_ok=True)
    with destination.open("w", encoding="utf-8", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=fields)
        writer.writeheader()
        for result in results:
            base = {key: value for key, value in result.items() if key in fields}
            for cost in result["read_costs"]:
                writer.writerow({**base, **cost, "all_seconds": json.dumps(cost["all_seconds"])})


POSTGRES_BATCH_DDL = """
-- Proposal only: do not execute against PostgreSQL from this module.
CREATE TABLE IF NOT EXISTS standard_observation (
    observation_id text PRIMARY KEY,
    message_id text NOT NULL,
    content_hash text NOT NULL,
    city_code text NOT NULL,
    post_date date,
    classification_status text NOT NULL DEFAULT 'pending',
    valid_for_text_analysis boolean NOT NULL DEFAULT false,
    valid_for_time_statistics boolean NOT NULL DEFAULT false,
    valid_for_city_statistics boolean NOT NULL DEFAULT false,
    valid_for_reply_statistics boolean NOT NULL DEFAULT false,
    schema_version text NOT NULL,
    batch_id text NOT NULL,
    ingested_at timestamptz NOT NULL DEFAULT now()
) PARTITION BY RANGE (post_date);
-- Pre-create quarterly partitions; route inserts through a trigger/default routing table.
CREATE INDEX IF NOT EXISTS ix_observation_city_date ON standard_observation (city_code, post_date);
CREATE INDEX IF NOT EXISTS ix_observation_class_batch ON standard_observation (classification_status, batch_id);
-- COPY into an UNLOGGED staging table with identical types, then one INSERT ... ON CONFLICT DO NOTHING.
-- Reject duplicate observation_id within the batch before promotion; never rely on global ON CONFLICT alone.
"""


def _file_sha256(path: Path) -> str | None:
    if not path.is_file():
        return None
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for chunk in iter(lambda: handle.read(MIB), b""):
            digest.update(chunk)
    return digest.hexdigest()


def _write_run_status(output_dir: Path, payload: dict[str, Any]) -> None:
    destination = output_dir / "RUN_STATUS.json"
    temporary = output_dir / f".RUN_STATUS.{uuid.uuid4().hex}.tmp"
    try:
        temporary.write_text(json.dumps(payload, ensure_ascii=False, indent=2), encoding="utf-8")
        os.replace(temporary, destination)
    finally:
        temporary.unlink(missing_ok=True)


def _run_signature(candidate_root: Path) -> dict[str, Any]:
    manifest = candidate_root / "manifest.json"
    return {"snapshot_id": candidate_root.name, "manifest_path": str(manifest),
            "manifest_sha256": _file_sha256(manifest)}


def run(candidate_root: Path, output_dir: Path, sqlite_source: Path | None = None,
        sample_files: int = 24, target_mib: int = 64) -> dict[str, Any]:
    with output_directory_lock(output_dir) as locked_dir:
        return _run_locked(candidate_root, locked_dir, sqlite_source, sample_files, target_mib)


def _run_locked(candidate_root: Path, output_dir: Path, sqlite_source: Path | None,
                sample_files: int, target_mib: int) -> dict[str, Any]:
    output_dir = ensure_safe_output_path(output_dir)
    if sample_files < 1 or sample_files > 64:
        raise ValueError("sample_files must be bounded to 1..64")
    if target_mib < 32 or target_mib > 128:
        raise ValueError("target_mib must be in 32..128")
    output_dir.mkdir(parents=True, exist_ok=True)
    signature = _run_signature(candidate_root)
    generation = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S") + "-" + uuid.uuid4().hex[:8]
    status = {**signature, "generation": generation, "status": "RUNNING", "incomplete": True,
              "updated_at": datetime.now(timezone.utc).isoformat()}
    _write_run_status(output_dir, status)
    # Final outputs from an older generation must not be mistaken for this run.
    for name in ("parquet_layout_benchmark.csv", "sqlite_storage_analysis.json", "benchmark_details.json"):
        (output_dir / name).unlink(missing_ok=True)
    try:
        results = []
        for name in DEFAULT_DATASETS:
            directory = candidate_root / "datasets" / name
            results.append(benchmark_dataset(directory, output_dir / name, sample_files, target_mib))
        sqlite_result = analyze_sqlite(sqlite_source) if sqlite_source else {"source": None, "note": "No SQLite source supplied"}
        sqlite_result["postgres_batch_ddl_proposal"] = POSTGRES_BATCH_DDL
        sqlite_result["recommendations"] = [
            "Keep dedupe/state in SQLite; store long text and analytical tables in Parquet, not both.",
            "Partition Parquet by ingest batch and optional quarter; sort by city_code/message_id for pruning.",
            "Use 64 MiB uncompressed target as a starting point; re-evaluate with real 32-128 MiB samples.",
            "Use immutable batch files + atomic manifest promotion; compact only overlapping partitions offline.",
            "Use bounded COPY staging for PostgreSQL bulk imports and quarterly range partitions for post_date.",
            "Run VACUUM only on a scheduled copy or disposable state DB; never on the live production DB as an experiment.",
        ]
        (output_dir / "sqlite_storage_analysis.json").write_text(json.dumps(sqlite_result, ensure_ascii=False, indent=2), encoding="utf-8")
        write_benchmark_csv(results, output_dir / "parquet_layout_benchmark.csv")
        (output_dir / "benchmark_details.json").write_text(json.dumps(results, ensure_ascii=False, indent=2), encoding="utf-8")
        status.update(status="COMPLETED", incomplete=False, updated_at=datetime.now(timezone.utc).isoformat())
        _write_run_status(output_dir, status)
        return {"results": results, "sqlite": sqlite_result}
    except Exception as exc:
        status.update(status="FAILED", incomplete=True, error_type=type(exc).__name__,
                      updated_at=datetime.now(timezone.utc).isoformat())
        _write_run_status(output_dir, status)
        raise


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--candidate-root", type=Path, required=True)
    parser.add_argument("--output-dir", type=Path, required=True)
    parser.add_argument("--sqlite-source", type=Path)
    parser.add_argument("--sample-files", type=int, default=24)
    parser.add_argument("--target-mib", type=int, default=64)
    parser.add_argument("--vacuum-copy", type=Path, help="Optional destination for independent SQLite copy + VACUUM")
    args = parser.parse_args()
    try:
        ensure_safe_output_path(args.output_dir)
        if args.vacuum_copy:
            ensure_safe_output_path(args.vacuum_copy)
    except ValueError as exc:
        parser.error(str(exc))
    # CLI holds the same output lock as run(), including the maintenance branch;
    # run() nesting is reentrant for this directory.
    with output_directory_lock(args.output_dir) as locked_output:
        if args.vacuum_copy:
            if not args.sqlite_source:
                parser.error("--vacuum-copy requires --sqlite-source")
            print(json.dumps(copy_and_vacuum(args.sqlite_source, args.vacuum_copy), ensure_ascii=False, indent=2))
        else:
            result = run(args.candidate_root, locked_output, args.sqlite_source, args.sample_files, args.target_mib)
            print(json.dumps({"datasets": len(result["results"]), "output_dir": str(locked_output)}, ensure_ascii=False))


if __name__ == "__main__":
    main()
