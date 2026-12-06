from __future__ import annotations

import datetime as dt
import gc
import hashlib
import json
import logging
import os
import re
import shutil
import time
from collections import Counter, defaultdict
from pathlib import Path
from typing import Any, Iterable

import psutil
import pyarrow as pa
import pyarrow.parquet as pq

from national_agent.registries.build import (
    CITY_FIELDS,
    CONFLICT_FIELDS,
    DEPARTMENT_FIELDS,
    REVIEW_FIELDS,
    SOURCE_FIELDS,
    build_registries,
)
from national_agent.registries.common import read_csv, stable_hash, write_csv_atomic, write_json_atomic

from .dedupe import DedupeFinalizer
from .normalization import is_stable_link, normalize_record
from .readers import MappingContext, iter_jsonl, iter_xlsx
from .schema import SILVER_SCHEMA, validate_silver_schema


def _utc_now() -> str:
    return dt.datetime.now(dt.timezone.utc).isoformat()


def _quarter(date_value: dt.date | None) -> str:
    if date_value is None:
        return "unknown_quarter"
    return f"{date_value.year}-Q{(date_value.month - 1) // 3 + 1}"


def _write_parquet_atomic(path: Path, table: pa.Table, compression: str = "zstd") -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(path.name + ".tmp")
    try:
        pq.write_table(table, tmp, compression=compression)
        os.replace(tmp, path)
    finally:
        if tmp.exists():
            tmp.unlink()


def _read_json(path: Path, default: Any) -> Any:
    if not path.is_file():
        return default
    try:
        with path.open("r", encoding="utf-8") as handle:
            return json.load(handle)
    except Exception:
        return default


def _identity_fields(row: dict[str, Any]) -> tuple[str, str, str, str]:
    link = row.get("original_link")
    platform_id = row.get("platform_message_id")
    platform_key = row.get("platform_key") or "unknown"
    if link and is_stable_link(link):
        basis = "link|" + link
        identity_type = "original_link"
    elif platform_id and platform_key != "unknown":
        city_code = row.get("source_city_code") or "unknown"
        basis = "platform_id|" + platform_key + "|" + city_code + "|" + platform_id
        identity_type = "platform_message_id"
    else:
        basis = "source_raw|" + row["source_file_id"] + "|" + row["raw_hash"]
        identity_type = "source_raw_hash"
    identity_key = stable_hash(basis, 64)
    record_id = "rec_" + stable_hash("record|" + identity_key, 32)
    message_id = "msg_" + stable_hash("message|" + identity_key, 32)
    return identity_key, identity_type, record_id, message_id


class PipelineRunner:
    def __init__(
        self,
        project_root: Path,
        phase0_dir: Path,
        warehouse_dir: Path,
        evidence_dir: Path,
        config_path: Path,
        sample: bool = False,
        force: bool = False,
        max_files: int | None = None,
        max_records_per_file: int | None = None,
    ) -> None:
        self.project_root = project_root.resolve()
        self.phase0_dir = phase0_dir.resolve()
        self.warehouse_dir = warehouse_dir.resolve()
        self.evidence_dir = evidence_dir.resolve()
        self.config_path = config_path.resolve()
        self.sample = sample
        self.force = force
        self.max_files = max_files
        self.max_records_per_file = max_records_per_file
        self.config = _read_json(config_path, {})
        if not self.config:
            raise ValueError(f"pipeline config is empty or invalid: {config_path}")
        self.pipeline_version = self.config.get("pipeline_version", "phase1-v0.1")
        self.mapping_version = self.config.get("mapping_version", "mapping-v0.1")
        self.reader_semantics_version = self.config.get("reader_semantics_version", "legacy")
        self.link_semantics_version = self.config.get("link_semantics_version", "legacy")
        self.taxonomy_version = self.config.get("taxonomy_version", "candidate-18-v0.1")
        self.batch_size = int(self.config.get("batch_size", 5000))
        self.compression = self.config.get("parquet_compression", "zstd")
        self.audit_date = dt.date.fromisoformat(self.config.get("audit_date", "2026-12-01"))
        self.source_priority = self.config.get("source_priority", {})
        self.bronze_dir = self.warehouse_dir / "bronze"
        self.silver_dir = self.warehouse_dir / "silver" / "messages"
        self.enriched_dir = self.warehouse_dir / "enriched" / "messages"
        self.gold_city_dir = self.warehouse_dir / "gold" / "city_quarter"
        self.gold_map_dir = self.warehouse_dir / "gold" / "map_index"
        self.releases_dir = self.warehouse_dir / "releases"
        self.manifests_dir = self.warehouse_dir / "manifests"
        self.checkpoint_path = self.evidence_dir / "checkpoints" / "checkpoint.json"
        self.state_dir = self.evidence_dir / "state"
        self.process = psutil.Process()
        self.peak_memory_mb = self.process.memory_info().rss / 1048576
        self.started = time.perf_counter()
        self.ingest_elapsed = 0.0
        self.finalize_elapsed = 0.0
        self.sources: list[dict[str, Any]] = []
        self.selected_sources: list[dict[str, Any]] = []
        self.source_signature = ""
        self.silver_paths: list[Path] = []
        self.enriched_paths: list[Path] = []
        self._update_peak_memory()

    def _update_peak_memory(self) -> None:
        self.peak_memory_mb = max(self.peak_memory_mb, self.process.memory_info().rss / 1048576)

    def _progress(self, message: str) -> None:
        self._update_peak_memory()
        line = f"[{time.perf_counter() - self.started:8.1f}s peakMB={self.peak_memory_mb:.1f}] {message}"
        print(line, flush=True)
        logging.info(line)

    def _load_sources(self) -> None:
        summary = build_registries(
            self.project_root,
            self.phase0_dir,
            self.warehouse_dir,
            self.evidence_dir,
            self.mapping_version,
            self.pipeline_version,
            self.source_priority,
        )
        self.sources = read_csv(self.manifests_dir / "source_file_registry.csv")
        for row in self.sources:
            for key in ("source_rank", "expected_records", "size_bytes"):
                row[key] = int(row[key] or 0)
            row["actual_records"] = int(row["actual_records"] or 0)
            row["elapsed_sec"] = float(row["elapsed_sec"] or 0)
        backup_rows = [row for row in self.sources if row.get("source_role") == "jsonl_backup"]
        write_json_atomic(
            self.evidence_dir / "backup_exclusion.json",
            {
                "policy": "Backup files are hashed for provenance only and excluded from formal processing.",
                "excluded_files": len(backup_rows),
                "excluded_expected_records": sum(int(row.get("expected_records") or 0) for row in backup_rows),
                "files": [
                    {
                        "source_file_id": row["source_file_id"],
                        "relative_path": row["relative_path"],
                        "raw_file_sha256": row.get("raw_file_sha256", ""),
                        "expected_records": int(row.get("expected_records") or 0),
                        "read_status": row.get("read_status", ""),
                    }
                    for row in backup_rows
                ],
            },
        )
        self._progress(f"registries files={summary['source_files']} cities={summary['cities']} departments={summary['departments']}")

    def _restore_checkpoint_states(self, checkpoint: dict[str, Any]) -> None:
        states = checkpoint.get("files", {})
        for row in self.sources:
            state = states.get(row["source_file_id"])
            if not state:
                continue
            for key in ("raw_file_sha256", "actual_records", "read_status", "error_message", "elapsed_sec", "silver_path", "bronze_path"):
                if key in state:
                    row[key] = state[key]

    def _select_sources(self) -> list[dict[str, Any]]:
        if self.sample:
            chosen: list[dict[str, Any]] = []
            standalone = [row for row in self.sources if row["relative_path"] == "data/苏州.xlsx"]
            summary_xlsx = [
                row for row in self.sources
                if row["relative_path"].lower().endswith(".xlsx")
                and "地方政府留言板块爬虫数据汇总" in row["relative_path"]
            ]
            primary_jsonl = [row for row in self.sources if row["source_role"] == "jsonl_primary"]
            checkpoint_jsonl = [row for row in self.sources if row["source_role"] == "jsonl_checkpoint" or row.get("filename_hint") == "checkpoint"]
            for candidates in (standalone, summary_xlsx, primary_jsonl, checkpoint_jsonl):
                if candidates:
                    chosen.append(candidates[0])
            if not chosen:
                chosen = self.sources[:4]
            if self.max_files is not None:
                chosen = chosen[: self.max_files]
            return chosen
        formal_sources = [row for row in self.sources if row.get("source_role") != "jsonl_backup"]
        if self.max_files is not None:
            return formal_sources[: self.max_files]
        return formal_sources

    def _ensure_source_hashes(self) -> None:
        from national_agent.registries.common import file_sha256

        for index, row in enumerate(self.selected_sources, 1):
            digest = file_sha256(Path(row["absolute_path"]))
            if row.get("raw_file_sha256") and row["raw_file_sha256"] != digest:
                self._progress(f"source SHA256 changed: {row['relative_path']}")
            row["raw_file_sha256"] = digest
            if index % 100 == 0 or index == len(self.selected_sources):
                self._progress(f"source SHA256 {index}/{len(self.selected_sources)}")

    def _compute_source_signature(self) -> str:
        payload = {
            "pipeline_version": self.pipeline_version,
            "mapping_version": self.mapping_version,
            "config_sha256": hashlib.sha256(self.config_path.read_bytes()).hexdigest(),
            "sample": self.sample,
            "max_files": self.max_files,
            "max_records_per_file": self.max_records_per_file,
            "sources": [
                [row["source_file_id"], row["relative_path"], row["source_role"], row["source_rank"], row["size_bytes"], row["modified_time"], row["raw_file_sha256"]]
                for row in self.selected_sources
            ],
        }
        return hashlib.sha256(json.dumps(payload, ensure_ascii=False, sort_keys=True).encode("utf-8")).hexdigest()

    def _required_outputs_exist(self, checkpoint: dict[str, Any]) -> bool:
        required = [
            self.gold_city_dir / "part-00000.parquet",
            self.gold_map_dir / "part-00000.parquet",
            self.releases_dir / "catalog.parquet",
            self.releases_dir / "current_message_index.parquet",
        ]
        for state in checkpoint.get("files", {}).values():
            for key in ("silver_path", "bronze_path"):
                if state.get(key):
                    required.append(Path(state[key]))
        return all(path.is_file() for path in required)

    def _write_source_registry(self) -> None:
        write_csv_atomic(self.manifests_dir / "source_file_registry.csv", self.sources, SOURCE_FIELDS)

    def _process_file(self, source: dict[str, Any], context: MappingContext, source_index: int, total: int) -> dict[str, Any]:
        file_started = time.perf_counter()
        source_path = Path(source["absolute_path"])
        source_file_id = source["source_file_id"]
        silver_path = self.silver_dir / f"{source_file_id}.parquet"
        bronze_path = self.bronze_dir / "source_files" / f"{source_file_id}.parquet"
        quarantine_path = self.bronze_dir / "quarantine" / f"{source_file_id}.parquet"
        source["raw_file_sha256"] = source.get("raw_file_sha256") or ""
        source["silver_path"] = str(silver_path)
        source["bronze_path"] = str(bronze_path)
        source["actual_records"] = 0
        source["error_message"] = ""
        errors: list[dict[str, Any]] = []
        batch: list[dict[str, Any]] = []
        tmp_silver = silver_path.with_name(silver_path.name + ".tmp")
        writer: pq.ParquetWriter | None = None
        status = "success"
        try:
            silver_path.parent.mkdir(parents=True, exist_ok=True)
            writer = pq.ParquetWriter(tmp_silver, SILVER_SCHEMA, compression=self.compression)
            reader = iter_xlsx(source_path, context, self.max_records_per_file) if source_path.suffix.lower() in {".xlsx", ".xls"} else iter_jsonl(source_path, context, self.max_records_per_file)
            source_order = 0
            for event in reader:
                if event.kind == "error":
                    errors.append(
                        {
                            "quarantine_id": "err_" + stable_hash(f"{source_file_id}|{event.pointer}|{event.error_type}", 24),
                            "source_file_id": source_file_id,
                            "source_file_path": source["relative_path"],
                            "source_pointer": event.pointer,
                            "source_schema": event.schema_id,
                            "error_type": event.error_type,
                            "error_message": event.error_message,
                            "raw_hash": event.raw_hash,
                            "pipeline_version": self.pipeline_version,
                        }
                    )
                    continue
                source_order += 1
                row = normalize_record(
                    event.picked,
                    event.raw_extension,
                    event.raw_hash,
                    source,
                    event.pointer,
                    event.sheet,
                    event.row_no,
                    event.line_no,
                    event.json_pointer,
                    event.duplicate_header_mapping,
                    event.unmapped_fields,
                    self.audit_date,
                )
                row["source_schema"] = event.schema_id or source.get("schema_id", "")
                row["source_order"] = source_order
                identity_key, identity_type, record_id, message_id = _identity_fields(row)
                row["identity_key"] = identity_key
                row["identity_key_type"] = identity_type
                row["record_id"] = record_id
                row["message_id"] = message_id
                row["source_observation_id"] = "obs_" + stable_hash(
                    f"observation|{source_file_id}|{source['raw_file_sha256']}|{event.pointer}", 32
                )
                row["duplicate_group_id"] = identity_key
                batch.append(row)
                source["actual_records"] += 1
                if len(batch) >= self.batch_size:
                    writer.write_table(pa.Table.from_pylist(batch, schema=SILVER_SCHEMA))
                    batch.clear()
                    self._update_peak_memory()
            if batch:
                writer.write_table(pa.Table.from_pylist(batch, schema=SILVER_SCHEMA))
                batch.clear()
            writer.close()
            writer = None
            os.replace(tmp_silver, silver_path)
            source["read_status"] = "success"
        except Exception as exc:
            status = "error"
            source["read_status"] = "error"
            source["error_message"] = f"{type(exc).__name__}: {str(exc)[:500]}"
            errors.append(
                {
                    "quarantine_id": "err_" + stable_hash(f"{source_file_id}|file|{type(exc).__name__}", 24),
                    "source_file_id": source_file_id,
                    "source_file_path": source["relative_path"],
                    "source_pointer": "file",
                    "source_schema": source.get("schema_id", ""),
                    "error_type": "file_" + type(exc).__name__,
                    "error_message": source["error_message"],
                    "raw_hash": "",
                    "pipeline_version": self.pipeline_version,
                }
            )
            if writer is not None:
                writer.close()
            if tmp_silver.exists():
                tmp_silver.unlink()
            if silver_path.exists():
                silver_path.unlink()
        finally:
            source["elapsed_sec"] = round(time.perf_counter() - file_started, 4)

        quarantine_schema = pa.schema(
            [
                ("quarantine_id", pa.string()),
                ("source_file_id", pa.string()),
                ("source_file_path", pa.string()),
                ("source_pointer", pa.string()),
                ("source_schema", pa.string()),
                ("error_type", pa.string()),
                ("error_message", pa.string()),
                ("raw_hash", pa.string()),
                ("pipeline_version", pa.string()),
            ]
        )
        quarantine_table = pa.Table.from_pylist(errors, schema=quarantine_schema)
        _write_parquet_atomic(quarantine_path, quarantine_table, self.compression)
        bronze_row = {
            "source_file_id": source_file_id,
            "relative_path": source["relative_path"],
            "absolute_path": source["absolute_path"],
            "source_role": source["source_role"],
            "file_format": source["file_format"],
            "input_bytes": source["size_bytes"],
            "raw_file_sha256": source["raw_file_sha256"],
            "raw_reference_only": True,
            "raw_copied": False,
            "schema_id": source.get("schema_id", ""),
            "province_name": source.get("province_name", ""),
            "city_code": source["city_code"],
            "city_name": source["city_name"],
            "platform_key": source["platform_key"],
            "platform_name": source.get("platform_name", ""),
            "actual_records": source["actual_records"],
            "quarantined_errors": len(errors),
            "read_status": status,
            "error_message": source["error_message"],
            "elapsed_sec": source["elapsed_sec"],
            "silver_path": str(silver_path) if status == "success" else "",
            "pipeline_version": self.pipeline_version,
            "mapping_version": self.mapping_version,
        }
        _write_parquet_atomic(bronze_path, pa.Table.from_pylist([bronze_row]), self.compression)
        if source_index % 10 == 0 or source_index == total:
            self._progress(f"ingest {source_index}/{total} records={source['actual_records']} file={source['relative_path']}")
        return {
            "source_file_id": source_file_id,
            "source_role": source["source_role"],
            "source_rank": int(source["source_rank"]),
            "pipeline_version": source["pipeline_version"],
            "raw_file_sha256": source["raw_file_sha256"],
            "size_bytes": source["size_bytes"],
            "modified_time": source["modified_time"],
            "actual_records": source["actual_records"],
            "read_status": source["read_status"],
            "error_message": source["error_message"],
            "elapsed_sec": source["elapsed_sec"],
            "silver_path": str(silver_path) if status == "success" else "",
            "bronze_path": str(bronze_path),
            "quarantine_path": str(quarantine_path),
            "quarantined_errors": len(errors),
        }

    def _ingest(self, checkpoint: dict[str, Any], context: MappingContext) -> dict[str, Any]:
        old_states = checkpoint.get("files", {})
        states: dict[str, dict[str, Any]] = {}
        skipped_files = 0
        processed_files = 0
        total = len(self.selected_sources)
        for index, source in enumerate(self.selected_sources, 1):
            old = old_states.get(source["source_file_id"], {})
            silver_path = Path(source.get("silver_path") or self.silver_dir / f"{source['source_file_id']}.parquet")
            bronze_path = Path(source.get("bronze_path") or self.bronze_dir / "source_files" / f"{source['source_file_id']}.parquet")
            unchanged_stat = (
                old.get("size_bytes") == source["size_bytes"]
                and old.get("modified_time") == source["modified_time"]
                and old.get("source_role") == source["source_role"]
                and old.get("source_rank") == int(source["source_rank"])
                and old.get("pipeline_version") == source["pipeline_version"]
                and old.get("raw_file_sha256")
            )
            if not self.force and unchanged_stat and silver_path.is_file() and bronze_path.is_file():
                source["raw_file_sha256"] = old["raw_file_sha256"]
                source["actual_records"] = int(old.get("actual_records", 0))
                source["read_status"] = old.get("read_status", "success")
                source["error_message"] = old.get("error_message", "")
                source["elapsed_sec"] = float(old.get("elapsed_sec", 0))
                source["silver_path"] = str(silver_path)
                source["bronze_path"] = str(bronze_path)
                states[source["source_file_id"]] = old
                skipped_files += 1
                if index % 10 == 0 or index == total:
                    self._progress(f"checkpoint skip {index}/{total} file={source['relative_path']}")
                continue
            if not source.get("raw_file_sha256"):
                from national_agent.registries.common import file_sha256

                source["raw_file_sha256"] = file_sha256(Path(source["absolute_path"]))
            state = self._process_file(source, context, index, total)
            processed_files += 1
            states[source["source_file_id"]] = state
            checkpoint["files"] = states
            checkpoint["source_signature"] = self.source_signature
            checkpoint["finalize_complete"] = False
            checkpoint["updated_at"] = _utc_now()
            write_json_atomic(self.checkpoint_path, checkpoint)
            self._write_source_registry()
        self.ingest_elapsed = time.perf_counter() - (self.started + self.ingest_elapsed)
        checkpoint["files"] = states
        checkpoint["source_signature"] = self.source_signature
        checkpoint["finalize_complete"] = False
        checkpoint["ingest_stats"] = {
            "selected_files": total,
            "processed_files": processed_files,
            "skipped_files": skipped_files,
        }
        checkpoint["updated_at"] = _utc_now()
        write_json_atomic(self.checkpoint_path, checkpoint)
        self._write_source_registry()
        return states

    def _collect_silver_paths(self) -> list[Path]:
        paths = []
        for source in self.selected_sources:
            if source.get("read_status") == "success" and source.get("silver_path"):
                path = Path(source["silver_path"])
                if path.is_file():
                    paths.append(path)
        return sorted(paths, key=lambda path: path.name)

    def _finalize_dedupe(self) -> tuple[dict[str, Any], DedupeFinalizer | None]:
        finalize_started = time.perf_counter()
        self.silver_paths = self._collect_silver_paths()
        db_path = self.state_dir / "dedupe.sqlite"
        for candidate in (db_path, Path(str(db_path) + "-journal"), Path(str(db_path) + "-wal"), Path(str(db_path) + "-shm")):
            if candidate.exists():
                candidate.unlink()
        dedupe = DedupeFinalizer(
            db_path,
            batch_size=int(self.config.get("dedupe", {}).get("sqlite_batch_size", 50000)),
            cache_mb=int(self.config.get("dedupe", {}).get("sqlite_cache_mb", 256)),
        )
        columns = [
            "source_observation_id",
            "source_file_id",
            "source_rank",
            "source_order",
            "identity_key",
            "identity_key_type",
            "content_hash",
        ]
        try:
            for index, path in enumerate(self.silver_paths, 1):
                parquet = pq.ParquetFile(path)
                try:
                    for batch in parquet.iter_batches(batch_size=50000, columns=columns):
                        dedupe.add_observations(batch.to_pylist())
                finally:
                    parquet.close()
                del parquet
                if index % 50 == 0 or index == len(self.silver_paths):
                    self._progress(f"dedupe scan {index}/{len(self.silver_paths)} observations={dedupe.observations}")
            summary = dedupe.finalize()
            self._progress(f"dedupe SQL identities={summary['identities']} current={summary['current_records']} reasons={summary['dedupe_reasons']}")
            for index, path in enumerate(self.silver_paths, 1):
                table = pq.read_table(path)
                validate_silver_schema(table.schema)
                source_file_id = table.column("source_file_id")[0].as_py() if table.num_rows else path.stem
                updates = dedupe.updates_for_file(source_file_id)
                if len(updates) != table.num_rows:
                    raise ValueError(f"dedupe update count mismatch for {path}: {len(updates)} != {table.num_rows}")
                if table.num_rows:
                    orders = table.column("source_order").to_pylist()
                    if orders != [item[0] for item in updates]:
                        raise ValueError(f"dedupe source_order mismatch for {path}")
                replacements = {
                    "pipeline_version": pa.array([self.pipeline_version] * table.num_rows, type=pa.string()),
                    "version_no": pa.array([item[1] for item in updates], type=pa.int32()),
                    "dedupe_reason": pa.array([item[2] for item in updates], type=pa.string()),
                    "duplicate_of_observation_id": pa.array([item[3] for item in updates], type=pa.string()),
                    "is_current": pa.array([bool(item[4]) for item in updates], type=pa.bool_()),
                }
                for name, array in replacements.items():
                    field_index = table.schema.get_field_index(name)
                    table = table.set_column(field_index, pa.field(name, SILVER_SCHEMA.field(name).type), array)
                tmp = path.with_name(path.name + ".tmp")
                pq.write_table(table, tmp, compression=self.compression)
                del table
                replacements.clear()
                gc.collect()
                os.replace(tmp, path)
                self._update_peak_memory()
                if index % 50 == 0 or index == len(self.silver_paths):
                    self._progress(f"silver finalize {index}/{len(self.silver_paths)}")
            summary["rewrite_elapsed_sec"] = round(time.perf_counter() - finalize_started - summary["finalize_elapsed_sec"], 3)
            write_json_atomic(self.evidence_dir / "dedupe_summary.json", summary)
            self.finalize_elapsed = time.perf_counter() - finalize_started
            return summary, None
        finally:
            dedupe.close()

    def _build_enriched(self) -> list[Path]:
        paths: list[Path] = []
        for index, silver_path in enumerate(self.silver_paths, 1):
            table = pq.read_table(silver_path)
            if not table.num_rows:
                continue
            mask = pa.compute.equal(table.column("is_current"), pa.scalar(True))
            table = table.filter(mask)
            if not table.num_rows:
                continue
            departments = table.column("department").to_pylist()
            table = table.append_column("department_id", pa.array(["dept_" + stable_hash(value, 12) if value else None for value in departments], type=pa.string()))
            table = table.append_column("category", table.column("raw_category"))
            table = table.append_column("category_source", pa.array(["raw"] * table.num_rows, type=pa.string()))
            table = table.append_column("quarter", pa.array([_quarter(value) for value in table.column("message_date").to_pylist()], type=pa.string()))
            table = table.append_column("taxonomy_status", pa.array(["not_run"] * table.num_rows, type=pa.string()))
            table = table.append_column("classification_version", pa.nulls(table.num_rows, type=pa.string()))
            table = table.append_column("classification_model_version", pa.nulls(table.num_rows, type=pa.string()))
            table = table.append_column("pii_masking_required", pa.array([bool(values) for values in table.column("pii_flags").to_pylist()], type=pa.bool_()))
            table = table.append_column("analytics_eligible", pa.array([True] * table.num_rows, type=pa.bool_()))
            table = table.append_column("enrichment_version", pa.array([self.pipeline_version] * table.num_rows, type=pa.string()))
            relative_silver = str(silver_path.relative_to(self.warehouse_dir)).replace("\\", "/")
            table = table.append_column("silver_path", pa.array([relative_silver] * table.num_rows, type=pa.string()))
            output = self.enriched_dir / silver_path.name
            _write_parquet_atomic(output, table, self.compression)
            paths.append(output)
            del table
            self._update_peak_memory()
            if index % 50 == 0 or index == len(self.silver_paths):
                self._progress(f"enriched {index}/{len(self.silver_paths)} files={len(paths)}")
        self.enriched_paths = sorted(paths, key=lambda path: path.name)
        return self.enriched_paths

    def _build_gold(self) -> dict[str, Any]:
        import polars as pl

        self.gold_city_dir.mkdir(parents=True, exist_ok=True)
        self.gold_map_dir.mkdir(parents=True, exist_ok=True)
        if not self.enriched_paths:
            empty_city = pl.DataFrame(
                {
                    "city_code": pl.Series([], dtype=pl.String),
                    "city_name": pl.Series([], dtype=pl.String),
                    "province_name": pl.Series([], dtype=pl.String),
                    "quarter": pl.Series([], dtype=pl.String),
                    "raw_records": pl.Series([], dtype=pl.Int64),
                    "message_count": pl.Series([], dtype=pl.Int64),
                    "effective_records": pl.Series([], dtype=pl.Int64),
                    "reply_count": pl.Series([], dtype=pl.Int64),
                    "reply_rate": pl.Series([], dtype=pl.Float64),
                    "platform_count": pl.Series([], dtype=pl.Int64),
                    "source_file_count": pl.Series([], dtype=pl.Int64),
                }
            )
            empty_city.write_parquet(self.gold_city_dir / "part-00000.parquet", compression=self.compression)
            pl.DataFrame({"city_code": pl.Series([], dtype=pl.String)}).write_parquet(self.gold_map_dir / "part-00000.parquet", compression=self.compression)
            return {"city_quarter_rows": 0, "map_index_rows": 0}

        current = pl.scan_parquet([str(path) for path in self.enriched_paths]).with_columns(
            pl.col("quarter").alias("quarter"),
            pl.col("source_city_code").alias("city_code"),
            pl.col("source_city_name").alias("city_name"),
            pl.col("source_province_name").alias("province_name"),
        )
        dims = ["city_code", "city_name", "province_name", "quarter"]
        city_quarter = current.group_by(dims).agg(
            pl.len().alias("message_count"),
            pl.col("reply_body").is_not_null().sum().alias("reply_count"),
            pl.col("platform_key").n_unique().alias("platform_count"),
            pl.col("source_file_id").n_unique().alias("source_file_count"),
            pl.col("message_date").filter(pl.col("message_date").is_not_null()).min().alias("first_message_date"),
            pl.col("message_date").filter(pl.col("message_date").is_not_null()).max().alias("last_message_date"),
            pl.col("reply_date").filter(pl.col("reply_date").is_not_null()).max().alias("last_reply_date"),
        ).with_columns(
            (pl.col("reply_count") / pl.col("message_count")).alias("reply_rate"),
            pl.col("message_count").alias("effective_records"),
        )

        def count_json(frame: pl.DataFrame, value_column: str, output_column: str, dims: list[str]) -> pl.DataFrame:
            counted = frame.group_by(dims + [value_column]).len().collect()
            buckets: dict[tuple[Any, ...], dict[str, int]] = defaultdict(dict)
            for row in counted.iter_rows(named=True):
                key = tuple(row[dim] for dim in dims)
                value = str(row[value_column]) if row[value_column] is not None else "unknown"
                buckets[key][value] = int(row["len"])
            return pl.DataFrame(
                [
                    {**{dim: key[index] for index, dim in enumerate(dims)}, output_column: json.dumps(buckets[key], ensure_ascii=False, sort_keys=True)}
                    for key in sorted(buckets, key=lambda item: tuple(str(part) for part in item))
                ],
                schema_overrides={output_column: pl.String},
            )

        category_counts = count_json(current, "raw_category", "category_counts_json", dims)
        department_counts = count_json(current, "department", "department_counts_json", dims)
        quality_counted = (
            current.select(dims + ["quality_flags"])
            .explode("quality_flags")
            .filter(pl.col("quality_flags").is_not_null())
            .group_by(dims + ["quality_flags"])
            .len()
            .collect()
        )
        quality_buckets: dict[tuple[Any, ...], dict[str, int]] = defaultdict(dict)
        for row in quality_counted.iter_rows(named=True):
            key = tuple(row[dim] for dim in dims)
            quality_buckets[key][str(row["quality_flags"])] = int(row["len"])
        quality_counts = pl.DataFrame(
            [
                {**{dim: key[index] for index, dim in enumerate(dims)}, "quality_flag_counts_json": json.dumps(quality_buckets[key], ensure_ascii=False, sort_keys=True)}
                for key in sorted(quality_buckets, key=lambda item: tuple(str(part) for part in item))
            ],
            schema_overrides={"quality_flag_counts_json": pl.String},
        )

        raw = pl.scan_parquet([str(path) for path in self.silver_paths]).with_columns(
            pl.when(pl.col("message_date").is_not_null())
            .then(pl.format("{}-Q{}", pl.col("message_date").dt.year(), ((pl.col("message_date").dt.month() - 1) // 3 + 1)))
            .otherwise(pl.lit("unknown_quarter"))
            .alias("quarter"),
            pl.col("source_city_code").alias("city_code"),
            pl.col("source_city_name").alias("city_name"),
            pl.col("source_province_name").alias("province_name"),
        )
        raw_counts = raw.group_by(dims).len().rename({"len": "raw_records"})
        city_quarter = (
            city_quarter.join(raw_counts, on=dims, how="left")
            .join(category_counts.lazy(), on=dims, how="left")
            .join(department_counts.lazy(), on=dims, how="left")
            .join(quality_counts.lazy(), on=dims, how="left")
            .with_columns(
                pl.col("raw_records").fill_null(0),
                pl.col("category_counts_json").fill_null("{}"),
                pl.col("department_counts_json").fill_null("{}"),
                pl.col("quality_flag_counts_json").fill_null("{}"),
                pl.lit(0, dtype=pl.Int64).alias("classified_records"),
                pl.col("message_count").alias("unclassified_records"),
                pl.lit(0.0).alias("classification_coverage"),
                pl.lit("not_run").alias("classification_status"),
                pl.lit(self.taxonomy_version).alias("taxonomy_version"),
                pl.lit(None, dtype=pl.String).alias("classification_model_version"),
                pl.lit(self.pipeline_version).alias("statistics_version"),
                pl.max_horizontal("last_message_date", "last_reply_date").alias("observation_cutoff"),
                pl.lit(self.source_signature).alias("data_snapshot_id"),
                pl.lit(None, dtype=pl.String).alias("comparison_reason"),
                pl.lit(None, dtype=pl.String).alias("report_json"),
                pl.lit(None, dtype=pl.String).alias("report_version"),
                pl.lit("pending").alias("review_status"),
                pl.lit(None, dtype=pl.String).alias("reviewed_at"),
                pl.lit(None, dtype=pl.String).alias("reviewer_note"),
                pl.lit(self.mapping_version).alias("mapping_version"),
                pl.lit(self.pipeline_version).alias("pipeline_version"),
            )
            .sort(dims)
        )
        city_quarter.sink_parquet(self.gold_city_dir / "part-00000.parquet", compression=self.compression)

        map_index = current.group_by(["city_code", "city_name", "province_name"]).agg(
            pl.len().alias("record_count"),
            pl.col("quarter").n_unique().alias("quarter_count"),
            pl.col("message_date").filter(pl.col("message_date").is_not_null()).min().alias("earliest_message_date"),
            pl.col("message_date").filter(pl.col("message_date").is_not_null()).max().alias("latest_message_date"),
            pl.col("platform_key").n_unique().alias("observed_platform_count"),
            pl.col("source_file_id").n_unique().alias("observed_source_file_count"),
        )
        registry = pl.read_csv(self.manifests_dir / "city_registry.csv", encoding="utf-8-sig").select(
            ["city_code", "city_name", "province_name", "city_level", "confirmation", "official_code_status", "source_file_count", "platform_count"]
        )
        map_index = registry.lazy().join(map_index, on=["city_code", "city_name", "province_name"], how="left").with_columns(
            pl.col("record_count").fill_null(0),
            pl.col("quarter_count").fill_null(0),
            pl.col("observed_platform_count").fill_null(0),
            pl.col("observed_source_file_count").fill_null(0),
            pl.when(pl.col("record_count") > 0).then(pl.lit("has_data"))
            .when(pl.col("source_file_count") > 0).then(pl.lit("scanned_zero"))
            .otherwise(pl.lit("not_covered")).alias("coverage_status"),
            pl.lit([], dtype=pl.List(pl.String)).alias("quality_flags"),
            pl.lit(False).alias("report_available"),
            pl.lit(None, dtype=pl.String).alias("report_path"),
            pl.lit("pending").alias("report_status"),
            pl.lit(self.mapping_version).alias("mapping_version"),
            pl.lit(self.pipeline_version).alias("pipeline_version"),
            pl.lit(self.source_signature).alias("data_snapshot_id"),
        ).sort(["province_name", "city_name"])
        map_index.sink_parquet(self.gold_map_dir / "part-00000.parquet", compression=self.compression)
        result = {
            "city_quarter_rows": city_quarter.select(pl.len()).collect().item(),
            "map_index_rows": map_index.select(pl.len()).collect().item(),
            "path": str(self.gold_city_dir / "part-00000.parquet"),
            "map_path": str(self.gold_map_dir / "part-00000.parquet"),
        }
        self._progress(f"gold city_quarter={result['city_quarter_rows']} map_index={result['map_index_rows']}")
        return result

    def _build_releases(self, dedupe_summary: dict[str, Any]) -> dict[str, Any]:
        import polars as pl

        self.releases_dir.mkdir(parents=True, exist_ok=True)
        if self.enriched_paths:
            release = pl.scan_parquet([str(path) for path in self.enriched_paths]).select(
                [
                    "record_id",
                    "message_id",
                    "source_observation_id",
                    "source_file_id",
                    "platform_key",
                    "source_city_code",
                    "source_city_name",
                    "message_date",
                    "reply_date",
                    "department",
                    "raw_category",
                    "content_hash",
                    "identity_key",
                    "identity_key_type",
                    "version_no",
                    "dedupe_reason",
                    "quality_flags",
                    "silver_path",
                    "mapping_version",
                    "pipeline_version",
                ]
            )
            release.sink_parquet(self.releases_dir / "current_message_index.parquet", compression=self.compression)
            release_rows = release.select(pl.len()).collect().item()
        else:
            pl.DataFrame({"record_id": pl.Series([], dtype=pl.String)}).write_parquet(
                self.releases_dir / "current_message_index.parquet", compression=self.compression
            )
            release_rows = 0

        catalog_rows: list[dict[str, Any]] = []
        layers = {
            "bronze": self.bronze_dir,
            "silver": self.silver_dir,
            "enriched": self.enriched_dir,
            "gold": self.warehouse_dir / "gold",
            "releases": self.releases_dir,
        }
        for layer, directory in layers.items():
            for path in sorted(directory.rglob("*.parquet")):
                if path.name.endswith(".tmp"):
                    continue
                metadata = pq.ParquetFile(path).metadata
                catalog_rows.append(
                    {
                        "layer": layer,
                        "relative_path": str(path.relative_to(self.warehouse_dir)).replace("\\", "/"),
                        "format": "parquet",
                        "row_count": metadata.num_rows,
                        "row_groups": metadata.num_row_groups,
                        "bytes": path.stat().st_size,
                        "compression": self.compression,
                        "pipeline_version": self.pipeline_version,
                        "mapping_version": self.mapping_version,
                        "data_snapshot_id": self.source_signature,
                        "created_at": _utc_now(),
                    }
                )
        _write_parquet_atomic(
            self.releases_dir / "catalog.parquet",
            pa.Table.from_pylist(catalog_rows, schema=pa.schema([
                ("layer", pa.string()),
                ("relative_path", pa.string()),
                ("format", pa.string()),
                ("row_count", pa.int64()),
                ("row_groups", pa.int32()),
                ("bytes", pa.int64()),
                ("compression", pa.string()),
                ("pipeline_version", pa.string()),
                ("mapping_version", pa.string()),
                ("data_snapshot_id", pa.string()),
                ("created_at", pa.string()),
            ])),
            self.compression,
        )
        manifest = {
            "release_id": "release_" + self.source_signature[:20],
            "data_snapshot_id": self.source_signature,
            "pipeline_version": self.pipeline_version,
            "mapping_version": self.mapping_version,
            "link_semantics_version": self.link_semantics_version,
            "taxonomy_version": self.taxonomy_version,
            "created_at": _utc_now(),
            "current_message_index_rows": release_rows,
            "silver_observations": dedupe_summary.get("observations", 0),
            "identities": dedupe_summary.get("identities", 0),
            "catalog_rows": len(catalog_rows),
            "classification_status": "not_run",
            "review_status": "pending",
            "raw_data_policy": "bronze references raw files; raw files are not copied",
        }
        write_json_atomic(self.releases_dir / "release_manifest.json", manifest)
        write_json_atomic(self.evidence_dir / "release_manifest.json", manifest)
        self._progress(f"releases current_index={release_rows} catalog={len(catalog_rows)}")
        return manifest

    def _update_runtime_manifests(self) -> dict[str, Any]:
        import polars as pl

        department_rows: list[dict[str, Any]] = []
        if self.enriched_paths:
            departments = (
                pl.scan_parquet([str(path) for path in self.enriched_paths])
                .filter(pl.col("department").is_not_null() & (pl.col("department") != ""))
                .group_by("department")
                .agg(
                    pl.len().alias("record_count"),
                    pl.col("source_city_code").n_unique().alias("city_count"),
                    pl.col("platform_key").n_unique().alias("platform_count"),
                    pl.col("source_file_id").n_unique().alias("source_file_count"),
                    pl.col("message_date").filter(pl.col("message_date").is_not_null()).min().alias("first_message_date"),
                    pl.col("message_date").filter(pl.col("message_date").is_not_null()).max().alias("last_message_date"),
                )
                .sort("department")
                .collect(engine="streaming")
            )
            for item in departments.to_dicts():
                name = item["department"]
                department_rows.append(
                    {
                        "department_id": "dept_" + stable_hash(name, 12),
                        "department_name": name,
                        "normalized_name": re.sub(r"\s+", "", name),
                        "record_count": int(item["record_count"] or 0),
                        "city_count": int(item["city_count"] or 0),
                        "platform_count": int(item["platform_count"] or 0),
                        "source_file_count": int(item["source_file_count"] or 0),
                        "first_message_date": item.get("first_message_date").isoformat() if item.get("first_message_date") else "",
                        "last_message_date": item.get("last_message_date").isoformat() if item.get("last_message_date") else "",
                        "mapping_version": self.mapping_version,
                    }
                )
        write_csv_atomic(self.manifests_dir / "department_registry.csv", department_rows, DEPARTMENT_FIELDS)

        existing_conflicts = read_csv(self.manifests_dir / "mapping_conflicts.csv")
        preserved_conflicts = [row for row in existing_conflicts if row.get("conflict_type") in {"schema_mapping_ambiguity", "unmapped_source_field", "province_group_label", "filename_leakage"}]
        runtime_conflicts: list[dict[str, Any]] = []
        mismatch_groups: list[dict[str, Any]] = []
        if self.silver_paths:
            mismatches = (
                pl.scan_parquet([str(path) for path in self.silver_paths])
                .filter(pl.col("admin_mismatch"))
                .group_by(["source_file_id", "source_file_path", "source_city_name", "record_city_name"])
                .len()
                .collect(engine="streaming")
            )
            mismatch_groups = mismatches.to_dicts()
            source_by_id = {row["source_file_id"]: row for row in self.sources}
            for item in mismatch_groups:
                source = source_by_id.get(item["source_file_id"], {})
                runtime_conflicts.append(
                    {
                        "conflict_id": "conf_" + stable_hash(f"admin|{item['source_file_id']}|{item['record_city_name']}", 20),
                        "conflict_type": "record_path_admin_mismatch",
                        "source_file_id": item["source_file_id"],
                        "relative_path": item["source_file_path"],
                        "source_schema": source.get("schema_id", ""),
                        "field_name": "city",
                        "path_value": item["source_city_name"],
                        "record_value": item["record_city_name"] or "",
                        "record_count": int(item["len"]),
                        "severity": "high",
                        "resolution": "source_city_retained; record_city_preserved_for_review",
                        "status": "pending",
                        "mapping_version": self.mapping_version,
                    }
                )
        write_csv_atomic(self.manifests_dir / "mapping_conflicts.csv", preserved_conflicts + runtime_conflicts, CONFLICT_FIELDS)

        existing_reviews = read_csv(self.manifests_dir / "mapping_review_queue.csv")
        preserved_reviews = [
            row for row in existing_reviews
            if row.get("issue_type") in {"unknown_city", "unknown_platform", "ambiguous_core_schema", "province_group_label", "filename_leakage"}
        ]
        runtime_reviews: list[dict[str, Any]] = []
        for item in mismatch_groups:
            runtime_reviews.append(
                {
                    "review_id": "review_" + stable_hash(f"admin|{item['source_file_id']}|{item['record_city_name']}", 20),
                    "issue_type": "record_path_admin_mismatch",
                    "priority": "high",
                    "source_file_id": item["source_file_id"],
                    "relative_path": item["source_file_path"],
                    "source_schema": "",
                    "field_name": "city",
                    "current_value": item["record_city_name"] or "",
                    "proposed_value": item["source_city_name"],
                    "evidence": "Record city differs from file path claim; no automatic override.",
                    "status": "pending",
                    "mapping_version": self.mapping_version,
                }
            )
        write_csv_atomic(self.manifests_dir / "mapping_review_queue.csv", preserved_reviews + runtime_reviews, REVIEW_FIELDS)
        result = {
            "departments": len(department_rows),
            "runtime_admin_mismatch_groups": len(mismatch_groups),
            "runtime_admin_mismatch_records": sum(int(item["len"]) for item in mismatch_groups),
            "mapping_conflicts": len(preserved_conflicts) + len(runtime_conflicts),
            "mapping_review_queue": len(preserved_reviews) + len(runtime_reviews),
        }
        write_json_atomic(self.evidence_dir / "manifest_update_summary.json", result)
        return result

    def _coverage_and_reconciliation(self, dedupe_summary: dict[str, Any]) -> dict[str, Any]:
        import polars as pl

        total_records = 0
        known_city_records = 0
        known_platform_records = 0
        recognized_schema_records = 0
        field_counts: Counter[str] = Counter()
        candidate_content_groups = 0
        cross_file_candidate_content_groups = 0
        candidate_content_records = 0
        if self.silver_paths:
            scan = pl.scan_parquet([str(path) for path in self.silver_paths])
            totals = scan.select(
                pl.len().alias("total_records"),
                (pl.col("source_city_code") != "unknown").sum().alias("known_city_records"),
                (pl.col("platform_key") != "unknown").sum().alias("known_platform_records"),
                (~pl.col("source_schema").str.contains("UNKNOWN")).sum().alias("recognized_schema_records"),
                pl.col("title").is_not_null().sum().alias("title_records"),
                pl.col("body").is_not_null().sum().alias("body_records"),
                pl.col("reply_body").is_not_null().sum().alias("reply_body_records"),
                pl.col("department").is_not_null().sum().alias("department_records"),
                pl.col("message_date").is_not_null().sum().alias("message_date_records"),
                pl.col("reply_date").is_not_null().sum().alias("reply_date_records"),
                pl.col("raw_category").is_not_null().sum().alias("raw_category_records"),
                pl.col("platform_message_id").is_not_null().sum().alias("platform_message_id_records"),
                pl.col("original_link").is_not_null().sum().alias("original_link_records"),
            ).collect(engine="streaming").row(0, named=True)
            total_records = int(totals["total_records"])
            known_city_records = int(totals["known_city_records"])
            known_platform_records = int(totals["known_platform_records"])
            recognized_schema_records = int(totals["recognized_schema_records"])
            field_counts = {key: int(value) for key, value in totals.items() if key.endswith("_records") and key not in {"known_city_records", "known_platform_records", "recognized_schema_records"}}
            content_groups = (
                scan.group_by("content_hash")
                .agg(pl.len().alias("records"), pl.col("source_file_id").n_unique().alias("source_files"))
                .filter(pl.col("records") > 1)
            )
            content_summary = content_groups.select(
                pl.len().alias("candidate_content_groups"),
                (pl.col("source_files") > 1).sum().alias("cross_file_candidate_content_groups"),
                pl.col("records").sum().alias("candidate_content_records"),
            ).collect(engine="streaming").row(0, named=True)
            candidate_content_groups = int(content_summary["candidate_content_groups"] or 0)
            cross_file_candidate_content_groups = int(content_summary["cross_file_candidate_content_groups"] or 0)
            candidate_content_records = int(content_summary["candidate_content_records"] or 0)

        source_total = len(self.selected_sources)
        source_known_city = sum(1 for row in self.selected_sources if row["city_code"] != "unknown")
        source_known_platform = sum(1 for row in self.selected_sources if row["platform_key"] != "unknown")
        mapping_rows = read_csv(self.phase0_dir / "inventories" / "schema_mapping.csv")
        mapped_schema_fields = sum(1 for row in mapping_rows if row.get("mapping_method") != "unmapped")
        unmapped_schema_fields = len(mapping_rows) - mapped_schema_fields
        coverage = {
            "mapping_version": self.mapping_version,
            "pipeline_version": self.pipeline_version,
            "source_file_coverage": {
                "files": source_total,
                "known_city_files": source_known_city,
                "known_platform_files": source_known_platform,
                "known_city_rate": source_known_city / source_total if source_total else 0.0,
                "known_platform_rate": source_known_platform / source_total if source_total else 0.0,
            },
            "record_mapping_coverage": {
                "records": total_records,
                "known_city_records": known_city_records,
                "known_platform_records": known_platform_records,
                "recognized_schema_records": recognized_schema_records,
                "known_city_rate": known_city_records / total_records if total_records else 0.0,
                "known_platform_rate": known_platform_records / total_records if total_records else 0.0,
                "recognized_schema_rate": recognized_schema_records / total_records if total_records else 0.0,
            },
            "field_coverage": {
                key: {"records": value, "rate": value / total_records if total_records else 0.0}
                for key, value in sorted(field_counts.items())
            },
            "candidate_schema_mapping": {
                "rows": len(mapping_rows),
                "mapped_rows": mapped_schema_fields,
                "unmapped_rows": unmapped_schema_fields,
                "mapped_rate": mapped_schema_fields / len(mapping_rows) if mapping_rows else 0.0,
                "note": "Phase0 candidate schema mapping; ambiguous aliases are documented, not silently treated as confirmed.",
            },
            "identity_and_candidate_groups": {
                "strong_key_identities": sum(item["identities"] for key, item in dedupe_summary.get("identity_key_types", {}).items() if key in {"original_link", "platform_message_id"}),
                "fallback_identities": sum(item["identities"] for key, item in dedupe_summary.get("identity_key_types", {}).items() if key == "source_raw_hash"),
                "identity_key_types": dedupe_summary.get("identity_key_types", {}),
                "candidate_content_groups": candidate_content_groups,
                "cross_file_candidate_content_groups": cross_file_candidate_content_groups,
                "candidate_content_records": candidate_content_records,
                "candidate_content_policy": "content_hash groups are review candidates only; never used as cross-file identity or automatic merge key",
            },
        }
        write_json_atomic(self.evidence_dir / "mapping_coverage.json", coverage)

        reconciliation_rows = []
        for source in self.selected_sources:
            expected = int(source.get("expected_records") or 0)
            actual = int(source.get("actual_records") or 0)
            if source.get("read_status") == "error":
                status = "file_error"
            elif actual == expected:
                status = "match"
            elif self.sample or self.max_records_per_file is not None:
                status = "sample_limited" if actual <= expected else "sample_over_expected"
            else:
                status = "mismatch"
            reconciliation_rows.append(
                {
                    "source_file_id": source["source_file_id"],
                    "relative_path": source["relative_path"],
                    "source_role": source["source_role"],
                    "file_format": source["file_format"],
                    "input_bytes": source["size_bytes"],
                    "phase0_expected_records": expected,
                    "silver_actual_records": actual,
                    "difference": actual - expected,
                    "read_status": source.get("read_status", ""),
                    "reconciliation_status": status,
                    "error_message": source.get("error_message", ""),
                }
            )
        write_csv_atomic(
            self.evidence_dir / "file_reconciliation.csv",
            reconciliation_rows,
            list(reconciliation_rows[0]) if reconciliation_rows else [
                "source_file_id", "relative_path", "source_role", "file_format", "input_bytes",
                "phase0_expected_records", "silver_actual_records", "difference", "read_status",
                "reconciliation_status", "error_message",
            ],
        )
        expected_total = sum(int(row.get("expected_records") or 0) for row in self.selected_sources)
        input_bytes = sum(int(row.get("size_bytes") or 0) for row in self.selected_sources)
        quarantine_files = list((self.bronze_dir / "quarantine").glob("*.parquet"))
        quarantined = 0
        for path in quarantine_files:
            metadata = pq.ParquetFile(path).metadata
            if path.stem in {row["source_file_id"] for row in self.selected_sources}:
                quarantined += metadata.num_rows
        reconciliation = {
            "scope": "sample" if self.sample else "full",
            "source_files": source_total,
            "phase0_expected_records": expected_total,
            "silver_actual_records": total_records,
            "difference": total_records - expected_total,
            "input_bytes": input_bytes,
            "quarantined_errors": quarantined,
            "files_match": sum(1 for row in reconciliation_rows if row["reconciliation_status"] == "match"),
            "files_mismatch": sum(1 for row in reconciliation_rows if row["reconciliation_status"] == "mismatch"),
            "files_error": sum(1 for row in reconciliation_rows if row["reconciliation_status"] == "file_error"),
            "files_sample_limited": sum(1 for row in reconciliation_rows if row["reconciliation_status"] == "sample_limited"),
            "dedupe_current_records": dedupe_summary.get("current_records", 0),
            "dedupe_identities": dedupe_summary.get("identities", 0),
            "sample_per_file_cap": self.max_records_per_file if self.sample else None,
            "reader_semantics_version": self.reader_semantics_version,
            "note": "Phase0 expected counts are nonempty XLSX rows plus expanded JSONL message records. Sample limits intentionally differ only when a per-file cap is set. Duplicate XLSX headers use unique column keys and first-non-empty mapping; row counts should remain aligned with Phase0.",
        }
        write_json_atomic(self.evidence_dir / "input_output_reconciliation.json", reconciliation)
        write_json_atomic(self.evidence_dir / "quarantine_summary.json", {
            "quarantine_files": len(quarantine_files),
            "quarantined_errors": quarantined,
            "policy": "Bad JSON/row/file errors are isolated with locator and hash; raw text is not copied into quarantine.",
        })
        return {"coverage": coverage, "reconciliation": reconciliation}

    def _cleanup_temp_files(self) -> list[str]:
        removed: list[str] = []
        directories = (self.bronze_dir, self.silver_dir, self.enriched_dir, self.warehouse_dir / "gold")
        candidates = []
        for directory in directories:
            if directory.exists():
                candidates.extend(directory.rglob("*.tmp"))
        if self.releases_dir.exists():
            candidates.extend(self.releases_dir.glob("*.tmp"))
        for path in candidates:
            resolved = path.resolve()
            if not resolved.is_relative_to(self.warehouse_dir.resolve()):
                raise ValueError(f"refusing to remove temp file outside warehouse: {resolved}")
            if resolved.is_file():
                resolved.unlink()
                removed.append(str(resolved))
        return removed

    def _performance(self, dedupe_summary: dict[str, Any], gold_summary: dict[str, Any], release_summary: dict[str, Any], removed_temp_files: list[str]) -> dict[str, Any]:
        layer_bytes: dict[str, int] = {}
        layer_files: dict[str, int] = {}
        for layer, directory in {
            "bronze": self.bronze_dir,
            "silver": self.silver_dir,
            "enriched": self.enriched_dir,
            "gold": self.warehouse_dir / "gold",
            "releases": self.releases_dir,
        }.items():
            files = [path for path in directory.rglob("*.parquet") if path.is_file()]
            layer_files[layer] = len(files)
            layer_bytes[layer] = sum(path.stat().st_size for path in files)
        input_bytes = sum(int(row.get("size_bytes") or 0) for row in self.selected_sources)
        elapsed = time.perf_counter() - self.started
        records = dedupe_summary.get("observations", 0)
        performance = {
            "scope": "sample" if self.sample else "full",
            "process_id": os.getpid(),
            "pipeline_version": self.pipeline_version,
            "mapping_version": self.mapping_version,
            "reader_semantics_version": self.reader_semantics_version,
            "link_semantics_version": self.link_semantics_version,
            "elapsed_sec": round(elapsed, 3),
            "ingest_elapsed_sec": round(self.ingest_elapsed, 3),
            "dedupe_finalize_elapsed_sec": round(self.finalize_elapsed, 3),
            "records": records,
            "records_per_sec": round(records / elapsed, 2) if elapsed else 0.0,
            "peak_memory_sampled_mb": round(self.peak_memory_mb, 2),
            "input_bytes": input_bytes,
            "output_bytes": sum(layer_bytes.values()),
            "output_bytes_by_layer": layer_bytes,
            "parquet_files_by_layer": layer_files,
            "removed_temp_files": removed_temp_files,
            "disk_free_bytes": shutil.disk_usage(self.warehouse_dir).free,
            "gold": gold_summary,
            "release_current_rows": release_summary.get("current_message_index_rows", 0),
            "raw_copy_policy": "bronze contains references and hashes only; 4GB raw inputs were not copied",
            "memory_measurement": "psutil process RSS sampled after batches/files; not OS peak counter",
        }
        write_json_atomic(self.evidence_dir / "performance.json", performance)
        return performance

    def _upgrade_bronze_versions(self, states: dict[str, dict[str, Any]]) -> int:
        upgraded = 0
        for state in states.values():
            path = Path(state.get("bronze_path") or "")
            if not path.is_file():
                continue
            resolved = path.resolve()
            if not resolved.is_relative_to(self.warehouse_dir.resolve()):
                raise ValueError(f"refusing to upgrade bronze outside warehouse: {resolved}")
            table = pq.read_table(path)
            field_index = table.schema.get_field_index("pipeline_version")
            if field_index < 0:
                raise ValueError(f"bronze schema missing pipeline_version: {path}")
            table = table.set_column(
                field_index,
                pa.field("pipeline_version", pa.string()),
                pa.array([self.pipeline_version] * table.num_rows, type=pa.string()),
            )
            tmp = path.with_name(path.name + ".tmp")
            pq.write_table(table, tmp, compression=self.compression)
            del table
            gc.collect()
            os.replace(tmp, path)
            upgraded += 1
        return upgraded

    def _finalize_only_ingest(self, checkpoint: dict[str, Any], context: MappingContext) -> dict[str, dict[str, Any]]:
        """Reuse valid checkpoint/silver files and ingest only missing or invalid ones."""
        old_states = checkpoint.get("files", {})
        states: dict[str, dict[str, Any]] = {}
        processed_files = 0
        skipped_files = 0
        total = len(self.selected_sources)
        for index, source in enumerate(self.selected_sources, 1):
            source_file_id = source["source_file_id"]
            old = old_states.get(source_file_id, {})
            silver_path = Path(old.get("silver_path") or (self.silver_dir / f"{source_file_id}.parquet"))
            bronze_path = Path(old.get("bronze_path") or (self.bronze_dir / "source_files" / f"{source_file_id}.parquet"))
            valid = (
                old.get("read_status") == "success"
                and int(old.get("actual_records") if old.get("actual_records") is not None else -1) == int(source.get("expected_records") or 0)
                and old.get("raw_file_sha256") == source["raw_file_sha256"]
                and old.get("source_role") == source["source_role"]
                and int(old.get("source_rank") if old.get("source_rank") is not None else -1) == int(source["source_rank"])
                and silver_path.is_file()
                and bronze_path.is_file()
                and silver_path.resolve().is_relative_to(self.warehouse_dir.resolve())
                and bronze_path.resolve().is_relative_to(self.warehouse_dir.resolve())
            )
            if valid:
                state = dict(old)
                state["pipeline_version"] = self.pipeline_version
                states[source_file_id] = state
                skipped_files += 1
            else:
                state = self._process_file(source, context, index, total)
                states[source_file_id] = state
                processed_files += 1
            if index % 50 == 0 or index == total:
                self._progress(
                    f"finalize-only checkpoint {index}/{total} reused={skipped_files} repaired={processed_files}"
                )
        upgraded_bronze = self._upgrade_bronze_versions(states)
        checkpoint["files"] = states
        checkpoint["source_signature"] = self.source_signature
        checkpoint["finalize_complete"] = False
        checkpoint["ingest_stats"] = {
            "selected_files": total,
            "processed_files": processed_files,
            "skipped_files": skipped_files,
            "mode": "finalize_only",
            "bronze_metadata_upgraded": upgraded_bronze,
        }
        checkpoint["updated_at"] = _utc_now()
        write_json_atomic(self.checkpoint_path, checkpoint)
        self._restore_checkpoint_states(checkpoint)
        self._write_source_registry()
        self.silver_paths = self._collect_silver_paths()
        return states

    def run(self, finalize_only: bool = False) -> dict[str, Any]:
        self.evidence_dir.mkdir(parents=True, exist_ok=True)
        self._load_sources()
        self.selected_sources = self._select_sources()
        self._ensure_source_hashes()
        self.source_signature = self._compute_source_signature()
        checkpoint = _read_json(self.checkpoint_path, {})
        if (
            not finalize_only
            and not self.force
            and checkpoint.get("finalize_complete")
            and checkpoint.get("source_signature") == self.source_signature
            and self._required_outputs_exist(checkpoint)
        ):
            self._restore_checkpoint_states(checkpoint)
            self._write_source_registry()
            self.silver_paths = self._collect_silver_paths()
            self.enriched_paths = sorted(self.enriched_dir.glob("*.parquet"), key=lambda path: path.name)
            self._update_runtime_manifests()
            replay = {
                "idempotent_replay": True,
                "source_signature": self.source_signature,
                "skipped_files": len(self.selected_sources),
                "skipped_records": sum(int(row.get("actual_records") or 0) for row in self.selected_sources),
                "elapsed_sec": round(time.perf_counter() - self.started, 3),
                "peak_memory_sampled_mb": round(self.peak_memory_mb, 2),
                "note": "Source stat signature, versions, checkpoint and required outputs unchanged; no raw reparse or duplicate append.",
                "checked_at": _utc_now(),
            }
            write_json_atomic(self.evidence_dir / "idempotent_replay.json", replay)
            self._progress("idempotent replay: all selected files skipped")
            return replay

        context = MappingContext(self.phase0_dir)
        checkpoint["run_id"] = "run_" + self.source_signature[:20]
        checkpoint["pipeline_version"] = self.pipeline_version
        checkpoint["mapping_version"] = self.mapping_version
        checkpoint["scope"] = "sample" if self.sample else "full"
        if finalize_only:
            states = self._finalize_only_ingest(checkpoint, context)
        else:
            states = self._ingest(checkpoint, context)
        for path in self.enriched_dir.glob("*.parquet"):
            resolved = path.resolve()
            if not resolved.is_relative_to(self.warehouse_dir.resolve()):
                raise ValueError(f"refusing to remove enriched outside warehouse: {resolved}")
            path.unlink()
        self.enriched_paths = []
        dedupe_summary, _ = self._finalize_dedupe()
        self._build_enriched()
        gold_summary = self._build_gold()
        release_summary = self._build_releases(dedupe_summary)
        manifest_summary = self._update_runtime_manifests()
        evidence = self._coverage_and_reconciliation(dedupe_summary)
        removed_temp_files = self._cleanup_temp_files()
        performance = self._performance(dedupe_summary, gold_summary, release_summary, removed_temp_files)
        checkpoint["files"] = states
        checkpoint["source_signature"] = self.source_signature
        checkpoint["finalize_complete"] = True
        checkpoint["updated_at"] = _utc_now()
        checkpoint["summary"] = {
            "observations": dedupe_summary.get("observations", 0),
            "identities": dedupe_summary.get("identities", 0),
            "current_records": dedupe_summary.get("current_records", 0),
            "reconciliation": evidence["reconciliation"],
            "performance": performance,
        }
        write_json_atomic(self.checkpoint_path, checkpoint)
        summary = {
            "run_id": checkpoint["run_id"],
            "scope": checkpoint["scope"],
            "mode": "finalize_only" if finalize_only else "full_ingest",
            "reader_semantics_version": self.reader_semantics_version,
            "link_semantics_version": self.link_semantics_version,
            "source_signature": self.source_signature,
            "source_files": len(self.selected_sources),
            "ingest_stats": checkpoint.get("ingest_stats", {}),
            "observations": dedupe_summary.get("observations", 0),
            "identities": dedupe_summary.get("identities", 0),
            "current_records": dedupe_summary.get("current_records", 0),
            "dedupe_reasons": dedupe_summary.get("dedupe_reasons", {}),
            "identity_key_types": dedupe_summary.get("identity_key_types", {}),
            "reconciliation": evidence["reconciliation"],
            "mapping_coverage": evidence["coverage"],
            "manifest_update": manifest_summary,
            "gold": gold_summary,
            "release": release_summary,
            "performance": performance,
            "completed_at": _utc_now(),
        }
        write_json_atomic(self.evidence_dir / "run_summary.json", summary)
        self._progress(f"DONE observations={summary['observations']} current={summary['current_records']} elapsed={performance['elapsed_sec']}s")
        return summary


def load_pipeline_config(path: Path) -> dict[str, Any]:
    return _read_json(path, {})
