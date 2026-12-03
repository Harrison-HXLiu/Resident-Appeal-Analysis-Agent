#!/usr/bin/env python3
"""Finalize staged Phase 2 privacy columns without rescanning full text."""
from __future__ import annotations

import argparse
import json
import os
import sys
import time
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq

ROOT = Path(__file__).resolve().parents[2]
if str(ROOT / "national-agent" / "src") not in sys.path:
    sys.path.insert(0, str(ROOT / "national-agent" / "src"))

from national_agent.phase2.privacy import redact_text, rules_version  # noqa: E402
from national_agent.phase2.processing import CLASSIFICATION_FIELDS, INDEX_FIELDS, VERSION_FIELDS  # noqa: E402
from national_agent.phase2.runtime import read_json, write_json_atomic  # noqa: E402

PII_FLAGS = {
    "phone", "landline", "id_card", "email", "account", "name", "address", "url", "long_number",
    "pii_detected", "pii_phone", "pii_email", "pii_idcard", "pii_address", "pii_account", "pii_name",
    "pii_landline", "pii_url", "pii_long_number",
}


def _finalize_file(path: Path) -> dict[str, int]:
    temp = path.with_name(path.name + ".tmp")
    parquet = pq.ParquetFile(path)
    schema = parquet.schema_arrow
    pii_index = schema.get_field_index("pii_flags")
    dept_masked_index = schema.get_field_index("department_masked")
    quality_index = schema.get_field_index("quality_flags")
    dept_index = schema.get_field_index("dept")
    if min(pii_index, dept_masked_index, quality_index, dept_index) < 0:
        parquet.close()
        raise ValueError(f"required privacy columns missing in {path.name}")
    rows = pii_rows = department_rows = 0
    try:
        with pq.ParquetWriter(temp, schema, compression="zstd") as writer:
            for batch in parquet.iter_batches(batch_size=50_000):
                quality = batch.column(quality_index).to_pylist()
                departments = batch.column(dept_index).to_pylist()
                pii_flags = [sorted({flag for flag in values if flag in PII_FLAGS or str(flag).startswith("pii_")}) for values in quality]
                department_masked = [redact_text(value) if value not in (None, "") else None for value in departments]
                pii_rows += sum(bool(values) for values in pii_flags)
                department_rows += sum(value not in (None, "") for value in department_masked)
                batch = batch.set_column(pii_index, schema.field(pii_index), pa.array(pii_flags, type=schema.field(pii_index).type))
                batch = batch.set_column(dept_masked_index, schema.field(dept_masked_index), pa.array(department_masked, type=schema.field(dept_masked_index).type))
                writer.write_table(pa.Table.from_batches([batch]))
                rows += batch.num_rows
    finally:
        parquet.close()
    with temp.open("r+b") as handle:
        os.fsync(handle.fileno())
    os.replace(temp, path)
    return {"rows": rows, "pii_rows": pii_rows, "department_rows": department_rows}


def _project_dataset(path: Path, fields: list[str]) -> dict[str, int]:
    table = pq.read_table(path)
    if table.column_names == list(fields):
        return {"rows": table.num_rows, "files_changed": 0}
    missing = [field for field in fields if field not in table.column_names]
    if missing:
        raise ValueError(f"required pointer fields missing in {path.name}: {missing}")
    table = table.select(list(fields))
    temp = path.with_name(path.name + ".tmp")
    pq.write_table(table, temp, compression="zstd")
    with temp.open("r+b") as handle:
        os.fsync(handle.fileno())
    os.replace(temp, path)
    return {"rows": table.num_rows, "files_changed": 1}


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--staging-dir", type=Path, required=True)
    parser.add_argument("--workers", type=int, default=6)
    args = parser.parse_args()
    started = time.perf_counter()
    dataset = args.staging_dir / "standard_observations"
    paths = sorted(dataset.glob("part-*.parquet"))
    if not paths:
        raise FileNotFoundError(f"no standard observation parts in {dataset}")
    rows = 0
    pii_rows = 0
    department_rows = 0
    workers = max(1, min(int(args.workers), len(paths)))
    if workers == 1:
        results = map(_finalize_file, paths)
        for file_no, result in enumerate(results, 1):
            rows += result["rows"]
            pii_rows += result["pii_rows"]
            department_rows += result["department_rows"]
            if file_no % 100 == 0 or file_no == len(paths):
                print(json.dumps({"stage": "finalize_privacy_columns", "files": file_no, "total_files": len(paths), "rows": rows}, ensure_ascii=False), flush=True)
    else:
        from concurrent.futures import ProcessPoolExecutor, as_completed
        with ProcessPoolExecutor(max_workers=workers) as executor:
            futures = [executor.submit(_finalize_file, path) for path in paths]
            for file_no, future in enumerate(as_completed(futures), 1):
                result = future.result()
                rows += result["rows"]
                pii_rows += result["pii_rows"]
                department_rows += result["department_rows"]
                if file_no % 100 == 0 or file_no == len(paths):
                    print(json.dumps({"stage": "finalize_privacy_columns", "files": file_no, "total_files": len(paths), "rows": rows, "workers": workers}, ensure_ascii=False), flush=True)
    pointer_stats: dict[str, dict[str, int]] = {}
    for dataset_name, fields in (
        ("current_message_index", INDEX_FIELDS),
        ("classification_input", CLASSIFICATION_FIELDS),
        ("history_versions", VERSION_FIELDS),
    ):
        dataset_paths = sorted((args.staging_dir / dataset_name).glob("part-*.parquet"))
        dataset_rows = 0
        files_changed = 0
        if dataset_paths:
            if workers == 1:
                results = map(lambda path: _project_dataset(path, fields), dataset_paths)
                for result in results:
                    dataset_rows += result["rows"]
                    files_changed += result["files_changed"]
            else:
                from concurrent.futures import ProcessPoolExecutor
                with ProcessPoolExecutor(max_workers=workers) as executor:
                    futures = [executor.submit(_project_dataset, path, fields) for path in dataset_paths]
                    for future in futures:
                        result = future.result()
                        dataset_rows += result["rows"]
                        files_changed += result["files_changed"]
        pointer_stats[dataset_name] = {"rows": dataset_rows, "files_changed": files_changed}
    manifest_path = args.staging_dir / "batch_manifest.json"
    manifest = read_json(manifest_path, {})
    manifest["privacy_column_finalization"] = {
        "rules_version": rules_version(), "files": len(paths), "rows": rows,
        "rows_with_pii_flags": pii_rows, "rows_with_department_masked": department_rows,
        "pointer_dataset_projection": pointer_stats,
        "elapsed_sec": round(time.perf_counter() - started, 3),
        "note": "pii_flags reconstructed from deterministic quality flags; department_masked derived from cleaned department only",
    }
    write_json_atomic(manifest_path, manifest)
    print(json.dumps(manifest["privacy_column_finalization"], ensure_ascii=False, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
