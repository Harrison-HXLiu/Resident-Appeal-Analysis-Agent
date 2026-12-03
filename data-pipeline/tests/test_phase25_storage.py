from __future__ import annotations

import hashlib
import json
import sqlite3
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq

from national_agent.phase25 import storage_experiments as storage


def _sha(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def test_sample_selection_is_bounded_and_even(tmp_path: Path) -> None:
    for index in range(10):
        (tmp_path / f"part-{index:05d}.parquet").touch()
    selected = storage.select_sample_files(tmp_path, 3)
    assert [p.name for p in selected] == ["part-00000.parquet", "part-00004.parquet", "part-00009.parquet"]
    with __import__("pytest").raises(ValueError):
        storage.run(tmp_path, tmp_path / "out", sample_files=1000)


def test_sqlite_analysis_is_read_only_and_vacuum_uses_copy(tmp_path: Path) -> None:
    source = tmp_path / "source.sqlite"
    with sqlite3.connect(source) as conn:
        conn.execute("CREATE TABLE records (identity_key TEXT PRIMARY KEY, field_state_json TEXT, status TEXT)")
        conn.execute("CREATE INDEX idx_status ON records(status)")
        conn.executemany("INSERT INTO records VALUES (?, ?, ?)", [
            (f"k{i}", json.dumps({"title": "x", "content": "y"}), "ok") for i in range(100)
        ])
        conn.execute("DELETE FROM records WHERE identity_key='k99'")
        conn.commit()
    before = _sha(source)
    analysis = storage.analyze_sqlite(source)
    assert _sha(source) == before
    assert analysis["tables"][0]["row_count"] == 99
    shape = analysis["tables"][0]["bounded_json_field_analysis"]
    assert shape["field_occurrences"] == {"title": 99, "content": 99}
    assert shape["value_shape"] == {"sha256_hex_64": 0, "null": 0, "other": 198}
    assert shape["stores_full_text_in_json"] is False
    assert analysis["tables"][0]["indexes"][0]["name"] == "idx_status"
    assert analysis["query_plans"]["identity_key_lookup"][0]["detail"].startswith("SEARCH")
    copy = tmp_path / "copy.sqlite"
    result = storage.copy_and_vacuum(source, copy)
    assert result["copy_pragma_after"]["freelist_count"] == 0
    assert copy.stat().st_size <= source.stat().st_size
    assert _sha(source) == before
    with __import__("pytest").raises(ValueError):
        storage.copy_and_vacuum(source, source)


def test_bounded_parquet_merge_preserves_projected_rows_and_is_pruned(tmp_path: Path) -> None:
    dataset = tmp_path / "candidate" / "datasets" / "standard_observations"
    dataset.mkdir(parents=True)
    rows = [{"message_id": f"m{i}", "content_hash": f"h{i}", "city_code": f"c{i % 3}",
             "post_date": __import__("datetime").date(2024, i % 12 + 1, 1),
             "classification_status": "pending" if i % 2 else "done",
             # These columns must not be loaded by the memory-bounded sample path.
             "content": "large text" * 100, "embedding": [0.25] * 8} for i in range(100)]
    pq.write_table(pa.Table.from_pylist(rows), dataset / "part-00000.parquet", row_group_size=10)
    result = storage.benchmark_dataset(dataset, tmp_path / "out", sample_files=1, target_mib=32)
    assert result["sample_rows"] == 100
    assert result["projected_columns"] == ["message_id", "content_hash", "city_code", "post_date", "classification_status"]
    assert result["merged_file_count"] == 1
    assert result["write_amplification_bytes_ratio"] == 1.0
    assert {r["workload"] for r in result["read_costs"]} == {
        "full_scan_projected_payload", "single_city", "single_quarter", "classification_batch_read"}
    assert all(r["result_checksum"] >= 0 for r in result["read_costs"])
    detail = tmp_path / "out" / "merged_64mib" / "part-00000.parquet"
    assert "content" not in pq.ParquetFile(detail).schema_arrow.names
    assert result["limitations"] and "no national full scan" in result["limitations"][0]
    csv_path = tmp_path / "benchmark.csv"
    storage.write_benchmark_csv([result], csv_path)
    import csv
    with csv_path.open(encoding="utf-8", newline="") as handle:
        rows = list(csv.DictReader(handle))
    assert len(rows) == 8
    assert rows[0]["repeats"] == "3"
    assert rows[0]["layout"] == "source_sample"


def test_classification_query_projects_columns_and_streams_batches(tmp_path: Path, monkeypatch) -> None:
    import types
    import pyarrow.dataset as ds
    import pyarrow.parquet as pq

    dataset = tmp_path / "candidate" / "datasets" / "standard_observations"
    dataset.mkdir(parents=True)
    rows = [{"message_id": f"m{i}", "content_hash": f"h{i}", "city_code": "c0",
             "post_date": __import__("datetime").date(2024, 1, 1),
             "classification_status": "pending", "content": "x" * 4096} for i in range(2500)]
    pq.write_table(pa.Table.from_pylist(rows), dataset / "part-00000.parquet", row_group_size=100)
    scanner_calls = []
    real_dataset = ds.dataset

    class DatasetProxy:
        def __init__(self, inner):
            self.inner = inner

        def scanner(self, **kwargs):
            scanner_calls.append((kwargs.get("columns"), kwargs.get("filter")))
            return self.inner.scanner(**kwargs)

    proxy = types.SimpleNamespace(
        dataset=lambda *args, **kwargs: DatasetProxy(real_dataset(*args, **kwargs)), field=ds.field)
    monkeypatch.setattr(storage, "_time_query", lambda files, function, repeats=3: {
        "median_seconds": 0.0, "repeats": 1, "all_seconds": [0.0],
        "result_checksum": function(files, proxy, pq)})
    real_write = storage._write_shards
    observed_batch_sizes = []
    write_row_counts = []

    def checked_write(batches, directory, target_bytes):
        assert not isinstance(batches, (list, tuple))
        def tracking():
            for batch in batches:
                observed_batch_sizes.append(batch.num_rows)
                assert batch.num_rows <= 1000
                assert "content" not in batch.schema.names
                yield batch
        paths = real_write(tracking(), directory, target_bytes)
        write_row_counts.append(sum(observed_batch_sizes))
        observed_batch_sizes.clear()
        return paths

    monkeypatch.setattr(storage, "_write_shards", checked_write)
    result = storage.benchmark_dataset(dataset, tmp_path / "out", sample_files=1, target_mib=32)
    expected = ["message_id", "content_hash", "city_code", "post_date", "classification_status"]
    classification_scans = [cols for cols, query_filter in scanner_calls if cols == expected and query_filter is not None]
    assert len(classification_scans) == 2  # source and merged classification queries
    assert all("content" not in cols for cols, _ in scanner_calls)
    assert write_row_counts == [2500] * 4
    assert result["sample_rows"] == 2500


def test_storage_run_rejects_protected_warehouse_output(tmp_path: Path, monkeypatch) -> None:
    rejected = tmp_path / "warehouse" / "evidence"
    original = storage.ensure_safe_output_path
    # Exercise the same entry guard with an isolated protected-root fixture.
    monkeypatch.setattr(storage, "ensure_safe_output_path", lambda path: original(path, project_root=tmp_path))
    import national_agent.phase25.safety as safety
    monkeypatch.setattr(safety, "ensure_safe_output_path", lambda path, **kwargs: original(path, project_root=tmp_path))
    with __import__("pytest").raises(ValueError, match="protected path"):
        storage.run(tmp_path / "candidate", rejected, sample_files=1)
    assert not rejected.exists()


def test_storage_run_holds_output_lock_during_writers(tmp_path: Path, monkeypatch) -> None:
    output = tmp_path / "out"
    candidate = tmp_path / "candidate"
    candidate.mkdir()
    (candidate / "manifest.json").write_text('{"dataset": "synthetic"}', encoding="utf-8")
    observed = []
    running_generations = []

    def fake_benchmark(dataset_dir, output_dir, sample_files, target_mib):
        assert (output / ".phase25-output.lock").exists()
        running = json.loads((output / "RUN_STATUS.json").read_text(encoding="utf-8"))
        assert running["status"] == "RUNNING" and running["incomplete"] is True
        assert running["snapshot_id"] == "candidate"
        assert running["manifest_sha256"] == hashlib.sha256((candidate / "manifest.json").read_bytes()).hexdigest()
        assert running["generation"]
        running_generations.append(running["generation"])
        observed.append(output_dir)
        return {"dataset": dataset_dir.name, "read_costs": []}

    monkeypatch.setattr(storage, "benchmark_dataset", fake_benchmark)
    result = storage.run(candidate, output, sample_files=1)
    assert len(observed) == 2
    assert (output / ".phase25-output.lock").exists()
    assert (output / "parquet_layout_benchmark.csv").exists()
    assert (output / "sqlite_storage_analysis.json").exists()
    completed = json.loads((output / "RUN_STATUS.json").read_text(encoding="utf-8"))
    assert completed["status"] == "COMPLETED" and completed["incomplete"] is False
    assert running_generations == [completed["generation"], completed["generation"]]


def test_storage_run_marks_failed_generation_incomplete(tmp_path: Path, monkeypatch) -> None:
    output = tmp_path / "out"
    (output).mkdir()
    (output / "benchmark_details.json").write_text("stale", encoding="utf-8")

    def fail_benchmark(*args, **kwargs):
        raise RuntimeError("synthetic failure")

    monkeypatch.setattr(storage, "benchmark_dataset", fail_benchmark)
    with __import__("pytest").raises(RuntimeError, match="synthetic failure"):
        storage.run(tmp_path / "candidate", output, sample_files=1)
    failed = json.loads((output / "RUN_STATUS.json").read_text(encoding="utf-8"))
    assert failed["status"] == "FAILED" and failed["incomplete"] is True
    assert failed["error_type"] == "RuntimeError"
    assert failed["generation"]
    assert not (output / "benchmark_details.json").exists()


def test_storage_cli_maintenance_holds_same_output_lock(tmp_path: Path, monkeypatch, capsys) -> None:
    import sys
    output = tmp_path / "out"

    def fake_vacuum(source, destination):
        assert (output / ".phase25-output.lock").exists()
        return {"copy": str(destination)}

    monkeypatch.setattr(storage, "copy_and_vacuum", fake_vacuum)
    monkeypatch.setattr(sys, "argv", ["storage_experiments", "--candidate-root", str(tmp_path / "candidate"),
                                     "--output-dir", str(output), "--sqlite-source", str(tmp_path / "source.sqlite"),
                                     "--vacuum-copy", str(output / "copy.sqlite")])
    storage.main()
    assert "copy" in capsys.readouterr().out
    assert (output / ".phase25-output.lock").exists()
