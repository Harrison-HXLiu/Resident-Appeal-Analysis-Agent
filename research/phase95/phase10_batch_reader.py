"""Phase 10 offline batch & resume reader (pure pyarrow + stdlib; ZERO network, ZERO LLM API client code).

Reads only immutable snapshot batches and scans mutable runtime writeback/*.jsonl for completed idempotency keys.
Does NOT call DeepSeek or any external API; does NOT write any files.
"""
from __future__ import annotations

import json
from pathlib import Path
from typing import Iterator

import pyarrow.parquet as pq


def idempotency_key(record_id: str, input_content_hash: str, prompt_version: str, model_name: str) -> str:
    return f"{record_id}|{input_content_hash}|{prompt_version}|{model_name}"


def load_done_idempotency_keys(runtime_dir: Path, prompt_version: str, model_name: str) -> tuple[set[str], dict]:
    """Scan only completed atomic writeback files (wb_*.jsonl, never *.tmp) in runtime_dir/writeback."""
    wb_dir = Path(runtime_dir) / "writeback"
    done: set[str] = set()
    stats = {"writeback_files_scanned": 0, "records_indexed": 0, "malformed_lines_skipped": 0}
    if not wb_dir.is_dir():
        return done, stats
    for fp in sorted(wb_dir.glob("wb_*.jsonl")):
        if not fp.is_file() or fp.name.endswith(".tmp"):
            continue
        stats["writeback_files_scanned"] += 1
        try:
            lines = fp.read_text(encoding="utf-8").splitlines()
        except Exception:
            continue
        for ln in lines:
            if not ln.strip():
                continue
            try:
                obj = json.loads(ln)
                rid = obj["record_id"]
                ich = obj["input_content_hash"]
                pv = obj["prompt_version"]
                mn = obj["model_name"]
            except Exception:
                stats["malformed_lines_skipped"] += 1
                continue
            # Index keys matching requested prompt_version/model_name (others preserved separately not skipped)
            if pv == prompt_version and mn == model_name:
                done.add(idempotency_key(str(rid), str(ich), str(pv), str(mn)))
                stats["records_indexed"] += 1
    return done, stats


def iter_pending_batches(
    snapshot_root: Path,
    runtime_dir: Path,
    prompt_version: str,
    model_name: str,
    only_cohort: str | None = None,
) -> Iterator[tuple[dict, list[dict]]]:
    """Yield (batch_index_entry, remaining_rows) in deterministic batch_index order, skipping completed records.

    - batch_index_entry: one JSON object from phase10_input/batch_index.jsonl
    - remaining_rows: list of dicts with record_id, input_content_hash, title_masked, content_masked (+ local strat fields)
    - If all rows of a batch are already in done set, yields nothing for that batch (fully complete batch skipped).
    """
    snap_root = Path(snapshot_root)
    done_keys, _ = load_done_idempotency_keys(runtime_dir, prompt_version, model_name)
    bi_path = snap_root / "phase10_input" / "batch_index.jsonl"
    pf_cache: dict[str, pq.ParquetFile] = {}
    try:
        for line in bi_path.read_text(encoding="utf-8").splitlines():
            if not line.strip():
                continue
            entry = json.loads(line)
            rel_s = entry["shard_rel_path"]
            if rel_s not in pf_cache:
                pf_cache[rel_s] = pq.ParquetFile(str(snap_root / rel_s))
            tbl = pf_cache[rel_s].read_row_group(int(entry["row_group_index"]))
            rows = tbl.to_pylist()
            rem = []
            for r in rows:
                if only_cohort and r.get("phase10_cohort") != only_cohort:
                    continue
                k = idempotency_key(r["record_id"], r["input_content_hash"], prompt_version, model_name)
                if k in done_keys:
                    continue
                rem.append(r)
            if rem:
                yield entry, rem
    finally:
        pf_cache.clear()
