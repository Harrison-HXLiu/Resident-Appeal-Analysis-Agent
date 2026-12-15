"""Isolated candidate warehouse: bronze, silver, index, releases, rollback.

The production fact table and CURRENT pointer are never touched. Every commit
is journaled and idempotent by batch_id (file SHA-256); a failed or interrupted
commit leaves the previous release intact.
"""
from __future__ import annotations

import hashlib
import json
import os
import shutil
import tempfile
import uuid
from datetime import datetime
from pathlib import Path
from typing import Any, Iterable, Mapping

import numpy as np
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

from .importers import file_sha256
from .models import JobStatus, UpdateStats

INDEX_COLUMNS = ("record_key", "external_id", "source_id", "identity_key", "content_hash", "body_hash", "content_date_hash", "reply_hash",
                 "version_no", "message_date", "reply_date", "city", "batch_id",
                 "first_seen", "last_seen", "version_ids")


def _now() -> str:
    return datetime.now().astimezone().isoformat()


def _atomic_json(path: Path, payload: Mapping[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    descriptor, temp_name = tempfile.mkstemp(prefix=f".{path.name}.", suffix=".tmp", dir=path.parent)
    with os.fdopen(descriptor, "w", encoding="utf-8", newline="\n") as handle:
        json.dump(payload, handle, ensure_ascii=False, indent=2, sort_keys=True)
        handle.flush()
        os.fsync(handle.fileno())
    os.replace(temp_name, path)


def _read_index(path: Path) -> dict[str, dict[str, Any]]:
    if not path.exists():
        return {}
    table = pq.read_table(path, columns=list(INDEX_COLUMNS))
    return {row["record_key"]: row for row in table.to_pylist()}


def _write_index(path: Path, rows: Iterable[Mapping[str, Any]]) -> None:
    rows = list(rows)
    path.parent.mkdir(parents=True, exist_ok=True)
    if not rows:
        schema = pa.schema([(name, pa.string()) for name in INDEX_COLUMNS])
        table = pa.Table.from_pylist([], schema=schema)
    else:
        table = pa.Table.from_pylist([dict(row) for row in rows])
    descriptor, temp_name = tempfile.mkstemp(prefix=f".{path.name}.", suffix=".parquet", dir=path.parent)
    os.close(descriptor)
    pq.write_table(table, temp_name, compression="zstd")
    os.replace(temp_name, path)


def _reply_hash(record: Mapping[str, Any]) -> str:
    payload = json.dumps([record.get("reply"), record.get("reply_date")], ensure_ascii=False, sort_keys=True)
    return hashlib.sha256(payload.encode("utf-8")).hexdigest()


class HistoricalIndex:
    """Compact read-only index over the existing 4.58M-row silver fact table.

    identity/content hashes are stored as sorted 16-byte arrays; membership is a
    vectorized binary search, so no 4.58M-key Python dict is loaded.
    """
    def __init__(self, root: Path):
        self.root = Path(root)
        self.identity = np.load(self.root / "identity_hashes.npy", mmap_mode="r") \
            if (self.root / "identity_hashes.npy").exists() else None
        self.content = np.load(self.root / "content_hashes.npy", mmap_mode="r") \
            if (self.root / "content_hashes.npy").exists() else None
        self.content_date = np.load(self.root / "content_date_hashes.npy", mmap_mode="r") \
            if (self.root / "content_date_hashes.npy").exists() else None

    @classmethod
    def build(cls, silver_glob: str, out_dir: Path, chunk_rows: int = 200_000) -> dict[str, Any]:
        """Stream identity/content hashes from read-only silver parquet."""
        import glob
        out_dir = Path(out_dir)
        out_dir.mkdir(parents=True, exist_ok=True)
        identity: list[np.ndarray] = []
        content: list[np.ndarray] = []
        content_date: list[np.ndarray] = []
        rows = 0
        files = sorted(glob.glob(silver_glob, recursive=True))
        for path in files:
            parquet = pq.ParquetFile(path)
            columns = [name for name in ("identity_key", "content_hash", "title", "body",
                                         "message_date", "is_current")
                       if name in parquet.schema_arrow.names]
            for batch in parquet.iter_batches(batch_size=chunk_rows, columns=columns):
                table = pa.Table.from_batches([batch])
                if "is_current" in table.column_names:
                    mask = pc.equal(table["is_current"], True)
                    table = table.filter(mask)
                if table.num_rows == 0:
                    continue
                keys = table["identity_key"].to_pylist()
                chash = table["content_hash"].to_pylist()
                titles = table["title"].to_pylist() if "title" in table.column_names else [None] * table.num_rows
                bodies = table["body"].to_pylist() if "body" in table.column_names else [None] * table.num_rows
                dates = table["message_date"].to_pylist() if "message_date" in table.column_names else [None] * table.num_rows
                identity.append(np.array([bytes.fromhex(value) for value in keys if value], dtype="S16"))
                content.append(np.array([bytes.fromhex(value) for value in chash if value], dtype="S16"))
                date_keys = []
                for title, body, date in zip(titles, bodies, dates):
                    payload = json.dumps([title, body, str(date)[:10]], ensure_ascii=False,
                                         sort_keys=True, default=str, separators=(",", ":"))
                    date_keys.append(hashlib.sha256(payload.encode("utf-8")).hexdigest())
                content_date.append(np.array([bytes.fromhex(value) for value in date_keys], dtype="S16"))
                rows += table.num_rows
        identity_array = np.sort(np.concatenate(identity)) if identity else np.array([], dtype="S16")
        content_array = np.sort(np.concatenate(content)) if content else np.array([], dtype="S16")
        content_date_array = np.sort(np.concatenate(content_date)) if content_date else np.array([], dtype="S16")
        np.save(out_dir / "identity_hashes.npy", identity_array)
        np.save(out_dir / "content_hashes.npy", content_array)
        np.save(out_dir / "content_date_hashes.npy", content_date_array)
        manifest = {"silver_files": len(files), "rows_scanned": rows,
                    "identity_hashes": int(identity_array.size),
                    "content_hashes": int(content_array.size),
                    "content_date_hashes": int(content_date_array.size),
                    "content_date_rule": "sha256([title, body, message_date]) for cross-system duplicate detection",
                    "built_at": _now(), "purpose": "dedupe only; no text copied"}
        _atomic_json(out_dir / "manifest.json", manifest)
        return manifest

    def contains_identity(self, values: list[str]) -> np.ndarray:
        return self._contains(self.identity, values)

    def contains_content(self, values: list[str]) -> np.ndarray:
        return self._contains(self.content, values)

    def contains_content_date(self, values: list[str]) -> np.ndarray:
        return self._contains(self.content_date, values)

    @staticmethod
    def _contains(array: np.ndarray | None, values: list[str]) -> np.ndarray:
        if array is None or not values:
            return np.zeros(len(values), dtype=bool)
        probe = np.array([bytes.fromhex(value) for value in values], dtype="S16")
        pos = np.searchsorted(array, probe)
        return (pos < array.size) & (array[np.minimum(pos, array.size - 1)] == probe)


class CandidateWarehouse:
    def __init__(self, root: Path, historical: HistoricalIndex | None = None):
        self.root = Path(root)
        self.historical = historical
        self.dirs = {name: self.root / name for name in
                     ("bronze", "silver", "index", "releases", "journal", "staging", "history", "quarantine")}
        for path in self.dirs.values():
            path.mkdir(parents=True, exist_ok=True)
        self.index_path = self.dirs["index"] / "messages.parquet"
        self.previous_index_path = self.dirs["index"] / "messages.previous.parquet"
        self.state_path = self.root / "state.json"

    # ------------------------------------------------------------------ state
    def state(self) -> dict[str, Any]:
        if not self.state_path.exists():
            return {"schema_version": 1, "current_release": None, "last_good_release": None,
                    "commits": 0, "messages_indexed": 0, "updated_at": None}
        return json.loads(self.state_path.read_text(encoding="utf-8"))

    def _save_state(self, **updates: Any) -> dict[str, Any]:
        state = self.state()
        state.update(updates)
        state["updated_at"] = _now()
        _atomic_json(self.state_path, state)
        return state

    # ------------------------------------------------------------------ commit
    def commit_batch(self, *, batch_id: str, source_id: str, records: list[dict[str, Any]],
                     raw_path: Path | None, raw_sha: str | None, run_id: str,
                     release_note: str = "") -> dict[str, Any]:
        bronze_dir = self.dirs["bronze"] / source_id.replace(":", "__") / batch_id
        manifest_path = bronze_dir / "manifest.json"
        if manifest_path.exists():
            existing = json.loads(manifest_path.read_text(encoding="utf-8"))
            if raw_sha and existing.get("raw_sha256") not in (None, raw_sha):
                raise ValueError(f"batch {batch_id} exists with a different file hash")
            return {"status": JobStatus.NOOP.value, "batch_id": batch_id,
                    "stats": existing.get("stats", {}), "idempotent": True}

        txn_id = f"{batch_id}-{datetime.now().strftime('%Y%m%dT%H%M%S')}-{uuid.uuid4().hex[:6]}"
        journal_path = self.dirs["journal"] / f"{txn_id}.json"
        journal = {"txn_id": txn_id, "batch_id": batch_id, "source_id": source_id,
                   "run_id": run_id, "status": "staged", "started_at": _now(),
                   "index_path": str(self.index_path), "previous_index": str(self.previous_index_path),
                   "final_shard": None, "stats": {}}
        _atomic_json(journal_path, journal)

        staging = self.dirs["staging"] / txn_id
        staging.mkdir(parents=True, exist_ok=True)
        stats = UpdateStats()
        try:
            index = _read_index(self.index_path)
            stats.raw_records = len(records)
            identity_values = [record["identity_key"] for record in records if record.get("identity_key")]
            content_values = [record["content_hash"] for record in records if record.get("content_hash")]
            in_history_identity = self.historical.contains_identity(identity_values) if self.historical else np.zeros(len(identity_values), dtype=bool)
            in_history_content = self.historical.contains_content(content_values) if self.historical else np.zeros(len(content_values), dtype=bool)
            content_date_values = [record["content_date_hash"] for record in records]
            in_history_content_date = self.historical.contains_content_date(content_date_values) if self.historical else np.zeros(len(content_date_values), dtype=bool)
            history_identity = dict(zip(identity_values, in_history_identity.tolist()))
            history_content = dict(zip(content_values, in_history_content.tolist()))
            history_content_date = dict(zip(content_date_values, in_history_content_date.tolist()))

            rows: list[dict[str, Any]] = []
            versions: list[dict[str, Any]] = []
            content_seen: set[str] = {row.get("body_hash") for row in index.values() if row.get("body_hash")}
            for record in records:
                record = dict(record)
                key = record["record_key"]
                reply_hash = _reply_hash(record)
                record["reply_hash"] = reply_hash
                prior = index.get(key)
                is_new = prior is None
                if prior is not None:
                    if prior.get("content_hash") == record["content_hash"] and prior.get("reply_hash") == reply_hash:
                        stats.duplicate_records += 1
                        continue
                    record["version_no"] = int(prior.get("version_no") or 1) + 1
                    record["dedupe_reason"] = ("reply_refreshed"
                                               if prior.get("reply_hash") != reply_hash
                                               else "content_updated")
                    if record["dedupe_reason"] == "reply_refreshed":
                        stats.reply_updates += 1
                    stats.updated_existing += 1
                    versions.append({"record_key": key, "version_no": prior.get("version_no"),
                                     "content_hash": prior.get("content_hash"),
                                     "reply_hash": prior.get("reply_hash"),
                                     "superseded_at": _now(), "superseded_by": record["version_no"]})
                    record["version_ids"] = f"{prior.get('version_ids') or 1},{record['version_no']}"
                else:
                    record["version_no"] = 1
                    record["version_ids"] = "1"
                    record["dedupe_reason"] = "first_observation"
                    identity_in_history = history_identity.get(record["identity_key"])
                    content_in_history = history_content.get(record["content_hash"])
                    content_date_in_history = history_content_date.get(record["content_date_hash"])
                    if identity_in_history and (content_in_history or content_date_in_history):
                        stats.duplicate_records += 1
                        continue
                    if identity_in_history:
                        record["version_no"] = 2
                        record["dedupe_reason"] = "historical_content_updated"
                        stats.updated_existing += 1
                        record["version_ids"] = "1,2"
                    elif content_in_history or content_date_in_history:
                        record["historical_content_duplicate"] = True
                        record["dedupe_reason"] = "historical_content_duplicate"
                        stats.duplicate_content += 1
                    else:
                        stats.new_unique += 1
                    if record.get("body_hash") in content_seen:
                        record["duplicate_content"] = True
                        stats.duplicate_content += 1
                    else:
                        record["duplicate_content"] = False
                record["is_current"] = True
                record["first_seen"] = prior.get("first_seen") if prior else _now()
                record["last_seen"] = _now()
                record["batch_id"] = batch_id
                record["pipeline_version"] = "phase8-collection-v1"
                rows.append(record)
                index[key] = {
                    "record_key": key, "external_id": record.get("external_id", ""),
                    "source_id": record["source_id"],
                    "identity_key": record["identity_key"], "content_hash": record["content_hash"],
                    "body_hash": record.get("body_hash"), "content_date_hash": record.get("content_date_hash"),
                    "reply_hash": reply_hash, "version_no": record["version_no"],
                    "message_date": record["post_date"], "reply_date": record.get("reply_date"),
                    "city": record.get("city") or "unknown", "batch_id": batch_id,
                    "first_seen": record["first_seen"], "last_seen": record["last_seen"],
                    "version_ids": record["version_ids"],
                }
                content_seen.add(record.get("body_hash"))
            stats.valid_records = len(rows)

            source_dir = source_id.replace(":", "__")
            silver_dir = self.dirs["silver"] / "messages" / source_dir
            silver_dir.mkdir(parents=True, exist_ok=True)
            final_shard = silver_dir / f"{batch_id}.parquet"
            staged_shard = staging / f"{batch_id}.parquet"
            if rows:
                # empty dict values (e.g. privacy_hits={}) infer Arrow struct<> which Parquet cannot write
                clean_rows = [{k: (None if isinstance(v, dict) and not v else v) for k, v in row.items()} for row in rows]
                table = pa.Table.from_pylist(clean_rows)
                pq.write_table(table, staged_shard, compression="zstd")
            # bronze manifest first (staged), final paths recorded in journal
            bronze_manifest = {
                "batch_id": batch_id, "source_id": source_id, "run_id": run_id,
                "raw_path": str(raw_path) if raw_path else None, "raw_sha256": raw_sha,
                "record_count": len(records), "committed_rows": len(rows),
                "stats": stats.as_dict(), "created_at": _now(), "note": release_note,
                "shard": str(final_shard.relative_to(self.root)),
            }
            staged_manifest = staging / "manifest.json"
            _atomic_json(staged_manifest, bronze_manifest)

            # Atomically move data files into place; index is replaced last.
            if rows:
                os.replace(staged_shard, final_shard)
            bronze_dir.mkdir(parents=True, exist_ok=True)
            os.replace(staged_manifest, manifest_path)
            if versions:
                with (self.dirs["history"] / "versions.jsonl").open("a", encoding="utf-8") as handle:
                    for entry in versions:
                        entry.update({"batch_id": batch_id, "source_id": source_id})
                        handle.write(json.dumps(entry, ensure_ascii=False, sort_keys=True) + "\n")

            if self.index_path.exists():
                shutil.copy2(self.index_path, self.previous_index_path)
            staged_index = staging / "messages.parquet"
            _write_index(staged_index, index.values())
            os.replace(staged_index, self.index_path)

            release_id = f"release-{datetime.now().strftime('%Y%m%dT%H%M%S')}-{uuid.uuid4().hex[:6]}"
            release_dir = self.dirs["releases"] / release_id
            release_dir.mkdir(parents=True, exist_ok=True)
            release_manifest = {
                "release_id": release_id, "batch_id": batch_id, "source_id": source_id,
                "run_id": run_id, "created_at": _now(), "stats": stats.as_dict(),
                "shard_sha256": file_sha256(final_shard) if rows else None,
                "raw_sha256": raw_sha, "note": release_note,
            }
            _atomic_json(release_dir / "manifest.json", release_manifest)
            journal.update({"status": "committed", "committed_at": _now(),
                            "final_shard": str(final_shard) if rows else None,
                            "release_id": release_id, "stats": stats.as_dict()})
            _atomic_json(journal_path, journal)
            state = self.state()
            self._save_state(current_release=release_id, last_good_release=release_id,
                             commits=int(state.get("commits", 0)) + 1,
                             messages_indexed=len(index))
            shutil.rmtree(staging, ignore_errors=True)
            return {"status": JobStatus.SUCCEEDED.value, "batch_id": batch_id, "txn_id": txn_id,
                    "release_id": release_id, "stats": stats.as_dict()}
        except BaseException:
            shutil.rmtree(staging, ignore_errors=True)
            journal.update({"status": "failed", "failed_at": _now()})
            _atomic_json(journal_path, journal)
            raise

    # ------------------------------------------------------------------ rollback
    def rollback(self, txn_id: str) -> dict[str, Any]:
        journal_path = self.dirs["journal"] / f"{txn_id}.json"
        if not journal_path.exists():
            return {"status": "UNKNOWN_TXN", "txn_id": txn_id}
        journal = json.loads(journal_path.read_text(encoding="utf-8"))
        if journal.get("status") != "committed":
            return {"status": "NOT_COMMITTED", "txn_id": txn_id, "journal_status": journal.get("status")}
        final_shard = journal.get("final_shard")
        if final_shard and Path(final_shard).exists():
            Path(final_shard).unlink()
        if self.previous_index_path.exists():
            os.replace(self.previous_index_path, self.index_path)
        journal.update({"status": "rolled_back", "rolled_back_at": _now()})
        _atomic_json(journal_path, journal)
        state = self.state()
        self._save_state(current_release=None, last_good_release=None,
                         commits=max(0, int(state.get("commits", 1)) - 1))
        return {"status": "ROLLED_BACK", "txn_id": txn_id, "restored_index": str(self.index_path)}

    def recover(self) -> dict[str, Any]:
        """Clear staged artifacts from an interrupted commit; keep committed releases."""
        recovered, kept = [], []
        for journal_path in sorted(self.dirs["journal"].glob("*.json")):
            journal = json.loads(journal_path.read_text(encoding="utf-8"))
            if journal.get("status") == "staged":
                staging = self.dirs["staging"] / journal["txn_id"]
                shutil.rmtree(staging, ignore_errors=True)
                journal.update({"status": "aborted_on_recovery", "recovered_at": _now()})
                _atomic_json(journal_path, journal)
                recovered.append(journal["txn_id"])
            else:
                kept.append(journal["txn_id"])
        return {"aborted_staged": recovered, "kept": len(kept), "checked_at": _now()}

    # ------------------------------------------------------------------ queries
    def index_stats(self) -> dict[str, Any]:
        if not self.index_path.exists():
            return {"indexed": 0}
        table = pq.read_table(self.index_path, columns=["record_key", "source_id", "city", "message_date"])
        dates = [value for value in table["message_date"].to_pylist() if value]
        return {
            "indexed": table.num_rows,
            "sources": sorted(set(table["source_id"].to_pylist())),
            "cities": len(set(table["city"].to_pylist())),
            "min_message_date": min(dates) if dates else None,
            "max_message_date": max(dates) if dates else None,
        }

    def coverage_by_city(self) -> list[dict[str, Any]]:
        if not self.index_path.exists():
            return []
        table = pq.read_table(self.index_path, columns=["city", "source_id", "message_date"])
        groups: dict[tuple[str, str], list[str]] = {}
        for city, source, date in zip(table["city"].to_pylist(), table["source_id"].to_pylist(),
                                      table["message_date"].to_pylist()):
            groups.setdefault((city, source), []).append(date)
        return [{"city": city, "source_id": source, "records": len(values),
                 "min_date": min(values), "max_date": max(values)}
                for (city, source), values in sorted(groups.items())]

    def quarantine(self, run_id: str, entries: list[dict[str, Any]]) -> None:
        if not entries:
            return
        path = self.dirs["quarantine"] / f"{run_id}.jsonl"
        with path.open("a", encoding="utf-8") as handle:
            for entry in entries:
                handle.write(json.dumps(entry, ensure_ascii=False, sort_keys=True) + "\n")
