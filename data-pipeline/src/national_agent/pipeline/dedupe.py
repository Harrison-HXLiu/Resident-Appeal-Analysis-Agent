from __future__ import annotations

import sqlite3
import time
from pathlib import Path
from typing import Any, Iterable


class DedupeFinalizer:
    """Disk-backed deterministic versioning over all silver observations."""

    def __init__(self, db_path: Path, batch_size: int = 50000, cache_mb: int = 256) -> None:
        db_path.parent.mkdir(parents=True, exist_ok=True)
        self.db_path = db_path
        self.batch_size = batch_size
        self.connection = sqlite3.connect(str(db_path))
        self.connection.execute("PRAGMA journal_mode=OFF")
        self.connection.execute("PRAGMA synchronous=OFF")
        self.connection.execute("PRAGMA temp_store=FILE")
        self.connection.execute(f"PRAGMA cache_size=-{int(cache_mb) * 1024}")
        self.connection.execute(
            """
            CREATE TABLE observations (
                source_observation_id TEXT PRIMARY KEY,
                source_file_id TEXT NOT NULL,
                source_rank INTEGER NOT NULL,
                source_order INTEGER NOT NULL,
                identity_key TEXT NOT NULL,
                identity_key_type TEXT NOT NULL,
                content_hash TEXT NOT NULL
            )
            """
        )
        self._buffer: list[tuple[Any, ...]] = []
        self.observations = 0

    def add_observations(self, rows: Iterable[dict[str, Any]]) -> None:
        for row in rows:
            self._buffer.append(
                (
                    row["source_observation_id"],
                    row["source_file_id"],
                    int(row["source_rank"]),
                    int(row["source_order"]),
                    row["identity_key"],
                    row["identity_key_type"],
                    row["content_hash"],
                )
            )
            self.observations += 1
            if len(self._buffer) >= self.batch_size:
                self._flush()

    def _flush(self) -> None:
        if not self._buffer:
            return
        self.connection.executemany(
            "INSERT INTO observations VALUES (?, ?, ?, ?, ?, ?, ?)",
            self._buffer,
        )
        self.connection.commit()
        self._buffer.clear()

    def finalize(self) -> dict[str, Any]:
        self._flush()
        started = time.perf_counter()
        self.connection.execute(
            "CREATE INDEX idx_observations_identity_order ON observations(identity_key, source_rank DESC, source_file_id ASC, source_order ASC)"
        )
        self.connection.execute(
            "CREATE INDEX idx_observations_file_order ON observations(source_file_id, source_order)"
        )
        self.connection.commit()
        self.connection.execute("DROP TABLE IF EXISTS versions")
        self.connection.execute(
            """
            CREATE TABLE versions AS
            WITH previous AS (
                SELECT o.*,
                       LAG(content_hash) OVER (
                           PARTITION BY identity_key ORDER BY source_rank DESC, source_file_id ASC, source_order ASC
                       ) AS previous_content_hash
                FROM observations o
            ), versioned AS (
                SELECT p.*,
                       SUM(CASE WHEN previous_content_hash IS NULL OR content_hash <> previous_content_hash
                                THEN 1 ELSE 0 END) OVER (
                           PARTITION BY identity_key ORDER BY source_rank DESC, source_file_id ASC, source_order ASC
                           ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
                       ) AS version_no
                FROM previous p
            ), canonical AS (
                SELECT v.*,
                       FIRST_VALUE(source_observation_id) OVER (
                           PARTITION BY identity_key, version_no ORDER BY source_rank DESC, source_file_id ASC, source_order ASC
                       ) AS canonical_observation_id,
                       MAX(version_no) OVER (PARTITION BY identity_key) AS max_version_no
                FROM versioned v
            )
            SELECT source_observation_id,
                   source_file_id,
                   source_order,
                   identity_key,
                   version_no,
                   CASE
                       WHEN version_no < max_version_no AND source_observation_id = canonical_observation_id
                           THEN 'superseded_content'
                       WHEN version_no < max_version_no
                           THEN 'superseded_exact_duplicate'
                       WHEN source_observation_id = canonical_observation_id AND version_no = 1
                           THEN 'primary_current'
                       WHEN source_observation_id = canonical_observation_id
                           THEN 'updated_current'
                       ELSE 'exact_duplicate_current'
                   END AS dedupe_reason,
                   CASE WHEN source_observation_id = canonical_observation_id THEN NULL
                        ELSE canonical_observation_id END AS duplicate_of_observation_id,
                   CASE WHEN version_no = max_version_no AND source_observation_id = canonical_observation_id
                        THEN 1 ELSE 0 END AS is_current
            FROM canonical
            """
        )
        self.connection.execute(
            "CREATE UNIQUE INDEX idx_versions_observation ON versions(source_observation_id)"
        )
        self.connection.execute(
            "CREATE INDEX idx_versions_file_order ON versions(source_file_id, source_order)"
        )
        self.connection.commit()
        reason_rows = self.connection.execute(
            "SELECT dedupe_reason, COUNT(*) FROM versions GROUP BY dedupe_reason ORDER BY dedupe_reason"
        ).fetchall()
        identity_rows = self.connection.execute(
            """
            SELECT identity_key_type, COUNT(*) AS observations, COUNT(DISTINCT identity_key) AS identities
            FROM observations GROUP BY identity_key_type ORDER BY identity_key_type
            """
        ).fetchall()
        version_rows = self.connection.execute(
            """
            SELECT COUNT(*) AS observations,
                   COUNT(DISTINCT identity_key) AS identities,
                   MAX(version_no) AS max_version_no,
                   SUM(CASE WHEN version_no > 1 THEN 1 ELSE 0 END) AS versioned_observations
            FROM versions
            """
        ).fetchone()
        return {
            "observations": self.observations,
            "identities": int(version_rows[1] or 0),
            "current_records": int(sum(count for reason, count in reason_rows if reason in {"primary_current", "updated_current"})),
            "max_version_no": int(version_rows[2] or 1),
            "versioned_observations": int(version_rows[3] or 0),
            "dedupe_reasons": {reason: int(count) for reason, count in reason_rows},
            "identity_key_types": {
                key_type: {"observations": int(count), "identities": int(identities)}
                for key_type, count, identities in identity_rows
            },
            "finalize_elapsed_sec": round(time.perf_counter() - started, 3),
            "database_path": str(self.db_path),
            "database_bytes": self.db_path.stat().st_size if self.db_path.exists() else 0,
            "ordering": "source_rank DESC, source_file_id ASC, source_order ASC; lower registry rank is higher source priority and therefore becomes the later/current version. This is deterministic source-priority plus stable-file-ID precedence, not temporal latest.",
        }

    def updates_for_file(self, source_file_id: str) -> list[tuple[Any, ...]]:
        return self.connection.execute(
            """
            SELECT source_order, version_no, dedupe_reason, duplicate_of_observation_id, is_current
            FROM versions WHERE source_file_id = ? ORDER BY source_order
            """,
            (source_file_id,),
        ).fetchall()

    def close(self) -> None:
        self.connection.close()
