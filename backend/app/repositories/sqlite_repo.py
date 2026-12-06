"""SQLite implementation of the task and release repositories (local/demo)."""
from __future__ import annotations

import sqlite3
from datetime import datetime, timezone
from pathlib import Path

from .base import ExportTask

SCHEMA = """
CREATE TABLE IF NOT EXISTS export_task (
  task_id TEXT PRIMARY KEY,
  release_id TEXT NOT NULL,
  report_id TEXT NOT NULL,
  city_id TEXT NOT NULL,
  quarter TEXT NOT NULL,
  format TEXT NOT NULL,
  status TEXT NOT NULL,
  created_at TEXT NOT NULL,
  updated_at TEXT NOT NULL,
  expires_at TEXT NOT NULL,
  owner_scope TEXT NOT NULL,
  artifact_key TEXT,
  artifact_bytes INTEGER,
  artifact_sha256 TEXT,
  error_code TEXT,
  idempotency_key TEXT UNIQUE
);
CREATE INDEX IF NOT EXISTS idx_task_owner ON export_task(owner_scope, created_at);
CREATE INDEX IF NOT EXISTS idx_task_city ON export_task(city_id, quarter);
CREATE INDEX IF NOT EXISTS idx_task_expiry ON export_task(expires_at);
CREATE TABLE IF NOT EXISTS release_registry (
  release_id TEXT PRIMARY KEY,
  statistics_version TEXT,
  taxonomy_version TEXT,
  template_version TEXT,
  manifest_sha256 TEXT,
  installed_at TEXT,
  status TEXT
);
"""

TASK_COLUMNS = (
    "task_id, release_id, report_id, city_id, quarter, format, status, created_at,"
    " updated_at, expires_at, owner_scope, artifact_key, artifact_bytes, artifact_sha256,"
    " error_code, idempotency_key"
)


def _iso(value: datetime) -> str:
    return value.astimezone(timezone.utc).isoformat()


def _parse(value: str) -> datetime:
    return datetime.fromisoformat(value)


class SQLiteTaskRepository:
    def __init__(self, db_path: Path) -> None:
        self.db_path = Path(db_path)
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        self._conn = sqlite3.connect(str(self.db_path), check_same_thread=False)
        self._conn.row_factory = sqlite3.Row

    def init_schema(self) -> None:
        self._conn.executescript(SCHEMA)
        self._conn.commit()

    def create(self, task: ExportTask) -> ExportTask:
        self._conn.execute(
            f"INSERT INTO export_task ({TASK_COLUMNS}) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
            (
                task.task_id,
                task.release_id,
                task.report_id,
                task.city_id,
                task.quarter,
                task.format,
                task.status,
                _iso(task.created_at),
                _iso(task.updated_at),
                _iso(task.expires_at),
                task.owner_scope,
                task.artifact_key,
                task.artifact_bytes,
                task.artifact_sha256,
                task.error_code,
                task.idempotency_key,
            ),
        )
        self._conn.commit()
        return task

    def get(self, task_id: str) -> ExportTask | None:
        row = self._conn.execute(
            f"SELECT {TASK_COLUMNS} FROM export_task WHERE task_id=?", (task_id,)
        ).fetchone()
        return self._row(row) if row else None

    def find_by_idempotency(self, key: str) -> ExportTask | None:
        row = self._conn.execute(
            f"SELECT {TASK_COLUMNS} FROM export_task WHERE idempotency_key=?", (key,)
        ).fetchone()
        return self._row(row) if row else None

    def update_status(
        self,
        task_id: str,
        status: str,
        *,
        artifact_key: str | None = None,
        artifact_bytes: int | None = None,
        artifact_sha256: str | None = None,
        error_code: str | None = None,
        report_id: str | None = None,
    ) -> None:
        self._conn.execute(
            "UPDATE export_task SET status=?, updated_at=?,"
            " artifact_key=COALESCE(?, artifact_key),"
            " artifact_bytes=COALESCE(?, artifact_bytes),"
            " artifact_sha256=COALESCE(?, artifact_sha256),"
            " error_code=COALESCE(?, error_code),"
            " report_id=COALESCE(?, report_id) WHERE task_id=?",
            (
                status,
                _iso(datetime.now(timezone.utc)),
                artifact_key,
                artifact_bytes,
                artifact_sha256,
                error_code,
                report_id,
                task_id,
            ),
        )
        self._conn.commit()

    def purge_expired(self, now: datetime) -> int:
        cur = self._conn.execute("DELETE FROM export_task WHERE expires_at < ?", (_iso(now),))
        self._conn.commit()
        return cur.rowcount

    @staticmethod
    def _row(row: sqlite3.Row) -> ExportTask:
        return ExportTask(
            task_id=row["task_id"],
            release_id=row["release_id"],
            report_id=row["report_id"],
            city_id=row["city_id"],
            quarter=row["quarter"],
            format=row["format"],
            status=row["status"],
            created_at=_parse(row["created_at"]),
            updated_at=_parse(row["updated_at"]),
            expires_at=_parse(row["expires_at"]),
            owner_scope=row["owner_scope"],
            artifact_key=row["artifact_key"],
            artifact_bytes=row["artifact_bytes"],
            artifact_sha256=row["artifact_sha256"],
            error_code=row["error_code"],
            idempotency_key=row["idempotency_key"],
        )


class SQLiteReleaseRepository:
    def __init__(self, db_path: Path) -> None:
        self._conn = sqlite3.connect(str(db_path), check_same_thread=False)

    def init_schema(self) -> None:
        self._conn.executescript(SCHEMA)
        self._conn.commit()

    def register(
        self,
        release_id: str,
        statistics_version: str,
        taxonomy_version: str,
        template_version: str,
        manifest_sha256: str,
        status: str,
    ) -> None:
        self._conn.execute(
            "INSERT OR REPLACE INTO release_registry VALUES (?,?,?,?,?,?,?)",
            (
                release_id,
                statistics_version,
                taxonomy_version,
                template_version,
                manifest_sha256,
                _iso(datetime.now(timezone.utc)),
                status,
            ),
        )
        self._conn.commit()

    def active(self) -> str | None:
        row = self._conn.execute(
            "SELECT release_id FROM release_registry WHERE status='ACTIVE'"
            " ORDER BY installed_at DESC LIMIT 1"
        ).fetchone()
        return row[0] if row else None
