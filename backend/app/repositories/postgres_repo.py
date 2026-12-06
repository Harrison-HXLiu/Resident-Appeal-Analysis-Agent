"""PostgreSQL repository with a real connection pool.

D0.2 fix: the previous version declared ``pool_min``/``pool_max`` but used a
single shared psycopg connection. This implements an actual bounded pool:
``min_size`` connections are opened at startup, checkouts are serialized through
a lock, the pool grows up to ``max_size`` under load, broken connections are
discarded and re-created, and all connections are closed on exit.
"""
from __future__ import annotations

import threading
from contextlib import contextmanager
from datetime import datetime, timezone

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
  artifact_bytes BIGINT,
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

SELECT_COLUMNS = (
    "task_id, release_id, report_id, city_id, quarter, format, status, created_at,"
    " updated_at, expires_at, owner_scope, artifact_key, artifact_bytes, artifact_sha256,"
    " error_code, idempotency_key"
)


def _iso(value: datetime) -> str:
    return value.astimezone(timezone.utc).isoformat()


def _parse(value: str) -> datetime:
    return datetime.fromisoformat(value)


def _require_psycopg():
    try:
        import psycopg  # type: ignore

        return psycopg
    except Exception as exc:  # noqa: BLE001
        raise SystemExit(
            "psycopg is required for STATE_DB_DRIVER=postgresql; install psycopg[binary]>=3.1"
        ) from exc


class ConnectionPool:
    """Bounded, thread-safe psycopg connection pool."""

    def __init__(self, database_url: str, min_size: int = 2, max_size: int = 10) -> None:
        self._psycopg = _require_psycopg()
        self._url = database_url
        self._min = max(1, int(min_size))
        self._max = max(self._min, int(max_size))
        self._lock = threading.Lock()
        self._available = threading.Semaphore(self._max)
        self._idle: list = []
        self._created = 0
        self._closed = False
        for _ in range(self._min):
            self._idle.append(self._connect())
            self._created += 1

    def _connect(self):
        try:
            conn = self._psycopg.connect(self._url)
            conn.autocommit = True
            # Business tables live in the dedicated schema, not in public.
            with conn.cursor() as cur:
                cur.execute("SELECT set_config('search_path', 'rads_business, public', false)")
            return conn
        except Exception as exc:  # noqa: BLE001
            # Never silently fall back to SQLite.
            raise SystemExit(f"PostgreSQL connection failed: {exc}") from exc

    @contextmanager
    def connection(self):
        """Check out one connection for the duration of the block."""
        self._available.acquire()
        conn = None
        try:
            with self._lock:
                if self._closed:
                    raise RuntimeError("pool is closed")
                if self._idle:
                    conn = self._idle.pop()
                elif self._created < self._max:
                    conn = self._connect()
                    self._created += 1
            if conn is None:
                raise RuntimeError("pool exhausted")
            healthy = True
            try:
                yield conn
            except Exception:
                healthy = False
                raise
            finally:
                with self._lock:
                    if healthy and not self._closed and not conn.closed:
                        self._idle.append(conn)
                    else:
                        self._created -= 1
                        try:
                            conn.close()
                        except Exception:  # noqa: BLE001
                            pass
        finally:
            self._available.release()

    def close(self) -> None:
        with self._lock:
            self._closed = True
            for conn in self._idle:
                try:
                    conn.close()
                except Exception:  # noqa: BLE001
                    pass
            self._idle.clear()
            self._created = 0

    @property
    def stats(self) -> dict:
        return {"created": self._created, "idle": len(self._idle), "max": self._max}


class PostgresTaskRepository:
    def __init__(self, database_url: str, pool_min: int = 2, pool_max: int = 10) -> None:
        self.pool = ConnectionPool(database_url, pool_min, pool_max)

    def init_schema(self) -> None:
        with self.pool.connection() as conn, conn.cursor() as cur:
            cur.execute(SCHEMA)

    def create(self, task: ExportTask) -> ExportTask:
        with self.pool.connection() as conn, conn.cursor() as cur:
            cur.execute(
                f"INSERT INTO export_task ({SELECT_COLUMNS})"
                " VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)",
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
        return task

    def get(self, task_id: str) -> ExportTask | None:
        with self.pool.connection() as conn, conn.cursor() as cur:
            cur.execute(f"SELECT {SELECT_COLUMNS} FROM export_task WHERE task_id=%s", (task_id,))
            row = cur.fetchone()
        return self._row(row) if row else None

    def find_by_idempotency(self, key: str) -> ExportTask | None:
        with self.pool.connection() as conn, conn.cursor() as cur:
            cur.execute(
                f"SELECT {SELECT_COLUMNS} FROM export_task WHERE idempotency_key=%s", (key,)
            )
            row = cur.fetchone()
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
        with self.pool.connection() as conn, conn.cursor() as cur:
            cur.execute(
                "UPDATE export_task SET status=%s, updated_at=%s,"
                " artifact_key=COALESCE(%s, artifact_key),"
                " artifact_bytes=COALESCE(%s, artifact_bytes),"
                " artifact_sha256=COALESCE(%s, artifact_sha256),"
                " error_code=COALESCE(%s, error_code),"
                " report_id=COALESCE(%s, report_id) WHERE task_id=%s",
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

    def purge_expired(self, now: datetime) -> int:
        with self.pool.connection() as conn, conn.cursor() as cur:
            cur.execute("DELETE FROM export_task WHERE expires_at < %s", (_iso(now),))
            return cur.rowcount

    @staticmethod
    def _row(row) -> ExportTask:
        return ExportTask(
            task_id=row[0],
            release_id=row[1],
            report_id=row[2],
            city_id=row[3],
            quarter=row[4],
            format=row[5],
            status=row[6],
            created_at=_parse(row[7]),
            updated_at=_parse(row[8]),
            expires_at=_parse(row[9]),
            owner_scope=row[10],
            artifact_key=row[11],
            artifact_bytes=row[12],
            artifact_sha256=row[13],
            error_code=row[14],
            idempotency_key=row[15],
        )


class PostgresReleaseRepository:
    def __init__(self, database_url: str) -> None:
        self.pool = ConnectionPool(database_url, 1, 2)

    def init_schema(self) -> None:
        with self.pool.connection() as conn, conn.cursor() as cur:
            cur.execute(SCHEMA)

    def register(
        self,
        release_id: str,
        statistics_version: str,
        taxonomy_version: str,
        template_version: str,
        manifest_sha256: str,
        status: str,
    ) -> None:
        with self.pool.connection() as conn, conn.cursor() as cur:
            cur.execute(
                "INSERT INTO release_registry VALUES (%s,%s,%s,%s,%s,%s,%s)"
                " ON CONFLICT (release_id) DO UPDATE SET"
                " statistics_version=EXCLUDED.statistics_version,"
                " taxonomy_version=EXCLUDED.taxonomy_version,"
                " template_version=EXCLUDED.template_version,"
                " manifest_sha256=EXCLUDED.manifest_sha256,"
                " installed_at=EXCLUDED.installed_at, status=EXCLUDED.status",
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

    def active(self) -> str | None:
        with self.pool.connection() as conn, conn.cursor() as cur:
            cur.execute(
                "SELECT release_id FROM release_registry WHERE status='ACTIVE'"
                " ORDER BY installed_at DESC LIMIT 1"
            )
            row = cur.fetchone()
        return row[0] if row else None
