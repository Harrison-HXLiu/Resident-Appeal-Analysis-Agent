"""Repository and artifact-store interfaces.

Exactly one implementation of :class:`TaskRepository` is authoritative at a
time, selected by ``STATE_DB_DRIVER``. The data service never stores tasks.
"""
from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime
from typing import Protocol


@dataclass
class ExportTask:
    task_id: str
    release_id: str
    report_id: str
    city_id: str
    quarter: str
    format: str
    status: str
    created_at: datetime
    updated_at: datetime
    expires_at: datetime
    owner_scope: str
    artifact_key: str | None = None
    artifact_bytes: int | None = None
    artifact_sha256: str | None = None
    error_code: str | None = None
    idempotency_key: str | None = None


class TaskRepository(Protocol):
    def init_schema(self) -> None: ...

    def create(self, task: ExportTask) -> ExportTask: ...

    def get(self, task_id: str) -> ExportTask | None: ...

    def find_by_idempotency(self, key: str) -> ExportTask | None: ...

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
    ) -> None: ...

    def purge_expired(self, now: datetime) -> int: ...


class ReleaseRepository(Protocol):
    def init_schema(self) -> None: ...

    def register(self, release_id: str, statistics_version: str, taxonomy_version: str,
                 template_version: str, manifest_sha256: str, status: str) -> None: ...

    def active(self) -> str | None: ...


class ArtifactStore(Protocol):
    def put(self, key: str, content: bytes) -> tuple[int, str]: ...

    def get(self, key: str) -> bytes: ...

    def exists(self, key: str) -> bool: ...
