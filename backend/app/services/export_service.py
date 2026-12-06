"""Persistent export tasks.

The backend is the only authoritative owner of export tasks and report
artifacts. A task is created, the report is fetched from the frozen data
service, the artifact is written to the store, and the task is marked COMPLETED
or FAILED. Tasks survive a backend restart because they live in SQLite or
PostgreSQL, not in memory.
"""
from __future__ import annotations

import hashlib
import threading
import uuid
from datetime import datetime, timedelta, timezone

from ..config import Settings
from ..repositories.base import ArtifactStore, ExportTask, TaskRepository
from .data_client import DataServiceClient, DataServiceError


class ExportService:
    def __init__(
        self,
        settings: Settings,
        tasks: TaskRepository,
        artifacts: ArtifactStore,
        client: DataServiceClient,
    ) -> None:
        self.settings = settings
        self.tasks = tasks
        self.artifacts = artifacts
        self.client = client
        self._semaphore = threading.BoundedSemaphore(settings.max_concurrent_exports)

    def create(
        self,
        city_id: str,
        quarter: str,
        fmt: str,
        release_id: str | None,
        idempotency_key: str | None,
    ) -> tuple[ExportTask, bool]:
        if idempotency_key:
            existing = self.tasks.find_by_idempotency(idempotency_key)
            if existing is not None:
                return existing, True

        versions = self.client.versions()
        served_release = versions.get("release_id")
        if release_id and served_release and release_id != served_release:
            raise DataServiceError(
                409, f"requested release_id {release_id} does not match {served_release}"
            )

        now = datetime.now(timezone.utc)
        task = ExportTask(
            task_id=uuid.uuid4().hex,
            release_id=served_release or "unknown",
            report_id="pending",
            city_id=city_id,
            quarter=quarter,
            format=fmt,
            status="RUNNING",
            created_at=now,
            updated_at=now,
            expires_at=now + timedelta(hours=self.settings.task_ttl_hours),
            owner_scope="local",
            idempotency_key=idempotency_key,
        )
        self.tasks.create(task)

        acquired = self._semaphore.acquire(blocking=False)
        if not acquired:
            self.tasks.update_status(task.task_id, "FAILED", error_code="EXPORT_BUSY")
            raise DataServiceError(429, "export capacity exceeded; retry later")
        try:
            meta = self.client.report(city_id, quarter, "json")
            data = meta.get("data") or {}
            report_id = data.get("report_id", "unknown")
            if fmt == "markdown":
                content = (data.get("markdown") or "").encode("utf-8")
                media = "md"
            else:
                content = self.client.report_raw(city_id, quarter, "html")
                media = "html"
            if not content:
                raise DataServiceError(502, "data service returned an empty report")
            key = f"{task.task_id}.{media}"
            size, digest = self.artifacts.put(key, content)
            self.tasks.update_status(
                task.task_id,
                "COMPLETED",
                artifact_key=key,
                artifact_bytes=size,
                artifact_sha256=digest,
                report_id=report_id,
            )
            completed = self.tasks.get(task.task_id)
            assert completed is not None
            return completed, False
        except DataServiceError as exc:
            self.tasks.update_status(
                task.task_id, "FAILED", error_code=f"DATA_SERVICE_{exc.status}"
            )
            raise
        except Exception as exc:  # noqa: BLE001
            self.tasks.update_status(task.task_id, "FAILED", error_code="INTERNAL_ERROR")
            raise DataServiceError(500, f"export failed: {exc}") from exc
        finally:
            self._semaphore.release()

    def download(self, task_id: str) -> tuple[ExportTask, bytes]:
        task = self.tasks.get(task_id)
        if task is None:
            raise DataServiceError(404, f"unknown task_id {task_id}")
        if task.status != "COMPLETED" or not task.artifact_key:
            raise DataServiceError(409, f"task {task_id} is {task.status}")
        if datetime.now(timezone.utc) > task.expires_at:
            raise DataServiceError(410, f"task {task_id} expired")
        content = self.artifacts.get(task.artifact_key)
        if hashlib.sha256(content).hexdigest() != task.artifact_sha256:
            raise DataServiceError(500, "artifact integrity check failed")
        return task, content

    def purge_expired(self) -> int:
        return self.tasks.purge_expired(datetime.now(timezone.utc))
