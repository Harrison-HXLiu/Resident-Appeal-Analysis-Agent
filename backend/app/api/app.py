"""Business backend API.

Owns authentication boundaries (not implemented this round, marked
``LOCAL_DEMO_ONLY``), the authoritative export-task store and the report
artifact store. All statistics are proxied from the frozen data service; the
backend never recomputes a denominator.
"""
from __future__ import annotations

import json
import time
from datetime import timezone

from fastapi import FastAPI, HTTPException, Query, Request
from fastapi.responses import JSONResponse, PlainTextResponse, Response

from ..config import get_settings
from ..repositories.artifact_store import LocalArtifactStore, MinioArtifactStore
from ..repositories.postgres_repo import PostgresReleaseRepository, PostgresTaskRepository
from ..repositories.sqlite_repo import SQLiteReleaseRepository, SQLiteTaskRepository
from ..services.data_client import DataServiceClient, DataServiceError
from ..services.export_service import ExportService

API_VERSION = "phase42-api-1.0.0"
SCHEMA_VERSION = "phase42-response-1.0.0"

PROXY_PREFIXES = (
    "/api/v1/data",
    "/api/v1/statistics",
    "/api/v1/map",
    "/api/v1/reports",
    "/api/v1/quality",
    "/api/v1/capabilities",
    "/api/v1/attributes",
    "/api/v1/city-profile",
)


def _now() -> str:
    return time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())


def _safe_detail(status: int, detail: str) -> str:
    """Never expose connection strings, file paths or raw database errors."""
    if status >= 500:
        return "upstream data service unavailable"
    return detail


def _envelope(release_id: str | None, data, **extra) -> dict:
    payload = {
        "api_version": API_VERSION,
        "schema_version": SCHEMA_VERSION,
        "release_id": release_id,
        "generated_at": _now(),
        "data": data,
    }
    payload.update(extra)
    return payload


def build_repositories(settings):
    if settings.state_db_driver == "postgresql":
        tasks = PostgresTaskRepository(settings.database_url, settings.pool_min, settings.pool_max)
        releases = PostgresReleaseRepository(settings.database_url)
    else:
        tasks = SQLiteTaskRepository(settings.state_db)
        releases = SQLiteReleaseRepository(settings.state_db)
    tasks.init_schema()
    releases.init_schema()
    return tasks, releases


def build_artifact_store(settings):
    if settings.artifact_store == "minio":
        return MinioArtifactStore(
            settings.minio_endpoint,
            settings.minio_access_key,
            settings.minio_secret_key,
            settings.minio_bucket_exports,
            secure=settings.minio_endpoint.startswith("https://"),
        )
    return LocalArtifactStore(settings.exports_dir)


def create_app() -> FastAPI:
    settings = get_settings()
    settings.validate()

    tasks, releases = build_repositories(settings)
    artifacts = build_artifact_store(settings)
    client = DataServiceClient(settings.data_service_url, settings.request_timeout_seconds)
    exporter = ExportService(settings, tasks, artifacts, client)

    app = FastAPI(title="RADS business backend", version=API_VERSION)
    state: dict = {"release_id": None, "release_checked_at": 0.0}

    def current_release() -> str | None:
        now = time.time()
        if state["release_id"] is None or now - state["release_checked_at"] > 30:
            try:
                state["release_id"] = client.versions().get("release_id")
                state["release_checked_at"] = now
            except DataServiceError:
                return state["release_id"]
        return state["release_id"]

    def check_release(request: Request) -> None:
        wanted = request.query_params.get("release_id")
        served = current_release()
        if wanted and served and wanted != served:
            raise HTTPException(
                status_code=409,
                detail=f"requested release_id {wanted} does not match served release {served}",
            )

    @app.get("/health")
    def health() -> dict:
        return {
            "status": "ok",
            "api_version": API_VERSION,
            "state_db_driver": settings.state_db_driver,
            "artifact_store": settings.artifact_store,
            "auth_mode": settings.auth_mode,
            "generated_at": _now(),
        }

    @app.get("/ready")
    def ready() -> dict:
        try:
            client.ready()
        except DataServiceError as exc:
            raise HTTPException(status_code=503, detail="data service not ready") from exc
        return {
            "status": "ready",
            "release_id": current_release(),
            "state_db_driver": settings.state_db_driver,
            "artifact_store": settings.artifact_store,
        }

    @app.get("/api/v1/backend/capabilities")
    def capabilities() -> dict:
        return _envelope(
            current_release(),
            {
                "enabled": {
                    "map": True,
                    "statistics": True,
                    "reports": True,
                    "report_export_persistent": True,
                    "release_registry": True,
                },
                "registered_not_enabled": {
                    "full_text_search": False,
                    "semantic_search": False,
                    "natural_language_query": False,
                    "incremental_crawl_update": False,
                    "national_deep_report": False,
                },
                "auth_mode": settings.auth_mode,
                "note": "未启用能力仅登记，不返回虚构结果。",
            },
        )

    @app.post("/api/v1/tasks/report-export")
    def create_export(
        request: Request,
        city_id: str = Query(...),
        quarter: str = Query(..., pattern=r"^\d{4}-Q[1-4]$"),
        format: str = Query("markdown", pattern="^(markdown|html)$"),
        release_id: str | None = None,
        idempotency_key: str | None = Query(None, max_length=128),
    ) -> dict:
        check_release(request)
        try:
            task, reused = exporter.create(
                city_id, quarter, format, release_id or request.query_params.get("release_id"),
                idempotency_key,
            )
        except DataServiceError as exc:
            raise HTTPException(status_code=exc.status, detail=_safe_detail(exc.status, exc.detail)) from exc
        return _envelope(
            task.release_id,
            {
                "task_id": task.task_id,
                "status": task.status,
                "report_id": task.report_id,
                "city_id": task.city_id,
                "quarter": task.quarter,
                "format": task.format,
                "expires_at": task.expires_at.astimezone(timezone.utc).isoformat(),
                "artifact_bytes": task.artifact_bytes,
                "artifact_sha256": task.artifact_sha256,
                "reused": reused,
                "download_url": f"/api/v1/tasks/{task.task_id}?download=true",
            },
        )

    @app.get("/api/v1/tasks/{task_id}")
    def get_task(task_id: str, download: bool = False):
        task = tasks.get(task_id)
        if task is None:
            raise HTTPException(status_code=404, detail=f"unknown task_id {task_id}")
        if not download:
            return _envelope(
                task.release_id,
                {
                    "task_id": task.task_id,
                    "status": task.status,
                    "report_id": task.report_id,
                    "city_id": task.city_id,
                    "quarter": task.quarter,
                    "format": task.format,
                    "created_at": task.created_at.astimezone(timezone.utc).isoformat(),
                    "expires_at": task.expires_at.astimezone(timezone.utc).isoformat(),
                    "artifact_bytes": task.artifact_bytes,
                    "artifact_sha256": task.artifact_sha256,
                    "error_code": task.error_code,
                },
            )
        try:
            task, content = exporter.download(task_id)
        except DataServiceError as exc:
            raise HTTPException(status_code=exc.status, detail=_safe_detail(exc.status, exc.detail)) from exc
        media = "text/markdown" if task.format == "markdown" else "text/html"
        return Response(content=content, media_type=f"{media}; charset=utf-8")

    # ---- search query proxies (POST body endpoints of the data service) ----
    @app.post("/api/v1/search/query")
    async def search_query_proxy(request: Request):
        check_release(request)
        try:
            payload = await request.json()
        except Exception:  # noqa: BLE001
            raise HTTPException(status_code=422, detail="invalid JSON body") from None
        try:
            return client.post("/api/v1/search/query", payload)
        except DataServiceError as exc:
            raise HTTPException(status_code=exc.status, detail=_safe_detail(exc.status, exc.detail)) from exc

    @app.get("/api/v1/reports/national-v9/export")
    def national_report_v9_export_proxy(request: Request):
        check_release(request)
        params = dict(request.query_params)
        try:
            status_code, headers, content = client.get_raw_with_headers(
                "/api/v1/reports/national-v9/export", params
            )
        except DataServiceError as exc:
            raise HTTPException(status_code=exc.status, detail=_safe_detail(exc.status, exc.detail)) from exc
        ct = headers.get("content-type", "application/octet-stream")
        cd = headers.get("content-disposition", "").replace("\r", "").replace("\n", "")
        out_headers = {"Content-Type": ct, "Cache-Control": "no-store"}
        if cd:
            out_headers["Content-Disposition"] = cd
        return Response(content=content, status_code=status_code, headers=out_headers)

    from ..services.research import register
    register(app, client, settings.state_root, _envelope)

    # ---- read-only proxy to the frozen data service ----
    @app.api_route("/api/v1/{path:path}", methods=["GET"])
    def proxy(path: str, request: Request):
        full = f"/api/v1/{path}"
        if not any(full.startswith(prefix) for prefix in PROXY_PREFIXES):
            if full.startswith("/api/v1/backend/"):
                raise HTTPException(status_code=404, detail="unknown backend route")
            if full.startswith("/api/v1/tasks"):
                raise HTTPException(status_code=404, detail="unknown task route")
        check_release(request)
        params = dict(request.query_params)
        try:
            status_code, headers, raw = client.get_raw_with_headers(full, params)
        except DataServiceError as exc:
            raise HTTPException(status_code=exc.status, detail=_safe_detail(exc.status, exc.detail)) from exc
        ct = headers.get("content-type", "application/json")
        if "application/json" in ct.lower():
            try:
                return json.loads(raw.decode("utf-8"))
            except (ValueError, UnicodeDecodeError) as exc:
                raise HTTPException(status_code=502, detail="upstream returned invalid JSON") from exc
        cd = headers.get("content-disposition", "").replace("\r", "").replace("\n", "")
        out_headers = {"Content-Type": ct, "Cache-Control": headers.get("cache-control", "no-store")}
        if cd:
            out_headers["Content-Disposition"] = cd
        return Response(content=raw, status_code=status_code, headers=out_headers)

    @app.exception_handler(Exception)
    async def unhandled_exception_handler(request: Request, exc: Exception) -> JSONResponse:
        import logging

        logging.getLogger("rads.backend").exception("unhandled error on %s", request.url.path)
        return JSONResponse(
            status_code=500,
            content={
                "api_version": API_VERSION,
                "schema_version": SCHEMA_VERSION,
                "release_id": None,
                "generated_at": _now(),
                "error": {"status": 500, "detail": "internal error"},
            },
        )

    @app.exception_handler(HTTPException)
    async def http_exception_handler(request: Request, exc: HTTPException) -> JSONResponse:
        return JSONResponse(
            status_code=exc.status_code,
            content={
                "api_version": API_VERSION,
                "schema_version": SCHEMA_VERSION,
                "release_id": current_release(),
                "generated_at": _now(),
                "error": {"status": exc.status_code, "detail": exc.detail},
            },
        )

    return app


_app: FastAPI | None = None


def get_app() -> FastAPI:
    global _app
    if _app is None:
        _app = create_app()
    return _app
