"""Six read-only FastAPI endpoints over an immutable precomputed gold snapshot."""

from __future__ import annotations

import os
from pathlib import Path
from typing import Any

from fastapi import FastAPI, Path as PathParam, Query as QueryParam, Request, Response
from fastapi.responses import JSONResponse

from ..config import Settings, get_settings
from ..statistics.store import CityNotFoundError, GoldDataError, GoldStore, QuarterNotFoundError

QUARTER_PATH_PATTERN = r"^((000[1-9]|00[1-9][0-9]|0[1-9][0-9]{2}|[1-9][0-9]{3})-Q[1-4]|unknown_quarter)$"


def _error_payload(
    code: str,
    message: str,
    *,
    snapshot_id: str | None = None,
    **details: Any,
) -> dict[str, Any]:
    return {
        "error": {
            "code": code,
            "message": message,
            "data_snapshot_id": snapshot_id,
            **details,
        }
    }


def create_app(
    gold_dir: Path | str | None = None,
    *,
    settings: Settings | None = None,
    strict: bool = False,
) -> FastAPI:
    """Create the API; gold is loaded once, never during a request."""

    config = settings or get_settings()
    configured_gold = gold_dir or os.getenv("NATIONAL_GOLD_DIR") or (config.warehouse_dir / "gold")
    store: GoldStore | None = None
    load_error: str | None = None
    try:
        store = GoldStore(Path(configured_gold))
    except GoldDataError as exc:
        load_error = str(exc)
        if strict:
            raise

    application = FastAPI(
        title="全国居民政治诉求描述性分析 API",
        version="1.1.0",
        description=(
            "只读服务预计算的城市季度gold/审核报告。请求路径不读取原始data、"
            "不调用LLM、不执行分类。所有缺失状态显式返回，扫描为零不等于零诉求。"
        ),
    )
    application.state.gold_store = store
    application.state.gold_load_error = load_error
    application.state.gold_dir = Path(configured_gold)

    def require_store(request: Request) -> GoldStore:
        current = request.app.state.gold_store
        if current is None:
            raise GoldDataError(request.app.state.gold_load_error or "gold snapshot unavailable")
        return current

    def snapshot_id(request: Request) -> str | None:
        current = request.app.state.gold_store
        return current.data_snapshot_id if current else None

    @application.exception_handler(CityNotFoundError)
    async def city_not_found_handler(request: Request, exc: CityNotFoundError) -> JSONResponse:
        return JSONResponse(
            status_code=404,
            content=_error_payload("city_not_found", str(exc), snapshot_id=snapshot_id(request), city_code=exc.city_code),
        )

    @application.exception_handler(QuarterNotFoundError)
    async def quarter_not_found_handler(request: Request, exc: QuarterNotFoundError) -> JSONResponse:
        return JSONResponse(
            status_code=404,
            content=_error_payload(
                "quarter_not_found",
                str(exc),
                snapshot_id=snapshot_id(request),
                city_code=exc.city_code,
                quarter=exc.quarter,
            ),
        )

    @application.exception_handler(GoldDataError)
    async def gold_unavailable_handler(request: Request, exc: GoldDataError) -> JSONResponse:
        return JSONResponse(
            status_code=503,
            content=_error_payload("gold_unavailable", str(exc), snapshot_id=snapshot_id(request)),
        )

    def set_snapshot_header(response: Response, request: Request) -> None:
        value = snapshot_id(request)
        if value:
            response.headers["X-Data-Snapshot-Id"] = value

    @application.get("/health", tags=["system"], summary="服务与快照健康状态")
    def health(response: Response, request: Request) -> Any:
        current = request.app.state.gold_store
        if current is None:
            response.status_code = 503
            return {
                "status": "degraded",
                "service": "national-appeal-api",
                "data_status": "unavailable",
                "data_snapshot_id": None,
                "read_only": True,
                "checks": {"raw_data_scanned": False, "llm_called": False, "precomputed_gold_loaded": False},
                "error": request.app.state.gold_load_error,
            }
        set_snapshot_header(response, request)
        return current.health()

    @application.get("/api/v1/map-index", tags=["read"], summary="全国城市地图聚合索引")
    def map_index(response: Response, request: Request) -> dict[str, Any]:
        current = require_store(request)
        set_snapshot_header(response, request)
        return current.map()

    @application.get("/api/v1/cities", tags=["read"], summary="当前快照城市列表")
    def cities(response: Response, request: Request) -> dict[str, Any]:
        current = require_store(request)
        set_snapshot_header(response, request)
        return current.cities()

    @application.get("/api/v1/cities/{city_code}/quarters", tags=["read"], summary="城市季度与报告状态列表")
    def city_quarters(
        response: Response,
        request: Request,
        city_code: str = PathParam(min_length=1, max_length=128),
        include_invalid: bool = QueryParam(default=False, description="Include invalid_current future/post-cutoff quarters for audit"),
    ) -> dict[str, Any]:
        current = require_store(request)
        set_snapshot_header(response, request)
        return current.quarters(city_code, include_invalid=include_invalid)

    @application.get(
        "/api/v1/cities/{city_code}/reports/{quarter}",
        tags=["read"],
        summary="读取预计算城市季度报告或显式缺失状态",
    )
    def city_report(
        response: Response,
        request: Request,
        city_code: str = PathParam(min_length=1, max_length=128),
        quarter: str = PathParam(pattern=QUARTER_PATH_PATTERN),
    ) -> dict[str, Any]:
        current = require_store(request)
        set_snapshot_header(response, request)
        return current.report(city_code, quarter)

    @application.get("/api/v1/data-release", tags=["system"], summary="数据快照、来源哈希与发布状态")
    def data_release(response: Response, request: Request) -> dict[str, Any]:
        current = require_store(request)
        set_snapshot_header(response, request)
        return current.data_release()

    return application


app = create_app()

__all__ = ["app", "create_app"]
