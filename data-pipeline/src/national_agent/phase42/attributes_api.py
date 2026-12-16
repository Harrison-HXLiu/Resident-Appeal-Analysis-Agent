"""Phase 8.2 four-dimension attribute API (backward-compatible addition).

The product release may include ``statistics/attributes_overview.json`` built by
``scripts/rads_build_phase82_attributes.py`` from the Phase 8.2 research artefacts.
Older releases without the file keep all existing endpoints unchanged; this
endpoint returns 503 with an explicit message instead of fabricating data.

Attributes covered: nature (诉求性质), sentiment (情感倾向), response_efficiency
(政府回应效率; 已记录回复时间差), response_mode (政府回应方式). All are AI
research-reference results unless explicitly stated otherwise.
"""
from __future__ import annotations

import json
from pathlib import Path

from fastapi import FastAPI, HTTPException, Request

from .api import ProductService, envelope


def attributes_overview_path(service: ProductService) -> Path:
    return service.cfg.output_path("statistics_dir") / "attributes_overview.json"


def register_attributes(app: FastAPI, service: ProductService, check_release) -> None:
    def get_service() -> ProductService:
        try:
            return service.ensure()
        except Exception as exc:  # noqa: BLE001
            raise HTTPException(status_code=503, detail=str(exc)) from exc

    @app.get("/attributes/overview")
    @app.get("/api/v1/attributes/overview")
    def attributes_overview(request: Request) -> dict:
        check_release(request)
        svc = get_service()
        path = attributes_overview_path(svc)
        if not path.exists():
            raise HTTPException(
                status_code=503,
                detail="attributes product not present in this release "
                "(expected statistics/attributes_overview.json)",
            )
        try:
            payload = json.loads(path.read_text(encoding="utf-8"))
        except Exception as exc:  # noqa: BLE001
            raise HTTPException(status_code=503, detail=f"invalid attributes file: {exc}") from exc
        if not isinstance(payload, dict) or "dimensions" not in payload:
            raise HTTPException(status_code=503, detail="invalid attributes file: missing dimensions")
        return envelope(
            svc,
            payload,
            limitations=payload.get("limitations") or [],
        )
