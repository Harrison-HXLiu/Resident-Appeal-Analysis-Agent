"""Read-only HTTP API for the Phase 4.2 V3 products.

Design constraints
------------------
* Read-only. Report rendering is a deterministic GET; only durable export jobs
  use POST.
* Legacy Phase 4 paths are preserved and ``/api/v1`` aliases are added; no
  existing path is removed or renamed.
* Every response binds ``release_id``, ``schema_version``, ``data_status``,
  ``generated_at`` and, where relevant, denominators, coverage and limitations.
* Internal absolute paths, raw resident text, credentials and API keys are never
  emitted.
* Missing products return 503; unknown city/quarter/report returns 404; bad
  parameters return 400/422; a release mismatch returns 409.
"""
from __future__ import annotations

import json
import re
import threading
import time
import uuid
from pathlib import Path
from typing import Any

from fastapi import FastAPI, HTTPException, Query, Request
from fastapi.responses import HTMLResponse, JSONResponse, PlainTextResponse

from .cases import public_case_section
from .config import Phase42Config, get_config
from .factpack import ProductStore, assemble_fact_pack
from .report import render_html, render_markdown, validate_report
from .taxonomy import Taxonomy

API_VERSION = "phase42-api-1.0.0"
SCHEMA_VERSION = "phase42-response-1.0.0"

ALIAS_PREFIXES = ("", "/api/v1")


class ServiceNotReady(RuntimeError):
    pass


class ProductService:
    def __init__(self, cfg: Phase42Config) -> None:
        self.cfg = cfg
        self._lock = threading.Lock()
        self._loaded = False
        self.store: ProductStore | None = None
        self.overview: dict[str, Any] = {}
        self.city_rows: list[dict] = []
        self.province_rows: list[dict] = []
        self.map_city_rows: list[dict] = []
        self.national_l1: list[dict] = []
        self.national_l2: list[dict] = []
        self.ctype_rows: list[dict] = []
        self.quality_rows: list[dict] = []
        self.topic_coverage: list[dict] = []
        self.reply_coverage: list[dict] = []
        self.interval_summary: dict[str, Any] = {}
        self.map_overview: dict[str, Any] = {}
        self.report_index: list[dict] = []
        self.release_manifest: dict[str, Any] = {}

    def load(self) -> None:
        with self._lock:
            if self._loaded:
                return
            stats = self.cfg.output_path("statistics_dir")
            mapd = self.cfg.output_path("map_dir")
            required = [
                stats / "national_overview.json",
                stats / "city.parquet",
                stats / "province.parquet",
                stats / "national_l1.parquet",
                stats / "national_l2.parquet",
                stats / "national_ctype_predicted.parquet",
                stats / "data_quality.parquet",
                stats / "topic_coverage.parquet",
                stats / "reply_coverage.parquet",
                stats / "reply_interval_summary.json",
                stats / "city_quarter_index.parquet",
                stats / "city_quarter_department.parquet",
                stats / "city_quarter_topic_l2_v2.parquet",
                stats / "city_quarter_topic_l2_high_conf.parquet",
                mapd / "map_city_index.parquet",
                mapd / "map_overview.json",
                mapd / "city_quarter_topic_l1.parquet",
                mapd / "city_quarter_topic_l2.parquet",
                mapd / "city_quarter_ctype.parquet",
            ]
            missing = [str(p.name) for p in required if not p.exists()]
            if missing:
                raise ServiceNotReady(f"missing product files: {', '.join(missing)}")

            taxonomy = Taxonomy(
                self.cfg.input_path("taxonomy"), department_map=self.cfg.section("taxonomy_departments")
            )
            self.store = ProductStore(cfg=self.cfg, taxonomy=taxonomy)
            self.overview = json.loads((stats / "national_overview.json").read_text(encoding="utf-8"))
            self.city_rows = self.store.city.to_dicts()
            self.province_rows = _read(stats / "province.parquet")
            self.map_city_rows = _read(mapd / "map_city_index.parquet")
            self.national_l1 = _read(stats / "national_l1.parquet")
            self.national_l2 = _read(stats / "national_l2.parquet")
            self.ctype_rows = _read(stats / "national_ctype_predicted.parquet")
            self.quality_rows = _read(stats / "data_quality.parquet")
            self.topic_coverage = _read(stats / "topic_coverage.parquet")
            self.reply_coverage = _read(stats / "reply_coverage.parquet")
            self.interval_summary = json.loads(
                (stats / "reply_interval_summary.json").read_text(encoding="utf-8")
            )
            self.map_overview = json.loads((mapd / "map_overview.json").read_text(encoding="utf-8"))

            index_path = self.cfg.output_path("reports_dir") / "report_index.parquet"
            self.report_index = _read(index_path) if index_path.exists() else []
            manifest_path = self.cfg.paths.release_root / "RELEASE_MANIFEST.json"
            if manifest_path.exists():
                try:
                    self.release_manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
                except Exception:
                    self.release_manifest = {}
            self._loaded = True

    def ensure(self) -> "ProductService":
        if not self._loaded:
            self.load()
        return self


def _read(path: Path) -> list[dict]:
    import polars as pl

    from .geo import normalize_macro_region_frame

    return normalize_macro_region_frame(pl.read_parquet(path)).to_dicts()


def release_metadata(cfg, manifest: dict | None = None) -> dict:
    rel = dict(cfg.raw.get("release", {}))
    out: dict[str, Any] = {}
    for key in (
        "topic_classification_version",
        "ctype_classification_version",
        "privacy_version",
        "attributes_version",
        "attribute_model_version",
        "active_attributes",
        "retired_attributes",
    ):
        if key in rel:
            out[key] = rel[key]
    manifest = manifest or {}
    if manifest.get("generated_at_utc"):
        out["release_generated_at"] = manifest["generated_at_utc"]
    if rel.get("data_updated_at"):
        out["data_updated_at"] = rel["data_updated_at"]
    return out


def envelope(service: ProductService, data: Any, **extra: Any) -> dict:
    payload = {
        "api_version": API_VERSION,
        "schema_version": SCHEMA_VERSION,
        "release_id": service.cfg.release_id,
        "statistics_version": service.cfg.statistics_version,
        "taxonomy_version": service.cfg.taxonomy_version,
        "data_status": service.cfg.raw["release"]["approval_status"],
        "manual_validation": service.cfg.raw["release"]["manual_validation"],
        "generated_at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
        "data": data,
    }
    payload.update(extra)
    return payload


def create_app(cfg: Phase42Config | None = None) -> FastAPI:
    cfg = cfg or get_config()
    service = ProductService(cfg)
    app = FastAPI(title="RADS Phase 4.2 read-only API", version=API_VERSION)
    tasks: dict[str, dict] = {}

    def get_service() -> ProductService:
        try:
            return service.ensure()
        except ServiceNotReady as exc:
            raise HTTPException(status_code=503, detail=str(exc)) from exc
        except FileNotFoundError as exc:
            raise HTTPException(status_code=503, detail=str(exc)) from exc

    def check_release(request: Request) -> None:
        wanted = request.query_params.get("release_id")
        if wanted and wanted != cfg.release_id:
            raise HTTPException(
                status_code=409,
                detail=f"requested release_id {wanted} does not match served release {cfg.release_id}",
            )

    @app.get("/health")
    @app.get("/api/v1/health")
    def health() -> dict:
        return {
            "status": "ok",
            "api_version": API_VERSION,
            "release_id": cfg.release_id,
            "generated_at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
        }

    @app.get("/ready")
    @app.get("/api/v1/ready")
    def ready() -> dict:
        try:
            service.ensure()
        except (ServiceNotReady, FileNotFoundError) as exc:
            raise HTTPException(status_code=503, detail=str(exc)) from exc
        return {
            "status": "ready",
            "release_id": cfg.release_id,
            "products_loaded": True,
            "report_index_combinations": len(service.report_index),
        }

    @app.get("/data/versions")
    @app.get("/api/v1/data/versions")
    def data_versions(request: Request) -> dict:
        check_release(request)
        svc = get_service()
        return envelope(
            svc,
            {
                "release_id": cfg.release_id,
                "statistics_version": cfg.statistics_version,
                "taxonomy_version": cfg.taxonomy_version,
                "template_version": cfg.template_version,
                "topic_classification_version": cfg.raw["release"]["topic_classification_version"],
                "ctype_classification_version": cfg.raw["release"]["ctype_classification_version"],
                "privacy_version": cfg.raw["release"]["privacy_version"],
                "date_cutoff": cfg.date_cutoff,
                "approval_status": cfg.raw["release"]["approval_status"],
                "manual_validation": cfg.raw["release"]["manual_validation"],
                "duplicate_policy_version": "statistical-duplicate-policy-v1/1.0.0",
                "api_version": API_VERSION,
                "schema_version": SCHEMA_VERSION,
                **release_metadata(cfg, svc.release_manifest),
            },
        )

    @app.get("/map/overview")
    @app.get("/api/v1/map/overview")
    def map_overview(request: Request) -> dict:
        check_release(request)
        svc = get_service()
        return envelope(svc, svc.map_overview, limitations=[svc.overview.get("unknown_geography_note")])

    @app.get("/map/cities")
    @app.get("/api/v1/map/cities")
    def map_cities(
        request: Request,
        province: str | None = None,
        region: str | None = None,
        limit: int = Query(100, ge=1, le=1000),
        offset: int = Query(0, ge=0),
    ) -> dict:
        check_release(request)
        svc = get_service()
        rows = svc.map_city_rows
        if province:
            rows = [r for r in rows if r.get("reporting_province") == province]
        if region:
            rows = [r for r in rows if r.get("reporting_region") == region]
        total = len(rows)
        page = rows[offset : offset + limit]
        return envelope(
            svc,
            page,
            pagination={"total": total, "limit": limit, "offset": offset},
            limitations=[
                "未知与未确认归属地域单列，未并入任何城市。",
            ],
        )

    @app.get("/statistics/national")
    @app.get("/api/v1/statistics/national")
    def statistics_national(request: Request) -> dict:
        check_release(request)
        svc = get_service()
        return envelope(
            svc,
            {
                "overview": svc.overview,
                "l1": svc.national_l1,
                "l2": svc.national_l2,
                "ctype": svc.ctype_rows,
                "reply_interval": svc.interval_summary,
            },
            denominators=svc.overview.get("denominators"),
            limitations=[
                "主题标签来自 V3 模型候选，参考来源为同源 AI 盲标，不是人工真值。",
                "诉求性质为模型预测候选，高置信子集仅作辅助展示。",
            ],
        )

    @app.get("/statistics/provinces")
    @app.get("/api/v1/statistics/provinces")
    def statistics_provinces(request: Request, region: str | None = None) -> dict:
        check_release(request)
        svc = get_service()
        rows = svc.province_rows
        if region:
            rows = [r for r in rows if r.get("reporting_region") == region]
        return envelope(svc, rows, pagination={"total": len(rows)})

    @app.get("/api/v1/statistics/research")
    def research_facts(request: Request, start: int = Query(2017, ge=1900, le=2100),
                       end: int = Query(2025, ge=1900, le=2100),
                       cities: str = Query("", max_length=2048),
                       topics: str = Query("", max_length=512), quarter: str | None = None,
                       catalogue: bool = False, brief_inputs: bool = False):
        from . import research
        check_release(request)
        svc = get_service()
        if catalogue:
            return envelope(svc, research.catalogue(svc.store))
        data = research.facts(svc.store, start, end,
            cities.split(",") if cities else [], topics.split(",") if topics else [], quarter)
        if brief_inputs and cities and "," not in cities and not topics and start == end:
            data["type_counts"] = research.type_counts(svc.store, cities, data["periods"])
        return envelope(svc, data)

    @app.get("/statistics/cities")
    @app.get("/api/v1/statistics/cities")
    def statistics_cities(
        request: Request,
        limit: int = Query(100, ge=1, le=1000),
        offset: int = Query(0, ge=0),
    ) -> dict:
        check_release(request)
        svc = get_service()
        rows = svc.city_rows
        total = len(rows)
        return envelope(
            svc,
            rows[offset : offset + limit],
            pagination={"total": total, "limit": limit, "offset": offset},
        )

    @app.get("/statistics/city/{city_id}")
    @app.get("/api/v1/statistics/city/{city_id}")
    def statistics_city(city_id: str, request: Request) -> dict:
        check_release(request)
        svc = get_service()
        row = svc.store.city_meta(city_id) if svc.store else None
        if row is None:
            raise HTTPException(status_code=404, detail=f"unknown city_id {city_id}")
        return envelope(svc, row)

    @app.get("/statistics/city/{city_id}/quarters")
    @app.get("/api/v1/statistics/city/{city_id}/quarters")
    def statistics_city_quarters(city_id: str, request: Request) -> dict:
        check_release(request)
        svc = get_service()
        if not svc.store or svc.store.city_meta(city_id) is None:
            raise HTTPException(status_code=404, detail=f"unknown city_id {city_id}")
        rows = [r for r in svc.report_index if r["reporting_city_id"] == city_id]
        return envelope(svc, rows, pagination={"total": len(rows)})

    @app.get("/statistics/city/{city_id}/topics")
    @app.get("/api/v1/statistics/city/{city_id}/topics")
    def statistics_city_topics(
        city_id: str,
        request: Request,
        quarter: str | None = None,
        year: str | None = None,
        l1: str | None = None,
        ctype: str | None = None,
        level: str = Query("l2", pattern="^(l1|l2)$"),
        limit: int = Query(20, ge=1, le=500),
    ) -> dict:
        check_release(request)
        svc = get_service()
        if not svc.store or svc.store.city_meta(city_id) is None:
            raise HTTPException(status_code=404, detail=f"unknown city_id {city_id}")
        if quarter is not None and not re.match(r"^\d{4}-Q[1-4]$", str(quarter)):
            raise HTTPException(status_code=422, detail="invalid quarter")
        if year is not None and not re.match(r"^\d{4}$", str(year)):
            raise HTTPException(status_code=422, detail="invalid year")
        if l1 is not None and l1 not in svc.store.taxonomy.l1_ids:
            raise HTTPException(status_code=422, detail=f"unknown l1 {l1}")
        if ctype is not None and ctype not in set(
            svc.store.cq_ctype["v3_predicted_type"].unique().to_list()
        ):
            raise HTTPException(status_code=422, detail=f"unknown ctype {ctype}")
        if quarter is not None and svc.store.quarter_row(city_id, quarter) is None:
            raise HTTPException(
                status_code=404, detail=f"no data for city {city_id} quarter {quarter}"
            )

        import polars as pl

        key = "v3_topic_l1_id" if level == "l1" else "v3_topic_l2_id"
        if ctype:
            frame = svc.store.cq_l2_ctype
            if l1:
                keep_l2 = svc.store.taxonomy.l1_children(l1)
                frame = frame.filter(pl.col("v3_topic_l2_id").is_in(keep_l2))
            frame = frame.filter(pl.col("v3_predicted_type") == ctype)
        else:
            frame = svc.store.cq_l2
            if l1 and "v3_topic_l1_id" in frame.columns:
                frame = frame.filter(pl.col("v3_topic_l1_id") == l1)
        frame = frame.filter(pl.col("reporting_city_id") == city_id)
        if quarter is not None:
            frame = frame.filter(pl.col("quarter_effective") == quarter)
        elif year is not None:
            frame = frame.filter(pl.col("quarter_effective").str.starts_with(f"{year}-"))

        group_cols = [key]
        if level == "l2" and "v3_topic_l1_id" in frame.columns:
            group_cols = ["v3_topic_l1_id", key]
        agg = (
            frame.group_by(group_cols)
            .agg(pl.col("messages").sum().alias("messages"))
            .sort(["messages", key], descending=[True, False])
            .head(limit)
        )
        rows = agg.to_dicts()

        # Scope denominator: topic_ok for a plain/l1 scope, ctype_ok for a ctype scope,
        # summed over the same quarter set when a year/all-period view is requested.
        topic_ok_total = 0
        ctype_ok_total = 0
        if quarter is not None:
            row = svc.store.quarter_row(city_id, quarter) or {}
            topic_ok_total = int(row.get("topic_ok_rows") or 0)
            ctype_ok_total = int(row.get("ctype_ok_rows") or 0)
        else:
            cq = svc.store.cq.filter(pl.col("reporting_city_id") == city_id)
            if year is not None:
                cq = cq.filter(pl.col("quarter_effective").str.starts_with(f"{year}-"))
            topic_ok_total = int(cq["topic_ok_rows"].sum())
            ctype_ok_total = int(cq["ctype_ok_rows"].sum()) if "ctype_ok_rows" in cq.columns else 0
        denom = ctype_ok_total if ctype else topic_ok_total

        for row in rows:
            row["messages"] = int(row["messages"])
        return envelope(
            svc,
            rows,
            denominators={"scope_rows": denom},
            coverage={
                "quarter": quarter,
                "year": year,
                "l1": l1,
                "ctype": ctype,
                "level": level,
                "joint": "l2_x_ctype" if ctype else "topic",
            },
            limitations=[
                "热点按当前筛选条件（城市/季度或年份/一级主题/诉求性质）从预聚合联合表计算；",
                "不含无日期、未分类记录；与地图统计口径一致。",
            ],
        )

    @app.get("/reports/index")
    @app.get("/api/v1/reports/index")
    def reports_index(
        request: Request,
        city_id: str | None = None,
        level: str | None = None,
        limit: int = Query(100, ge=1, le=1000),
        offset: int = Query(0, ge=0),
    ) -> dict:
        check_release(request)
        svc = get_service()
        rows = svc.report_index
        if city_id:
            rows = [r for r in rows if r["reporting_city_id"] == city_id]
        if level:
            rows = [r for r in rows if r["level"] == level]
        total = len(rows)
        return envelope(
            svc,
            rows[offset : offset + limit],
            pagination={"total": total, "limit": limit, "offset": offset},
        )

    def _build_pack(svc: ProductService, city_id: str, quarter: str) -> dict:
        if not svc.store:
            raise HTTPException(status_code=503, detail="products not loaded")
        if svc.store.city_meta(city_id) is None:
            raise HTTPException(status_code=404, detail=f"unknown city_id {city_id}")
        pack = assemble_fact_pack(svc.store, city_id, quarter, cases=public_case_section([]))
        if pack.get("level") == "NO_DATA":
            raise HTTPException(
                status_code=404, detail=f"no data for city {city_id} quarter {quarter}"
            )
        return pack

    def _check_quarter_period(quarter: str) -> None:
        parts = quarter.split("-Q")
        if len(parts) != 2 or len(parts[0]) != 4 or not parts[0].isdigit() or parts[1] not in ("1", "2", "3", "4"):
            raise HTTPException(
                status_code=422,
                detail="quarter must be YYYY-Q1..Q4 for this endpoint; annual briefs are served at /api/v1/research/city/{city_id}/YYYY-ALL",
            )

    @app.get("/reports/city/{city_id}/{quarter}")
    @app.get("/api/v1/reports/city/{city_id}/{quarter}")
    def report_city(
        city_id: str,
        quarter: str,
        request: Request,
        format: str = Query("json", pattern="^(json|markdown|html)$"),
    ):
        check_release(request)
        _check_quarter_period(quarter)
        svc = get_service()
        pack = _build_pack(svc, city_id, quarter)
        markdown = render_markdown(pack)
        if format == "markdown":
            return PlainTextResponse(markdown, media_type="text/markdown; charset=utf-8")
        if format == "html":
            return HTMLResponse(render_html(pack))
        validation = validate_report(pack, markdown, render_html(pack))
        return envelope(
            svc,
            {
                "report_id": pack["report_id"],
                "level": pack["level"],
                "degradations": pack["degradations"],
                "report_status": pack.get("report_status"),
                "markdown": markdown,
                "fact_pack_url": f"/api/v1/reports/city/{city_id}/{quarter}/fact-pack",
            },
            validation=validation,
            limitations=pack.get("limitations"),
        )

    @app.get("/reports/city/{city_id}/{quarter}/fact-pack")
    @app.get("/api/v1/reports/city/{city_id}/{quarter}/fact-pack")
    def report_fact_pack(city_id: str, quarter: str, request: Request) -> dict:
        check_release(request)
        _check_quarter_period(quarter)
        svc = get_service()
        pack = _build_pack(svc, city_id, quarter)
        return envelope(svc, pack, limitations=pack.get("limitations"))

    @app.get("/quality/coverage")
    @app.get("/api/v1/quality/coverage")
    def quality_coverage(request: Request) -> dict:
        check_release(request)
        svc = get_service()
        return envelope(
            svc,
            {
                "topic_coverage": svc.topic_coverage,
                "reply_coverage": svc.reply_coverage,
                "geography": {
                    "reportable_rows": svc.overview.get("reportable_geography_rows"),
                    "unknown_rows": svc.overview.get("unknown_geography_rows"),
                    "unverified_rows": svc.overview.get("unverified_geography_rows"),
                    "reporting_cities": svc.overview.get("distinct_reporting_city_ids"),
                },
                "dates": {
                    "valid_post_date_rows": svc.overview.get("valid_post_date_rows"),
                    "valid_reply_date_rows": svc.overview.get("valid_reply_date_rows"),
                    "valid_reply_interval_rows": svc.overview.get("valid_reply_interval_rows"),
                    "date_cutoff": svc.overview.get("date_cutoff"),
                    "observed_start": svc.overview.get("observed_start"),
                    "observed_end": svc.overview.get("observed_end"),
                },
            },
        )

    @app.get("/quality/classification")
    @app.get("/api/v1/quality/classification")
    def quality_classification(request: Request) -> dict:
        check_release(request)
        svc = get_service()
        return envelope(
            svc,
            {
                "data_quality": svc.quality_rows,
                "model_quality": cfg.section("model_quality") or {
                    "reference_source": cfg.section("quality").get("reference_source"),
                    "manual_validation": cfg.section("quality").get("manual_validation"),
                    "l1_macro_f1": 0.7283,
                    "l2_support_ge3_macro_f1": 0.6461,
                    "l2_full_133_macro_f1": 0.5220,
                    "ctype_full_macro_f1": 0.6442,
                    "ctype_full_accuracy": 0.7791,
                    "note": "同源 AI 盲标参考，不是人工真值；人工验证未完成。",
                },
                "non_conclusive_ctype": cfg.section("quality").get("non_conclusive_ctype"),
            },
        )

    from .api_ext import register as _register_ext
    from .attributes_api import register_attributes as _register_attributes
    from .phase9_api import register_phase9 as _register_phase9
    from .search_api import register_search as _register_search

    _register_ext(app, service, check_release)
    _register_attributes(app, service, check_release)
    _register_search(app, service, check_release)
    _register_phase9(app, service, check_release)

    @app.post("/api/v1/tasks/report-export")
    def create_export_task(
        city_id: str = Query(...),
        quarter: str = Query(...),
        format: str = Query("markdown", pattern="^(markdown|html)$"),
    ) -> dict:
        svc = get_service()
        pack = _build_pack(svc, city_id, quarter)
        task_id = uuid.uuid4().hex
        content = render_markdown(pack) if format == "markdown" else render_html(pack)
        tasks[task_id] = {
            "task_id": task_id,
            "status": "COMPLETED",
            "city_id": city_id,
            "quarter": quarter,
            "format": format,
            "report_id": pack["report_id"],
            "created_at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
            "content": content,
        }
        return envelope(
            svc,
            {
                "task_id": task_id,
                "status": "COMPLETED",
                "report_id": pack["report_id"],
                "download_url": f"/api/v1/tasks/{task_id}",
            },
        )

    @app.get("/api/v1/tasks/{task_id}")
    def get_task(task_id: str, download: bool = False):
        svc = get_service()
        task = tasks.get(task_id)
        if task is None:
            raise HTTPException(status_code=404, detail=f"unknown task_id {task_id}")
        if download:
            media = "text/markdown" if task["format"] == "markdown" else "text/html"
            return PlainTextResponse(task["content"], media_type=f"{media}; charset=utf-8")
        payload = {k: v for k, v in task.items() if k != "content"}
        return envelope(svc, payload)

    @app.exception_handler(HTTPException)
    async def http_exception_handler(request: Request, exc: HTTPException) -> JSONResponse:
        return JSONResponse(
            status_code=exc.status_code,
            content={
                "api_version": API_VERSION,
                "schema_version": SCHEMA_VERSION,
                "release_id": cfg.release_id,
                "generated_at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
                "error": {
                    "status": exc.status_code,
                    "detail": exc.detail,
                },
            },
        )

    return app


app = None


def get_app() -> FastAPI:
    global app
    if app is None:
        app = create_app()
    return app
