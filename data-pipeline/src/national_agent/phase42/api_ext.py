"""Additional frozen-API v1.0 endpoints: capabilities, dictionaries, map filter.

Registered by :func:`national_agent.phase42.api.create_app` so the routes live in
one place while keeping `api.py` readable.
"""
from __future__ import annotations

import polars as pl
from fastapi import FastAPI, HTTPException, Query, Request

from .api import API_VERSION, SCHEMA_VERSION, ProductService, envelope

CAPABILITIES = {
    "enabled": {
        "health": True,
        "ready": True,
        "data_versions": True,
        "capabilities": True,
        "dictionaries": True,
        "map": True,
        "map_aggregate": True,
        "statistics": True,
        "reports": True,
        "quality": True,
        "report_render": True,
    },
    "registered_not_enabled": {
        "full_text_search": False,
        "semantic_search": False,
        "natural_language_query": False,
        "incremental_crawl_update": False,
        "national_deep_report": False,
    },
    "export_task_owner": "backend",
    "note": "导出任务由业务后端持久化；数据服务保持只读。未启用能力仅登记，不返回虚构结果。",
}


def register(app: FastAPI, service: ProductService, check_release) -> None:
    def get_service() -> ProductService:
        try:
            return service.ensure()
        except Exception as exc:  # noqa: BLE001
            raise HTTPException(status_code=503, detail=str(exc)) from exc

    @app.get("/capabilities")
    @app.get("/api/v1/capabilities")
    def capabilities() -> dict:
        svc = get_service()
        return envelope(svc, CAPABILITIES)

    @app.get("/dictionaries/{kind}")
    @app.get("/api/v1/dictionaries/{kind}")
    def dictionaries(kind: str, request: Request) -> dict:
        check_release(request)
        svc = get_service()
        taxonomy = svc.store.taxonomy if svc.store else None
        if kind == "regions":
            values = sorted({r["reporting_region"] for r in svc.city_rows})
        elif kind == "provinces":
            values = sorted({r["reporting_province"] for r in svc.city_rows})
        elif kind == "cities":
            values = [
                {
                    "city_id": r["reporting_city_id"],
                    "city_name": r["reporting_city_name"],
                    "province": r["reporting_province"],
                    "region": r["reporting_region"],
                }
                for r in sorted(svc.city_rows, key=lambda x: x["reporting_city_id"])
            ]
        elif kind == "years":
            values = sorted({q.split("-")[0] for q in svc.store.cq["quarter_effective"].unique().to_list()})
        elif kind == "quarters":
            values = sorted(svc.store.cq["quarter_effective"].unique().to_list())
        elif kind == "topics":
            values = {
                "l1": [
                    {
                        "id": row["v3_topic_l1_id"],
                        "name": taxonomy.l1_name(row["v3_topic_l1_id"]) if taxonomy else None,
                        "messages": int(row["messages"]),
                    }
                    for row in sorted(svc.national_l1, key=lambda r: r["v3_topic_l1_id"])
                ],
                "l2": [
                    {
                        "id": row["v3_topic_l2_id"],
                        "name": taxonomy.l2_name(row["v3_topic_l2_id"]) if taxonomy else None,
                        "l1_id": row["v3_topic_l1_id"],
                        "messages": int(row["messages"]),
                        "low_support": bool(row.get("low_support")),
                    }
                    for row in sorted(svc.national_l2, key=lambda r: r["v3_topic_l2_id"])
                ],
            }
        elif kind == "ctypes":
            values = [
                {"id": row["v3_predicted_type"], "messages": int(row["messages"])}
                for row in svc.ctype_rows
            ]
        else:
            raise HTTPException(status_code=404, detail=f"unknown dictionary {kind}")
        return envelope(svc, {"kind": kind, "values": values})

    @app.get("/map/aggregate")
    @app.get("/api/v1/map/aggregate")
    def map_aggregate(
        request: Request,
        year: str | None = None,
        quarter: str | None = Query(None, pattern=r"^\d{4}-Q[1-4]$"),
        province: str | None = None,
        region: str | None = None,
        city_id: str | None = None,
        l1: str | None = None,
        l2: str | None = None,
        ctype: str | None = None,
        group_by: str = Query("city", pattern="^(national|province|city)$"),
        limit: int = Query(500, ge=1, le=5000),
    ) -> dict:
        check_release(request)
        svc = get_service()
        mapd = svc.cfg.output_path("map_dir")

        if l2 and ctype:
            table_path, joint = mapd / "city_quarter_l2_ctype.parquet", "l2_x_ctype"
        elif l1 and ctype:
            table_path, joint = mapd / "city_quarter_l1_ctype.parquet", "l1_x_ctype"
        elif l2:
            table_path, joint = mapd / "city_quarter_topic_l2.parquet", "l2"
        elif l1:
            table_path, joint = mapd / "city_quarter_topic_l1.parquet", "l1"
        elif ctype:
            table_path, joint = mapd / "city_quarter_ctype.parquet", "ctype"
        else:
            table_path, joint = mapd / "city_quarter_topic_l1.parquet", "none"
        if not table_path.exists():
            raise HTTPException(status_code=503, detail=f"missing product {table_path.name}")

        frame = pl.read_parquet(table_path)
        if quarter:
            frame = frame.filter(pl.col("quarter_effective") == quarter)
        elif year:
            frame = frame.filter(pl.col("quarter_effective").str.starts_with(f"{year}-"))
        if l1 and "v3_topic_l1_id" in frame.columns:
            frame = frame.filter(pl.col("v3_topic_l1_id") == l1)
        if l2 and "v3_topic_l2_id" in frame.columns:
            frame = frame.filter(pl.col("v3_topic_l2_id") == l2)
        if ctype and "v3_predicted_type" in frame.columns:
            frame = frame.filter(pl.col("v3_predicted_type") == ctype)

        city_meta = {r["reporting_city_id"]: r for r in svc.city_rows}
        if city_id:
            if city_id not in city_meta:
                raise HTTPException(status_code=404, detail=f"unknown city_id {city_id}")
            frame = frame.filter(pl.col("reporting_city_id") == city_id)
        elif province:
            keep = [cid for cid, r in city_meta.items() if r["reporting_province"] == province]
            frame = frame.filter(pl.col("reporting_city_id").is_in(keep))
        elif region:
            keep = [cid for cid, r in city_meta.items() if r["reporting_region"] == region]
            frame = frame.filter(pl.col("reporting_city_id").is_in(keep))

        if frame.height == 0:
            return envelope(
                svc,
                {"rows": [], "joint": joint},
                pagination={"total": 0, "limit": limit, "offset": 0},
                limitations=["所选组合没有真实数据；不做边际推断。"],
            )

        if group_by == "city":
            grouped = (
                frame.group_by("reporting_city_id")
                .agg(pl.col("messages").sum().alias("messages"))
                .sort("messages", descending=True)
                .head(limit)
            )
            rows = []
            for row in grouped.to_dicts():
                meta = city_meta.get(row["reporting_city_id"], {})
                rows.append(
                    {
                        "city_id": row["reporting_city_id"],
                        "city_name": meta.get("reporting_city_name"),
                        "province": meta.get("reporting_province"),
                        "region": meta.get("reporting_region"),
                        "messages": int(row["messages"]),
                    }
                )
        elif group_by == "province":
            mapping = {cid: r["reporting_province"] for cid, r in city_meta.items()}
            tmp = frame.with_columns(
                pl.col("reporting_city_id").replace_strict(mapping, default="未知").alias("province")
            )
            rows = (
                tmp.group_by("province")
                .agg(pl.col("messages").sum())
                .sort("messages", descending=True)
                .to_dicts()
            )
        else:
            rows = [{"messages": int(frame["messages"].sum())}]

        quarters = sorted(frame["quarter_effective"].unique().to_list())
        denom = int(
            svc.store.cq.filter(pl.col("quarter_effective").is_in(quarters))["topic_ok_rows"].sum()
        )
        return envelope(
            svc,
            {
                "rows": rows,
                "joint": joint,
                "filters": {
                    "year": year,
                    "quarter": quarter,
                    "province": province,
                    "region": region,
                    "city_id": city_id,
                    "l1": l1,
                    "l2": l2,
                    "ctype": ctype,
                    "group_by": group_by,
                },
            },
            denominators={"topic_ok_rows": denom},
            coverage={"quarters": quarters[:24], "quarter_count": len(quarters)},
            limitations=[
                "仅返回真实预聚合维度可支持的组合；不做边际分布推断。",
                "未知与未确认归属地域单列，未并入任何城市。",
            ],
        )
