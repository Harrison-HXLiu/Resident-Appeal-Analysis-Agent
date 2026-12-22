"""Gate D9: read-only research search API backed by PostgreSQL.

Additive endpoints; the frozen 40-path v1.0 surface is unchanged. All queries are
parameterised, bounded and return only masked snippets and opaque record keys.

If PostgreSQL is not configured the endpoints report 503 rather than faking data.
"""
from __future__ import annotations

import os
import re
import time
from dataclasses import dataclass
from typing import Any

from fastapi import FastAPI, HTTPException, Query, Request

from .api import API_VERSION, SCHEMA_VERSION, ProductService, envelope

MAX_LIMIT = 50
DEFAULT_LIMIT = 10
STATEMENT_TIMEOUT_MS = 15000
MAX_STRUCTURED_OFFSET = 1_000_000
MAX_FULLTEXT_WINDOW = 4000

IDENTIFIER = re.compile(r"^[A-Za-z0-9_\-一-鿿]{1,64}$")
TABLE_PART = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")


def _table_ref(env_name: str, default: str) -> str:
    value = (os.getenv(env_name) or default).strip()
    parts = value.split(".")
    if not all(TABLE_PART.match(p) for p in parts):
        raise HTTPException(status_code=503, detail=f"invalid search table config {env_name}")
    return ".".join(parts)


def _search_tables() -> dict[str, str]:
    return {
        "identity": _table_ref("RADS_SEARCH_IDENTITY_TABLE", "rads_research.research_identity"),
        "labels": _table_ref("RADS_SEARCH_LABELS_TABLE", "rads_research.research_identity_labels_phase83"),
        "index": _table_ref("RADS_SEARCH_INDEX_TABLE", "rads_search.search_document_index_phase83"),
        "document": _table_ref("RADS_SEARCH_DOCUMENT_TABLE", "rads_search.search_document"),
        "coverage": _table_ref("RADS_SEARCH_COVERAGE_TABLE", "rads_search.search_coverage_phase83"),
    }

SEARCH_SCHEMA = {
    "fields": [
        {"name": "record_key", "type": "string", "note": "opaque research key; not a resident identity"},
        {"name": "reporting_city_id", "type": "string"},
        {"name": "quarter_effective", "type": "string", "format": "YYYY-Q[1-4]"},
        {"name": "v3_topic_l1_id", "type": "string"},
        {"name": "v3_topic_l2_id", "type": "string"},
        {"name": "predicted_ctype", "type": "string"},
        {"name": "snippet", "type": "string", "note": "masked title/content excerpt, capped"},
        {"name": "rank", "type": "number"},
    ],
    "modes": ["structured", "fulltext", "hybrid"],
    "limits": {"default": DEFAULT_LIMIT, "max": MAX_LIMIT},
}


def _dsn() -> str | None:
    return os.getenv("RADS_RESEARCH_DSN")


@dataclass
class SearchBackend:
    dsn: str

    def connect(self):
        import psycopg  # type: ignore

        conn = psycopg.connect(self.dsn, autocommit=True)
        with conn.cursor() as cur:
            cur.execute("SELECT set_config('statement_timeout', %s, false)", (str(STATEMENT_TIMEOUT_MS),))
        return conn


def _check_identifier(name: str, value: str) -> str:
    if not IDENTIFIER.match(value):
        raise HTTPException(status_code=422, detail=f"invalid {name}")
    return value


_COVERAGE_TTL = 300.0
_coverage_cache: dict = {"at": 0.0, "value": None}


def register_search(app: FastAPI, service: ProductService, check_release) -> None:
    def get_service() -> ProductService:
        try:
            return service.ensure()
        except Exception as exc:  # noqa: BLE001
            raise HTTPException(status_code=503, detail="data products not ready") from exc

    def backend() -> SearchBackend:
        dsn = _dsn()
        if not dsn:
            raise HTTPException(
                status_code=503,
                detail="research search backend not configured (RADS_RESEARCH_DSN unset)",
            )
        return SearchBackend(dsn)

    def coverage() -> dict:
        now = time.time()
        if _coverage_cache["value"] is not None and now - _coverage_cache["at"] < _COVERAGE_TTL:
            return _coverage_cache["value"]
        dsn = _dsn()
        if not dsn:
            return {"status": "NOT_CONFIGURED"}
        try:
            with backend().connect() as conn, conn.cursor() as cur:
                cur.execute(
                    "SELECT search_documents, documents_with_tsv, research_eligible_rows, statistical_eligible_rows"
                    f" FROM {_search_tables()['coverage']} WHERE id = 1"
                )
                row = cur.fetchone()
            if not row:
                raise ValueError("coverage stats row missing")
            docs, with_tsv, eligible, statistical = [int(x) for x in row]
            value = {
                "status": "READY",
                "search_documents": int(docs),
                "documents_with_tsv": int(with_tsv),
                "research_eligible_rows": int(eligible),
                "statistical_eligible_rows": int(statistical),
                "coverage_of_eligible": round(docs / eligible, 6) if eligible else None,
                "coverage_of_statistical": round(docs / statistical, 6) if statistical else None,
                "coverage_definitions": {
                    "coverage_of_eligible": "indexed / search-eligible corpus (statistics_eligible AND privacy ok AND quality ok)",
                    "coverage_of_statistical": "indexed / all statistics-eligible identities",
                },
                "tokenizer": "jieba pre-segmentation + to_tsvector('simple')",
                "semantic": "SEMANTIC_SEARCH_NOT_READY",
                "semantic_note": "联合检索仅是结构化条件与关键词全文的联合过滤，不是向量语义检索；全国向量语料与索引尚未建设。",
                "cached_at_utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
                "cache_ttl_seconds": int(_COVERAGE_TTL),
            }
            _coverage_cache["value"] = value
            _coverage_cache["at"] = now
            return value
        except Exception:  # noqa: BLE001
            return {"status": "UNAVAILABLE"}

    @app.get("/search/capabilities")
    @app.get("/api/v1/search/capabilities")
    def search_capabilities() -> dict:
        svc = get_service()
        cov = coverage()
        return envelope(
            svc,
            {
                "structured": True,
                "fulltext": cov.get("status") == "READY",
                "hybrid": cov.get("status") == "READY",
                "semantic": "NOT_READY",
                "coverage": cov,
                "note": "只有真实可用的能力才置为 true；语义检索未建设（SEMANTIC_SEARCH_NOT_READY），hybrid 仅为结构化过滤与关键词全文检索的联合。",
            },
        )

    @app.get("/search/schema")
    @app.get("/api/v1/search/schema")
    def search_schema() -> dict:
        svc = get_service()
        return envelope(svc, SEARCH_SCHEMA)

    def coverage_limitation(cov: dict | None = None) -> str:
        c = cov if cov is not None else coverage()
        if c.get("status") == "READY" and isinstance(c.get("coverage_of_eligible"), (int, float)):
            pct = f"{c['coverage_of_eligible'] * 100:.2f}%"
            missing = max(0, int(c.get("research_eligible_rows") or 0) - int(c.get("search_documents") or 0))
            return f"全文检索覆盖检索准入语料的 {pct}；掩码后不足长度阈值或清洗后无有效词项的 {missing:,} 条记录未进入全文索引，可通过结构化筛选查询。"
        return "全文索引覆盖统计暂未就绪；结构化筛选基于统计可用记录。"

    @app.get("/search/coverage")
    @app.get("/api/v1/search/coverage")
    def search_coverage() -> dict:
        svc = get_service()
        cov = coverage()
        return envelope(svc, cov, limitations=[coverage_limitation(cov)])

    @app.post("/search/query")
    @app.post("/api/v1/search/query")
    async def search_query(request: Request) -> dict:
        check_release(request)
        svc = get_service()
        try:
            body: dict[str, Any] = await request.json()
        except Exception:  # noqa: BLE001
            raise HTTPException(status_code=422, detail="invalid JSON body") from None

        mode = str(body.get("mode", "structured"))
        if mode not in ("structured", "fulltext", "hybrid"):
            raise HTTPException(status_code=422, detail="mode must be structured|fulltext|hybrid")
        try:
            limit = int(body.get("limit", DEFAULT_LIMIT))
            offset = int(body.get("offset", 0))
        except (TypeError, ValueError):
            raise HTTPException(status_code=422, detail="limit and offset must be integers") from None
        if limit < 1 or limit > MAX_LIMIT:
            raise HTTPException(status_code=422, detail=f"limit must be 1..{MAX_LIMIT}")
        if offset < 0:
            raise HTTPException(status_code=422, detail="offset must be >= 0")
        if mode == "structured" and offset > MAX_STRUCTURED_OFFSET:
            raise HTTPException(status_code=422, detail=f"structured offset must be <= {MAX_STRUCTURED_OFFSET}")
        keyword = (body.get("keyword") or "").strip()
        filters = body.get("filters") or {}

        city = filters.get("reporting_city_id")
        quarter = filters.get("quarter_effective")
        l1 = filters.get("v3_topic_l1_id")
        l2 = filters.get("v3_topic_l2_id")
        ctype = filters.get("predicted_ctype")
        for name, value in (
            ("reporting_city_id", city),
            ("v3_topic_l1_id", l1),
            ("v3_topic_l2_id", l2),
            ("predicted_ctype", ctype),
        ):
            if value:
                _check_identifier(name, str(value))
        if quarter and not re.match(r"^\d{4}-Q[1-4]$", str(quarter)):
            raise HTTPException(status_code=422, detail="invalid quarter")
        if l1 and l2:
            parent = svc.store.taxonomy.l2_parent(str(l2)) if svc.store else None
            if parent is None:
                raise HTTPException(status_code=422, detail=f"unknown l2 {l2}")
            if parent != l1:
                raise HTTPException(
                    status_code=422,
                    detail=f"l2 {l2} does not belong to l1 {l1}",
                )

        if mode in ("fulltext", "hybrid") and not keyword:
            raise HTTPException(status_code=422, detail="keyword is required for fulltext/hybrid")

        be = backend()
        tables = _search_tables()
        try:
            with be.connect() as conn, conn.cursor() as cur:
                if mode == "structured":
                    where = ["r.statistics_eligible = true"]
                    params: list[Any] = []
                    if city:
                        where.append("r.reporting_city_id = %s")
                        params.append(city)
                    if quarter:
                        where.append("r.quarter_effective = %s")
                        params.append(quarter)
                    if l1:
                        where.append("l.v3_topic_l1_id = %s")
                        params.append(l1)
                    if l2:
                        where.append("l.v3_topic_l2_id = %s")
                        params.append(l2)
                    if ctype:
                        where.append("r.predicted_ctype = %s")
                        params.append(ctype)
                    join_sql = (f" FROM {tables['identity']} r"
                                f" JOIN {tables['labels']} l ON l.message_id = r.message_id"
                                " WHERE " + " AND ".join(where))
                    sql = (
                        "SELECT r.record_key, r.reporting_city_id, r.quarter_effective,"
                        " l.v3_topic_l1_id, l.v3_topic_l2_id, r.predicted_ctype, 0.0 AS rank"
                        + join_sql +
                        " ORDER BY r.message_id LIMIT %s OFFSET %s"
                    )
                    cur.execute(sql, params + [limit, offset])
                else:
                    where = ["i.tsv @@ to_tsquery('simple', %s)"]
                    params = [keyword.replace(" ", " & ")]
                    if city:
                        where.append("i.reporting_city_id = %s")
                        params.append(city)
                    if quarter:
                        where.append("i.quarter_effective = %s")
                        params.append(quarter)
                    if l1:
                        where.append("i.v3_topic_l1_id = %s")
                        params.append(l1)
                    if l2:
                        where.append("i.v3_topic_l2_id = %s")
                        params.append(l2)
                    if ctype:
                        where.append("i.predicted_ctype = %s")
                        params.append(ctype)
                    # Two-phase ranking keeps latency bounded on very common
                    # terms: let the GIN index pick a candidate window first
                    # (fast bitmap scan), then compute ts_rank only inside it.
                    if offset + limit > MAX_FULLTEXT_WINDOW:
                        raise HTTPException(
                            status_code=422,
                            detail=f"全文检索使用固定 {MAX_FULLTEXT_WINDOW} 条有界排序候选窗口，offset + limit 不能超过窗口大小；请缩小城市、季度或主题筛选范围后查询。",
                        )
                    window = MAX_FULLTEXT_WINDOW
                    sql = (
                        "WITH cand AS ("
                        " SELECT i.message_id, i.reporting_city_id, i.quarter_effective,"
                        " i.v3_topic_l1_id, i.v3_topic_l2_id, i.predicted_ctype, i.tsv"
                        f" FROM {tables['index']} i"
                        " WHERE " + " AND ".join(where) +
                        f" LIMIT %s),"
                        " ranked AS ("
                        " SELECT c.*, ts_rank(c.tsv, to_tsquery('simple', %s)) AS rank"
                        " FROM cand c ORDER BY rank DESC, c.message_id LIMIT %s OFFSET %s)"
                        " SELECT r.message_id, r.reporting_city_id, r.quarter_effective,"
                        " r.v3_topic_l1_id, r.v3_topic_l2_id, r.predicted_ctype,"
                        " left(d.title_masked, 80) AS title, left(d.content_masked, 120) AS content, r.rank"
                        f" FROM ranked r JOIN {tables['document']} d USING (message_id)"
                        " ORDER BY r.rank DESC, r.message_id"
                    )
                    term = keyword.replace(" ", " & ")
                    sql_params = [term] + params[1:] + [window, term, limit, offset]
                    cur.execute(sql, sql_params)
                rows = cur.fetchall()

                # count for the same structured filter set
                if mode == "structured":
                    cur.execute(
                        "SELECT count(*)" + join_sql,
                        params,
                    )
                    total = int(cur.fetchone()[0])
                else:
                    total = None
        except HTTPException:
            raise
        except Exception:  # noqa: BLE001
            import logging

            logging.getLogger("rads.search").exception("search query failed")
            raise HTTPException(status_code=503, detail="search backend unavailable") from None

        results = []
        for row in rows:
            if mode == "structured":
                results.append(
                    {
                        "record_key": row[0],
                        "reporting_city_id": row[1],
                        "quarter_effective": row[2],
                        "v3_topic_l1_id": row[3],
                        "v3_topic_l2_id": row[4],
                        "predicted_ctype": row[5],
                        "snippet": None,
                        "rank": 0.0,
                    }
                )
            else:
                results.append(
                    {
                        "record_key": row[0],
                        "message_id": row[0],
                        "reporting_city_id": row[1],
                        "quarter_effective": row[2],
                        "v3_topic_l1_id": row[3],
                        "v3_topic_l2_id": row[4],
                        "predicted_ctype": row[5],
                        "snippet": ((row[6] or "") + " " + (row[7] or "")).strip()[:160],
                        "rank": float(row[8]),
                    }
                )

        cov = coverage()
        has_more = (offset + len(results) < total) if total is not None else (len(results) == limit and (offset + limit) < MAX_FULLTEXT_WINDOW)
        return envelope(
            svc,
            {
                "mode": mode,
                "keyword": keyword or None,
                "filters": filters,
                "results": results,
                "total": total,
            },
            pagination={"total": total, "limit": limit, "offset": offset, "has_more": has_more},
            coverage=cov,
            limitations=[
                "仅返回脱敏摘要，不返回原始未脱敏全文，不提供个人身份查询。",
                coverage_limitation(cov),
            ] + (["全文检索采用固定有界候选窗口内排序，超出窗口或需深度翻页时请增加筛选条件。"] if mode != "structured" else []),
        )
