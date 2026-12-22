from __future__ import annotations

import csv
import json
import os
from pathlib import Path
from types import SimpleNamespace

import pytest
from fastapi import FastAPI, HTTPException, Request
from fastapi.responses import JSONResponse
from fastapi.testclient import TestClient

from national_agent.phase42 import phase9_api

FACTPACK_DEFAULT = Path(__file__).resolve().parents[3] / "03_report" / "national_report_v9_official" / "NATIONAL_REPORT_FACTPACK_V1.json"
ARTIFACTS_DEFAULT = Path(__file__).resolve().parents[3] / "03_report" / "national_report_v9_artifacts"
MASTER_DEFAULT = Path(__file__).resolve().parents[3] / "02_city_profile" / "final_master" / "CITY_PROFILE_289_SIX_DIM_MASTER_V1.csv"


@pytest.fixture(scope="module")
def real_client():
    fp_p = Path(os.getenv("RADS_TEST_P9_FACTPACK", str(FACTPACK_DEFAULT)))
    m_p = Path(os.getenv("RADS_TEST_P9_MASTER", str(MASTER_DEFAULT)))
    art_p = Path(os.getenv("RADS_TEST_P9_ARTIFACTS", str(ARTIFACTS_DEFAULT)))
    if not fp_p.is_file() or not m_p.is_file():
        pytest.skip("official factpack or master CSV not present")
    os.environ["RADS_PHASE9_FACTPACK"] = str(fp_p)
    os.environ["RADS_CITY_PROFILE"] = str(m_p)
    os.environ["RADS_PHASE9_ARTIFACTS_DIR"] = str(art_p)
    rules_p = m_p.resolve().parent / "city_profile_rules.json"
    if rules_p.is_file():
        os.environ["RADS_PHASE9_CITY_RULES_JSON"] = str(rules_p)
    phase9_api._read_master_cached.cache_clear()
    phase9_api._read_json_cached.cache_clear()
    phase9_api._render_report_cached.cache_clear()

    app = FastAPI()

    @app.exception_handler(HTTPException)
    async def http_exc(request: Request, exc: HTTPException):
        return JSONResponse(status_code=exc.status_code, content={"error": {"detail": exc.detail}})

    cfg = SimpleNamespace(
        release_id="rads-product-8.3.0-candidate", statistics_version="real-test",
        taxonomy_version="rads-taxonomy-v0.2-l2-confirmed",
        raw={"release": {"approval_status": "INTERNAL_TEST", "manual_validation": "PENDING"}},
    )
    svc = SimpleNamespace(ensure=lambda: SimpleNamespace(cfg=cfg))
    phase9_api.register_phase9(app, svc, lambda request: None)
    with TestClient(app, raise_server_exceptions=True) as c:
        yield c


def test_real_report_all_periods_via_api(real_client):
    fp = json.loads(Path(os.environ["RADS_PHASE9_FACTPACK"]).read_text(encoding="utf-8"))
    r0 = real_client.get("/api/v1/reports/national-v9")
    assert r0.status_code == 200, r0.text
    d0 = r0.json()["data"]
    assert d0["factpack_sha256"] == fp["factpack_sha256"]
    assert d0["city_master_version"] == fp["city_master_version"]
    assert 4000 <= d0["han_char_count"] <= 5000
    assert d0["paid_api_used"] is False
    assert len(d0["blocks"]) > 30
    kinds = {b.get("chart", {}).get("kind") for b in d0["blocks"] if b.get("type") == "chart"}
    assert {"stacked_barh", "line", "grouped_bar", "heatmap", "barh"} <= kinds

    for p in fp["available_periods"]:
        rp = real_client.get("/api/v1/reports/national-v9", params={"period": p})
        assert rp.status_code == 200, f"{p}: {rp.text[:200]}"
        dp = rp.json()["data"]
        assert dp["period"] == p and 4000 <= dp["han_char_count"] <= 5000

    assert real_client.get("/api/v1/reports/national-v9", params={"period": "2099-ALL"}).status_code == 404

    md = real_client.get("/api/v1/reports/national-v9/export", params={"period": d0["period"], "format": "markdown"})
    assert md.status_code == 200 and md.content.decode("utf-8").startswith("#")
    html = real_client.get("/api/v1/reports/national-v9/export", params={"period": d0["period"], "format": "html"})
    assert html.status_code == 200 and html.content.startswith(b"<!DOCTYPE html>")
    fj = real_client.get("/api/v1/reports/national-v9/export", params={"format": "json"})
    assert fj.status_code == 200 and json.loads(fj.content)["factpack_sha256"] == fp["factpack_sha256"]


def test_real_city_profile_endpoints_and_consistency(real_client):
    ov = real_client.get("/api/v1/city-profile/overview")
    assert ov.status_code == 200, ov.text
    ovd = ov.json()["data"]
    assert ovd["total_cities"] == 289
    assert len(ovd["dimensions"]) == 6
    fp = json.loads(Path(os.environ["RADS_PHASE9_FACTPACK"]).read_text(encoding="utf-8"))
    assert ovd["master_version"] == fp["city_master_version"]

    rc = real_client.get("/api/v1/city-profile/cities", params={"limit": 500})
    assert rc.status_code == 200
    items = rc.json()["data"]["items"]
    assert len(items) == 289
    reg_counts = {}
    for it in items:
        reg_counts[it["region_official"]] = reg_counts.get(it["region_official"], 0) + 1
        for k in ("city_size_pop_wan", "gdp_per_capita_yuan", "urban_income_yuan", "population_m_pct"):
            assert it[k] is None or isinstance(it[k], (int, float))
    assert reg_counts == {"东部": 80, "中部": 66, "西部": 116, "东北": 27}

    st = real_client.get("/api/v1/city-profile/structure")
    assert st.status_code == 200, st.text
    std = st.json()["data"]
    assert len(std["dimensions"]) == 6
    for dim in std["dimensions"]:
        assert len(dim["l1_ids"]) == len(dim["l1_names"]) > 0
        assert dim["groups"], f"no groups for {dim['key']}"
        for g in dim["groups"]:
            assert len(g["l1_shares_pooled_pct"]) == len(dim["l1_ids"])
            assert g["l1_shares_city_equal_pct"]
    assert std["resource_comparison"]["resource_group"]["top_l1"]
    assert len(std["l1_overall_top10"]) == 10


def test_real_prebuilt_binary_artifacts_served_when_present(real_client):
    art = Path(os.environ["RADS_PHASE9_ARTIFACTS_DIR"])
    per_manifest = art / "2025-ALL" / "ARTIFACT_MANIFEST.json"
    if not per_manifest.is_file():
        pytest.skip("offline prebuilt artifacts not generated yet")
    for fmt, magic in (("pdf", b"%PDF"), ("docx", b"PK"), ("xlsx", b"PK")):
        r = real_client.get("/api/v1/reports/national-v9/export", params={"period": "2025-ALL", "format": fmt})
        assert r.status_code == 200, f"{fmt}: {r.status_code} {r.text[:200]}"
        assert r.content.startswith(magic)
        assert "filename*=UTF-8''" in r.headers["content-disposition"]
    # Non-built period with no manifest must return 404 (never fake file)
    r_missing = real_client.get("/api/v1/reports/national-v9/export", params={"period": "2099-ALL", "format": "pdf"})
    assert r_missing.status_code == 404
