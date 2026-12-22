from __future__ import annotations

import csv
import hashlib
import json
from pathlib import Path
from types import SimpleNamespace

import pytest
from fastapi import FastAPI, HTTPException, Request
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse
from fastapi.testclient import TestClient

from national_agent.phase42 import phase9_api
from national_agent.phase42.report_v9.grouping import assign_groups_for_cities


def _make_rows() -> list[dict]:
    out = []
    provs = ["北京市", "山东省", "河南省", "四川省", "辽宁省", "江苏省", "广东省", "陕西省"]
    regs = ["东部", "东部", "中部", "西部", "东北", "东部", "东部", "西部"]
    for i in range(12):
        r = {
            "reporting_city_id": f"{110000 + i * 100:06d}",
            "city_name": f"测试城市{i:02d}",
            "province": provs[i % len(provs)],
            "region_official": regs[i % len(regs)],
            "city_size_pop_wan": "" if i == 11 else str(40 + i * 70),
            "city_size_caliber": "MOHURD2022表2-2代理口径",
            "gdp_per_capita_yuan": "" if i == 10 else str(50000 + i * 12000),
            "gdp_per_capita_year": "" if i == 10 else ("2024" if i % 2 == 0 else "2023"),
            "gdp_per_capita_basis": "" if i == 10 else ("official_published" if i % 3 else "derived_same_year_official"),
            "urban_income_yuan": "" if i == 9 else str(38000 + i * 4000),
            "urban_income_year": "" if i == 9 else "2024",
            "second_industry_share": "" if i == 8 else str(18 + (i * 4) % 45),
            "industry_share_year": "" if i == 8 else "2024",
            "resource_city_2013": "YES" if i in (2, 5) else "NOT_IN_2013_LIST",
            "resource_city_type_2013": "地级市" if i in (2, 5) else "",
            "pop_struct_perm_wan": "" if i >= 6 else "500.0",
            "pop_struct_reg_wan": "" if i >= 6 else ("400.0" if i < 3 else "510.0"),
            "pop_struct_year": "" if i >= 6 else "2024",
        }
        out.append(r)
    assigned, meta = assign_groups_for_cities(out)
    for r in assigned:
        if not r.get("resource_city_label"):
            r["resource_city_label"] = "是" if r.get("resource_city_2013") == "YES" else "否（未列入2013名单）"
        r["master_version"] = "city-master-test-v1"
    return assigned, meta


def _make_factpack() -> dict:
    groups = []
    for g, c, n in (("组A", 2, 100), ("组B", 3, 200)):
        groups.append({
            "group": g, "cities": c, "topic_ok_rows": n,
            "share_of_all_classified_pct": round(n / 300 * 100, 4),
            "l1_shares_pooled_pct": [60.0, 40.0],
            "l1_shares_city_equal_pct": [58.0, 42.0],
            "top_l2": [{"l2_id": "T01", "l2_name": "物业服务", "count": 30, "share_in_group_pct": 30.0}],
        })
    dims = []
    for k in ("city_size", "economic", "income", "industry", "population", "region"):
        dims.append({
            "key": k, "label": phase9_api.DIM_LABELS[k],
            "definition": f"{k}定义", "formula": f"{k}公式", "classification_text": f"{k}分类标准",
            "cutpoints": {"cut1": 1.0}, "sample_cities": 5, "missing_cities": 7,
            "missing_share_of_cities_pct": 58.33, "year_distribution": {"2024": 5},
            "l1_ids": ["L01", "L02"], "l1_names": ["领域甲", "领域乙"], "groups": groups,
        })
    six = {
        "denominator_rule": "组内有效分类留言为分母", "weighting_note": "并列城市等权参考",
        "master_cities_total": 12, "total_classified": 300,
        "dimensions": dims,
        "resource_comparison": {
            "resource_group": {"label": "资源型城市", "cities": 2, "top_l1": [{"l1_id": "L01", "l1_name": "领域甲", "count": 40, "share_pct": 50.0}], "focus_l2": []},
            "non_resource_group": {"label": "非资源型城市", "cities": 10, "top_l1": [{"l1_id": "L02", "l1_name": "领域乙", "count": 80, "share_pct": 30.0}], "focus_l2": []},
        },
        "l1_overall_top10": [{"l1_id": "L01", "l1_name": "领域甲", "count": 170, "share_pct": 56.67}],
    }
    return {
        "schema": "test-fp", "release_id": "rads-product-8.3.0-candidate",
        "taxonomy_version": "rads-taxonomy-v0.2-l2-confirmed",
        "default_period": "2025-ALL", "available_periods": ["2025-ALL", "2025-H1"],
        "by_period": {"2025-ALL": {"period_label": "2025年全年", "six_dim_structure": six},
                      "2025-H1": {"period_label": "2025年上半年", "six_dim_structure": six}},
    }


def _fake_report(fp_path_s: str, fp_mtime_ns: int, fp_sha: str, period: str, tax_s) -> dict:
    fp = json.loads(Path(fp_path_s).read_text(encoding="utf-8"))
    return {
        "schema": "rads-phase9-national-report-v1",
        "report_id": hashlib.sha256(f"{period}-test".encode()).hexdigest()[:32],
        "template_version": "national-report-v9.0.0-test",
        "period": period, "period_label": f"{period}标签", "title": f"{period}全国居民政策诉求研究报告",
        "release_id": fp["release_id"], "taxonomy_version": fp["taxonomy_version"],
        "generated_at": "2026-12-22T00:00:00Z", "factpack_sha256": phase9_api._factpack_hash(fp),
        "han_char_count": 4321, "non_space_char_count": 5100, "paid_api_used": False,
        "blocks": [
            {"type": "h1", "text": f"{period}全国居民政策诉求研究报告"},
            {"type": "p", "text": "真实统计段落内容。"},
        ],
        "available_periods": fp["available_periods"], "downloads": {},
    }


@pytest.fixture()
def client(tmp_path, monkeypatch):
    rows, meta = _make_rows()
    fields = sorted({k for r in rows for k in r.keys()})
    master_csv = tmp_path / "master.csv"
    with master_csv.open("w", encoding="utf-8-sig", newline="") as f:
        w = csv.DictWriter(f, fieldnames=fields, extrasaction="ignore")
        w.writeheader()
        w.writerows(rows)
    (tmp_path / "city_profile_rules.json").write_text(json.dumps(meta, ensure_ascii=False), encoding="utf-8")

    fp = _make_factpack()
    fp["factpack_sha256"] = phase9_api._factpack_hash(fp)
    fp_file = tmp_path / "factpack.json"
    fp_file.write_text(json.dumps(fp, ensure_ascii=False), encoding="utf-8")

    art_dir = tmp_path / "artifacts"
    per_dir = art_dir / "2025-ALL"
    per_dir.mkdir(parents=True)
    pdf_bytes = b"%PDF-1.4\n" + b"0" * 600
    (per_dir / "report_2025.pdf").write_bytes(pdf_bytes)
    manifest = {
        "factpack_sha256": fp["factpack_sha256"],
        "files": {
            "pdf": {"path": "report_2025.pdf", "sha256": hashlib.sha256(pdf_bytes).hexdigest()},
        },
    }
    (per_dir / "ARTIFACT_MANIFEST.json").write_text(json.dumps(manifest, ensure_ascii=False), encoding="utf-8")

    monkeypatch.setenv("RADS_CITY_PROFILE", str(master_csv))
    monkeypatch.setenv("RADS_PHASE9_FACTPACK", str(fp_file))
    monkeypatch.setenv("RADS_PHASE9_ARTIFACTS_DIR", str(art_dir))
    monkeypatch.setattr(phase9_api, "_render_report_cached", _fake_report)
    from national_agent.phase42.report_v9 import exporters
    monkeypatch.setattr(exporters, "render_markdown", lambda rep: "# 报告标题\n\n正文\n")
    monkeypatch.setattr(exporters, "render_html", lambda rep: "<html><body><h1>报告标题</h1></body></html>")

    app = FastAPI()

    @app.exception_handler(HTTPException)
    async def http_exc(request: Request, exc: HTTPException):
        return JSONResponse(status_code=exc.status_code, content={"error": {"code": exc.status_code, "detail": exc.detail}})

    cfg = SimpleNamespace(
        release_id="rads-product-8.3.0-candidate",
        statistics_version="test-stat-v1",
        taxonomy_version="rads-taxonomy-v0.2-l2-confirmed",
        raw={"release": {"approval_status": "INTERNAL_TEST", "manual_validation": "PENDING"}},
    )
    svc = SimpleNamespace(ensure=lambda: SimpleNamespace(cfg=cfg))
    phase9_api.register_phase9(app, svc, lambda request: None)
    with TestClient(app, raise_server_exceptions=False) as c:
        c._test_dirs = (tmp_path, per_dir, pdf_bytes)  # type: ignore[attr-defined]
        yield c


def test_report_json_contract_and_errors(client):
    r = client.get("/api/v1/reports/national-v9")
    assert r.status_code == 200, r.text
    body = r.json()
    assert body["data"]["period"] == "2025-ALL"
    assert body["data"]["paid_api_used"] is False
    assert body["data"]["han_char_count"] == 4321
    assert body["data"]["available_periods"] == ["2025-ALL", "2025-H1"]
    assert "format=pdf" in body["data"]["downloads"]["pdf"]
    assert body["data"]["downloads"]["factpack"].endswith("format=json")

    assert client.get("/api/v1/reports/national-v9", params={"period": "2099-ALL"}).status_code == 404
    assert client.get("/api/v1/reports/national-v9/export", params={"format": "exe"}).status_code == 422


def test_export_text_and_binary_and_negative_cases(client):
    tmp_path, per_dir, pdf_bytes = client._test_dirs

    r_md = client.get("/api/v1/reports/national-v9/export", params={"format": "markdown"})
    assert r_md.status_code == 200
    assert r_md.headers["content-type"].startswith("text/markdown")
    assert "filename*=UTF-8''" in r_md.headers["content-disposition"]
    assert "\r" not in r_md.headers["content-disposition"] and "\n" not in r_md.headers["content-disposition"]
    assert r_md.content.decode("utf-8").startswith("# ")

    r_html = client.get("/api/v1/reports/national-v9/export", params={"format": "html"})
    assert r_html.status_code == 200 and r_html.headers["content-type"].startswith("text/html")

    r_json = client.get("/api/v1/reports/national-v9/export", params={"format": "json"})
    assert r_json.status_code == 200 and r_json.headers["content-type"].startswith("application/json")
    assert json.loads(r_json.content)["by_period"]["2025-ALL"]["period_label"] == "2025年全年"

    r_pdf = client.get("/api/v1/reports/national-v9/export", params={"format": "pdf"})
    assert r_pdf.status_code == 200
    assert r_pdf.headers["content-type"] == "application/pdf"
    assert r_pdf.content == pdf_bytes and r_pdf.content.startswith(b"%PDF")

    assert client.get("/api/v1/reports/national-v9/export", params={"format": "docx"}).status_code == 404

    manifest_path = per_dir / "ARTIFACT_MANIFEST.json"
    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    manifest["factpack_sha256"] = "0" * 64
    manifest_path.write_text(json.dumps(manifest), encoding="utf-8")
    r_stale = client.get("/api/v1/reports/national-v9/export", params={"format": "pdf"})
    assert r_stale.status_code == 409, r_stale.text

    bad_pdf = b"GARBAGE_NOT_PDF_" + b"x" * 200
    (per_dir / "report_2025.pdf").write_bytes(bad_pdf)
    manifest["factpack_sha256"] = phase9_api._factpack_hash(_make_factpack())
    fp_on_disk = json.loads((tmp_path / "factpack.json").read_text(encoding="utf-8"))
    manifest["factpack_sha256"] = phase9_api._factpack_hash(fp_on_disk)
    manifest["files"]["pdf"]["sha256"] = hashlib.sha256(bad_pdf).hexdigest()
    manifest_path.write_text(json.dumps(manifest), encoding="utf-8")
    assert client.get("/api/v1/reports/national-v9/export", params={"format": "pdf"}).status_code == 503


def test_missing_files_503_without_path_leak(client, tmp_path, monkeypatch):
    secret_dir = tmp_path / "secret_inner_path_xyz"
    monkeypatch.setenv("RADS_PHASE9_FACTPACK", str(secret_dir / "missing_factpack.json"))
    r = client.get("/api/v1/reports/national-v9")
    assert r.status_code == 503
    assert "secret_inner_path_xyz" not in r.text
    assert str(tmp_path) not in r.text

    monkeypatch.setenv("RADS_CITY_PROFILE", str(secret_dir / "missing_master.csv"))
    r2 = client.get("/api/v1/city-profile/overview")
    assert r2.status_code == 503
    assert str(tmp_path) not in r2.text


def test_city_profile_overview_cities_and_structure(client):
    ov = client.get("/api/v1/city-profile/overview")
    assert ov.status_code == 200, ov.text
    d = ov.json()["data"]
    assert d["total_cities"] == 12
    assert [x["key"] for x in d["dimensions"]] == ["city_size", "economic", "income", "industry", "population", "region"]
    for dim in d["dimensions"]:
        assert dim["definition"] and dim["formula"] and dim["classification_text"]
        assert dim["coverage_cities"] + dim["missing_cities"] == 12
        assert sum(g["cities"] for g in dim["groups"]) == dim["coverage_cities"]

    rc = client.get("/api/v1/city-profile/cities", params={"limit": 500})
    assert rc.status_code == 200
    cd = rc.json()["data"]
    assert cd["total"] == 12 and cd["total_unfiltered"] == 12 and len(cd["items"]) == 12
    by_id = {x["reporting_city_id"]: x for x in cd["items"]}
    null_row = [x for x in cd["items"] if x["gdp_per_capita_yuan"] is None][0]
    assert null_row["gdp_per_capita_year"] is None and "economic" in null_row["missing_dimensions"]
    res_yes = [x for x in cd["items"] if x["resource_city_2013"] == "YES"]
    assert len(res_yes) == 2 and all(x["resource_city_label"] == "是" for x in res_yes)
    assert by_id

    rr = client.get("/api/v1/city-profile/cities", params={"region": "东部"})
    assert all(x["region_official"] == "东部" for x in rr.json()["data"]["items"])
    assert client.get("/api/v1/city-profile/cities", params={"group": "大城市"}).status_code == 422
    assert client.get("/api/v1/city-profile/cities", params={"dimension": "bogus"}).status_code == 422
    assert client.get("/api/v1/city-profile/cities", params={"limit": 0}).status_code == 422

    st = client.get("/api/v1/city-profile/structure")
    assert st.status_code == 200, st.text
    sd = st.json()["data"]
    assert len(sd["dimensions"]) == 6
    for dim in sd["dimensions"]:
        assert dim["l1_ids"] and dim["l1_names"]
        for g in dim["groups"]:
            assert "share_of_all_classified_pct" in g and "l1_shares_city_equal_pct" in g and "topic_ok_rows" in g
    assert sd["resource_comparison"]["resource_group"]["top_l1"]
    assert client.get("/api/v1/city-profile/structure", params={"period": "2099-ALL"}).status_code == 404


def test_create_app_wires_register_phase9():
    import inspect
    from national_agent.phase42.api import create_app

    assert "register_phase9" in inspect.getsource(create_app)
