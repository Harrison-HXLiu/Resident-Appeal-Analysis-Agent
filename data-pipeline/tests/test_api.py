from __future__ import annotations

import json
from pathlib import Path

import pytest
import polars as pl
from fastapi.testclient import TestClient
from jsonschema import Draft202012Validator, FormatChecker

from national_agent.api.app import create_app
from national_agent.contracts import load_contract
from national_agent.statistics import build_report, normalize_quarter_row
from national_agent.statistics.gold import build_map_index, normalize_map_row, write_json, write_parquet

GENERATED_AT = "2026-12-01T00:00:00+08:00"
CUTOFF = {
    "as_of": "2026-06-30T23:59:59+08:00",
    "precision": "datetime",
    "time_zone": "Asia/Shanghai",
    "basis": "test fixture",
}


def _quarter(city_code, city_name, quarter, *, raw, effective, classified, status="reviewed", taxonomy_status="approved"):
    return normalize_quarter_row({
        "city_code": city_code,
        "admin_code": "441900" if city_code == "city_a" else None,
        "city_name": city_name,
        "province_name": "广东省" if city_code == "city_a" else "未知省份",
        "city_level": "prefecture" if city_code == "city_a" else "unknown",
        "confirmation": "record_field" if city_code == "city_a" else "unknown",
        "quarter": quarter,
        "raw_records": raw,
        "effective_records": effective,
        "classified_records": classified,
        "unclassified_records": raw - classified,
        "classification_status": status,
        "taxonomy_version": "phase1-candidate-0.1.0",
        "taxonomy_status": taxonomy_status,
        "classification_model_version": "rules-0.1.0" if classified else None,
        "statistics_version": "statistics-v1.0",
        "data_snapshot_id": "snapshot-test-api",
        "source_file_count": 1,
        "platform_count": 1,
        "platforms": ["demo_platform"],
        "coverage_status": "partial" if effective else "insufficient",
        "report_status": "full" if classified == effective and effective and status == "reviewed" and taxonomy_status == "approved" else ("unavailable" if not effective else "descriptive"),
        "review_status": "approved" if classified == effective and effective else "pending",
        "previous_quarter": "2026-Q1" if quarter == "2026-Q2" else ("2026-Q2" if quarter == "2026-Q3" else None),
        "previous_quarter_records": 60 if quarter == "2026-Q2" else (80 if quarter == "2026-Q3" else 0),
        "category_counts_json": json.dumps({
            "c01_housing": {"count": classified // 2, "label_name": "住房", "level": 1},
            "c02_urban_planning": {"count": classified - classified // 2, "label_name": "城市建设", "level": 1},
        }) if classified else [],
        "department_counts_json": json.dumps({"市住房局": classified}) if classified else [],
        "benchmark_json": json.dumps({
            "type": "sample_city_unweighted",
            "city_count": 2,
            "population_representative": False,
            "notes": "测试样本城市非加权基准。",
        }),
        "quality_flags": ["missing_message_date"] if quarter == "unknown_quarter" else [],
    })


@pytest.fixture()
def gold_dir(tmp_path: Path) -> Path:
    directory = tmp_path / "gold"
    release = {
        "schema_version": "1.1.0",
        "data_snapshot_id": "snapshot-test-api",
        "snapshot_kind": "test_fixture",
        "generated_at": GENERATED_AT,
        "observation_cutoff": CUTOFF,
        "statistics_version": "statistics-v1.0",
        "taxonomy_version": "phase1-candidate-0.1.0",
        "taxonomy_status": "approved",
        "classification_model_version": "rules-0.1.0",
        "city_frame_source": "isolated test fixture",
        "national_frame_available": False,
        "source_file_count": 2,
        "platform_count": 1,
        "source_inputs": [{"path": "fixture", "sha256": "0" * 64, "bytes": 0, "role": "test"}],
        "read_only": True,
        "raw_data_scanned": False,
        "llm_called": False,
    }
    rows = [
        _quarter("city_a", "东莞市", "2026-Q1", raw=60, effective=60, classified=60),
        _quarter("city_a", "东莞市", "2026-Q2", raw=100, effective=80, classified=80),
        _quarter("city_a", "东莞市", "2026-Q3", raw=0, effective=0, classified=0, status="not_run"),
        _quarter("city_b", "未知城市", "2026-Q2", raw=12, effective=10, classified=0, status="not_run", taxonomy_status="candidate"),
        _quarter("city_b", "未知城市", "unknown_quarter", raw=5, effective=2, classified=0, status="not_run", taxonomy_status="candidate"),
    ]
    future_row = _quarter("city_a", "东莞市", "2027-Q1", raw=50, effective=50, classified=0, status="not_run")
    future_row["quality_flag_counts_json"] = json.dumps({"future_message_date": 1})
    future_row["last_message_date"] = "2027-02-01"
    rows.append(future_row)
    lookup = {(row["city_code"], row["quarter"]): row for row in rows}
    for row in rows:
        prior = lookup.get((row["city_code"], row["previous_quarter"])) if row["previous_quarter"] else None
        row["report_json"] = build_report(row, generated_at=GENERATED_AT, observation_cutoff=CUTOFF, previous_row=prior)
    map_rows = [
        normalize_map_row({
            "city_code": "city_a", "city_key": "city_a", "admin_code": "441900",
            "city_name": "东莞市", "province_name": "广东省", "city_level": "prefecture",
            "confirmation": "record_field", "record_count": 140,
            "earliest_message_date": "2026-01-01", "latest_message_date": "2026-06-30",
            "platform_count": 1, "source_file_count": 1, "coverage_status": "has_data",
            "quality_flags": [], "report_available": True,
        }, release),
        normalize_map_row({
            "city_code": "city_b", "city_key": "city_b", "admin_code": None,
            "city_name": "未知城市", "province_name": "未知省份", "city_level": "unknown",
            "confirmation": "unknown", "record_count": 12,
            "earliest_message_date": None, "latest_message_date": None,
            "platform_count": 1, "source_file_count": 1, "coverage_status": "unknown_time",
            "quality_flags": ["missing_message_date"], "report_available": True,
        }, release),
    ]
    index = build_map_index(map_rows, rows, release)
    write_parquet(directory / "city_quarter" / "city_quarter.parquet", rows)
    write_parquet(directory / "map_index" / "map_index.parquet", index["cities"])
    write_json(directory / "release.json", release)
    return directory


@pytest.fixture()
def client(gold_dir: Path):
    with TestClient(create_app(gold_dir)) as test_client:
        yield test_client


def test_health_and_six_read_only_endpoints(client):
    response = client.get("/health")
    assert response.status_code == 200
    assert response.json()["checks"] == {
        "raw_data_scanned": False,
        "llm_called": False,
        "precomputed_gold_loaded": True,
    }
    assert response.headers["X-Data-Snapshot-Id"] == "snapshot-test-api"
    assert client.get("/api/v1/map-index").status_code == 200
    assert client.get("/api/v1/cities").status_code == 200
    assert client.get("/api/v1/cities/city_a/quarters").status_code == 200
    assert client.get("/api/v1/cities/city_a/reports/2026-Q2").status_code == 200
    assert client.get("/api/v1/data-release").status_code == 200
    assert client.post("/api/v1/cities").status_code == 405


def test_map_index_and_cities_are_deterministic_and_schema_valid(client):
    response = client.get("/api/v1/map-index")
    assert response.status_code == 200
    index = response.json()
    Draft202012Validator(load_contract("map_index"), format_checker=FormatChecker()).validate(index)
    assert [city["city_code"] for city in index["cities"]] == ["city_a", "city_b"]
    assert index["coverage_summary"]["cities_in_frame"] == 2
    assert index["coverage_summary"]["observed_quarter_rows"] == 5
    assert index["coverage_summary"]["invalid_current_quarter_rows"] == 1
    city_a = next(city for city in index["cities"] if city["city_code"] == "city_a")
    assert city_a["record_count"] == 140
    assert city_a["classified_records"] == 140
    assert city_a["classification_coverage"] == 1.0
    assert city_a["observed_quarters"] == ["2026-Q1", "2026-Q2", "2026-Q3"]
    assert city_a["available_quarters"] == ["2026-Q1", "2026-Q2"]
    assert city_a["latest_quarter"] == "2026-Q3"
    assert city_a["latest_report_status"] == "unavailable"
    assert "future_message_date" in city_a["quality_flags"]
    assert index["report_period"]["period_end"] == "2026-09-30"
    cities = client.get("/api/v1/cities").json()
    assert cities["cities"] == index["cities"]
    Draft202012Validator(load_contract("api_response")["$defs"]["cities"] | {"$defs": load_contract("api_response")["$defs"]}, format_checker=FormatChecker()).validate(cities)


def test_quarters_are_sorted_and_include_explicit_unavailable_state(client):
    payload = client.get("/api/v1/cities/city_a/quarters").json()
    assert payload["include_invalid"] is False
    assert [item["quarter"] for item in payload["quarters"]] == ["2026-Q1", "2026-Q2", "2026-Q3"]
    assert payload["quarters"][2]["report_status"] == "unavailable"
    assert payload["quarters"][2]["unavailable_reason"] == "scanned_zero_not_zero_appeals"
    audit = client.get("/api/v1/cities/city_a/quarters?include_invalid=true").json()
    assert audit["include_invalid"] is True
    assert [item["quarter"] for item in audit["quarters"]] == ["2026-Q1", "2026-Q2", "2026-Q3", "2027-Q1"]
    assert audit["quarters"][3]["report_status"] == "invalid_current"
    assert audit["quarters"][3]["temporal_status"] == "contains_future_date_records"
    assert audit["quarters"][3]["future_date_records"] == 1
    assert audit["quarters"][3]["max_observed_message_date"] == "2027-02-01"
    assert client.get("/api/v1/cities/city_b/quarters").json()["quarters"][-1]["quarter"] == "unknown_quarter"


def test_reports_validate_and_admin_code_alias_resolves(client):
    response = client.get("/api/v1/cities/441900/reports/2026-Q2")
    assert response.status_code == 200
    report = response.json()
    assert report["city"]["name"] == "东莞市"
    assert report["report_status"] == "full"
    assert report["classification_coverage"] == 1.0
    assert report["quarter_changes"]["changes"][0]["delta_pp"] == 0.0
    Draft202012Validator(load_contract("city_report"), format_checker=FormatChecker()).validate(report)

    unavailable = client.get("/api/v1/cities/city_a/reports/2026-Q3")
    assert unavailable.status_code == 200
    assert unavailable.json()["report_status"] == "unavailable"
    assert unavailable.json()["unavailable_reason"] == "scanned_zero_not_zero_appeals"

    future = client.get("/api/v1/cities/city_a/reports/2027-Q1")
    assert future.status_code == 200
    assert future.json()["temporal_status"] == "contains_future_date_records"
    assert future.json()["report_status"] == "invalid_current"
    assert future.json()["unavailable_reason"] == "future_date_records_excluded_from_current"
    assert future.json()["quality"]["future_date_records"] == 1
    assert any("该季度不作为current发布，计数保留用于审计" in warning for warning in future.json()["quality"]["warnings"])
    assert future.json()["quarter_changes"]["available"] is False
    assert future.json()["quarter_changes"]["changes"] == []
    Draft202012Validator(load_contract("city_report"), format_checker=FormatChecker()).validate(future.json())

    unknown = client.get("/api/v1/cities/city_b/reports/unknown_quarter")
    assert unknown.status_code == 200
    assert unknown.json()["quarter"] == "unknown_quarter"
    assert unknown.json()["report_period"]["period_start"] is None
    Draft202012Validator(load_contract("city_report"), format_checker=FormatChecker()).validate(unknown.json())


def test_missing_city_quarter_and_invalid_quarter_errors(client):
    city = client.get("/api/v1/cities/not-a-city/reports/2026-Q2")
    assert city.status_code == 404
    assert city.json()["error"]["code"] == "city_not_found"
    quarter = client.get("/api/v1/cities/city_a/reports/1900-Q1")
    assert quarter.status_code == 404
    assert quarter.json()["error"]["code"] == "quarter_not_found"
    invalid = client.get("/api/v1/cities/city_a/reports/2026-Q5")
    assert invalid.status_code == 422


def test_data_release_exposes_provenance_and_boundaries(client):
    payload = client.get("/api/v1/data-release").json()
    assert payload["data_snapshot_id"] == "snapshot-test-api"
    assert payload["source_inputs"][0]["sha256"] == "0" * 64
    assert payload["artifacts"]["city_quarter"]["rows"] == 6
    assert payload["artifacts"]["map_index"]["rows"] == 2
    assert payload["api"]["read_only"] is True
    assert len(payload["api"]["endpoints"]) == 6
    assert payload["raw_data_scanned"] is False
    assert payload["llm_called"] is False


def test_request_handlers_do_not_touch_filesystem(client, monkeypatch):
    def fail_open(*args, **kwargs):
        raise AssertionError("request handler attempted filesystem I/O")

    monkeypatch.setattr(Path, "open", fail_open)
    assert client.get("/health").status_code == 200
    assert client.get("/api/v1/map-index").status_code == 200
    assert client.get("/api/v1/cities/city_a/reports/2026-Q2").status_code == 200


def test_missing_gold_returns_explicit_503(tmp_path):
    degraded = create_app(tmp_path / "missing-gold")
    with TestClient(degraded) as client:
        for url in (
            "/health",
            "/api/v1/map-index",
            "/api/v1/cities",
            "/api/v1/cities/city_a/quarters",
            "/api/v1/cities/city_a/reports/2026-Q2",
            "/api/v1/data-release",
        ):
            response = client.get(url)
            assert response.status_code == 503
        assert client.get("/health").json()["data_status"] == "unavailable"


def test_corrupt_normalization_returns_degraded_instead_of_crashing(gold_dir):
    quarter_path = gold_dir / "city_quarter" / "city_quarter.parquet"
    rows = pl.read_parquet(quarter_path).to_dicts()
    rows[0]["quarter"] = "0000-Q1"
    write_parquet(quarter_path, rows)
    degraded = create_app(gold_dir)
    with TestClient(degraded) as client:
        health = client.get("/health")
        assert health.status_code == 503
        assert health.json()["status"] == "degraded"
        assert health.json()["data_status"] == "unavailable"
        assert "invalid quarter" in health.json()["error"]
        assert client.get("/api/v1/map-index").status_code == 503


def test_year_zero_quarter_path_returns_422(client):
    response = client.get("/api/v1/cities/city_a/reports/0000-Q1")
    assert response.status_code == 422
