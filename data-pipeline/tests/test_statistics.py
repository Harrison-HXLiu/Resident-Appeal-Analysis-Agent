from __future__ import annotations

import json
import os
from datetime import date
from pathlib import Path

import pytest
import polars as pl
from jsonschema import Draft202012Validator, FormatChecker

from national_agent.contracts import load_contract
from national_agent.statistics import (
    GoldDataError,
    GoldStore,
    StatisticsError,
    build_phase0_gold,
    build_pipeline_gold,
    build_report,
    delta_pp,
    is_period,
    normalize_quarter_row,
    previous_quarter,
    proportion,
    quarter_bounds,
    relative_delta,
    stable_city_key,
    volume_grade,
)
from national_agent.statistics.gold import file_sha256, resolve_gold_dir, source_manifest_sha256, write_json, write_parquet
from national_agent.statistics.pipeline import _coerce_cutoff

ROOT = Path(__file__).resolve().parents[2]
PHASE0 = Path(os.environ.get("RADS_PHASE0_ROOT", ROOT / "_phase0_audit"))
CUTOFF = {
    "as_of": "2026-06-23T23:59:59+08:00",
    "precision": "date",
    "time_zone": "Asia/Shanghai",
    "basis": "test fixture",
}


def _row(**overrides):
    base = {
        "city_code": "city_a",
        "admin_code": "441900",
        "city_name": "东莞市",
        "province_name": "广东省",
        "city_level": "prefecture",
        "confirmation": "record_field",
        "quarter": "2026-Q2",
        "raw_records": 100,
        "effective_records": 100,
        "classified_records": 80,
        "unclassified_records": 20,
        "classification_status": "reviewed",
        "taxonomy_version": "phase1-candidate-0.1.0",
        "taxonomy_status": "approved",
        "classification_model_version": "rules-0.1.0",
        "statistics_version": "statistics-v1.0",
        "data_snapshot_id": "snapshot-test-0001",
        "source_file_count": 2,
        "platform_count": 1,
        "platforms": ["demo_platform"],
        "coverage_status": "partial",
        "quality_flags": [],
        "category_counts_json": json.dumps({
            "c01_housing": {"count": 50, "label_name": "住房", "level": 1},
            "c02_urban_planning": {"count": 30, "label_name": "城市建设", "level": 1},
        }),
        "department_counts_json": json.dumps({"市住房局": 60, "市交通局": 20}),
        "benchmark_json": json.dumps({
            "type": "sample_city_unweighted",
            "city_count": 12,
            "population_representative": False,
            "notes": "测试样本城市非加权基准。",
        }),
        "report_status": "full",
        "review_status": "approved",
        "previous_quarter": "2026-Q1",
        "previous_quarter_records": 90,
    }
    base.update(overrides)
    return normalize_quarter_row(base)


def test_quarter_arithmetic_and_thresholds():
    assert quarter_bounds("2024-Q1") == (__import__("datetime").date(2024, 1, 1), __import__("datetime").date(2024, 3, 31))
    assert quarter_bounds("2024-Q4") == (__import__("datetime").date(2024, 10, 1), __import__("datetime").date(2024, 12, 31))
    assert previous_quarter("2026-Q1") == "2025-Q4"
    assert previous_quarter("2026-Q3") == "2026-Q2"
    assert previous_quarter("0001-Q1") is None
    assert previous_quarter("unknown_quarter") is None
    assert not is_period("0000-Q1")
    with pytest.raises(StatisticsError):
        quarter_bounds("0000-Q1")
    assert [volume_grade(n) for n in (0, 49, 50, 299, 300, 999, 1000)] == ["D", "D", "C", "C", "B", "B", "A"]
    with pytest.raises(StatisticsError):
        quarter_bounds("2026-Q5")


def test_proportion_delta_and_zero_denominator():
    assert proportion(1, 3) == 0.333333333
    assert proportion(0, 0) == 0.0
    assert delta_pp(0.625, 0.5) == 12.5
    assert delta_pp(0.5, 0.625) == -12.5
    assert delta_pp(0.5, 0.5) == 0.0
    assert relative_delta(80, 100) == -0.2
    assert relative_delta(10, 0) is None
    with pytest.raises(StatisticsError):
        proportion(2, 1)
    with pytest.raises(StatisticsError):
        delta_pp(1.1, 0.5)


def test_stable_city_key_does_not_depend_on_input_order():
    assert stable_city_key("广东省", "东莞市", namespace="phase0") == stable_city_key("广东省", "东莞市", namespace="phase0")
    assert stable_city_key("广东省", "东莞市", namespace="phase0") != stable_city_key("吉林省", "东莞市", namespace="phase0")


def test_pipeline_aliases_and_unknown_quarter():
    row = normalize_quarter_row({
        "city_code": "city_pipeline",
        "city_name": "未知城市",
        "province_name": "未知省份",
        "quarter": "unknown_quarter",
        "raw_records": 5,
        "message_count": 3,
        "classified_records": 0,
        "unclassified_records": 5,
        "classification_status": "not_run",
        "taxonomy_version": "phase1-candidate-0.1.0",
        "comparison_reason": None,
        "report_status": "pending",
        "quality_flags": ["missing_message_date"],
    })
    assert row["quarter"] == "unknown_quarter"
    assert row["period_start"] is None and row["period_end"] is None
    assert row["effective_records"] == 3
    assert row["raw_records"] == 5
    report = build_report(row, generated_at="2026-12-01T00:00:00+08:00", observation_cutoff=CUTOFF)
    assert report["report_status"] == "descriptive"
    assert report["comparison_reason"] == "missing_previous_quarter"
    assert report["top_issues"] == []


def test_report_is_deterministic_and_excludes_unclassified_from_issue_shares():
    row = _row()
    previous = _row(
        quarter="2026-Q1",
        raw_records=90,
        effective_records=90,
        classified_records=90,
        unclassified_records=0,
        category_counts_json=json.dumps({
            "c01_housing": {"count": 45, "label_name": "住房", "level": 1},
            "c02_urban_planning": {"count": 45, "label_name": "城市建设", "level": 1},
        }),
    )
    first = build_report(row, generated_at="2026-12-01T00:00:00+08:00", observation_cutoff=CUTOFF, previous_row=previous)
    second = build_report(row, generated_at="2026-12-01T00:00:00+08:00", observation_cutoff=CUTOFF, previous_row=previous)
    assert first == second
    assert first["report_status"] == "descriptive"
    assert first["classified_records"] == 80
    assert first["unclassified_records"] == 20
    assert first["classification_coverage"] == 0.8
    assert [item["count"] for item in first["top_issues"]] == [50, 30]
    assert [item["share"] for item in first["top_issues"]] == [0.625, 0.375]
    assert all(item["share_denominator"] == "classified_records" for item in first["top_issues"])
    assert first["quarter_changes"]["available"] is True
    assert [item["delta_pp"] for item in first["quarter_changes"]["changes"]] == [12.5, -12.5]
    assert first["benchmark_denominator"]["count"] == 12
    assert first["benchmark_denominator"]["population_weighted"] is False
    Draft202012Validator(load_contract("city_report"), format_checker=FormatChecker()).validate(first)


def test_full_report_is_downgraded_when_classification_or_review_missing():
    row = _row(classified_records=40, unclassified_records=60, review_status="pending", category_counts_json=[])
    report = build_report(row, generated_at="2026-12-01T00:00:00+08:00", observation_cutoff=CUTOFF)
    assert report["report_status"] == "descriptive"
    assert report["classification_coverage"] == 0.4
    assert any("降级" in warning for warning in report["quality"]["warnings"])


def test_report_quality_exposes_future_date_anomalies():
    row = _row(
        quarter="2027-Q3",
        classified_records=100,
        unclassified_records=0,
        category_counts_json=json.dumps({"c01_housing": {"count": 50, "label_name": "住房", "level": 1}}),
        last_message_date="2027-07-31",
        quality_flag_counts_json=json.dumps({"future_message_date": 2}),
    )
    previous = _row(
        quarter="2027-Q2",
        classified_records=100,
        unclassified_records=0,
        category_counts_json=json.dumps({"c01_housing": {"count": 40, "label_name": "住房", "level": 1}}),
    )
    report = build_report(row, generated_at="2026-12-01T00:00:00+08:00", observation_cutoff=CUTOFF, previous_row=previous)
    assert report["quality"]["future_date_records"] == 2
    assert report["quality"]["max_observed_message_date"] == "2027-07-31"
    assert report["temporal_status"] == "contains_future_date_records"
    assert report["report_status"] == "invalid_current"
    assert report["unavailable_reason"] == "future_date_records_excluded_from_current"
    assert report["comparison_reason"] == "not_applicable"
    assert report["quarter_changes"]["available"] is False
    assert report["quarter_changes"]["changes"] == []
    assert report["quarter_changes"]["comparison_scope"] == "none"
    assert any("该季度不作为current发布，计数保留用于审计" in warning for warning in report["quality"]["warnings"])
    assert "不作为current发布" in report["disclaimer"]
    Draft202012Validator(load_contract("city_report"), format_checker=FormatChecker()).validate(report)


def test_post_cutoff_quarter_is_invalid_current_without_future_flag():
    report = build_report(_row(quarter="2027-Q1"), generated_at="2026-12-01T00:00:00+08:00", observation_cutoff=CUTOFF)
    assert report["temporal_status"] == "after_cutoff"
    assert report["report_status"] == "invalid_current"
    assert report["unavailable_reason"] == "quarter_after_observation_cutoff"
    Draft202012Validator(load_contract("city_report"), format_checker=FormatChecker()).validate(report)


def test_low_volume_and_missing_previous_quarter_reasons():
    low = build_report(_row(effective_records=20, raw_records=20, classified_records=0, unclassified_records=20, previous_quarter_records=100, department_counts_json=[]), generated_at="2026-12-01T00:00:00+08:00", observation_cutoff=CUTOFF)
    missing = build_report(_row(previous_quarter_records=0), generated_at="2026-12-01T00:00:00+08:00", observation_cutoff=CUTOFF)
    zero = build_report(_row(raw_records=0, effective_records=0, classified_records=0, unclassified_records=0), generated_at="2026-12-01T00:00:00+08:00", observation_cutoff=CUTOFF)
    assert low["comparison_reason"] == "low_volume"
    assert missing["comparison_reason"] == "missing_previous_quarter"
    assert zero["report_status"] == "unavailable"
    assert zero["unavailable_reason"] == "scanned_zero_not_zero_appeals"
    assert zero["comparison_reason"] == "not_applicable"


def test_contracts_are_valid_and_require_new_fields():
    for name in ("city_report", "map_index", "standard_message", "api_response"):
        schema = load_contract(name)
        Draft202012Validator.check_schema(schema)
    required = set(load_contract("city_report")["required"])
    assert {
        "report_period", "observation_cutoff", "data_snapshot_id", "source_coverage",
        "statistics_version", "taxonomy_version", "classification_model_version",
        "classification_coverage", "classified_records", "unclassified_records",
        "classification_status", "report_status", "unavailable_reason",
        "benchmark_denominator", "comparison_reason",
    }.issubset(required)


def test_standard_message_contract_accepts_explicit_unclassified_state():
    demo_path = Path(__file__).resolve().parents[1] / "examples" / "synthetic" / "demo_standard_message.json"
    if not demo_path.is_file():
        demo_path = PHASE0 / "schemas" / "demo" / "demo_standard_message.json"
    message = json.loads(demo_path.read_text(encoding="utf-8"))
    message.pop("_demo", None)
    message.update({
        "schema_version": "1.1.0",
        "data_snapshot_id": "snapshot-test-0001",
        "report_period": {"quarter": "2026-Q1", "period_start": "2026-01-01", "period_end": "2026-03-31", "time_zone": "Asia/Shanghai"},
        "observation_cutoff": CUTOFF,
        "source_coverage": {"basis": "synthetic_contract_test", "coverage_status": "unknown", "notes": "not real data"},
        "statistics_version": None,
        "taxonomy_version": "phase1-candidate-0.1.0",
        "classification_model_version": None,
    })
    message["classification"].update({
        "taxonomy_version": "phase1-candidate-0.1.0",
        "taxonomy_status": "candidate",
        "classification_model_version": None,
        "classification_status": "unclassified",
        "classification_coverage": 0.0,
        "classified_records": 0,
        "unclassified_records": 1,
    })
    Draft202012Validator(load_contract("standard_message"), format_checker=FormatChecker()).validate(message)


@pytest.mark.skipif(
    not (PHASE0 / "inventories" / "city_inventory.csv").is_file(),
    reason="external Phase 0 aggregate inventories unavailable; set RADS_PHASE0_ROOT",
)
def test_real_phase0_prototype_counts_schema_and_input_immutability(tmp_path):
    input_files = [
        PHASE0 / "inventories" / "city_inventory.csv",
        PHASE0 / "inventories" / "city_quarter_coverage.csv",
        PHASE0 / "inventories" / "report_readiness.csv",
        PHASE0 / "inventories" / "city_quarter_benchmarks.csv",
        PHASE0 / "inventories" / "report_readiness_summary.json",
    ]
    before = {path: file_sha256(path) for path in input_files}
    bundle = build_phase0_gold(
        PHASE0,
        tmp_path / "gold",
        generated_at="2026-12-01T00:00:00+08:00",
        snapshot_id="phase0-test-snapshot",
    )
    assert bundle["release"]["counts"] == {
        "cities": 399,
        "city_quarter_rows": 9595,
        "descriptive_reports": 8884,
        "unavailable_reports": 711,
        "full_reports": 0,
        "invalid_current_reports": 0,
    }
    assert bundle["summary"]["report_status_counts"] == {"descriptive": 8884, "unavailable": 711}
    assert bundle["summary"]["comparison_reason_counts"]["taxonomy_unavailable"] == 2999
    assert bundle["release"]["raw_data_scanned"] is False
    assert bundle["release"]["llm_called"] is False

    dongguan = next(row for row in bundle["quarter_rows"] if row["city_name"] == "东莞市" and row["quarter"] == "2026-Q2")
    report = dongguan["report_json"]
    assert report["data_coverage"]["raw_records"] == 2682
    assert report["data_coverage"]["effective_records"] == 1788
    assert report["quarter_changes"]["previous_records"] == 2918
    assert report["quarter_changes"]["volume_change"]["delta_records"] == -1130
    assert report["top_issues"] == []
    assert report["benchmark_denominator"]["count"] == 343

    baoshan = next(row for row in bundle["quarter_rows"] if row["city_name"] == "保山市" and row["quarter"] == "2015-Q2")
    assert baoshan["report_json"]["report_status"] == "unavailable"
    assert baoshan["report_json"]["unavailable_reason"] == "scanned_zero_not_zero_appeals"

    Draft202012Validator(load_contract("city_report"), format_checker=FormatChecker()).validate(report)
    Draft202012Validator(load_contract("city_report"), format_checker=FormatChecker()).validate(baoshan["report_json"])
    Draft202012Validator(load_contract("map_index"), format_checker=FormatChecker()).validate(bundle["map_index"])
    assert {path: file_sha256(path) for path in input_files} == before


def test_pipeline_cutoff_preserves_source_precision():
    date_only = _coerce_cutoff("2026-06-30", "2026-06-30")
    assert date_only["as_of"] == "2026-06-30T23:59:59+08:00"
    assert date_only["precision"] == "date"
    assert "日期上限" in date_only["basis"]

    with_time = _coerce_cutoff("2026-06-30T12:34:56+08:00", "2026-06-30")
    assert with_time["as_of"] == "2026-06-30T12:34:56+08:00"
    assert with_time["precision"] == "datetime"
    assert "源值含时间" in with_time["basis"]

    dict_date = _coerce_cutoff({"as_of": "2026-06-30", "precision": "datetime"}, "2026-06-30")
    assert dict_date["precision"] == "date"
    assert "日期上限" in dict_date["basis"]


def test_pipeline_gold_mode_repackage_aliases_without_mutating_input(tmp_path):
    source = tmp_path / "pipeline-input"
    raw_quarters = [
        {
            "city_code": "city_pipeline",
            "city_name": "流水线市",
            "province_name": "测试省",
            "quarter": "2026-Q2",
            "raw_records": 12,
            "message_count": 10,
            "reply_count": 8,
            "platform_count": 1,
            "source_file_count": 1,
            "category_counts_json": "{}",
            "department_counts_json": "{}",
            "quality_flags": ["synthetic_test"],
            "classified_records": 0,
            "unclassified_records": 12,
            "classification_coverage": 0.0,
            "classification_status": "not_run",
            "taxonomy_version": "phase1-candidate-0.1.0",
            "classification_model_version": None,
            "statistics_version": "phase1-v0.1",
            "observation_cutoff": "2026-05-01",
            "data_snapshot_id": "source-snapshot",
            "comparison_reason": None,
            "report_json": None,
            "report_status": "pending",
        },
        {
            "city_code": "city_pipeline",
            "city_name": "流水线市",
            "province_name": "测试省",
            "quarter": "unknown_quarter",
            "raw_records": 2,
            "message_count": 2,
            "classified_records": 0,
            "unclassified_records": 2,
            "classification_status": "not_run",
            "taxonomy_version": "phase1-candidate-0.1.0",
            "observation_cutoff": "2026-06-30",
            "report_json": None,
            "report_status": "pending",
        },
        {
            "city_code": "city_pipeline",
            "city_name": "苏州市",
            "province_name": "江苏省",
            "quarter": "2027-Q1",
            "raw_records": 2,
            "message_count": 2,
            "classified_records": 0,
            "unclassified_records": 2,
            "classification_status": "not_run",
            "taxonomy_version": "phase1-candidate-0.1.0",
            "quality_flag_counts_json": json.dumps({"future_message_date": 1}),
            "last_message_date": date(2027, 2, 1),
            "report_json": None,
            "report_status": "pending",
        },
    ]
    raw_cities = [{
        "city_code": "city_pipeline",
        "city_name": "流水线市",
        "province_name": "测试省",
        "city_level": "prefecture",
        "confirmation": "record_field",
        "record_count": 12,
        "quarter_count": 2,
        "earliest_message_date": date(2026, 4, 1),
        "latest_message_date": date(2026, 6, 30),
        "platform_count": 1,
        "source_file_count": 1,
        "coverage_status": "has_data",
        "quality_flags": ["synthetic_test"],
        "report_available": False,
        "report_path": None,
        "report_status": "pending",
    }]
    write_parquet(source / "city_quarter" / "part-000.parquet", raw_quarters)
    write_parquet(source / "map_index" / "part-000.parquet", raw_cities)
    upstream_manifest = source.parent / "releases" / "release_manifest.json"
    write_json(upstream_manifest, {
        "data_snapshot_id": "upstream-snapshot-test",
        "pipeline_version": "phase1-v0.3",
        "taxonomy_version": "phase1-candidate-0.1.0",
        "review_status": "pending",
    })
    release_index = source.parent / "releases" / "current_message_index.parquet"
    release_index.parent.mkdir(parents=True, exist_ok=True)
    pl.DataFrame({
        "message_date": [date(2026, 11, 30), date(2027, 7, 31)],
        "quality_flags": [[], ["future_message_date"]],
    }).write_parquet(release_index)
    input_paths = [source / "city_quarter" / "part-000.parquet", source / "map_index" / "part-000.parquet", upstream_manifest, release_index]
    before = {path: file_sha256(path) for path in input_paths}

    bundle = build_pipeline_gold(source, tmp_path / "api-gold", generated_at="2026-12-01T00:00:00+08:00")
    assert bundle["release"]["data_snapshot_id"] == "upstream-snapshot-test"
    assert bundle["release"]["pipeline_version"] == "phase1-v0.3"
    assert any(item["role"] == "pipeline_release_manifest" for item in bundle["release"]["source_inputs"])
    assert bundle["release"]["observation_cutoff"]["precision"] == "date"
    assert bundle["release"]["observation_cutoff"]["as_of"] == "2026-11-30T23:59:59+08:00"
    assert bundle["release"]["max_observed_message_date"] == "2027-07-31"
    assert bundle["release"]["future_date_records"] == 1
    assert bundle["release"]["counts"]["invalid_current_reports"] == 1
    assert bundle["release"]["counts"]["descriptive_reports"] == 2
    assert bundle["release"]["cutoff_computation"]["method"] == "current_message_index_quality_flags"
    assert "日期上限" in bundle["release"]["observation_cutoff"]["basis"]
    assert bundle["release"]["raw_data_scanned"] is False
    assert bundle["release"]["llm_called"] is False
    assert all(isinstance(row.get("report_json"), dict) for row in bundle["quarter_rows"])
    assert {path: file_sha256(path) for path in input_paths} == before
    store = GoldStore(tmp_path / "api-gold")
    report = store.report("city_pipeline", "2026-Q2")
    assert report["data_coverage"]["raw_records"] == 12
    assert report["data_coverage"]["effective_records"] == 10
    assert report["report_status"] == "descriptive"
    assert report["classification_status"] == "not_run"
    assert store.report("city_pipeline", "unknown_quarter")["quarter"] == "unknown_quarter"
    Draft202012Validator(load_contract("map_index"), format_checker=FormatChecker()).validate(store.map_index)


def _minimal_pipeline_source(tmp_path: Path) -> Path:
    source = tmp_path / "pipeline-input"
    rows = [
        _row(quarter="2026-Q2", data_snapshot_id="source-snapshot"),
        _row(quarter="2026-Q3", classified_records=0, unclassified_records=100, classification_status="not_run", report_status="pending", data_snapshot_id="source-snapshot"),
    ]
    write_parquet(source / "city_quarter" / "part-000.parquet", rows)
    write_parquet(source / "map_index" / "part-000.parquet", [{
        "city_code": "city_a", "city_key": "city_a", "admin_code": "441900",
        "city_name": "东莞市", "province_name": "广东省", "city_level": "prefecture",
        "confirmation": "record_field", "record_count": 200, "quarter_count": 2,
        "earliest_message_date": date(2026, 4, 1), "latest_message_date": date(2026, 9, 30),
        "platform_count": 1, "source_file_count": 1, "coverage_status": "has_data",
        "quality_flags": [], "report_available": True,
    }])
    manifest = source.parent / "releases" / "release_manifest.json"
    write_json(manifest, {"data_snapshot_id": "atomic-source", "pipeline_version": "phase1-v0.5", "review_status": "pending"})
    index = source.parent / "releases" / "current_message_index.parquet"
    index.parent.mkdir(parents=True, exist_ok=True)
    pl.DataFrame({
        "message_date": [date(2026, 11, 30), date(2027, 7, 31)],
        "quality_flags": [[], ["future_message_date"]],
    }).write_parquet(index)
    return source


def test_atomic_publication_switch_and_interruption_preserves_current(tmp_path, monkeypatch):
    source = _minimal_pipeline_source(tmp_path)
    output = tmp_path / "api-gold"
    first = build_pipeline_gold(source, output, generated_at="2026-12-01T00:00:00+08:00", snapshot_id="atomic-v1")
    active_v1 = resolve_gold_dir(output)
    pointer_v1 = (output / "CURRENT").read_text(encoding="utf-8")
    assert active_v1.parent == output / ".snapshots"
    assert first["release"]["source_manifest_sha256"] == source_manifest_sha256(first["release"]["source_inputs"])
    assert {entry["role"] for entry in first["release"]["artifact_manifest"]["files"]} == {"city_quarter", "map_index"}
    assert GoldStore(output).gold_dir == active_v1

    import national_agent.statistics.pipeline as pipeline_module

    original_write = pipeline_module.write_parquet
    calls = 0

    def interrupted_write(*args, **kwargs):
        nonlocal calls
        calls += 1
        if calls == 2:
            raise OSError("simulated interruption during map_index write")
        return original_write(*args, **kwargs)

    with monkeypatch.context() as patch:
        patch.setattr(pipeline_module, "write_parquet", interrupted_write)
        with pytest.raises(OSError, match="simulated interruption"):
            build_pipeline_gold(source, output, generated_at="2026-12-01T01:00:00+08:00", snapshot_id="atomic-v2")
    assert (output / "CURRENT").read_text(encoding="utf-8") == pointer_v1
    assert resolve_gold_dir(output) == active_v1
    assert GoldStore(output).data_snapshot_id == "atomic-v1"
    assert not list(output.parent.glob(f".{output.name}.staging-*"))

    build_pipeline_gold(source, output, generated_at="2026-12-01T02:00:00+08:00", snapshot_id="atomic-v2")
    active_v2 = resolve_gold_dir(output)
    assert active_v2 != active_v1
    assert (output / "CURRENT").read_text(encoding="utf-8") != pointer_v1
    assert active_v1.is_dir()
    assert GoldStore(output).data_snapshot_id == "atomic-v2"


def test_pointer_switch_failure_preserves_previous_snapshot(tmp_path, monkeypatch):
    source = _minimal_pipeline_source(tmp_path)
    output = tmp_path / "api-gold"
    build_pipeline_gold(source, output, generated_at="2026-12-01T00:00:00+08:00", snapshot_id="atomic-v1")
    pointer_v1 = (output / "CURRENT").read_text(encoding="utf-8")

    import national_agent.statistics.gold as gold_module

    original_replace = gold_module.os.replace

    def fail_pointer(source_path, destination_path):
        if Path(destination_path) == output / "CURRENT":
            raise OSError("simulated CURRENT pointer failure")
        return original_replace(source_path, destination_path)

    with monkeypatch.context() as patch:
        patch.setattr(gold_module.os, "replace", fail_pointer)
        with pytest.raises(OSError, match="simulated CURRENT pointer failure"):
            build_pipeline_gold(source, output, generated_at="2026-12-01T01:00:00+08:00", snapshot_id="atomic-v2")
    assert (output / "CURRENT").read_text(encoding="utf-8") == pointer_v1
    assert GoldStore(output).data_snapshot_id == "atomic-v1"


def test_corrupt_artifact_hash_is_rejected(tmp_path):
    source = _minimal_pipeline_source(tmp_path)
    output = tmp_path / "api-gold"
    build_pipeline_gold(source, output, generated_at="2026-12-01T00:00:00+08:00")
    artifact = resolve_gold_dir(output) / "city_quarter" / "city_quarter.parquet"
    with artifact.open("r+b") as handle:
        first = handle.read(1)
        handle.seek(0)
        handle.write(bytes([first[0] ^ 0xFF]))
    with pytest.raises(GoldDataError, match="sha256 mismatch"):
        GoldStore(output)


def test_source_manifest_tamper_is_rejected(tmp_path):
    source = _minimal_pipeline_source(tmp_path)
    output = tmp_path / "api-gold"
    build_pipeline_gold(source, output, generated_at="2026-12-01T00:00:00+08:00")
    release_path = resolve_gold_dir(output) / "release.json"
    release = json.loads(release_path.read_text(encoding="utf-8"))
    release["source_inputs"][0]["sha256"] = "0" * 64
    write_json(release_path, release)
    with pytest.raises(GoldDataError, match="source_manifest_sha256"):
        GoldStore(output)


def test_rehashed_map_artifact_inconsistency_is_rejected(tmp_path):
    source = _minimal_pipeline_source(tmp_path)
    output = tmp_path / "api-gold"
    build_pipeline_gold(source, output, generated_at="2026-12-01T00:00:00+08:00")
    active = resolve_gold_dir(output)
    map_path = active / "map_index" / "map_index.parquet"
    rows = pl.read_parquet(map_path).to_dicts()
    rows[0]["record_count"] += 1
    write_parquet(map_path, rows)
    release_path = active / "release.json"
    release = json.loads(release_path.read_text(encoding="utf-8"))
    for entry in release["artifact_manifest"]["files"]:
        if entry["role"] == "map_index":
            entry["bytes"] = map_path.stat().st_size
            entry["sha256"] = file_sha256(map_path)
    write_json(release_path, release)
    with pytest.raises(GoldDataError, match="map_index artifact mismatch"):
        GoldStore(output)


def test_release_count_tamper_is_rejected(tmp_path):
    source = _minimal_pipeline_source(tmp_path)
    output = tmp_path / "api-gold"
    build_pipeline_gold(source, output, generated_at="2026-12-01T00:00:00+08:00")
    release_path = resolve_gold_dir(output) / "release.json"
    release = json.loads(release_path.read_text(encoding="utf-8"))
    release["counts"]["descriptive_reports"] += 1
    write_json(release_path, release)
    with pytest.raises(GoldDataError, match="does not match loaded reports"):
        GoldStore(output)
