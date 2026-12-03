from __future__ import annotations

import csv
from datetime import date
from pathlib import Path

import polars as pl

from national_agent.phase2.master_data import (
    build_department_dictionary,
    build_official_admin_mapping,
    build_platform_crosswalk,
    canonical_platform_family,
    department_mapping_status,
    generate_master_data,
    match_official_admin,
    normalize_department_name,
    parse_official_divisions,
    prioritize_reviews,
)


def write_csv(path: Path, fieldnames: list[str], rows: list[dict[str, object]]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8-sig", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=fieldnames)
        writer.writeheader()
        writer.writerows(rows)


def read_csv(path: Path) -> list[dict[str, str]]:
    with path.open(encoding="utf-8-sig", newline="") as handle:
        return list(csv.DictReader(handle))


def test_department_normalization_is_deterministic_and_marks_only_explicit_cases() -> None:
    assert normalize_department_name(" 市 公安局\n") == "市公安局"
    assert department_mapping_status("市公安局") == ("mapped_deterministic", "normalized_only", False)
    assert department_mapping_status("未知") == ("placeholder_review", "exact_placeholder", True)
    assert department_mapping_status("(停用)某局") == (
        "inactive_marker_preserved", "exact_inactive_prefix", True
    )


def test_platform_family_uses_finite_exact_aliases_only() -> None:
    assert canonical_platform_family("12345热线/政民互动") == ("hotline_12345", "exact_alias")
    assert canonical_platform_family("市长信箱") == ("mayor_mailbox", "exact_alias")
    assert canonical_platform_family("疑似市长信箱") == ("unknown", "unmapped")
    assert canonical_platform_family("未知平台") == ("unknown", "unknown")


def test_official_division_parser_matches_unique_names_and_keeps_ambiguity(tmp_path: Path) -> None:
    html = tmp_path / "official.html"
    html.write_text(
        "<table>"
        "<tr><td></td><td>110000</td><td>北京市</td></tr>"
        "<tr><td></td><td>130100</td><td>石家庄市</td></tr>"
        "<tr><td></td><td>130102</td><td>长安区</td></tr>"
        "<tr><td></td><td>110105</td><td>朝阳区</td></tr>"
        "<tr><td></td><td>220104</td><td>朝阳区</td></tr>"
        "</table>",
        encoding="utf-8",
    )
    divisions = parse_official_divisions(html)
    assert len(divisions) == 5
    assert next(row for row in divisions if row["code"] == "110000")["level"] == "province"
    cities = [
        {"city_code": "city_bj", "city_name": "北京市", "normalized_city": "北京"},
        {"city_code": "city_sjz", "city_name": "石家庄市", "normalized_city": "石家庄"},
        {"city_code": "city_cy", "city_name": "朝阳区", "normalized_city": "朝阳"},
        {"city_code": "city_none", "city_name": "不存在市", "normalized_city": "不存在"},
        {"city_code": "unknown", "city_name": "unknown", "normalized_city": "unknown"},
    ]
    source = {
        "source_url": "https://example.gov.cn/official.html",
        "retrieved_at": "2026-12-01T00:00:00+08:00",
        "source_sha256": "a" * 64,
        "division_version": "2024",
    }
    matches = match_official_admin(cities, divisions, source)
    assert matches["city_bj"]["status"] == "matched_unique"
    assert matches["city_bj"]["division"]["code"] == "110000"
    assert matches["city_sjz"]["division"]["code"] == "130100"
    assert matches["city_cy"]["status"] == "ambiguous"
    assert matches["city_cy"]["division"] is None
    assert matches["city_none"]["status"] == "no_match"
    assert matches["unknown"]["status"] == "not_applicable"
    mapped = build_official_admin_mapping(cities, [], {}, {}, [], matches, source)
    beijing = next(row for row in mapped if row["internal_city_code"] == "city_bj")
    assert beijing["official_admin_code"] == "110000"
    assert beijing["official_match_level"] == "province"
    assert beijing["official_code_source"] == source["source_url"]
    assert beijing["source_sha256"] == source["source_sha256"]
    ambiguous = next(row for row in mapped if row["internal_city_code"] == "city_cy")
    assert ambiguous["official_admin_code"] == ""
    assert ambiguous["official_code_status"] == "ambiguous"


def test_official_admin_mapping_never_invents_code_and_flags_conflicts() -> None:
    cities = [{
        "city_code": "city_1", "city_name": "甲市", "normalized_city": "甲", "province_name": "甲省",
        "city_level": "prefecture", "code_scheme": "internal_stable_v1", "confirmation": "path_claim",
        "source_file_count": "2", "platform_count": "1", "notes": "test",
    }]
    sources = [
        {"source_file_id": "sf_1", "city_code": "city_1", "province_name": "甲省"},
        {"source_file_id": "sf_2", "city_code": "city_1", "province_name": "乙省"},
    ]
    rows = build_official_admin_mapping(
        cities,
        sources,
        {"city_1": {"record_count": 100000, "last_message_date": date(2026, 5, 1)}},
        {"city_1": {"record_count": 100000, "latest_message_date": date(2026, 5, 1), "latest_quarter": "2026-Q2", "report_available": True}},
        [],
    )
    assert len(rows) == 1
    assert rows[0]["official_admin_code"] == ""
    assert rows[0]["official_admin_name"] == ""
    assert rows[0]["official_code_status"] == "conflict"
    assert rows[0]["province_claim_conflict"] is True
    assert rows[0]["review_priority"] == "high"


def test_department_dictionary_reuses_registry_id_and_keeps_metrics() -> None:
    registry = [{"department_id": "dept_fixed", "normalized_name": "市公安局"}]
    metrics = {
        "市 公安局": {
            "record_count": 12, "city_count": 2, "platform_count": 3,
            "source_file_count": 4, "first_message_date": date(2024, 1, 2),
            "last_message_date": date(2026, 5, 4),
        }
    }
    rows = build_department_dictionary(registry, metrics)
    assert rows[0]["department_id"] == "dept_fixed"
    assert rows[0]["normalized_department"] == "市公安局"
    assert rows[0]["registry_match"] is True
    assert rows[0]["latest_quarter"] == "2026-Q2"
    assert rows[0]["record_count"] == 12


def test_platform_crosswalk_preserves_registry_and_adds_current_metrics() -> None:
    registry = [{
        "platform_key": "p1", "platform_name": "书记信箱", "basis": "adapter",
        "confirmation_status": "代码+数据（较强关联）", "domains": "example.gov.cn",
        "source_file_count": "2", "city_claim_count": "1", "first_message_date": "2024-01-01",
        "last_message_date": "2026-01-01", "notes": "test",
    }]
    rows = build_platform_crosswalk(registry, {"p1": {"record_count": 9, "city_count": 1}})
    assert rows[0]["canonical_platform_family"] == "secretary_mailbox"
    assert rows[0]["current_records"] == 9
    assert rows[0]["confirmation_status"] == "代码+数据（较强关联）"


def test_review_priority_orders_impact_recency_and_map_linkage() -> None:
    reviews = [
        {"review_id": "r_small", "issue_type": "ambiguous_core_schema", "priority": "high", "source_file_id": "sf_small"},
        {"review_id": "r_large", "issue_type": "province_group_label", "priority": "medium", "source_file_id": "sf_large"},
    ]
    sources = [
        {"source_file_id": "sf_small", "city_code": "city_small", "actual_records": "2"},
        {"source_file_id": "sf_large", "city_code": "city_large", "actual_records": "200000"},
    ]
    rows = prioritize_reviews(
        reviews,
        sources,
        {
            "sf_small": {"record_count": 2, "last_message_date": date(2020, 1, 1)},
            "sf_large": {"record_count": 200000, "last_message_date": date(2026, 5, 1)},
        },
        {},
        {"city_large": {"record_count": 200000, "report_available": True}},
        [],
        date(2026, 6, 1),
    )
    assert [row["review_id"] for row in rows] == ["r_large", "r_small"]
    assert rows[0]["priority_tier"] == "P1"
    assert rows[0]["map_linked"] is True
    assert rows[1]["priority_rank"] == 2


def test_generate_master_data_end_to_end(tmp_path: Path) -> None:
    manifests = tmp_path / "manifests"
    write_csv(manifests / "city_registry.csv", [
        "city_code", "city_name", "normalized_city", "province_name", "city_level", "code_scheme",
        "confirmation", "source_file_count", "platform_count", "notes",
    ], [
        {"city_code": "unknown", "city_name": "unknown", "normalized_city": "unknown", "province_name": "unknown", "city_level": "unknown", "code_scheme": "literal_unknown", "confirmation": "unknown", "source_file_count": "0", "platform_count": "0", "notes": ""},
        {"city_code": "city_1", "city_name": "甲市", "normalized_city": "甲", "province_name": "甲省", "city_level": "prefecture", "code_scheme": "internal_stable_v1", "confirmation": "path_claim", "source_file_count": "1", "platform_count": "1", "notes": ""},
    ])
    write_csv(manifests / "platform_registry.csv", [
        "platform_key", "platform_name", "basis", "confirmation_status", "domains", "source_file_count",
        "city_claim_count", "first_message_date", "last_message_date", "notes",
    ], [{"platform_key": "p1", "platform_name": "书记信箱", "basis": "adapter", "confirmation_status": "confirmed", "domains": "example.gov.cn", "source_file_count": "1", "city_claim_count": "1", "first_message_date": "2024-01-01", "last_message_date": "2026-05-01", "notes": ""}])
    write_csv(manifests / "department_registry.csv", ["department_id", "normalized_name"], [
        {"department_id": "dept_1", "normalized_name": "市公安局"},
    ])
    write_csv(manifests / "source_file_registry.csv", [
        "source_file_id", "city_code", "city_name", "province_name", "platform_key", "platform_name", "source_role", "actual_records",
    ], [{"source_file_id": "sf_1", "city_code": "city_1", "city_name": "甲市", "province_name": "甲省", "platform_key": "p1", "platform_name": "书记信箱", "source_role": "crawler_data", "actual_records": "2"}])
    write_csv(manifests / "mapping_review_queue.csv", [
        "review_id", "issue_type", "priority", "source_file_id", "relative_path", "source_schema", "field_name",
        "current_value", "proposed_value", "evidence", "status", "mapping_version",
    ], [{"review_id": "r1", "issue_type": "province_group_label", "priority": "high", "source_file_id": "sf_1", "relative_path": "data/a.jsonl", "source_schema": "JSONL_S001", "field_name": "province_name", "current_value": "group_label", "proposed_value": "甲省", "evidence": "test", "status": "pending", "mapping_version": "mapping-v0.2"}])
    write_csv(manifests / "mapping_conflicts.csv", ["conflict_id", "conflict_type", "source_file_id"], [])

    current_path = tmp_path / "current.parquet"
    pl.DataFrame({
        "source_city_code": ["city_1", "city_1", "unknown"],
        "platform_key": ["p1", "p1", "unknown"],
        "department": ["市 公安局", "未知", None],
        "message_date": [date(2026, 5, 1), date(2026, 5, 2), date(2027, 7, 31)],
        "source_file_id": ["sf_1", "sf_1", "sf_1"],
        "quality_flags": [[], [], ["future_message_date"]],
    }).write_parquet(current_path)

    map_path = tmp_path / "map.parquet"
    pl.DataFrame([{
        "city_code": "city_1", "name": "甲市", "record_count": 2,
        "latest_message_date": date(2026, 5, 2), "latest_quarter": "2026-Q2", "report_available": True,
    }]).write_parquet(map_path)

    output = tmp_path / "out"
    summary = generate_master_data(
        tmp_path,
        output_dir=output,
        manifests_dir=manifests,
        current_index=current_path,
        map_index=map_path,
    )
    assert summary["outputs"] == {
        "official_admin_mapping.csv": 2,
        "platform_crosswalk.csv": 1,
        "department_dictionary.csv": 2,
        "mapping_review_prioritized.csv": 1,
    }
    assert summary["current_summary"]["distinct_departments"] == 2
    assert summary["current_summary"]["latest_non_future_message_date"] == "2026-05-02"
    assert summary["reference_date"] == "2026-05-02"
    official_rows = read_csv(output / "official_admin_mapping.csv")
    assert len(official_rows) == 2
    assert list(official_rows[0])[0] == "internal_city_id"
    assert all(row["internal_city_id"] == row["internal_city_code"] for row in official_rows)
    assert official_rows[0]["official_admin_code"] == ""
    departments = read_csv(output / "department_dictionary.csv")
    assert {row["department_name"] for row in departments} == {"市 公安局", "未知"}
    assert next(row for row in departments if row["department_name"] == "市 公安局")["department_id"] == "dept_1"
    reviews = read_csv(output / "mapping_review_prioritized.csv")
    assert reviews[0]["priority_rank"] == "1"
    assert reviews[0]["map_linked"] == "True"
    report = (output / "MASTER_DATA_REPORT.md").read_text(encoding="utf-8")
    assert "35,160" in report
    assert "33,837" in report
