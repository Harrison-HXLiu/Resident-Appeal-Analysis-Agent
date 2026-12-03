from __future__ import annotations

import csv
import sys
from pathlib import Path

import polars as pl
import pytest

SRC = Path(__file__).resolve().parents[1] / "src"
if str(SRC) not in sys.path:
    sys.path.insert(0, str(SRC))

from national_agent.phase2.dedupe import (  # noqa: E402
    D2,
    D3,
    build_city_quarter_impact,
    build_d2_groups,
    build_d3_analysis,
    build_review_pairs_resolved,
    candidate_rule_catalog,
    check_identity_scopes,
    load_slim_enriched,
    select_review_groups,
    write_report,
)
from national_agent.phase2.lineage import _overlap_pair_counts, load_registry, referenced_source_ids  # noqa: E402


def _write_csv(path: Path, fieldnames: list[str], rows: list[dict]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8-sig", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=fieldnames)
        writer.writeheader()
        writer.writerows(rows)


def _registry() -> list[dict]:
    return [
        {
            "source_file_id": "sf_a",
            "relative_path": "data/summary/a.xlsx",
            "source_role": "summary_dataset",
            "source_rank": "3",
            "actual_records": "3",
            "city_code": "city_a",
            "city_name": "甲市",
            "mapping_evidence": "data/summary/a.xlsx; data/crawler/a.jsonl",
        },
        {
            "source_file_id": "sf_b",
            "relative_path": "data/crawler/a.jsonl",
            "source_role": "jsonl_primary",
            "source_rank": "1",
            "actual_records": "3",
            "city_code": "city_a",
            "city_name": "甲市",
            "mapping_evidence": "data/crawler/a.jsonl",
        },
        {
            "source_file_id": "sf_c",
            "relative_path": "data/crawler/b.jsonl",
            "source_role": "crawler_data",
            "source_rank": "2",
            "actual_records": "2",
            "city_code": "city_b",
            "city_name": "乙市",
            "mapping_evidence": "data/crawler/b.jsonl",
        },
    ]


def _enriched_fixture(path: Path) -> list[dict]:
    rows = [
        {
            "source_observation_id": "obs_d2_a",
            "source_file_id": "sf_a",
            "source_city_code": "city_a",
            "quarter": "2026-Q1",
            "content_hash": "content_d2",
            "identity_key_type": "source_raw_hash",
            "platform_key": "unknown",
            "title": "同一标题",
            "body": "同一正文，电话13812345678，邮箱test@example.com，链接https://example.com/a/1",
            "reply_body": "回复内容",
            "department": "甲部门",
        },
        {
            "source_observation_id": "obs_d2_b",
            "source_file_id": "sf_b",
            "source_city_code": "city_a",
            "quarter": "2026-Q1",
            "content_hash": "content_d2",
            "identity_key_type": "source_raw_hash",
            "platform_key": "unknown",
            "title": "同一标题",
            "body": "同一正文，电话13812345678，邮箱test@example.com，链接https://example.com/a/1",
            "reply_body": "回复内容",
            "department": "甲部门",
        },
        {
            "source_observation_id": "obs_d3_tb_a",
            "source_file_id": "sf_a",
            "source_city_code": "city_a",
            "quarter": "2026-Q1",
            "content_hash": "content_d3_tb_a",
            "identity_key_type": "source_raw_hash",
            "platform_key": "unknown",
            "title": "版本标题",
            "body": "版本正文",
            "reply_body": "旧回复",
            "department": "甲部门",
        },
        {
            "source_observation_id": "obs_d3_tb_b",
            "source_file_id": "sf_b",
            "source_city_code": "city_a",
            "quarter": "2026-Q1",
            "content_hash": "content_d3_tb_b",
            "identity_key_type": "source_raw_hash",
            "platform_key": "unknown",
            "title": "版本标题",
            "body": "版本正文",
            "reply_body": "新回复",
            "department": "甲部门",
        },
        {
            "source_observation_id": "obs_d3_body_a",
            "source_file_id": "sf_a",
            "source_city_code": "city_b",
            "quarter": "2026-Q2",
            "content_hash": "content_d3_body_a",
            "identity_key_type": "source_raw_hash",
            "platform_key": "unknown",
            "title": "标题一",
            "body": "共同正文",
            "reply_body": "回复一",
            "department": "乙部门",
        },
        {
            "source_observation_id": "obs_d3_body_b",
            "source_file_id": "sf_c",
            "source_city_code": "city_b",
            "quarter": "2026-Q2",
            "content_hash": "content_d3_body_b",
            "identity_key_type": "source_raw_hash",
            "platform_key": "unknown",
            "title": "标题二",
            "body": "共同正文",
            "reply_body": "回复二",
            "department": "乙部门",
        },
    ]
    pl.DataFrame(rows).write_parquet(path)
    return rows


def test_lineage_references_require_exact_registry_path() -> None:
    path_to_id = {"data/summary/a.xlsx": "sf_a", "data/crawler/a.jsonl": "sf_b"}
    assert referenced_source_ids("evidence; data/crawler/a.jsonl:L1(3行)", path_to_id) == ["sf_b"]
    assert referenced_source_ids("data/crawler/a.jsonl.backup", path_to_id) == []


def test_load_registry_merges_source_city_mapping_evidence(tmp_path: Path) -> None:
    manifests = tmp_path / "manifests"
    _write_csv(
        manifests / "source_file_registry.csv",
        ["source_file_id", "relative_path", "mapping_evidence", "mapping_status"],
        [{"source_file_id": "sf_a", "relative_path": "data/a.xlsx", "mapping_evidence": "registry evidence", "mapping_status": "mapped"}],
    )
    _write_csv(
        manifests / "source_city_mapping.csv",
        ["mapping_id", "source_file_id", "mapping_method", "mapping_evidence", "review_status"],
        [{"mapping_id": "map_a", "source_file_id": "sf_a", "mapping_method": "exact_path", "mapping_evidence": "mapping evidence", "review_status": "accepted"}],
    )
    rows = load_registry(tmp_path)
    assert rows[0]["lineage_evidence"] == "registry evidence; mapping evidence"
    assert rows[0]["source_city_mapping_review_status"] == "accepted"


def test_lineage_overlap_pair_counts_are_cross_file(tmp_path: Path) -> None:
    path = tmp_path / "silver.parquet"
    pl.DataFrame(
        {
            "content_hash": ["c1", "c1", "c2", "c2", "c3"],
            "source_file_id": ["sf_a", "sf_b", "sf_b", "sf_c", "sf_a"],
        }
    ).write_parquet(path)
    counts, groups, large = _overlap_pair_counts([path], "content_hash")
    assert counts[("sf_a", "sf_b")] == 1
    assert counts[("sf_b", "sf_c")] == 1
    assert groups == 2
    assert large == 0


def test_d2_d3_are_sequential_candidates_without_auto_merge(tmp_path: Path) -> None:
    enriched = _enriched_fixture(tmp_path / "enriched.parquet")
    slim = load_slim_enriched([tmp_path / "enriched.parquet"], _registry())
    d2 = build_d2_groups(slim)
    d3, d3_records = build_d3_analysis(slim, d2)
    assert d2.height == 1
    assert int(d2.select(pl.col("candidate_records").sum()).item()) == 2
    assert d3.height == 2
    assert int(d3.select(pl.col("candidate_records").sum()).item()) == 4
    assert set(d2.get_column("content_hash").to_list()).isdisjoint(set(d3_records.get_column("content_hash").to_list()))
    rules = {row["stage"]: row for row in candidate_rule_catalog() if row["stage"] in {D2, D3}}
    assert rules[D2]["auto_merge"] == "false"
    assert rules[D3]["auto_merge"] == "false"


def test_city_quarter_impact_is_scenario_only(tmp_path: Path) -> None:
    _enriched_fixture(tmp_path / "enriched.parquet")
    silver = tmp_path / "silver.parquet"
    pl.DataFrame(
        {
            "source_city_code": ["city_a", "city_a", "city_a", "city_b", "city_b", "city_b"],
            "message_date": [__import__("datetime").date(2026, 1, 1)] * 3 + [__import__("datetime").date(2026, 4, 1)] * 3,
        }
    ).write_parquet(silver)
    slim = load_slim_enriched([tmp_path / "enriched.parquet"], _registry())
    d2 = build_d2_groups(slim)
    d3, d3_records = build_d3_analysis(slim, d2)
    impact = build_city_quarter_impact([silver], slim, d2, d3_records, _registry())
    assert impact.height == 2
    assert set(impact.get_column("scenario_status").to_list()) == {"scenario_only_not_applied"}
    assert int(impact.filter(pl.col("city_code") == "city_a").select(pl.col("d2_candidate_records").sum()).item()) == 2


def test_identity_scope_checks_detect_url_id_and_fallback_violations(tmp_path: Path) -> None:
    path = tmp_path / "silver.parquet"
    pl.DataFrame(
        {
            "identity_key_type": ["original_link", "original_link", "platform_message_id", "platform_message_id", "source_raw_hash", "source_raw_hash"],
            "identity_key": ["url1", "url1", "id1", "id1", "raw1", "raw1"],
            "platform_key": ["p1", "p2", "p1", "p1", "unknown", "unknown"],
            "source_city_code": ["city_a", "city_a", "city_a", "city_b", "city_a", "city_a"],
            "source_file_id": ["sf_a", "sf_b", "sf_a", "sf_b", "sf_a", "sf_b"],
            "quality_flags": [["unstable_original_link"], [], [], [], [], []],
        }
    ).write_parquet(path)
    checks = check_identity_scopes([path])
    assert checks["original_link"]["scope_violation_groups"] == 1
    assert checks["platform_message_id"]["scope_violation_groups"] == 1
    assert checks["source_raw_hash"]["scope_violation_groups"] == 1
    assert checks["unstable_original_link_observations"] == 1


def test_review_pairs_are_masked_and_pending(tmp_path: Path) -> None:
    enriched = _enriched_fixture(tmp_path / "enriched.parquet")
    slim = load_slim_enriched([tmp_path / "enriched.parquet"], _registry())
    d2 = build_d2_groups(slim)
    d3, d3_records = build_d3_analysis(slim, d2)
    selected = select_review_groups(d2, d3, target=3)
    assert selected.height == 3
    d2_keys = d2.filter(pl.col("group_id").is_in(selected.filter(pl.col("candidate_stage") == D2).get_column("group_id").to_list())).select(["group_id", "content_hash"])
    d3_keys = d3.filter(pl.col("group_id").is_in(selected.filter(pl.col("candidate_stage") == D3).get_column("group_id").to_list())).select(["d3_basis", "d3_key"])
    rows = build_review_pairs_resolved([tmp_path / "enriched.parquet"], slim, d2_keys, d3_keys, d3_records, d2, d3)
    assert len(rows) == 3
    serialized = " ".join(str(value) for row in rows for value in row.values())
    assert "13812345678" not in serialized
    assert "test@example.com" not in serialized
    assert "https://example.com/a/1" not in serialized
    assert all(row["review_status"] == "pending_human_review" for row in rows)
    assert all(row["proposed_action"] == "no_auto_merge" for row in rows)


def test_report_ignores_scope_policy_metadata(tmp_path: Path) -> None:
    comparison = [
        {"stage": "D0_RAW_OBSERVATION", "input_records": 2, "output_or_candidate_records": 2, "candidate_groups": 0, "reduction_vs_input": 0, "auto_merge": "false", "status": "observed"},
        {"stage": "D1_STRONG_IDENTITY_CURRENT", "input_records": 2, "output_or_candidate_records": 2, "candidate_groups": 2, "reduction_vs_input": 0, "auto_merge": "true_phase1_existing", "status": "observed"},
        {"stage": D2, "input_records": 2, "output_or_candidate_records": 2, "candidate_groups": 1, "reduction_vs_input": 1, "scenario_records_after_stage": 1, "auto_merge": "false", "status": "candidate_only_not_applied"},
        {"stage": D3, "input_records": 0, "output_or_candidate_records": 0, "candidate_groups": 0, "reduction_vs_input": 0, "scenario_records_after_stage": 1, "auto_merge": "false", "status": "candidate_only_not_applied"},
    ]
    scope_checks = {
        "original_link": {"identity_groups": 1, "observations": 2, "scope_violation_groups": 0, "max_platform_count": 1, "max_city_count": 1, "max_source_file_count": 1},
        "platform_message_id": {"identity_groups": 0, "observations": 0, "scope_violation_groups": 0, "max_platform_count": 0, "max_city_count": 0, "max_source_file_count": 0},
        "source_raw_hash": {"identity_groups": 0, "observations": 0, "scope_violation_groups": 0, "max_platform_count": 0, "max_city_count": 0, "max_source_file_count": 0},
        "scope_policy": {"original_link": "global"},
        "unstable_original_link_observations": 0,
    }
    impact = pl.DataFrame({
        "city_code": ["city_a"], "quarter": ["2026-Q1"], "d0_observations": [2], "d1_current_records": [2],
        "d2_candidate_records": [2], "d3_candidate_records": [0], "d1_after_d2_d3_scenario": [1],
    })
    strata = pl.DataFrame({"candidate_stage": [D2], "role_pattern": ["same_role:summary_dataset"], "city_quarter_span": ["single_city_quarter"], "candidate_groups": [1], "candidate_records": [2]})
    lineage_summary = {
        "registry_files": 1, "role_files": {"summary_dataset": 1}, "lineage_rows": 1, "root_rows": 1,
        "mapping_evidence_edges": 0, "content_overlap_edges": 0, "identity_overlap_edges": 0,
        "source_priority_semantics": "lower rank wins", "source_rank_ranges": {"summary_dataset": [1, 1]},
        "role_pair_evidence_counts": [],
    }
    write_report(tmp_path, lineage_summary, comparison, scope_checks, impact, [], strata, {"summary_dataset": {"d0": 2, "d1": 2}})
    report = (tmp_path / "DEDUPE_AND_VERSION_REPORT.md").read_text(encoding="utf-8")
    assert "original_link" in report
    assert "scope_policy" not in report
