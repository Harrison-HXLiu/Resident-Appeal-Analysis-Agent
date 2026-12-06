from __future__ import annotations

import csv
import hashlib
import json
import sys
import threading
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import pytest

from national_agent.phase25 import admin_mapping
from national_agent.phase25.safety import output_directory_lock
from national_agent.phase25.admin_mapping import (
    CANDIDATE_FIELDS,
    audit_source,
    audit_unconfirmed_changes,
    build_candidates,
    official_name_aliases,
    parse_official_divisions,
    read_csv,
    run,
)


def _official_html() -> str:
    rows = [
        ("110000", "北京市"), ("120000", "天津市"),
        ("130000", "河北省"), ("140000", "山西省"),
        ("150000", "内蒙古自治区"), ("220000", "吉林省"),
        ("230000", "黑龙江省"), ("320000", "江苏省"),
        ("360000", "江西省"), ("420000", "湖北省"),
        ("430000", "湖南省"), ("510000", "四川省"),
        ("530000", "云南省"), ("540000", "西藏自治区"),
        ("610000", "陕西省"), ("620000", "甘肃省"),
        ("630000", "青海省"), ("650000", "新疆维吾尔自治区"),
        ("610100", "西安市"), ("220403", "西安区"), ("231005", "西安区"),
        ("130800", "承德市"), ("130821", "承德县"),
        ("220200", "吉林市"), ("654200", "塔城地区"), ("654201", "塔城市"),
        ("152200", "兴安盟"), ("230405", "兴安区"), ("450325", "兴安县"),
        ("211300", "朝阳市"), ("110105", "朝阳区"), ("220104", "朝阳区"),
        ("442000", "中山市"), ("210202", "中山区"),
        ("622901", "临夏市"), ("622921", "临夏县"), ("622900", "临夏回族自治州"),
        ("632500", "海南藏族自治州"), ("632800", "海西蒙古族藏族自治州"), ("460000", "海南省"),
        ("150303", "海南区"), ("220600", "延边朝鲜族自治州"),
        ("653100", "喀什地区"), ("653101", "喀什市"),
        ("110101", "东城区"), ("659001", "石河子市"), ("419001", "济源市*"),
    ]
    body = "".join(f"<tr><td></td><td>{code}</td><td>{name}</td></tr>" for code, name in rows)
    return "<html><table><tr><td>2024年中华人民共和国县以上行政区划代码</td></tr></table><table>" + body + "</table></html>"


def _audit(tmp_path: Path) -> tuple[Path, Path, dict]:
    source = tmp_path / "official.html"
    source.write_text(_official_html(), encoding="utf-8")
    metadata = tmp_path / "source.json"
    metadata.write_text(json.dumps({
        "source_url": "https://example.gov.cn/2024.html",
        "retrieved_at": "2026-12-01T00:00:00+08:00",
        "source_sha256": hashlib.sha256(source.read_bytes()).hexdigest(),
        "division_version": "2024", "bytes": source.stat().st_size,
    }), encoding="utf-8")
    return source, metadata, audit_source(source, metadata)


def _city(city_id: str, name: str, status: str = "ambiguous", **kwargs) -> dict[str, str]:
    row = {
        "internal_city_id": city_id, "internal_city_code": city_id,
        "internal_city_name": name, "normalized_city": name,
        "province_name": "unknown", "official_code_status": status,
        "official_admin_code": "", "official_match_level": "",
        "confirmation": "path_claim", "current_records": "100",
        "latest_quarter": "2026-Q2",
    }
    row.update({key: str(value) for key, value in kwargs.items()})
    return row


def _sources(*claims: tuple[str, str, str]) -> list[dict[str, str]]:
    return [{"city_code": city_id, "province_name": province, "relative_path": path,
             "city_confidence": confidence, "source_file_id": f"sf_{i}"}
            for i, (city_id, province, path, confidence) in enumerate(claims)]


def test_parser_keeps_six_digit_codes_and_county_and_above_levels(tmp_path: Path) -> None:
    source, _, audit = _audit(tmp_path)
    divisions = parse_official_divisions(source)
    assert len(divisions) == 47
    assert all(len(row["code"]) == 6 and row["code"].isdigit() for row in divisions)
    assert audit["source_title"] == "2024年中华人民共和国县以上行政区划代码"
    assert audit["source_scope_en"] == "county_and_above_province_prefecture_county"
    assert audit["official_access_check"]["performed_by_this_run"] is False
    assert audit["official_access_check"]["result"] == "not_performed_no_network_access"
    assert audit["historical_access_check"]["recorded_on"] == "2026-12-01"
    assert "latest_official_access_check" not in audit
    assert next(row for row in divisions if row["code"] == "659001")["admin_level_detail"] == "county_level_city"
    starred = next(row for row in divisions if row["code"] == "419001")
    assert starred["name"] == "济源市"
    assert starred["source_footnote_marker"] == "*"
    assert not any("乡" in row["name"] for row in divisions)


def test_source_metadata_hash_and_version_are_enforced(tmp_path: Path) -> None:
    source, metadata, _ = _audit(tmp_path)
    metadata.write_text(json.dumps({"source_sha256": "0" * 64, "division_version": "2024", "bytes": source.stat().st_size,
                                    "source_url": "https://example.gov.cn", "retrieved_at": "now"}), encoding="utf-8")
    with pytest.raises(ValueError, match="SHA256"):
        audit_source(source, metadata)


def test_exact_full_name_resolves_prefecture_county_ambiguity(tmp_path: Path) -> None:
    source, metadata, audit = _audit(tmp_path)
    cities = [_city("city_xian", "西安市"), _city("city_chengde", "承德市"), _city("city_jilin", "吉林市")]
    rows, summary = build_candidates(cities, parse_official_divisions(source), [], {}, audit)
    assert [row["official_admin_code"] for row in rows] == ["130800", "220200", "610100"]
    assert all(row["official_match_method"] == "exact_official_full_name" for row in rows)
    assert all(row["evidence_sufficient"] for row in rows)
    assert summary["new_evidence_sufficient_codes"] == 3


def test_autonomous_prefecture_alias_requires_province_and_corrects_county_claim(tmp_path: Path) -> None:
    source, metadata, audit = _audit(tmp_path)
    cities = [_city("city_tacheng", "塔城地区", city_level_claim="county"),
              _city("city_linxia", "临夏", province_name="甘肃省"),
              _city("city_yanbian", "延边", province_name="吉林省")]
    claims = _sources(
        ("city_tacheng", "新疆维吾尔自治区", "data/新疆/塔城地区.xlsx", "path_claim"),
        ("city_linxia", "甘肃省", "data/甘肃/临夏回族自治州.xlsx", "path_claim"),
        ("city_yanbian", "吉林省", "data/吉林/延边朝鲜族自治州.xlsx", "path_claim"),
    )
    rows, _ = build_candidates(cities, parse_official_divisions(source), claims, {}, audit)
    tacheng = next(row for row in rows if row["internal_city_id"] == "city_tacheng")
    assert tacheng["official_admin_code"] == "654200"
    assert tacheng["admin_level"] == "prefecture"
    assert tacheng["parent_admin_code"] == "650000"
    assert "corrects_internal_county_claim_to_official_prefecture" in tacheng["mapping_evidence"]
    assert next(row for row in rows if row["internal_city_id"] == "city_linxia")["official_admin_code"] == "622900"
    assert next(row for row in rows if row["internal_city_id"] == "city_yanbian")["official_admin_code"] == "220600"


def test_alias_does_not_choose_province_over_autonomous_prefecture(tmp_path: Path) -> None:
    source, metadata, audit = _audit(tmp_path)
    cities = [_city("city_hainan", "海南", province_name="青海省")]
    rows, _ = build_candidates(cities, parse_official_divisions(source), [], {}, audit)
    assert rows[0]["official_admin_code"] == "632500"
    assert rows[0]["admin_level_detail"] == "autonomous_prefecture"


def test_ambiguous_city_name_does_not_override_province_or_level(tmp_path: Path) -> None:
    source, metadata, audit = _audit(tmp_path)
    cities = [_city("city_chaoyang", "朝阳市", province_name="辽宁省")]
    rows, _ = build_candidates(cities, parse_official_divisions(source), [], {}, audit)
    assert rows[0]["official_admin_code"] == "211300"
    assert rows[0]["official_match_method"] == "exact_official_full_name"


def test_filename_candidate_is_not_evidence_sufficient(tmp_path: Path) -> None:
    source, metadata, audit = _audit(tmp_path)
    cities = [_city("city_bj", "北京.xlsx", status="no_match", province_name="北京市", current_records=224),
              _city("city_tj", "留言选登.xlsx", status="no_match", province_name="天津市", current_records=500)]
    claims = _sources(
        ("city_bj", "北京市", "data/直辖市/北京/北京.xlsx", "path_claim"),
        ("city_tj", "天津市", "data/直辖市/天津/天津_留言选登.xlsx", "path_claim"),
    )
    rows, summary = build_candidates(cities, parse_official_divisions(source), claims, {}, audit)
    beijing = next(row for row in rows if row["internal_city_id"] == "city_bj")
    tianjin = next(row for row in rows if row["internal_city_id"] == "city_tj")
    assert beijing["official_admin_code"] == "110000"
    assert beijing["official_match_status"] == "matched_unique"
    assert beijing["evidence_sufficient"] is False
    assert beijing["review_status"] == "manual_review_filename_leakage"
    assert beijing["source_attribution_status"] == "filename_leakage_requires_human_confirmation"
    assert tianjin["official_admin_code"] == ""
    assert tianjin["review_status"] == "unresolved_manual_review"
    assert summary["candidate_only_filename_review"] == 1
    audited = audit_unconfirmed_changes(rows)
    assert len(audited) == 1
    assert audited[0]["overall_review_risk"] == "high_key_attribution"
    assert audited[0]["official_name_mismatch_risk"] == "low"


def test_quarter_parser_accepts_existing_quarter_labels() -> None:
    from national_agent.phase25.admin_mapping import _quarter

    assert _quarter("2026-Q2") == "2026-Q2"
    assert _quarter("2026-05-27") == "2026-Q2"
    assert _quarter("") == ""


def test_unknown_is_never_forced(tmp_path: Path) -> None:
    source, metadata, audit = _audit(tmp_path)
    rows, summary = build_candidates([_city("unknown", "unknown", status="not_applicable")], parse_official_divisions(source), [], {}, audit)
    assert rows[0]["official_admin_code"] == ""
    assert rows[0]["official_match_status"] == "not_applicable"
    assert rows[0]["review_status"] == "unknown_not_applicable"
    assert summary["unresolved_city_keys"] == 1


def test_baseline_unique_is_preserved_and_parent_rules_are_structural(tmp_path: Path) -> None:
    source, metadata, audit = _audit(tmp_path)
    cities = [_city("city_bj", "北京市", status="matched_unique", official_admin_code="110000", official_match_level="province", official_admin_name="北京市"),
              _city("city_dc", "东城区", status="matched_unique", official_admin_code="110101", official_match_level="county", official_admin_name="东城区"),
              _city("city_shz", "石河子市", status="matched_unique", official_admin_code="659001", official_match_level="county", official_admin_name="石河子市")]
    rows, _ = build_candidates(cities, parse_official_divisions(source), [], {}, audit)
    assert rows[0]["parent_admin_code"] == ""
    assert rows[0]["review_status"] == "baseline_unique_unmodified"
    assert rows[1]["parent_admin_code"] == "110000"
    assert rows[1]["parent_basis"] == "municipality_county_parent_is_province"
    assert rows[2]["parent_admin_code"] == "650000"
    assert rows[2]["parent_basis"] == "province_direct_county_fallback_and_catalog"


def test_duplicate_official_code_keeps_stable_ids_and_does_not_inflate_net_growth(tmp_path: Path) -> None:
    source, metadata, audit = _audit(tmp_path)
    cities = [
        _city("city_full", "临夏回族自治州", status="matched_unique", official_admin_code="622900", official_match_level="prefecture", official_admin_name="临夏回族自治州"),
        _city("city_short", "临夏", status="ambiguous"),
    ]
    claims = _sources(
        ("city_full", "甘肃省", "data/甘肃/临夏回族自治州.xlsx", "confirmed"),
        ("city_short", "甘肃省", "data/甘肃/临夏回族自治州.xlsx", "confirmed"),
    )
    claims[1]["source_file_id"] = claims[0]["source_file_id"]
    rows, summary = build_candidates(cities, parse_official_divisions(source), claims, {}, audit)
    assert len(rows) == 2
    assert {row["official_admin_code"] for row in rows} == {"622900"}
    assert summary["candidate_official_matches"] == 2
    assert summary["distinct_candidate_official_codes"] == 1
    assert summary["net_new_distinct_official_codes"] == 0
    assert summary["duplicate_official_code_groups"] == 1
    assert summary["new_keys_in_duplicate_groups"] == 1
    assert all(row["internal_alias_status"] == "multiple_internal_keys_same_official_code" for row in rows)
    assert all(row["duplicate_source_overlap"] == "identical_source_file_ids" for row in rows)
    short = next(row for row in rows if row["internal_city_id"] == "city_short")
    assert short["review_status"] == "candidate_official_unique_internal_alias_review"
    assert short["adoption_action"] == "reconcile_internal_alias_and_version_before_adoption"


def test_internal_city_ids_must_remain_stable_and_unique(tmp_path: Path) -> None:
    source, metadata, audit = _audit(tmp_path)
    cities = [_city("city_xian", "西安市"), _city("city_xian", "承德市")]
    with pytest.raises(ValueError, match="internal_city_id"):
        build_candidates(cities, parse_official_divisions(source), [], {}, audit)


def test_autonomous_alias_rule_does_not_strip_ordinary_province_names() -> None:
    assert official_name_aliases("海南省") == {"海南省", "海南"}
    assert official_name_aliases("延边朝鲜族自治州") == {"延边朝鲜族自治州", "延边"}
    assert official_name_aliases("海西蒙古族藏族自治州") == {"海西蒙古族藏族自治州", "海西"}
    assert official_name_aliases("内蒙古自治区") == {"内蒙古自治区", "内蒙古"}


@pytest.mark.parametrize("protected_relative", [
    "warehouse/evidence",
    "_phase2_data_evidence/master_data",
    "national-agent/src",
    "data",
])
def test_run_rejects_protected_output_before_any_read_or_write(
    tmp_path: Path, protected_relative: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    protected = admin_mapping.WORKSPACE_ROOT / protected_relative / "_phase25_guard_probe"

    def fail_if_read(*args: object, **kwargs: object) -> None:
        raise AssertionError("input read happened before output guard")

    monkeypatch.setattr(admin_mapping, "audit_source", fail_if_read)
    with pytest.raises(ValueError, match="protected path"):
        run(output_dir=protected)
    assert not protected.exists()


def test_run_holds_output_directory_lock_across_multi_file_writes(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    source, metadata, _ = _audit(tmp_path)
    baseline_path = tmp_path / "baseline.csv"
    city = _city("city_xian", "西安市")
    with baseline_path.open("w", encoding="utf-8-sig", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=list(city))
        writer.writeheader()
        writer.writerow(city)
    sources_path = tmp_path / "sources.csv"
    sources_path.write_text("city_code,province_name,relative_path\n", encoding="utf-8-sig")
    output_dir = tmp_path / "output"
    entered = threading.Event()
    release = threading.Event()
    original_write = admin_mapping.write_csv

    def blocking_write(*args: object, **kwargs: object) -> None:
        entered.set()
        assert release.wait(timeout=5)
        original_write(*args, **kwargs)

    monkeypatch.setattr(admin_mapping, "write_csv", blocking_write)
    with ThreadPoolExecutor(max_workers=1) as pool:
        future = pool.submit(
            run, baseline_path, source, metadata, sources_path, tmp_path / "missing_map.parquet", output_dir
        )
        try:
            assert entered.wait(timeout=5)
            running = json.loads((output_dir / "RUN_STATUS.json").read_text(encoding="utf-8"))
            assert running["status"] == "RUNNING"
            assert running["incomplete"] is True
            assert running["generation"]
            assert running["input_manifest"]["official.html"]["exists"] is True
            with pytest.raises(TimeoutError):
                with output_directory_lock(output_dir, timeout=0.05):
                    pass
        finally:
            release.set()
        assert future.result(timeout=5)["candidate_official_matches"] == 1
    completed = json.loads((output_dir / "RUN_STATUS.json").read_text(encoding="utf-8"))
    assert completed["status"] == "COMPLETED"
    assert completed["incomplete"] is False
    assert completed["generation"] == running["generation"]
    assert completed["output_manifest"]["admin_mapping_candidate_v1.1.csv"]["exists"] is True
    assert (output_dir / ".phase25-output.lock").exists()


def test_cli_rejects_protected_output_with_nonzero_exit(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    protected = admin_mapping.WORKSPACE_ROOT / "warehouse/evidence/_phase25_guard_probe"
    monkeypatch.setattr(sys, "argv", ["admin_mapping", "--output", str(protected)])
    with pytest.raises(SystemExit) as excinfo:
        admin_mapping.main()
    assert excinfo.value.code == 2
    assert "protected path" in capsys.readouterr().err
    assert not protected.exists()


def test_failed_run_writes_incomplete_status_and_partial_manifest(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    source, metadata, _ = _audit(tmp_path)
    baseline_path = tmp_path / "baseline.csv"
    city = _city("city_xian", "西安市")
    with baseline_path.open("w", encoding="utf-8-sig", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=list(city))
        writer.writeheader()
        writer.writerow(city)
    sources_path = tmp_path / "sources.csv"
    sources_path.write_text("city_code,province_name,relative_path\n", encoding="utf-8-sig")
    output_dir = tmp_path / "output"

    def partial_then_fail(path: Path, *args: object, **kwargs: object) -> None:
        path.write_text("partial", encoding="utf-8")
        raise RuntimeError("synthetic partial failure")

    monkeypatch.setattr(admin_mapping, "write_csv", partial_then_fail)
    with pytest.raises(RuntimeError, match="synthetic partial failure"):
        run(baseline_path, source, metadata, sources_path, tmp_path / "missing_map.parquet", output_dir)
    status = json.loads((output_dir / "RUN_STATUS.json").read_text(encoding="utf-8"))
    assert status["status"] == "FAILED"
    assert status["incomplete"] is True
    assert status["generation"]
    assert status["error"] == {"type": "RuntimeError", "message": "synthetic partial failure"}
    assert status["output_manifest"]["admin_mapping_candidate_v1.1.csv"]["exists"] is True
    assert status["output_manifest"]["admin_mapping_candidate_v1.1.csv"]["sha256"]


def test_end_to_end_outputs_are_complete_and_separate_from_production(tmp_path: Path) -> None:
    source, metadata, _ = _audit(tmp_path)
    baseline_path = tmp_path / "baseline.csv"
    with baseline_path.open("w", encoding="utf-8-sig", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=list(_city("city_xian", "西安市")))
        writer.writeheader()
        writer.writerows([_city("city_xian", "西安市"), _city("unknown", "unknown", status="not_applicable", current_records=0)])
    sources_path = tmp_path / "sources.csv"
    sources_path.write_text("city_code,province_name,relative_path\n", encoding="utf-8-sig")
    output = tmp_path / "admin"
    summary = run(baseline_path, source, metadata, sources_path, tmp_path / "missing_map.parquet", output)
    assert summary["baseline_city_keys"] == 2
    assert summary["candidate_official_matches"] == 1
    assert summary["new_evidence_sufficient_codes"] == 1
    assert summary["worker_count"] == 1
    candidates = read_csv(output / "admin_mapping_candidate_v1.1.csv")
    assert len(candidates) == 2
    assert list(candidates[0]) == CANDIDATE_FIELDS
    assert (output / "ADMIN_MAPPING_FINAL_REVIEW.md").exists()
    assert (output / "admin_mapping_changes.csv").exists()
    changes = read_csv(output / "admin_mapping_changes.csv")
    assert changes[0]["change_type"] == "new_official_code_candidate"
    assert (output / "unresolved_city_mapping.csv").exists()
    status = json.loads((output / "RUN_STATUS.json").read_text(encoding="utf-8"))
    assert status["status"] == "COMPLETED"
    assert status["incomplete"] is False
    assert status["manifest_kind"] == "input_output_file_manifest"
    assert status["snapshot"] is None
    assert status["input_manifest"]["official.html"]["sha256"]
    assert set(status["output_manifest"]) == set(admin_mapping.ADMIN_OUTPUT_FILES)
    assert not (tmp_path / "_phase2_data_evidence").exists()
