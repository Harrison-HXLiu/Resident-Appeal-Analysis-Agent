from __future__ import annotations

import csv
import json
import os
import subprocess
import uuid
from contextlib import contextmanager
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from national_agent.phase25 import privacy_review as review


SYNTHETIC_CASES = review.synthetic_regression_cases()
CASE_BY_ID = {case["case_id"]: case for case in SYNTHETIC_CASES}


@pytest.fixture
def sufficient_overlay_resources(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(review, "_free_memory_bytes", lambda: 8 * 1024**3)


def _synthetic_overlay_row(identifier: str, **changes: object) -> dict:
    row = {
        "message_id": identifier, "content_hash": f"hash-{identifier}", "city_code": "000000",
        "post_date": date(2026, 12, 1), "ctype_raw": "咨询", "schema_version": "v1",
        "cleaning_version": "v1", "classification_status": "not_run", "is_current": True,
        "valid_for_text_analysis": True, "title": "公共咨询", "content": "请说明办理时间", "reply": "已收悉",
    }
    row.update(changes)
    return row


def _synthetic_overlay_candidate(tmp_path: Path, rows: list[dict]) -> tuple[Path, Path, Path]:
    candidate = tmp_path / "candidate"
    snapshot = candidate / "snapshots" / "test"
    standard = snapshot / "datasets" / "standard_observations"
    classification = snapshot / "datasets" / "classification_input"
    standard.mkdir(parents=True)
    classification.mkdir(parents=True)
    (candidate / "CURRENT").write_text("snapshots/test", encoding="utf-8")
    (snapshot / "manifest.json").write_text(json.dumps({"output": {"rows": len(rows)}}), encoding="utf-8")
    base_schema = pa.schema([
        ("message_id", pa.string()), ("content_hash", pa.string()), ("title_masked", pa.string()),
        ("content_masked", pa.string()), ("city_code", pa.string()), ("post_date", pa.date32()),
        ("ctype_raw", pa.string()), ("schema_version", pa.string()), ("cleaning_version", pa.string()),
        ("classification_status", pa.string()),
    ])
    for index, row in enumerate(rows):
        name = f"part-{index:05d}.parquet"
        pq.write_table(pa.Table.from_pylist([row]), standard / name)
        base_row = {key: row.get(key) for key in base_schema.names}
        base_row.update({"title_masked": row["title"], "content_masked": row["content"]})
        pq.write_table(pa.Table.from_pylist([base_row], schema=base_schema), classification / name)
    return candidate, standard, classification


def _synthetic_persisted_overlay_row(row: dict) -> dict:
    persisted = {name: row.get(name) for name in review.OVERLAY_COLUMNS}
    masked = {name: str(row.get(name) or "") for name in review.TEXT_COLUMNS}
    persisted.update({f"{name}_masked": value for name, value in masked.items()})
    persisted.update({
        "privacy_version": review.rules_version(),
        "classification_input_hash": review.classification_input_hash(row, masked),
        "source_content_hash": row["content_hash"],
        "privacy_status": "deterministic_masked_pending_case_review",
    })
    return persisted


def _synthetic_checkpoint_case(tmp_path: Path, completed_count: int = 1, total: int = 2) -> dict:
    rows = [_synthetic_overlay_row(f"synthetic-resume-{index}") for index in range(total)]
    candidate, standard, classification = _synthetic_overlay_candidate(tmp_path, rows)
    output = tmp_path / "overlay"
    staging = tmp_path / ".overlay.staging-test"
    staging.mkdir()
    schema = review._overlay_schema(candidate, "test")
    records = []
    completed = []
    for index, row in enumerate(rows[:completed_count]):
        relative = f"part-{index:05d}.parquet"
        part = staging / relative
        pq.write_table(pa.Table.from_pylist([_synthetic_persisted_overlay_row(row)], schema=schema), part)
        records.append({"path": relative, "rows": 1, "bytes": part.stat().st_size, "sha256": review._sha256_file(part)})
        completed.append({"source_index": index, "source_file": f"part-{index:05d}.parquet", "source_row_group": None})
    checkpoint = {
        "schema_version": "1.0", "staging_path": str(staging.resolve()), "formal_overlay": False,
        "resume_authorized": False,
        "files": records, "completed_task_keys": completed, "rows_written": completed_count,
    }
    (staging / "checkpoint_manifest.json").write_text(json.dumps(checkpoint), encoding="utf-8")
    return {
        "candidate": candidate, "standard": standard, "classification": classification, "output": output,
        "staging": staging, "schema": schema, "checkpoint": checkpoint, "rows": rows,
    }


def _synthetic_resume_window(*, run_id: str = "synthetic-window", hours: int = 6) -> dict:
    now = datetime.now(timezone.utc)
    return {
        "isolate_overlay_source_files": True, "run_id": run_id, "started_at": now.isoformat(),
        "deadline": (now + timedelta(hours=hours)).isoformat(),
        "max_runtime_seconds": hours * 3600, "finalization_reserve_seconds": 900,
    }


def _synthetic_semantic_audit(tmp_path: Path, **changes: object) -> Path:
    payload = {"status": "PASS", "rules_version": review.rules_version(), "partial_smoke_run": False}
    payload.update(changes)
    path = tmp_path / f"synthetic-semantic-audit-{uuid.uuid4().hex[:8]}.json"
    path.write_text(json.dumps(payload), encoding="utf-8")
    return path


def _authorize_synthetic_resume(case: dict, window: dict, tmp_path: Path, **audit_changes: object) -> dict:
    return review.authorize_overlay_resume(
        staging=case["staging"], execution_window=window,
        semantic_audit=_synthetic_semantic_audit(tmp_path, **audit_changes),
        authorized_by="synthetic-project-owner",
    )


def _fake_overlay_child_for_row(row: dict, calls: list[str]):
    def run(command: list[str], **kwargs: object) -> subprocess.CompletedProcess[str]:
        source = Path(command[command.index("--overlay-source") + 1])
        calls.append(source.name)
        output = Path(command[command.index("--overlay-output") + 1])
        child_staging = output.with_name(f".{output.name}.staging-test")
        child_staging.mkdir()
        part = child_staging / "part-00000.parquet"
        schema = pa.schema([
            ("message_id", pa.string()), ("content_hash", pa.string()), ("title_masked", pa.string()),
            ("content_masked", pa.string()), ("city_code", pa.string()), ("post_date", pa.date32()),
            ("ctype_raw", pa.string()), ("schema_version", pa.string()), ("cleaning_version", pa.string()),
            ("classification_status", pa.string()), ("reply_masked", pa.string()), ("privacy_version", pa.string()),
            ("classification_input_hash", pa.string()), ("source_content_hash", pa.string()), ("privacy_status", pa.string()),
        ])
        pq.write_table(pa.Table.from_pylist([_synthetic_persisted_overlay_row(row)], schema=schema), part)
        payload = {
            "status": "SHARD_BUILT_PENDING_PARENT_VERIFICATION", "rows_written": 1, "expected_rows": 1,
            "files": [{"path": part.name, "rows": 1, "bytes": part.stat().st_size, "sha256": review._sha256_file(part)}],
            "output_path": str(child_staging), "resources": {"peak_working_set_bytes": 1024},
            "leak_scan": {"source_rows_scanned": 1, "batches_written": 1, "persisted_rows_scanned": 1,
                          "persisted_records_with_independent_pii_signals": 0},
        }
        return subprocess.CompletedProcess(command, 0, json.dumps(payload), "")
    return run


def test_overlay_resume_skips_completed_tasks_and_replays_all_sources(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, sufficient_overlay_resources: None,
) -> None:
    case = _synthetic_checkpoint_case(tmp_path)
    window = _synthetic_resume_window()
    _authorize_synthetic_resume(case, window, tmp_path)
    calls: list[str] = []
    monkeypatch.setattr(review.subprocess, "run", _fake_overlay_child_for_row(case["rows"][1], calls))
    monkeypatch.setattr(review, "_reconcile_overlay_keys", lambda *args, **kwargs: {
        "all_zero": True, "missing": 0, "extra": 0, "content_hash_mismatch": 0,
    })
    result = review.build_classification_overlay(
        candidate_root=case["candidate"], output_dir=case["output"], require_start_window=False,
        execution_window=window, resume_staging=case["staging"],
    )
    assert calls == ["part-00001.parquet"]
    assert result["rows_written"] == result["expected_rows"] == 2
    assert result["leak_scan"]["source_rows_scanned"] == 2
    assert result["leak_scan"]["persisted_rows_scanned"] == 2
    assert result["leak_scan"]["batches_written"] == 2
    assert result["verification"]["verified"] is True
    assert case["output"].is_dir() and not case["staging"].exists()
    persisted = pq.read_table(case["output"] / "part-00001.parquet", columns=["message_id", "privacy_version"])
    assert persisted.column("message_id")[0].as_py() == "synthetic-resume-1"
    assert persisted.column("privacy_version")[0].as_py() == review.rules_version()


@pytest.mark.parametrize(
    ("mutation", "message"),
    [
        ("missing", "缺少checkpoint"),
        ("formal", "不得声明为正式"),
        ("path", "目录不匹配"),
        ("hash", "字节数或哈希"),
        ("rows", "行数不一致"),
        ("schema", "schema或行数"),
        ("pii", "持久化PII"),
        ("version", "隐私规则版本"),
        ("duplicate", "缺失或重复"),
        ("extra_part", "文件集合不一致"),
    ],
)
def test_overlay_checkpoint_rejects_invalid_or_tampered_state(
    tmp_path: Path, mutation: str, message: str,
) -> None:
    case = _synthetic_checkpoint_case(tmp_path)
    staging = case["staging"]
    checkpoint = case["checkpoint"]
    manifest_path = staging / "checkpoint_manifest.json"
    if mutation == "missing":
        manifest_path.unlink()
    elif mutation == "formal":
        checkpoint["formal_overlay"] = True
    elif mutation == "path":
        checkpoint["staging_path"] = str((tmp_path / "elsewhere").resolve())
    elif mutation == "hash":
        checkpoint["files"][0]["sha256"] = "0" * 64
    elif mutation == "rows":
        checkpoint["files"][0]["rows"] = 2
    elif mutation == "duplicate":
        checkpoint["files"].append(dict(checkpoint["files"][0]))
    elif mutation == "extra_part":
        (staging / "part-99999.parquet").write_bytes(b"synthetic-extra")
    else:
        part = staging / "part-00000.parquet"
        row = _synthetic_persisted_overlay_row(case["rows"][0])
        if mutation == "pii":
            row["reply_masked"] = "请回电13999990000"
        elif mutation == "version":
            row["privacy_version"] = "privacy-v0.0.0"
        elif mutation == "schema":
            row["reply_masked"] = 7
        write_schema = case["schema"]
        if mutation == "schema":
            write_schema = pa.schema([
                field if field.name != "reply_masked" else pa.field("reply_masked", pa.int64())
                for field in case["schema"]
            ])
        pq.write_table(pa.Table.from_pylist([row], schema=write_schema), part)
        checkpoint["files"][0].update({"bytes": part.stat().st_size, "sha256": review._sha256_file(part)})
    if mutation != "missing":
        manifest_path.write_text(json.dumps(checkpoint), encoding="utf-8")
    with pytest.raises(RuntimeError, match=message):
        review._load_overlay_checkpoint(staging, case["schema"], 100, lambda phase: None)


def test_overlay_resume_rejects_non_prefix_completed_tasks_before_child_start(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, sufficient_overlay_resources: None,
) -> None:
    case = _synthetic_checkpoint_case(tmp_path)
    case["checkpoint"]["completed_task_keys"][0]["source_index"] = 1
    case["checkpoint"]["completed_task_keys"][0]["source_file"] = "part-00001.parquet"
    (case["staging"] / "checkpoint_manifest.json").write_text(json.dumps(case["checkpoint"]), encoding="utf-8")
    window = _synthetic_resume_window()
    _authorize_synthetic_resume(case, window, tmp_path)

    def unexpected_child(*args: object, **kwargs: object):
        raise AssertionError("invalid checkpoint must not start a child")

    monkeypatch.setattr(review.subprocess, "run", unexpected_child)
    with pytest.raises(RuntimeError, match="严格前缀"):
        review.build_classification_overlay(
            candidate_root=case["candidate"], output_dir=case["output"], require_start_window=False,
            execution_window=window, resume_staging=case["staging"],
        )


def test_overlay_resume_rejects_wrong_staging_directory(tmp_path: Path) -> None:
    output = tmp_path / "overlay"
    outside = tmp_path / ".other.staging-test"
    outside.mkdir()
    with pytest.raises(RuntimeError, match="路径越界"):
        review._resume_staging_path(output, outside)
    with pytest.raises(RuntimeError, match="不存在"):
        review._resume_staging_path(output, tmp_path / ".overlay.staging-missing")


def test_overlay_resume_still_enforces_finalization_reserve(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, sufficient_overlay_resources: None,
) -> None:
    from datetime import datetime, timedelta, timezone

    case = _synthetic_checkpoint_case(tmp_path, completed_count=2)
    now = datetime.now(timezone.utc)
    window = {
        "isolate_overlay_source_files": True, "run_id": "synthetic-reserve-window",
        "started_at": now.isoformat(),
        "deadline": (now + timedelta(seconds=60)).isoformat(), "max_runtime_seconds": 3600,
        "finalization_reserve_seconds": 1800,
    }
    _authorize_synthetic_resume(case, window, tmp_path)

    def unexpected_child(*args: object, **kwargs: object):
        raise AssertionError("completed checkpoint must not start a child")

    monkeypatch.setattr(review.subprocess, "run", unexpected_child)
    with pytest.raises(RuntimeError, match="insufficient_finalization_reserve"):
        review.build_classification_overlay(
            candidate_root=case["candidate"], output_dir=case["output"], require_start_window=False,
            execution_window=window, resume_staging=case["staging"],
        )
    assert not case["output"].exists()
    assert case["staging"].is_dir()


def test_overlay_resume_source_replay_reconstructs_counters_once_per_row(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    rows = [
        _synthetic_overlay_row("synthetic-replay-pii", title="手机13999990000"),
        _synthetic_overlay_row("synthetic-replay-filtered", is_current=False),
    ]
    candidate, standard, _ = _synthetic_overlay_candidate(tmp_path, rows)
    source = sorted(standard.glob("part-*.parquet"))
    monkeypatch.setattr(review, "redact_record", lambda row: (
        {**row, "title_masked": row["title"], "content_masked": row["content"], "reply_masked": row["reply"]}, [],
    ))
    original = review._independent_findings
    scanned: list[str] = []

    def recording(text: str):
        scanned.append(text)
        return original(text)

    monkeypatch.setattr(review, "_independent_findings", recording)
    phases: list[str] = []

    def record_phase(phase: str, **kwargs: object) -> None:
        phases.append(phase)

    audit, categories = review._replay_overlay_source_audit(
        [(0, source[0], None), (1, source[1], None)], 100, record_phase,
    )
    assert audit["source_rows_scanned"] == 2
    assert audit["records_with_residual_high_confidence_pii"] == 1
    assert categories == {"phone": 1}
    # One joined-text scan per row; the single residual row additionally runs the
    # four per-column classification scans that adjudicate join-contract artifacts.
    assert len(scanned) == 5
    assert phases.count("overlay_resume_source_row") == 2


def test_overlay_resume_requires_independent_authorization_record(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, sufficient_overlay_resources: None,
) -> None:
    case = _synthetic_checkpoint_case(tmp_path)

    def unexpected_child(*args: object, **kwargs: object):
        raise AssertionError("unauthorized resume must not start a child")

    monkeypatch.setattr(review.subprocess, "run", unexpected_child)
    with pytest.raises(RuntimeError, match="缺少独立授权记录"):
        review.build_classification_overlay(
            candidate_root=case["candidate"], output_dir=case["output"], require_start_window=False,
            execution_window=_synthetic_resume_window(), resume_staging=case["staging"],
        )
    assert not case["output"].exists()


@pytest.mark.parametrize(
    ("mutation", "message"),
    [
        ("expired_window", "窗口已过期"),
        ("failed_audit", "语义审计未通过"),
        ("smoke_audit", "语义审计未通过"),
        ("foreign_rules_audit", "语义审计未通过"),
        ("missing_run_id", "需要执行窗口run_id"),
        ("anonymous", "必须记录授权来源"),
        ("missing_checkpoint_copy", "已复制的checkpoint"),
        ("missing_audit", "语义审计证据不存在"),
    ],
)
def test_overlay_resume_authorization_refuses_unbound_or_stale_records(
    tmp_path: Path, mutation: str, message: str,
) -> None:
    case = _synthetic_checkpoint_case(tmp_path)
    window = _synthetic_resume_window()
    audit = _synthetic_semantic_audit(tmp_path)
    authorized_by = "synthetic-project-owner"
    if mutation == "expired_window":
        window["deadline"] = (datetime.now(timezone.utc) - timedelta(seconds=1)).isoformat()
    elif mutation == "failed_audit":
        audit = _synthetic_semantic_audit(tmp_path, status="FAIL")
    elif mutation == "smoke_audit":
        audit = _synthetic_semantic_audit(tmp_path, partial_smoke_run=True)
    elif mutation == "foreign_rules_audit":
        audit = _synthetic_semantic_audit(tmp_path, rules_version="privacy-v9.9.9")
    elif mutation == "missing_run_id":
        window.pop("run_id")
    elif mutation == "anonymous":
        authorized_by = "  "
    elif mutation == "missing_checkpoint_copy":
        (case["staging"] / "checkpoint_manifest.json").unlink()
    elif mutation == "missing_audit":
        audit.unlink()
    with pytest.raises(RuntimeError, match=message):
        review.authorize_overlay_resume(
            staging=case["staging"], execution_window=window, semantic_audit=audit,
            authorized_by=authorized_by,
        )


@pytest.mark.parametrize(
    ("mutation", "message"),
    [
        ("deleted_record", "缺少独立授权记录"),
        ("revoked", "未声明授权"),
        ("audit_tampered", "语义审计证据缺失或哈希不一致"),
        ("checkpoint_tampered", "checkpoint哈希不一致"),
        ("foreign_run_id", "与当前执行窗口run_id不一致"),
        ("foreign_deadline", "与当前执行窗口deadline不一致"),
        ("foreign_rules", "授权隐私规则版本已变化"),
    ],
)
def test_overlay_resume_rejects_authorization_drift_at_build_time(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, mutation: str, message: str,
    sufficient_overlay_resources: None,
) -> None:
    case = _synthetic_checkpoint_case(tmp_path)
    window = _synthetic_resume_window()
    audit = _synthetic_semantic_audit(tmp_path)
    review.authorize_overlay_resume(
        staging=case["staging"], execution_window=window, semantic_audit=audit,
        authorized_by="synthetic-project-owner",
    )
    record_path = case["staging"] / "resume_authorization.json"
    record = json.loads(record_path.read_text(encoding="utf-8"))
    if mutation == "deleted_record":
        record_path.unlink()
    elif mutation == "revoked":
        record["resume_authorized"] = False
        record_path.write_text(json.dumps(record), encoding="utf-8")
    elif mutation == "audit_tampered":
        audit.write_text(json.dumps({"status": "PASS", "rules_version": review.rules_version()}), encoding="utf-8")
    elif mutation == "checkpoint_tampered":
        path = case["staging"] / "checkpoint_manifest.json"
        payload = json.loads(path.read_text(encoding="utf-8"))
        payload["rows_written"] = 999
        path.write_text(json.dumps(payload), encoding="utf-8")
    elif mutation == "foreign_run_id":
        window["run_id"] = "other-window"
    elif mutation == "foreign_deadline":
        window["deadline"] = (datetime.now(timezone.utc) + timedelta(hours=12)).isoformat()
    elif mutation == "foreign_rules":
        monkeypatch.setattr(review, "rules_version", lambda: "privacy-v9.9.9")

    def unexpected_child(*args: object, **kwargs: object):
        raise AssertionError("drifted authorization must not start a child")

    monkeypatch.setattr(review.subprocess, "run", unexpected_child)
    with pytest.raises(RuntimeError, match=message):
        review.build_classification_overlay(
            candidate_root=case["candidate"], output_dir=case["output"], require_start_window=False,
            execution_window=window, resume_staging=case["staging"],
        )
    assert not case["output"].exists()


def test_overlay_checkpoint_copy_is_atomic_and_never_touches_the_original(tmp_path: Path) -> None:
    source = tmp_path / "original_checkpoint_manifest.json"
    payload = json.dumps({"formal_overlay": False, "resume_authorized": False, "files": []}, indent=2)
    source.write_text(payload, encoding="utf-8")
    before = source.read_bytes()
    staging = tmp_path / ".overlay.staging-copy"
    staging.mkdir()
    result = review.copy_overlay_checkpoint_for_resume(source, staging)
    target = staging / "checkpoint_manifest.json"
    assert target.read_bytes() == before
    assert result["sha256"] == review._sha256_file(source) == review._sha256_file(target)
    assert result["bytes"] == len(before)
    assert source.read_bytes() == before
    assert not list(staging.glob("*.tmp"))
    with pytest.raises(RuntimeError, match="源checkpoint不存在"):
        review.copy_overlay_checkpoint_for_resume(tmp_path / "missing.json", staging)
    with pytest.raises(RuntimeError, match="staging目录不存在"):
        review.copy_overlay_checkpoint_for_resume(source, tmp_path / "missing-dir")


def test_overlay_checkpoint_rejects_rewritten_resume_authorization_bit(tmp_path: Path) -> None:
    case = _synthetic_checkpoint_case(tmp_path)
    payload = dict(case["checkpoint"])
    payload["resume_authorized"] = True
    (case["staging"] / "checkpoint_manifest.json").write_text(json.dumps(payload), encoding="utf-8")
    with pytest.raises(RuntimeError, match="授权位不得被改写"):
        review._load_overlay_checkpoint(case["staging"], case["schema"], 100, lambda phase: None)


def test_synthetic_boundary_cases_have_unique_ids_and_coverage() -> None:
    ids = [case["case_id"] for case in SYNTHETIC_CASES]
    assert len(ids) == len(set(ids))
    assert {case["category"] for case in SYNTHETIC_CASES} >= {
        "phone", "name", "address", "department", "public_facility",
        "school_hospital_community", "multi_pii", "amount_date_policy",
        "core_demand", "metadata",
    }
    assert all(case["text"] and case["rationale"] for case in SYNTHETIC_CASES)


@pytest.mark.parametrize("case", SYNTHETIC_CASES, ids=lambda case: case["case_id"])
def test_synthetic_pii_is_masked_without_echoing_public_values(case: dict) -> None:
    if case.get("metadata") or case.get("requires_record_context"):
        masked_row, flags = review.redact_record({"title": case["text"], "content": "", "reply": "", "metadata": case.get("metadata", {})})
        masked = json.dumps(masked_row, ensure_ascii=False)
    else:
        masked = review.redact_text(case["text"])
        flags = review.scan_text(case["text"])
    assert case["text"] not in masked or case.get("allow_unchanged", False)
    for value in case.get("must_not_remain", []):
        assert value not in masked
    if case.get("expected_flags"):
        assert set(case["expected_flags"]) <= set(flags)
    if case.get("must_remain"):
        for value in case["must_remain"]:
            assert value in masked


def test_public_terminology_is_not_treated_as_private_name() -> None:
    for text in ("财政局", "教育局", "市第一人民医院", "解放路", "2026年12月1日"):
        assert review.scan_text(text) == []
        assert review.redact_text(text) == text
    # Documented boundary: the broad address rule masks even a bare community
    # name.  This is retained as evidence, not silently weakened.
    assert "name" not in review.scan_text("向阳社区")
    assert "向阳社区" not in review.redact_text("向阳社区")


def test_metadata_values_are_masked_recursively_without_mutating_input() -> None:
    row = {"metadata": {"mobile": "13812345678"}, "items": ["test.user@example.com"], "count": 3}
    original = json.dumps(row, ensure_ascii=False, sort_keys=True)
    masked, flags = review.redact_record(row)
    assert "13812345678" not in json.dumps(masked, ensure_ascii=False)
    assert "test.user@example.com" not in json.dumps(masked, ensure_ascii=False)
    assert masked["count"] == 3
    assert json.dumps(row, ensure_ascii=False, sort_keys=True) == original
    assert {"phone", "email"} <= set(flags)


def test_independent_leak_detector_and_aggregate_are_value_free() -> None:
    findings = review.independent_pii_values("手机13812345678，邮箱test.user@example.com")
    assert findings == ["13812345678", "test.user@example.com"]
    aggregate = review.aggregate_findings(["13812345678", "test.user@example.com"])
    assert aggregate == {"phone": 1, "email": 1}
    assert "13812345678" not in json.dumps(aggregate)
    assert "test.user@example.com" not in json.dumps(aggregate)


def test_public_fidelity_proxy_preserves_core_terms() -> None:
    text = "希望住建局修复向阳社区门口解放路12号路段的积水，预算2026万元，文号2026-001号。"
    result = review.fidelity_metrics(text, review.redact_text(text))
    assert result["amount_date_policy_terms_preserved_ratio"] == 1.0
    # A numbered public road/community is intentionally reported as a review
    # signal, not auto-exempted; the broad address rule can eat nearby demand words.
    assert result["possible_overmask_review"] is True
    assert result["core_demand_terms_preserved_ratio"] < 1.0
    clean = review.fidelity_metrics("希望修复道路积水，消除安全隐患。", review.redact_text("希望修复道路积水，消除安全隐患。"))
    assert clean["core_demand_terms_preserved_ratio"] == 1.0


def test_public_term_patch_candidate_never_protects_private_details() -> None:
    candidate = review.public_facility_patch_candidate()
    assert candidate["status"] == "CANDIDATE_NOT_APPLIED"
    assert candidate["all_synthetic_safety_checks_passed"] is True
    by_id = {item["case_id"]: item for item in candidate["synthetic_results"]}
    assert by_id["public_community"]["candidate_guard_preserves_public_term"] is True
    assert by_id["public_department"]["candidate_guard_preserves_public_term"] is True
    for case_id in ("private_room", "private_hospital_room", "private_full_address", "numbered_public_road"):
        assert by_id[case_id]["candidate_guard_preserves_public_term"] is False
        assert by_id[case_id]["private_detail_absent_after_guard"] is True


def test_run_small_candidate_extracts_controlled_and_aggregate_outputs(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    lock_calls: list[Path] = []
    original_lock = review.output_directory_lock

    @contextmanager
    def recording_lock(path, *args, **kwargs):
        lock_calls.append(Path(path).resolve())
        with original_lock(path, *args, **kwargs) as locked:
            yield locked

    monkeypatch.setattr(review, "output_directory_lock", recording_lock)
    rows = [
        {"title": "手机13999990000", "content": "希望修复道路", "reply": "已收悉", "dept": "住建局"},
        {"title": "张先生反映", "content": "向阳社区12栋积水", "reply": "已收悉", "dept": "住建局"},
        {"title": "政策咨询", "content": "2026年12月1日预算2026万元", "reply": "已收悉", "dept": "财政局"},
        {"title": "普通咨询", "content": "请说明办事流程", "reply": "已收悉", "dept": ""},
    ] * 3
    rows = [{**row, "message_id": f"synthetic-{index}"} for index, row in enumerate(rows)]
    snapshot = tmp_path / "snapshot"
    dataset = snapshot / "datasets" / "standard_observations"
    dataset.mkdir(parents=True)
    pq.write_table(pa.Table.from_pylist(rows), dataset / "part-00000.parquet")
    (snapshot / "manifest.json").write_text(json.dumps({"output": {"rows": len(rows)}}), encoding="utf-8")
    candidate_root = tmp_path / "candidate"
    candidate_root.mkdir()
    (candidate_root / "CURRENT").write_text("snapshots/test", encoding="utf-8")
    (candidate_root / "snapshots").mkdir()
    snapshot.rename(candidate_root / "snapshots" / "test")
    controlled = tmp_path / "privacy_review"
    public = tmp_path / "privacy"
    metrics = review.run_review(candidate_root=candidate_root, controlled_dir=controlled, public_dir=public, minimum=9)
    assert metrics["sampling"]["selected_rows"] >= 9
    assert metrics["sampling"]["strata_counts"]["control"] >= 1
    status = json.loads((public / "RUN_STATUS.json").read_text(encoding="utf-8"))
    assert status["status"] == "COMPLETED"
    assert status["complete"] is True
    assert status["incomplete"] is False
    assert status["generation"] == metrics["generation"]
    assert status["snapshot_id"] == "test"
    assert status["manifest_sha256"]
    assert json.loads((controlled / "RUN_STATUS.json").read_text(encoding="utf-8")) == status
    assert set(lock_calls) == {controlled.resolve(), public.resolve()}
    assert (controlled / ".phase25-output.lock").is_file()
    assert (public / ".phase25-output.lock").is_file()
    assert (controlled / "privacy_review_candidates.csv").is_file()
    assert (public / "privacy_preservation_metrics.json").is_file()
    assert (public / "privacy_rule_patch_candidate.json").is_file()
    assert (public / "PRIVACY_AND_SEMANTIC_FIDELITY_REPORT.md").is_file()
    with (public / "privacy_review_candidates.csv").open(encoding="utf-8-sig", newline="") as handle:
        public_rows = list(csv.DictReader(handle))
    assert len(public_rows) >= 9
    assert "raw_content" not in public_rows[0]
    assert "masked_content" not in public_rows[0]
    assert "message_id" not in public_rows[0]
    assert all(row["review_status"] for row in public_rows)
    serialized_public = "\n".join(p.read_text(encoding="utf-8") for p in public.iterdir() if p.is_file())
    assert "13999990000" not in serialized_public


def test_run_review_failure_marks_generation_incomplete(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    candidate = tmp_path / "candidate"
    snapshot = candidate / "snapshots" / "test"
    dataset = snapshot / "datasets" / "standard_observations"
    dataset.mkdir(parents=True)
    (candidate / "CURRENT").write_text("snapshots/test", encoding="utf-8")
    (snapshot / "manifest.json").write_text(json.dumps({"output": {"rows": 1}}), encoding="utf-8")
    pq.write_table(pa.Table.from_pylist([{"title": "普通咨询", "content": "请说明流程", "reply": "已收悉"}]), dataset / "part-00000.parquet")

    def fail_after_start(**kwargs):
        raise RuntimeError("synthetic failure")

    monkeypatch.setattr(review, "_run_review_locked", fail_after_start)
    controlled = tmp_path / "privacy_review"
    public = tmp_path / "privacy"
    with pytest.raises(RuntimeError, match="synthetic failure"):
        review.run_review(candidate_root=candidate, controlled_dir=controlled, public_dir=public, minimum=1)
    status = json.loads((public / "RUN_STATUS.json").read_text(encoding="utf-8"))
    assert status["status"] == "FAILED"
    assert status["complete"] is False
    assert status["incomplete"] is True
    assert status["error_type"] == "RuntimeError"
    assert status["snapshot_id"] == "test"
    assert json.loads((controlled / "RUN_STATUS.json").read_text(encoding="utf-8")) == status


def test_run_review_residual_branch_handles_masked_text(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    rows = [
        {"message_id": f"synthetic-leak-{index}", "title": "手机13999990000", "content": "请回电", "reply": "已收悉"}
        for index in range(9)
    ]
    candidate = tmp_path / "candidate"
    snapshot = candidate / "snapshots" / "test"
    dataset = snapshot / "datasets" / "standard_observations"
    dataset.mkdir(parents=True)
    (candidate / "CURRENT").write_text("snapshots/test", encoding="utf-8")
    (snapshot / "manifest.json").write_text(json.dumps({"output": {"rows": 9}}), encoding="utf-8")
    pq.write_table(pa.Table.from_pylist(rows), dataset / "part-00000.parquet")

    def identity_redaction(row: dict) -> tuple[dict, list[str]]:
        return dict(row), []

    monkeypatch.setattr(review, "redact_record", identity_redaction)
    metrics = review.run_review(
        candidate_root=candidate, controlled_dir=tmp_path / "privacy_review",
        public_dir=tmp_path / "privacy", minimum=9,
    )
    assert metrics["privacy"]["records_with_residual_high_confidence_pii"] == 9
    assert metrics["privacy"]["residual_high_confidence_pii_by_category"]["phone"] == 9


def test_overlay_small_sample_has_same_schema_and_no_name_residue(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, sufficient_overlay_resources: None,
) -> None:
    lock_calls: list[Path] = []
    original_lock = review.output_directory_lock

    @contextmanager
    def recording_lock(path, *args, **kwargs):
        lock_calls.append(Path(path).resolve())
        with original_lock(path, *args, **kwargs) as locked:
            yield locked

    monkeypatch.setattr(review, "output_directory_lock", recording_lock)
    independent_scan_texts: list[str] = []
    original_findings = review._independent_findings

    def recording_findings(text: str):
        independent_scan_texts.append(text)
        return original_findings(text)

    monkeypatch.setattr(review, "_independent_findings", recording_findings)
    schema = pa.schema([
        ("message_id", pa.string()), ("content_hash", pa.string()), ("title_masked", pa.string()),
        ("content_masked", pa.string()), ("city_code", pa.string()), ("post_date", pa.date32()),
        ("ctype_raw", pa.string()), ("schema_version", pa.string()), ("cleaning_version", pa.string()),
        ("classification_status", pa.string()),
    ])
    base = {
        "message_id": "synthetic-overlay-1", "content_hash": "synthetic-hash", "city_code": "000000",
        "post_date": date(2026, 12, 1), "ctype_raw": "咨询", "schema_version": "v1",
        "cleaning_version": "v1", "classification_status": "not_run", "is_current": True,
        "valid_for_text_analysis": True, "title": "联系人：张三", "content": "张三反映道路积水",
        "reply": "张三您好，已收悉。",
    }
    rows = [base, {**base, "message_id": "synthetic-filtered", "is_current": False}]
    candidate = tmp_path / "candidate"
    snapshot = candidate / "snapshots" / "test"
    standard = snapshot / "datasets" / "standard_observations"
    classification = snapshot / "datasets" / "classification_input"
    standard.mkdir(parents=True)
    classification.mkdir(parents=True)
    (candidate / "CURRENT").write_text("snapshots/test", encoding="utf-8")
    (snapshot / "manifest.json").write_text(json.dumps({"output": {"rows": 2}}), encoding="utf-8")
    pq.write_table(pa.Table.from_pylist(rows), standard / "part-00000.parquet")
    pq.write_table(pa.Table.from_pylist([base], schema=schema), classification / "part-00000.parquet")
    output = tmp_path / "overlay"
    result = review.build_classification_overlay(candidate_root=candidate, output_dir=output, require_start_window=False)
    assert result["rows_written"] == 1
    assert result["status"] == "BUILT_NOT_PUBLISHED"
    assert result["handoff_status"] == "BUILT_VERIFIED"
    assert result["verification"]["verified"] is True
    assert result["publication_status"] == "NOT_PUBLISHED"
    assert result["current_pointer_changed"] is False
    assert lock_calls == [tmp_path.resolve()]
    assert (tmp_path / ".phase25-output.lock").is_file()
    assert result["leak_scan"]["records_with_residual_high_confidence_pii"] == 0
    assert result["leak_scan"]["records_with_repeated_name_residual"] == 0
    assert result["leak_scan"]["persisted_records_with_independent_pii_signals"] == 0
    assert len(independent_scan_texts) == 5
    # Raw source is scanned as one joined metric string; the persisted gate scans each
    # masked column independently (per-column contract), never their concatenation.
    assert "已收悉" in independent_scan_texts[3]
    assert independent_scan_texts[-1] == "咨询"
    assert result["key_reconciliation"]["all_zero"] is True
    assert result["key_reconciliation"]["matched"] == 1
    assert result["key_reconciliation"]["missing"] == 0
    assert result["key_reconciliation"]["extra"] == 0
    assert result["key_reconciliation"]["content_hash_mismatch"] == 0
    assert result["key_reconciliation"]["temporary_database_removed"] is True
    table = pq.read_table(output / "part-00000.parquet")
    assert table.column_names == list(review.OVERLAY_COLUMNS)
    assert {"reply_masked", "privacy_version", "classification_input_hash", "source_content_hash", "privacy_status"}.issubset(table.column_names)
    assert table.column("privacy_version")[0].as_py() == review.rules_version()
    assert table.column("source_content_hash")[0].as_py() == "synthetic-hash"
    assert len(table.column("classification_input_hash")[0].as_py()) == 64
    serialised = json.dumps(table.to_pylist(), ensure_ascii=False, default=str)
    assert "张三" not in serialised
    assert (output / "manifest.json").is_file()
    assert not list(tmp_path.glob(".overlay.staging-*"))


def test_overlay_row_group_child_processes_only_selected_group(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, sufficient_overlay_resources: None,
) -> None:
    rows = [
        {
            "message_id": f"synthetic-row-group-{index}", "content_hash": f"hash-{index}",
            "city_code": "000000", "post_date": date(2026, 12, 1), "ctype_raw": "咨询",
            "schema_version": "v1", "cleaning_version": "v1", "classification_status": "not_run",
            "is_current": True, "valid_for_text_analysis": True, "title": "公共咨询",
            "content": "请说明办理时间", "reply": "已收悉",
        }
        for index in range(4)
    ]
    candidate = tmp_path / "candidate"
    snapshot = candidate / "snapshots" / "test"
    standard = snapshot / "datasets" / "standard_observations"
    classification = snapshot / "datasets" / "classification_input"
    standard.mkdir(parents=True)
    classification.mkdir(parents=True)
    (candidate / "CURRENT").write_text("snapshots/test", encoding="utf-8")
    (snapshot / "manifest.json").write_text(json.dumps({"output": {"rows": 4}}), encoding="utf-8")
    source = standard / "part-00000.parquet"
    pq.write_table(pa.Table.from_pylist(rows), source, row_group_size=2)
    base_rows = [{**row, "title_masked": row["title"], "content_masked": row["content"], "reply_masked": row["reply"]} for row in rows]
    pq.write_table(pa.Table.from_pylist(base_rows, schema=pa.schema([
        ("message_id", pa.string()), ("content_hash", pa.string()), ("title_masked", pa.string()),
        ("content_masked", pa.string()), ("city_code", pa.string()), ("post_date", pa.date32()),
        ("ctype_raw", pa.string()), ("schema_version", pa.string()), ("cleaning_version", pa.string()),
        ("classification_status", pa.string()),
    ])), classification / "part-00000.parquet", row_group_size=2)
    monkeypatch.setattr(review, "_reconcile_overlay_keys", lambda *args, **kwargs: {"all_zero": True, "missing": 0, "extra": 0, "content_hash_mismatch": 0})
    output = tmp_path / "row-group"
    result = review._build_classification_overlay_locked(
        candidate_root=candidate, output_dir=output, batch_size=2,
        require_start_window=False, source_paths=[source], source_row_group=1, finalize=False,
    )
    assert result["rows_written"] == result["expected_rows"] == 2
    child_staging = Path(result["output_path"])
    assert child_staging.is_dir() and child_staging.parent == output.parent
    assert not output.exists()
    persisted = pq.read_table(child_staging / result["files"][0]["path"], columns=["message_id"]).to_pylist()
    assert {row["message_id"] for row in persisted} == {"synthetic-row-group-2", "synthetic-row-group-3"}
    assert result["leak_scan"]["persisted_rows_scanned"] == 2


def test_isolated_child_persisted_scan_counts_zero_row_shard(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, sufficient_overlay_resources: None,
) -> None:
    def make_row(identifier: str, current: bool = True) -> dict:
        return {
            "message_id": identifier, "content_hash": f"hash-{identifier}",
            "city_code": "000000", "post_date": date(2026, 12, 1), "ctype_raw": "咨询",
            "schema_version": "v1", "cleaning_version": "v1", "classification_status": "not_run",
            "is_current": current, "valid_for_text_analysis": True, "title": "公共咨询",
            "content": "请说明办理时间", "reply": "已收悉",
        }

    candidate = tmp_path / "candidate"
    snapshot = candidate / "snapshots" / "test"
    standard = snapshot / "datasets" / "standard_observations"
    classification = snapshot / "datasets" / "classification_input"
    standard.mkdir(parents=True)
    classification.mkdir(parents=True)
    (candidate / "CURRENT").write_text("snapshots/test", encoding="utf-8")
    (snapshot / "manifest.json").write_text(json.dumps({"output": {"rows": 4}}), encoding="utf-8")
    qualifying = [make_row(f"synthetic-qualified-{index}") for index in range(2)]
    historical = [make_row(f"synthetic-historical-{index}", current=False) for index in range(2)]
    source_with_rows = standard / "part-00000.parquet"
    pq.write_table(pa.Table.from_pylist(qualifying), source_with_rows)
    source_zero_rows = standard / "part-00001.parquet"
    pq.write_table(pa.Table.from_pylist(historical), source_zero_rows)
    base_rows = [{**row, "title_masked": row["title"], "content_masked": row["content"], "reply_masked": row["reply"]} for row in qualifying]
    pq.write_table(pa.Table.from_pylist(base_rows, schema=pa.schema([
        ("message_id", pa.string()), ("content_hash", pa.string()), ("title_masked", pa.string()),
        ("content_masked", pa.string()), ("city_code", pa.string()), ("post_date", pa.date32()),
        ("ctype_raw", pa.string()), ("schema_version", pa.string()), ("cleaning_version", pa.string()),
        ("classification_status", pa.string()),
    ])), classification / "part-00000.parquet")
    child_window = {"isolate_overlay_source_files": False}
    positive = review._build_classification_overlay_locked(
        candidate_root=candidate, output_dir=tmp_path / "child-positive", batch_size=2,
        require_start_window=False, source_paths=[source_with_rows], finalize=False,
        execution_window=child_window,
    )
    assert positive["rows_written"] == 2
    assert positive["leak_scan"]["persisted_rows_scanned"] == 2
    zero = review._build_classification_overlay_locked(
        candidate_root=candidate, output_dir=tmp_path / "child-zero", batch_size=2,
        require_start_window=False, source_paths=[source_zero_rows], finalize=False,
        execution_window=child_window,
    )
    assert zero["rows_written"] == zero["expected_rows"] == 0
    assert zero["leak_scan"]["persisted_rows_scanned"] == 0


def test_overlay_parent_collects_child_staging_without_directory_rename(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, sufficient_overlay_resources: None,
) -> None:
    row = {
        "message_id": "synthetic-isolated", "content_hash": "synthetic-hash",
        "city_code": "000000", "post_date": date(2026, 12, 1), "ctype_raw": "咨询",
        "schema_version": "v1", "cleaning_version": "v1", "classification_status": "not_run",
        "is_current": True, "valid_for_text_analysis": True, "title": "公共咨询",
        "content": "请说明办理时间", "reply": "已收悉",
    }
    candidate = tmp_path / "candidate"
    snapshot = candidate / "snapshots" / "test"
    standard = snapshot / "datasets" / "standard_observations"
    classification = snapshot / "datasets" / "classification_input"
    standard.mkdir(parents=True)
    classification.mkdir(parents=True)
    (candidate / "CURRENT").write_text("snapshots/test", encoding="utf-8")
    (snapshot / "manifest.json").write_text(json.dumps({"output": {"rows": 1}}), encoding="utf-8")
    pq.write_table(pa.Table.from_pylist([row]), standard / "part-00000.parquet")
    base_row = {
        "message_id": row["message_id"], "content_hash": row["content_hash"],
        "title_masked": row["title"], "content_masked": row["content"],
        "city_code": row["city_code"], "post_date": row["post_date"], "ctype_raw": row["ctype_raw"],
        "schema_version": row["schema_version"], "cleaning_version": row["cleaning_version"],
        "classification_status": row["classification_status"],
    }
    pq.write_table(pa.Table.from_pylist([base_row], schema=pa.schema([
        ("message_id", pa.string()), ("content_hash", pa.string()), ("title_masked", pa.string()),
        ("content_masked", pa.string()), ("city_code", pa.string()), ("post_date", pa.date32()),
        ("ctype_raw", pa.string()), ("schema_version", pa.string()), ("cleaning_version", pa.string()),
        ("classification_status", pa.string()),
    ])), classification / "part-00000.parquet")

    def fake_child(command: list[str], **kwargs: object) -> subprocess.CompletedProcess[str]:
        output = Path(command[command.index("--overlay-output") + 1])
        child_staging = output.with_name(f".{output.name}.staging-test")
        child_staging.mkdir()
        part = child_staging / "part-00000.parquet"
        persisted_row = {name: row.get(name) for name in review.OVERLAY_COLUMNS}
        persisted_row.update({"title_masked": row["title"], "content_masked": row["content"], "reply_masked": row["reply"]})
        base_schema = pq.ParquetFile(classification / "part-00000.parquet").schema_arrow
        part_schema = pa.schema(list(base_schema) + [
            ("reply_masked", pa.string()), ("privacy_version", pa.string()),
            ("classification_input_hash", pa.string()), ("source_content_hash", pa.string()),
            ("privacy_status", pa.string()),
        ])
        pq.write_table(pa.Table.from_pylist([persisted_row], schema=part_schema), part)
        (child_staging / "resource_monitor.jsonl").write_text('{"event":"child_check"}\n', encoding="utf-8")
        payload = {
            "status": "SHARD_BUILT_PENDING_PARENT_VERIFICATION", "rows_written": 1,
            "expected_rows": 1, "files": [{"path": part.name, "rows": 1, "bytes": part.stat().st_size, "sha256": review._sha256_file(part)}],
            "output_path": str(child_staging), "resources": {"peak_working_set_bytes": 1024},
            "leak_scan": {"source_rows_scanned": 1, "batches_written": 1, "persisted_rows_scanned": 1, "persisted_records_with_independent_pii_signals": 0},
        }
        return subprocess.CompletedProcess(command, 0, json.dumps(payload), "")

    monkeypatch.setattr(review.subprocess, "run", fake_child)
    monkeypatch.setattr(review, "_reconcile_overlay_keys", lambda *args, **kwargs: {"all_zero": True, "missing": 0, "extra": 0, "content_hash_mismatch": 0})
    output = tmp_path / "isolated-overlay"
    result = review.build_classification_overlay(
        candidate_root=candidate, output_dir=output, require_start_window=False,
        execution_window={"isolate_overlay_source_files": True},
    )
    assert result["rows_written"] == 1
    assert (output / "part-00000.parquet").is_file()
    assert not list(tmp_path.glob("**/.shard-*.staging-*"))
    monitor = (output / "resource_monitor.jsonl").read_text(encoding="utf-8")
    assert "child_check" in monitor and "overlay_shard_complete" in monitor


def test_overlay_shard_part_path_rejects_escape(tmp_path: Path) -> None:
    root = tmp_path / "shard"
    root.mkdir()
    outside = tmp_path / "outside.parquet"
    outside.write_bytes(b"synthetic")
    assert review._shard_part_path(root, "part-00000.parquet") == root / "part-00000.parquet"
    for unsafe in ("../outside.parquet", str(outside)):
        with pytest.raises(RuntimeError, match="路径越界"):
            review._shard_part_path(root, unsafe)
    assert outside.read_bytes() == b"synthetic"


def test_overlay_shard_schema_rejects_type_substitution() -> None:
    expected = pa.schema([("title_masked", pa.string())])
    review._validate_shard_schema(expected, expected)
    with pytest.raises(RuntimeError, match="schema或行数不一致"):
        review._validate_shard_schema(pa.schema([("title_masked", pa.int64())]), expected)


def test_overlay_start_rejects_unavailable_windows_memory_measurement(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(review, "_free_memory_bytes", lambda: None)
    monkeypatch.setattr(review.shutil, "disk_usage", lambda path: type("Usage", (), {"free": 100 * 1024**3})())
    result = review.overlay_start_window_status()
    assert result["memory_ok"] is False
    assert result["ready"] is False


def test_overlay_default_guard_waits_for_transient_memory_pressure(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    schema = pa.schema([
        ("message_id", pa.string()), ("content_hash", pa.string()), ("title_masked", pa.string()),
        ("content_masked", pa.string()), ("city_code", pa.string()), ("post_date", pa.date32()),
        ("ctype_raw", pa.string()), ("schema_version", pa.string()), ("cleaning_version", pa.string()),
        ("classification_status", pa.string()),
    ])
    row = {
        "message_id": "synthetic-guard", "content_hash": "synthetic-hash", "city_code": "000000",
        "post_date": date(2026, 12, 1), "ctype_raw": "咨询", "schema_version": "v1",
        "cleaning_version": "v1", "classification_status": "not_run", "is_current": True,
        "valid_for_text_analysis": True, "title": "普通咨询", "content": "请说明流程", "reply": "已收悉",
    }
    candidate = tmp_path / "candidate"
    snapshot = candidate / "snapshots" / "test"
    standard = snapshot / "datasets" / "standard_observations"
    classification = snapshot / "datasets" / "classification_input"
    standard.mkdir(parents=True)
    classification.mkdir(parents=True)
    (candidate / "CURRENT").write_text("snapshots/test", encoding="utf-8")
    (snapshot / "manifest.json").write_text(json.dumps({"output": {"rows": 1}}), encoding="utf-8")
    pq.write_table(pa.Table.from_pylist([row]), standard / "part-00000.parquet")
    pq.write_table(pa.Table.from_pylist([row], schema=schema), classification / "part-00000.parquet")
    readings = iter([8 * 1024**3, 1024, 8 * 1024**3])
    sleeps = []
    monkeypatch.setattr(review, "_free_memory_bytes", lambda: next(readings, 8 * 1024**3))
    monkeypatch.setattr(review.time, "sleep", sleeps.append)
    result = review.build_classification_overlay(
        candidate_root=candidate, output_dir=tmp_path / "overlay", require_start_window=False,
    )
    assert result["rows_written"] == 1
    assert sleeps == [0.5]


def test_overlay_default_guard_rejects_persistent_memory_pressure(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    candidate = tmp_path / "candidate"
    snapshot = candidate / "snapshots" / "test"
    (snapshot / "datasets" / "standard_observations").mkdir(parents=True)
    (snapshot / "datasets" / "classification_input").mkdir(parents=True)
    (candidate / "CURRENT").write_text("snapshots/test", encoding="utf-8")
    monkeypatch.setattr(review, "_candidate_manifest", lambda _: {"snapshot_id": "test"})
    monkeypatch.setattr(review, "_overlay_schema", lambda *_: pa.schema([]))
    monkeypatch.setattr(review, "_free_memory_bytes", lambda: 1024)
    monkeypatch.setattr(review.time, "sleep", lambda _: None)
    with pytest.raises(RuntimeError, match="available_memory_below_configured_floor"):
        review.build_classification_overlay(
            candidate_root=tmp_path / "candidate", output_dir=tmp_path / "overlay",
            require_start_window=False,
        )
    staging = next(tmp_path.glob(".overlay.staging-*"))
    assert "memory_floor_wait" in (staging / "resource_monitor.jsonl").read_text(encoding="utf-8")


def test_classification_input_hash_covers_text_metadata_and_versions():
    row = {"city_code": "320500", "post_date": date(2026, 1, 1), "ctype_raw": "咨询",
           "schema_version": "v1", "cleaning_version": "v1"}
    masked = {"title": "合成标题", "content": "合成正文", "reply": "合成回复"}
    baseline = review.classification_input_hash(row, masked)
    assert baseline == review.classification_input_hash(dict(row), dict(masked))
    for field, value in (("city_code", "110000"), ("post_date", date(2026, 1, 2)),
                         ("ctype_raw", "投诉"), ("schema_version", "v2"), ("cleaning_version", "v2")):
        assert review.classification_input_hash({**row, field: value}, masked) != baseline
    assert review.classification_input_hash(row, {**masked, "reply": "更新回复"}) != baseline
    monkeypatch = pytest.MonkeyPatch()
    try:
        monkeypatch.setattr(review, "rules_version", lambda: "privacy-v2")
        assert review.classification_input_hash(row, masked) != baseline
    finally:
        monkeypatch.undo()


def test_overlay_reply_pii_leak_blocks_handoff(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, sufficient_overlay_resources: None,
) -> None:
    schema = pa.schema([
        ("message_id", pa.string()), ("content_hash", pa.string()), ("title_masked", pa.string()),
        ("content_masked", pa.string()), ("city_code", pa.string()), ("post_date", pa.date32()),
        ("ctype_raw", pa.string()), ("schema_version", pa.string()), ("cleaning_version", pa.string()),
        ("classification_status", pa.string()),
    ])
    row = {
        "message_id": "synthetic-reply-leak", "content_hash": "synthetic-hash", "city_code": "000000",
        "post_date": date(2026, 12, 1), "ctype_raw": "咨询", "schema_version": "v1",
        "cleaning_version": "v1", "classification_status": "not_run", "is_current": True,
        "valid_for_text_analysis": True, "title": "普通咨询", "content": "请说明流程",
        "reply": "请回电13999990000",
    }
    candidate = tmp_path / "candidate"
    snapshot = candidate / "snapshots" / "test"
    standard = snapshot / "datasets" / "standard_observations"
    classification = snapshot / "datasets" / "classification_input"
    standard.mkdir(parents=True)
    classification.mkdir(parents=True)
    (candidate / "CURRENT").write_text("snapshots/test", encoding="utf-8")
    (snapshot / "manifest.json").write_text(json.dumps({"output": {"rows": 1}}), encoding="utf-8")
    pq.write_table(pa.Table.from_pylist([row]), standard / "part-00000.parquet")
    pq.write_table(pa.Table.from_pylist([row], schema=schema), classification / "part-00000.parquet")
    monkeypatch.setattr(review, "redact_record", lambda value: (
        {**value, "title_masked": value["title"], "content_masked": value["content"], "reply_masked": value["reply"]}, [],
    ))
    with pytest.raises(RuntimeError, match="overlay verification未通过"):
        review.build_classification_overlay(candidate_root=candidate, output_dir=tmp_path / "overlay", require_start_window=False)
    assert not (tmp_path / "overlay").exists()
    staging = next(tmp_path.glob(".overlay.staging-*"))
    result = json.loads((staging / "manifest.json").read_text(encoding="utf-8"))
    assert result["handoff_status"] == "BLOCKED"
    assert result["publication_status"] == "REVIEW_REQUIRED"
    assert result["verification"]["leak_scan_ok"] is False
    assert result["leak_scan"]["records_with_residual_high_confidence_pii"] == 1
    assert result["leak_scan"]["persisted_records_with_independent_pii_signals"] == 1


@pytest.mark.parametrize(
    ("source_message_id", "source_hash", "expected_counter"),
    [
        ("synthetic-overlay-1", "different-hash", "content_hash_mismatch"),
        ("source-only", "synthetic-hash", "missing"),
    ],
)
def test_overlay_rejects_key_reconciliation_failures(
    tmp_path: Path, source_message_id: str, source_hash: str, expected_counter: str,
    sufficient_overlay_resources: None,
) -> None:
    schema = pa.schema([
        ("message_id", pa.string()), ("content_hash", pa.string()), ("title_masked", pa.string()),
        ("content_masked", pa.string()), ("city_code", pa.string()), ("post_date", pa.date32()),
        ("ctype_raw", pa.string()), ("schema_version", pa.string()), ("cleaning_version", pa.string()),
        ("classification_status", pa.string()),
    ])
    standard_row = {
        "message_id": "synthetic-overlay-1", "content_hash": "synthetic-hash", "city_code": "000000",
        "post_date": date(2026, 12, 1), "ctype_raw": "咨询", "schema_version": "v1",
        "cleaning_version": "v1", "classification_status": "not_run", "is_current": True,
        "valid_for_text_analysis": True, "title": "普通咨询", "content": "请说明流程", "reply": "已收悉",
    }
    source_row = {**standard_row, "message_id": source_message_id, "content_hash": source_hash}
    candidate = tmp_path / "candidate"
    snapshot = candidate / "snapshots" / "test"
    standard = snapshot / "datasets" / "standard_observations"
    classification = snapshot / "datasets" / "classification_input"
    standard.mkdir(parents=True)
    classification.mkdir(parents=True)
    (candidate / "CURRENT").write_text("snapshots/test", encoding="utf-8")
    (snapshot / "manifest.json").write_text(json.dumps({"output": {"rows": 1}}), encoding="utf-8")
    pq.write_table(pa.Table.from_pylist([standard_row]), standard / "part-00000.parquet")
    pq.write_table(pa.Table.from_pylist([source_row], schema=schema), classification / "part-00000.parquet")
    output = tmp_path / "overlay"
    with pytest.raises(RuntimeError, match="key reconciliation"):
        review.build_classification_overlay(candidate_root=candidate, output_dir=output, require_start_window=False)
    assert not output.exists()
    assert not list(tmp_path.glob("**/.key_reconciliation.sqlite"))
    staging = next(tmp_path.glob(".overlay.staging-*"))
    phases: list[str] = []
    reconciliation = review._reconcile_overlay_keys(classification, staging, staging, check_resources=phases.append)
    assert "overlay_key_reconciliation_batch" in phases
    assert "overlay_key_reconciliation_query" in phases
    assert reconciliation[expected_counter] == 1
    assert reconciliation["all_zero"] is False


def test_run_rejects_too_small_sample(tmp_path: Path) -> None:
    with pytest.raises(RuntimeError, match="样本不足"):
        review.run_review(candidate_root=tmp_path / "missing", controlled_dir=tmp_path / "out", public_dir=tmp_path / "public", minimum=1)


def test_seen_state_is_bounded(tmp_path: Path) -> None:
    database = tmp_path / ".review-seen.sqlite"
    with review._DiskBoundedSeen(database) as seen:
        for index in range(20_000):
            assert seen.add((f"synthetic-{index}", "hash")) is True
        assert seen.add(("synthetic-0", "hash")) is False
        assert seen.count == 20_000
        assert not hasattr(seen, "_items")
        assert not hasattr(seen, "keys")
        assert database.is_file()
    assert not database.exists()


def test_stale_seen_db_is_not_reused(tmp_path: Path) -> None:
    database = tmp_path / ".review-seen.sqlite"
    connection = review.sqlite3.connect(database)
    connection.execute("CREATE TABLE seen (message_id TEXT, content_hash TEXT)")
    connection.execute("INSERT INTO seen VALUES (?, ?)", ("stale-key", "stale-hash"))
    connection.commit()
    connection.close()
    with review._DiskBoundedSeen(database) as seen:
        assert seen.count == 0
        assert seen.add(("stale-key", "stale-hash")) is True
        assert seen.count == 1
    assert not database.exists()


def test_overlay_cli_forwards_bounded_batch_size(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    window = tmp_path / "window.json"
    window.write_text(json.dumps({"run_id": "synthetic", "deadline": "2099-01-01T00:00:00Z"}), encoding="utf-8")
    captured = {}

    def build(**kwargs):
        captured.update(kwargs)
        return {"status": "BUILT_VERIFIED", "rows_written": 0, "files": [], "leak_scan": {}, "resources": {"peak_working_set_bytes": 0}}

    monkeypatch.setattr(review, "build_classification_overlay", build)
    resume = tmp_path / ".overlay.staging-test"
    resume.mkdir()
    monkeypatch.setattr("sys.argv", ["privacy_review", "--overlay", "--overlay-output", str(tmp_path / "overlay"), "--execution-window", str(window), "--batch-size", "2500", "--overlay-resume-staging", str(resume)])
    review.main()
    assert captured["batch_size"] == 2500
    assert captured["execution_window"]["run_id"] == "synthetic"
    assert captured["require_start_window"] is True
    assert captured["resume_staging"] == resume


def test_controlled_privacy_review_requires_explicit_opt_in() -> None:
    controlled = review.PROJECT_ROOT / "_phase25_overnight" / "privacy_review" / "other-tool-output"
    with pytest.raises(ValueError, match="protected"):
        review.ensure_safe_output_path(controlled)
    with pytest.raises(ValueError, match="protected"):
        with review.output_directory_lock(controlled):
            pass
    assert review.ensure_safe_output_path(
        controlled, allow_controlled_privacy_review=True,
    ) == controlled.resolve()


def test_output_paths_cannot_target_protected_or_controlled_mix(tmp_path: Path) -> None:
    protected = tmp_path / "_phase2_data_evidence"
    with pytest.raises(ValueError, match="受保护"):
        review.ensure_safe_output_dirs(tmp_path / "out", protected)
    with pytest.raises(ValueError, match="受控"):
        review.ensure_safe_output_dirs(tmp_path / "out", tmp_path / "out" / "public")
    with pytest.raises(ValueError, match="protected"):
        review.ensure_safe_output_dirs(review.PROJECT_ROOT / "_phase1_evidence" / "out", tmp_path / "public")
    with pytest.raises(ValueError, match="protected"):
        review._validate_overlay_target(review.PROJECT_ROOT / "warehouse" / "overlay")


def test_persisted_pii_scan_is_per_column_not_join_contract() -> None:
    # A label in one persisted column and a value in another must not count as a leak:
    # the concatenation is an artifact of the loader contract, not resident data exposure.
    artifact_row = {"title_masked": "账户：", "content_masked": "9999-99-99-99",
                    "reply_masked": "", "ctype_raw": "建议"}
    joined = "\n".join(str(artifact_row.get(name) or "") for name in review.PERSISTED_TEXT_COLUMNS)
    assert review._independent_findings(joined)
    assert review._persisted_column_findings(artifact_row) == []

    leak_row = {"title_masked": "账户：9999-99-99-99", "content_masked": "",
                "reply_masked": "", "ctype_raw": "建议"}
    findings = review._persisted_column_findings(leak_row)
    assert any(category == "account" for category, _ in findings)


@pytest.mark.skipif(os.name != "nt", reason="Windows process memory probes only")
def test_free_memory_probe_reuses_cached_ctypes_handles() -> None:
    assert isinstance(review._free_memory_bytes(), int)
    status_type = review._FREE_MEMORY_STATUS
    function = review._FREE_MEMORY_FUNCTION
    for _ in range(1000):
        review._free_memory_bytes()
    assert status_type is not None and review._FREE_MEMORY_STATUS is status_type
    assert function is not None and review._FREE_MEMORY_FUNCTION is function


@pytest.mark.skipif(os.name != "nt", reason="Windows process memory probes only")
def test_free_memory_probe_does_not_grow_working_set() -> None:
    # Regression: building the ctypes Structure and WinDLL on every call retained
    # ~7 KiB per call (300k calls grew RSS by 2.2 GiB), which aborted the national
    # resume finalize replay at its 1GiB peak-working-set budget.
    review._free_memory_bytes()
    before = review._peak_working_set_bytes()
    for _ in range(20_000):
        review._free_memory_bytes()
    after = review._peak_working_set_bytes()
    assert before is not None and after is not None
    assert after - before < 32 * 1024**2


def test_join_residual_class_separates_artifacts_from_detected_leaks() -> None:
    # Gate E exposed a latent conflict: the old leak gate failed on values that only
    # matched after concatenating columns, contradicting the Gate C per-column contract.
    output_row = {"message_id": "msg-0001", "title_masked": "", "content_masked": "联系人：",
                  "reply_masked": "张三已收悉", "ctype_raw": "咨询"}
    persisted_values = {value for _, value in review._persisted_column_findings(output_row)}
    persisted_texts = [str(output_row.get(name) or "") for name in review.PERSISTED_TEXT_COLUMNS]
    non_text = [str(value) for name, value in output_row.items()
                if name not in review.PERSISTED_TEXT_COLUMNS and isinstance(value, str)]
    assert review._join_residual_class("张三", persisted_values, persisted_texts, non_text) == "single_column_substring"
    assert review._join_residual_class("138\n12345678", persisted_values, persisted_texts, non_text) == "cross_column"
    assert review._join_residual_class("msg-0001", persisted_values, persisted_texts, non_text) == "non_text_field"

    leak_row = {"message_id": "msg-0002", "title_masked": "", "content_masked": "电话13812345678", "ctype_raw": "咨询"}
    leak_persisted = {value for _, value in review._persisted_column_findings(leak_row)}
    leak_texts = [str(leak_row.get(name) or "") for name in review.PERSISTED_TEXT_COLUMNS]
    assert "13812345678" in leak_persisted
    assert review._join_residual_class("13812345678", leak_persisted, leak_texts, []) == "single_column_detected"


def test_overlay_leak_scan_gate_uses_per_column_detection_only() -> None:
    join_contract_only = {
        "persisted_records_with_independent_pii_signals": 0,
        "records_with_residual_high_confidence_pii": 1583,
        "records_with_repeated_name_residual": 978,
        "join_residual_values_single_column_detected": 0,
        "join_residual_values_single_column_substring": 1500,
        "join_residual_values_cross_column": 7,
    }
    assert review._overlay_leak_scan_ok(join_contract_only)
    assert not review._overlay_leak_scan_ok({**join_contract_only, "join_residual_values_single_column_detected": 1})
    assert not review._overlay_leak_scan_ok({**join_contract_only, "persisted_records_with_independent_pii_signals": 1})
