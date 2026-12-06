from __future__ import annotations

import csv
import importlib.util
import hashlib
import json
from pathlib import Path
from types import SimpleNamespace

import pytest
from national_agent.phase25 import dedupe_hardening, incremental_stress

TOOLS = Path(__file__).resolve().parents[1] / "tools"
SPEC = importlib.util.spec_from_file_location(
    "run_final_regression",
    TOOLS / "run_final_regression.py",
)
runner = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(runner)
DELIVERY_SPEC = importlib.util.spec_from_file_location(
    "build_rc2_delivery",
    TOOLS / "build_rc2_delivery.py",
)
delivery = importlib.util.module_from_spec(DELIVERY_SPEC)
DELIVERY_SPEC.loader.exec_module(delivery)
REPORT_SPEC = importlib.util.spec_from_file_location(
    "build_master_report",
    TOOLS / "build_master_report.py",
)
report_builder = importlib.util.module_from_spec(REPORT_SPEC)
REPORT_SPEC.loader.exec_module(report_builder)
COMPLETION_SPEC = importlib.util.spec_from_file_location(
    "audit_phase26_completion",
    TOOLS / "audit_phase26_completion.py",
)
completion_audit = importlib.util.module_from_spec(COMPLETION_SPEC)
COMPLETION_SPEC.loader.exec_module(completion_audit)


@pytest.mark.parametrize(
    ("returncode", "tests", "failures", "errors", "skipped", "expected"),
    [
        (0, 10, 0, 0, 0, "PASS"),
        (0, 10, 0, 0, 1, "FAIL"),
        (0, 0, 0, 0, 0, "FAIL"),
        (1, 10, 0, 0, 0, "FAIL"),
        (1, 10, 1, 0, 0, "FAIL"),
        (1, 10, 0, 1, 0, "FAIL"),
    ],
)
def test_final_regression_rejects_skipped_or_incomplete_runs(
    returncode: int, tests: int, failures: int, errors: int, skipped: int, expected: str
) -> None:
    assert runner.regression_status(returncode, tests, failures, errors, skipped) == expected


def test_final_regression_only_excludes_pipeline_when_openpyxl_missing() -> None:
    available_command, available_excluded = runner.regression_command(True)
    missing_command, missing_excluded = runner.regression_command(False)
    assert available_excluded == [] and not any("--ignore" in item for item in available_command)
    assert missing_excluded == [{"path": "tests/test_pipeline.py", "reason": "openpyxl unavailable; dependency installation prohibited"}]
    assert "--ignore=tests/test_pipeline.py" in missing_command


def test_incremental_stress_rejects_peak_memory_above_limit() -> None:
    below = SimpleNamespace(peak_bytes=incremental_stress.PEAK_MEMORY_LIMIT_BYTES)
    above = SimpleNamespace(peak_bytes=incremental_stress.PEAK_MEMORY_LIMIT_BYTES + 1)
    incremental_stress._enforce_peak_memory(below, "test")
    with pytest.raises(RuntimeError, match="peak_memory_exceeds_1_5_gib"):
        incremental_stress._enforce_peak_memory(above, "test")


def test_bucket_flush_checks_resources_before_write(tmp_path: Path) -> None:
    calls: list[tuple[str, int]] = []

    class Guard:
        def check_write(self, phase: str, additional_bytes: int) -> None:
            calls.append((phase, additional_bytes))

    schema = dedupe_hardening.pa.schema([dedupe_hardening.KEY_SCHEMA.field("source_file_id")])
    writers = dedupe_hardening._BucketWriters(tmp_path, schema, Guard())
    writers.writers[0].close()
    for writer in writers.writers:
        writer.close()
    writers.pending[0].append(
        dedupe_hardening.pa.RecordBatch.from_pylist(
            [{"source_file_id": "synthetic"}], schema=schema
        )
    )
    writers.pending_rows[0] = 1
    writers.pending_total_rows = 1
    writers.writers[0] = SimpleNamespace(write_table=lambda table: calls.append(("write", table.num_rows)))
    writers.flush(0)
    assert calls[0][0] == "bucket_write_0"
    assert calls[0][1] > 0
    assert calls[1] == ("write", 1)


def test_completion_audit_recomputes_privacy_evidence_hashes(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    artifact = tmp_path / "candidates.jsonl"
    artifact.write_text("synthetic\n", encoding="utf-8")
    record = {
        "path": artifact.relative_to(tmp_path).as_posix(),
        "bytes": artifact.stat().st_size,
        "sha256": hashlib.sha256(artifact.read_bytes()).hexdigest(),
    }
    monkeypatch.setattr(completion_audit, "ROOT", tmp_path)
    assert completion_audit.verify_manifest({"artifacts": [record]}, {record["path"]})[0]
    artifact.write_text("tampered\n", encoding="utf-8")
    assert not completion_audit.verify_manifest({"artifacts": [record]}, {record["path"]})[0]
    assert not completion_audit.verify_manifest({"artifacts": [{**record, "bytes": 0}]}, {record["path"]})[0]


def test_delivery_preflight_rejects_dirty_or_missing_test_evidence() -> None:
    clean = {"status": "PASS", "returncode": 0, "xml_from_current_run": True, "tests": 500, "failed": 0, "errors": 0, "skipped": 0}
    assert delivery.clean_regression(clean)
    assert not delivery.clean_regression({**clean, "errors": 1})
    assert not delivery.clean_regression({**clean, "skipped": 1})
    assert not delivery.clean_regression({**clean, "tests": 0})
    assert not delivery.clean_regression({**clean, "xml_from_current_run": False})
    requirements = [
        {"status": "PASS", "evidence": [{"executed": True, "passed": True}]}
        for _ in range(16)
    ]
    assert delivery.gate7_evidence_valid({"status": "PASS", "requirements": requirements})
    assert not delivery.gate7_evidence_valid({"status": "PASS", "requirements": requirements[:-1]})
    incomplete = [dict(item) for item in requirements]
    incomplete[0] = {"status": "PASS", "evidence": [{"executed": True, "passed": False}]}
    assert not delivery.gate7_evidence_valid({"status": "PASS", "requirements": incomplete})


def test_delivery_verifies_gate6_outputs_with_same_hash_rules(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    artifact = tmp_path / "availability_matrix.csv"
    artifact.write_text("synthetic\n", encoding="utf-8")
    monkeypatch.setattr(delivery, "ROOT", tmp_path)
    record = {
        "path": artifact.name,
        "sha256": hashlib.sha256(artifact.read_bytes()).hexdigest(),
        "bytes": artifact.stat().st_size,
    }
    assert delivery.verify_acceptance_artifacts({"outputs": [record]}, "gate6") == []
    assert delivery.verify_acceptance_artifacts({"outputs": [{**record, "sha256": "0" * 64}]}, "gate6")
    assert delivery.verify_acceptance_artifacts({"outputs": [{**record, "bytes": 0}]}, "gate6")


@pytest.mark.parametrize(
    ("text", "rule"),
    [
        ("姓名：张三", "labeled_resident_name"),
        ("现住址：某省某市某街道123号", "labeled_residential_address"),
        ("010-12345678", "landline_phone"),
        ("010-1234-5678", "landline_phone"),
        ("138-0013-8000", "mobile_phone"),
        ("+86 138 0013 8000", "mobile_phone"),
        ("0000000000000000000", "bank_account"),
    ],
)
def test_shared_handoff_scan_rejects_additional_resident_pii(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, text: str, rule: str
) -> None:
    monkeypatch.setattr(delivery, "ROOT", tmp_path)
    artifact = tmp_path / "shared.txt"
    artifact.write_text(text, encoding="utf-8")
    findings = delivery.scan_shared_file(artifact)
    assert any(item["rule"] == rule for item in findings)
    assert all(item["detail"] == "redacted-match" for item in findings)


def test_rc2_field_dictionary_covers_overlay_without_duplicates(tmp_path: Path) -> None:
    source = tmp_path / "rc1.csv"
    destination = tmp_path / "rc2.csv"
    with source.open("w", encoding="utf-8", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=["field", "description"])
        writer.writeheader()
        writer.writerow({"field": "message_id", "description": "existing"})
    delivery.write_rc2_field_dictionary(source, destination)
    delivery.write_rc2_field_dictionary(destination, destination)
    with destination.open("r", encoding="utf-8", newline="") as handle:
        rows = list(csv.DictReader(handle))
    names = [row["field"] for row in rows]
    assert len(names) == len(set(names))
    assert set(delivery.OVERLAY_FIELDS) <= set(names)
    assert rows[0]["description"] == "existing"


def test_publication_acceptance_requires_unchanged_current_pointer(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    current_path = tmp_path / delivery.CURRENT_REL
    current_path.parent.mkdir(parents=True)
    current_path.write_text("snapshots/rads-v1.0-candidate-001\n", encoding="utf-8")
    baseline_path = tmp_path / "_phase25_overnight/FINAL_BASELINE_PROTECTION.json"
    baseline_path.parent.mkdir(parents=True)
    baseline_path.write_text(json.dumps({"current_pointer": "snapshots/rads-v1.0-candidate-001"}), encoding="utf-8")
    monkeypatch.setattr(delivery, "ROOT", tmp_path)
    gate7 = {
        "status": "PASS",
        "requirements": [
            {"status": "PASS", "evidence": [{"executed": True, "passed": True}]}
            for _ in range(16)
        ],
    }
    monkeypatch.setattr(delivery, "read_json", lambda relative: gate7)
    common = {
        "d2": {}, "gate6": {}, "overlay_acceptance": {}, "baseline": {},
        "state_hash": {}, "recovery": {}, "row_reconciliation": {}, "admin": {},
        "scan": {}, "content_binding": {},
        "regression": {
            "status": "PASS", "returncode": 0, "xml_from_current_run": True,
            "tests": 500, "failed": 0, "errors": 0, "skipped": 0,
        },
    }
    failed = delivery.acceptance_report(
        **common, protected_audit={"checks": {"current_pointer_not_switched": False}}
    )
    passed = delivery.acceptance_report(
        **common, protected_audit={"checks": {"current_pointer_not_switched": True}}
    )
    assert next(item for item in failed["checks"] if item["id"] == "8.1.15")["status"] == "FAIL"
    assert next(item for item in passed["checks"] if item["id"] == "8.1.15")["status"] == "PASS"
    assert next(item for item in passed["checks"] if item["id"] == "8.1.14")["status"] == "NOT_RUN"
    current_path.write_text("snapshots/rads-v1.0-candidate-002\n", encoding="utf-8")
    switched = delivery.acceptance_report(
        **common, protected_audit={"checks": {"current_pointer_not_switched": True}}
    )
    assert next(item for item in switched["checks"] if item["id"] == "8.1.15")["status"] == "FAIL"
    current_path.write_text("snapshots/rads-v1.0-candidate-001\n", encoding="utf-8")
    complete_regression = {**common["regression"], "excluded": []}
    complete = delivery.acceptance_report(
        **{**common, "regression": complete_regression},
        protected_audit={"checks": {"current_pointer_not_switched": True}},
    )
    assert next(item for item in complete["checks"] if item["id"] == "8.1.14")["status"] == "PASS"


def test_master_report_status_does_not_hide_blockers() -> None:
    assert report_builder.choose_final_status({}, [True], False) == "DATA_FOUNDATION_TECHNICAL_READY_PENDING_APPROVAL"
    ready = {
        "status": "PASS", "returncode": 0, "xml_from_current_run": True,
        "tests": 492, "failed": 0, "errors": 0, "skipped": 0, "excluded": [],
    }
    assert report_builder.final_regression_ready(ready)
    assert not report_builder.final_regression_ready({**ready, "tests": 491})
    assert not report_builder.final_regression_ready({**ready, "excluded": ["tests/test_pipeline.py"]})
    assert not report_builder.final_regression_ready({**ready, "xml_from_current_run": False})
    assert report_builder.choose_final_status({}, [False], False) == "BLOCKED"
    assert report_builder.choose_final_status({"blockers": ["openpyxl unavailable"]}, [True], False) == "BLOCKED"
    assert report_builder.choose_final_status({}, [True], True) == "FAIL"
