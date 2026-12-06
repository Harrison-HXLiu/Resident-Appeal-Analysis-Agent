from __future__ import annotations

import hashlib
import importlib.util
import json
from pathlib import Path

import pytest

TOOLS = Path(__file__).resolve().parents[1] / "tools"
SPEC = importlib.util.spec_from_file_location(
    "audit_overlay_rc2",
    TOOLS / "audit_overlay_rc2.py",
)
audit = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(audit)


@pytest.mark.parametrize("relative", ["C:/outside/large-file.parquet", "../outside.parquet"])
def test_overlay_audit_rejects_unsafe_paths_before_hashing(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, relative: str
) -> None:
    directory = tmp_path / "overlay"
    directory.mkdir()

    def forbidden_hash(path: Path) -> str:
        raise AssertionError(f"unsafe path was read: {path}")

    monkeypatch.setattr(audit, "sha256", forbidden_hash)
    with pytest.raises(ValueError, match="unsafe overlay manifest path"):
        audit.manifest_files(directory, {"files": [{"path": relative}]})


def test_privacy_artifacts_are_controlled_and_aggregate(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    root = tmp_path
    closure = root / "closure"
    closure.mkdir()
    monkeypatch.setattr(audit, "ROOT", root)
    monkeypatch.setattr(audit, "CLOSURE", closure)
    audit.OUT = closure / "overlay_rc2_acceptance.json"
    new = {
        "snapshot_id": "synthetic-overlay",
        "privacy_version": "phase2-privacy-v0.2.1-candidate",
        "source_filter": "is_current AND valid_for_text_analysis",
        "expected_rows": 1,
        "leak_scan": {"persisted_rows_scanned": 1},
        "resources": {"execution_window": {"deadline": "2026-12-02T13:59:39Z"}},
    }
    result = {
        "generated_at_utc": "2026-12-02T12:00:00+00:00",
        "status": "PASS", "old_rows": 1, "new_rows": 1,
        "missing_message_ids": 0, "extra_message_ids": 0,
        "source_content_hash_changed": 0, "classification_input_hash_changed": 1,
        "title_content_masked_text_changed": 1, "nonempty_masked_text_blanked": 0,
        "independent_rule_replay_rows": 1, "independent_rule_replay_mismatches": 0,
        "independent_rule_replay_missing": 0, "independent_persisted_pii_records": 0,
        "source_shards_completed": 1, "source_row_group_tasks_completed": 1,
        "source_shard_peak_working_set_bytes": 1024,
        "checks": {"synthetic": True}, "publication_status": "NOT_PUBLISHED",
        "residual_risks": ["synthetic residual risk"],
    }
    candidates = [{
        "message_id": "synthetic-1", "reason": "masked_complex_pii_manual_review",
        "title_masked": "合成[姓名已脱敏]", "content_masked": "合成正文", "reply_masked": "",
    }]
    audit.OUT.write_text(json.dumps(result), encoding="utf-8")
    audit._write_privacy_artifacts(
        new=new, old={"snapshot_id": "synthetic-old"}, result=result,
        old_privacy_versions={"phase2-privacy-v0.2.0-candidate"},
        empty_counts=audit.Counter({"reply_masked": 1}),
        mask_counts=audit.Counter({"name": 1}), records_with_mask=1,
        review_candidates=candidates,
        synthetic_metrics={"cases": 1, "passed": 1, "failed": 0},
    )
    required = {
        "privacy_overlay_manifest.json", "privacy_version_diff.csv",
        "privacy_quality_summary.json", "privacy_review_candidates/candidates.jsonl",
        "privacy_review_candidates/manifest.json", "LOCAL_MODEL_PRIVACY_BENCHMARK.md",
        "PRIVACY_OVERLAY_FINAL_REPORT.md", "privacy_evidence_manifest.json",
    }
    assert all((closure / relative).is_file() for relative in required)
    quality = json.loads((closure / "privacy_quality_summary.json").read_text(encoding="utf-8"))
    assert quality["status"] == "PASS"
    assert quality["review_candidates"]["shareable"] is False
    assert quality["text_accounting"]["records_with_known_mask_token"] == 1
    review = json.loads((closure / "privacy_review_candidates/manifest.json").read_text(encoding="utf-8"))
    assert review["contains_raw_text"] is False
    assert review["shareable"] is False
    assert review["candidate_count"] == 1


def test_recomputed_input_hash_binds_masked_text_and_metadata() -> None:
    row = {
        "title_masked": "合成标题", "content_masked": "合成正文", "reply_masked": "",
        "city_code": "320500", "post_date": "2026-01-01", "ctype_raw": "建议",
        "schema_version": "1.0", "cleaning_version": "v1",
        "privacy_version": "phase2-privacy-v0.2.1-candidate",
    }
    payload = {
        "masked_text": {"title": "合成标题", "content": "合成正文", "reply": ""},
        "city_code": "320500", "post_date": "2026-01-01", "ctype_raw": "建议",
        "schema_version": "1.0", "cleaning_version": "v1",
        "privacy_version": "phase2-privacy-v0.2.1-candidate",
    }
    expected = hashlib.sha256(json.dumps(payload, ensure_ascii=False, sort_keys=True).encode("utf-8")).hexdigest()
    assert audit.recomputed_input_hash(row) == expected
    assert audit.recomputed_input_hash({**row, "content_masked": "不同正文"}) != expected
