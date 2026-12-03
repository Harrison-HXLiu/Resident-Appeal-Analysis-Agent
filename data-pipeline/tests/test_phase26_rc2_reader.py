from __future__ import annotations

import hashlib
import importlib.util
import json
from pathlib import Path

import pytest

TOOLS = Path(__file__).resolve().parents[1] / "tools"
READER_PATH = TOOLS / "rc2_reader.py"
SPEC = importlib.util.spec_from_file_location("rc2_reader", READER_PATH)
rc2_reader = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(rc2_reader)
BUILDER_PATH = TOOLS / "build_rc2_delivery.py"
BUILDER_SPEC = importlib.util.spec_from_file_location("build_rc2_delivery", BUILDER_PATH)
builder = importlib.util.module_from_spec(BUILDER_SPEC)
BUILDER_SPEC.loader.exec_module(builder)


def write_manifest(root: Path, *, publication_status: str = "NOT_PUBLISHED") -> Path:
    data = root / "data.parquet"
    data.write_bytes(b"synthetic-parquet")
    data_hash = rc2_reader.sha256(data)
    base = root / "base.json"
    base.write_text(json.dumps({
        "snapshot_id": "rads-v1.0-candidate-001",
        "files": [{"path": "data.parquet", "sha256": data_hash, "bytes": data.stat().st_size}],
        "datasets": {"synthetic": {"paths": ["data.parquet"]}},
    }) + "\n", encoding="utf-8")
    asset = root / "asset.json"
    asset.write_text(json.dumps({
        "snapshot_id": "rads-v1.0-candidate-001",
        "source_manifest_sha256": rc2_reader.sha256(base),
        "files": [{"path": "data.parquet", "sha256": data_hash, "bytes": data.stat().st_size}],
        "datasets": {"synthetic": {"paths": ["data.parquet"]}},
    }) + "\n", encoding="utf-8")
    acceptance = root / "acceptance.json"
    acceptance.write_text(json.dumps({
        "acceptance_status": "REVIEW_REQUIRED", "technical_acceptance_status": "PASS",
        "snapshot_id": "rads-v1.0-rc2-candidate", "publication_status": "NOT_PUBLISHED",
        "checks": [{"id": "synthetic", "status": "PASS"}],
        "content_binding": {
            "snapshot_id": "rads-v1.0-rc2-candidate",
            "base_manifest_sha256": hashlib.sha256(base.read_bytes()).hexdigest(),
            "overlay_manifest_sha256": hashlib.sha256(asset.read_bytes()).hexdigest(),
            "dataset_file_hashes": {
                "base-candidate-001": {"data.parquet": data_hash},
                "privacy-overlay-rc2": {"data.parquet": data_hash},
            },
        },
    }), encoding="utf-8")
    entries = []
    for asset_id, kind, asset_path in (
        ("base-candidate-001", "dataset_manifest", base),
        ("privacy-overlay-rc2", "dataset_manifest", asset),
        ("readiness-matrix", "reference", asset),
        ("acceptance-report", "document", acceptance),
        ("read-entry", "document", asset),
    ):
        entry = {"id": asset_id, "kind": kind, "path": asset_path.name,
                 "sha256": rc2_reader.sha256(asset_path)}
        if kind == "dataset_manifest":
            entry["file_hashes"] = {"data.parquet": rc2_reader.sha256(data)}
        entries.append(entry)
    manifest = root / "manifest.json"
    manifest.write_text(json.dumps({
        "snapshot_id": "rads-v1.0-rc2-candidate", "base_snapshot": "base",
        "publication_status": publication_status, "acceptance_status": "PASS", "technical_acceptance_status": "PASS",
        "datasets": {}, "overlay": {}, "read_policy": {},
        "assets": entries,
    }), encoding="utf-8")
    return manifest


def test_rc2_reader_verifies_manifest_and_deep_file_hashes(tmp_path, monkeypatch):
    monkeypatch.setattr(rc2_reader, "PROJECT_ROOT", tmp_path)
    monkeypatch.setattr(rc2_reader, "BASE_FILE_COUNT", 1)
    manifest = write_manifest(tmp_path)
    assert rc2_reader.verify(manifest)["checked_assets"] == 5
    assert rc2_reader.verify(manifest, deep=True)["checked_assets"] == 7
    (tmp_path / "data.parquet").write_bytes(b"tampered!-parquet")
    with pytest.raises(ValueError, match="dataset file hash mismatch"):
        rc2_reader.verify(manifest, deep=True)


def test_rc2_reader_rejects_asset_traversal(tmp_path, monkeypatch):
    monkeypatch.setattr(rc2_reader, "PROJECT_ROOT", tmp_path / "allowed")
    manifest = write_manifest(tmp_path)
    with pytest.raises(ValueError, match="escapes project root"):
        rc2_reader.verify(manifest)


def test_rc2_reader_rejects_published_composite(tmp_path, monkeypatch):
    monkeypatch.setattr(rc2_reader, "PROJECT_ROOT", tmp_path)
    manifest = write_manifest(tmp_path, publication_status="PUBLISHED")
    with pytest.raises(ValueError, match="publication boundary"):
        rc2_reader.verify(manifest)


@pytest.mark.parametrize("mutation", ["empty_assets", "empty_hashes", "missing_required", "omitted_dataset_file"])
def test_rc2_reader_rejects_incomplete_composite(tmp_path, monkeypatch, mutation):
    monkeypatch.setattr(rc2_reader, "PROJECT_ROOT", tmp_path)
    monkeypatch.setattr(rc2_reader, "BASE_FILE_COUNT", 1)
    manifest_path = write_manifest(tmp_path)
    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    if mutation == "empty_assets":
        manifest["assets"] = []
    elif mutation == "empty_hashes":
        manifest["assets"][0]["file_hashes"] = {}
    elif mutation == "omitted_dataset_file":
        (tmp_path / "undeclared.parquet").write_bytes(b"synthetic-undeclared")
    else:
        manifest["assets"] = manifest["assets"][:1]
    manifest_path.write_text(json.dumps(manifest), encoding="utf-8")
    with pytest.raises(ValueError):
        rc2_reader.verify(manifest_path, deep=True)


def test_rc2_reader_separates_technical_acceptance_from_business_review(tmp_path, monkeypatch):
    monkeypatch.setattr(rc2_reader, "PROJECT_ROOT", tmp_path)
    monkeypatch.setattr(rc2_reader, "BASE_FILE_COUNT", 1)
    manifest_path = write_manifest(tmp_path)
    document = json.loads(manifest_path.read_text(encoding="utf-8"))
    document["acceptance_status"] = "REVIEW_REQUIRED"
    document["technical_acceptance_status"] = "PASS"
    manifest_path.write_text(json.dumps(document), encoding="utf-8")
    assert rc2_reader.verify(manifest_path, deep=True)["status"] == "PASS"
    acceptance = tmp_path / "acceptance.json"
    acceptance.write_text(json.dumps({"technical_acceptance_status": "FAIL"}), encoding="utf-8")
    for asset in document["assets"]:
        if asset["id"] == "acceptance-report":
            asset["sha256"] = rc2_reader.sha256(acceptance)
    manifest_path.write_text(json.dumps(document), encoding="utf-8")
    with pytest.raises(ValueError, match="technical status"):
        rc2_reader.verify(manifest_path, deep=True)


def test_rc2_reader_rejects_stale_acceptance_binding(tmp_path, monkeypatch):
    monkeypatch.setattr(rc2_reader, "PROJECT_ROOT", tmp_path)
    monkeypatch.setattr(rc2_reader, "BASE_FILE_COUNT", 1)
    manifest_path = write_manifest(tmp_path)
    document = json.loads(manifest_path.read_text(encoding="utf-8"))
    acceptance = json.loads((tmp_path / "acceptance.json").read_text(encoding="utf-8"))
    acceptance["content_binding"]["overlay_manifest_sha256"] = "0" * 64
    (tmp_path / "acceptance.json").write_text(json.dumps(acceptance), encoding="utf-8")
    for asset in document["assets"]:
        if asset["id"] == "acceptance-report":
            asset["sha256"] = rc2_reader.sha256(tmp_path / "acceptance.json")
    manifest_path.write_text(json.dumps(document), encoding="utf-8")
    with pytest.raises(ValueError, match="not bound"):
        rc2_reader.verify(manifest_path, deep=True)


def test_rc2_reader_rejects_failed_acceptance_checks(tmp_path, monkeypatch):
    monkeypatch.setattr(rc2_reader, "PROJECT_ROOT", tmp_path)
    monkeypatch.setattr(rc2_reader, "BASE_FILE_COUNT", 1)
    manifest_path = write_manifest(tmp_path)
    document = json.loads(manifest_path.read_text(encoding="utf-8"))
    acceptance = json.loads((tmp_path / "acceptance.json").read_text(encoding="utf-8"))
    acceptance["checks"] = [{"id": "synthetic", "status": "FAIL"}]
    (tmp_path / "acceptance.json").write_text(json.dumps(acceptance), encoding="utf-8")
    for asset in document["assets"]:
        if asset["id"] == "acceptance-report":
            asset["sha256"] = rc2_reader.sha256(tmp_path / "acceptance.json")
    manifest_path.write_text(json.dumps(document), encoding="utf-8")
    with pytest.raises(ValueError, match="failed, missing, or unrun"):
        rc2_reader.verify(manifest_path, deep=True)


def test_rc2_handoff_asset_paths_follow_atomic_commit():
    manifest = {"assets": [
        {"path": "../../_phase26_quality_closure/.handoff-staging-test/01/a.md"},
        {"path": "../../warehouse/base.json"},
    ]}
    builder.rebase_handoff_asset_paths(
        manifest,
        "../../_phase26_quality_closure/.handoff-staging-test/",
        "../../_phase26_quality_closure/TEAM_HANDOFF_RC2/",
    )
    assert manifest["assets"][0]["path"] == "../../_phase26_quality_closure/TEAM_HANDOFF_RC2/01/a.md"
    assert manifest["assets"][1]["path"] == "../../warehouse/base.json"


def test_rc2_manifest_write_uses_atomic_replace(tmp_path, monkeypatch):
    target = tmp_path / "manifest.json"
    target.write_text('{"old": true}\n', encoding="utf-8")
    replacements = []
    original_replace = builder.os.replace

    def record_replace(source, destination):
        replacements.append((source, destination))
        original_replace(source, destination)

    monkeypatch.setattr(builder.os, "replace", record_replace)
    builder.write_json(target, {"new": True})
    assert target.read_text(encoding="utf-8") == '{\n  "new": true\n}\n'
    assert len(replacements) == 1
    assert replacements[0][1] == target
    assert not list(tmp_path.glob(".manifest.json.*"))


def test_rc2_manifest_write_failure_preserves_previous_file(tmp_path, monkeypatch):
    target = tmp_path / "manifest.json"
    target.write_text('{"old": true}\n', encoding="utf-8")

    def fail_replace(source, destination):
        raise OSError("simulated replace failure")

    monkeypatch.setattr(builder.os, "replace", fail_replace)
    with pytest.raises(OSError, match="simulated replace failure"):
        builder.write_json(target, {"new": True})
    assert target.read_text(encoding="utf-8") == '{"old": true}\n'
    assert not list(tmp_path.glob(".manifest.json.*"))
