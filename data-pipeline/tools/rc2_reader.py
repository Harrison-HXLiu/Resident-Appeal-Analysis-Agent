from __future__ import annotations

import argparse
import hashlib
import json
from pathlib import Path
from typing import Any

PROJECT_ROOT = Path(__file__).resolve().parents[2]
DEFAULT_MANIFEST = PROJECT_ROOT / "warehouse" / "phase2_candidate" / "rc2" / "rads-v1.0-rc2-candidate" / "manifest.json"
BASE_FILE_COUNT = 3114


def sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for block in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(block)
    return digest.hexdigest()


def resolve_asset(manifest_path: Path, asset: dict[str, Any]) -> Path:
    candidate = (manifest_path.parent / asset["path"]).resolve()
    if not candidate.is_relative_to(PROJECT_ROOT.resolve()):
        raise ValueError(f"asset escapes project root: {asset['id']}")
    if not candidate.is_file():
        raise FileNotFoundError(f"asset not found: {asset['id']}: {candidate}")
    return candidate


def load_manifest(path: Path = DEFAULT_MANIFEST) -> dict[str, Any]:
    manifest = json.loads(path.read_text(encoding="utf-8"))
    if manifest.get("snapshot_id") != "rads-v1.0-rc2-candidate":
        raise ValueError("not an RC2 composite manifest")
    if manifest.get("publication_status") != "NOT_PUBLISHED":
        raise ValueError("RC2 publication boundary is invalid")
    return manifest


def declared_dataset_paths(document: dict[str, Any]) -> set[str]:
    paths: set[str] = set()

    def collect(value: Any) -> None:
        if isinstance(value, dict):
            if isinstance(value.get("path"), str):
                paths.add(value["path"].replace("\\", "/"))
            for nested in value.values():
                collect(nested)
        elif isinstance(value, list):
            for nested in value:
                collect(nested)

    collect(document.get("files", []))
    collect(document.get("datasets", {}))
    return paths


def verify_dataset_file_set(manifest_path: Path, file_hashes: dict[str, str]) -> None:
    document = json.loads(manifest_path.read_text(encoding="utf-8-sig"))
    declared = declared_dataset_paths(document)
    actual = {
        path.relative_to(manifest_path.parent).as_posix()
        for path in manifest_path.parent.rglob("*.parquet") if path.is_file()
    }
    supplied = set(file_hashes)
    if not declared or declared != actual or supplied != declared:
        raise ValueError(
            f"dataset file set mismatch: {manifest_path.name}; "
            f"declared={len(declared)}, actual={len(actual)}, supplied={len(supplied)}"
        )


def safe_dataset_path(manifest_path: Path, relative: str, root: Path) -> Path:
    relative_path = Path(relative)
    data_path = (manifest_path.parent / relative_path).resolve()
    if (
        relative_path.is_absolute()
        or ".." in relative_path.parts
        or not data_path.is_relative_to(root)
    ):
        raise ValueError(f"dataset file escapes project root: {relative}")
    if not data_path.is_file():
        raise FileNotFoundError(f"dataset file not found: {relative}")
    return data_path


def verify(path: Path = DEFAULT_MANIFEST, *, deep: bool = False) -> dict[str, Any]:
    manifest = load_manifest(path)
    assets = manifest.get("assets")
    if not isinstance(assets, list) or not assets:
        raise ValueError("RC2 manifest must contain assets")
    required_assets = {"base-candidate-001", "privacy-overlay-rc2", "readiness-matrix", "acceptance-report", "read-entry"}
    ids = [asset.get("id") for asset in assets]
    if len(ids) != len(set(ids)) or not required_assets <= set(ids):
        raise ValueError("RC2 manifest has duplicate or missing required assets")
    if manifest.get("technical_acceptance_status") != "PASS":
        raise ValueError("RC2 technical acceptance must be PASS before verification")
    root = PROJECT_ROOT.resolve()
    checked = []
    authenticated: dict[str, bytes] = {}
    for asset in assets:
        resolved = resolve_asset(path, asset)
        actual = sha256(resolved)
        if actual != str(asset["sha256"]).lower():
            raise ValueError(f"asset hash mismatch: {asset['id']}")
        checked.append({"id": asset["id"], "sha256": actual})
        authenticated[asset["id"]] = resolved.read_bytes()
    acceptance_asset = next(item for item in assets if item.get("id") == "acceptance-report")
    acceptance = json.loads(authenticated["acceptance-report"].decode("utf-8-sig"))
    if acceptance.get("technical_acceptance_status") != "PASS":
        raise ValueError("RC2 acceptance report technical status must be PASS")
    if acceptance.get("snapshot_id") != manifest["snapshot_id"] or acceptance.get("publication_status") != "NOT_PUBLISHED":
        raise ValueError("RC2 acceptance snapshot or publication boundary mismatch")
    checks = acceptance.get("checks")
    if not isinstance(checks, list) or not checks or any(
        not isinstance(item, dict) or item.get("status") not in {"PASS", "REVIEW_REQUIRED"}
        for item in checks
    ):
        raise ValueError("RC2 acceptance contains failed, missing, or unrun checks")
    binding = acceptance.get("content_binding")
    if not isinstance(binding, dict):
        raise ValueError("RC2 acceptance lacks content binding")
    base_asset = next(item for item in assets if item.get("id") == "base-candidate-001")
    overlay_asset = next(item for item in assets if item.get("id") == "privacy-overlay-rc2")
    if (
        binding.get("snapshot_id") != manifest["snapshot_id"]
        or str(binding.get("base_manifest_sha256", "")).lower() != hashlib.sha256(authenticated["base-candidate-001"]).hexdigest()
        or str(binding.get("overlay_manifest_sha256", "")).lower() != hashlib.sha256(authenticated["privacy-overlay-rc2"]).hexdigest()
    ):
        raise ValueError("RC2 acceptance is not bound to current base/overlay manifests")
    dataset_binding = binding.get("dataset_file_hashes")
    if not isinstance(dataset_binding, dict):
        raise ValueError("RC2 acceptance lacks dataset file hashes")
    for asset in (base_asset, overlay_asset):
        if asset.get("file_hashes") != dataset_binding.get(asset["id"]):
            raise ValueError(f"RC2 acceptance dataset binding mismatch: {asset['id']}")
    for asset in assets:
        if not deep or asset.get("kind") != "dataset_manifest":
            continue
        resolved = resolve_asset(path, asset)
        file_hashes = asset.get("file_hashes")
        if not isinstance(file_hashes, dict) or not file_hashes:
            raise ValueError(f"dataset manifest has no file hashes: {asset['id']}")
        verify_dataset_file_set(resolved, file_hashes)
        document = json.loads(authenticated[asset["id"]].decode("utf-8-sig"))
        records = [record for record in document.get("files", []) if isinstance(record, dict) and isinstance(record.get("path"), str)]
        if {record["path"].replace("\\", "/") for record in records} != set(file_hashes):
            raise ValueError(f"dataset manifest lacks authenticated file records: {asset['id']}")
        for record in records:
            relative = record["path"].replace("\\", "/")
            expected = file_hashes[relative]
            data_path = safe_dataset_path(resolved, relative, root)
            if str(record.get("sha256", "")).lower() != str(expected).lower():
                raise ValueError(f"dataset manifest hash differs from RC2: {record['path']}")
            if "bytes" in record and int(record["bytes"]) != data_path.stat().st_size:
                raise ValueError(f"dataset manifest bytes differ from file: {record['path']}")
        if asset["id"] == "privacy-overlay-rc2":
            base_document = json.loads(authenticated["base-candidate-001"].decode("utf-8-sig"))
            if document.get("snapshot_id") != base_document.get("snapshot_id") or str(document.get("source_manifest_sha256", "")).lower() != hashlib.sha256(authenticated["base-candidate-001"]).hexdigest():
                raise ValueError("overlay is not bound to the packaged base snapshot")
        if asset["id"] == "base-candidate-001" and len(file_hashes) != BASE_FILE_COUNT:
            raise ValueError("base candidate must contain exactly 3114 file hashes")
        for relative, expected in file_hashes.items():
            data_path = safe_dataset_path(resolved, relative, root)
            if sha256(data_path) != str(expected).lower():
                raise ValueError(f"dataset file hash mismatch: {relative}")
            checked.append({"id": f"{asset['id']}:{relative}", "sha256": expected})
    return {"status": "PASS", "snapshot_id": manifest["snapshot_id"], "checked_assets": len(checked), "deep": deep}


def inspect(path: Path = DEFAULT_MANIFEST) -> dict[str, Any]:
    manifest = load_manifest(path)
    return {
        "snapshot_id": manifest["snapshot_id"], "base_snapshot": manifest["base_snapshot"],
        "publication_status": manifest["publication_status"], "acceptance_status": manifest["acceptance_status"],
        "datasets": manifest["datasets"], "overlay": manifest["overlay"],
        "assets": [{"id": asset["id"], "kind": asset["kind"], "path": asset["path"]} for asset in manifest["assets"]],
        "read_policy": manifest["read_policy"],
    }


def main() -> None:
    parser = argparse.ArgumentParser(description="Resolve and verify the controlled RADS RC2 composite candidate")
    parser.add_argument("--manifest", type=Path, default=DEFAULT_MANIFEST)
    parser.add_argument("--verify", action="store_true")
    parser.add_argument("--deep", action="store_true", help="also hash every base dataset file referenced by its manifest")
    args = parser.parse_args()
    result = verify(args.manifest, deep=args.deep) if args.verify else inspect(args.manifest)
    print(json.dumps(result, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
