"""Cloud release package builder and verifier.

The package contains only what the cloud service actually needs: pre-aggregated
statistics, map indexes, the report eligibility index, dictionaries, schemas and
the version manifest. It never contains the resident fact table, model weights,
training samples, private identity mappings, undesensitised cases or historical
experiment directories.

Publishing is atomic: the package is assembled in a temporary directory and then
renamed into place, and every file carries a SHA256 in the manifest.
"""
from __future__ import annotations

import hashlib
import json
import os
import shutil
import time
from pathlib import Path

from .config import Phase42Config

EXCLUDED_DIR_NAMES = {
    "facts",
    "evidence",
    "cache",
    ".cache",
    "models",
    "weights",
    "warehouse",
    "overlay",
    "experiments",
    "training_supp",
    "test_v3",
    "workbench",
    "private",
}

EXCLUDED_SUFFIXES = {".pt", ".pkl", ".safetensors", ".bin", ".ckpt", ".sqlite", ".db", ".jsonl"}


def sha256_file(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as fh:
        for chunk in iter(lambda: fh.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def _is_excluded(path: Path, root: Path) -> bool:
    rel = path.relative_to(root)
    if any(part in EXCLUDED_DIR_NAMES for part in rel.parts):
        return True
    if path.suffix.lower() in EXCLUDED_SUFFIXES:
        return True
    return False


def build_package(cfg: Phase42Config, out_dir: Path) -> dict:
    release_root = cfg.paths.release_root
    staging = out_dir.with_name(out_dir.name + ".staging")
    if staging.exists():
        shutil.rmtree(staging)
    staging.mkdir(parents=True, exist_ok=True)

    copied: list[dict] = []
    skipped: list[dict] = []

    include_roots = [
        cfg.output_path("statistics_dir"),
        cfg.output_path("map_dir"),
        cfg.output_path("reports_dir"),
        cfg.output_path("contracts_dir"),
    ]
    for source_root in include_roots:
        if not source_root.exists():
            skipped.append({"path": str(source_root), "reason": "MISSING"})
            continue
        for path in sorted(source_root.rglob("*")):
            if not path.is_file():
                continue
            rel = path.relative_to(release_root)
            if _is_excluded(path, release_root):
                skipped.append({"path": str(rel), "reason": "EXCLUDED_BY_POLICY"})
                continue
            dest = staging / rel
            dest.parent.mkdir(parents=True, exist_ok=True)
            shutil.copy2(path, dest)
            copied.append(
                {
                    "path": str(rel).replace(os.sep, "/"),
                    "bytes": dest.stat().st_size,
                    "sha256": sha256_file(dest),
                }
            )

    taxonomy_src = cfg.input_path("taxonomy")
    dictionary_sources = {
        f"dictionaries/{taxonomy_src.name}": taxonomy_src,
        "dictionaries/ctype_mapping_v1.yaml": cfg.input_path("ctype_mapping"),
        f"configs/{cfg.paths.config_path.name}": cfg.paths.config_path,
    }
    for rel_name, source in dictionary_sources.items():
        if not source.exists():
            skipped.append({"path": rel_name, "reason": "SOURCE_MISSING"})
            continue
        dest = staging / rel_name
        dest.parent.mkdir(parents=True, exist_ok=True)
        shutil.copy2(source, dest)
        copied.append(
            {
                "path": rel_name,
                "bytes": dest.stat().st_size,
                "sha256": sha256_file(dest),
            }
        )

    cases_note = staging / "cases" / "README.md"
    cases_note.parent.mkdir(parents=True, exist_ok=True)
    cases_note.write_text(
        "# 典型市民声音\n\n"
        "本发布包**不包含任何真实居民诉求文本**。\n\n"
        "- 上游全国分类输入的 `privacy_status` 全部为 `deterministic_masked_pending_case_review`；\n"
        "- 抽样中已发现未脱敏的真实姓名，自动二次脱敏无法保证排除全部个人标识；\n"
        "- 未经授权的真实案例不进入公开发布包；\n"
        "- 因此报告第四节固定返回 `CASE_UNAVAILABLE` 并给出原因。\n\n"
        "如后续获得逐条案例复核与展示授权，可通过事实包的 `part4_cases` 字段注入，"
        "无需修改代码。\n",
        encoding="utf-8",
    )
    copied.append(
        {
            "path": "cases/README.md",
            "bytes": cases_note.stat().st_size,
            "sha256": sha256_file(cases_note),
        }
    )

    total_bytes = sum(item["bytes"] for item in copied)
    manifest = {
        "package_version": cfg.release_id,
        "generated_at_utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
        "release_id": cfg.release_id,
        "statistics_version": cfg.statistics_version,
        "taxonomy_version": cfg.taxonomy_version,
        "template_version": cfg.template_version,
        "privacy_version": cfg.raw["release"]["privacy_version"],
        "approval_status": cfg.raw["release"]["approval_status"],
        "manual_validation": cfg.raw["release"]["manual_validation"],
        "date_cutoff": cfg.date_cutoff,
        "file_count": len(copied),
        "total_bytes": total_bytes,
        "total_mib": round(total_bytes / (1024 * 1024), 2),
        "files": copied,
        "excluded_policy": {
            "resident_fact_table": "research_facts_v3.parquet 不进入发布包",
            "model_weights": "*.pt / *.pkl / *.safetensors 不进入发布包",
            "training_samples": "全国训练样本与标注文本不进入发布包",
            "private_mappings": "私有身份映射不进入发布包",
            "undesensitised_cases": "未脱敏案例不进入发布包",
            "historical_experiments": "旧实验目录不进入发布包",
        },
        "skipped": skipped,
    }
    for _opt in ("topic_classification_version", "ctype_classification_version", "attributes_version", "attribute_model_version", "active_attributes", "retired_attributes", "data_updated_at"):
        if _opt in cfg.raw.get("release", {}):
            manifest[_opt] = cfg.raw["release"][_opt]
    manifest_path = staging / "RELEASE_MANIFEST.json"
    manifest_path.write_text(json.dumps(manifest, ensure_ascii=False, indent=2), encoding="utf-8")

    if out_dir.exists():
        shutil.rmtree(out_dir)
    staging.rename(out_dir)
    return manifest


def verify_package(package_dir: Path) -> dict:
    manifest_path = package_dir / "RELEASE_MANIFEST.json"
    if not manifest_path.exists():
        return {"ok": False, "error": "MANIFEST_MISSING", "package": str(package_dir)}
    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))

    mismatches: list[dict] = []
    missing: list[str] = []
    for entry in manifest["files"]:
        path = package_dir / entry["path"]
        if not path.exists():
            missing.append(entry["path"])
            continue
        if sha256_file(path) != entry["sha256"]:
            mismatches.append({"path": entry["path"], "expected": entry["sha256"]})
        if path.stat().st_size != entry["bytes"]:
            mismatches.append({"path": entry["path"], "expected_bytes": entry["bytes"]})

    return {
        "ok": not mismatches and not missing,
        "package": str(package_dir),
        "package_version": manifest["package_version"],
        "file_count": manifest["file_count"],
        "total_bytes": manifest["total_bytes"],
        "missing": missing,
        "mismatches": mismatches,
        "checked_at_utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
    }


def detect_corruption(package_dir: Path) -> dict:
    """Negative test: corrupt one file and confirm verification fails."""
    manifest_path = package_dir / "RELEASE_MANIFEST.json"
    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    victim = package_dir / manifest["files"][0]["path"]
    original = victim.read_bytes()
    try:
        victim.write_bytes(original + b"\x00")
        result = verify_package(package_dir)
    finally:
        victim.write_bytes(original)
    restored = verify_package(package_dir)
    return {
        "corrupted_file": manifest["files"][0]["path"],
        "detected_while_corrupted": not result["ok"],
        "ok_after_restore": restored["ok"],
    }
