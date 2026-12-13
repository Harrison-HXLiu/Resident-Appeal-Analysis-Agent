"""Audit model versions of existing candidate-scan shards before any continuation.

Rule: a scan can only be extended with the same model tag, statistics scope,
data permission and manifest. Old-model shards are never mixed with the fixed
model's predictions.
"""
from __future__ import annotations

import json
import re
from pathlib import Path
from typing import Any

MODEL_PATTERNS = (
    ("QWEN4B_FIXED", re.compile(r"fixed", re.IGNORECASE)),
    ("QWEN4B_V4B", re.compile(r"v4b|QWEN4B", re.IGNORECASE)),
    ("MACBERT_R2", re.compile(r"macbert|r2", re.IGNORECASE)),
    ("BGE_BASE_ZH", re.compile(r"bge-base-zh", re.IGNORECASE)),
    ("QWEN3_EMBED_4B", re.compile(r"qwen3", re.IGNORECASE)),
)


def _model_from_json(path: Path) -> str | None:
    try:
        payload = json.loads(path.read_text(encoding="utf-8"))
    except (ValueError, OSError, UnicodeDecodeError):
        return None
    for key in ("model", "model_tag", "model_version", "model_name"):
        value = payload.get(key)
        if isinstance(value, str) and value:
            return value
    if isinstance(payload.get("manifest"), dict):
        return _model_from_json_text(json.dumps(payload["manifest"]))
    return None


def _model_from_json_text(text: str) -> str | None:
    for tag, pattern in MODEL_PATTERNS:
        if pattern.search(text):
            return tag
    return None


def audit_scan_dir(directory: Path) -> dict[str, Any]:
    directory = Path(directory)
    parts = []
    tags: set[str] = set()
    sidecars = sorted(directory.glob("**/*.json"))
    for path in sorted(item for item in directory.glob("**/*") if item.is_file()):
        if path.suffix.lower() not in (".parquet", ".jsonl", ".csv", ".json"):
            continue
        if path.suffix.lower() == ".json":
            continue
        tag = _model_from_json_text(path.name)
        manifest_tag = None
        for sidecar in sidecars:
            if sidecar.stem.split(".")[0] == path.stem:
                manifest_tag = _model_from_json(sidecar)
                break
        if tag is None and manifest_tag:
            tag = next((t for t, p in MODEL_PATTERNS if p.search(manifest_tag)), manifest_tag)
        parts.append({"part": path.name, "bytes": path.stat().st_size,
                      "model_tag": tag or "UNKNOWN", "sidecar": manifest_tag})
        tags.add(tag or "UNKNOWN")
    for sidecar in sidecars:
        manifest_tag = _model_from_json(sidecar)
        if manifest_tag:
            for tag, pattern in MODEL_PATTERNS:
                if pattern.search(manifest_tag):
                    tags.add(tag)
    if len(tags) == 1:
        verdict = f"UNIFORM:{next(iter(tags))}"
    elif not tags:
        verdict = "NO_SHARDS"
    else:
        verdict = "MIXED_OR_UNKNOWN:DO_NOT_APPEND"
    return {
        "directory": str(directory),
        "shards": len(parts),
        "model_tags": sorted(tags),
        "verdict": verdict,
        "continuation_allowed": verdict.startswith("UNIFORM:") and next(iter(tags)) in (
            "QWEN4B_FIXED", "QWEN4B_V4B", "MACBERT_R2", "BGE_BASE_ZH", "QWEN3_EMBED_4B"),
        "policy": "只有模型标签、统计范围、数据权限与 Manifest 完全一致时才可续扫；否则新建独立发布目录重扫，禁止混合。",
        "parts": parts,
    }


def audit_scan_manifest(manifest_path: Path) -> dict[str, Any]:
    payload = json.loads(Path(manifest_path).read_text(encoding="utf-8"))
    model = str(payload.get("model") or payload.get("model_tag") or "")
    tag = next((t for t, p in MODEL_PATTERNS if p.search(model)), model or "UNKNOWN")
    return {"manifest": str(manifest_path), "model": model, "tag": tag,
            "shards": payload.get("shards"), "per_shard": payload.get("per_shard"),
            "files": payload.get("files"),
            "policy": "续扫前核对模型标签、统计范围、权限与 Manifest；不得混合旧版与修复版预测。"}
