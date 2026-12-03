"""Reproducible offline environment inspection; emits no message text."""
from __future__ import annotations

from datetime import datetime
from pathlib import Path
from typing import Any
import importlib.metadata
import json
import os
import subprocess
import sys


def _package_versions() -> dict[str, str | None]:
    values: dict[str, str | None] = {}
    for name in ("numpy", "scikit-learn", "torch", "transformers", "sentence-transformers", "pandas", "pyarrow", "PyYAML", "pytest"):
        try:
            values[name] = importlib.metadata.version(name)
        except importlib.metadata.PackageNotFoundError:
            values[name] = None
    return values


def inspect_environment(python_executable: str | None = None, *, run_default_import_probe: bool = True) -> dict[str, Any]:
    python = python_executable or sys.executable
    default_probe: dict[str, Any] = {"status": "not_run"}
    if run_default_import_probe:
        env = dict(os.environ)
        env.pop("PYTHONNOUSERSITE", None)
        probe = subprocess.run(
            [python, "-s", "-c", "import sklearn; print(sklearn.__version__)"],
            capture_output=True, text=True, timeout=30, env=env,
        )
        default_probe = {
            "status": "ok" if probe.returncode == 0 else "failed",
            "returncode": probe.returncode,
            "error_tail": probe.stderr.strip().splitlines()[-1:] if probe.returncode else [],
            "note": "Isolated interpreter probe with -s; no packages installed or modified.",
        }
    clean_env = dict(os.environ)
    clean_env["PYTHONNOUSERSITE"] = "1"
    code = (
        "import json, torch, numpy, sklearn; "
        "print(json.dumps({'torch':torch.__version__,'cuda_build':torch.version.cuda,"
        "'cuda_available':torch.cuda.is_available(),'device_count':torch.cuda.device_count(),"
        "'numpy':numpy.__version__,'sklearn':sklearn.__version__}))"
    )
    clean = subprocess.run([python, "-s", "-c", code], capture_output=True, text=True, timeout=60, env=clean_env)
    clean_probe: dict[str, Any] = {"status": "ok" if clean.returncode == 0 else "failed"}
    if clean.returncode == 0:
        clean_probe.update(json.loads(clean.stdout.strip().splitlines()[-1]))
    else:
        clean_probe["error_tail"] = clean.stderr.strip().splitlines()[-1:]
    gpu: dict[str, Any] = {"nvidia_smi_available": False}
    try:
        result = subprocess.run(
            ["nvidia-smi", "--query-gpu=name,memory.total,driver_version", "--format=csv,noheader"],
            capture_output=True, text=True, timeout=15,
        )
        gpu = {
            "nvidia_smi_available": result.returncode == 0,
            "devices": [line.strip() for line in result.stdout.splitlines() if line.strip()],
            "returncode": result.returncode,
        }
    except (OSError, subprocess.TimeoutExpired) as exc:
        gpu["error"] = f"{type(exc).__name__}: {exc}"
    cache_roots = [Path.home() / ".cache" / "huggingface" / "hub", Path.home() / ".cache" / "torch" / "hub"]
    if os.environ.get("HF_HOME"):
        cache_roots.append(Path(os.environ["HF_HOME"]))
    cache: list[dict[str, Any]] = []
    for root in cache_roots:
        if root.name == "__missing__":
            continue
        exists = root.exists()
        entries = sorted(item.name for item in root.iterdir()) if exists else []
        weights = []
        if exists:
            weights = [item.name for item in root.iterdir() if item.is_file() and item.suffix.lower() in {".safetensors", ".bin", ".pt", ".pth", ".onnx"}]
        cache.append({"path": str(root), "exists": exists, "entry_count": len(entries), "entries": entries[:20], "top_level_weights": weights})
    return {
        "generated_at": datetime.now().astimezone().isoformat(),
        "python_executable": python,
        "python_version": sys.version,
        "standard_run_prefix": "PYTHONNOUSERSITE=1",
        "package_versions": _package_versions(),
        "default_user_site_probe": default_probe,
        "isolated_clean_probe": clean_probe,
        "gpu": gpu,
        "model_caches": cache,
        "local_embedding_status": "BLOCKED_NO_LOCAL_MODEL" if not any(item["top_level_weights"] for item in cache) else "READY_UNTESTED",
        "deepseek_status": "BLOCKED_REMOTE_PAID_API_FORBIDDEN",
        "network_access_during_inspection": False,
        "downloads_performed": 0,
        "raw_text_uploaded": False,
    }


def write_environment_report(path: str | Path, report: dict[str, Any]) -> None:
    target = Path(path)
    target.parent.mkdir(parents=True, exist_ok=True)
    target.write_text(json.dumps(report, ensure_ascii=False, indent=2), encoding="utf-8")
