from __future__ import annotations

import importlib
import json
import os
import platform
import shutil
import subprocess
import sys
from pathlib import Path

import psutil

ROOT = Path(os.getenv("RADS_PROJECT_ROOT", Path(__file__).resolve().parents[2]))
OUT = ROOT / "_phase1_evidence" / "environment_baseline.json"
MODULES = ["numpy", "pandas", "polars", "pyarrow", "openpyxl", "sklearn", "torch", "transformers", "jieba", "fastapi", "pydantic", "httpx", "uvicorn", "sqlalchemy", "dotenv", "openai", "llama_index"]
packages = {}
for name in MODULES:
    try:
        module = importlib.import_module(name)
        packages[name] = {"status": "ok", "version": getattr(module, "__version__", ""), "file": getattr(module, "__file__", "")}
    except Exception as exc:
        packages[name] = {"status": "failed", "error": f"{type(exc).__name__}: {exc}"}
try:
    import torch
    gpu = {"available": torch.cuda.is_available(), "cuda_version": torch.version.cuda,
           "device_name": torch.cuda.get_device_name(0) if torch.cuda.is_available() else None,
           "device_count": torch.cuda.device_count()}
except Exception as exc:
    gpu = {"available": False, "error": str(exc)}
nvidia = ""
if shutil.which("nvidia-smi"):
    nvidia = subprocess.run(["nvidia-smi", "--query-gpu=name,driver_version,memory.total,memory.used", "--format=csv,noheader"], capture_output=True, text=True, encoding="utf-8", errors="replace").stdout.strip()
mem = psutil.virtual_memory()
disk = psutil.disk_usage(str(ROOT))
payload = {
    "captured_at": __import__("datetime").datetime.now().astimezone().isoformat(timespec="seconds"),
    "python": sys.executable,
    "python_version": sys.version,
    "platform": platform.platform(),
    "py_no_user_site": os.getenv("PYTHONNOUSERSITE"),
    "site_enable_user_site": __import__("site").ENABLE_USER_SITE,
    "sys_path": sys.path,
    "packages": packages,
    "gpu": gpu,
    "nvidia_smi": nvidia,
    "cpu_logical": psutil.cpu_count(logical=True),
    "cpu_physical": psutil.cpu_count(logical=False),
    "memory_total_bytes": mem.total,
    "memory_available_bytes": mem.available,
    "disk_total_bytes": disk.total,
    "disk_free_bytes": disk.free,
    "environment_note": "PYTHONNOUSERSITE=1 prevents conflicting user-site NumPy/scikit-learn from shadowing PulseWeave packages; project sitecustomize appends user-site only as lowest-priority fallback for missing packages. No packages installed or upgraded.",
}
OUT.write_text(json.dumps(payload, ensure_ascii=False, indent=2), encoding="utf-8")
print(json.dumps({"python": sys.executable, "packages": {k: v["status"] for k, v in packages.items()}, "gpu": gpu, "nvidia_smi": nvidia}, ensure_ascii=False, indent=2))
