"""Path resolution for the migrated Phase 4.1 / Phase 4.2-A pipeline tools.

The original scripts hardcoded ``E:\\居民政治诉求分析AGENT``. After migration they
resolve the production tree from ``RADS_DATA_ROOT`` and fail with a clear message
when it is not configured, so a clean clone never silently points at a missing
machine-specific directory.
"""
from __future__ import annotations

import os
from pathlib import Path

ENV_VAR = "RADS_DATA_ROOT"


def project_root() -> Path:
    raw = os.getenv(ENV_VAR)
    if not raw:
        raise SystemExit(
            f"{ENV_VAR} is not set. Point it at the production data root that contains "
            "02_ACTIVE/, _phase26_recovery_v2/ and warehouse/ before running the migrated tools."
        )
    root = Path(raw).expanduser().resolve()
    if not root.exists():
        raise SystemExit(f"{ENV_VAR} points at a non-existent directory: {root}")
    return root


def phase_dir(*parts: str) -> Path:
    return project_root().joinpath(*parts)
