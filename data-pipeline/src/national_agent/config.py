from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path


def _path(name: str, default: str) -> Path:
    return Path(os.getenv(name, default)).resolve()


_DEFAULT_ROOT = Path(__file__).resolve().parents[2]


@dataclass(frozen=True)
class Settings:
    project_root: Path = _path("NATIONAL_PROJECT_ROOT", str(_DEFAULT_ROOT))
    raw_data_dir: Path = _path("NATIONAL_RAW_DATA", str(_DEFAULT_ROOT / "data"))
    phase0_dir: Path = _path("NATIONAL_PHASE0", str(_DEFAULT_ROOT / "_phase0_audit"))
    warehouse_dir: Path = _path("NATIONAL_WAREHOUSE", str(_DEFAULT_ROOT / "warehouse"))
    evidence_dir: Path = _path("NATIONAL_EVIDENCE", str(_DEFAULT_ROOT / "_phase1_evidence"))
    pipeline_version: str = os.getenv("NATIONAL_PIPELINE_VERSION", "phase1-v0.1")
    mapping_version: str = os.getenv("NATIONAL_MAPPING_VERSION", "mapping-v0.1")
    taxonomy_version: str = os.getenv("NATIONAL_TAXONOMY_VERSION", "candidate-18-v0.1")
    batch_size: int = int(os.getenv("NATIONAL_BATCH_SIZE", "2000"))


_settings: Settings | None = None


def get_settings() -> Settings:
    global _settings
    if _settings is None:
        _settings = Settings()
    return _settings
