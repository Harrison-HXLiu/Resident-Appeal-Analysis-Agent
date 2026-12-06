"""Environment- and config-driven path resolution for the Phase 4.2 products.

Environment variables
---------------------
RADS_DATA_ROOT     Root that holds the frozen production inputs.
RADS_RELEASE_ROOT  Root that holds built release artefacts.
RADS_CACHE_ROOT    Scratch/cache root for intermediate parquet.
RADS_REPORT_ROOT   Root for rendered city reports.
RADS_CONFIG_PATH   YAML config describing logical asset locations.

The config file never contains absolute paths; every entry is resolved against
``RADS_DATA_ROOT`` (inputs) or ``RADS_RELEASE_ROOT`` (outputs).
"""
from __future__ import annotations

import os
from dataclasses import dataclass
from functools import lru_cache
from pathlib import Path
from typing import Any

import yaml

_PACKAGE_DIR = Path(__file__).resolve().parent
_REPO_DIR = _PACKAGE_DIR.parents[2]
_DEFAULT_CONFIG = _REPO_DIR / "configs" / "rads_v3.yaml"


def _env_path(name: str, default: Path) -> Path:
    raw = os.getenv(name)
    return Path(raw).expanduser().resolve() if raw else default.resolve()


@dataclass(frozen=True)
class Phase42Paths:
    data_root: Path
    release_root: Path
    cache_root: Path
    report_root: Path
    config_path: Path

    def input(self, relative: str) -> Path:
        return (self.data_root / relative).resolve()

    def output(self, relative: str) -> Path:
        return (self.release_root / relative).resolve()

    def cache(self, relative: str) -> Path:
        return (self.cache_root / relative).resolve()


@dataclass(frozen=True)
class Phase42Config:
    paths: Phase42Paths
    raw: dict[str, Any]

    @property
    def release_id(self) -> str:
        return str(self.raw["release"]["release_id"])

    @property
    def statistics_version(self) -> str:
        return str(self.raw["release"]["statistics_version"])

    @property
    def taxonomy_version(self) -> str:
        return str(self.raw["release"]["taxonomy_version"])

    @property
    def template_version(self) -> str:
        return str(self.raw["release"]["template_version"])

    @property
    def date_cutoff(self) -> str:
        return str(self.raw["policy"]["date_cutoff"])

    def input_path(self, key: str) -> Path:
        primary = self.paths.input(self.raw["inputs"][key])
        if primary.exists():
            return primary
        # Cloud packages ship dictionaries/configs inside the release; fall back to
        # those so the service can run without the production data tree.
        for candidate in (
            self.paths.release_root / "dictionaries" / primary.name,
            self.paths.release_root / "configs" / primary.name,
        ):
            if candidate.exists():
                return candidate
        return primary

    def output_path(self, key: str) -> Path:
        return self.paths.output(self.raw["outputs"][key])

    def section(self, key: str) -> dict[str, Any]:
        return dict(self.raw.get(key, {}))

    def package_config(self, name: str) -> Path:
        """Resolve a config file that ships with the repository, not with the data."""
        override = os.getenv("RADS_GEOGRAPHY_OVERRIDES")
        if name == "geography_overrides_v1.yaml" and override:
            return Path(override).expanduser().resolve()
        return (_REPO_DIR / "configs" / name).resolve()


@lru_cache(maxsize=1)
def get_config() -> Phase42Config:
    config_path = _env_path("RADS_CONFIG_PATH", _DEFAULT_CONFIG)
    if not config_path.exists():
        raise FileNotFoundError(
            f"RADS config not found at {config_path}. Set RADS_CONFIG_PATH or provide configs/rads_v3.yaml"
        )
    raw = yaml.safe_load(config_path.read_text(encoding="utf-8"))

    data_root = _env_path("RADS_DATA_ROOT", Path(raw["defaults"]["data_root"]))
    release_root = _env_path("RADS_RELEASE_ROOT", Path(raw["defaults"]["release_root"]))
    cache_root = _env_path("RADS_CACHE_ROOT", Path(raw["defaults"]["cache_root"]))
    report_root = _env_path("RADS_REPORT_ROOT", Path(raw["defaults"]["report_root"]))

    paths = Phase42Paths(
        data_root=data_root,
        release_root=release_root,
        cache_root=cache_root,
        report_root=report_root,
        config_path=config_path,
    )
    return Phase42Config(paths=paths, raw=raw)


def reset_config_cache() -> None:
    get_config.cache_clear()
