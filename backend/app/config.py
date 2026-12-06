"""Backend configuration, read from the environment only."""
from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path


def _path(name: str, default: str) -> Path:
    return Path(os.getenv(name, default)).expanduser().resolve()


def _int(name: str, default: int) -> int:
    return int(os.getenv(name, str(default)))


@dataclass(frozen=True)
class Settings:
    data_service_url: str = os.getenv("RADS_DATA_SERVICE_URL", "http://127.0.0.1:8080")
    state_db_driver: str = os.getenv("STATE_DB_DRIVER", "sqlite").lower()
    database_url: str = os.getenv("DATABASE_URL", "")
    state_root: Path = _path("RADS_STATE_ROOT", str(Path.cwd() / "state"))
    state_db: Path = _path("RADS_STATE_DB", str(Path.cwd() / "state" / "rads.sqlite3"))
    artifact_store: str = os.getenv("ARTIFACT_STORE", "local").lower()
    exports_dir: Path = _path("RADS_EXPORT_ROOT", str(Path.cwd() / "exports"))
    minio_endpoint: str = os.getenv("MINIO_ENDPOINT", "")
    minio_access_key: str = os.getenv("MINIO_ACCESS_KEY", "")
    minio_secret_key: str = os.getenv("MINIO_SECRET_KEY", "")
    minio_bucket_reports: str = os.getenv("MINIO_BUCKET_REPORTS", "appeals-reports")
    minio_bucket_exports: str = os.getenv("MINIO_BUCKET_EXPORTS", "appeals-exports")
    release_root: Path = _path("RADS_RELEASE_ROOT", str(Path.cwd() / "release"))
    host: str = os.getenv("RADS_BACKEND_HOST", "127.0.0.1")
    port: int = _int("RADS_BACKEND_PORT", 8081)
    task_ttl_hours: int = _int("RADS_TASK_TTL_HOURS", 24)
    max_concurrent_exports: int = _int("RADS_MAX_CONCURRENT_EXPORTS", 2)
    pool_min: int = _int("RADS_DB_POOL_MIN", 2)
    pool_max: int = _int("RADS_DB_POOL_MAX", 10)
    auth_mode: str = os.getenv("RADS_AUTH_MODE", "LOCAL_DEMO_ONLY")
    request_timeout_seconds: float = float(os.getenv("RADS_DATA_TIMEOUT", "30"))

    def validate(self) -> None:
        if self.state_db_driver not in ("sqlite", "postgresql"):
            raise SystemExit("STATE_DB_DRIVER must be 'sqlite' or 'postgresql'")
        if self.state_db_driver == "postgresql" and not self.database_url:
            # Never silently fall back to SQLite in production.
            raise SystemExit("STATE_DB_DRIVER=postgresql requires DATABASE_URL")
        if self.artifact_store not in ("local", "minio"):
            raise SystemExit("ARTIFACT_STORE must be 'local' or 'minio'")
        if self.artifact_store == "minio" and not (
            self.minio_endpoint and self.minio_access_key and self.minio_secret_key
        ):
            raise SystemExit("ARTIFACT_STORE=minio requires MINIO_ENDPOINT/ACCESS_KEY/SECRET_KEY")


_settings: Settings | None = None


def get_settings() -> Settings:
    global _settings
    if _settings is None:
        _settings = Settings()
    return _settings


def reset_settings_cache() -> None:
    global _settings
    _settings = None
