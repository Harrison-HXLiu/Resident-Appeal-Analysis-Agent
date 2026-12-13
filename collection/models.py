"""Data contracts for Phase-8 collection, import and incremental warehouse."""
from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime
from enum import Enum
from typing import Any, Mapping

SCHEMA_VERSION = "silver-message-v1"
CANONICAL_SCHEMA_VERSION = "task8-ingest-v2"


class JobStatus(str, Enum):
    BLOCKED = "BLOCKED"
    PENDING = "PENDING"
    RUNNING = "RUNNING"
    SUCCEEDED = "SUCCEEDED"
    NOOP = "NOOP"
    PARTIAL = "PARTIAL"
    QUALITY_REJECTED = "QUALITY_REJECTED"
    FAILED = "FAILED"


class AuthorizationError(PermissionError):
    """Raised before any transport call when approval is missing."""


@dataclass(frozen=True)
class SourceSpec:
    platform_key: str
    platform_name: str
    city: str
    city_confirmation: str
    structure: str
    source_url: str
    legacy_code: str
    legacy_functions: tuple[str, ...]
    discovery_evidence: str
    access_state: str = "BLOCKED"
    blocker_code: str = "AUTHORIZATION_REQUIRED"
    authorization_evidence: str = ""
    overlap_days: int = 90
    rate_limit_per_minute: int = 30
    max_retries: int = 2
    checkpoint_mode: str = "year_stream"
    historical_refresh_required: bool = True
    field_map: Mapping[str, str] = field(default_factory=dict)
    response_paths: Mapping[str, str] = field(default_factory=dict)
    request_params: Mapping[str, Any] = field(default_factory=dict)

    @property
    def source_id(self) -> str:
        return f"{self.platform_key}:{self.city}"

    @property
    def authorized(self) -> bool:
        # Presence of an IP/host in the inventory is NOT authorization.
        return self.access_state == "AUTHORIZED" and bool(self.authorization_evidence.strip())


@dataclass(frozen=True)
class JobWindow:
    source_id: str
    start: datetime
    end: datetime
    refresh_existing: bool = True

    def __post_init__(self) -> None:
        if self.start.tzinfo is None or self.end.tzinfo is None:
            raise ValueError("Job windows must be timezone-aware")
        if self.start >= self.end:
            raise ValueError("start must be before end")


@dataclass
class CollectionResult:
    source_id: str
    status: JobStatus
    records: list[dict[str, Any]] = field(default_factory=list)
    checkpoint: dict[str, Any] = field(default_factory=dict)
    blockers: list[dict[str, str]] = field(default_factory=list)
    coverage: dict[str, Any] = field(default_factory=dict)
    metrics: dict[str, int] = field(default_factory=dict)
    message: str = ""


@dataclass(frozen=True)
class RawRecord:
    source_id: str
    external_id: str
    published_at: str
    replied_at: str | None
    title: str
    content: str
    reply_content: str | None
    reply_unit: str | None
    category: str | None
    source_url: str
    raw: Mapping[str, Any] = field(default_factory=dict, compare=False)


@dataclass(frozen=True)
class ImportSourceSpec:
    """Authorized offline batch source (CSV/XLSX/JSONL/Parquet)."""
    source_id: str
    name: str
    data_type: str
    format: str
    drop_glob: str
    authorization_basis: str
    enabled: bool = False
    admin_scope: str = ""
    time_coverage: str = ""
    update_frequency: str = ""
    retention: str = ""
    field_map: Mapping[str, str] = field(default_factory=dict)
    fixed_fields: Mapping[str, str] = field(default_factory=dict)
    id_strategy: str = "column"
    synthetic: bool = False
    timezone: str = "Asia/Shanghai"
    batch_coverage: str = "unknown"
    batch_status: str = "partial"
    expected_min_rows: int = 1
    max_anomaly_rate: float = 0.05
    historical_duplicate_risk: str = "unknown"

    def require_authorized(self) -> None:
        if self.enabled and not self.authorization_basis.strip():
            raise AuthorizationError(
                f"{self.source_id}: enabled import source without authorization basis")


@dataclass(frozen=True)
class AggregateSourceSpec:
    """Official aggregate statistics (weekly/monthly/annual reports)."""
    source_id: str
    name: str
    data_type: str = "official_aggregate"
    drop_glob: str = ""
    authorization_basis: str = ""
    enabled: bool = False
    admin_scope: str = ""
    update_frequency: str = ""
    retention: str = ""
    metric_column: str = "metric"
    value_column: str = "value"
    period_column: str = "period"
    region_column: str = "region"


@dataclass
class UpdateStats:
    raw_records: int = 0
    valid_records: int = 0
    duplicate_records: int = 0
    new_unique: int = 0
    updated_existing: int = 0
    reply_updates: int = 0
    duplicate_content: int = 0
    privacy_filtered: int = 0
    quarantined: int = 0
    files_seen: int = 0
    files_imported: int = 0
    files_skipped: int = 0

    def as_dict(self) -> dict[str, int]:
        return {
            "raw_records": self.raw_records, "valid_records": self.valid_records,
            "duplicate_records": self.duplicate_records, "new_unique": self.new_unique,
            "updated_existing": self.updated_existing, "reply_updates": self.reply_updates,
            "duplicate_content": self.duplicate_content, "privacy_filtered": self.privacy_filtered,
            "quarantined": self.quarantined, "files_seen": self.files_seen,
            "files_imported": self.files_imported, "files_skipped": self.files_skipped,
        }
