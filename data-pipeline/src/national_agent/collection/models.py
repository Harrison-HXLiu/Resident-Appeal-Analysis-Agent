"""Data contracts for Phase-1 incremental collection (no network side effects)."""
from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime
from enum import Enum
from typing import Any, Mapping

SCHEMA_VERSION = "silver-message-v1"


class JobStatus(str, Enum):
    BLOCKED = "BLOCKED"
    PENDING = "PENDING"
    RUNNING = "RUNNING"
    SUCCEEDED = "SUCCEEDED"
    PARTIAL = "PARTIAL"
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
