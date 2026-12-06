"""Phase-1 incremental collection framework.

All candidate sources are BLOCKED until written authorization is recorded.
The package intentionally provides no default live HTTP transport.
"""
from .adapters import CandidateAdapter, FixtureTransport, NoNetworkTransport, make_adapter
from .checkpoints import CheckpointStore, needs_refresh
from .models import (AuthorizationError, CollectionResult, JobStatus, JobWindow,
                     RawRecord, SourceSpec)
from .normalize import normalize_record, write_jsonl
from .registry import load_specs, static_validate
from .scheduler import RateLimiter, Scheduler

__all__ = [
    "CandidateAdapter", "FixtureTransport", "NoNetworkTransport", "make_adapter",
    "CheckpointStore", "needs_refresh", "AuthorizationError", "CollectionResult",
    "JobStatus", "JobWindow", "RawRecord", "SourceSpec", "normalize_record",
    "write_jsonl", "load_specs", "static_validate", "RateLimiter", "Scheduler",
]
