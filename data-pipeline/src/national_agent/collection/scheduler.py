"""Serial, bounded, rate-limited scheduler with fail-closed authorization."""
from __future__ import annotations

import json
import time
from datetime import datetime
from pathlib import Path
from typing import Any, Callable

from .adapters import CandidateAdapter
from .checkpoints import CheckpointStore, needs_refresh
from .models import AuthorizationError, CollectionResult, JobStatus, JobWindow
from .normalize import coverage_check, parse_datetime, write_jsonl


class RateLimiter:
    def __init__(self, per_minute: int, clock: Callable[[], float] = time.monotonic,
                 sleep: Callable[[float], None] = time.sleep):
        if per_minute <= 0:
            raise ValueError("rate limit must be positive")
        self.interval = 60.0 / per_minute
        self.clock, self.sleep = clock, sleep
        self.next_at = 0.0

    def wait(self) -> None:
        now = self.clock()
        if now < self.next_at:
            self.sleep(self.next_at - now)
        self.next_at = max(now, self.next_at) + self.interval


class Scheduler:
    def __init__(self, adapters: dict[str, CandidateAdapter], checkpoint_dir: Path,
                 output_dir: Path, log_dir: Path, silver_index: Path | None = None,
                 offline: bool = False, clock: Callable[[], datetime] | None = None):
        self.adapters = adapters
        self.checkpoints = CheckpointStore(checkpoint_dir)
        self.output_dir, self.log_dir = Path(output_dir), Path(log_dir)
        self.output_dir.mkdir(parents=True, exist_ok=True)
        self.log_dir.mkdir(parents=True, exist_ok=True)
        self.offline = offline
        self.clock = clock or (lambda: datetime.now().astimezone())
        self.silver_index = silver_index

    def _event(self, run_id: str, source_id: str, status: str, **details: Any) -> None:
        event = {"timestamp": self.clock().isoformat(), "run_id": run_id,
                 "source_id": source_id, "status": status, **details}
        with (self.log_dir / f"{run_id}.events.jsonl").open("a", encoding="utf-8") as handle:
            handle.write(json.dumps(event, ensure_ascii=False, sort_keys=True) + "\n")

    def _existing(self, source_id: str) -> tuple[set[str], dict[str, dict[str, Any]]]:
        if self.silver_index is None or not self.silver_index.exists():
            return set(), {}
        index: dict[str, dict[str, Any]] = {}
        with self.silver_index.open(encoding="utf-8") as handle:
            for line in handle:
                if line.strip():
                    row = json.loads(line)
                    row_source = row.get("source_id") or (row.get("raw_extension") or {}).get("source_id")
                    if row_source == source_id:
                        index[row["record_id"]] = row
        return set(index), index

    def _bounded(self, fn: Callable[[], CollectionResult], spec: Any, run_id: str,
                 adapter: Any = None) -> CollectionResult:
        limiter = RateLimiter(spec.rate_limit_per_minute)
        for attempt in range(1, spec.max_retries + 2):
            try:
                if adapter is not None and hasattr(adapter, "page_wait"):
                    adapter.page_wait = limiter.wait
                result = fn()
                if result.status == JobStatus.FAILED:
                    raise RuntimeError(result.message or "adapter failed; retryable page failure")
                self._event(run_id, spec.source_id, result.status.value,
                            attempt=attempt, metrics=result.metrics)
                return result
            except AuthorizationError as exc:
                self._event(run_id, spec.source_id, JobStatus.BLOCKED.value, reason=str(exc))
                return CollectionResult(spec.source_id, JobStatus.BLOCKED,
                                        blockers=[{"code": spec.blocker_code, "reason": str(exc)}],
                                        message="fail-closed before transport")
            except Exception as exc:
                self._event(run_id, spec.source_id, "RETRY", attempt=attempt, reason=str(exc))
                if attempt > spec.max_retries:
                    return CollectionResult(spec.source_id, JobStatus.FAILED,
                                            blockers=[{"code": "RETRY_EXHAUSTED", "reason": str(exc)}])
        raise AssertionError("unreachable")

    def run_job(self, window: JobWindow, *, run_id: str | None = None,
                max_pages: int = 100) -> CollectionResult:
        run_id = run_id or f"run-{self.clock().strftime('%Y%m%dT%H%M%S%f')}"
        if window.source_id not in self.adapters:
            return CollectionResult(window.source_id, JobStatus.FAILED,
                                    message="unregistered source")
        adapter = self.adapters[window.source_id]
        spec = adapter.spec
        self._event(run_id, spec.source_id, "STARTED", start=window.start.isoformat(),
                    end=window.end.isoformat(), offline=self.offline)
        # Serial execution and explicit gate. No nationwide batch entrypoint exists.
        if not self.offline and not spec.authorized:
            result = CollectionResult(spec.source_id, JobStatus.BLOCKED,
                                      blockers=[{"code": spec.blocker_code,
                                                 "reason": "written authorization missing"}],
                                      message="BLOCKED: no transport attempted")
            self._event(run_id, spec.source_id, result.status.value, reason=result.message)
            return result
        existing_ids, previous = self._existing(spec.source_id)
        checkpoint_streams = self.checkpoints.load(spec.source_id)["streams"]
        incremental = self._bounded(
            lambda: adapter.fetch_incremental(window, existing_ids, max_pages, checkpoint_streams),
            spec, run_id, adapter)
        if incremental.status == JobStatus.BLOCKED:
            # Runtime revocation is not a partial success: stop before refresh,
            # output, or checkpoint writes and preserve the blocker evidence.
            self._event(run_id, spec.source_id, JobStatus.BLOCKED.value,
                        reason="incremental blocked", blockers=incremental.blockers)
            return CollectionResult(spec.source_id, JobStatus.BLOCKED,
                                    blockers=incremental.blockers,
                                    message="BLOCKED during incremental collection; no output/checkpoint written")
        all_records = list(incremental.records)
        refresh: CollectionResult | None = None
        if window.refresh_existing and existing_ids:
            # Only IDs whose replies are inside the explicit overlap window need refresh.
            pending = []
            for rid in existing_ids:
                row = previous[rid]
                try:
                    ts = parse_datetime(row.get("message_date") or row.get("published_at"))
                    if window.start <= ts < window.end:
                        pending.append(rid)
                except (ValueError, KeyError):
                    continue
            if pending:
                refresh = self._bounded(lambda: adapter.refresh_existing(window, pending, max_pages),
                                        spec, run_id, adapter)
                if refresh.status == JobStatus.BLOCKED:
                    self._event(run_id, spec.source_id, JobStatus.BLOCKED.value,
                                reason="historical refresh blocked",
                                blockers=incremental.blockers + refresh.blockers)
                    return CollectionResult(spec.source_id, JobStatus.BLOCKED,
                                            blockers=incremental.blockers + refresh.blockers,
                                            message="BLOCKED during historical refresh; no output/checkpoint written")
                changed_refresh = []
                for row in refresh.records:
                    prior = previous.get(row["record_id"], {})
                    if prior.get("content_hash") == row.get("content_hash"):
                        continue
                    row["version_no"] = int(prior.get("version_no") or 0) + 1
                    row["dedupe_reason"] = ("reply_refreshed" if prior.get("reply_body") != row.get("reply_body")
                                            else "content_updated")
                    changed_refresh.append(row)
                refresh.records = changed_refresh
                all_records.extend(refresh.records)
        # De-duplicate newest occurrence; changed replies are retained and counted.
        merged = {row["record_id"]: row for row in all_records}
        records = list(merged.values())
        status = JobStatus.SUCCEEDED
        if incremental.status in (JobStatus.FAILED, JobStatus.PARTIAL) or (
                refresh and refresh.status in (JobStatus.FAILED, JobStatus.PARTIAL)):
            status = JobStatus.PARTIAL if records else JobStatus.FAILED
        coverage = coverage_check(records, window.start, window.end, len(records))
        pagination_complete = bool(incremental.coverage.get("complete", False)) and (
            refresh is None or bool(refresh.coverage.get("complete", False)))
        coverage["pagination_complete"] = pagination_complete
        coverage["coverage_ok"] = bool(coverage["coverage_ok"] and pagination_complete)
        coverage["historical_reply_refresh_attempted"] = bool(refresh)
        coverage["historical_reply_refresh_count"] = len(refresh.records) if refresh else 0
        # Out-of-window/future observations are retained as evidence, but they
        # cannot certify that the requested window was completely collected.
        coverage_complete = bool(coverage["coverage_ok"] and pagination_complete)
        coverage["window_coverage_complete"] = coverage_complete
        if not coverage_complete and status == JobStatus.SUCCEEDED:
            status = JobStatus.PARTIAL
        checkpoint = dict(incremental.checkpoint)
        checkpoint.update({"status": "COMPLETE" if status == JobStatus.SUCCEEDED else "PARTIAL",
                           "reply_refreshed_at": self.clock().isoformat() if refresh and status == JobStatus.SUCCEEDED else None,
                           "current_year_always_refetched": True,
                           "complete_coverage_claimed": False})
        # Partial output is durable too; PARTIAL checkpoints retain next_page per year
        # so a later authorized run can resume without claiming completion.
        # A FAILED run with no records must preserve the previous good output.
        if status != JobStatus.FAILED or records:
            safe_source = spec.source_id.replace(":", "__")
            write_jsonl(self.output_dir / f"{safe_source}.jsonl", records)
            for year, year_state in checkpoint.get("years", {}).items():
                stream_checkpoint = dict(year_state)
                stream_checkpoint.update({key: value for key, value in checkpoint.items() if key != "years"})
                if pagination_complete and not coverage_complete:
                    # Window contamination requires a fresh window scan; ordinary
                    # page truncation keeps its precise per-year next_page cursor.
                    stream_checkpoint["next_page"] = 1
                self.checkpoints.merge_stream(spec.source_id, f"year:{year}", stream_checkpoint)
            if not checkpoint.get("years"):
                self.checkpoints.merge_stream(spec.source_id, f"year:{window.end.year}", checkpoint)
        result = CollectionResult(spec.source_id, status, records, checkpoint,
                                  incremental.blockers + (refresh.blockers if refresh else []),
                                  coverage, {"output_records": len(records),
                                             "new_records": incremental.metrics.get("new_records", 0),
                                             "refreshed_records": len(refresh.records) if refresh else 0},
                                  result_message(incremental, refresh))
        self._event(run_id, spec.source_id, status.value, output_records=len(records), coverage=coverage)
        return result


def result_message(incremental: CollectionResult, refresh: CollectionResult | None) -> str:
    messages = [incremental.message]
    if refresh:
        messages.append(refresh.message)
    return "; ".join(messages)
