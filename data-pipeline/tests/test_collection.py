from __future__ import annotations

import json
import os
from dataclasses import replace
from datetime import datetime
from pathlib import Path

import pytest

from national_agent.collection.adapters import FixtureTransport, make_adapter
from national_agent.collection.checkpoints import CheckpointStore, needs_refresh
from national_agent.collection.models import AuthorizationError, CollectionResult, JobStatus, JobWindow
from national_agent.collection.normalize import normalize_record, coverage_check, write_jsonl
from national_agent.collection.registry import load_specs, static_validate
from national_agent.collection.scheduler import RateLimiter, Scheduler

ROOT = Path(__file__).resolve().parents[2]
PROJECT = Path(__file__).resolve().parents[1]
PHASE0 = Path(os.environ.get("RADS_PHASE0_ROOT", ROOT / "_phase0_audit"))
INVENTORY = PHASE0 / "inventories"
LEGACY_ROOT = Path(os.environ.get("RADS_LEGACY_PROJECT_ROOT", ROOT))

pytestmark = pytest.mark.skipif(
    not (INVENTORY / "platform_update_plan.csv").is_file(),
    reason="external Phase 0 inventories unavailable; set RADS_PHASE0_ROOT to the audit root",
)


def specs():
    return load_specs(PROJECT / "configs" / "adapters.yaml", PROJECT,
                      INVENTORY / "platform_update_plan.csv",
                      INVENTORY / "platform_city_adapter.csv")


def nanjing_authorized():
    return replace(specs()["szxx.nanjing.gov.cn:南京"], access_state="AUTHORIZED",
                   authorization_evidence="TEST-ONLY written fixture authorization")


def nanjing_row(record_id="X1", reply="首次答复"):
    return {"xfjbh": record_id, "xfrq": "2026-05-20 10:00:00", "bjrq": "2026-05-21 10:00:00",
            "xftitle": "测试诉求", "xfnr": "测试内容", "hfnr": reply,
            "hfdw": "测试部门", "xzfl": "咨询"}


def window():
    return JobWindow("szxx.nanjing.gov.cn:南京", datetime.fromisoformat("2026-05-01T00:00:00+08:00"),
                     datetime.fromisoformat("2026-06-01T00:00:00+08:00"))


def test_ten_distinct_static_candidates_all_blocked():
    loaded = specs()
    assert len(loaded) == 10
    assert len({s.structure for s in loaded.values()}) == 10
    for spec in loaded.values():
        assert not spec.authorized
        check = static_validate(spec, LEGACY_ROOT)
        assert check["validation_status"] == "BLOCKED"
        assert check["network_validation_performed"] is False
        assert all(check["checks"][k] for k in (
            "declared_functions_found", "has_http_transport_evidence",
            "has_pagination_evidence", "has_field_mapping"))


def test_silver_contract_and_timezone():
    raw = nanjing_row()
    record = make_adapter(nanjing_authorized()).normalize(raw, 2026)
    for key in ("record_id", "message_id", "source_observation_id", "source_file_id",
                "platform_key", "source_city_code", "source_city_name", "message_date",
                "title", "body", "content_hash", "identity_key", "version_no",
                "dedupe_reason", "mapping_version", "pipeline_version", "quality_flags"):
        assert key in record
    assert record["source_city_code"] == "unknown"
    assert record["message_date"] == "2026-05-20"
    assert record["reply_date"] == "2026-05-21"
    assert record["raw_extension"]["published_at"].endswith("+08:00")
    assert record["body"] == "测试内容"
    assert record["raw_extension"]["source_url"].startswith("https://")
    assert "published_at" not in record


def test_blocked_adapter_never_calls_transport():
    class ExplodingTransport:
        called = False

        def fetch_page(self, *args, **kwargs):
            self.called = True
            raise AssertionError("transport must not be called")

    transport = ExplodingTransport()
    adapter = make_adapter(specs()["szxx.nanjing.gov.cn:南京"], transport)
    with pytest.raises(AuthorizationError):
        adapter.fetch_incremental(window())
    assert transport.called is False


def test_runtime_authorization_error_stops_before_any_further_transport_call():
    spec = nanjing_authorized()

    class RevokedTransport:
        def __init__(self):
            self.calls = 0

        def fetch_page(self, *args, **kwargs):
            self.calls += 1
            raise AuthorizationError("authorization revoked")

    transport = RevokedTransport()
    adapter = make_adapter(spec, transport)
    multi_year = JobWindow(spec.source_id, datetime.fromisoformat("2025-12-01T00:00:00+08:00"),
                           datetime.fromisoformat("2026-02-01T00:00:00+08:00"))
    with pytest.raises(AuthorizationError, match="revoked"):
        adapter.fetch_incremental(multi_year)
    assert transport.calls == 1


def test_current_year_checkpoint_never_skips_and_old_reply_refresh_expires():
    now = datetime.fromisoformat("2026-12-01T12:00:00+08:00")
    current = {"status": "COMPLETE", "reply_refreshed_at": now.isoformat()}
    assert needs_refresh(current, 2026, now, True) is True
    assert needs_refresh(current, 2025, now, True) is False
    stale = {"status": "COMPLETE", "reply_refreshed_at": "2026-11-29T12:00:00+08:00"}
    assert needs_refresh(stale, 2025, now, True) is True


def test_incremental_dedupe_and_refresh_existing_reply(tmp_path):
    spec = nanjing_authorized()
    pages = {f"{spec.source_id}:2026:1": {"rows": [nanjing_row()], "total": 1},
             f"{spec.source_id}:2026:2": {"rows": [], "total": 1}}
    adapter = make_adapter(spec, FixtureTransport(pages))
    old_record = adapter.normalize(nanjing_row(), 2026)
    old_id = old_record["record_id"]
    incremental = adapter.fetch_incremental(window(), {old_id})
    assert incremental.records == []
    refreshed = adapter.refresh_existing(window(), {old_id})
    assert len(refreshed.records) == 1
    assert refreshed.records[0]["record_id"] == old_id
    assert refreshed.records[0]["reply_body"] == "首次答复"
    assert refreshed.checkpoint["status"] == "COMPLETE"


def test_scheduler_refresh_writes_jsonl_checkpoint_and_coverage(tmp_path):
    spec = nanjing_authorized()
    old_row = nanjing_row(reply="旧回复")
    old = make_adapter(spec).normalize(old_row, 2026)
    new_row = nanjing_row("X2")
    pages = {f"{spec.source_id}:2026:1": {"rows": [nanjing_row(reply="新回复"), new_row], "total": 2}}
    silver = tmp_path / "silver.jsonl"
    silver.write_text(json.dumps(old, ensure_ascii=False) + "\n", encoding="utf-8")
    scheduler = Scheduler({spec.source_id: make_adapter(spec, FixtureTransport(pages))},
                          tmp_path / "checkpoints", tmp_path / "output", tmp_path / "logs",
                          silver_index=silver, offline=True)
    result = scheduler.run_job(window(), run_id="fixture-run")
    assert result.status == JobStatus.SUCCEEDED
    assert result.metrics["new_records"] == 1
    assert result.metrics["refreshed_records"] == 1
    assert result.coverage["complete_coverage_claimed"] is False
    assert result.coverage["coverage_ok"] is True
    checkpoint = scheduler.checkpoints.load(spec.source_id)
    assert checkpoint["streams"]["year:2026"]["current_year_always_refetched"] is True
    assert checkpoint["streams"]["year:2026"]["reply_refreshed_at"]
    output = tmp_path / "output" / "szxx.nanjing.gov.cn__南京.jsonl"
    rows = [json.loads(line) for line in output.read_text(encoding="utf-8").splitlines()]
    assert len(rows) == 2
    updated = next(row for row in rows if row["message_id"] == old["message_id"])
    assert updated["reply_body"] == "新回复"
    assert updated["version_no"] == 2
    assert updated["dedupe_reason"] == "reply_refreshed"
    assert (tmp_path / "logs" / "fixture-run.events.jsonl").exists()


def test_bounded_retry_and_rate_limit(tmp_path):
    spec = replace(nanjing_authorized(), max_retries=1, rate_limit_per_minute=6000)

    class FlakyAdapter:
        def __init__(self):
            self.spec = spec
            self.calls = 0

        def fetch_incremental(self, *args):
            self.calls += 1
            if self.calls == 1:
                return CollectionResult(spec.source_id, JobStatus.FAILED, message="temporary")
            return CollectionResult(spec.source_id, JobStatus.SUCCEEDED, records=[],
                                    checkpoint={"status": "COMPLETE"}, coverage={"complete": True})

    adapter = FlakyAdapter()
    scheduler = Scheduler({spec.source_id: adapter}, tmp_path / "cp", tmp_path / "out", tmp_path / "log",
                          offline=True)
    result = scheduler.run_job(window(), run_id="retry-run")
    assert result.status == JobStatus.SUCCEEDED
    assert adapter.calls == 2
    events = [json.loads(line) for line in (tmp_path / "log" / "retry-run.events.jsonl").read_text(encoding="utf-8").splitlines()]
    assert sum(event["status"] == "RETRY" for event in events) == 1


def test_max_pages_truncation_is_partial_with_resume_checkpoint():
    spec = nanjing_authorized()
    pages = {f"{spec.source_id}:2026:1": {"rows": [nanjing_row()], "total": 2}}
    result = make_adapter(spec, FixtureTransport(pages)).fetch_incremental(window(), max_pages=1)
    assert result.status == JobStatus.PARTIAL
    assert result.checkpoint["status"] == "PARTIAL"
    assert result.checkpoint["years"]["2026"]["next_page"] == 2
    assert result.checkpoint["years"]["2026"]["rows_seen"] == 1
    assert result.checkpoint["incomplete_reasons"][0]["code"] == "MAX_PAGES_TRUNCATED"
    assert result.coverage["complete"] is False
    assert len(result.records) == 1


def test_unknown_total_is_not_success_even_with_empty_page():
    spec = nanjing_authorized()
    pages = {f"{spec.source_id}:2026:1": {"rows": [nanjing_row()]}}
    result = make_adapter(spec, FixtureTransport(pages)).fetch_incremental(window(), max_pages=5)
    assert result.status == JobStatus.PARTIAL
    assert result.checkpoint["incomplete_reasons"][0]["code"] == "TOTAL_UNKNOWN"
    assert result.checkpoint["years"]["2026"]["next_page"] == 2


def test_scheduler_persists_partial_output_and_recoverable_checkpoint(tmp_path):
    spec = nanjing_authorized()
    pages = {f"{spec.source_id}:2026:1": {"rows": [nanjing_row()], "total": 2}}
    scheduler = Scheduler({spec.source_id: make_adapter(spec, FixtureTransport(pages))},
                          tmp_path / "cp", tmp_path / "out", tmp_path / "log", offline=True)
    result = scheduler.run_job(window(), run_id="truncated-run", max_pages=1)
    assert result.status == JobStatus.PARTIAL
    assert result.coverage["pagination_complete"] is False
    assert result.coverage["coverage_ok"] is False
    stream = scheduler.checkpoints.load(spec.source_id)["streams"]["year:2026"]
    assert stream["status"] == "PARTIAL"
    assert stream["next_page"] == 2
    assert stream["incomplete_reasons"][0]["code"] == "MAX_PAGES_TRUNCATED"
    assert needs_refresh(stream, 2026, window().end, True) is True
    output = tmp_path / "out" / "szxx.nanjing.gov.cn__南京.jsonl"
    assert len(output.read_text(encoding="utf-8").splitlines()) == 1


def test_future_record_retained_but_marks_job_and_checkpoint_partial(tmp_path):
    spec = nanjing_authorized()
    future = nanjing_row("FUTURE-1")
    future["xfrq"] = "2027-01-05 10:00:00"
    pages = {f"{spec.source_id}:2026:1": {"rows": [future], "total": 1}}
    scheduler = Scheduler({spec.source_id: make_adapter(spec, FixtureTransport(pages))},
                          tmp_path / "cp", tmp_path / "out", tmp_path / "log", offline=True)
    result = scheduler.run_job(window(), run_id="future-run")
    assert result.status == JobStatus.PARTIAL
    assert result.coverage["out_of_window_count"] == 1
    assert result.coverage["window_coverage_complete"] is False
    assert result.coverage["coverage_ok"] is False
    stream = scheduler.checkpoints.load(spec.source_id)["streams"]["year:2026"]
    assert stream["status"] == "PARTIAL"
    assert stream["complete_coverage_claimed"] is False
    output = tmp_path / "out" / "szxx.nanjing.gov.cn__南京.jsonl"
    rows = [json.loads(line) for line in output.read_text(encoding="utf-8").splitlines()]
    assert len(rows) == 1
    assert rows[0]["raw_extension"]["external_id"] == "FUTURE-1"


def test_scheduler_runtime_revocation_returns_blocked_without_output_or_checkpoint(tmp_path):
    spec = nanjing_authorized()

    class RevokedTransport:
        def fetch_page(self, *args, **kwargs):
            raise AuthorizationError("authorization revoked")

    scheduler = Scheduler({spec.source_id: make_adapter(spec, RevokedTransport())},
                          tmp_path / "cp", tmp_path / "out", tmp_path / "log", offline=True)
    result = scheduler.run_job(window(), run_id="revoked-run")
    assert result.status == JobStatus.BLOCKED
    assert result.blockers[0]["code"] == spec.blocker_code
    assert not list((tmp_path / "out").iterdir())
    assert not list((tmp_path / "cp").iterdir())
    events = [json.loads(line) for line in (tmp_path / "log" / "revoked-run.events.jsonl").read_text(encoding="utf-8").splitlines()]
    assert events[-1]["status"] == "BLOCKED"
    assert events[-1]["reason"] == "incremental blocked"


def test_scheduler_refresh_revocation_returns_blocked_without_output_or_checkpoint(tmp_path):
    spec = nanjing_authorized()
    old = make_adapter(spec).normalize(nanjing_row(), 2026)
    silver = tmp_path / "silver.jsonl"
    silver.write_text(json.dumps(old, ensure_ascii=False) + "\n", encoding="utf-8")

    class RefreshRevokedAdapter:
        def __init__(self):
            self.spec = spec

        def fetch_incremental(self, *args):
            return CollectionResult(spec.source_id, JobStatus.SUCCEEDED, records=[],
                                    checkpoint={"status": "COMPLETE"}, coverage={"complete": True})

        def refresh_existing(self, *args):
            return CollectionResult(spec.source_id, JobStatus.BLOCKED,
                                    blockers=[{"code": "AUTHORIZATION_REVOKED", "reason": "revoked before refresh"}])

    scheduler = Scheduler({spec.source_id: RefreshRevokedAdapter()},
                          tmp_path / "cp", tmp_path / "out", tmp_path / "log",
                          silver_index=silver, offline=True)
    result = scheduler.run_job(window(), run_id="refresh-revoked-run")
    assert result.status == JobStatus.BLOCKED
    assert result.blockers == [{"code": "AUTHORIZATION_REVOKED", "reason": "revoked before refresh"}]
    assert not list((tmp_path / "out").iterdir())
    assert not list((tmp_path / "cp").iterdir())
    events = [json.loads(line) for line in (tmp_path / "log" / "refresh-revoked-run.events.jsonl").read_text(encoding="utf-8").splitlines()]
    assert events[-1]["status"] == "BLOCKED"
    assert events[-1]["reason"] == "historical refresh blocked"


def test_atomic_jsonl_fsync_failure_preserves_previous_output(tmp_path, monkeypatch):
    output = tmp_path / "messages.jsonl"
    output.write_text("previous-good-output\n", encoding="utf-8")

    def fail_fsync(fd):
        raise OSError("simulated fsync failure")

    monkeypatch.setattr("national_agent.collection.normalize.os.fsync", fail_fsync)
    with pytest.raises(OSError, match="fsync"):
        write_jsonl(output, [{"record_id": "new"}])
    assert output.read_text(encoding="utf-8") == "previous-good-output\n"
    assert not list(tmp_path.glob(".*.tmp"))


def test_atomic_jsonl_success_replaces_output_without_temp_files(tmp_path):
    output = tmp_path / "messages.jsonl"
    output.write_text("previous-good-output\n", encoding="utf-8")
    write_jsonl(output, [{"record_id": "new"}])
    assert json.loads(output.read_text(encoding="utf-8")) == {"record_id": "new"}
    assert not list(tmp_path.glob(".*.tmp"))


def test_failed_empty_run_preserves_previous_output_and_checkpoint(tmp_path):
    spec = replace(nanjing_authorized(), max_retries=0)

    class FailedAdapter:
        def __init__(self):
            self.spec = spec

        def fetch_incremental(self, *args):
            return CollectionResult(spec.source_id, JobStatus.FAILED, records=[],
                                    checkpoint={"status": "PARTIAL"}, coverage={"complete": False},
                                    blockers=[{"code": "TRANSPORT_ERROR", "reason": "failed"}])

    output = tmp_path / "out" / "szxx.nanjing.gov.cn__南京.jsonl"
    output.parent.mkdir(parents=True)
    output.write_text("previous-good-output\n", encoding="utf-8")
    scheduler = Scheduler({spec.source_id: FailedAdapter()}, tmp_path / "cp", tmp_path / "out",
                          tmp_path / "log", offline=True)
    result = scheduler.run_job(window(), run_id="failed-run")
    assert result.status == JobStatus.FAILED
    assert output.read_text(encoding="utf-8") == "previous-good-output\n"
    assert not list((tmp_path / "cp").iterdir())


def test_rate_limiter_enforces_spacing():
    now = [0.0]
    sleeps = []

    def sleep(seconds):
        sleeps.append(seconds)
        now[0] += seconds

    limiter = RateLimiter(60, clock=lambda: now[0], sleep=sleep)
    limiter.wait()
    limiter.wait()
    assert sleeps == [1.0]


def test_coverage_does_not_infer_completeness_from_latest():
    record = {"message_date": "2026-05-20T10:00:00+08:00"}
    result = coverage_check([record], window().start, window().end, expected_count=2)
    assert result["coverage_ok"] is False
    assert result["complete_coverage_claimed"] is False
    assert result["latest_in_window"] is not None


def test_checkpoint_atomic_roundtrip(tmp_path):
    store = CheckpointStore(tmp_path)
    merged = store.merge_stream("a:b", "year:2026", {"status": "COMPLETE", "last_page": 2})
    assert merged["last_page"] == 2
    assert store.load("a:b")["streams"]["year:2026"]["status"] == "COMPLETE"
    assert not list(tmp_path.glob("*.tmp"))
