from __future__ import annotations

import json
import shutil
import urllib.error
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from collection.importers import file_sha256, import_file, validate_batch_file
from collection.models import AggregateSourceSpec, ImportSourceSpec
from collection.pipeline import MonthlyPipeline
from collection.transport import BlockedError, FuseOpenError, ReviewedHttpTransport, TransportPolicy
from collection.warehouse import CandidateWarehouse

DEMO = Path(__file__).resolve().parents[1] / "examples" / "synthetic"


def demo_spec(**overrides):
    base = dict(
        source_id="demo-synthetic", name="demo", data_type="synthetic", format="jsonl",
        drop_glob="synthetic/*.jsonl", authorization_basis="synthetic test data", enabled=True,
        fixed_fields={"province": "演示省", "city": "演示市", "platform_id": "demo-platform",
                      "source_url": "https://example.invalid/demo"},
        synthetic=True, expected_min_rows=1, max_anomaly_rate=0.4,
    )
    base.update(overrides)
    return ImportSourceSpec(**base)


def aggregate_spec(**overrides):
    base = dict(source_id="demo-aggregate", name="demo aggregate", drop_glob="aggregates/*.csv",
                authorization_basis="synthetic aggregate demo", enabled=True)
    base.update(overrides)
    return AggregateSourceSpec(**base)


def stage_drop(root: Path, batches: list[str], include_aggregates: bool = False) -> Path:
    drop = root / "drop"
    (drop / "synthetic").mkdir(parents=True, exist_ok=True)
    for name in batches:
        shutil.copy2(DEMO / "import" / name, drop / "synthetic" / name)
    if include_aggregates:
        (drop / "aggregates").mkdir(parents=True, exist_ok=True)
        shutil.copy2(DEMO / "aggregates" / "monthly.csv", drop / "aggregates" / "monthly.csv")
    return drop


def test_import_file_valid_quarantine_and_privacy():
    spec = demo_spec()
    result = import_file(DEMO / "import" / "batch1.jsonl", spec)
    assert len(result.records) == 3
    assert len(result.quarantine) == 1
    assert result.quarantine[0]["codes"]
    assert result.privacy_filtered == 1
    redacted = next(record for record in result.records if record["external_id"] == "DEMO-001")
    assert "[MOBILE]" in redacted["content"]
    assert "13812345678" not in redacted["content"]
    assert redacted["synthetic"] is True
    assert redacted["city"] == "演示市"
    assert redacted["identity_key"]


def test_content_date_id_strategy_and_duplicate_detection(tmp_path):
    csv_path = tmp_path / "legacy.csv"
    csv_path.write_text(
        "标题,正文,日期\n重复诉求,同样的内容,2026-01-01\n重复诉求,同样的内容,2026-01-01\n",
        encoding="utf-8-sig")
    spec = demo_spec(format="csv", drop_glob="*.csv", id_strategy="content_date",
                     field_map={"title": "标题", "content": "正文", "post_date": "日期"},
                     fixed_fields={"province": "省", "city": "市", "source_url": "https://example.invalid/portal"})
    result = import_file(csv_path, spec)
    assert len(result.records) == 1
    assert len(result.quarantine) == 1
    assert result.quarantine[0]["codes"] == ["DUPLICATE_EXTERNAL_ID"]
    assert result.records[0]["external_id"].startswith("legacy:")


def test_warehouse_commit_dedupe_reply_version_and_rollback(tmp_path):
    spec = demo_spec()
    warehouse = CandidateWarehouse(tmp_path / "wh")
    first = import_file(DEMO / "import" / "batch1.jsonl", spec)
    commit1 = warehouse.commit_batch(batch_id="batch1", source_id=spec.source_id,
                                     records=first.records, raw_path=DEMO / "import" / "batch1.jsonl",
                                     raw_sha=file_sha256(DEMO / "import" / "batch1.jsonl"), run_id="run1")
    assert commit1["status"] == "SUCCEEDED"
    assert commit1["stats"]["new_unique"] == 3
    repeat = warehouse.commit_batch(batch_id="batch1", source_id=spec.source_id,
                                    records=first.records, raw_path=None, raw_sha=None, run_id="run1b")
    assert repeat["status"] == "NOOP" and repeat["idempotent"] is True
    index_rows = pq.read_table(warehouse.index_path).to_pylist()
    assert len(index_rows) == 3

    second = import_file(DEMO / "import" / "batch2.jsonl", spec)
    commit2 = warehouse.commit_batch(batch_id="batch2", source_id=spec.source_id,
                                     records=second.records, raw_path=DEMO / "import" / "batch2.jsonl",
                                     raw_sha=file_sha256(DEMO / "import" / "batch2.jsonl"), run_id="run2")
    stats = commit2["stats"]
    assert stats["reply_updates"] == 2
    assert stats["updated_existing"] == 2
    assert stats["new_unique"] == 2
    assert stats["duplicate_content"] == 1
    versions = (warehouse.dirs["history"] / "versions.jsonl").read_text(encoding="utf-8").splitlines()
    assert len(versions) == 2
    index_rows = pq.read_table(warehouse.index_path).to_pylist()
    assert len(index_rows) == 5
    demo1 = next(row for row in index_rows if row["external_id"] == "DEMO-001")
    assert demo1["version_no"] == 2

    rolled = warehouse.rollback(commit2["txn_id"])
    assert rolled["status"] == "ROLLED_BACK"
    index_rows = pq.read_table(warehouse.index_path).to_pylist()
    assert len(index_rows) == 3


def test_monthly_pipeline_loop_idempotency_and_aggregates(tmp_path):
    runtime = tmp_path / "runtime"
    drop = stage_drop(tmp_path, ["batch1.jsonl"], include_aggregates=True)
    pipeline = MonthlyPipeline(runtime)
    first = pipeline.run(import_specs={"demo": demo_spec()},
                         aggregate_specs={"agg": aggregate_spec()}, drop_root=drop)
    assert first["status"] == "SUCCEEDED"
    assert first["stats"]["new_unique"] == 3
    assert first["stats"]["quarantined"] == 1
    assert first["aggregates"][0]["status"] == "SUCCEEDED"
    assert first["aggregate_table"]["aggregate_rows"] == 4
    assert first["report"] and Path(first["report"]).exists()
    state = pipeline.state()
    assert state["last_data_date"] == "2026-02-03"
    assert state["last_collected_at"] and state["last_stats_at"]
    assert pipeline.warehouse.index_stats()["indexed"] == 3

    second = pipeline.run(import_specs={"demo": demo_spec()},
                          aggregate_specs={"agg": aggregate_spec()}, drop_root=drop)
    assert second["status"] == "NOOP"

    shutil.copy2(DEMO / "import" / "batch2.jsonl", drop / "synthetic" / "batch2.jsonl")
    third = pipeline.run(import_specs={"demo": demo_spec()},
                         aggregate_specs={"agg": aggregate_spec()}, drop_root=drop)
    assert third["status"] == "SUCCEEDED"
    assert third["stats"]["reply_updates"] == 2
    assert third["stats"]["new_unique"] == 2
    assert pipeline.warehouse.index_stats()["indexed"] == 5

    fourth = pipeline.run(import_specs={"demo": demo_spec()},
                          aggregate_specs={"agg": aggregate_spec()}, drop_root=drop)
    assert fourth["status"] == "NOOP"


def test_pipeline_abort_then_resume_is_lossless(tmp_path):
    runtime = tmp_path / "runtime"
    drop = stage_drop(tmp_path, ["batch1.jsonl"])
    pipeline = MonthlyPipeline(runtime)
    interrupted = pipeline.run(import_specs={"demo": demo_spec()}, drop_root=drop, abort_after_rows=2)
    assert interrupted["status"] == "PARTIAL"
    assert interrupted["files"][0]["status"] == "INTERRUPTED"
    assert not (runtime / "candidate_warehouse" / "index" / "messages.parquet").exists()
    resumed = pipeline.run(import_specs={"demo": demo_spec()}, drop_root=drop)
    assert resumed["status"] == "SUCCEEDED"
    assert resumed["stats"]["new_unique"] == 3


def test_quality_gate_rejects_anomalous_batch(tmp_path):
    runtime = tmp_path / "runtime"
    drop = stage_drop(tmp_path, ["batch1.jsonl"])
    pipeline = MonthlyPipeline(runtime)
    result = pipeline.run(import_specs={"demo": demo_spec(max_anomaly_rate=0.1)}, drop_root=drop)
    assert result["status"] == "QUALITY_REJECTED"
    assert result["files"][0]["status"] == "QUALITY_REJECTED"
    assert not (runtime / "candidate_warehouse" / "index" / "messages.parquet").exists()


def test_blocked_import_source_is_not_read(tmp_path):
    runtime = tmp_path / "runtime"
    drop = stage_drop(tmp_path, ["batch1.jsonl"])
    pipeline = MonthlyPipeline(runtime)
    result = pipeline.run(import_specs={"demo": demo_spec(enabled=False)}, drop_root=drop)
    assert result["status"] == "NOOP"
    assert result["stats"]["files_seen"] == 0


def _http_error(code: int, headers=None):
    return urllib.error.HTTPError("https://example.invalid/x", code, "err", headers or {}, None)


def test_transport_blocks_403_without_retry(tmp_path):
    calls = []

    def opener(request, timeout):
        calls.append(request)
        raise _http_error(403)

    policy = TransportPolicy(source_id="demo:test", allowed_hosts=("example.invalid",),
                             respect_robots=False)
    transport = ReviewedHttpTransport(policy, tmp_path, opener=opener)
    with pytest.raises(BlockedError):
        transport.get("https://example.invalid/x")
    assert len(calls) == 1


def test_transport_fuses_on_429(tmp_path):
    def opener(request, timeout):
        raise _http_error(429, {"Retry-After": "60"})

    policy = TransportPolicy(source_id="demo:test", allowed_hosts=("example.invalid",),
                             respect_robots=False, max_retries=2)
    transport = ReviewedHttpTransport(policy, tmp_path, opener=opener, sleep=lambda seconds: None)
    with pytest.raises(FuseOpenError):
        transport.get("https://example.invalid/x")
    with pytest.raises(FuseOpenError):
        transport.get("https://example.invalid/x")


def test_transport_allowlist_and_scheme(tmp_path):
    transport = ReviewedHttpTransport(
        TransportPolicy(source_id="demo:test", allowed_hosts=("example.invalid",), respect_robots=False),
        tmp_path)
    with pytest.raises(BlockedError):
        transport.get("http://example.invalid/x")
    with pytest.raises(BlockedError):
        transport.get("https://other.invalid/x")


def test_validate_batch_file_strict_and_valid(tmp_path):
    good = {
        "source_id": "demo", "platform_id": "demo", "external_id": "X1",
        "source_url": "https://example.invalid/x", "province": "p", "city": "c",
        "city_code": "unknown", "post_date": "2026-01-01", "title": "t", "content": "c",
        "reply_date": None, "reply": None, "dept": None, "ctype_raw": None,
        "collected_at": "2026-01-02T00:00:00+08:00", "batch_id": "b1",
        "coverage": "complete", "status": "success", "count": 1, "synthetic": True,
    }
    valid_path = tmp_path / "valid.jsonl"
    valid_path.write_text(json.dumps(good, ensure_ascii=False) + "\n", encoding="utf-8")
    assert validate_batch_file(valid_path)["valid"] is True
    bad_path = DEMO / "import" / "batch1.jsonl"
    result = validate_batch_file(bad_path)
    assert result["valid"] is False
    assert result["errors"]


class _FakeResp:
    def __init__(self, body: bytes, content_type="application/json", status=200):
        self._body = body
        self.headers = {"Content-Type": content_type}
        self.status = status
    def read(self, n=-1):
        return self._body if n < 0 else self._body[:n]
    def __enter__(self):
        return self
    def __exit__(self, *a):
        return False


def test_reviewed_fetch_bridge_builds_mapped_get_and_parses_json(tmp_path):
    from collection.transport import ReviewedHttpFetchTransport
    seen = {}
    def opener(request, timeout):
        seen["url"] = request.full_url
        return _FakeResp(json.dumps({"rows": [{"id": "1"}], "total": 1}).encode())
    policy = TransportPolicy(source_id="demo:test", allowed_hosts=("example.invalid",),
                             allowed_path_prefixes=("/api/",), respect_robots=False)
    bridge = ReviewedHttpFetchTransport(policy, tmp_path, opener=opener)
    spec = type("S", (), {
        "source_id": "demo:test", "structure": "year_scoped_json",
        "source_url": "https://example.invalid/api/list",
        "request_params": {"page_param": "page", "year_param": "year", "size_param": "size", "size": 20},
    })()
    payload = bridge.fetch_page(spec, 2, year=2026)
    assert payload["total"] == 1
    assert "page=2" in seen["url"] and "year=2026" in seen["url"] and "size=20" in seen["url"]


def test_reviewed_fetch_bridge_fails_closed_on_missing_mapping_or_structure(tmp_path):
    from collection.transport import ReviewedHttpFetchTransport
    policy = TransportPolicy(source_id="demo:test", allowed_hosts=("example.invalid",), respect_robots=False)
    bridge = ReviewedHttpFetchTransport(policy, tmp_path, opener=lambda *a, **k: _FakeResp(b"{}"))
    spec = type("S", (), {"source_id": "demo:test", "structure": "year_scoped_json",
                          "source_url": "https://example.invalid/api/list", "request_params": {}})()
    with pytest.raises(BlockedError):
        bridge.fetch_page(spec, 1)
    spec2 = type("S", (), {"source_id": "demo:test", "structure": "browser_rendered",
                           "source_url": "https://example.invalid/api/list",
                           "request_params": {"page_param": "page"}})()
    with pytest.raises(BlockedError):
        bridge.fetch_page(spec2, 1)
