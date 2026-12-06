"""Gate 5 minimal reproductions for incremental safety and incremental I/O.

These tests intentionally use tiny synthetic inputs.  They must fail on baseline
0547113 for the reproduced defects and pass after the scoped hardening changes.
"""
from __future__ import annotations

import concurrent.futures
import contextlib
import datetime as dt
import errno
import hashlib
import json
import multiprocessing
import os
import shutil
import sqlite3
import sys
import threading
import time
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

PROJECT = Path(__file__).resolve().parents[1]
SRC = PROJECT / "src"
if str(SRC) not in sys.path:
    sys.path.insert(0, str(SRC))

from national_agent.phase2 import contracts as contracts_module  # noqa: E402
from national_agent.phase2 import processing, snapshot as snapshot_module  # noqa: E402
from national_agent.phase2.processing import (  # noqa: E402
    _state_snapshot_id,
    export_classification_input,
    import_classification_results,
    prune_processed_batches_to_snapshot,
    process_history,
    process_incremental,
    rebuild_incremental_state,
    set_state_snapshot_id,
)
from national_agent.phase2.runtime import Phase2Paths, parquet_paths  # noqa: E402
from national_agent.phase2.snapshot import (  # noqa: E402
    SnapshotError,
    build_candidate_snapshot,
    build_data_release_manifest,
    current_snapshot,
    publish_snapshot,
    rollback_snapshot,
    verify_snapshot,
)
from national_agent.phase2.validation import validate_snapshot  # noqa: E402
from national_agent.phase25 import incremental_stress as stress_module  # noqa: E402


@pytest.fixture(autouse=True)
def _freeze_mission_deadline(monkeypatch: pytest.MonkeyPatch) -> None:
    """Unit tests must not depend on the wall clock relative to the mission deadline."""
    monkeypatch.setattr(
        stress_module,
        "_clock",
        lambda: dt.datetime(2026, 12, 2, 3, 0, tzinfo=dt.timezone(dt.timedelta(hours=8))),
    )
    # Nor on this host's current free memory: the guard is exercised explicitly,
    # but fixture runs must stay deterministic under concurrent memory pressure.
    monkeypatch.setattr(
        stress_module,
        "_guard_available_memory",
        lambda: {"available_bytes": 8 * 1024**3, "available_gib": 8.0},
    )


PROJECT = Path(__file__).resolve().parents[1]
CONFIG = PROJECT / "configs" / "rads_v1.json"


def _base_row(number: int) -> dict:
    link = f"https://example.invalid/gate5/{number}"
    identity = hashlib.sha256(("link|" + link).encode("utf-8")).hexdigest()
    message_id = "msg_" + hashlib.sha256(("message|" + identity).encode("utf-8")).hexdigest()[:32]
    return {
        "record_id": "rec_" + hashlib.sha256(("record|" + identity).encode("utf-8")).hexdigest()[:32],
        "message_id": message_id, "source_observation_id": f"obs-base-{number}",
        "source_file_id": "sf-gate5-base", "source_file_path": f"synthetic/base-{number}.parquet",
        "source_file_sha256": "a" * 64, "source_role": "crawler_data", "source_rank": 30,
        "source_order": number, "source_schema": "synthetic", "source_sheet": None,
        "source_row": number, "source_line": None, "source_json_pointer": None,
        "source_pointer": f"row:{number}", "platform_key": "synthetic-platform",
        "platform_name": "synthetic-platform", "source_city_code": "city-synthetic",
        "source_city_name": "合成市", "source_province_name": "合成省",
        "city_confidence": "provided", "platform_confidence": "provided",
        "record_city_name": None, "record_province_name": None, "record_district_name": None,
        "message_date": dt.date(2026, 1, 2), "reply_date": None, "message_datetime": None,
        "reply_datetime": None, "message_date_status": "valid", "reply_date_status": "missing",
        "message_date_precision": "date", "reply_date_precision": "missing",
        "message_time_raw": "2026-01-02", "reply_time_raw": None,
        "title": f"合成标题{number}", "body": f"合成正文{number}，联系电话13800138000。",
        "reply_body": None, "department": "合成部门", "department_raw": "合成部门",
        "raw_category": "合成咨询", "platform_message_id": str(number), "original_link": link,
        "original_link_raw": link, "raw_hash": "b" * 64, "content_hash": f"content-{number}",
        "identity_key": identity, "identity_key_type": "original_link", "version_no": 1,
        "dedupe_reason": "first_observation", "duplicate_of_observation_id": None,
        "is_current": True, "mapping_version": "mapping-v0.2", "pipeline_version": "phase1-v0.5",
        "quality_flags": [], "pii_flags": [],
        "collected_at": dt.datetime(2026, 1, 4, tzinfo=dt.timezone.utc),
    }


def _batch_row(external_id: str, *, content: str, collected_at: str, reply: str | None = None) -> dict:
    return {
        "source_id": "synthetic-platform", "platform_id": "synthetic-platform",
        "external_id": external_id, "source_url": f"https://example.invalid/gate5/{external_id}",
        "province": "合成省", "city": "合成市", "city_code": "000000",
        "post_date": "2026-01-02", "title": f"合成标题{external_id}", "content": content,
        "reply_date": "2026-01-03" if reply else None, "reply": reply, "dept": "合成部门",
        "ctype_raw": "合成咨询", "collected_at": collected_at, "batch_id": "gate5-demo-batch",
        "coverage": "complete", "status": "success", "count": 1, "synthetic": True,
    }


def _write_batch(path: Path, rows: list[dict]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8", newline="\n") as handle:
        for row in rows:
            row["count"] = len(rows)
            handle.write(json.dumps(row, ensure_ascii=False) + "\n")


def _setup(tmp_path: Path, *, file_count: int = 2) -> tuple[Phase2Paths, Path]:
    phase1 = tmp_path / "phase1"
    silver = phase1 / "silver" / "messages"
    silver.mkdir(parents=True)
    for number in range(1, file_count + 1):
        pq.write_table(pa.Table.from_pylist([_base_row(number)]), silver / f"base-{number}.parquet")
    warehouse = tmp_path / "warehouse"
    evidence = tmp_path / "evidence"
    paths = Phase2Paths(project_root=PROJECT, warehouse=warehouse, evidence=evidence,
                        phase1_warehouse=phase1, config=CONFIG)
    paths.state_dir.mkdir(parents=True)
    staging = warehouse / "phase2_candidate" / "staging" / "base"
    process_history(paths, batch_id="base", output_dir=staging, workers=1)
    snapshot = build_candidate_snapshot(input_dir=staging, output_root=warehouse / "phase2_candidate",
                                        snapshot_id="base-v1")
    publish_snapshot(warehouse / "phase2_candidate", "base-v1")
    set_state_snapshot_id(paths, "base-v1")
    return paths, Path(snapshot["snapshot_dir"])


def _strict_import(paths, input_path, snapshot_dir, output_path):
    context = {"privacy_version": "privacy-v2", "schema_version": "classification-overlay-v1",
               "cleaning_version": "cleaning-v2"}
    rows = [json.loads(line) for line in input_path.read_text(encoding="utf-8").splitlines() if line.strip()]
    input_path.write_text("".join(json.dumps(dict(
        row, **context, source_content_hash=row["content_hash"], classification_input_hash="b" * 64,
    )) + "\n" for row in rows), encoding="utf-8")
    identity_path = output_path.with_suffix(f".identity.{os.getpid()}.jsonl")
    identity_path.write_text("".join(json.dumps({
        "message_id": row["message_id"], "source_content_hash": row["content_hash"],
        "classification_input_hash": "b" * 64,
    }) + "\n" for row in rows), encoding="utf-8")
    return import_classification_results(paths, input_path, snapshot_dir, output_path,
                                         expected_cache_context=context,
                                         cache_identity_source=identity_path)


def _lock_child(root: str, queue) -> None:
    try:
        from national_agent.phase2.snapshot import candidate_writer_lock
        with candidate_writer_lock(root, timeout=0.2):
            queue.put("acquired")
    except Exception as exc:  # evidence only; no record content crosses processes
        queue.put(type(exc).__name__)


def _classification_import_worker(paths, input_path, snapshot_dir, output_path, barrier, queue):
    try:
        barrier.wait(timeout=10)
        _strict_import(paths, input_path, snapshot_dir, output_path)
        queue.put("ok")
    except BaseException as exc:
        queue.put(f"{type(exc).__name__}: {exc}")


def test_process_history_serializes_state_replacement(tmp_path):
    phase1 = tmp_path / "phase1"
    silver = phase1 / "silver" / "messages"
    silver.mkdir(parents=True)
    pq.write_table(pa.Table.from_pylist([_base_row(1)]), silver / "base.parquet")
    paths = Phase2Paths(project_root=PROJECT, warehouse=tmp_path / "warehouse", evidence=tmp_path / "evidence",
                        phase1_warehouse=phase1, config=CONFIG)
    paths.state_dir.mkdir(parents=True)
    entered = threading.Event()

    def holder():
        with snapshot_module.candidate_writer_lock(paths.release_root, timeout=1):
            entered.set()
            time.sleep(0.3)

    thread = threading.Thread(target=holder)
    thread.start()
    assert entered.wait(2)
    started = time.perf_counter()
    output = paths.candidate_root / "staging" / "serialized"
    process_history(paths, batch_id="serialized", output_dir=output, workers=1, lock_timeout=5)
    elapsed = time.perf_counter() - started
    thread.join(2)
    assert elapsed >= 0.2
    assert (paths.state_dir / "current_index.sqlite").is_file()
    assert not (paths.state_dir / "current_index.sqlite.tmp").exists()
    snapshot = build_candidate_snapshot(input_dir=output, output_root=paths.release_root, snapshot_id="serialized-v1")
    publish_snapshot(paths.release_root, snapshot["snapshot_id"])
    set_state_snapshot_id(paths, snapshot["snapshot_id"])
    assert _state_snapshot_id(paths) == current_snapshot(paths.release_root)


def test_release_manifest_binding_serializes_with_publish(tmp_path):
    paths, base_snapshot = _setup(tmp_path, file_count=1)
    entered = threading.Event()

    def holder():
        with snapshot_module.candidate_writer_lock(paths.release_root, timeout=1):
            entered.set()
            time.sleep(0.3)

    thread = threading.Thread(target=holder)
    thread.start()
    assert entered.wait(2)
    started = time.perf_counter()
    manifest = build_data_release_manifest(paths.release_root, paths.release_root, lock_timeout=5)
    elapsed = time.perf_counter() - started
    thread.join(2)
    assert elapsed >= 0.2
    assert manifest["data_snapshot_id"] == base_snapshot.name


def test_process_history_fsyncs_worker_parts_before_snapshot(tmp_path, monkeypatch):
    phase1 = tmp_path / "phase1"
    silver = phase1 / "silver" / "messages"
    silver.mkdir(parents=True)
    pq.write_table(pa.Table.from_pylist([_base_row(1)]), silver / "base.parquet")
    paths = Phase2Paths(project_root=PROJECT, warehouse=tmp_path / "warehouse", evidence=tmp_path / "evidence",
                        phase1_warehouse=phase1, config=CONFIG)
    paths.state_dir.mkdir(parents=True)
    synced: list[Path] = []
    real_fsync = processing._fsync_path

    def track(path):
        synced.append(Path(path))
        real_fsync(path)

    monkeypatch.setattr(processing, "_fsync_path", track)
    output = paths.candidate_root / "staging" / "base"
    process_history(paths, batch_id="base", output_dir=output, workers=1)
    assert len(synced) == 4
    assert all(path.is_file() for path in synced)


def test_process_history_nonempty_staging_error_has_safe_recovery_guidance(tmp_path):
    phase1 = tmp_path / "phase1"
    silver = phase1 / "silver" / "messages"
    silver.mkdir(parents=True)
    pq.write_table(pa.Table.from_pylist([_base_row(1)]), silver / "base.parquet")
    paths = Phase2Paths(project_root=PROJECT, warehouse=tmp_path / "warehouse", evidence=tmp_path / "evidence",
                        phase1_warehouse=phase1, config=CONFIG)
    paths.state_dir.mkdir(parents=True)
    output = paths.candidate_root / "staging" / "orphan"
    output.mkdir(parents=True)
    (output / "keep.txt").write_text("keep", encoding="utf-8")
    with pytest.raises(FileExistsError, match="Confirm no process.*move/delete.*new output_dir"):
        process_history(paths, output_dir=output, workers=1)
    assert (output / "keep.txt").read_text(encoding="utf-8") == "keep"


def test_exact_duplicate_import_is_retained_without_replacing_current(tmp_path):
    paths, base_snapshot = _setup(tmp_path, file_count=1)
    batch = tmp_path / "duplicate.jsonl"
    row = _batch_row("1", content="合成正文1，联系电话13800138000。", collected_at="2026-01-04T00:00:00+00:00")
    row["source_id"] = "sf-gate5-base"
    row["city_code"] = "city-synthetic"
    row["source_city_id"] = "city-synthetic"
    _write_batch(batch, [row])
    result = process_incremental(paths, batch, batch_id="gate5-duplicate", base_snapshot=base_snapshot, publish=True)
    assert result["merge_counters"].get("d0_duplicate") == 1, result
    assert result["merge_counters"].get("accepted_update", 0) == 0
    assert result["output"]["current_message_index"] == 1
    assert result["output"]["standard_observations"] == 2


def test_rebuild_after_update_uses_authoritative_current_index(tmp_path):
    paths, base_snapshot = _setup(tmp_path, file_count=1)
    batch = tmp_path / "update.jsonl"
    _write_batch(batch, [_batch_row("1", content="合成重建验证正文变化。", collected_at="2026-02-01T00:00:00+08:00")])
    result = process_incremental(paths, batch, batch_id="gate5-rebuild-update", base_snapshot=base_snapshot, publish=True)
    updated = paths.release_root / "snapshots" / result["snapshot"]["current_snapshot_id"]
    rebuilt = rebuild_incremental_state(paths, updated)
    assert rebuilt["current_messages_indexed"] == 1
    assert rebuilt["part_index_rows"] == 5
    assert _state_snapshot_id(paths) == updated.name
    connection = sqlite3.connect(paths.state_dir / "current_index.sqlite")
    try:
        tables = {row[0] for row in connection.execute("SELECT name FROM sqlite_master WHERE type='table'")}
    finally:
        connection.close()
    assert "_current_observation" not in tables
    assert "_standard_batch" not in tables


def test_empty_reply_cannot_erase_nonempty_current_reply(tmp_path):
    paths, base_snapshot = _setup(tmp_path, file_count=1)
    add_reply = tmp_path / "add-reply.jsonl"
    _write_batch(add_reply, [_batch_row("1", content="合成正文1，联系电话13800138000。",
                                        collected_at="2026-02-01T00:00:00+08:00", reply="合成回复")])
    process_incremental(paths, add_reply, batch_id="gate5-add-reply", base_snapshot=base_snapshot, publish=True)
    clear_reply = tmp_path / "clear-reply.jsonl"
    _write_batch(clear_reply, [_batch_row("1", content="合成正文1，联系电话13800138000。",
                                          collected_at="2026-02-02T00:00:00+08:00", reply=None)])
    result = process_incremental(paths, clear_reply, batch_id="gate5-clear-reply", publish=True)
    assert result["merge_counters"]["candidate_conflict"] == 1
    assert result["merge_counters"]["empty_field_conflict"] == 1
    assert result["output"]["current_message_index"] == 1
    conflicts = json.loads(Path(result["conflicts_path"]).read_text(encoding="utf-8"))["conflicts"]
    assert "reply" in conflicts[0]["erased_fields"]


def test_within_batch_superseded_observation_links_to_final_current(tmp_path):
    paths, base_snapshot = _setup(tmp_path, file_count=1)
    batch = tmp_path / "two-versions.jsonl"
    _write_batch(batch, [
        _batch_row("1", content="同批中间版本B。", collected_at="2026-02-01T00:00:00+08:00"),
        _batch_row("1", content="同批最终版本C。", collected_at="2026-02-02T00:00:00+08:00"),
    ])
    result = process_incremental(paths, batch, batch_id="gate5-two-versions", base_snapshot=base_snapshot, publish=True)
    assert result["merge_counters"].get("accepted_update") == 2
    snapshot = paths.release_root / "snapshots" / result["snapshot"]["current_snapshot_id"]
    rows = pq.read_table(parquet_paths(snapshot / "datasets" / "standard_observations")).to_pylist()
    added = sorted((row for row in rows if row["source_order"] >= 0 and str(row["source_file_id"]).startswith("batch:")),
                   key=lambda row: row["source_order"])
    assert len(added) == 2
    intermediate, final = added
    assert intermediate["is_current"] is False
    assert intermediate["dedupe_reason"] == "superseded_within_batch"
    assert intermediate["duplicate_of_observation_id"] == final["source_observation_id"]
    assert final["is_current"] is True
    history = pq.read_table(parquet_paths(snapshot / "datasets" / "history_versions")).to_pylist()
    history_added = sorted((row for row in history if str(row["source_file_id"]).startswith("batch:")),
                           key=lambda row: row["source_order"])
    assert history_added[0]["duplicate_of_observation_id"] == history_added[1]["source_observation_id"]


def test_platform_identity_not_fragmented_by_city_name_alias(tmp_path):
    paths, base_snapshot = _setup(tmp_path, file_count=1)
    registry = paths.phase1_warehouse / "manifests" / "city_registry.csv"
    registry.parent.mkdir(parents=True)
    registry.write_text("city_code,city_name,normalized_city,province_name\ncity-zhuzhou,株洲市,株洲,湖南省\n", encoding="utf-8")
    sentinel_row = processing._phase1_row_from_batch(
        {"platform_id": "Weibo", "external_id": "1", "province": "湖南省", "city": "株洲", "city_code": "unknown",
         "internal_city_id": "未知", "source_url": "https://example.invalid/list", "post_date": "2026-01-01"},
        batch_id="sentinel", batch_sha256="a" * 64, source_order=1, source_rank=1,
        audit_date=dt.date(2026, 1, 1), city_aliases=processing._load_city_identity_aliases(paths),
    )
    assert sentinel_row["source_city_code"] == "city-zhuzhou"
    first = _batch_row("123", content="平台身份别名第一版。", collected_at="2026-02-01T00:00:00+08:00")
    first.update(platform_id="Weibo", source_id="Weibo", province="湖南省", city="株洲", city_code="999999",
                 source_url="https://example.invalid/list?city=1")
    first_batch = tmp_path / "alias-first.jsonl"
    _write_batch(first_batch, [first])
    result_first = process_incremental(paths, first_batch, batch_id="gate5-alias-first", base_snapshot=base_snapshot, publish=True)
    assert result_first["merge_counters"].get("new_message") == 1
    second = dict(first, platform_id=" weibo ", source_id=" weibo ", city="株洲市", external_id=" 123 ",
                  content="平台身份别名第二版。", collected_at="2026-02-02T00:00:00+08:00",
                  source_url="https://example.invalid/list?city=2")
    second_batch = tmp_path / "alias-second.jsonl"
    _write_batch(second_batch, [second])
    result_second = process_incremental(paths, second_batch, batch_id="gate5-alias-second", publish=True)
    assert result_second["merge_counters"].get("accepted_update") == 1
    assert result_second["merge_counters"].get("new_message", 0) == 0
    assert result_second["output"]["current_message_index"] == 2


def test_unknown_city_does_not_merge_distinct_named_cities(tmp_path):
    paths, base_snapshot = _setup(tmp_path, file_count=1)
    first = _batch_row("123", content="未知城市甲。", collected_at="2026-02-01T00:00:00+08:00")
    first.update(platform_id="Weibo", province="湖南省", city="株洲", city_code="unknown",
                 source_url="https://example.invalid/list?city=1")
    second = dict(first, city="长沙", content="未知城市乙。", collected_at="2026-02-02T00:00:00+08:00",
                  source_url="https://example.invalid/list?city=2")
    first_batch = tmp_path / "unknown-city-a.jsonl"
    second_batch = tmp_path / "unknown-city-b.jsonl"
    _write_batch(first_batch, [first])
    _write_batch(second_batch, [second])
    process_incremental(paths, first_batch, batch_id="gate5-unknown-a", base_snapshot=base_snapshot, publish=True)
    result = process_incremental(paths, second_batch, batch_id="gate5-unknown-b", publish=True)
    assert result["merge_counters"].get("new_message") == 1
    assert result["merge_counters"].get("accepted_update", 0) == 0


def test_official_city_code_survives_missing_internal_mapping(tmp_path):
    paths, base_snapshot = _setup(tmp_path, file_count=1)
    first = _batch_row("123", content="官方城市码甲。", collected_at="2026-02-01T00:00:00+08:00")
    first.update(platform_id="Weibo", province="湖南省", city="长沙", city_code="430200",
                 source_url="https://example.invalid/list?city=1")
    mapped = processing._phase1_row_from_batch(
        first, batch_id="official-code", batch_sha256="a" * 64, source_order=1, source_rank=1,
        audit_date=dt.date(2026, 1, 1), city_aliases={},
    )
    assert mapped["source_city_code"] == "unknown"
    assert json.loads(mapped["raw_extension_json"])["raw_official_city_code"] == "430200"
    assert "internal_mapping_unresolved" in mapped["quality_flags"]
    second = dict(first, city_code="430300", content="官方城市码乙。", collected_at="2026-02-02T00:00:00+08:00",
                  source_url="https://example.invalid/list?city=2")
    first_batch = tmp_path / "official-city-a.jsonl"
    second_batch = tmp_path / "official-city-b.jsonl"
    _write_batch(first_batch, [first])
    _write_batch(second_batch, [second])
    process_incremental(paths, first_batch, batch_id="gate5-official-a", base_snapshot=base_snapshot, publish=True)
    result = process_incremental(paths, second_batch, batch_id="gate5-official-b", publish=True)
    assert result["merge_counters"].get("new_message") == 1


def test_ambiguous_city_alias_does_not_choose_last_row(tmp_path):
    paths, _ = _setup(tmp_path, file_count=1)
    registry = paths.phase1_warehouse / "manifests" / "city_registry.csv"
    registry.parent.mkdir(parents=True)
    registry.write_text(
        "city_code,city_name,normalized_city,province_name\n"
        "city-a,朝阳,朝阳,辽宁省\ncity-b,朝阳,朝阳,辽宁省\n", encoding="utf-8")
    aliases = processing._load_city_identity_aliases(paths)
    assert "朝阳" not in aliases
    row = processing._phase1_row_from_batch(
        {"platform_id": "Weibo", "external_id": "123", "province": "辽宁省", "city": "朝阳",
         "city_code": "unknown", "source_url": "https://example.invalid/list", "post_date": "2026-01-01"},
        batch_id="ambiguous", batch_sha256="a" * 64, source_order=1, source_rank=1,
        audit_date=dt.date(2026, 1, 1), city_aliases=aliases,
    )
    assert row["source_city_code"] == "unknown"
    assert "unresolved_city_scope" in row["quality_flags"]


def test_city_alias_loader_is_isolated_to_phase1_warehouse(tmp_path):
    paths, _ = _setup(tmp_path, file_count=1)
    assert processing._load_city_identity_aliases(paths) == {}


def test_duplicate_external_id_key_is_canonicalized(tmp_path):
    batch = tmp_path / "canonical-duplicates.jsonl"
    first = _batch_row("123", content="规范重复甲。", collected_at="2026-02-01T00:00:00+08:00")
    second = dict(first, source_id=" Synthetic-Platform ", platform_id=" WEIBO ", external_id=" 123 ",
                  content="规范重复乙。")
    first["platform_id"] = "weibo"
    _write_batch(batch, [first, second])
    result = contracts_module.validate_batch(batch)
    assert result["valid"] is True
    assert len(result["duplicates"]) == 1


def test_same_external_id_on_different_platforms_allowed(tmp_path):
    batch = tmp_path / "platform-distinct.jsonl"
    first = _batch_row("123", content="平台甲。", collected_at="2026-02-01T00:00:00+08:00")
    second = dict(first, platform_id="other-platform", content="平台乙。")
    _write_batch(batch, [first, second])
    result = contracts_module.validate_batch(batch)
    assert result["valid"] is True
    assert result["duplicates"] == []


def test_synthetic_replay_can_preserve_phase1_identity_without_url(tmp_path):
    paths, base_snapshot = _setup(tmp_path, file_count=1)
    first = _batch_row("123", content="保留真实身份。", collected_at="2026-02-01T00:00:00+08:00")
    first.update(external_id=None, source_url=None, identity_key="a" * 64, preserve_identity_key=True)
    first_batch = tmp_path / "identity-first.jsonl"
    _write_batch(first_batch, [first])
    published = process_incremental(paths, first_batch, batch_id="identity-first", base_snapshot=base_snapshot, publish=True)
    current = paths.release_root / "snapshots" / published["snapshot"]["current_snapshot_id"] / "datasets" / "current_message_index"
    identity_rows = pq.read_table(current, columns=["identity_key"]).to_pylist()
    identity_key = next(row["identity_key"] for row in identity_rows if row["identity_key"] == "a" * 64)
    replay = dict(first, reply="保留身份后的回复更新。", collected_at="2026-02-02T00:00:00+08:00",
                  external_id=None, source_url=None, identity_key=identity_key, preserve_identity_key=True)
    replay_batch = tmp_path / "identity-replay.jsonl"
    _write_batch(replay_batch, [replay])
    assert contracts_module.validate_batch(replay_batch, allow_missing_external_id=True)["valid"] is True
    result = process_incremental(paths, replay_batch, batch_id="identity-replay", publish=True)
    assert result["merge_counters"].get("accepted_update") == 1
    assert result["merge_counters"].get("new_message", 0) == 0
    production = dict(replay, synthetic=False)
    production_batch = tmp_path / "identity-production.jsonl"
    _write_batch(production_batch, [production])
    assert contracts_module.validate_batch(production_batch, allow_missing_external_id=True)["valid"] is False


def test_unknown_platform_uses_known_source_identity(tmp_path):
    paths, base_snapshot = _setup(tmp_path, file_count=1)
    first = _batch_row("123", content="未知平台强身份。", collected_at="2026-02-01T00:00:00+08:00")
    first.update(platform_id="unknown", source_id="Weibo", source_url="https://example.invalid/list?page=1")
    second = dict(first, content="未知平台强身份更新。", collected_at="2026-02-02T00:00:00+08:00")
    first_batch = tmp_path / "unknown-platform-a.jsonl"
    second_batch = tmp_path / "unknown-platform-b.jsonl"
    _write_batch(first_batch, [first])
    _write_batch(second_batch, [second])
    process_incremental(paths, first_batch, batch_id="unknown-platform-a", base_snapshot=base_snapshot, publish=True)
    result = process_incremental(paths, second_batch, batch_id="unknown-platform-b", publish=True)
    assert result["merge_counters"].get("accepted_update") == 1
    assert result["merge_counters"].get("new_message", 0) == 0


def test_unknown_platform_without_strong_identity_is_rejected(tmp_path):
    paths, base_snapshot = _setup(tmp_path, file_count=1)
    batch = tmp_path / "unknown-platform.jsonl"
    row = _batch_row("123", content="无强身份。", collected_at="2026-02-01T00:00:00+08:00")
    row.update(platform_id="unknown", source_id="unknown", source_url="https://example.invalid/list?page=1")
    _write_batch(batch, [row])
    result = process_incremental(paths, batch, batch_id="unknown-platform", base_snapshot=base_snapshot, publish=True)
    assert result["status"] == "failed"
    assert any(error["code"] == "MISSING_STRONG_IDENTITY" for error in result["validation"]["errors"])


def test_multiple_batch_ids_rejected(tmp_path):
    paths, base_snapshot = _setup(tmp_path, file_count=1)
    batch = tmp_path / "multiple-batches.jsonl"
    first = _batch_row("2", content="批次甲。", collected_at="2026-02-01T00:00:00+08:00")
    second = _batch_row("3", content="批次乙。", collected_at="2026-02-01T00:00:00+08:00")
    first["batch_id"] = "batch-a"
    second["batch_id"] = "batch-b"
    _write_batch(batch, [first, second])
    result = process_incremental(paths, batch, batch_id="combined", base_snapshot=base_snapshot, publish=True)
    assert result["status"] == "failed"
    assert any(error["code"] == "MULTIPLE_BATCH_IDS" for error in result["validation"]["errors"])
    assert not (paths.candidate_root / "staging" / "combined").exists()


def test_unstable_url_without_external_id_requires_strong_identity(tmp_path):
    paths, base_snapshot = _setup(tmp_path, file_count=1)
    batch = tmp_path / "unstable.jsonl"
    row = _batch_row("2", content="无强身份列表页。", collected_at="2026-02-01T00:00:00+08:00")
    row["external_id"] = None
    row["source_url"] = "https://example.invalid/list?page=1"
    _write_batch(batch, [row])
    result = process_incremental(paths, batch, batch_id="gate5-unstable", base_snapshot=base_snapshot, publish=True)
    assert result["status"] == "failed"
    assert any(error["code"] == "MISSING_STRONG_IDENTITY" for error in result["validation"]["errors"])
    assert not (paths.candidate_root / "staging" / "gate5-unstable").exists()


def test_collected_at_only_replay_is_duplicate(tmp_path):
    paths, base_snapshot = _setup(tmp_path, file_count=1)
    batch = tmp_path / "collected-only.jsonl"
    row = _batch_row("1", content="合成正文1，联系电话13800138000。", collected_at="2026-02-01T00:00:00+08:00")
    row["source_id"] = "sf-gate5-base"
    row["source_city_id"] = "city-synthetic"
    _write_batch(batch, [row])
    result = process_incremental(paths, batch, batch_id="gate5-collected-only", base_snapshot=base_snapshot, publish=True)
    assert result["merge_counters"].get("d0_duplicate") == 1
    assert result["merge_counters"].get("accepted_update", 0) == 0
    assert result["output"]["current_message_index"] == 1
    assert result["output"]["history_versions"] == 2


def test_incremental_accepts_stable_url_when_external_id_is_absent(tmp_path):
    paths, base_snapshot = _setup(tmp_path, file_count=1)
    batch = tmp_path / "url-only.jsonl"
    row = _batch_row("99", content="无原始编号的合成留言。", collected_at="2026-02-01T00:00:00+08:00")
    row["external_id"] = None
    _write_batch(batch, [row])
    result = process_incremental(paths, batch, batch_id="gate5-url-only", base_snapshot=base_snapshot, publish=True)
    assert result["status"] == "published"
    assert result["merge_counters"]["new_message"] == 1


def test_incremental_rewrites_only_affected_current_and_classification_parts(tmp_path, monkeypatch):
    paths, base_snapshot = _setup(tmp_path)
    base_current = parquet_paths(base_snapshot / "datasets" / "current_message_index")
    base_classification = parquet_paths(base_snapshot / "datasets" / "classification_input")
    assert len(base_current) == len(base_classification) == 2

    scanned: list[Path] = []
    original_iter = processing.iter_parquet_batches

    def recording_iter(paths, **kwargs):
        paths = list(paths)
        scanned.extend(paths)
        return original_iter(paths, **kwargs)

    monkeypatch.setattr(processing, "iter_parquet_batches", recording_iter)
    batch = tmp_path / "update.jsonl"
    _write_batch(batch, [_batch_row("1", content="合成正文1已补充。", collected_at="2026-02-01T00:00:00+08:00")])
    result = process_incremental(paths, batch, batch_id="gate5-update", base_snapshot=base_snapshot, publish=True)
    new_snapshot = paths.release_root / "snapshots" / result["snapshot"]["current_snapshot_id"]

    # Only the part containing message 1 may be read/rewritten.  The other part
    # must remain a verified hardlink rather than being scanned and rewritten.
    assert base_current[1] not in scanned
    assert base_classification[1] not in scanned
    for dataset, base_parts in (("current_message_index", base_current),
                                ("classification_input", base_classification)):
        reused = new_snapshot / "datasets" / dataset / base_parts[1].name
        assert reused.is_file()
        assert os.path.samefile(base_parts[1], reused)
    assert verify_snapshot(paths.candidate_root, result["snapshot"]["current_snapshot_id"])["valid"] is True
    current_rows = pq.read_table(parquet_paths(new_snapshot / "datasets" / "current_message_index")).to_pylist()
    current_ids = [row["message_id"] for row in current_rows]
    assert len(current_ids) == len(set(current_ids)) == 2
    standard_rows = pq.read_table(parquet_paths(new_snapshot / "datasets" / "standard_observations")).to_pylist()
    current_standard_ids = [row["message_id"] for row in standard_rows if row.get("is_current") is True]
    observation_ids = [row["source_observation_id"] for row in standard_rows]
    assert len(current_standard_ids) == len(set(current_standard_ids)) == 2
    assert len(observation_ids) == len(set(observation_ids)) == 3
    history_rows = pq.read_table(parquet_paths(new_snapshot / "datasets" / "history_versions")).to_pylist()
    history_observation_ids = [row["source_observation_id"] for row in history_rows]
    assert len(history_observation_ids) == len(set(history_observation_ids)) == 3


def test_snapshot_build_uses_hardlink_and_hashes_each_file_at_most_once(tmp_path, monkeypatch):
    input_dir = tmp_path / "staging" / "batch"
    for index, name in enumerate(snapshot_module.DATASET_NAMES):
        table = pa.table({"record_id": [f"{name}-{index}"], "value": [index]})
        path = input_dir / name / "part-00000.parquet"
        path.parent.mkdir(parents=True, exist_ok=True)
        pq.write_table(table, path, compression="zstd")
    root = tmp_path / "candidate"
    base = build_candidate_snapshot(input_dir=input_dir, output_root=root, snapshot_id="base-v1")
    base_dir = Path(base["snapshot_dir"])

    def forbidden_copy(source, destination):
        raise AssertionError("verified same-volume snapshot reuse must hardlink, not copyfile")

    hash_calls = 0
    original_hash = snapshot_module.sha256_file

    def counting_hash(path, *args, **kwargs):
        nonlocal hash_calls
        if Path(path).suffix.lower() == ".parquet":
            hash_calls += 1
        return original_hash(path, *args, **kwargs)

    monkeypatch.setattr(snapshot_module.shutil, "copyfile", forbidden_copy)
    monkeypatch.setattr(snapshot_module, "sha256_file", counting_hash)
    verification = verify_snapshot(root, "base-v1")
    result = build_candidate_snapshot(
        input_dir=base_dir, output_root=root, snapshot_id="hardlink-v1",
        reuse_from=base_dir, reuse_verification=verification,
    )
    assert result["verification"]["counts"]["files"] == 4
    assert hash_calls <= 4
    source = base_dir / "datasets" / "standard_observations" / "part-00000.parquet"
    destination = Path(result["snapshot_dir"]) / "datasets" / "standard_observations" / "part-00000.parquet"
    assert os.path.samefile(source, destination)


def test_copy_fallback_rewritten_same_path_uses_new_hash(tmp_path, monkeypatch):
    input_dir = tmp_path / "staging" / "batch"
    source = input_dir / "standard_observations" / "part-00000.parquet"
    source.parent.mkdir(parents=True)
    pq.write_table(pa.table({"record_id": ["a"], "value": [1]}), source, compression=None)
    root = tmp_path / "candidate"
    base = build_candidate_snapshot(input_dir=input_dir, output_root=root, snapshot_id="base-v1")
    base_file = Path(base["snapshot_dir"]) / "datasets" / "standard_observations" / "part-00000.parquet"

    rewritten_dir = tmp_path / "staging" / "rewritten"
    rewritten = rewritten_dir / "standard_observations" / "part-00000.parquet"
    rewritten.parent.mkdir(parents=True)
    pq.write_table(pa.table({"record_id": ["a"], "value": [2]}), rewritten, compression=None)
    assert rewritten.stat().st_size == base_file.stat().st_size
    def fail_link(source, destination):
        raise OSError("simulated cross-volume link failure")

    monkeypatch.setattr(snapshot_module.os, "link", fail_link)
    result = build_candidate_snapshot(
        input_dir=rewritten_dir, output_root=root, snapshot_id="rewritten-copy",
        reuse_from=Path(base["snapshot_dir"]),
        reuse_verification=verify_snapshot(root, "base-v1"),
    )
    assert result["verification"]["valid"] is True
    source_record = result["manifest"]["source"]["input_files"][0]
    assert source_record["reuse_method"] == "verified_copy"
    assert source_record["sha256"] != base["manifest"]["files"][0]["sha256"]
    assert current_snapshot(root) is None


def test_copy_fallback_hashes_source_and_destination_and_rejects_corruption(tmp_path, monkeypatch):
    input_dir = tmp_path / "staging" / "batch"
    source = input_dir / "standard_observations" / "part-00000.parquet"
    source.parent.mkdir(parents=True)
    pq.write_table(pa.table({"record_id": ["a"], "value": [1]}), source, compression=None)
    root = tmp_path / "candidate"
    base = build_candidate_snapshot(input_dir=input_dir, output_root=root, snapshot_id="base-v1")
    base_dir = Path(base["snapshot_dir"])
    original_copy = snapshot_module.shutil.copyfile

    def corrupt_copy(source_path, destination):
        original_copy(source_path, destination)
        with Path(destination).open("r+b") as handle:
            handle.seek(0)
            first = handle.read(1)
            handle.seek(0)
            handle.write(bytes([first[0] ^ 0xFF]))

    def fail_link(source, destination):
        raise OSError("simulated cross-volume link failure")

    monkeypatch.setattr(snapshot_module.os, "link", fail_link)
    monkeypatch.setattr(snapshot_module.shutil, "copyfile", corrupt_copy)
    with pytest.raises(SnapshotError, match="copy fallback sha256 mismatch"):
        build_candidate_snapshot(
            input_dir=base_dir, output_root=root, snapshot_id="must-fail",
            reuse_from=base_dir, reuse_verification=verify_snapshot(root, "base-v1"),
        )
    assert not (root / "snapshots" / "must-fail").exists()
    assert current_snapshot(root) is None


def test_cross_process_writer_lock_times_out_while_held(tmp_path):
    from national_agent.phase2.snapshot import candidate_writer_lock

    root = str(tmp_path / "candidate")
    context = multiprocessing.get_context("spawn")
    queue = context.Queue()
    with candidate_writer_lock(root, timeout=1):
        child = context.Process(target=_lock_child, args=(root, queue))
        child.start()
        child.join(10)
        assert child.exitcode == 0
        assert queue.get(timeout=2) == "TimeoutError"


def test_batch_id_cannot_escape_incremental_staging(tmp_path):
    paths, base_snapshot = _setup(tmp_path, file_count=1)
    batch = tmp_path / "escape.jsonl"
    _write_batch(batch, [_batch_row("2", content="合成路径逃逸。", collected_at="2026-02-01T00:00:00+08:00")])
    result = process_incremental(paths, batch, batch_id="../../gold/escape", base_snapshot=base_snapshot, publish=True)
    assert result["status"] == "published"
    assert not (paths.phase1_warehouse / "gold" / "escape").exists()
    component = processing._safe_staging_component("../../gold/escape")
    assert (paths.candidate_root / "staging" / component / "batch_manifest.json").is_file()


def test_batch_id_cannot_escape_history_staging(tmp_path):
    phase1 = tmp_path / "phase1"
    silver = phase1 / "silver" / "messages"
    silver.mkdir(parents=True)
    pq.write_table(pa.Table.from_pylist([_base_row(1)]), silver / "base.parquet")
    paths = Phase2Paths(project_root=PROJECT, warehouse=tmp_path / "warehouse", evidence=tmp_path / "evidence",
                        phase1_warehouse=phase1, config=CONFIG)
    paths.state_dir.mkdir(parents=True)
    process_history(paths, batch_id="../../gold/escape", workers=1)
    assert not (paths.phase1_warehouse / "gold" / "escape").exists()
    component = processing._safe_staging_component("../../gold/escape")
    assert (paths.candidate_root / "staging" / component / "batch_manifest.json").is_file()


def test_batch_replacement_after_validation_is_rejected(tmp_path, monkeypatch):
    paths, base_snapshot = _setup(tmp_path, file_count=1)
    batch = tmp_path / "replace.jsonl"
    _write_batch(batch, [_batch_row("2", content="验证时原文。", collected_at="2026-02-01T00:00:00+08:00")])
    real_lock = snapshot_module.candidate_writer_lock

    @contextlib.contextmanager
    def replacing_lock(*args, **kwargs):
        with real_lock(*args, **kwargs):
            _write_batch(batch, [_batch_row("2", content="锁前替换的未验证内容。", collected_at="2026-02-01T00:00:00+08:00")])
            yield

    monkeypatch.setattr(snapshot_module, "candidate_writer_lock", replacing_lock)
    with pytest.raises(ValueError, match="changed after validation"):
        process_incremental(paths, batch, batch_id="gate5-replace", base_snapshot=base_snapshot, publish=True)
    assert not processing._checkpoint_path(paths, "gate5-replace").exists()
    assert not (paths.candidate_root / "staging" / "gate5-replace").exists()
    assert current_snapshot(paths.release_root) == "base-v1"


def test_batch_replacement_between_hash_and_load_uses_verified_bytes(tmp_path, monkeypatch):
    paths, base_snapshot = _setup(tmp_path, file_count=1)
    batch = tmp_path / "replace-during-load.jsonl"
    _write_batch(batch, [_batch_row("2", content="已核验字节内容。", collected_at="2026-02-01T00:00:00+08:00")])
    verified_hash = hashlib.sha256(batch.read_bytes()).hexdigest()
    real_load = contracts_module.load_batch_bytes

    def replacing_load(data, suffix):
        _write_batch(batch, [_batch_row("2", content="加载期间替换内容。", collected_at="2026-02-01T00:00:00+08:00")])
        return real_load(data, suffix)

    monkeypatch.setattr(contracts_module, "load_batch_bytes", replacing_load)
    result = process_incremental(paths, batch, batch_id="gate5-replace-load", base_snapshot=base_snapshot, publish=True)
    assert result["status"] == "published"
    assert result["file_sha256"] == verified_hash
    assert hashlib.sha256(batch.read_bytes()).hexdigest() != verified_hash
    snapshot = paths.release_root / "snapshots" / result["snapshot"]["current_snapshot_id"]
    standard = pq.read_table(parquet_paths(snapshot / "datasets" / "standard_observations")).to_pylist()
    stored = next(row for row in standard if str(row.get("source_file_id", "")).startswith("batch:"))
    assert stored["content_masked"] == "已核验字节内容。"
    assert stored["source_file_sha256"] == verified_hash


def test_nonempty_staging_without_checkpoint_is_rejected(tmp_path):
    paths, base_snapshot = _setup(tmp_path, file_count=1)
    batch = tmp_path / "orphan.jsonl"
    _write_batch(batch, [_batch_row("2", content="合成孤儿staging。", collected_at="2026-02-01T00:00:00+08:00")])
    staging = paths.candidate_root / "staging" / "gate5-orphan"
    staging.mkdir(parents=True)
    (staging / "orphan.txt").write_text("must not be overwritten", encoding="utf-8")
    with pytest.raises(FileExistsError, match="checkpoint"):
        process_incremental(paths, batch, batch_id="gate5-orphan", base_snapshot=base_snapshot, publish=True)
    assert (staging / "orphan.txt").read_text(encoding="utf-8") == "must not be overwritten"
    assert current_snapshot(paths.release_root) == "base-v1"


def test_enosp_preserves_current_state_and_checkpoint_then_recovers(tmp_path, monkeypatch):
    paths, base_snapshot = _setup(tmp_path, file_count=1)
    batch = tmp_path / "enosp.jsonl"
    _write_batch(batch, [_batch_row("2", content="合成ENOSPC新增。", collected_at="2026-02-01T00:00:00+08:00")])
    real_write = processing.write_parquet_atomic

    def no_space(*args, **kwargs):
        raise OSError(errno.ENOSPC, "simulated disk full")

    monkeypatch.setattr(processing, "write_parquet_atomic", no_space)
    with pytest.raises(OSError, match="simulated disk full"):
        process_incremental(paths, batch, batch_id="gate5-enosp", base_snapshot=base_snapshot, publish=True)
    assert current_snapshot(paths.candidate_root) == "base-v1"
    assert _state_snapshot_id(paths) == "base-v1"
    assert processing._checkpoint_path(paths, "gate5-enosp").is_file()
    monkeypatch.setattr(processing, "write_parquet_atomic", real_write)
    recovered = process_incremental(paths, batch, batch_id="gate5-enosp", base_snapshot=base_snapshot, publish=True)
    assert recovered["status"] == "published"
    assert recovered["recovered"] is True


def test_hardlinked_base_mutation_between_prepared_and_sealed_is_rejected(tmp_path):
    _, base_snapshot = _setup(tmp_path, file_count=1)
    records = processing._staging_file_signatures(base_snapshot / "datasets", base_snapshot)
    sealed = build_candidate_snapshot(input_dir=base_snapshot / "datasets", output_root=base_snapshot.parent.parent,
                                      reuse_from=base_snapshot, snapshot_id="sealed-hardlink")
    sealed_dir = Path(sealed["snapshot_dir"])
    part = parquet_paths(sealed_dir / "datasets" / "current_message_index")[0]
    with part.open("ab") as handle:
        handle.write(b"tamper")
    with pytest.raises(RuntimeError, match="sealed snapshot content changed"):
        processing._verify_sealed_checkpoint(sealed_dir, records)


def test_initial_hardlink_sealing_is_verified_and_portable(tmp_path):
    paths, _ = _setup(tmp_path, file_count=1)
    staging = paths.candidate_root / "staging" / "base"
    snapshot = build_candidate_snapshot(input_dir=staging, output_root=paths.release_root,
                                        snapshot_id="hardlink-base", hardlink_initial=True)
    source = parquet_paths(staging / "current_message_index")[0]
    sealed = Path(snapshot["snapshot_dir"]) / "datasets" / "current_message_index" / source.name
    assert os.path.samefile(source, sealed)
    assert verify_snapshot(paths.release_root, "hardlink-base")["valid"] is True
    methods = {item["reuse_method"] for item in snapshot["manifest"]["source"]["input_files"]}
    assert methods == {"verified_hardlink_initial"}


def test_snapshot_data_files_are_fsynced_before_publish(tmp_path, monkeypatch):
    paths, base_snapshot = _setup(tmp_path, file_count=1)
    batch = tmp_path / "fsync.jsonl"
    _write_batch(batch, [_batch_row("1", content="合成fsync更新。", collected_at="2026-02-01T00:00:00+08:00")])
    processing_fsync: list[Path] = []
    snapshot_fsync: list[Path] = []
    real_processing_fsync = processing._fsync_path
    real_snapshot_fsync = snapshot_module._fsync_path
    real_publish = snapshot_module.publish_snapshot

    def track_processing(path):
        processing_fsync.append(Path(path))
        real_processing_fsync(path)

    def track_snapshot(path):
        snapshot_fsync.append(Path(path))
        real_snapshot_fsync(path)

    def checked_publish(*args, **kwargs):
        assert processing_fsync
        assert snapshot_fsync
        return real_publish(*args, **kwargs)

    monkeypatch.setattr(processing, "_fsync_path", track_processing)
    monkeypatch.setattr(snapshot_module, "_fsync_path", track_snapshot)
    monkeypatch.setattr(snapshot_module, "publish_snapshot", checked_publish)
    monkeypatch.setattr(snapshot_module.os, "link", lambda *args, **kwargs: (_ for _ in ()).throw(OSError("force copy")))
    result = process_incremental(paths, batch, batch_id="gate5-fsync", base_snapshot=base_snapshot, publish=True)
    assert result["status"] == "published"


def test_prepared_checkpoint_rejects_modified_staging(tmp_path, monkeypatch):
    paths, base_snapshot = _setup(tmp_path, file_count=1)
    batch = tmp_path / "prepared-tamper.jsonl"
    _write_batch(batch, [_batch_row("2", content="合成prepared篡改新增。", collected_at="2026-02-01T00:00:00+08:00")])
    real_build = snapshot_module.build_candidate_snapshot

    def fail_build(*args, **kwargs):
        raise OSError("simulated build interruption after prepared checkpoint")

    monkeypatch.setattr(snapshot_module, "build_candidate_snapshot", fail_build)
    with pytest.raises(OSError, match="simulated build interruption"):
        process_incremental(paths, batch, batch_id="gate5-prepared-tamper", base_snapshot=base_snapshot, publish=True)
    staging = paths.candidate_root / "staging" / "gate5-prepared-tamper"
    artifact = next(path for path in parquet_paths(staging / "current_message_index") if path.name != "part-00000.parquet")
    with artifact.open("r+b") as handle:
        first = handle.read(1)
        handle.seek(0)
        handle.write(bytes([first[0] ^ 0xFF]))
    monkeypatch.setattr(snapshot_module, "build_candidate_snapshot", real_build)
    with pytest.raises(RuntimeError, match="staging signature changed|staging sha256 changed"):
        process_incremental(paths, batch, batch_id="gate5-prepared-tamper", base_snapshot=base_snapshot, publish=True)
    assert current_snapshot(paths.candidate_root) == "base-v1"


def test_sealed_snapshot_is_bound_to_prepared_checkpoint_hashes(tmp_path, monkeypatch):
    paths, base_snapshot = _setup(tmp_path, file_count=1)
    batch = tmp_path / "sealed-tamper.jsonl"
    _write_batch(batch, [_batch_row("2", content="合成sealed篡改新增。", collected_at="2026-02-01T00:00:00+08:00")])
    real_build = snapshot_module.build_candidate_snapshot

    def fail_build(*args, **kwargs):
        raise OSError("simulated build interruption")

    monkeypatch.setattr(snapshot_module, "build_candidate_snapshot", fail_build)
    with pytest.raises(OSError, match="simulated build interruption"):
        process_incremental(paths, batch, batch_id="gate5-sealed-tamper", base_snapshot=base_snapshot, publish=True)
    staging = paths.candidate_root / "staging" / "gate5-sealed-tamper"

    def tamper_then_build(*args, **kwargs):
        artifact = next(path for path in parquet_paths(staging / "current_message_index") if path.name != "part-00000.parquet")
        table = pq.read_table(artifact)
        metadata = dict(table.schema.metadata or {})
        metadata[b"tamper"] = b"1"
        pq.write_table(table.replace_schema_metadata(metadata), artifact, compression="zstd")
        return real_build(*args, **kwargs)

    monkeypatch.setattr(snapshot_module, "build_candidate_snapshot", tamper_then_build)
    with pytest.raises(RuntimeError, match="sealed snapshot content changed"):
        process_incremental(paths, batch, batch_id="gate5-sealed-tamper", base_snapshot=base_snapshot, publish=True)
    assert current_snapshot(paths.candidate_root) == "base-v1"


def test_crash_after_publish_before_state_commit_resumes_from_checkpoint(tmp_path, monkeypatch):
    paths, base_snapshot = _setup(tmp_path)
    batch = tmp_path / "crash.jsonl"
    _write_batch(batch, [_batch_row("3", content="合成新增正文3。", collected_at="2026-02-01T00:00:00+08:00")])
    real_publish = snapshot_module.publish_snapshot

    def publish_then_crash(root, snapshot_id):
        real_publish(root, snapshot_id)
        raise RuntimeError("simulated crash after publish before state commit")

    monkeypatch.setattr(snapshot_module, "publish_snapshot", publish_then_crash)
    with pytest.raises(RuntimeError, match="simulated crash"):
        process_incremental(paths, batch, batch_id="gate5-crash", base_snapshot=base_snapshot, publish=True)
    assert current_snapshot(paths.candidate_root) != "base-v1"

    monkeypatch.setattr(snapshot_module, "publish_snapshot", real_publish)
    recovered = process_incremental(paths, batch, batch_id="gate5-crash", base_snapshot=base_snapshot, publish=True)
    assert recovered["status"] == "published"
    assert recovered["merge_counters"]["new_message"] == 1
    assert verify_snapshot(paths.candidate_root, recovered["snapshot"]["current_snapshot_id"])["valid"] is True
    replay = process_incremental(paths, batch, batch_id="gate5-crash", publish=True)
    assert replay["status"] == "skipped"


def test_second_incremental_reuses_verified_base_without_full_hash(tmp_path, monkeypatch):
    paths, base_snapshot = _setup(tmp_path, file_count=1)
    first_batch = tmp_path / "first.jsonl"
    _write_batch(first_batch, [_batch_row("2", content="合成缓存验证新增2。", collected_at="2026-02-01T00:00:00+08:00")])
    first = process_incremental(paths, first_batch, batch_id="gate5-cache-first", base_snapshot=base_snapshot, publish=True)
    assert first["incremental_io"]["base_verification_mode"] == "full_hash"
    second_base = paths.release_root / "snapshots" / first["snapshot"]["current_snapshot_id"]
    original_hash = snapshot_module.sha256_file
    base_hash_calls = 0

    def counting_hash(path, *args, **kwargs):
        nonlocal base_hash_calls
        if Path(path).is_relative_to(second_base):
            base_hash_calls += 1
        return original_hash(path, *args, **kwargs)

    monkeypatch.setattr(snapshot_module, "sha256_file", counting_hash)
    second_batch = tmp_path / "second.jsonl"
    _write_batch(second_batch, [_batch_row("3", content="合成缓存验证新增3。", collected_at="2026-02-02T00:00:00+08:00")])
    second = process_incremental(paths, second_batch, batch_id="gate5-cache-second", publish=True)
    assert second["incremental_io"]["base_verification_mode"] == "metadata_cache"
    assert second["incremental_io"]["base_full_hash_verified_this_call"] is False
    assert second["incremental_io"]["part_index_built"] is False
    assert base_hash_calls == 0


def test_tampered_cached_base_forces_full_verification_and_fails(tmp_path):
    paths, base_snapshot = _setup(tmp_path, file_count=1)
    first_batch = tmp_path / "first.jsonl"
    _write_batch(first_batch, [_batch_row("2", content="合成篡改验证新增2。", collected_at="2026-02-01T00:00:00+08:00")])
    first = process_incremental(paths, first_batch, batch_id="gate5-tamper-first", base_snapshot=base_snapshot, publish=True)
    cached_base = paths.release_root / "snapshots" / first["snapshot"]["current_snapshot_id"]
    artifact = parquet_paths(cached_base / "datasets" / "current_message_index")[0]
    with artifact.open("r+b") as handle:
        first_byte = handle.read(1)
        handle.seek(0)
        handle.write(bytes([first_byte[0] ^ 0xFF]))
    second_batch = tmp_path / "second.jsonl"
    _write_batch(second_batch, [_batch_row("3", content="合成篡改验证新增3。", collected_at="2026-02-02T00:00:00+08:00")])
    with pytest.raises(SnapshotError, match="sha256 mismatch"):
        process_incremental(paths, second_batch, batch_id="gate5-tamper-second", publish=True)


def test_same_hash_batch_replay_after_state_loss_is_idempotent(tmp_path):
    paths, base_snapshot = _setup(tmp_path, file_count=1)
    batch = tmp_path / "state-loss.jsonl"
    _write_batch(batch, [_batch_row("2", content="状态丢失同哈希重放。", collected_at="2026-02-01T00:00:00+08:00")])
    result = process_incremental(paths, batch, batch_id="state-loss", base_snapshot=base_snapshot, publish=True)
    snapshot = paths.release_root / "snapshots" / result["snapshot"]["current_snapshot_id"]
    rebuild_incremental_state(paths, snapshot, preserve_processed_batches=False)
    before = pq.read_table(parquet_paths(snapshot / "datasets" / "standard_observations")).num_rows
    replay = process_incremental(paths, batch, batch_id="state-loss", base_snapshot=snapshot, publish=True)
    assert replay["status"] == "skipped"
    assert replay["reason"] == "batch already included in base snapshot lineage"
    assert pq.read_table(parquet_paths(snapshot / "datasets" / "standard_observations")).num_rows == before


def test_idempotent_skip_rejects_stale_state_binding(tmp_path):
    paths, base_snapshot = _setup(tmp_path, file_count=1)
    batch = tmp_path / "stale-skip.jsonl"
    _write_batch(batch, [_batch_row("2", content="陈旧状态幂等跳过。", collected_at="2026-02-01T00:00:00+08:00")])
    process_incremental(paths, batch, batch_id="stale-skip", base_snapshot=base_snapshot, publish=True)
    set_state_snapshot_id(paths, "stale-state")
    with pytest.raises(RuntimeError, match="state snapshot binding is stale"):
        process_incremental(paths, batch, batch_id="stale-skip", base_snapshot=base_snapshot, publish=True)
    rebuild_incremental_state(paths, base_snapshot)
    replay = process_incremental(paths, batch, batch_id="stale-skip", base_snapshot=base_snapshot, publish=True)
    assert replay["status"] == "skipped"


def test_batch_id_reuse_rejected_from_snapshot_lineage_without_state(tmp_path):
    paths, base_snapshot = _setup(tmp_path, file_count=1)
    batch = tmp_path / "lineage-reuse.jsonl"
    _write_batch(batch, [_batch_row("2", content="谱系原始批次。", collected_at="2026-02-01T00:00:00+08:00")])
    result = process_incremental(paths, batch, batch_id="lineage-reuse", base_snapshot=base_snapshot, publish=True)
    snapshot = paths.release_root / "snapshots" / result["snapshot"]["current_snapshot_id"]
    rebuild_incremental_state(paths, snapshot, preserve_processed_batches=False)
    _write_batch(batch, [_batch_row("2", content="谱系同ID不同哈希。", collected_at="2026-02-01T00:00:00+08:00")])
    with pytest.raises(ValueError, match="snapshot lineage with a different file hash"):
        process_incremental(paths, batch, batch_id="lineage-reuse", base_snapshot=snapshot, publish=True)
    assert current_snapshot(paths.release_root) == snapshot.name


def test_incremental_manifest_inherits_all_batch_sources(tmp_path):
    paths, base_snapshot = _setup(tmp_path, file_count=1)
    for number, batch_id in ((2, "trace-a"), (3, "trace-b")):
        batch = tmp_path / f"{batch_id}.jsonl"
        _write_batch(batch, [_batch_row(str(number), content=f"合成来源追踪{number}。", collected_at=f"2026-02-0{number - 1}T00:00:00+08:00")])
        result = process_incremental(paths, batch, batch_id=batch_id, base_snapshot=base_snapshot, publish=True)
        base_snapshot = paths.release_root / "snapshots" / result["snapshot"]["current_snapshot_id"]
    manifest = json.loads((base_snapshot / "manifest.json").read_text(encoding="utf-8"))
    sources = {source["source_file_id"]: source for source in manifest["incremental_sources"]}
    assert set(sources) == {"batch:trace-a", "batch:trace-b"}
    assert sources["batch:trace-a"]["records"] == 1
    assert sources["batch:trace-b"]["records"] == 1


def test_history_rebuild_does_not_skip_discarded_incremental_batch(tmp_path):
    paths, base_snapshot = _setup(tmp_path, file_count=1)
    batch = tmp_path / "discarded.jsonl"
    _write_batch(batch, [_batch_row("2", content="新base应丢弃的旧增量。", collected_at="2026-02-01T00:00:00+08:00")])
    process_incremental(paths, batch, batch_id="discarded-batch", base_snapshot=base_snapshot, publish=True)
    shutil.rmtree(paths.candidate_root / "staging" / "discarded-batch")
    output = paths.candidate_root / "staging" / "new-base"
    process_history(paths, batch_id="new-base", output_dir=output, workers=1)
    snapshot = build_candidate_snapshot(input_dir=output, output_root=paths.release_root, snapshot_id="new-base-v1")
    publish_snapshot(paths.release_root, snapshot["snapshot_id"])
    set_state_snapshot_id(paths, snapshot["snapshot_id"])
    replay = process_incremental(paths, batch, batch_id="discarded-batch", publish=True)
    assert replay["status"] == "published"
    assert replay["merge_counters"].get("new_message") == 1


def test_snapshot_lineage_is_portable_after_relocation(tmp_path):
    paths, base_snapshot = _setup(tmp_path, file_count=1)
    batch = tmp_path / "portable.jsonl"
    _write_batch(batch, [_batch_row("2", content="可迁移谱系。", collected_at="2026-02-01T00:00:00+08:00")])
    result = process_incremental(paths, batch, batch_id="portable", base_snapshot=base_snapshot, publish=True)
    snapshot = paths.release_root / "snapshots" / result["snapshot"]["current_snapshot_id"]
    manifest = json.loads((snapshot / "manifest.json").read_text(encoding="utf-8"))
    assert manifest["base_snapshot"] == base_snapshot.name
    relocated = tmp_path / "relocated"
    shutil.copytree(paths.release_root, relocated / "phase2_candidate")
    moved_paths = Phase2Paths(project_root=PROJECT, warehouse=relocated, evidence=tmp_path / "evidence",
                              phase1_warehouse=paths.phase1_warehouse, config=CONFIG)
    moved_snapshot = moved_paths.release_root / "snapshots" / snapshot.name
    assert processing._batch_lineage_status(moved_paths, moved_snapshot, "portable", result["file_sha256"]) == "included"


def test_rollback_prunes_only_batches_after_target_snapshot(tmp_path):
    paths, base_snapshot = _setup(tmp_path, file_count=1)
    batch_a = tmp_path / "a.jsonl"
    batch_b = tmp_path / "b.jsonl"
    _write_batch(batch_a, [_batch_row("2", content="合成回滚谱系A。", collected_at="2026-02-01T00:00:00+08:00")])
    _write_batch(batch_b, [_batch_row("3", content="合成回滚谱系B。", collected_at="2026-02-02T00:00:00+08:00")])
    result_a = process_incremental(paths, batch_a, batch_id="gate5-lineage-a", base_snapshot=base_snapshot, publish=True)
    snapshot_a = paths.release_root / "snapshots" / result_a["snapshot"]["current_snapshot_id"]
    process_incremental(paths, batch_b, batch_id="gate5-lineage-b", publish=True)
    rollback_snapshot(paths.candidate_root, snapshot_a.name)
    rebuild_incremental_state(paths, snapshot_a)
    pruned = prune_processed_batches_to_snapshot(paths, snapshot_a)
    assert pruned["kept_batch_ids"] == ["gate5-lineage-a"]
    assert pruned["pruned_batch_ids"] == ["gate5-lineage-b"]
    replay_a = process_incremental(paths, batch_a, batch_id="gate5-lineage-a", publish=True)
    assert replay_a["status"] == "skipped"
    assert _state_snapshot_id(paths) == snapshot_a.name
    replay_b = process_incremental(paths, batch_b, batch_id="gate5-lineage-b", publish=True)
    assert replay_b["status"] == "published"
    assert _state_snapshot_id(paths) == current_snapshot(paths.candidate_root)


def test_all_rejected_classification_clears_stale_output(tmp_path):
    paths, base_snapshot = _setup(tmp_path, file_count=1)
    output = tmp_path / "classification.parquet"
    pq.write_table(pa.table({"message_id": ["stale"], "topic_l1_id": ["stale"]}), output)
    current = pq.read_table(parquet_paths(base_snapshot / "datasets" / "current_message_index")[0]).to_pylist()[0]
    row = {"message_id": current["message_id"], "content_hash": "stale", "topic_l1_id": "c01_housing",
           "topic_l2_id": None, "classification_status": "classified", "confidence": 0.8,
           "model_version": "synthetic", "taxonomy_version": "synthetic",
           "classified_at": "2025-01-01T00:00:00+00:00", "raw_content": "不得泄漏的原始文本"}
    input_path = tmp_path / "classification.jsonl"
    _write_batch(input_path, [row])
    rejected = _strict_import(paths, input_path, base_snapshot, output)
    assert rejected["accepted_rows"] == 0
    assert pq.read_table(output).num_rows == 0
    assert pq.ParquetFile(output).schema_arrow.names == list(contracts_module.CLASSIFICATION_OUTPUT_FIELDS)
    assert "raw_content" not in pq.ParquetFile(output).schema_arrow.names
    assert json.loads(output.with_suffix(".rejected.json").read_text(encoding="utf-8"))["count"] == 1


def test_classification_import_enforces_cache_identity_and_persists_it(tmp_path):
    paths, base_snapshot = _setup(tmp_path, file_count=1)
    output = tmp_path / "classification.parquet"
    current = pq.read_table(parquet_paths(base_snapshot / "datasets" / "current_message_index")[0]).to_pylist()[0]
    context = {
        "privacy_version": "privacy-v2", "schema_version": "classification-overlay-v1",
        "cleaning_version": "cleaning-v2",
    }
    identity = {"message_id": current["message_id"], "source_content_hash": current["content_hash"],
                "classification_input_hash": "b" * 64}
    identity_path = tmp_path / "cache-identity.jsonl"
    identity_path.write_text(json.dumps(identity) + "\n", encoding="utf-8")
    row = {"message_id": current["message_id"], "content_hash": current["content_hash"],
           "topic_l1_id": "c01_housing", "topic_l2_id": None, "classification_status": "classified",
           "confidence": 0.8, "model_version": "synthetic", "taxonomy_version": "synthetic",
           "classified_at": "2026-12-01T00:00:00+00:00", **context,
           "source_content_hash": identity["source_content_hash"],
           "classification_input_hash": identity["classification_input_hash"]}
    input_path = tmp_path / "classification.jsonl"
    _write_batch(input_path, [row])
    accepted = import_classification_results(paths, input_path, base_snapshot, output,
                                              expected_cache_context=context,
                                              cache_identity_source=identity_path)
    assert accepted["accepted_rows"] == 1
    persisted = pq.read_table(output).to_pylist()[0]
    assert all(persisted[field] == value for field, value in identity.items() if field != "message_id")
    _write_batch(input_path, [{key: value for key, value in row.items() if key != "privacy_version"}])
    rejected = import_classification_results(paths, input_path, base_snapshot, output,
                                              expected_cache_context=context,
                                              cache_identity_source=identity_path)
    assert rejected["accepted_rows"] == 0
    assert pq.read_table(output).num_rows == 0
    assert json.loads(output.with_suffix(".rejected.json").read_text(encoding="utf-8"))["count"] == 1

    with pytest.raises(ValueError, match="strict classification import requires"):
        import_classification_results(paths, input_path, base_snapshot, output)
    _write_batch(input_path, [row])
    identity_path.write_text("", encoding="utf-8")
    missing_identity = import_classification_results(paths, input_path, base_snapshot, output,
                                                      expected_cache_context=context,
                                                      cache_identity_source=identity_path)
    assert missing_identity["accepted_rows"] == 0
    assert missing_identity["validation"]["error_counts"]["MISSING_CACHE_IDENTITY"] == 1

    with pytest.raises(ValueError, match="cache_identity_source"):
        import_classification_results(paths, input_path, base_snapshot, output,
                                      cache_identity_source=None)
    with pytest.raises(ValueError, match="privacy, schema, and cleaning"):
        import_classification_results(paths, input_path, base_snapshot, output,
                                      cache_identity_source=identity_path)


def test_classification_cli_requires_and_forwards_cache_identity_source(tmp_path, monkeypatch):
    from scripts import data_cli

    with pytest.raises(SystemExit) as error:
        data_cli._parser().parse_args([
            "import-classification-results", "--input", "rows.jsonl",
            "--snapshot", "snapshot", "--output", "output.parquet",
        ])
    assert error.value.code == 2
    source = tmp_path / "identity.jsonl"
    args = data_cli._parser().parse_args([
        "import-classification-results", "--input", "rows.jsonl",
        "--snapshot", "snapshot", "--output", "output.parquet",
        "--cache-identity-source", str(source),
        "--privacy-version", "privacy-v2", "--schema-version", "overlay-v1",
        "--cleaning-version", "cleaning-v2",
    ])
    calls = []
    monkeypatch.setattr(processing, "import_classification_results",
                        lambda *values, **kwargs: calls.append((values, kwargs)) or {"status": "ok"})
    data_cli._run(None, args)
    assert calls[0][1]["cache_identity_source"] == source
    assert calls[0][1]["expected_cache_context"] == {
        "privacy_version": "privacy-v2", "schema_version": "overlay-v1", "cleaning_version": "cleaning-v2",
    }


def test_empty_classification_export_replaces_stale_output(tmp_path):
    paths, _ = _setup(tmp_path, file_count=1)
    empty_snapshot = tmp_path / "empty-snapshot"
    source = empty_snapshot / "datasets" / "classification_input" / "part-00000.parquet"
    source.parent.mkdir(parents=True)
    pq.write_table(pa.Table.from_pylist([], schema=processing._dataset_schema("classification_input")), source)
    output = tmp_path / "export.parquet"
    pq.write_table(pa.table({"message_id": ["stale"]}), output)
    result = export_classification_input(empty_snapshot, output)
    assert result["rows"] == 0
    assert pq.read_table(output).num_rows == 0


def test_formal_benchmark_is_read_only_and_cleans_slim(tmp_path):
    state = tmp_path / "formal.sqlite"
    connection = sqlite3.connect(state)
    connection.execute("CREATE TABLE current_message (identity_key TEXT PRIMARY KEY, message_id TEXT, observation_id TEXT, "
                       "source_file_id TEXT, source_order INTEGER, source_rank INTEGER, version_no INTEGER, "
                       "content_hash TEXT, collected_at TEXT, field_state_json TEXT)")
    for index in range(3):
        connection.execute("INSERT INTO current_message VALUES (?,?,?,?,?,?,?,?,?,?)",
                           (f"id-{index}", f"msg-{index}", f"obs-{index}", "source", index, index, 1,
                            f"hash-{index}", "2026-01-01T00:00:00+00:00", "{}"))
    connection.commit()
    connection.close()
    before = state.read_bytes()
    output = tmp_path / "formal-output"
    work = output / "formal-work"
    args = stress_module._parser().parse_args([
        "--formal-state-benchmark", "--formal-state-path", str(state), "--formal-sample-rows", "3",
        "--formal-total-rows", "30", "--output-dir", str(output), "--formal-work-root", str(work),
    ])
    result = stress_module.run_formal_state_benchmark(args)
    assert result["identity_match"]["passed"] is True
    assert result["safety"]["formal_state_unchanged"] is True
    assert result["safety"]["formal_state_before"]["sha256"] == result["safety"]["formal_state_after"]["sha256"]
    assert state.read_bytes() == before
    assert not work.exists()


def test_cli_returns_nonzero_when_any_stage_failed(monkeypatch):
    monkeypatch.setattr(stress_module, "run", lambda args: {
        "benchmark_rows": 1, "failed_stages": [{"stage_rows": 1000, "reason": "failed"}],
        "scenarios_passed": 18, "scenarios_total": 18, "faults_passed": True, "concurrent_passed": True,
    })
    assert stress_module.main([]) == 2


def test_deadline_gate_is_explicit_and_blocks_after_cutoff(tmp_path):
    """The deadline must be injectable, and must still fire for production runs."""
    ist = dt.timezone(dt.timedelta(hours=8))
    before = dt.datetime(2026, 12, 2, 7, 29, 59, tzinfo=ist)
    at = dt.datetime(2026, 12, 2, 7, 30, 0, tzinfo=ist)
    after = dt.datetime(2026, 12, 2, 7, 31, 0, tzinfo=ist)

    assert stress_module._before_deadline(before) is True
    assert stress_module._before_deadline(at) is False
    assert stress_module._before_deadline(after) is False


def test_new_execution_deadline_is_forwarded_to_stage_child(tmp_path, monkeypatch):
    deadline = dt.datetime.now(dt.timezone.utc) + dt.timedelta(hours=1)
    monkeypatch.setattr(stress_module, "DEADLINE", deadline)
    monkeypatch.setattr(stress_module, "_before_deadline", lambda: True)
    monkeypatch.setattr(stress_module, "_guard_resources", lambda *args, **kwargs: {})
    commands = []

    def capture(command, **kwargs):
        commands.append((command, kwargs))
        raise RuntimeError("stop after child command capture")

    monkeypatch.setattr(stress_module.subprocess, "run", capture)
    args = stress_module._parser().parse_args([
        "--stages", "1000", "--output-dir", str(tmp_path / "output"),
        "--work-root", str(tmp_path / "work"),
    ])
    with pytest.raises(RuntimeError, match="no stage completed"):
        stress_module.run(args)
    command, kwargs = commands[0]
    assert "-s" in command and "-X" in command and "utf8" in command
    assert command[command.index("--deadline") + 1] == deadline.isoformat()
    assert kwargs["timeout"] > 0
    assert kwargs["encoding"] == "utf-8"


def test_cli_execution_window_overrides_historical_deadline(monkeypatch):
    monkeypatch.setattr(stress_module, "run", lambda args: {
        "benchmark_rows": 1, "failed_stages": [], "scenarios_passed": 18,
        "scenarios_total": 18, "faults_passed": True, "concurrent_passed": True,
    })
    assert stress_module.main(["--deadline", "2026-12-02T13:59:39Z"]) == 0
    assert stress_module.DEADLINE.astimezone(dt.timezone.utc) == dt.datetime(2026, 12, 2, 13, 59, 39, tzinfo=dt.timezone.utc)


def test_incremental_stage_child_uses_cli_work_root_and_combined_peak(tmp_path, monkeypatch, capsys):
    work_root = tmp_path / "work"
    captured = {}

    def build(mode, rows, root, real_source):
        captured.update({"mode": mode, "rows": rows, "root": root})
        return {"base_peak_memory_bytes": 10}

    monkeypatch.setattr(stress_module, "_build_stage", build)
    monkeypatch.setattr(stress_module, "_run_stage_incremental", lambda stage, batch: {"peak_memory_bytes": 20})
    assert stress_module.main([
        "--child-operation", "incremental-stage", "--mode", "synthetic", "--stages", "1000",
        "--work-root", str(work_root), "--max-batch-rows", "100",
    ]) == 0
    result = json.loads(capsys.readouterr().out)
    assert captured == {"mode": "synthetic", "rows": 1000, "root": work_root.resolve()}
    assert result["peak_memory_bytes"] == 20


def test_no_completed_stage_preserves_failure_evidence(tmp_path, monkeypatch):
    output = tmp_path / "failure-output"
    work = tmp_path / "failure-work"
    args = stress_module._parser().parse_args([
        "--mode", "synthetic", "--stages", "1000", "--output-dir", str(output), "--work-root", str(work),
    ])
    def fail_guard(_root):
        raise RuntimeError("simulated stage failure")
    monkeypatch.setattr(stress_module, "_guard_resources", fail_guard)
    with pytest.raises(RuntimeError, match="no stage completed"):
        stress_module.run(args)
    failure = json.loads((output / "stage_failure.json").read_text(encoding="utf-8"))
    assert "simulated stage failure" in failure["failed_stages"][0]["reason"]


@pytest.mark.parametrize("dataset,check,mode", [
    ("standard_observations", "DUP_STANDARD_PK", "duplicate_pk"),
    ("history_versions", "DUP_HISTORY_PK", "duplicate_pk"),
    ("standard_observations", "STANDARD_MULTI_CURRENT", "multi_current"),
])
def test_duplicate_standard_or_history_primary_key_fails(tmp_path, dataset, check, mode):
    paths, _ = _setup(tmp_path, file_count=1)
    tampered = tmp_path / "tampered-staging"
    shutil.copytree(paths.candidate_root / "staging" / "base", tampered)
    part = parquet_paths(tampered / dataset)[0]
    table = pq.read_table(part)
    rows = table.to_pylist()
    duplicate = dict(rows[0])
    if mode == "multi_current":
        duplicate["source_observation_id"] = "obs-duplicate-current"
    pq.write_table(pa.Table.from_pylist(rows + [duplicate], schema=table.schema), part)
    snapshot = build_candidate_snapshot(input_dir=tampered, output_root=paths.release_root, snapshot_id="tampered-v1")
    result = validate_snapshot(snapshot["snapshot_dir"], paths.phase1_warehouse, paths.evidence,
                               project_root=PROJECT)
    assert result["checks"][check]["status"] == "FAIL"


def test_classification_output_cannot_overwrite_snapshot(tmp_path):
    paths, base_snapshot = _setup(tmp_path, file_count=1)
    current = parquet_paths(base_snapshot / "datasets" / "current_message_index")[0]
    before = hashlib.sha256(current.read_bytes()).hexdigest()
    with pytest.raises(ValueError, match="protected data"):
        export_classification_input(base_snapshot, current, paths=paths)
    classification = parquet_paths(base_snapshot / "datasets" / "classification_input")[0]
    input_path = tmp_path / "classification.jsonl"
    input_path.write_text("", encoding="utf-8")
    with pytest.raises(ValueError, match="protected data"):
        import_classification_results(paths, input_path, base_snapshot, classification)
    assert hashlib.sha256(current.read_bytes()).hexdigest() == before


def test_classification_reader_lock_excludes_writer_and_reads_consistent_pair(tmp_path):
    output = tmp_path / "reader-pair.parquet"
    pq.write_table(pa.table({"message_id": ["m1"]}), output)
    output.with_suffix(".rejected.json").write_text('{"rejected":[],"count":0}', encoding="utf-8")
    with processing.classification_output_pair_lock(output, timeout=1):
        with pytest.raises(TimeoutError):
            with processing.classification_output_pair_lock(output, timeout=0.05):
                pass
    with processing.classification_output_pair_lock(output, timeout=1):
        assert pq.ParquetFile(output).metadata.num_rows == 1
        assert json.loads(output.with_suffix(".rejected.json").read_text(encoding="utf-8"))["count"] == 0


def test_classification_pair_lock_timeout_preserves_error(tmp_path):
    output = tmp_path / "pair.parquet"
    with processing._classification_pair_lock(output, timeout=0.05):
        with pytest.raises(TimeoutError, match="timed out locking"):
            with processing._classification_pair_lock(output, timeout=0.05):
                pass


def test_classification_validation_uses_bounded_current_index(tmp_path, monkeypatch):
    current = tmp_path / "current.parquet"
    rows = [{"message_id": f"m{index}", "content_hash": f"h{index}", "version_no": 1,
             "raw_content": "x" * 1000} for index in range(10_000)]
    pq.write_table(pa.Table.from_pylist(rows), current)

    def forbidden_full_read(*args, **kwargs):
        raise AssertionError("current index must not be materialized through _read_batch")

    monkeypatch.setattr(contracts_module, "_read_batch", forbidden_full_read)
    index = contracts_module._load_current_index(current)
    try:
        assert isinstance(index, contracts_module._DiskCurrentIndex)
        assert index.get("m9999")["content_hash"] == "h9999"
        assert "raw_content" not in index.get("m9999")
    finally:
        index.close()


def test_classification_validation_bounds_seen_and_errors(tmp_path):
    rows = [{"message_id": "same", "content_hash": "bad"} for _ in range(1_100)]
    result = contracts_module.validate_classification_results(rows, {"same": {"content_hash": "good", "version_no": 1}})
    assert result["duplicates"] == 1_099
    assert len(result["errors"]) == 1_000
    assert result["errors_truncated"] is True
    assert result["error_counts"]["DUPLICATE_MESSAGE_ID"] == 1_099
    assert result["rejected_row_count"] == 1_100


def test_classification_import_streams_large_input(tmp_path, monkeypatch):
    paths, _ = _setup(tmp_path, file_count=1)
    snapshot = tmp_path / "stream-snapshot"
    current_dir = snapshot / "datasets" / "current_message_index"
    current_dir.mkdir(parents=True)
    current_rows = [{"message_id": f"m{index}", "content_hash": f"h{index}", "version_no": 1} for index in range(6_000)]
    pq.write_table(pa.Table.from_pylist(current_rows), current_dir / "part.parquet")
    classified_at = dt.datetime.now(dt.timezone.utc).isoformat()
    input_path = tmp_path / "large-classification.jsonl"
    with input_path.open("w", encoding="utf-8") as handle:
        for index in range(6_000):
            row = {"message_id": f"m{index}", "content_hash": f"h{index}", "topic_l1_id": "c01_housing",
                   "topic_l2_id": None, "classification_status": "classified", "confidence": 0.8,
                   "model_version": "synthetic", "taxonomy_version": "synthetic", "classified_at": classified_at}
            handle.write(json.dumps(row) + "\n")

    def forbidden_full_read(*args, **kwargs):
        raise AssertionError("classification input must stream")

    monkeypatch.setattr(contracts_module, "_read_batch", forbidden_full_read)
    output = tmp_path / "large-output.parquet"
    result = _strict_import(paths, input_path, snapshot, output)
    assert result["accepted_rows"] == 6_000
    assert pq.ParquetFile(output).metadata.num_rows == 6_000
    assert not list(tmp_path.glob("large-output.parquet.*.tmp"))


def test_cross_process_classification_import_serializes_output_pair(tmp_path):
    paths, base_snapshot = _setup(tmp_path, file_count=1)
    current = pq.read_table(parquet_paths(base_snapshot / "datasets" / "current_message_index")[0]).to_pylist()[0]
    base_row = {"message_id": current["message_id"], "topic_l1_id": "c01_housing", "topic_l2_id": None,
                "classification_status": "classified", "confidence": 0.8, "model_version": "synthetic",
                "taxonomy_version": "synthetic", "classified_at": dt.datetime.now(dt.timezone.utc).isoformat()}
    accepted = tmp_path / "accepted.jsonl"
    rejected = tmp_path / "rejected.jsonl"
    _write_batch(accepted, [dict(base_row, content_hash=current["content_hash"])])
    _write_batch(rejected, [dict(base_row, content_hash="stale")])
    context = multiprocessing.get_context("spawn")
    barrier = context.Barrier(2)
    queue = context.Queue()
    processes = [context.Process(target=_classification_import_worker,
                                 args=(paths, accepted, base_snapshot, tmp_path / "pair-output.parquet", barrier, queue)),
                 context.Process(target=_classification_import_worker,
                                 args=(paths, rejected, base_snapshot, tmp_path / "pair-output.parquet", barrier, queue))]
    for process in processes:
        process.start()
    for process in processes:
        process.join(30)
    assert all(process.exitcode == 0 for process in processes)
    assert sorted(queue.get(timeout=5) for _ in processes) == ["ok", "ok"]
    accepted_rows = pq.ParquetFile(tmp_path / "pair-output.parquet").metadata.num_rows
    rejected_count = json.loads((tmp_path / "pair-output.rejected.json").read_text(encoding="utf-8"))["count"]
    assert (accepted_rows, rejected_count) in {(1, 0), (0, 1)}


def test_concurrent_classification_exports_do_not_share_temp(tmp_path):
    _, base_snapshot = _setup(tmp_path, file_count=1)
    output = tmp_path / "concurrent-export.parquet"
    with concurrent.futures.ThreadPoolExecutor(max_workers=2) as executor:
        results = list(executor.map(lambda _: export_classification_input(base_snapshot, output), range(2)))
    assert all(result["rows"] == 1 for result in results)
    assert pq.read_table(output).num_rows == 1
    assert not list(tmp_path.glob("concurrent-export.parquet.*.tmp"))


def test_staged_old_base_cannot_regress_shared_state_after_another_writer(tmp_path):
    paths, base_snapshot = _setup(tmp_path, file_count=1)
    first = tmp_path / "first.jsonl"
    _write_batch(first, [_batch_row("2", content="合成并发新增2。", collected_at="2026-02-01T00:00:00+08:00")])
    process_incremental(paths, first, batch_id="gate5-writer-one", base_snapshot=base_snapshot, publish=True)
    pointer = current_snapshot(paths.candidate_root)
    state = _state_snapshot_id(paths)

    stale = tmp_path / "stale.jsonl"
    _write_batch(stale, [_batch_row("3", content="合成旧base暂存3。", collected_at="2026-02-01T00:00:00+08:00")])
    with pytest.raises(RuntimeError, match="concurrent writer conflict"):
        process_incremental(paths, stale, batch_id="gate5-stale-staged", base_snapshot=base_snapshot, publish=False)
    assert current_snapshot(paths.candidate_root) == pointer
    assert _state_snapshot_id(paths) == state


def test_publish_failure_preserves_state_and_retry_recovers(tmp_path, monkeypatch):
    paths, base_snapshot = _setup(tmp_path)
    batch = tmp_path / "publish-failure.jsonl"
    _write_batch(batch, [_batch_row("4", content="合成新增正文4。", collected_at="2026-02-01T00:00:00+08:00")])
    real_publish = snapshot_module.publish_snapshot

    def fail_publish(root, snapshot_id):
        raise OSError("simulated publish failure")

    monkeypatch.setattr(snapshot_module, "publish_snapshot", fail_publish)
    with pytest.raises(OSError, match="simulated publish failure"):
        process_incremental(paths, batch, batch_id="gate5-publish-failure", base_snapshot=base_snapshot, publish=True)
    assert current_snapshot(paths.candidate_root) == "base-v1"

    monkeypatch.setattr(snapshot_module, "publish_snapshot", real_publish)
    recovered = process_incremental(paths, batch, batch_id="gate5-publish-failure", base_snapshot=base_snapshot, publish=True)
    assert recovered["status"] == "published"
    assert recovered["output"]["current_message_index"] == 3
