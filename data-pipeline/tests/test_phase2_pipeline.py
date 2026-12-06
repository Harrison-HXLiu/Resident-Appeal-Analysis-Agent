from __future__ import annotations

import datetime as dt
import hashlib
import json
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq

from national_agent.phase2.processing import (
    export_classification_input,
    import_classification_results,
    process_history,
    process_incremental,
)
from national_agent.phase2.runtime import Phase2Paths, parquet_paths
from national_agent.phase2.snapshot import build_candidate_snapshot, publish_snapshot, rollback_snapshot, verify_snapshot

PROJECT = Path(__file__).resolve().parents[1]
CONFIG = PROJECT / "configs" / "rads_v1.json"


def _base_row(number: int) -> dict:
    link = f"https://example.invalid/letters/{number}"
    identity = hashlib.sha256(("link|" + link).encode("utf-8")).hexdigest()
    message_id = "msg_" + hashlib.sha256(("message|" + identity).encode("utf-8")).hexdigest()[:32]
    return {
        "record_id": "rec_" + hashlib.sha256(("record|" + identity).encode("utf-8")).hexdigest()[:32], "message_id": message_id,
        "source_observation_id": f"obs-{number}", "source_file_id": "sf-base",
        "source_file_path": "synthetic/base.parquet", "source_file_sha256": "a" * 64,
        "source_role": "crawler_data", "source_rank": 30, "source_order": number,
        "source_schema": "synthetic", "source_sheet": None, "source_row": number,
        "source_line": None, "source_json_pointer": None, "source_pointer": f"row:{number}",
        "platform_key": "synthetic-platform", "platform_name": "synthetic-platform",
        "source_city_code": "city-synthetic", "source_city_name": "合成市",
        "source_province_name": "合成省", "city_confidence": "provided",
        "platform_confidence": "provided", "record_city_name": None,
        "record_province_name": None, "record_district_name": None,
        "message_date": dt.date(2026, 1, 2), "reply_date": None,
        "message_datetime": None, "reply_datetime": None,
        "message_date_status": "valid", "reply_date_status": "missing",
        "message_date_precision": "date", "reply_date_precision": "missing",
        "message_time_raw": "2026-01-02", "reply_time_raw": None,
        "title": f"合成标题{number}", "body": f"合成正文{number}，联系电话13800138000。",
        "reply_body": None, "department": "合成部门", "department_raw": "合成部门",
        "raw_category": "合成咨询", "platform_message_id": str(number),
        "original_link": link,
        "original_link_raw": link,
        "raw_hash": "b" * 64, "content_hash": f"content-{number}",
        "identity_key": identity, "identity_key_type": "original_link",
        "version_no": 1, "dedupe_reason": "first_observation",
        "duplicate_of_observation_id": None, "is_current": True,
        "mapping_version": "mapping-v0.2", "pipeline_version": "phase1-v0.5",
        "quality_flags": [], "pii_flags": [],
    }


def _batch_row(external_id: str, *, content: str, collected_at: str, reply: str | None = None) -> dict:
    return {
        "source_id": "synthetic-platform", "platform_id": "synthetic-platform",
        "external_id": external_id, "source_url": f"https://example.invalid/letters/{external_id}",
        "province": "合成省", "city": "合成市", "city_code": "000000",
        "post_date": "2026-01-02", "title": f"合成标题{external_id}", "content": content,
        "reply_date": "2026-01-03" if reply else None, "reply": reply,
        "dept": "合成部门", "ctype_raw": "合成咨询", "collected_at": collected_at,
        "batch_id": "demo-batch", "coverage": "complete", "status": "success",
        "count": 1, "synthetic": True,
    }


def _write_batch(path: Path, rows: list[dict]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8", newline="\n") as handle:
        for row in rows:
            row["count"] = len(rows)
            handle.write(json.dumps(row, ensure_ascii=False) + "\n")


def _setup(tmp_path: Path) -> tuple[Phase2Paths, Path]:
    phase1 = tmp_path / "phase1"
    (phase1 / "silver" / "messages").mkdir(parents=True)
    pq.write_table(pa.Table.from_pylist([_base_row(1), _base_row(2)]), phase1 / "silver" / "messages" / "base.parquet")
    warehouse = tmp_path / "warehouse"
    evidence = tmp_path / "evidence"
    paths = Phase2Paths(project_root=PROJECT, warehouse=warehouse, evidence=evidence,
                        phase1_warehouse=phase1, config=CONFIG)
    paths.state_dir.mkdir(parents=True)
    manifest = process_history(paths, batch_id="base", output_dir=warehouse / "phase2_candidate" / "staging" / "base", workers=1)
    assert manifest["output"]["current_message_index"] == 2
    standard_row = pq.read_table(parquet_paths(warehouse / "phase2_candidate" / "staging" / "base" / "standard_observations")[0]).to_pylist()[0]
    assert standard_row["department_masked"] == "合成部门"
    assert "phone" in standard_row["pii_flags"]
    assert "dept" not in pq.read_table(parquet_paths(warehouse / "phase2_candidate" / "staging" / "base" / "current_message_index")[0]).column_names
    snapshot = build_candidate_snapshot(input_dir=warehouse / "phase2_candidate" / "staging" / "base",
                                        output_root=warehouse / "phase2_candidate", snapshot_id="base-v1")
    publish_snapshot(warehouse / "phase2_candidate", "base-v1")
    return paths, Path(snapshot["snapshot_dir"])


def test_incremental_update_new_conflict_replay_and_rollback(tmp_path: Path) -> None:
    paths, base_snapshot = _setup(tmp_path)
    batch1 = tmp_path / "batch1.jsonl"
    _write_batch(batch1, [
        _batch_row("1", content="合成正文1已补充，联系电话13800138000。", collected_at="2026-02-01T00:00:00+08:00", reply="合成回复"),
        _batch_row("3", content="合成新增正文3。", collected_at="2026-02-01T00:00:00+08:00"),
    ])
    result1 = process_incremental(paths, batch1, batch_id="batch-1", base_snapshot=base_snapshot, publish=True)
    assert result1["status"] == "published"
    assert result1["merge_counters"]["accepted_update"] == 1
    assert result1["merge_counters"]["new_message"] == 1
    assert result1["output"]["current_message_index"] == 3
    assert result1["output"]["standard_observations"] == 4
    assert verify_snapshot(paths.candidate_root, result1["snapshot"]["current_snapshot_id"])["valid"] is True

    replay = process_incremental(paths, batch1, batch_id="batch-1", publish=True)
    assert replay["status"] == "skipped"

    batch2 = tmp_path / "batch2.jsonl"
    _write_batch(batch2, [_batch_row("1", content="无法确定最新版本的合成冲突正文。", collected_at="2026-02-01T00:00:00+08:00")])
    result2 = process_incremental(paths, batch2, batch_id="batch-2", publish=True)
    assert result2["merge_counters"]["candidate_conflict"] == 1
    assert result2["unresolved_conflict_count"] == 1
    assert json.loads(Path(result2["conflicts_path"]).read_text(encoding="utf-8"))["conflicts"][0]["auto_merged"] is False
    assert result2["output"]["current_message_index"] == 3

    rollback_snapshot(paths.candidate_root, "base-v1")
    pointer = (paths.candidate_root / "CURRENT").read_text(encoding="utf-8").strip()
    assert pointer == "snapshots/base-v1"
    assert verify_snapshot(paths.candidate_root, "base-v1")["datasets"]["current_message_index"]["rows"] == 2

    batch3 = tmp_path / "batch3.jsonl"
    _write_batch(batch3, [_batch_row("4", content="回滚后新增的合成正文4。", collected_at="2026-03-01T00:00:00+08:00")])
    result3 = process_incremental(paths, batch3, batch_id="batch-3", publish=True)
    assert result3["status"] == "published"
    assert result3["output"]["current_message_index"] == 3
    assert result3["output"]["standard_observations"] == 3


def test_classification_export_and_writeback_are_masked_and_validated(tmp_path: Path) -> None:
    paths, base_snapshot = _setup(tmp_path)
    export = tmp_path / "classification_input.parquet"
    result = export_classification_input(base_snapshot, export)
    assert result["rows"] == 2
    table = pq.read_table(export)
    assert "content_masked" in table.column_names
    assert not ({"title", "content", "reply", "body", "reply_body"} & set(table.column_names))
    assert "13800138000" not in table.column("content_masked").to_pylist()[0]

    current = pq.read_table(parquet_paths(base_snapshot / "datasets" / "current_message_index")[0]).to_pylist()[0]
    classification = {
        "message_id": current["message_id"], "content_hash": current["content_hash"],
        "topic_l1_id": "c01_housing", "topic_l2_id": None, "classification_status": "classified",
        "confidence": 0.8, "model_version": "synthetic-model",
        "taxonomy_version": "synthetic-taxonomy", "classified_at": dt.datetime.now(dt.timezone.utc).isoformat(),
    }
    context = {"privacy_version": "privacy-v2", "schema_version": "classification-overlay-v1",
               "cleaning_version": "cleaning-v2"}
    classification.update(context)
    classification.update(source_content_hash=current["content_hash"], classification_input_hash="b" * 64)
    input_path = tmp_path / "classification_result.jsonl"
    input_path.write_text(json.dumps(classification, ensure_ascii=False) + "\n", encoding="utf-8")
    identity_path = tmp_path / "classification_identity.jsonl"
    identity_path.write_text(json.dumps({
        "message_id": current["message_id"], "source_content_hash": current["content_hash"],
        "classification_input_hash": "b" * 64,
    }) + "\n", encoding="utf-8")
    output = tmp_path / "classification_result.parquet"
    imported = import_classification_results(
        paths, input_path, base_snapshot, output,
        expected_cache_context=context, cache_identity_source=identity_path,
    )
    assert imported["accepted_rows"] == 1
    assert imported["rejected_rows"] == 0
    assert pq.read_table(output).num_rows == 1
