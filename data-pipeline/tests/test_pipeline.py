from __future__ import annotations

import csv
import datetime as dt
import hashlib
import json
import sys
from pathlib import Path

import pyarrow.parquet as pq
import pytest
from openpyxl import Workbook

SRC = Path(__file__).resolve().parents[1] / "src"
if str(SRC) not in sys.path:
    sys.path.insert(0, str(SRC))

from national_agent.pipeline.dedupe import DedupeFinalizer  # noqa: E402
from national_agent.pipeline.engine import PipelineRunner, _identity_fields  # noqa: E402
from national_agent.pipeline.normalization import clean_text, is_stable_link, normalize_link, normalize_record, parse_temporal  # noqa: E402
from national_agent.pipeline.readers import MappingContext, iter_jsonl, iter_xlsx  # noqa: E402
from national_agent.pipeline.schema import REQUIRED_SILVER_FIELDS, validate_silver_schema  # noqa: E402
from national_agent.registries.common import city_code_for, city_level_for, normalize_city, province_key  # noqa: E402


def _write_csv(path: Path, fieldnames: list[str], rows: list[dict]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8-sig", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=fieldnames)
        writer.writeheader()
        writer.writerows(rows)


def _phase0_fixture(root: Path, files: list[dict]) -> Path:
    phase0 = root / "_phase0_audit"
    inventories = phase0 / "inventories"
    inventories.mkdir(parents=True)
    header = ["编号", "留言时间", "回复时间", "留言类型", "留言标题", "留言内容", "回复部门", "回复内容"]
    aliases = {
        "编号": "message_id",
        "留言时间": "message_time",
        "回复时间": "reply_time",
        "留言类型": "category",
        "留言标题": "title",
        "留言内容": "body",
        "回复部门": "reply_department",
        "回复内容": "reply_body",
    }
    _write_csv(
        inventories / "schema_mapping.csv",
        ["source_schema", "source_format", "raw_field_name", "standard_field_name", "data_type", "nullable", "mapping_method", "ambiguity", "notes"],
        [
            {
                "source_schema": "XLSX_S001",
                "source_format": "xlsx",
                "raw_field_name": raw,
                "standard_field_name": standard,
                "data_type": "string",
                "nullable": "yes",
                "mapping_method": "exact_alias",
                "ambiguity": "no",
                "notes": "",
            }
            for raw, standard in aliases.items()
        ],
    )
    _write_csv(
        inventories / "xlsx_header_signatures.csv",
        ["schema_id", "file_count", "sheet_count", "estimated_records_from_dimensions", "header_json"],
        [{"schema_id": "XLSX_S001", "file_count": 1, "sheet_count": 1, "estimated_records_from_dimensions": 2, "header_json": json.dumps(header, ensure_ascii=False)}],
    )
    _write_csv(inventories / "jsonl_key_signatures.csv", ["schema_id", "valid_records", "file_count", "keys_json"], [])
    _write_csv(inventories / "jsonl_nested_schema_signatures.csv", ["schema_id", "records", "keys_json"], [])
    _write_csv(
        inventories / "platform_inventory.csv",
        ["basis", "platform", "candidate_records", "city_claim_count", "source_file_count", "first_message_date", "last_message_date", "unknown_message_date_records", "confirmation_status", "notes"],
        [],
    )
    _write_csv(
        inventories / "platform_city_adapter.csv",
        ["平台名称", "平台键", "城市", "城市确认等级", "城市证据", "代码路径", "角色", "适配器函数", "URL域名", "来源地址（去query）", "URL证据", "采集字段", "分页", "分页证据", "历史回溯", "历史回溯证据", "增量", "增量证据", "信件ID/原链", "ID证据", "历史回复更新", "断点续采", "重试/异常", "重试证据", "认证授权", "认证证据", "运行证据", "风险", "平台确认状态", "数据覆盖证据"],
        [],
    )
    inventory_rows = []
    xlsx_rows = []
    jsonl_rows = []
    for item in files:
        rel = item["path"]
        inventory_rows.append(
            {
                "relative_path": rel,
                "file_format": item["format"],
                "size_bytes": item["size"],
                "modified_time": "2026-01-01T00:00:00",
                "estimated_source": item["role"],
                "estimated_city": item["city"],
                "parse_status": "scanned_success",
                "notes": "",
            }
        )
        if item["format"] == "xlsx":
            xlsx_rows.append(
                {
                    "file_id": hashlib.blake2b(rel.encode(), digest_size=8).hexdigest(),
                    "path": rel,
                    "source_role": item["role"],
                    "province_claim": item["province"],
                    "city_claim": item["city"],
                    "platform_claim": item["platform"],
                    "schema_id": "XLSX_S001",
                    "sheet_count": 1,
                    "rows_scanned": item["expected"],
                    "nonempty_records": item["expected"],
                    "failed_records": 0,
                    "file_error": "",
                    "input_bytes": item["size"],
                    "elapsed_sec": 0,
                }
            )
        else:
            jsonl_rows.append(
                {
                    "file_id": hashlib.blake2b(rel.encode(), digest_size=8).hexdigest(),
                    "path": rel,
                    "source_role": item["role"],
                    "province_claim": item["province"],
                    "city_claim": item["city"],
                    "platform_claim": item["platform"],
                    "lines": item["expected"],
                    "message_records": item["expected"],
                    "non_message_lines": 0,
                    "bad_json": 0,
                    "blank_lines": 0,
                    "file_error": "",
                    "input_bytes": item["size"],
                    "elapsed_sec": 0,
                    "top_schema_ids": "JSONL_S003",
                }
            )
    _write_csv(
        inventories / "file_inventory.csv",
        ["relative_path", "file_format", "size_bytes", "modified_time", "estimated_source", "estimated_city", "parse_status", "notes"],
        inventory_rows,
    )
    _write_csv(
        inventories / "xlsx_scan_files.csv",
        ["file_id", "path", "source_role", "province_claim", "city_claim", "platform_claim", "schema_id", "sheet_count", "rows_scanned", "nonempty_records", "failed_records", "file_error", "input_bytes", "elapsed_sec"],
        xlsx_rows,
    )
    _write_csv(
        inventories / "jsonl_scan_files.csv",
        ["file_id", "path", "source_role", "province_claim", "city_claim", "platform_claim", "lines", "message_records", "non_message_lines", "bad_json", "blank_lines", "file_error", "input_bytes", "elapsed_sec", "top_schema_ids"],
        jsonl_rows,
    )
    return phase0


def _write_xlsx(path: Path, rows: list[list]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    workbook = Workbook()
    sheet = workbook.active
    sheet.title = "Sheet1"
    sheet.append(["编号", "留言时间", "回复时间", "留言类型", "留言标题", "留言内容", "回复部门", "回复内容"])
    for row in rows:
        sheet.append(row)
    workbook.save(path)


def _config(root: Path) -> Path:
    path = root / "national-agent" / "configs" / "pipeline.yaml"
    path.parent.mkdir(parents=True)
    path.write_text(
        json.dumps(
            {
                "pipeline_version": "test-v1",
                "mapping_version": "mapping-test-v1",
                "taxonomy_version": "candidate-test",
                "batch_size": 2,
                "parquet_compression": "zstd",
                "audit_date": "2026-12-01",
                "source_priority": {"jsonl_primary": 10, "jsonl_checkpoint": 20, "crawler_data": 30, "summary_dataset": 40, "standalone": 50, "jsonl_backup": 60},
                "dedupe": {"sqlite_batch_size": 2, "sqlite_cache_mb": 16},
            },
            ensure_ascii=False,
        ),
        encoding="utf-8",
    )
    return path


def test_identity_scope_prevents_cross_city_platform_id_collision() -> None:
    base = {
        "original_link": None,
        "platform_message_id": "same-id",
        "platform_key": "local_gov_mailbox",
        "source_city_code": "city-a",
        "source_file_id": "sf-a",
        "raw_hash": "raw-a",
    }
    first = _identity_fields(base)
    second = _identity_fields({**base, "source_city_code": "city-b"})
    repeated = _identity_fields(dict(base))
    assert first[0] != second[0]
    assert first[0] == repeated[0]
    linked = _identity_fields({**base, "original_link": "https://example.test/message/1"})
    linked_other_city = _identity_fields({**base, "source_city_code": "city-b", "original_link": "https://example.test/message/1"})
    assert linked[0] == linked_other_city[0]


def test_link_query_preservation_stable_fallback_and_raw() -> None:
    raw = "https://example.test/message/1?utm_source=x&id=1&foo=2#frag"
    normalized = normalize_link(raw)
    assert normalized == "https://example.test/message/1?id=1&foo=2"
    assert is_stable_link(normalized)
    assert normalize_link("https://example.test/message/1?utm_medium=y&id=1") == "https://example.test/message/1?id=1"
    assert normalize_link("https://example.test/?id=1&id=2") == "https://example.test/?id=1&id=2"
    assert not is_stable_link(normalize_link("https://example.test/?utm_source=x"))
    base = {
        "original_link": normalized,
        "platform_message_id": "platform-1",
        "platform_key": "local_gov_mailbox",
        "source_city_code": "city-a",
        "source_file_id": "sf-a",
        "raw_hash": "raw-a",
    }
    assert _identity_fields(base)[1] == "original_link"
    assert _identity_fields({**base, "original_link": "https://example.test/message/1?id=2"})[0] != _identity_fields(base)[0]
    fallback = {**base, "original_link": "https://example.test/?utm_source=x"}
    assert _identity_fields(fallback)[1] == "platform_message_id"
    source = {
        "source_file_id": "sf-a",
        "relative_path": "data/test.jsonl",
        "raw_file_sha256": "sha",
        "source_role": "jsonl_primary",
        "source_rank": 1,
        "schema_id": "JSONL_TEST",
        "platform_key": "local_gov_mailbox",
        "platform_name": "test",
        "city_code": "city-a",
        "city_name": "测试市",
        "province_name": "测试省",
    }
    row = normalize_record(
        {"title": "标题", "body": "正文", "original_link": raw},
        {}, "raw-hash", source, "line:1", None, None, 1, None, False, [], dt.date(2026, 12, 1),
    )
    assert row["original_link_raw"] == raw
    assert row["original_link"] == normalized


def test_dedupe_priority_and_stable_file_order(tmp_path: Path) -> None:
    db_path = tmp_path / "dedupe.sqlite"
    dedupe = DedupeFinalizer(db_path)
    try:
        rows = [
            {"source_observation_id": "obs_summary", "source_file_id": "sf_summary", "source_rank": 40, "source_order": 1, "identity_key": "identity-1", "identity_key_type": "original_link", "content_hash": "old"},
            {"source_observation_id": "obs_high", "source_file_id": "sf_high", "source_rank": 1, "source_order": 1, "identity_key": "identity-1", "identity_key_type": "original_link", "content_hash": "new"},
            {"source_observation_id": "obs_same_a", "source_file_id": "sf_same_a", "source_rank": 1, "source_order": 1, "identity_key": "identity-2", "identity_key_type": "original_link", "content_hash": "old"},
            {"source_observation_id": "obs_same_b", "source_file_id": "sf_same_b", "source_rank": 1, "source_order": 1, "identity_key": "identity-2", "identity_key_type": "original_link", "content_hash": "new"},
        ]
        dedupe.add_observations(rows)
        summary = dedupe.finalize()
        assert summary["current_records"] == 2
        assert dedupe.updates_for_file("sf_summary")[0][2] == "superseded_content"
        assert dedupe.updates_for_file("sf_high")[0][2] == "updated_current"
        assert dedupe.updates_for_file("sf_same_a")[0][2] == "superseded_content"
        assert dedupe.updates_for_file("sf_same_b")[0][2] == "updated_current"
        assert summary["ordering"].startswith("source_rank DESC, source_file_id ASC, source_order ASC")
    finally:
        dedupe.close()
        db_path.unlink(missing_ok=True)


def test_normalization_html_dates_and_nulls() -> None:
    assert normalize_city("苏州") == "苏州"
    assert normalize_city("杭州") == "杭州"
    assert normalize_city("兰州") == "兰州"
    assert normalize_city("广州") == "广州"
    assert normalize_city("郑州市") == "郑州"
    assert normalize_city("阿克苏地区") == "阿克苏"
    assert normalize_city("大理白族自治州") == "大理白族"
    assert province_key("广东 ✅_") == province_key("广东省")
    assert province_key("广西") == province_key("广西壮族自治区")
    assert province_key("宁夏") == province_key("宁夏回族自治区")
    assert province_key("新疆") == province_key("新疆维吾尔自治区")
    assert province_key("内蒙古") == province_key("内蒙古自治区")
    assert province_key("香港") == province_key("香港特别行政区")
    assert city_code_for("广东", "东莞") == city_code_for("广东省", "东莞市")
    assert city_level_for("苏州工业园区") == "other"
    assert city_level_for("浦东新区") == "other"
    assert city_level_for("玄武区") == "county"
    assert clean_text("<p>Hello&nbsp;<b>世界</b></p>") == "Hello 世界"
    assert clean_text("NULL") is None
    assert clean_text("—") is None
    parsed = parse_temporal("2026年6月1日 12:30:00", dt.date(2026, 12, 1))
    assert parsed["parsed_date"] == dt.date(2026, 6, 1)
    assert parsed["status"] == "valid"
    assert parse_temporal("not-a-date", dt.date(2026, 12, 1))["status"] == "invalid"


def test_readers_expand_nested_jsonl_and_isolate_bad_json(tmp_path: Path) -> None:
    phase0 = _phase0_fixture(tmp_path, [])
    context = MappingContext(phase0)
    jsonl = tmp_path / "nested.jsonl"
    jsonl.write_text(
        json.dumps({"k": "abc", "v": [{"留言时间": "2026-01-01", "留言标题": "标题", "留言内容": "正文", "回复内容": "回复"}]}, ensure_ascii=False)
        + "\n{bad json\n",
        encoding="utf-8",
    )
    events = list(iter_jsonl(jsonl, context))
    assert [event.kind for event in events] == ["record", "error"]
    assert events[0].picked.get("message_id") is None
    assert events[0].pointer == "line:1/v/0"
    assert events[1].error_type == "invalid_json"

    xlsx = tmp_path / "sample.xlsx"
    _write_xlsx(xlsx, [["1", "2026-01-01", "2026-01-02", "咨询", "标题", "正文", "部门", "回复"]])
    xlsx_events = list(iter_xlsx(xlsx, context))
    assert len(xlsx_events) == 1
    assert xlsx_events[0].picked["title"] == "标题"
    assert xlsx_events[0].row_no == 2

    duplicate_header = tmp_path / "duplicate_header.xlsx"
    workbook = Workbook()
    sheet = workbook.active
    sheet.append(["留言时间", "留言标题", "留言标题", "留言内容"])
    sheet.append(["2026-01-01", "首列非空", None, "正文"])
    workbook.save(duplicate_header)
    duplicate_events = list(iter_xlsx(duplicate_header, context))
    assert len(duplicate_events) == 1
    assert duplicate_events[0].picked["title"] == "首列非空"
    assert duplicate_events[0].duplicate_header_mapping is True


def test_pipeline_end_to_end_dedupe_and_idempotent_checkpoint(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    data = tmp_path / "data"
    first = data / "地方政府留言板块爬虫数据汇总" / "江苏省" / "南京市" / "南京_12345.xlsx"
    second = data / "地方政府留言板块爬虫数据汇总" / "江苏省" / "南京市" / "南京_12345_副本.xlsx"
    _write_xlsx(
        first,
        [
            ["A1", "2026-01-01", "2026-01-02", "咨询", "标题", "正文内容", "部门", "旧回复"],
            ["A1", "2026-01-01", "2026-01-02", "咨询", "标题", "正文内容", "部门", "旧回复"],
        ],
    )
    _write_xlsx(
        second,
        [
            ["A1", "2026-01-01", "2026-01-03", "咨询", "标题", "正文内容", "部门", "新回复"],
            ["A1", "2026-01-01", "2026-01-03", "咨询", "标题", "正文内容", "部门", "新回复"],
        ],
    )
    unknown = data / "misc" / "unknown.jsonl"
    unknown.parent.mkdir(parents=True)
    unknown.write_text(
        json.dumps({"k": "list", "v": [{"留言时间": "2026-02-01", "留言标题": "未知城市", "留言内容": "正文"}]}, ensure_ascii=False)
        + "\nnot-json\n",
        encoding="utf-8",
    )
    backup = data / "misc" / "unknown.jsonl.backup"
    backup.write_text(
        json.dumps({"k": "list", "v": [{"留言时间": "2026-02-01", "留言标题": "备份", "留言内容": "不进入正式处理"}]}, ensure_ascii=False) + "\n",
        encoding="utf-8",
    )
    empty = data / "misc" / "empty.jsonl"
    empty.write_text("\n", encoding="utf-8")
    files = [
        {"path": first.relative_to(tmp_path).as_posix(), "format": "xlsx", "size": first.stat().st_size, "role": "summary_dataset", "province": "江苏省", "city": "南京市", "platform": "12345热线", "expected": 2},
        {"path": second.relative_to(tmp_path).as_posix(), "format": "xlsx", "size": second.stat().st_size, "role": "summary_dataset", "province": "江苏省", "city": "南京市", "platform": "12345热线", "expected": 2},
        {"path": unknown.relative_to(tmp_path).as_posix(), "format": "jsonl", "size": unknown.stat().st_size, "role": "jsonl_primary", "province": "", "city": "unknown", "platform": "", "expected": 1},
        {"path": backup.relative_to(tmp_path).as_posix(), "format": "jsonl", "size": backup.stat().st_size, "role": "jsonl_backup", "province": "", "city": "unknown", "platform": "", "expected": 1},
        {"path": empty.relative_to(tmp_path).as_posix(), "format": "jsonl", "size": empty.stat().st_size, "role": "jsonl_primary", "province": "", "city": "unknown", "platform": "", "expected": 0},
    ]
    phase0 = _phase0_fixture(tmp_path, files)
    config = _config(tmp_path)
    warehouse = tmp_path / "warehouse"
    evidence = tmp_path / "evidence"
    runner = PipelineRunner(tmp_path, phase0, warehouse, evidence, config)
    summary = runner.run()
    assert summary["observations"] == 5
    assert summary["identities"] == 2
    assert summary["current_records"] == 2
    assert summary["dedupe_reasons"]["superseded_content"] == 1
    assert summary["dedupe_reasons"]["updated_current"] == 1
    assert summary["dedupe_reasons"]["superseded_exact_duplicate"] == 1
    assert summary["dedupe_reasons"]["exact_duplicate_current"] == 1
    assert summary["reconciliation"]["quarantined_errors"] == 1

    silver_files = sorted((warehouse / "silver" / "messages").glob("*.parquet"))
    assert len(silver_files) == 4
    total = 0
    saw_unknown = False
    for path in silver_files:
        table = pq.read_table(path)
        validate_silver_schema(table.schema)
        assert all(name in table.column_names for name in REQUIRED_SILVER_FIELDS)
        total += table.num_rows
        saw_unknown = saw_unknown or "unknown" in table.column("source_city_code").to_pylist()
    assert total == 5
    assert saw_unknown
    for name in (
        "source_file_registry.csv", "platform_registry.csv", "city_registry.csv", "department_registry.csv",
        "source_city_mapping.csv", "mapping_conflicts.csv", "mapping_review_queue.csv",
    ):
        assert (warehouse / "manifests" / name).is_file()
    assert not (warehouse / "manifests" / "raw_file_sha256.csv").exists()
    with (warehouse / "manifests" / "source_file_registry.csv").open("r", encoding="utf-8-sig", newline="") as handle:
        registry_rows = list(csv.DictReader(handle))
    backup_rows = [row for row in registry_rows if row["source_role"] == "jsonl_backup"]
    assert len(backup_rows) == 1
    assert backup_rows[0]["read_status"] == "excluded_backup"
    assert int(backup_rows[0]["actual_records"]) == 0
    assert json.loads((evidence / "backup_exclusion.json").read_text(encoding="utf-8"))["excluded_files"] == 1
    assert (warehouse / "gold" / "city_quarter" / "part-00000.parquet").is_file()
    assert (warehouse / "gold" / "map_index" / "part-00000.parquet").is_file()
    assert (warehouse / "releases" / "current_message_index.parquet").is_file()
    release_columns = pq.ParquetFile(warehouse / "releases" / "current_message_index.parquet").schema_arrow.names
    assert "title" not in release_columns
    assert "source_file_path" not in release_columns
    assert "source_file_id" in release_columns

    manifest_paths = sorted((warehouse / "manifests").glob("*.csv"))
    before = {path.name: hashlib.sha256(path.read_bytes()).hexdigest() for path in silver_files}
    before_manifests = {path.name: hashlib.sha256(path.read_bytes()).hexdigest() for path in manifest_paths}
    replay = PipelineRunner(tmp_path, phase0, warehouse, evidence, config).run()
    after = {path.name: hashlib.sha256(path.read_bytes()).hexdigest() for path in silver_files}
    after_manifests = {path.name: hashlib.sha256(path.read_bytes()).hexdigest() for path in manifest_paths}
    assert replay["idempotent_replay"] is True
    assert replay["skipped_records"] == 5
    assert before == after
    assert before_manifests == after_manifests

    # Finalize-only upgrade must reuse checkpoint/silver and never call raw ingest.
    finalize_runner = PipelineRunner(tmp_path, phase0, warehouse, evidence, config)
    def fail_ingest(*args, **kwargs):
        raise AssertionError("finalize-only unexpectedly re-ingested a raw file")
    monkeypatch.setattr(finalize_runner, "_process_file", fail_ingest)
    finalized = finalize_runner.run(finalize_only=True)
    assert finalized["mode"] == "finalize_only"
    assert finalized["ingest_stats"]["processed_files"] == 0
    assert finalized["ingest_stats"]["skipped_files"] == 4
    assert finalized["observations"] == 5

    # Corrupted checkpoint recovery: treat as empty state and reprocess all formal files.
    (evidence / "checkpoints" / "checkpoint.json").write_text("{broken checkpoint", encoding="utf-8")
    recovered = PipelineRunner(tmp_path, phase0, warehouse, evidence, config).run()
    assert recovered["observations"] == 5
    assert recovered["ingest_stats"]["processed_files"] == 4
    assert recovered["ingest_stats"]["skipped_files"] == 0

    # Missing output recovery: skip valid files and rebuild only the missing silver file.
    missing_output = silver_files[0]
    assert missing_output.resolve().is_relative_to(warehouse.resolve())
    missing_output.unlink()
    rebuilt = PipelineRunner(tmp_path, phase0, warehouse, evidence, config).run()
    assert rebuilt["observations"] == 5
    assert rebuilt["ingest_stats"]["processed_files"] == 1
    assert rebuilt["ingest_stats"]["skipped_files"] == 3
    assert missing_output.is_file()
    assert not list(warehouse.rglob("*.tmp"))
