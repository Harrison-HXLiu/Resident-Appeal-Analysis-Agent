from __future__ import annotations

import json
from pathlib import Path

import polars as pl
import pytest

from national_agent.reporting.fact_packs import (
    FactPackError,
    build_city_quarter_fact_pack,
    build_national_fact_pack,
    validate_fact_pack,
    write_fact_pack,
)
from national_agent.statistics.engine import run_statistics


def _make_stats(tmp_path: Path) -> Path:
    rows = []
    for index in range(60):
        city = "320500" if index < 40 else "540500"
        month = f"2024-{1 + index % 3:02d}-{1 + index % 27:02d}"
        rows.append((f"m{index}", city, month, "投诉", "privacy", "not_run", "标题", "正文", "回复" if index % 2 else ""))
    frame = pl.DataFrame(rows, schema={
        "message_id": pl.Utf8, "city_code": pl.Utf8, "post_date": pl.Utf8,
        "ctype_raw": pl.Utf8, "privacy_status": pl.Utf8, "classification_status": pl.Utf8,
        "title_masked": pl.Utf8, "content_masked": pl.Utf8, "reply_masked": pl.Utf8,
    }, orient="row")
    overlay = tmp_path / "overlay"
    overlay.mkdir()
    frame.write_parquet(overlay / "part-00000.parquet")
    stats = tmp_path / "stats"
    run_statistics(overlay, stats)
    return stats


def test_city_and_national_fact_packs_are_aggregate_only(tmp_path: Path) -> None:
    stats = _make_stats(tmp_path)
    city_pack = build_city_quarter_fact_pack(stats, "320500", "2024-Q1")
    assert city_pack["approval_status"] == "PENDING_APPROVAL_DESCRIPTIVE_ONLY"
    assert city_pack["classification_release_id"] is None
    assert city_pack["model_version"] is None
    assert city_pack["data_coverage"]["message_count"] == 40
    assert city_pack["data_coverage"]["coverage_status"] == "INSUFFICIENT_SAMPLE"
    metric = {item["metric_id"]: item for item in city_pack["metrics"]}
    assert metric["semantic_topic_distribution"]["status"] == "PENDING_APPROVAL"
    assert metric["reply_interval"]["status"] == "UNAVAILABLE_MISSING_REPLY_DATE"
    assert "title_masked" not in json.dumps(city_pack)
    national_pack = build_national_fact_pack(stats)
    assert national_pack["region"]["level"] == "national"
    assert national_pack["data_coverage"]["message_count"] == 60
    missing = build_city_quarter_fact_pack(stats, "999999", "2024-Q1")
    assert missing["data_coverage"]["coverage_status"] == "NO_DATA"
    assert missing["metrics"][0]["status"] == "NO_DATA"


def test_fact_pack_validation_rejects_text_and_fake_release(tmp_path: Path) -> None:
    stats = _make_stats(tmp_path)
    pack = build_national_fact_pack(stats)
    pack["title_masked"] = "raw"
    with pytest.raises(FactPackError):
        validate_fact_pack(pack)
    pack = build_national_fact_pack(stats)
    pack["classification_release_id"] = "fake"
    with pytest.raises(FactPackError):
        validate_fact_pack(pack)
    target = tmp_path / "out" / "pack.json"
    write_fact_pack(build_national_fact_pack(stats), target)
    assert json.loads(target.read_text(encoding="utf-8"))["schema_version"] == "report-fact-pack-1.0.0"
