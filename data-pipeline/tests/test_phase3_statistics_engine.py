from __future__ import annotations

import json
from pathlib import Path

import polars as pl

from national_agent.statistics.engine import (
    compute_statistics,
    compute_topic_statistics,
    normalize_facts,
    run_statistics,
)


def _overlay_frame() -> pl.DataFrame:
    rows = [
        ("m1", "320500", "2024-01-05", "投诉", "privacy", "not_run", "标题", "正文", "回复"),
        ("m2", "320500", "2024-04-06", "求助", "privacy", "not_run", "标题", "", ""),
        ("m3", "320500", "not-a-date", "建议", "privacy", "not_run", "", "正文", ""),
        ("m4", "540500", "2024-01-07", "咨询", "privacy", "not_run", "标题", "正文", "回复"),
        ("m5", "540500", "2024-04-08", "投诉", "privacy", "not_run", "标题", "正文", ""),
        ("m6", "abc", "2024-04-09", "表扬", "privacy", "not_run", "标题", "正文", ""),
        ("m7", None, "2024-07-10", "", "privacy", "not_run", "", "", ""),
        ("m1", "320500", "2024-01-05", "投诉", "privacy", "not_run", "标题", "正文", "回复"),
    ]
    return pl.DataFrame(rows, schema={
        "message_id": pl.Utf8, "city_code": pl.Utf8, "post_date": pl.Utf8,
        "ctype_raw": pl.Utf8, "privacy_status": pl.Utf8, "classification_status": pl.Utf8,
        "title_masked": pl.Utf8, "content_masked": pl.Utf8, "reply_masked": pl.Utf8,
    })


def test_normalize_and_compute_reconciliations() -> None:
    frame = normalize_facts(_overlay_frame())
    assert set(frame["province_name"].to_list()) == {"江苏省", "西藏自治区", "UNKNOWN_PROVINCE"}
    result = compute_statistics(frame, min_cell=2, text_valid_count=6, reply_count=2)
    assert result["national"]["current_message_identities"] == 7
    assert result["national"]["distinct_message_ids"] == 7
    assert result["national"]["message_id_unique"] is False
    assert result["national"]["valid_dated_messages"] == 6
    assert result["national"]["valid_source_city_messages"] == 5
    assert result["quality"]["total_rows"] == 8
    assert result["quality"]["duplicate_message_rows"] == 1
    for key in ("province_reconciles", "city_reconciles", "year_reconciles", "quarter_reconciles", "month_reconciles"):
        assert result["validation"][key] is True
    unknown = result["quality"]
    assert unknown["unknown_city_messages"] == 2
    assert unknown["unknown_date_messages"] == 1
    assert unknown["unknown_quarter_messages"] == 1
    comparability = result["tables"]["city_quarter_comparability"]
    assert set(comparability["comparability_status"].to_list()) <= {
        "READY_FOR_DESCRIPTIVE_ANALYSIS", "INSUFFICIENT_SAMPLE", "NO_DATA",
    }
    assert result["unavailable_metrics"]["platform"] == "UNAVAILABLE_MISSING_PLATFORM_FIELD"
    assert result["unavailable_metrics"]["reply_interval"] == "UNAVAILABLE_MISSING_REPLY_DATE"


def test_run_statistics_writes_aggregate_outputs(tmp_path: Path) -> None:
    overlay = tmp_path / "overlay"
    overlay.mkdir()
    _overlay_frame().write_parquet(overlay / "part-00000.parquet")
    output = tmp_path / "stats"
    result = run_statistics(overlay, output, min_cell=2, sample_cities=("320500",))
    assert result["validation"]["city_reconciles"] is True
    assert result["validation"]["message_id_unique"] is False
    summary = json.loads((output / "national_summary.json").read_text(encoding="utf-8"))
    assert summary["current_message_identities"] == 7
    assert summary["valid_text_messages"] == 6
    assert summary["reply_information_messages"] == 2
    assert summary["quality"]["duplicate_message_rows"] == 1
    assert summary["formal_publication_authorized"] is False
    registry = pl.read_csv(output / "STATS_METRIC_REGISTRY.csv")
    assert "official_observations" not in set(registry["metric_id"].to_list())
    assert "original_observations" in set(registry["metric_id"].to_list())
    comparability = pl.read_csv(output / "city_quarter_comparability.csv")
    assert "min_cell_threshold_candidate" in comparability.columns
    pilot = {item["city_code"] for item in result["validation"]["pilot_cities"]}
    assert "320500" in pilot
    assert (output / "platform_metrics.json").is_file()
    assert (output / "STATISTICS_ENGINE_MANIFEST.json").is_file()


def test_topic_statistics_are_weak_label_pilot_only() -> None:
    results = pl.DataFrame({
        "message_id": ["m1", "m2", "m3", "m4"],
        "city_code": ["320500", "320500", "540500", "540500"],
        "topic_l1_id": ["c01_housing", "c01_housing", "c05_transport", None],
        "classification_status": ["weak_labeled", "weak_labeled", "weak_labeled", "unclassified"],
    })
    output = compute_topic_statistics(results, ["c01_housing", "c05_transport"])
    assert output["status"] == "WEAK_LABEL_PILOT_ONLY_NOT_HUMAN_ACCURACY"
    assert output["classified_messages"] == 3
    assert output["coverage"] == 0.75
    assert output["formal_publication_authorized"] is False
    top = output["city_top_issues"]
    assert set(top["rank_in_city"].to_list()) == {1}
