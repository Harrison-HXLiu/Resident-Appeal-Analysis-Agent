from __future__ import annotations

import json
import os
import subprocess
import sys
from pathlib import Path

import polars as pl

from national_agent.interfaces import (
    clean_and_validate_batch,
    export_classification_inputs,
    get_city_quarter_fact_pack,
    get_national_fact_pack,
    get_quality_status,
    get_task_status,
    list_candidate_versions,
    query_metric,
    register_incremental_batch,
    writeback_classification_results,
)
from national_agent.statistics.engine import run_statistics

ROOT = Path(__file__).resolve().parents[1]
SYNTHETIC = ROOT / "docs" / "integration" / "SYNTHETIC_REQUESTS.json"


def _make_root(tmp_path: Path) -> Path:
    root = tmp_path / "agent"
    overlay = root / "_phase26_recovery_v2" / "overlay" / "rads_phase2_overlay_v2"
    overlay.mkdir(parents=True)
    rows = []
    for index in range(6):
        city = "320500" if index < 4 else "540500"
        month = "01" if index < 4 else "04"
        rows.append((
            f"m{index:04d}", city, f"2024-{month}-{1 + index:02d}",
            "咨询", "deterministic_masked_pending_confirmation", "not_run",
            f"合成标题{index}", f"合成正文{index}", "合成回复" if index % 2 else "",
            "phase2-privacy-v0.2.2-candidate", f"input-hash-{index}", f"content-hash-{index}",
            "1.0.0", "phase2-cleaning-1.0.0", f"source-hash-{index}",
        ))
    frame = pl.DataFrame(rows, schema={
        "message_id": pl.Utf8, "city_code": pl.Utf8, "post_date": pl.Utf8,
        "ctype_raw": pl.Utf8, "privacy_status": pl.Utf8, "classification_status": pl.Utf8,
        "title_masked": pl.Utf8, "content_masked": pl.Utf8, "reply_masked": pl.Utf8,
        "privacy_version": pl.Utf8, "classification_input_hash": pl.Utf8, "content_hash": pl.Utf8,
        "schema_version": pl.Utf8, "cleaning_version": pl.Utf8, "source_content_hash": pl.Utf8,
    }, orient="row")
    frame.write_parquet(overlay / "part-00000.parquet")
    run_statistics(overlay, root / "_phase3_classification_statistics" / "statistics_results")
    return root


def test_ingest_contract_accepts_synthetic_and_rejects_text(tmp_path: Path) -> None:
    root = _make_root(tmp_path)
    requests = json.loads(SYNTHETIC.read_text(encoding="utf-8"))
    result = register_incremental_batch(requests["ingest_batch_valid"], root=root)
    assert result["status"] == "ok"
    task_id = result["data"]["task_ref"]
    task = get_task_status(task_id, root=root)
    assert task["data"]["task"]["status"] == "VALIDATED_AWAITING_PIPELINE"
    assert task["data"]["task"]["raw_text_stored"] is False
    assert "合成测试正文" not in json.dumps(task, ensure_ascii=False)

    invalid = register_incremental_batch(requests["ingest_batch_invalid"], root=root)
    assert invalid["status"] == "error"
    assert invalid["error_code"] == "SCHEMA_VALIDATION_FAILED"

    raw = {"records": [{**requests["ingest_batch_valid"]["records"][0], "synthetic": False}]}
    rejected = register_incremental_batch(raw, root=root)
    assert rejected["status"] == "error"
    assert rejected["error_code"] == "UNAUTHORIZED_DATA"

    clean = clean_and_validate_batch(task_id, root=root)
    assert clean["status"] == "ok"
    assert clean["data"]["status"] == "CONTRACT_ONLY_CLEANING_NOT_EXECUTED"


def test_export_and_writeback_stay_masked_and_weak(tmp_path: Path) -> None:
    root = _make_root(tmp_path)
    export = export_classification_inputs(limit=10, root=root, output_name="test_export.parquet")
    assert export["status"] == "ok"
    assert export["data"]["contains_masked_resident_text"] is True
    assert export["data"]["contains_raw_text"] is False
    exported = pl.read_parquet(root / "_phase3_classification_statistics" / "interface_exports" / "test_export.parquet")
    assert exported.height == 6
    assert "content_masked" in exported.columns
    assert "content" not in exported.columns

    source = tmp_path / "results.parquet"
    pl.DataFrame({
        "message_id": ["m0000"],
        "topic_l1_id": ["c01_housing"],
        "classification_status": ["weak_labeled"],
        "model_version": ["rules-b-0.1.0"],
        "taxonomy_version": ["phase3-candidate-1.0.0"],
        "weak_label_only": [True],
        "is_gold": [False],
    }).write_parquet(source)
    written = writeback_classification_results(source, root=root)
    assert written["status"] == "ok"
    assert written["data"]["weak_label_only"] is True
    stored = root / "_phase3_classification_statistics" / "interface_results" / "results.parquet"
    assert stored.is_file()

    gold = pl.read_parquet(source).with_columns(pl.lit(True).alias("is_gold"))
    gold.write_parquet(tmp_path / "gold.parquet")
    rejected = writeback_classification_results(tmp_path / "gold.parquet", root=root)
    assert rejected["status"] == "error"
    assert rejected["error_code"] == "FORMAL_OUTPUT_FORBIDDEN"

    wrong_version = pl.read_parquet(source).with_columns(pl.lit("unknown-taxonomy").alias("taxonomy_version"))
    wrong_version.write_parquet(tmp_path / "wrong_version.parquet")
    mismatch = writeback_classification_results(tmp_path / "wrong_version.parquet", root=root)
    assert mismatch["status"] == "error"
    assert mismatch["error_code"] == "VERSION_MISMATCH"


def test_metric_fact_packs_and_status_interfaces(tmp_path: Path) -> None:
    root = _make_root(tmp_path)
    national = query_metric("current_message_identities", "national", root=root)
    assert national["data"]["value"] == 6
    city = query_metric("current_message_identities", "city", "320500", "2024-Q1", root=root)
    assert city["data"]["value"] == 4
    province = query_metric("current_message_identities", "province", "54", "2024-Q2", root=root)
    assert province["data"]["value"] == 2
    missing = query_metric("current_message_identities", "city", "999999", root=root)
    assert missing["data"]["status"] == "NO_DATA"
    assert missing["data"]["value"] is None
    unavailable = query_metric("platform", "national", root=root)
    assert unavailable["data"]["status"] == "NOT_AVAILABLE"
    assert unavailable["data"]["unavailable_reason"] == "UNAVAILABLE_MISSING_PLATFORM_FIELD"

    city_pack = get_city_quarter_fact_pack("320500", "2024-Q1", root=root)
    assert city_pack["status"] == "ok"
    assert city_pack["data"]["fact_pack"]["data_coverage"]["coverage_status"] == "INSUFFICIENT_SAMPLE"
    national_pack = get_national_fact_pack(root=root)
    assert national_pack["data"]["fact_pack"]["region"]["level"] == "national"
    stats = root / "_phase3_classification_statistics" / "statistics_results"
    city_counts = pl.read_csv(stats / "city_counts.csv", schema_overrides={"city_key": pl.Utf8})
    pl.concat([
        city_counts,
        pl.DataFrame({"city_key": ["999999"], "message_count": [1], "denominator": [6],
                      "share": [0.0], "dimension": ["city"],
                      "share_denominator": ["current_message_identities"],
                      "dedupe_version": [city_counts["dedupe_version"][0]]}),
    ]).write_csv(stats / "city_counts.csv")
    changed_pack = get_national_fact_pack(root=root)["data"]["fact_pack"]
    assert changed_pack["snapshot_id"] != national_pack["data"]["fact_pack"]["snapshot_id"]
    assert changed_pack["fact_pack_id"] != national_pack["data"]["fact_pack"]["fact_pack_id"]

    candidates = list_candidate_versions(root=root)
    assert candidates["status"] == "ok"
    quality = get_quality_status(root=root)
    assert quality["status"] == "ok"
    assert quality["data"]["validation"]["message_id_unique"] is True
    assert "合成标题" not in json.dumps(city_pack, ensure_ascii=False)


def test_interface_rejects_path_traversal_and_internal_metrics(tmp_path: Path) -> None:
    root = _make_root(tmp_path)
    traversal = get_task_status("../../outside", root=root)
    assert traversal["status"] == "error"
    assert traversal["error_code"] == "INVALID_REQUEST"
    clean_traversal = clean_and_validate_batch("..\\outside", root=root)
    assert clean_traversal["error_code"] == "INVALID_REQUEST"
    bad_export = export_classification_inputs(limit=10, root=root, output_name="../escape.parquet")
    assert bad_export["error_code"] == "INVALID_REQUEST"
    assert not (root / "_phase3_classification_statistics" / "escape.parquet").exists()
    leak = query_metric("overlay_path", "national", root=root)
    assert leak["data"]["status"] == "NOT_AVAILABLE"
    assert leak["data"]["value"] is None
    assert "phase26_recovery" not in json.dumps(leak["data"], ensure_ascii=False)


def test_cli_contract_and_metric(tmp_path: Path) -> None:
    root = _make_root(tmp_path)
    env = {**os.environ, "PYTHONNOUSERSITE": "1", "PYTHONPATH": str(ROOT / "src")}
    contract = subprocess.run(
        [sys.executable, "-s", "-X", "utf8", str(ROOT / "scripts" / "team_interface.py"), "contract"],
        capture_output=True, text=True, encoding="utf-8", env=env, check=False,
    )
    assert contract.returncode == 0
    assert json.loads(contract.stdout)["interface_version"] == "phase3-team-interface-1.0.0"
    metric = subprocess.run(
        [sys.executable, "-s", "-X", "utf8", str(ROOT / "scripts" / "team_interface.py"),
         "--root", str(root), "metric", "--metric", "current_message_identities",
         "--region-type", "city", "--region-id", "320500", "--period", "2024-Q1"],
        capture_output=True, text=True, encoding="utf-8", env=env, check=False,
    )
    assert metric.returncode == 0
    assert json.loads(metric.stdout)["data"]["value"] == 4
