from __future__ import annotations

import importlib.util
from pathlib import Path

TOOLS = Path(__file__).resolve().parents[1] / "tools"


def load(name: str):
    spec = importlib.util.spec_from_file_location(name, TOOLS / f"{name}.py")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def test_gate6_quarter_calendar_fills_gaps_and_keeps_unknown_separate():
    builder = load("build_gate6_report_foundation")
    assert builder.continuous_quarters({"2024Q1", "2024Q3"}) == ["2024Q1", "2024Q2", "2024Q3"]
    assert builder.continuous_quarters({"2024Q4", "2025Q1"}) == ["2024Q4", "2025Q1"]
    assert builder.quarter(None) == "unknown"


def test_gate6_metric_dictionary_uses_national_measurements(tmp_path, monkeypatch):
    builder = load("build_gate6_report_foundation")
    monkeypatch.setattr(builder, "OUT", tmp_path)
    monkeypatch.setattr(builder, "QUARTERS", ["2024Q1"])
    readiness = [{"current_message_identities": 30, "current_rows": 31}]
    builder.write_csv(tmp_path / "city_quarter_report_readiness.csv", readiness)
    assert builder.update_metric_dictionary(readiness)
    import csv
    with (tmp_path / "report_metric_dictionary.csv").open(encoding="utf-8", newline="") as handle:
        rows = {row["metric_id"]: row for row in csv.DictReader(handle)}
    assert rows["current_message_identities"]["national_rows_measured"] == "1"
    assert rows["current_rows"]["national_nonzero_rows"] == "1"


def test_rc2_acceptance_rejects_empty_artifact_evidence():
    builder = load("build_rc2_delivery")
    assert builder.verify_acceptance_artifacts({}, "overlay")[0]["reason"] == "EMPTY_OR_INVALID"
