"""End-to-end synthetic test for the Phase 8.2 controlled release builder.

Synthetic facts only (no real resident data). Verifies:
merge V0.1 labels -> build_statistics -> report_index -> clean package (facts excluded)
-> release validator READY -> API health/ready/topics/attributes smoke.
"""
from __future__ import annotations

import datetime as dt
import hashlib
import importlib.util
import json
import os
from pathlib import Path

import polars as pl
import pytest

PIPE = Path(__file__).resolve().parents[1]


def _load(name: str):
    spec = importlib.util.spec_from_file_location(name, PIPE / "scripts" / f"{name}.py")
    mod = importlib.util.module_from_spec(spec)
    assert spec.loader is not None
    spec.loader.exec_module(mod)
    return mod


def _make_synth_inputs(tmp_path: Path) -> tuple[Path, Path]:
    merge = _load("rads_merge_phase82_v01_labels")
    rows, labels = [], []
    for i in range(45):
        mid = f"synth-msg-{i:04d}"
        day = dt.date(2026, 1 if i < 20 else 4, 1 + (i % 20))
        quarter = "2026-Q1" if i < 20 else "2026-Q2"
        legacy_l1, legacy_l2 = [("c01", "c01s01"), ("c05", "c05s01")][i % 2]
        ctype = ["投诉", "咨询"][i % 2]
        rows.append({
            "record_id": f"rec-{i:04d}", "message_id": mid,
            "statistics_eligible": True, "has_v3_topic": True,
            "v3_topic_l1_id": legacy_l1, "v3_topic_l2_id": legacy_l2,
            "v3_l1_confidence": 0.8, "v3_l2_confidence": 0.8, "v3_model_confidence": 0.8,
            "v3_status": "ok", "v3_predicted_type": ctype, "v3_observed_type": ctype,
            "v3_ctype_confidence": 0.9, "v3_ctype_status": "ok",
            "post_status": 3, "reply_status": 3, "reply_date": day + dt.timedelta(days=3),
            "post_date_effective": day, "reply_date_effective": day + dt.timedelta(days=3),
            "interval_status": 1, "interval_valid_v3": True, "interval_positive_only": True,
            "reply_interval_days": 3.0, "reply_interval_days_v3": 3.0,
            "post_year_effective": day.year, "post_month_effective": day.month, "quarter_effective": quarter,
            "reporting_city_id": "320500", "reporting_city_name": "苏州市",
            "reporting_province": "江苏省", "reporting_region": "华东", "reporting_macro_region": "东部",
            "geo_status": "reportable", "department_normalized": ["市住房和城乡建设局", "市交通运输局"][i % 2],
            "privacy_review_status": "deterministic_masked_pending_case_review",
            "data_quality_status": "ok", "classification_status": "ok",
            "has_v2_prediction": True, "v2_topic_l2_id": legacy_l2,
        })
        if i < 35:
            ok = i < 30
            labels.append({
                "pid": merge.make_pid(mid), "l1_id": "L01" if i % 2 == 0 else "L05",
                "l2_id": "T001" if i % 2 == 0 else "T037",
                "l2_name": "商品房交易与一般交付" if i % 2 == 0 else "公交地铁",
                "v3_status": "ok" if ok else "flagged", "parse_ok": ok, "legal_l2": ok, "mean_logprob": -0.15 if ok else -0.5,
            })
    facts = tmp_path / "facts_legacy.parquet"; labels_p = tmp_path / "labels.parquet"
    pl.DataFrame(rows).write_parquet(facts)
    pl.DataFrame(labels).write_parquet(labels_p)
    return facts, labels_p


def test_phase82_release_build_e2e(tmp_path: Path):
    facts, labels = _make_synth_inputs(tmp_path)
    attrs = tmp_path / "attributes_overview.json"
    attrs.write_text(json.dumps({
        "schema": "rads-phase82-attributes-overview-v1", "generated_at": "2026-12-16T00:00:00+0800",
        "version": "phase82-four-dim-v1", "attribute_model_version": "phase82-attr_r16",
        "dimensions": {k: {"key": k, "label": k} for k in ("nature", "sentiment", "response_efficiency", "response_mode")},
        "limitations": ["AI reference"],
    }, ensure_ascii=False), encoding="utf-8")
    build_root = tmp_path / "build"; pkg = tmp_path / "pkg"; report_p = tmp_path / "report.json"
    env_keys = ["RADS_CONFIG_PATH", "RADS_DATA_ROOT", "RADS_RELEASE_ROOT", "RADS_CACHE_ROOT"]
    old_env = {k: os.environ.get(k) for k in env_keys}
    try:
        mod = _load("rads_build_phase82_release")
        rc = mod.main([
            "--facts-in", str(facts), "--labels", str(labels),
            "--build-root", str(build_root), "--package-out", str(pkg),
            "--attributes-overview", str(attrs),
            "--config", str(PIPE / "configs" / "rads_v82_candidate.yaml"),
            "--taxonomy", str(PIPE / "configs" / "taxonomy_phase82_v01.yaml"),
            "--report-out", str(report_p),
        ])
        assert rc == 0
        rep = json.loads(report_p.read_text(encoding="utf-8"))
        assert rep["ok"] is True
        assert rep["merge"]["matched_rows"] == 35 and rep["merge"]["ok_rows"] == 30 and rep["merge"]["unmatched_rows"] == 10
        assert rep["validator"]["status"] == "READY" and rep["validator"]["issues"] == []
        assert rep["package"]["verify_ok"] is True and rep["report_index_rows"] == 2
        assert not (pkg / "facts").exists(), "clean package must not contain raw facts"
        assert (pkg / "statistics/attributes_overview.json").exists()
        # API smoke on clean package
        os.environ["RADS_CONFIG_PATH"] = str(pkg / "configs/rads_v82_candidate.yaml")
        os.environ["RADS_DATA_ROOT"] = str(pkg); os.environ["RADS_RELEASE_ROOT"] = str(pkg); os.environ["RADS_CACHE_ROOT"] = str(tmp_path / ".cache")
        from national_agent.phase42.config import reset_config_cache, get_config
        reset_config_cache()
        from fastapi.testclient import TestClient
        from national_agent.phase42.api import create_app
        with TestClient(create_app(get_config())) as c:
            assert c.get("/health").status_code == 200
            r = c.get("/ready"); assert r.status_code == 200 and r.json().get("release_id") == "rads-product-8.2.0-candidate"
            r = c.get("/api/v1/dictionaries/topics"); v = (r.json().get("data") or {}).get("values") or {}
            assert r.status_code == 200 and len(v.get("l1") or []) == 2 and (v.get("l1") or [{}])[0].get("name") == "住房及服务"
            r = c.get("/api/v1/attributes/overview"); assert r.status_code == 200
            assert sorted(((r.json().get("data") or {}).get("dimensions") or {})) == sorted(["nature", "sentiment", "response_efficiency", "response_mode"])
            assert c.get("/api/v1/reports/index").status_code == 200
    finally:
        for k, v in old_env.items():
            if v is None:
                os.environ.pop(k, None)
            else:
                os.environ[k] = v
