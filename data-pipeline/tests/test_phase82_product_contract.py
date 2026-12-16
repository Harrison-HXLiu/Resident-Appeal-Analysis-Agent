"""Phase 8.2 product contract tests: V0.1 taxonomy, four-dim attributes, version metadata."""
from __future__ import annotations

import importlib.util
import json
from pathlib import Path
from types import SimpleNamespace

import pytest
import yaml
from fastapi import FastAPI
from fastapi.testclient import TestClient

from national_agent.phase42.api import release_metadata
from national_agent.phase42.attributes_api import register_attributes
from national_agent.phase42.config import Phase42Config, Phase42Paths
from national_agent.phase42.taxonomy import Taxonomy

PIPE = Path(__file__).resolve().parents[1]


def test_phase82_taxonomy_v01_loads_18_l1_158_l2():
    cfg = yaml.safe_load((PIPE / "configs" / "rads_v82_candidate.yaml").read_text(encoding="utf-8"))
    tax_path = PIPE / "configs" / "taxonomy_phase82_v01.yaml"
    tax = Taxonomy(tax_path, department_map=cfg["taxonomy_departments"])
    assert tax.version == "rads-taxonomy-v0.1-l1-confirmed"
    assert len(tax.l1_ids) == 18
    assert len(tax.l2_ids) == 158
    assert tax.l1_name("L01") == "住房及服务"
    assert tax.l2_name("T001") == "商品房交易与一般交付"
    assert tax.l2_parent("T001") == "L01"
    assert tax.l2_parent("T160") == "L18"
    assert len(tax.l1_children("L05")) == 8
    assert tax.department_for_l1("L01") == "住建"
    assert set(cfg["taxonomy_departments"]) == {f"L{i:02d}" for i in range(1, 19)}
    assert cfg["release"]["taxonomy_version"] == tax.version
    assert cfg["release"]["release_id"] == "rads-product-8.2.0-candidate"
    assert cfg["release"]["active_attributes"] == ["nature", "sentiment", "response_efficiency", "response_mode"]
    assert cfg["release"]["retired_attributes"] == ["ctype"]
    assert cfg["policy"]["reply_interval_metric_name"] == "已记录回复时间差"


def test_release_metadata_includes_phase82_fields_and_legacy_has_none():
    raw = {
        "release": {
            "release_id": "rads-product-8.2.0-candidate",
            "statistics_version": "s",
            "taxonomy_version": "t",
            "template_version": "tp",
            "approval_status": "candidate_pending_approval",
            "manual_validation": "PENDING_MANUAL_VALIDATION",
            "privacy_version": "p",
            "attributes_version": "phase82-four-dim-v1",
            "attribute_model_version": "phase82-attr_r16",
            "active_attributes": ["nature", "sentiment", "response_efficiency", "response_mode"],
            "retired_attributes": ["ctype"],
            "data_updated_at": "2026-12-16",
        }
    }
    cfg = SimpleNamespace(raw=raw)
    meta = release_metadata(cfg, {"generated_at_utc": "2026-12-16T00:00:00Z"})
    assert meta["attributes_version"] == "phase82-four-dim-v1"
    assert meta["retired_attributes"] == ["ctype"]
    assert meta["release_generated_at"] == "2026-12-16T00:00:00Z"
    assert meta["data_updated_at"] == "2026-12-16"
    legacy = SimpleNamespace(raw={"release": {"release_id": "old", "privacy_version": "p"}})
    legacy_meta = release_metadata(legacy, {})
    assert "attributes_version" not in legacy_meta and "retired_attributes" not in legacy_meta


def _load_builder():
    path = PIPE / "scripts" / "rads_build_phase82_attributes.py"
    spec = importlib.util.spec_from_file_location("rads_build_phase82_attributes", path)
    mod = importlib.util.module_from_spec(spec)
    assert spec.loader is not None
    spec.loader.exec_module(mod)
    return mod


def test_phase82_attributes_builder_restructures_four_dims(tmp_path: Path):
    mod = _load_builder()
    source = {
        "limitations": ["No human gold"],
        "version_manifest": {"topic_taxonomy": "V0.1"},
        "dimensions": {
            "nature": {"sample_n": 10, "distribution_ai_pass1": {"投诉": 6, "咨询": 4}, "sft_dev_vs_ai_ref": 0.925},
            "sentiment": {"sample_n": 10, "distribution_ai_pass1": {"负面": 7, "中性": 3}, "sft_dev_vs_ai_ref": 0.92},
            "response_efficiency": {"metric_name": "已记录回复时间差", "duration_nonnegative": {"n": 100, "median_days": 4.0}},
            "response_mode": {"n": 20, "final_label_counts": {"政策解释": 8, "已采取措施": 2}, "final_is_applicable_rate": 0.9},
        },
    }
    src = tmp_path / "four.json"
    src.write_text(json.dumps(source, ensure_ascii=False), encoding="utf-8")
    out = mod.build_overview(src, generated_at="2026-12-16T00:00:00+0800")
    assert out["schema"] == "rads-phase82-attributes-overview-v1"
    assert list(out["dimensions"]) == ["nature", "sentiment", "response_efficiency", "response_mode"]
    nature = out["dimensions"]["nature"]
    assert nature["label"] == "诉求性质"
    assert nature["distribution"][0] == {"label": "投诉", "count": 6, "share_pct": 60.0}
    assert out["limitations"] == ["No human gold"]
    out_path = tmp_path / "statistics" / "attributes_overview.json"
    out_path.parent.mkdir(parents=True, exist_ok=True)
    out_path.write_text(json.dumps(out, ensure_ascii=False), encoding="utf-8")
    assert out_path.exists()


class _FakeService:
    def __init__(self, cfg):
        self.cfg = cfg

    def ensure(self):
        return self


def test_attributes_endpoint_present_and_absent(tmp_path: Path):
    stats = tmp_path / "statistics"
    stats.mkdir()
    payload = {"schema": "rads-phase82-attributes-overview-v1", "dimensions": {"nature": {"label": "诉求性质"}}, "limitations": ["AI ref"]}
    (stats / "attributes_overview.json").write_text(json.dumps(payload, ensure_ascii=False), encoding="utf-8")
    paths = Phase42Paths(data_root=tmp_path, release_root=tmp_path, cache_root=tmp_path, report_root=tmp_path, config_path=tmp_path / "cfg.yaml")
    cfg = Phase42Config(paths=paths, raw={"release": {"release_id": "rads-product-8.2.0-candidate", "statistics_version": "s", "taxonomy_version": "t", "template_version": "tp", "approval_status": "candidate_pending_approval", "manual_validation": "PENDING_MANUAL_VALIDATION"}, "outputs": {"statistics_dir": "statistics"}})
    app = FastAPI()
    register_attributes(app, _FakeService(cfg), lambda request: None)
    client = TestClient(app)
    r = client.get("/api/v1/attributes/overview")
    assert r.status_code == 200
    body = r.json()
    assert body["release_id"] == "rads-product-8.2.0-candidate"
    assert body["data"]["dimensions"]["nature"]["label"] == "诉求性质"
    assert body["limitations"] == ["AI ref"]
    (stats / "attributes_overview.json").unlink()
    r2 = client.get("/api/v1/attributes/overview")
    assert r2.status_code == 503
    b2 = r2.json()
    detail = (b2.get("error") or {}).get("detail") or b2.get("detail") or ""
    assert "expected statistics/attributes_overview.json" in detail


def _load_validator():
    path = PIPE / "scripts" / "rads_validate_phase82_release.py"
    spec = importlib.util.spec_from_file_location("rads_validate_phase82_release", path)
    mod = importlib.util.module_from_spec(spec)
    assert spec.loader is not None
    spec.loader.exec_module(mod)
    return mod


def _make_min_release(tmp_path: Path) -> Path:
    import shutil
    (tmp_path / "configs").mkdir(parents=True, exist_ok=True)
    (tmp_path / "statistics").mkdir(parents=True, exist_ok=True)
    shutil.copy2(PIPE / "configs" / "rads_v82_candidate.yaml", tmp_path / "configs" / "rads_v82_candidate.yaml")
    shutil.copy2(PIPE / "configs" / "taxonomy_phase82_v01.yaml", tmp_path / "configs" / "taxonomy_phase82_v01.yaml")
    attrs = {"schema": "rads-phase82-attributes-overview-v1", "dimensions": {k: {"key": k} for k in ("nature", "sentiment", "response_efficiency", "response_mode")}, "limitations": []}
    (tmp_path / "statistics" / "attributes_overview.json").write_text(json.dumps(attrs, ensure_ascii=False), encoding="utf-8")
    return tmp_path


def test_phase82_release_validator_skeleton_is_data_pending(tmp_path: Path):
    mod = _load_validator()
    rel = _make_min_release(tmp_path)
    res = mod.validate_release(rel)
    assert res["status"] == "DATA_PENDING"
    assert res["taxonomy"]["l1"] == 18 and res["taxonomy"]["l2"] == 158
    assert res["issues"] == []
    assert len(res["required_files"]["missing"]) == 21
    assert res["attributes"]["dims"] == ["nature", "sentiment", "response_efficiency", "response_mode"]


def test_phase82_release_validator_rejects_legacy_topic_ids(tmp_path: Path):
    import pyarrow as pa
    import pyarrow.parquet as pq
    mod = _load_validator()
    rel = _make_min_release(tmp_path)
    tbl = pa.table({"v3_topic_l1_id": ["c01"], "v3_topic_l2_id": ["c01s01"], "messages": [1]})
    pq.write_table(tbl, rel / "statistics" / "city_quarter_index.parquet")
    res = mod.validate_release(rel)
    assert res["status"] == "FAIL"
    assert res["topic_id_scan"]["legacy_topic_ids_found"] == ["c01", "c01s01"]
    assert any("legacy" in i for i in res["issues"])


def test_attributes_overview_matches_candidate_schema(tmp_path: Path):
    jsonschema = pytest.importorskip("jsonschema")
    mod = _load_builder()
    source = {
        "limitations": ["No human gold"],
        "dimensions": {
            "nature": {"sample_n": 10, "distribution_ai_pass1": {"投诉": 6, "咨询": 4}, "sft_dev_vs_ai_ref": 0.925},
            "sentiment": {"sample_n": 10, "distribution_ai_pass1": {"负面": 7, "中性": 3}, "sft_dev_vs_ai_ref": 0.92},
            "response_efficiency": {"metric_name": "已记录回复时间差", "duration_nonnegative": {"n": 100, "median_days": 4.0}},
            "response_mode": {"n": 20, "final_label_counts": {"政策解释": 8, "已采取措施": 2}, "final_is_applicable_rate": 0.9},
        },
    }
    src = tmp_path / "four.json"
    src.write_text(json.dumps(source, ensure_ascii=False), encoding="utf-8")
    out = mod.build_overview(src, generated_at="2026-12-16T00:00:00+0800")
    schema = json.loads((PIPE / "contracts" / "PHASE82_ATTRIBUTES_OVERVIEW_SCHEMA_V1.json").read_text(encoding="utf-8"))
    jsonschema.Draft202012Validator(schema).validate(out)
    assert (PIPE / "contracts" / "PHASE82_CANDIDATE_CONTRACT_V1.md").exists()


def test_phase82_v01_labels_merge_preserves_legacy_and_flags_unmatched(tmp_path: Path):
    import importlib.util
    import polars as pl
    spec = importlib.util.spec_from_file_location("rads_merge_phase82_v01_labels", PIPE / "scripts" / "rads_merge_phase82_v01_labels.py")
    mod = importlib.util.module_from_spec(spec)
    assert spec.loader is not None
    spec.loader.exec_module(mod)
    labels = pl.DataFrame({
        "pid": [mod.make_pid("m1"), mod.make_pid("m2"), mod.make_pid("m3")],
        "l1_id": ["L01", "L05", "L17"], "l2_id": ["T001", "T037", "T158"],
        "l2_name": ["商品房交易与一般交付", "公交地铁", "政务网站服务"],
        "v3_status": ["ok", "flagged", "ok"], "parse_ok": [True, True, False],
        "legal_l2": [True, True, False], "mean_logprob": [-0.1, -0.2, -0.5],
    })
    facts = pl.DataFrame({
        "message_id": ["m1", "m2", "m-unmatched"],
        "v3_topic_l1_id": ["c01", "c05", "c02"], "v3_topic_l2_id": ["c01s01", "c05s01", "c02s01"],
        "v3_status": ["ok", "flagged", "ok"], "has_v3_topic": [True, True, True],
        "v3_model_confidence": [0.9, 0.5, 0.8], "v3_predicted_type": ["投诉", "咨询", "建议"],
        "v3_ctype_status": ["ok", "ok", "ok"], "statistics_eligible": [True, True, True],
    })
    prepared = labels.rename({"v3_status": "label_v3_status", "parse_ok": "v01_parse_ok", "legal_l2": "v01_legal_l2", "mean_logprob": "v01_mean_logprob"}).select(["pid", "l1_id", "l2_id", "label_v3_status", "v01_parse_ok", "v01_legal_l2", "v01_mean_logprob"])
    out, report = mod.merge_facts(facts, prepared)
    assert report["rows"] == 3 and report["matched_rows"] == 2 and report["unmatched_rows"] == 1
    assert report["ok_rows"] == 1 and report["flagged_rows"] == 1
    rows = {r["message_id"]: r for r in out.to_dicts()}
    assert rows["m1"]["v3_topic_l1_id"] == "L01" and rows["m1"]["v3_topic_l2_id"] == "T001"
    assert rows["m1"]["v3_status"] == "ok" and rows["m1"]["legacy_v3_topic_l1_id"] == "c01"
    assert rows["m2"]["v3_status"] == "flagged"
    assert rows["m-unmatched"]["v3_status"] == "not_in_rescan_pool"
    assert rows["m-unmatched"]["v3_topic_l1_id"] is None and rows["m-unmatched"]["has_v3_topic"] is False
    assert rows["m1"]["v3_predicted_type"] == "投诉" and rows["m1"]["v3_release_id"] == mod.DEFAULT_RELEASE_ID

