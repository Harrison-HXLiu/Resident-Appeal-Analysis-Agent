from __future__ import annotations

import hashlib
import json
from pathlib import Path

import numpy as np
import pandas as pd
import pytest

from national_agent.classification.dataset import SplitConfig, grouped_split, input_scope_for_path, stream_sample, validate_training_frame, write_pilot_release
from national_agent.classification.gates import DeepSeekBackend, GateError, LocalEmbeddingBackend
from national_agent.classification.ml import TfidfClassifier, evaluate_approved
from national_agent.classification.rules import RuleClassifier
from national_agent.classification.taxonomy import Taxonomy, TaxonomyError


@pytest.fixture(scope="module")
def taxonomy() -> Taxonomy:
    return Taxonomy.load()


def test_input_scope_names_are_consistent() -> None:
    assert input_scope_for_path(r"D:\rads\warehouse\silver\messages") == "pipeline_full"
    assert input_scope_for_path("warehouse/silver/messages/") == "pipeline_full"
    assert input_scope_for_path("_phase1_evidence/pipeline/sample/warehouse/silver/messages") == "pipeline_sample"
    assert input_scope_for_path("some/other/explicit/silver") == "silver"


def test_exact_user_supplied_18_labels_and_candidate_status(taxonomy: Taxonomy) -> None:
    assert taxonomy.names == (
        "住房", "城市规划建设与更新", "城市管理", "公用事业", "交通出行", "教育", "医疗",
        "社会保障与社会救助", "劳动就业收入", "环境污染", "公共安全", "市场监管与消费维权",
        "金融理财", "文体旅游", "农业农村", "民政与社会事务", "政务服务", "其他/综合",
    )
    assert taxonomy.version == "phase1-candidate-0.1.0"
    assert taxonomy.status == "candidate"
    assert all(label.definition_status == "pending_approval" for label in taxonomy.labels)
    assert all(secondary["status"] == "pending_approval" for label in taxonomy.labels for secondary in label.candidate_secondary)
    assert all(not row["is_gold"] for row in taxonomy.dictionary_rows())
    required = {"label_id", "label_name", "parent_id", "definition", "include_examples", "exclude_examples", "ambiguous_labels", "version", "approval_status"}
    for row in taxonomy.dictionary_rows():
        assert required <= set(row)
        assert row["approval_status"] == "pending_approval"
        assert row["include_examples"] == [] and row["exclude_examples"] == []


def test_suzhou_13_mapping_preserves_raw_and_never_claims_gold(taxonomy: Taxonomy) -> None:
    assert len(taxonomy.suzhou_mappings) == 13
    mapped = taxonomy.map_suzhou("医疗卫生")
    assert mapped["target_label_ids"] == ["c07_healthcare"]
    assert mapped["is_gold"] is False
    unknown = taxonomy.map_suzhou("未知来源类型")
    assert unknown["mapping_type"] == "unmapped"
    assert unknown["primary_label_id"] is None


def test_rules_a_b_reject_short_text_and_do_not_use_reply(taxonomy: Taxonomy) -> None:
    for rule in ("A", "B"):
        classifier = RuleClassifier(taxonomy, rule)
        empty = classifier.classify("", "")
        assert empty.classification_status == "unclassified"
        assert empty.label_id is None
        housing = classifier.classify("小区物业与开发商延期交房纠纷", "请协调处理房屋交付和物业收费问题")
        assert housing.label_id == "c01_housing"
        assert housing.review_status == "weak_labeled"
        assert housing.is_gold is False
        reply_only = classifier.classify("", "", "医院学校公交供水燃气全部问题")
        assert reply_only.classification_status == "unclassified"


def test_rule_b_exclusions_and_safety_priority(taxonomy: Taxonomy) -> None:
    classifier = RuleClassifier(taxonomy, "B")
    result = classifier.classify("请求修复地铁站台并优化公交线路", "公共交通服务问题，与城市道路建设无关")
    assert result.label_id in {"c05_transport", "c02_urban_planning_construction_renewal"}
    safety = classifier.classify("小区发生火灾存在安全隐患", "请消防部门立即处理，保障居民人身安全")
    assert safety.label_id == "c11_public_safety"
    assert safety.score_type == "rule_weight_not_probability"


def _synthetic_rows(count: int = 2100) -> pd.DataFrame:
    topics = [
        ("小区物业延期交房", "开发商与物业交付纠纷请协调处理"),
        ("学校入学与学区划分", "请教育部门说明入学政策和学区安排"),
        ("医院医保报销问题", "请医疗部门说明医保结算和药品价格"),
        ("公交线路与停车问题", "交通拥堵和公交站台服务需要改善"),
    ]
    rows = []
    for index in range(count):
        title, body = topics[index % len(topics)]
        rows.append({
            "record_id": f"r{index}", "message_id": f"m{index}",
            "source_observation_id": f"o{index}", "platform_key": f"p{index % 2}",
            "source_city_code": f"city{index % 2}", "source_city_name": f"城市{index % 2}",
            "message_date": pd.Timestamp("2026-01-15") + pd.Timedelta(days=index % 80),
            "title": title, "body": body, "department": "测试部门", "raw_category": "咨询",
            "content_hash": f"h{index}", "identity_key": f"identity{index // 2}",
            "version_no": 1, "dedupe_reason": None, "is_current": True, "quality_flags": [],
        })
    return pd.DataFrame(rows)


def test_stream_sample_stratification_and_no_raw_evidence(tmp_path: Path, taxonomy: Taxonomy) -> None:
    frame = _synthetic_rows()
    frame.loc[0, "is_current"] = False
    frame.loc[1, "message_date"] = pd.Timestamp("2027-01-01")
    frame.loc[2, "quality_flags"] = ["future_message_date"]
    path = tmp_path / "messages.parquet"
    frame.to_parquet(path, index=False)
    config = SplitConfig(target_rows=2000, max_candidates=2100, review_candidates=300, max_per_stratum=600)
    sampled, manifest = stream_sample([path], taxonomy, config)
    assert manifest["rows_scanned"] == 2100
    assert manifest["skipped_noncurrent_versions"] == 1
    assert manifest["skipped_future_dates"] == 2
    assert manifest["audit_date"] == "2026-12-01"
    assert manifest["strict_current_errors"] == 0
    assert not {"m0", "m1", "m2"} & set(sampled["message_id"])
    assert len(sampled) >= 2000
    assert manifest["weak_label_only"] is True
    assert manifest["is_gold"] is False
    assert "title" not in sampled.columns and "body" not in sampled.columns
    assert "title_redacted" in sampled.columns
    assert set(sampled["review_status"]) == {"pending_review"}


def test_benchmark_skips_false_current_rows(tmp_path: Path, taxonomy: Taxonomy) -> None:
    from national_agent.classification.benchmark import measure_real_throughput

    frame = _synthetic_rows(12)
    frame.loc[0, "is_current"] = False
    path = tmp_path / "false_current.parquet"
    frame.to_parquet(path, index=False)
    report = measure_real_throughput([path], taxonomy, sizes=[10])
    assert report["available_input_rows"] == 11
    assert report["measurements"][0]["actual_rows"] == 10


def test_benchmark_rejects_null_current_rows(tmp_path: Path, taxonomy: Taxonomy) -> None:
    from national_agent.classification.benchmark import measure_real_throughput

    frame = _synthetic_rows(12)
    frame["is_current"] = None
    path = tmp_path / "null_current.parquet"
    frame.to_parquet(path, index=False)
    with pytest.raises(ValueError, match="strict is_current"):
        measure_real_throughput([path], taxonomy, sizes=[10])


def test_release_split_column_prevents_pilot_all_training_leakage(tmp_path: Path) -> None:
    frame = _synthetic_rows(1200)
    splits, manifest = grouped_split(frame, SplitConfig(target_rows=2000, max_candidates=2000, review_candidates=400))
    write_pilot_release(splits, manifest, tmp_path)
    pilot_all = pd.read_parquet(tmp_path / "pilot_all.parquet")
    train = pd.read_parquet(tmp_path / "train.parquet")
    assert set(pilot_all["split"]) == {"train", "validation", "test", "review_candidates"}
    assert set(train["split"]) == {"train"}
    validate_training_frame(train)
    with pytest.raises(ValueError, match="only split=train"):
        validate_training_frame(pilot_all)
    with pytest.raises(ValueError, match="explicit split"):
        validate_training_frame(frame)


def test_stream_sample_requires_current_column_and_non_null_true(tmp_path: Path, taxonomy: Taxonomy) -> None:
    config = SplitConfig(target_rows=2000, max_candidates=2000, review_candidates=300)
    missing = _synthetic_rows(12).drop(columns=["is_current"])
    missing_path = tmp_path / "missing.parquet"
    missing.to_parquet(missing_path, index=False)
    with pytest.raises(ValueError, match="is_current"):
        stream_sample([missing_path], taxonomy, config)
    null_frame = _synthetic_rows(12)
    null_frame["is_current"] = None
    null_path = tmp_path / "null.parquet"
    null_frame.to_parquet(null_path, index=False)
    with pytest.raises(ValueError, match="strict is_current"):
        stream_sample([null_path], taxonomy, config)


def test_grouped_split_prevents_identity_and_content_leakage(taxonomy: Taxonomy) -> None:
    frame = _synthetic_rows(1200)
    # Two different identities deliberately share content and must stay together.
    frame.loc[1, "content_hash"] = frame.loc[0, "content_hash"]
    config = SplitConfig(target_rows=2000, max_candidates=2000, review_candidates=400)
    splits, manifest = grouped_split(frame, config)
    assert set(splits) == {"train", "validation", "test", "review_candidates"}
    assert sum(len(item) for item in splits.values()) == len(frame)
    assert all(value == 0 for value in manifest["identity_group_overlaps"].values())
    assert all(value == 0 for value in manifest["content_hash_overlap_check"].values())
    assert manifest["review_candidates_is_gold"] is False
    assert manifest["review_candidates_actual_rows"] == 400
    assert manifest["accuracy_claim_permitted"] is False


def test_grouped_split_refuses_oversized_single_review_group() -> None:
    frame = _synthetic_rows(1200)
    frame["identity_key"] = "one-unsplittable-group"
    with pytest.raises(ValueError, match="300-500"):
        grouped_split(frame, SplitConfig(target_rows=2000, max_candidates=2000, review_candidates=400))


def test_redaction_in_release_sample(tmp_path: Path, taxonomy: Taxonomy) -> None:
    frame = _synthetic_rows(12)
    frame.loc[0, "body"] = "请联系13800138000反映小区物业问题"
    path = tmp_path / "messages.parquet"
    frame.to_parquet(path, index=False)
    sampled, _ = stream_sample([path], taxonomy, SplitConfig(target_rows=2000, max_candidates=2000, review_candidates=300, max_per_stratum=20))
    phone_row = sampled.loc[sampled["message_id"] == "m0"].iloc[0]
    assert "13800138000" not in phone_row["body_redacted"]
    assert "手机号码已脱敏" in phone_row["body_redacted"]


@pytest.mark.parametrize("kind", ["logistic_regression", "linear_svc"])
def test_numpy_tfidf_fallback_trains_and_predicts(taxonomy: Taxonomy, kind: str) -> None:
    texts, labels = [], []
    for _ in range(12):
        texts.extend(["小区物业延期交房问题", "开发商交付房屋需要协调"])
        labels.extend(["c01_housing", "c01_housing"])
        texts.extend(["学校入学学区划分咨询", "教育部门请说明招生政策"])
        labels.extend(["c06_education", "c06_education"])
        texts.extend(["医院医保药品报销问题", "医疗部门请说明看病结算"])
        labels.extend(["c07_healthcare", "c07_healthcare"])
    model = TfidfClassifier(taxonomy, kind=kind, backend="numpy")
    model.fit(texts, labels)
    results = model.predict(["小区物业开发商交房问题", "学校入学学区政策咨询"])
    assert model.backend == "numpy"
    assert model.metadata["accuracy_claimed"] is False
    assert results[0].label_id == "c01_housing"
    assert results[1].label_id == "c06_education"
    assert all(result.is_gold is False for result in results)
    assert model.model_version.startswith("tfidf-char13-")


def test_sklearn_backend_when_isolated_environment_available(taxonomy: Taxonomy) -> None:
    pytest.importorskip("sklearn")
    texts = ["小区物业交房", "开发商交付房屋"] * 8 + ["学校入学学区", "教育招生政策"] * 8
    labels = ["c01_housing"] * 16 + ["c06_education"] * 16
    model = TfidfClassifier(taxonomy, backend="sklearn")
    model.fit(texts, labels)
    assert model.backend == "sklearn"
    assert model.predict(["小区物业交房问题"])[0].label_id == "c01_housing"


def test_approved_gold_evaluation_does_not_accept_weak_labels(taxonomy: Taxonomy) -> None:
    classifier = RuleClassifier(taxonomy, "B")
    predictions = [classifier.classify("小区物业交房问题", None)]
    with pytest.raises(ValueError):
        evaluate_approved(predictions, [], taxonomy)
    report = evaluate_approved(predictions, ["c01_housing"], taxonomy)
    assert report["evaluation_status"] == "approved_gold_only"
    assert report["n"] == 1


def test_embedding_gate_fails_closed_without_local_model(tmp_path: Path) -> None:
    status = LocalEmbeddingBackend.gate(tmp_path / "missing")
    assert status.status == "BLOCKED"
    with pytest.raises(GateError):
        LocalEmbeddingBackend(tmp_path / "missing").encode(["测试文本"])
    with pytest.raises(GateError):
        LocalEmbeddingBackend(tmp_path, allow_network=True)


def test_deepseek_gate_denies_remote_and_unapproved_requests(taxonomy: Taxonomy) -> None:
    assert DeepSeekBackend.gate().status == "BLOCKED"
    assert DeepSeekBackend.gate("https://api.deepseek.com", offline_approved=True).status == "BLOCKED"
    assert DeepSeekBackend.gate("http://127.0.0.1:11434", offline_approved=True).status == "BLOCKED"
    with pytest.raises(GateError):
        DeepSeekBackend("https://api.deepseek.com", offline_approved=True).classify(["测试文本"], taxonomy)


def test_real_throughput_report_covers_rule_and_trained_tfidf(tmp_path: Path, taxonomy: Taxonomy) -> None:
    from national_agent.classification.benchmark import measure_real_throughput

    frame = _synthetic_rows(80)
    path = tmp_path / "messages.parquet"
    frame.to_parquet(path, index=False)
    texts = [f"{row.title}\n{row.body}" for row in frame.itertuples()]
    labels = [RuleClassifier(taxonomy, "B").classify(row.title, row.body).label_id for row in frame.itertuples()]
    model = TfidfClassifier(taxonomy, backend="numpy")
    model.fit(texts, labels)
    artifact = tmp_path / "model.pkl"
    model.save(artifact)
    artifact_sha256 = hashlib.sha256(artifact.read_bytes()).hexdigest()
    loaded = TfidfClassifier.load(artifact, expected_sha256=artifact_sha256)
    assert loaded.backend == "numpy"
    with pytest.raises(ValueError, match="SHA256 mismatch"):
        TfidfClassifier.load(artifact, expected_sha256="0" * 64)
    report = measure_real_throughput([path], taxonomy, sizes=[10, 100], model_paths=[artifact], batch_size=16, model_hashes={str(artifact.resolve()): artifact_sha256})
    assert len(report["backends"]) == 2
    assert report["backends"][0]["backend"] == "rule_b"
    assert report["backends"][1]["backend_type"] == "tfidf"
    assert report["backends"][1]["artifact_sha256_verified"] is True
    for backend in report["backends"]:
        assert backend["measurements"][0]["actual_rows"] == 10
        assert backend["measurements"][1]["status"] == "insufficient_rows"
        for measurement in backend["measurements"]:
            assert {"elapsed_seconds", "rps", "peak_rss_mb"} <= set(measurement)
    assert report["accuracy_claimed"] is False
    # This in-memory/tmp-path fixture is only a unit test, never real benchmark evidence.


def test_deepseek_offline_fixture_redacts_and_never_uses_network(taxonomy: Taxonomy) -> None:
    class FixtureTransport:
        def __init__(self, score: float = 0.8) -> None:
            self.payload = None
            self.score = score

        def complete_json(self, endpoint: str, payload: dict) -> dict:
            self.payload = payload
            return {"items": [{"id": 0, "label_id": "c01_housing", "score": self.score}]}

    transport = FixtureTransport()
    backend = DeepSeekBackend("http://127.0.0.1:9", offline_approved=True, transport=transport)
    assert backend.gate(backend.endpoint, offline_approved=True, transport_present=True).status == "READY_LOCAL_ONLY"
    results = backend.classify(["请联系13800138000反映小区物业交房问题"], taxonomy)
    assert results[0].label_id == "c01_housing"
    assert results[0].is_gold is False
    assert "13800138000" not in transport.payload["items"][0]["text"]
    assert "手机号码已脱敏" in transport.payload["items"][0]["text"]
    low_transport = FixtureTransport(score=0.10)
    low_backend = DeepSeekBackend("http://127.0.0.1:9", offline_approved=True, transport=low_transport)
    low_result = low_backend.classify(["小区物业延期交房问题请协调处理"], taxonomy)[0]
    assert low_result.score == 0.10
    assert low_result.label_id is None
    assert low_result.classification_status == "unclassified"
    assert low_result.review_status == "pending_review"
    assert low_result.reject_reason == "below_threshold"
    assert low_result.is_gold is False
    assert DeepSeekBackend.gate().status == "BLOCKED"
    assert DeepSeekBackend.gate("https://api.deepseek.com", offline_approved=True).status == "BLOCKED"


def test_taxonomy_validation_rejects_wrong_count_and_unknown_mapping(taxonomy: Taxonomy) -> None:
    config = dict(taxonomy.config)
    config["labels"] = list(config["labels"])[:-1]
    with pytest.raises(TaxonomyError):
        Taxonomy(config)
    config = dict(taxonomy.config)
    config["suzhou_mapping"] = dict(config["suzhou_mapping"])
    config["suzhou_mapping"]["mappings"] = list(config["suzhou_mapping"]["mappings"])
    config["suzhou_mapping"]["mappings"][0] = {**config["suzhou_mapping"]["mappings"][0], "target_label_ids": ["not_a_label"]}
    with pytest.raises(TaxonomyError):
        Taxonomy(config)
