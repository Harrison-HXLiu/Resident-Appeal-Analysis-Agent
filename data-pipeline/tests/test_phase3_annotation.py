from __future__ import annotations

import json
from pathlib import Path

import pandas as pd
import pytest

from national_agent.classification.annotation import (
    AnnotationBuildConfig,
    AnnotationError,
    _group_rows,
    _leakage_report,
    _simhash_bands,
    build_annotation_release,
    compute_agreement,
    compute_classification_input_hash,
    compute_model_input_hash,
    export_annotation_tasks,
    freeze_golden_test,
    load_low_frequency_targets,
    validate_annotation_rows,
)
from national_agent.classification.taxonomy import Taxonomy

ROOT = Path(__file__).resolve().parents[1]
TAXONOMY = ROOT / "configs" / "taxonomy_v1_candidate.yaml"
LOW_FREQUENCY = ROOT / "configs" / "annotation_low_frequency_l2.yaml"
TOPICS = [
    "小区连续停水，物业不处理，请尽快维修供水设施",
    "道路破损严重，路灯不亮，居民夜间出行困难",
    "工地夜间施工噪音扰民，扬尘污染严重",
    "医保报销手续繁琐，窗口工作人员态度不好",
    "学校周边交通拥堵，接送孩子存在安全隐患",
    "垃圾清运不及时，社区环境脏乱差",
    "老旧小区加装电梯推进缓慢，居民意见很大",
    "拖欠农民工工资，多次讨薪无果",
    "河道水质发黑发臭，怀疑企业偷排污水",
    "停车位不足，车辆乱停乱放占用消防通道",
]


def _config(**overrides) -> AnnotationBuildConfig:
    values = dict(
        dev_rows=30, validation_rows=10, golden_rows=50, review_rows=10,
        low_frequency_rows=0, ambiguity_rows=0, cross_city_rows=10, cross_time_rows=10,
        holdout_city_count=1, holdout_quarter="2024Q3", min_holdout_city_rows=100,
        buffer_multiplier=1.5,
    )
    values.update(overrides)
    return AnnotationBuildConfig(**values)


def _make_overlay(root: Path, pilot_ids: set[str] | None = None) -> Path:
    root.mkdir(parents=True, exist_ok=True)
    rows = []
    sequence = 0
    for city in ("110000", "320500"):
        for quarter in ("2024Q2", "2024Q3"):
            month = 4 if quarter.endswith("Q2") else 7
            for index in range(120):
                sequence += 1
                title = TOPICS[sequence % len(TOPICS)]
                token = "".join(chr(65 + (sequence // 26**power) % 26) for power in range(8))
                content = f"{title}，事项编号Case{token}{sequence:05d}，复核标记{token}，请有关部门核实处理。"
                row = {
                    "message_id": f"msg-{sequence:06d}",
                    "content_hash": f"content-{sequence:06d}",
                    "title_masked": title,
                    "content_masked": content,
                    "city_code": city,
                    "post_date": pd.Timestamp(f"{quarter[:4]}-{month:02d}-15"),
                    "ctype_raw": "投诉" if sequence % 3 else "咨询",
                    "schema_version": "overlay-1.0.0",
                    "cleaning_version": "clean-1.0.0",
                    "classification_status": "pending",
                    "reply_masked": "",
                    "privacy_version": "phase2-privacy-v0.2.2-candidate",
                    "source_content_hash": f"source-{sequence:06d}",
                    "privacy_status": "masked",
                }
                row["classification_input_hash"] = compute_classification_input_hash(
                    row, title, content, ""
                )
                rows.append(row)
    frame = pd.DataFrame(rows)
    frame.to_parquet(root / "part-00000.parquet", index=False)
    (root / "manifest.json").write_text(json.dumps({
        "rows_written": len(frame),
        "privacy_version": "phase2-privacy-v0.2.2-candidate",
    }, ensure_ascii=False), encoding="utf-8")
    return root


def _make_pilot(path: Path, overlay: Path) -> Path:
    source = pd.read_parquet(overlay / "part-00000.parquet")
    frame = pd.concat([
        group.head(10) for _, group in source.groupby("city_code", sort=True)
    ], ignore_index=True)
    frame["split"] = ["review_candidates"] * 5 + ["train"] * 5 + ["review_candidates"] * 5 + ["train"] * 5
    frame["title_redacted"] = frame["title_masked"] + " 旧版"
    frame["body_redacted"] = frame["content_masked"] + " 旧版正文"
    frame["weak_label_id"] = "c17s06"
    frame["weak_label_score"] = 0.5
    frame["rule_model_version"] = "rule-b-0.2.0"
    frame["taxonomy_version"] = "phase1-candidate-0.1.0"
    frame["source_city_name"] = "合成市"
    frame["message_date"] = frame["post_date"]
    frame.to_parquet(path, index=False)
    return path


def _build(tmp_path: Path, pilot: bool = False, **overrides) -> tuple[dict, Path, Path]:
    overlay = _make_overlay(tmp_path / "overlay")
    pilot_path = _make_pilot(tmp_path / "pilot_all.parquet", overlay) if pilot else None
    output = tmp_path / "release"
    taxonomy = Taxonomy.load(TAXONOMY)
    manifest = build_annotation_release(
        overlay, output, taxonomy, pilot_path, LOW_FREQUENCY, _config(**overrides)
    )
    return manifest, output, overlay


def test_classification_input_hash_matches_contract() -> None:
    row = {
        "city_code": "110000", "post_date": "2024-07-15", "ctype_raw": "投诉",
        "schema_version": "overlay-1.0.0", "cleaning_version": "clean-1.0.0",
        "privacy_version": "phase2-privacy-v0.2.2-candidate",
    }
    first = compute_classification_input_hash(row, "标题", "正文", "回复")
    second = compute_classification_input_hash(dict(reversed(list(row.items()))), "标题", "正文", "回复")
    assert first == second
    assert len(first) == 64


def test_build_release_is_pending_and_hash_verified(tmp_path: Path) -> None:
    manifest, output, _ = _build(tmp_path)
    assert manifest["status"] == "PENDING_MANUAL_ANNOTATION"
    assert manifest["manual_annotation_count"] == 0
    assert manifest["manual_approval_claimed"] is False
    assert manifest["is_gold"] is False
    assert manifest["hash_verification"]["classifier_input_hash_mismatches"] == 0
    assert manifest["hash_verification"]["selected_rows"] > 0
    assert manifest["leakage_control"]["status"] == "PASS"
    assert manifest["leakage_control"]["cross_split_group_overlaps"] == 0
    assert manifest["split_policy"]["golden_never_used_for_tuning"] is True
    assert manifest["counts"]["dev"] > 0
    assert manifest["counts"]["validation"] > 0
    assert manifest["counts"]["golden_candidate"] > 0
    frame = pd.read_parquet(output / "annotation_all.parquet")
    assert set(frame["annotation_status"]) == {"pending"}
    assert set(frame["is_gold"]) == {False}
    assert "reply_masked" not in frame.columns
    for row in frame.to_dict("records"):
        recomputed = compute_classification_input_hash(
            row, row["title_masked"], row["content_masked"], ""
        )
        assert recomputed == row["classification_input_hash"]
        assert row["model_input_version"] == "title-content-v1"
        assert row["model_input_hash"] == compute_model_input_hash(
            row["title_masked"], row["content_masked"], row["privacy_version"]
        )
    assert compute_model_input_hash("标题", "正文", "privacy-v1") != compute_model_input_hash(
        "标题", "正文", "privacy-v2"
    )
    manifest_file = json.loads((output / "annotation_dataset_manifest.json").read_text(encoding="utf-8"))
    assert manifest_file["release_id"] == manifest["release_id"]


def test_legacy_pilot_is_reconciled_and_stale_text_rebuilt(tmp_path: Path) -> None:
    manifest, output, _ = _build(tmp_path, pilot=True)
    assert manifest["legacy_pilot"]["pilot_rows"] == 20
    assert manifest["legacy_pilot"]["matched_overlay_rows"] == 20
    assert manifest["legacy_pilot"]["missing_overlay_rows"] == 0
    assert manifest["legacy_pilot"]["classification_input_hash_present_in_pilot"] is False
    assert manifest["legacy_pilot"]["text_status"]["expired_text_rebuilt"] == 20
    assert manifest["legacy_pilot"]["final_rows"] == 19
    assert manifest["legacy_pilot"]["final_rows_by_split"] == {
        "dev": 4, "golden_candidate": 5, "review_candidates": 10,
    }
    reconciliation = pd.read_csv(output / "legacy_pilot_reconciliation.csv", dtype=str, keep_default_na=False)
    assert len(reconciliation) == 19
    assert set(reconciliation["legacy_text_status"]) == {"expired_text_rebuilt"}
    assert set(reconciliation["legacy_input_status"]) == {"expired_text_rebuilt"}
    assert set(reconciliation["current_weak_label_id"]) != {""}
    assert "old" not in " ".join(reconciliation.columns)


def test_review_candidates_are_pending_and_not_gold(tmp_path: Path) -> None:
    manifest, output, _ = _build(tmp_path, pilot=True)
    review = pd.read_parquet(output / "review_candidates.parquet")
    assert len(review) == 10
    assert set(review["annotation_status"]) == {"pending"}
    assert set(review["is_gold"]) == {False}
    assert set(review["manual_annotation_status"]) == {"not_started"}
    assert manifest["split_policy"]["review_candidates_are_not_gold"] is True


def test_export_tasks_are_blind_and_validate(tmp_path: Path) -> None:
    _, output, _ = _build(tmp_path)
    taxonomy = Taxonomy.load(TAXONOMY)
    tasks_dir = tmp_path / "tasks"
    task_manifest = export_annotation_tasks(output, tasks_dir)
    assert task_manifest["include_preannotation"] is False
    tasks = pd.read_csv(tasks_dir / "annotator_a_tasks.csv", dtype=str, keep_default_na=False)
    assert "weak_label_id" not in tasks.columns
    assert "preannotation_source" not in tasks.columns
    assert len(tasks) == len(pd.read_parquet(output / "annotation_all.parquet"))

    label_id = taxonomy.labels[0].label_id
    sample = tasks.head(2).copy()
    sample["annotator_id"] = "annotator_a"
    sample["annotation_version"] = "v1"
    sample["primary_l1_id"] = label_id
    sample["ctype_gold"] = "ctype_complaint"
    sample["confidence"] = "0.9"
    sample["annotation_status"] = "submitted"
    sample["is_gold"] = "False"
    sample["annotation_source"] = "human"
    valid = validate_annotation_rows(sample, output, taxonomy)
    assert valid["status"] == "PASS", valid["errors"]

    invalid = sample.copy()
    invalid.loc[invalid.index[0], "is_gold"] = "True"
    failed = validate_annotation_rows(invalid, output, taxonomy)
    assert failed["status"] == "FAIL"
    assert "gold_requires_human_adjudication" in {item["code"] for item in failed["errors"]}


def test_agreement_and_freeze_require_complete_human_adjudication(tmp_path: Path) -> None:
    _, output, _ = _build(tmp_path)
    taxonomy = Taxonomy.load(TAXONOMY)
    golden = pd.read_parquet(output / "golden_candidate.parquet")
    label_id = taxonomy.labels[0].label_id

    agreement_rows = []
    for position, item in enumerate(golden.itertuples()):
        agreed_label = taxonomy.labels[position % len(taxonomy.labels)].label_id
        for annotator in ("annotator_a", "annotator_b"):
            agreement_rows.append({
                "message_id": item.message_id, "annotator_id": annotator,
                "primary_l1_id": agreed_label,
            })
    agreement_frame = pd.DataFrame(agreement_rows)
    agreement = compute_agreement(agreement_frame, taxonomy)
    assert agreement["status"] == "COMPUTED"
    assert agreement["observed_agreement"] == 1.0
    assert agreement["cohen_kappa_primary_l1"] == 1.0
    single = compute_agreement(pd.DataFrame([
        {"message_id": "m1", "annotator_id": "annotator_a", "primary_l1_id": label_id},
    ]), taxonomy)
    assert single["status"] == "INSUFFICIENT_ANNOTATORS"
    duplicate = compute_agreement(pd.DataFrame([
        {"message_id": "m1", "annotator_id": "annotator_a", "primary_l1_id": label_id},
        {"message_id": "m1", "annotator_id": "annotator_b", "primary_l1_id": label_id},
        {"message_id": "m2", "annotator_id": "annotator_a", "primary_l1_id": label_id},
    ]), taxonomy)
    assert duplicate["status"] == "COMPUTED"
    assert duplicate["n"] == 1
    assert duplicate["skipped_single_annotation"] == 1
    annotator_a_path = tmp_path / "annotator_a.csv"
    annotator_b_path = tmp_path / "annotator_b.csv"
    agreement_frame[agreement_frame["annotator_id"] == "annotator_a"].to_csv(annotator_a_path, index=False)
    agreement_frame[agreement_frame["annotator_id"] == "annotator_b"].to_csv(annotator_b_path, index=False)

    def adjudication_frame(rows: pd.DataFrame) -> pd.DataFrame:
        values = rows[["message_id", "classification_input_hash", "privacy_version"]].copy()
        values = values.rename(columns={"classification_input_hash": "source_input_hash"})
        values["annotator_id"] = "annotator_a"
        values["adjudicator_id"] = "adjudicator_1"
        values["annotation_version"] = "v1"
        values["primary_l1_id"] = label_id
        values["primary_l2_id"] = ""
        values["ctype_gold"] = "ctype_complaint"
        values["confidence"] = "1.0"
        values["annotation_status"] = "adjudicated"
        values["is_gold"] = "True"
        values["annotation_source"] = "human"
        return values

    partial_path = tmp_path / "partial.csv"
    adjudication_frame(golden.head(2)).to_csv(partial_path, index=False)
    with pytest.raises(AnnotationError):
        freeze_golden_test(
            output, partial_path, tmp_path / "golden_test.parquet", taxonomy,
            [annotator_a_path, annotator_b_path],
        )

    complete_path = tmp_path / "complete.csv"
    adjudication_frame(golden).to_csv(complete_path, index=False)
    with pytest.raises(AnnotationError):
        freeze_golden_test(output, complete_path, tmp_path / "golden_test.parquet", taxonomy, [annotator_a_path])
    self_adjudicated = adjudication_frame(golden)
    self_adjudicated["adjudicator_id"] = "annotator_b"
    self_path = tmp_path / "self_adjudicated.csv"
    self_adjudicated.to_csv(self_path, index=False)
    with pytest.raises(AnnotationError):
        freeze_golden_test(
            output, self_path, tmp_path / "golden_test.parquet", taxonomy,
            [annotator_a_path, annotator_b_path],
        )
    frozen = freeze_golden_test(
        output, complete_path, tmp_path / "golden_test.parquet", taxonomy,
        [annotator_a_path, annotator_b_path],
    )
    assert frozen["status"] == "FROZEN"
    assert frozen["rows"] == len(golden)
    frozen_frame = pd.read_parquet(tmp_path / "golden_test.parquet")
    assert set(frozen_frame["gold_status"]) == {"human_adjudicated"}
    assert set(frozen_frame["is_gold"]) == {True}


def test_leakage_report_rejects_holdout_rows_in_tuning_splits() -> None:
    def row(message_id: str, city: str, post_date: str) -> dict:
        return {
            "message_id": message_id, "content_hash": f"content-{message_id}",
            "classification_input_hash": f"input-{message_id}",
            "normalized_text_hash": f"text-{message_id}",
            "simhash64": "", "simhash_bands": [], "city_code": city,
            "post_date": post_date, "title_masked": message_id,
            "content_masked": f"内容{message_id}",
        }

    clean = _leakage_report(
        {
            "dev": [row("a", "110000", "2024-06-15")],
            "validation": [row("b", "110000", "2024-10-15")],
            "golden_candidate": [row("c", "320500", "2024-08-15")],
        },
        ["320500"], "2024Q3",
    )
    assert clean["status"] == "PASS"
    leaked = _leakage_report(
        {
            "dev": [row("a", "320500", "2024-06-15")],
            "validation": [row("b", "110000", "2024-08-15")],
            "golden_candidate": [row("c", "320500", "2024-08-15")],
        },
        ["320500"], "2024Q3",
    )
    assert leaked["status"] == "FAIL"
    assert leaked["holdout_tuning_rows"] == {"dev": 1, "validation": 1}


def test_low_frequency_targets_exist_in_candidate_taxonomy() -> None:
    taxonomy = Taxonomy.load(TAXONOMY)
    secondary = {item["label_id"] for label in taxonomy.labels for item in label.candidate_secondary}
    targets = load_low_frequency_targets(LOW_FREQUENCY)
    assert len(targets) == 24
    assert {target["label_id"] for target in targets} <= secondary
    assert all(target["terms"] for target in targets)


def test_near_duplicate_bands_group_hamming_neighbours() -> None:
    first = "0f0f0f0f0f0f0f0f"
    second = "0f0f0f0f0f0f0f0e"
    third = "ffffffffffffffff"
    rows = [
        {
            "message_id": "a", "content_hash": "ca", "classification_input_hash": "ia",
            "normalized_text_hash": "ta", "simhash64": first, "simhash_bands": list(_simhash_bands(first)),
        },
        {
            "message_id": "b", "content_hash": "cb", "classification_input_hash": "ib",
            "normalized_text_hash": "tb", "simhash64": second, "simhash_bands": list(_simhash_bands(second)),
        },
        {
            "message_id": "c", "content_hash": "cc", "classification_input_hash": "ic",
            "normalized_text_hash": "tc", "simhash64": third, "simhash_bands": list(_simhash_bands(third)),
        },
    ]
    groups = _group_rows(rows)
    assert groups["a"] == groups["b"]
    assert groups["c"] != groups["a"]
