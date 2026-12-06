from __future__ import annotations

from pathlib import Path

import yaml

from national_agent.classification.taxonomy import Taxonomy

ROOT = Path(__file__).resolve().parents[1]
TAXONOMY_V1 = ROOT / "configs" / "taxonomy_v1_candidate.yaml"
CTYPE = ROOT / "configs" / "ctype_taxonomy.yaml"
EXPECTED_NAMES = [
    "住房", "城市规划建设与更新", "城市管理", "公用事业", "交通出行", "教育", "医疗",
    "社会保障与社会救助", "劳动就业收入", "环境污染", "公共安全", "市场监管与消费维权",
    "金融理财", "文体旅游", "农业农村", "民政与社会事务", "政务服务", "其他/综合",
]


def test_taxonomy_v1_preserves_level_one_names_and_order() -> None:
    taxonomy = Taxonomy.load(TAXONOMY_V1)
    assert taxonomy.version == "phase3-candidate-1.0.0"
    assert taxonomy.status == "candidate"
    assert taxonomy.approval_status == "pending_approval"
    assert [label.name for label in taxonomy.labels] == EXPECTED_NAMES
    assert [label.priority for label in taxonomy.labels] == list(range(1, 19))


def test_taxonomy_v1_label_fields_and_synthetic_examples() -> None:
    taxonomy = Taxonomy.load(TAXONOMY_V1)
    for label in taxonomy.labels:
        assert label.definition_status == "pending_approval"
        assert label.approval_status == "pending_approval"
        assert label.definition
        assert label.inclusion_criteria
        assert label.exclusion_criteria
        assert label.adjacent_distinction
        assert label.include_examples and label.exclude_examples
        assert label.example_status == "synthetic_illustrative_not_real_resident_text"
        assert all(example.startswith("合成示例：") for example in label.include_examples + label.exclude_examples)
        assert label.label_id not in label.ambiguous_labels


def test_taxonomy_v1_secondary_labels_have_stable_parents_and_versions() -> None:
    taxonomy = Taxonomy.load(TAXONOMY_V1)
    secondary = [item for label in taxonomy.labels for item in label.candidate_secondary]
    assert len(secondary) == 115
    assert len({item["label_id"] for item in secondary}) == 115
    assert sum(1 for item in secondary if item["source"] == "pdf_issue_list") == 111
    assert sum(1 for item in secondary if item["source"] != "pdf_issue_list") == 4
    for label in taxonomy.labels:
        prefix = label.label_id.split("_")[0]
        for item in label.candidate_secondary:
            assert item["status"] == "pending_approval"
            assert item["approval_status"] == "pending_approval"
            assert item["label_id"].startswith(prefix + "s")
            assert item["version"] == "1.0.0-candidate"


def test_ctype_taxonomy_is_separate_and_pending() -> None:
    config = yaml.safe_load(CTYPE.read_text(encoding="utf-8"))
    assert config["ctype_status"] == "candidate"
    assert config["approval_status"] == "pending_approval"
    assert config["ctype_taxonomy_version"] == "ctype-candidate-1.0.0"
    assert config["policy"]["single_primary_ctype"] is True
    assert config["policy"]["keep_ctype_raw"] is True
    assert config["policy"]["platform_category_is_not_ground_truth"] is True
    names = [item["name"] for item in config["labels"]]
    assert names == ["投诉", "咨询", "建议", "求助", "表扬感谢", "其他"]
    assert all(item["approval_status"] == "pending_approval" for item in config["labels"])
