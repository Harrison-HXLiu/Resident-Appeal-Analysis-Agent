from __future__ import annotations

import json
from pathlib import Path

import yaml

from national_agent.classification.taxonomy import Taxonomy
from national_agent.collection.models import RawRecord
from national_agent.collection.normalize import normalize_record
from national_agent.pipeline.schema import REQUIRED_SILVER_FIELDS
from national_agent.registries.common import normalize_city

ROOT = Path(__file__).resolve().parents[1]
EXPECTED_LABELS = [
    "住房", "城市规划建设与更新", "城市管理", "公用事业", "交通出行", "教育", "医疗",
    "社会保障与社会救助", "劳动就业收入", "环境污染", "公共安全", "市场监管与消费维权",
    "金融理财", "文体旅游", "农业农村", "民政与社会事务", "政务服务", "其他/综合",
]


def test_city_normalization_preserves_name_characters() -> None:
    assert normalize_city("苏州市") == "苏州"
    assert normalize_city("杭州") == "杭州"
    assert normalize_city("广州市") == "广州"
    assert normalize_city("阿克苏地区") == "阿克苏"
    assert normalize_city("伊犁哈萨克自治州") == "伊犁哈萨克"
    assert normalize_city("开发区") == "开发区"
    assert normalize_city("鼓楼区") == "鼓楼区"


def test_taxonomy_primary_labels_match_user_order() -> None:
    taxonomy = Taxonomy.load(ROOT / "configs" / "taxonomy.yaml")
    assert [label.name for label in taxonomy.labels if label.level == 1] == EXPECTED_LABELS
    assert taxonomy.approval_status == "pending_approval"


def test_collection_silver_contract_uses_date_only_fields() -> None:
    raw = RawRecord(
        source_id="example.gov.cn:苏州",
        source_url="https://example.gov.cn/letters/1",
        external_id="1",
        published_at="2026-01-02 03:04:05",
        replied_at="2026-01-03 04:05:06",
        title="标题",
        content="正文",
        reply_content="回复",
        reply_unit="部门",
        category="咨询",
    )
    row = normalize_record(raw)
    assert row["message_date"] == "2026-01-02"
    assert row["reply_date"] == "2026-01-03"
    assert row["raw_extension"]["published_at"].startswith("2026-01-02T03:04:05")
    assert row["raw_extension"]["replied_at"].startswith("2026-01-03T04:05:06")
    assert set(REQUIRED_SILVER_FIELDS).issubset(row)


def test_api_contract_files_are_valid_json() -> None:
    for name in ("standard_message_schema.json", "city_report_schema.json", "map_index_schema.json"):
        payload = json.loads((ROOT / "src" / "national_agent" / "contracts" / name).read_text(encoding="utf-8"))
        assert payload["type"] == "object"
        assert payload["required"]


def test_taxonomy_yaml_marks_all_entries_pending() -> None:
    config = yaml.safe_load((ROOT / "configs" / "taxonomy.yaml").read_text(encoding="utf-8"))
    assert config["taxonomy_status"] == "candidate"
    assert config["approval_status"] == "pending_approval"
    for label in config["labels"]:
        assert label["approval_status"] == "pending_approval"
        for key in ("definition", "include_examples", "exclude_examples", "ambiguous_labels", "version"):
            assert key in label
