"""Unit tests for the Phase 4.2 product package using synthetic data only."""
from __future__ import annotations

import datetime as dt

import numpy as np
import pyarrow as pa
import pytest

from national_agent.phase42 import dates as D
from national_agent.phase42.departments import (
    CHANNEL,
    ENTERPRISE,
    FUNCTIONAL,
    LOCAL,
    OTHER,
    classify,
    preferred_category_order,
)
from national_agent.phase42.factpack import (
    facts_hash,
    previous_quarter,
    quarter_bounds,
    quarter_label,
)
from national_agent.phase42.geo import (
    PROVINCE_BY_PREFIX,
    macro_region_from_province,
    province_from_code,
    region_from_province,
)
from national_agent.phase42.labels import (
    LabelIndex,
    StringColumn,
    encode_string_column,
    message_id_to_key,
)
from national_agent.phase42.report import render_html, render_markdown, validate_report


@pytest.fixture()
def policy() -> D.DatePolicy:
    return D.DatePolicy(
        cutoff="2026-12-01",
        min_date="2005-01-01",
        placeholder="1900-01-01",
        max_interval_days=3650,
        zero_interval_is_valid=True,
    )


def _statuses(policy, post, reply, intervals):
    return D.compute_statuses(
        pa.array(post, type=pa.date32()),
        pa.array(reply, type=pa.date32()),
        pa.array(intervals, type=pa.int64()),
        policy,
    )


def test_zero_day_interval_is_valid_when_both_dates_effective(policy):
    st = _statuses(
        policy,
        [dt.date(2026, 3, 1)],
        [dt.date(2026, 3, 1)],
        [0],
    )
    assert st["interval_status"][0] == D.INTERVAL_ZERO
    valid = D.interval_valid_v2(st["post_status"], st["reply_status"], st["interval_status"], policy)
    assert bool(valid[0]) is True


def test_interval_rejected_when_a_date_is_not_effective(policy):
    cases = [
        (dt.date(2026, 3, 1), dt.date(1900, 1, 1), 0),  # placeholder reply
        (dt.date(2026, 12, 5), dt.date(2026, 12, 6), 1),  # after cutoff
        (None, dt.date(2026, 3, 1), None),  # missing post
        (dt.date(2000, 1, 1), dt.date(2000, 1, 2), 1),  # before min date
    ]
    for post, reply, interval in cases:
        st = _statuses(policy, [post], [reply], [interval])
        valid = D.interval_valid_v2(
            st["post_status"], st["reply_status"], st["interval_status"], policy
        )
        assert bool(valid[0]) is False, (post, reply, interval)


def test_negative_and_over_max_intervals_are_excluded(policy):
    st = _statuses(
        policy,
        [dt.date(2026, 3, 10), dt.date(2000, 1, 1)],
        [dt.date(2026, 3, 1), dt.date(2020, 1, 1)],
        [-9, 9000],
    )
    assert st["interval_status"][0] == D.INTERVAL_NEGATIVE
    assert st["interval_status"][1] == D.INTERVAL_OVER_MAX
    valid = D.interval_valid_v2(st["post_status"], st["reply_status"], st["interval_status"], policy)
    assert not valid.any()


def test_positive_only_excludes_zero_day(policy):
    st = _statuses(
        policy,
        [dt.date(2026, 3, 1), dt.date(2026, 3, 1)],
        [dt.date(2026, 3, 1), dt.date(2026, 3, 6)],
        [0, 5],
    )
    positive = D.interval_positive_only(st["interval_status"])
    assert list(positive) == [False, True]


def test_interval_consistency_detects_mismatch(policy):
    st = _statuses(
        policy,
        [dt.date(2026, 3, 1), dt.date(2026, 3, 1)],
        [dt.date(2026, 3, 6), dt.date(2026, 3, 6)],
        [5, 9],
    )
    mask = D.interval_consistency_mask(st["post_days"], st["reply_days"], st["interval_days"])
    assert list(mask) == [True, False]


@pytest.mark.parametrize(
    "name,expected",
    [
        ("市长信箱", CHANNEL),
        ("12345热线后台组", CHANNEL),
        ("市公安局", FUNCTIONAL),
        ("市交通委", FUNCTIONAL),
        ("市发展和改革委员会", FUNCTIONAL),
        ("市住房公积金管理中心", FUNCTIONAL),
        ("杭州市高新区(滨江)宣传部", FUNCTIONAL),
        ("胶州市政府", LOCAL),
        ("东营经济技术开发区管委会", LOCAL),
        ("襄州区", LOCAL),
        ("枣阳市", LOCAL),
        ("东营移动公司", ENTERPRISE),
        ("中国建设银行", ENTERPRISE),
        ("广播电视台", OTHER),
        (None, OTHER),
    ],
)
def test_department_classification(name, expected):
    assert classify(name).category == expected


def test_functional_departments_are_preferred_first():
    order = preferred_category_order()
    assert order[0] == FUNCTIONAL
    assert order.index(LOCAL) > order.index(FUNCTIONAL)


def test_province_and_region_derivation():
    assert province_from_code("130100") == "河北省"
    assert province_from_code("460200") == "海南省"
    assert region_from_province("河北省") == "华北"
    assert region_from_province("海南省") == "华南"
    assert macro_region_from_province("广东省") == "东部"
    assert macro_region_from_province("广西壮族自治区") == "西部"
    assert macro_region_from_province("山西省") == "中部"
    assert macro_region_from_province("安徽省") == "中部"
    assert macro_region_from_province("内蒙古自治区") == "西部"
    assert macro_region_from_province("辽宁省") == "东北"
    assert province_from_code(None) is None
    assert all(len(k) == 2 for k in PROVINCE_BY_PREFIX)


def test_quarter_helpers():
    assert quarter_label("2026-Q2") == "2026年第二季度"
    assert previous_quarter("2026-Q1") == "2025-Q4"
    assert previous_quarter("2026-Q3") == "2026-Q2"
    assert quarter_bounds("2026-Q1") == ("2026-01-01", "2026-03-31")
    assert quarter_bounds("2024-Q1") == ("2024-01-01", "2024-03-31")


def test_message_id_key_roundtrip_and_sorting():
    ids = ["msg_" + "ab" * 16, "msg_" + "00" * 16]
    keys = message_id_to_key(ids)
    assert keys.dtype == np.dtype("S16")
    assert np.array_equal(np.sort(keys), np.array([keys[1], keys[0]]))


def test_message_id_rejects_unexpected_format():
    with pytest.raises(ValueError):
        message_id_to_key(["not-a-message-id"])


def test_string_column_encode_and_decode():
    col = pa.array(["a", "b", "a", None, "c"])
    enc = encode_string_column(col)
    assert enc.dictionary == ["a", "b", "c"]
    assert list(enc.codes) == [0, 1, 0, -1, 2]
    assert enc.decode(np.array([0, 2, -1], dtype=np.int32)).to_pylist() == ["a", "c", None]


def test_label_index_lookup_reports_missing_keys():
    keys = message_id_to_key(["msg_" + "01" * 16, "msg_" + "02" * 16])
    index = LabelIndex(
        keys=np.sort(keys),
        strings={"status": StringColumn(dictionary=["ok"], codes=np.array([0, 0], dtype=np.int32))},
        floats={"conf": np.array([0.5, 0.9], dtype="float32")},
    )
    query = message_id_to_key(["msg_" + "02" * 16, "msg_" + "ff" * 16])
    pos = index.lookup(query)
    assert pos[0] >= 0
    assert pos[1] == -1
    assert np.isnan(index.gather_floats("conf", pos)[1])


def _synthetic_pack() -> dict:
    policy = {
        "policy_id": "reference-cohort-v1",
        "version": "1.0.0",
        "approval_status": "NOT_APPROVED_BY_CLIENT",
        "approved_by_client": False,
        "weighting": "equal_city_weight",
        "quarter_alignment": "same_quarter",
        "observation_window_policy": "require_minimum_observed_days_ratio",
        "minimum_sample_size": 30,
        "minimum_topic_coverage": 0.5,
        "minimum_issue_support": 10,
        "minimum_observed_days_ratio": 0.6,
        "mixing_prohibited": True,
    }
    statistic = {
        "policy_id": "reference-cohort-v1",
        "reference_label": "固定五城等权均值",
        "reference_city_count": 4,
        "reference_city_ids": ["000000"],
        "city_share": 0.202,
        "reference_share": 0.05,
        "delta_pp": 15.2,
        "sample_support": {"city_messages": 200, "min_reference_city_messages": 12, "low_support": False},
        "comparability_status": "comparable",
        "sensitivity": {"reference_city_shares": {"000000": 0.05}},
        "limitations": [],
    }
    pack = {
        "binding": {
            "city_id": "000000",
            "quarter": "2026-Q2",
            "release_id": "synthetic",
            "statistics_version": "synthetic",
            "taxonomy_version": "synthetic",
            "template_version": "synthetic",
        },
        "level": "COMPLETE",
        "data_readiness": "COMPLETE",
        "sections_status": {
            "profile": "available",
            "top_issues": "available",
            "features": "degraded",
            "cases": "degraded",
            "changes": "available",
        },
        "full_report_available": False,
        "identity_accounting": {
            "identity_count": 1000,
            "statistical_record_count": 990,
            "confirmed_duplicate_count": 10,
            "topic_classified_count": 980,
            "ctype_classified_count": 980,
            "duplicate_policy_version": "statistical-duplicate-policy-v1/1.0.0",
        },
        "degradations": [],
        "city": {
            "city_id": "000000",
            "city_name": "合成市",
            "province": "合成省",
            "region": "华北",
            "macro_region": "东部",
        },
        "period": {
            "quarter": "2026-Q2",
            "label": "2026年第二季度",
            "bounds": {"start": "2026-04-01", "end": "2026-06-30"},
            "observed_start": "2026-04-01",
            "observed_end": "2026-06-30",
            "coverage": {
                "complete": True,
                "observed_days": 80,
                "observed_days_ratio": 0.879,
                "observed_date_span": {"start": "2026-04-01", "end": "2026-06-30"},
                "acquisition_coverage": "UNKNOWN",
                "quarter_completeness": "UNKNOWN",
                "note": "合成夹具",
            },
        },
        "denominators": {"messages": 1000, "topic_ok_rows": 990},
        "part1_profile": {
            "header": {"city": "合成市", "province": "合成省", "region": "华北"},
            "cards": [
                {"key": "total_messages", "label": "诉求总量", "value": 1000, "unit": "条"},
                {"key": "period", "label": "统计时段", "value": "2026年第二季度", "observed": "2026-04-01 至 2026-06-30"},
                {
                    "key": "main_department",
                    "label": "主要回复部门",
                    "value": "合成市交通运输局",
                    "category_label": "职能部门",
                    "messages": 100,
                    "share": 0.1,
                    "denominator": 1000,
                },
            ],
            "department": {
                "status": "AVAILABLE",
                "name": "合成市交通运输局",
                "category": FUNCTIONAL,
                "category_label": "职能部门",
                "messages": 100,
                "share": 0.1,
                "denominator": 1000,
                "selection_note": "口径说明",
                "top_overall": [
                    {
                        "name": "合成市交通运输局",
                        "messages": 100,
                        "share": 0.1,
                        "category": FUNCTIONAL,
                        "category_label": "职能部门",
                    }
                ],
            },
        },
        "part2_top_issues": {
            "status": "AVAILABLE",
            "warning": None,
            "denominator": 990,
            "items": [
                {
                    "l2_id": "c05s01",
                    "l2_name": "公交地铁",
                    "l1_id": "c05",
                    "l1_name": "交通出行",
                    "messages": 200,
                    "share": 200 / 990,
                    "share_pct": 20.2,
                    "denominator": 990,
                    "mean_l2_confidence": 0.91,
                    "low_confidence_rows": 3,
                    "national_support": 100000,
                    "low_support": False,
                }
            ],
            "available_issue_count": 1,
            "summary_sentence": "本期诉求最集中于公交地铁（20.2%）。",
            "topic_coverage": 0.99,
            "low_confidence_share": 0.01,
            "data_quality": {"privacy_flagged_rows": 5, "data_quality_ok_rows": 990, "messages": 1000},
        },
        "part3_features": {
            "status": "AVAILABLE",
            "policy": policy,
            "primary_statistic_id": "A_fixed_five_equal_weight",
            "reference_cohorts": {
                "A_fixed_five_equal_weight": {
                    "label": "固定五城等权均值",
                    "role": "CLIENT_TEMPLATE_CANDIDATE",
                    "include_target_city": True,
                    "cohort": "reference_city_ids",
                    "planned_city_count": 5,
                    "planned_city_ids": ["000000"],
                    "actual_city_count": 4,
                    "reference_quality_status": "PARTIAL_COHORT",
                    "effective_weighting": "equal_weight_each_0.25",
                    "is_full_cohort": False,
                    "reference_city_count": 4,
                    "reference_city_ids": ["000000"],
                    "used": [],
                    "excluded_count": 1,
                    "excluded_reason_counts": {"该季度无数据": 1},
                    "excluded_sample": [{"city_id": "999999", "reason": "该季度无数据"}],
                    "comparability_status": "comparable",
                }
            },
            "items": [
                {
                    "l2_id": "c05s01",
                    "l2_name": "公交地铁",
                    "l1_id": "c05",
                    "l1_name": "交通出行",
                    "messages": 200,
                    "city_share": 0.202,
                    "statistics": {
                        "A_fixed_five_equal_weight": dict(statistic),
                        "B_fixed_five_leave_one_out": dict(statistic),
                        "C_comparable_cities_equal_weight": dict(statistic),
                    },
                    "national_pooled_share": 0.06,
                    "primary_delta_pp": 15.2,
                }
            ],
            "candidate_count": 1,
            "chart": {"type": "horizontal_bar_with_reference_marker", "bars": []},
        },
        "part4_cases": {
            "status": "AGGREGATE_ONLY",
            "display_level": "AGGREGATE_ISSUE_DESCRIPTION",
            "resident_quotes_available": False,
            "reason_for_no_quotes": "合成夹具不含真实案例",
            "aggregate_descriptions": [
                {
                    "display_type": "AGGREGATE_ISSUE_DESCRIPTION",
                    "topic_id": "c05s01",
                    "topic_name": "公交地铁",
                    "text": "本期该市「公交地铁」相关诉求 200 条，占已成功分类诉求的 20.2%，位列第 1。",
                    "is_resident_quote": False,
                    "display_status": "AVAILABLE",
                    "review_status": "AGGREGATE_STAT_ONLY",
                    "source_description": "基于真实统计归纳，不是居民原话。",
                    "limitations": [],
                }
            ],
            "case_library_status": {
                "total_candidates": 30,
                "display_approved": 0,
                "pending_approval": 30,
                "case_unavailable": 0,
            },
            "cases": [],
        },
        "part5_changes": {
            "status": "AVAILABLE",
            "previous_quarter_label": "2026年第一季度",
            "comparability": {
                "current_topic_ok_rows": 990,
                "previous_topic_ok_rows": 900,
                "note": "同口径比较",
            },
            "items": [
                {
                    "l2_id": "c05s01",
                    "l2_name": "公交地铁",
                    "previous_share_pct": 10.0,
                    "current_share_pct": 20.2,
                    "diff_pp": 10.2,
                    "direction": "up",
                }
            ],
        },
        "ctype": {
            "denominator": 990,
            "items": [
                {
                    "predicted_type": "投诉",
                    "messages": 500,
                    "share_pct": 50.5,
                    "high_confidence_rows": 200,
                    "conclusive": True,
                }
            ],
        },
        "stability": {
            "topic_classification_coverage": 0.99,
            "top10_jaccard_v2_v3": 0.8,
            "top10_jaccard_full_vs_high_confidence": 0.9,
            "high_confidence_rows": 800,
            "quarter_change_direction_agreement_v2_v3": 1.0,
            "note": "说明",
        },
        "limitations": ["合成数据"],
        "data_status": {
            "release_id": "synthetic",
            "statistics_version": "synthetic",
            "taxonomy_version": "synthetic",
            "template_version": "synthetic",
        },
    }
    pack["facts_hash"] = facts_hash(pack)
    pack["report_id"] = f"000000-2026-Q2-synthetic-{pack['facts_hash'][:12]}"
    return pack


def test_markdown_contains_all_five_sections():
    pack = _synthetic_pack()
    md = render_markdown(pack)
    for heading in ("一、城市画像", "二、最关注十大问题", "三、本市特色", "四、典型市民声音", "五、本季变化"):
        assert heading in md
    assert pack["facts_hash"] in md


def test_markdown_passes_fact_validation():
    pack = _synthetic_pack()
    result = validate_report(pack, render_markdown(pack))
    assert result["ok"], result["problems"]


def test_validation_detects_missing_issue():
    pack = _synthetic_pack()
    md = render_markdown(pack).replace("公交地铁", "被替换议题")
    result = validate_report(pack, md)
    assert not result["ok"]
    assert any("公交地铁" in p for p in result["problems"])


def test_html_renders_and_escapes():
    pack = _synthetic_pack()
    html = render_html(pack)
    assert html.startswith("<!DOCTYPE html>")
    assert "合成市" in html
    assert "<script>" not in html


def test_facts_hash_changes_when_facts_change():
    pack = _synthetic_pack()
    before = pack["facts_hash"]
    pack["denominators"]["messages"] = 1001
    after = facts_hash({k: v for k, v in pack.items() if k not in ("facts_hash", "report_id")})
    assert before != after
