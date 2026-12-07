"""Permanent regressions for reference zero semantics and quarter changes.

Phase 5.5 policy 1.1.0:
  * a used reference city with a valid denominator contributes 0% when the
    issue has no records (true zero), never excluded from the mean;
  * a missing city-quarter is excluded upstream (missing != zero);
  * quarter changes use the union of both periods and include zero
    transitions; thin observation windows are exploratory only.
"""
from __future__ import annotations

from national_agent.phase42.factpack import compute_changes
from national_agent.phase42.reference import ReferencePolicy, per_issue_reference


class FakeStore:
    def __init__(self, rows, quarters, support=None):
        self._rows = rows
        self._quarters = quarters
        self._support = support or {}

    def quarter_row(self, city_id, quarter):
        return self._quarters.get((city_id, quarter))

    def l2_rows(self, city_id, quarter):
        return self._rows.get((city_id, quarter), [])

    def national_l2_support(self, l2_id):
        return self._support.get(l2_id)


def make_policy(min_issue_support=10):
    return ReferencePolicy(
        policy_id="reference-cohort-v1",
        version="1.1.0",
        approved_by_client=False,
        approval_status="NOT_APPROVED_BY_CLIENT",
        city_ids=["a", "b", "c", "d", "e"],
        city_names=["A", "B", "C", "D", "E"],
        weighting="equal_city_weight",
        min_sample_size=30,
        min_topic_coverage=0.5,
        min_issue_support=min_issue_support,
        min_observed_days_ratio=0.6,
        quarter_alignment="same_quarter",
        observation_window_policy="x",
        missing_city_policy="exclude_and_record",
    )


def test_zero_values_participate_in_mean():
    rows = {
        ("a", "2025-Q1"): [{"v3_topic_l2_id": "x", "messages": 10}],
        ("b", "2025-Q1"): [{"v3_topic_l2_id": "x", "messages": 5}],
        ("c", "2025-Q1"): [],
        ("d", "2025-Q1"): [],
        ("e", "2025-Q1"): [],
    }
    quarters = {(cid, "2025-Q1"): {"topic_ok_rows": 100} for cid in "abcde"}
    store = FakeStore(rows, quarters)
    result = per_issue_reference(store, make_policy(), list("abcde"), "2025-Q1", ["x"])
    # [10%, 5%, 0%, 0%, 0%] -> 3%
    assert abs(result["x"]["reference_share"] - 0.03) < 1e-9
    assert result["x"]["reference_city_count"] == 5
    # total support is 15 >= 10, so not low support
    assert result["x"]["total_reference_messages"] == 15
    assert result["x"]["low_support"] is False


def test_missing_city_is_excluded_not_zero():
    rows = {("a", "2025-Q1"): [{"v3_topic_l2_id": "x", "messages": 10}]}
    quarters = {("a", "2025-Q1"): {"topic_ok_rows": 100}}
    store = FakeStore(rows, quarters)
    # b is not in used_ids at all (missing quarter), so the mean is 10%.
    result = per_issue_reference(store, make_policy(), ["a"], "2025-Q1", ["x"])
    assert abs(result["x"]["reference_share"] - 0.10) < 1e-9
    assert result["x"]["reference_city_count"] == 1


def test_all_zero_is_zero_and_low_support():
    quarters = {(cid, "2025-Q1"): {"topic_ok_rows": 100} for cid in "abcde"}
    store = FakeStore({}, quarters)
    result = per_issue_reference(store, make_policy(), list("abcde"), "2025-Q1", ["x"])
    assert result["x"]["reference_share"] == 0.0
    assert result["x"]["low_support"] is True


def test_support_uses_cohort_total():
    rows = {
        ("a", "2025-Q1"): [{"v3_topic_l2_id": "x", "messages": 6}],
        ("b", "2025-Q1"): [{"v3_topic_l2_id": "x", "messages": 6}],
    }
    quarters = {(cid, "2025-Q1"): {"topic_ok_rows": 100} for cid in "abcde"}
    store = FakeStore(rows, quarters)
    result = per_issue_reference(store, make_policy(), list("abcde"), "2025-Q1", ["x"])
    assert result["x"]["total_reference_messages"] == 12
    assert result["x"]["low_support"] is False


class FakeCfg:
    def __init__(self):
        self._sections = {
            "report": {"max_change_cards": 4, "min_change_cards": 2},
            "policy": {"min_messages_descriptive": 30, "min_observed_days_ratio": 0.6},
        }

    def section(self, key):
        return self._sections[key]


class FakeTaxonomy:
    def l2_name(self, l2_id):
        return {"a": "议题A", "b": "议题B"}.get(l2_id, l2_id)

    def l2_parent(self, l2_id):
        return "c01"

    def l1_name(self, l1_id):
        return "住房"


class ChangeStore(FakeStore):
    cfg = FakeCfg()
    taxonomy = FakeTaxonomy()

    def __init__(self, curr_rows, prev_rows, curr_quarter_row, prev_quarter_row):
        rows = {
            ("c", "2025-Q1"): curr_rows,
            ("c", "2024-Q4"): prev_rows,
        }
        quarters = {
            ("c", "2025-Q1"): curr_quarter_row,
            ("c", "2024-Q4"): prev_quarter_row,
        }
        super().__init__(rows, quarters)


def qrow(ok, observed_days):
    return {"topic_ok_rows": ok, "observed_days": observed_days}


def test_changes_union_and_zero_transitions():
    store = ChangeStore(
        curr_rows=[{"v3_topic_l2_id": "b", "messages": 20}],
        prev_rows=[{"v3_topic_l2_id": "a", "messages": 30}],
        curr_quarter_row=qrow(100, 80),
        prev_quarter_row=qrow(100, 80),
    )
    result = compute_changes(store, "c", "2025-Q1", store.l2_rows("c", "2025-Q1"), 100)
    assert result["status"] == "AVAILABLE"
    ids = {it["l2_id"] for it in result["items"]}
    assert ids == {"a", "b"}
    a = next(it for it in result["items"] if it["l2_id"] == "a")
    b = next(it for it in result["items"] if it["l2_id"] == "b")
    # a drops from 30% to real 0%; b rises from 0% to 20%
    assert a["current_messages"] == 0 and a["diff_pp"] == -30.0
    assert b["previous_messages"] == 0 and b["diff_pp"] == 20.0
    assert a["zero_transition"] and b["zero_transition"]


def test_thin_window_is_exploratory_not_trend():
    store = ChangeStore(
        curr_rows=[{"v3_topic_l2_id": "b", "messages": 20}],
        prev_rows=[{"v3_topic_l2_id": "a", "messages": 30}],
        curr_quarter_row=qrow(100, 20),  # 22% observed days
        prev_quarter_row=qrow(100, 80),
    )
    result = compute_changes(store, "c", "2025-Q1", store.l2_rows("c", "2025-Q1"), 100)
    assert result["status"] == "EXPLORATORY_SAMPLE_DIFF"
    assert "探索性" in result["comparability"]["coverage_warning"]


def test_missing_previous_quarter_is_not_substituted():
    store = ChangeStore(
        curr_rows=[{"v3_topic_l2_id": "b", "messages": 20}],
        prev_rows=[],
        curr_quarter_row=qrow(100, 80),
        prev_quarter_row=None,
    )
    # prev quarter row missing entirely
    store._quarters.pop(("c", "2024-Q4"))
    result = compute_changes(store, "c", "2025-Q1", store.l2_rows("c", "2025-Q1"), 100)
    assert result["status"] == "NO_COMPARABLE_QUARTER"
    assert result["items"] == []
