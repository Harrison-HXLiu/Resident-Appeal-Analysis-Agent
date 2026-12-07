"""Reference cohort statistics for the "本市特色" comparison.

Three statistics are computed and returned separately and are never mixed:

``A_fixed_five_equal_weight``
    The five fixed reference cities, equal weight, target city included. This is
    the candidate for the client template's single dashed reference line.

``B_fixed_five_leave_one_out``
    Same five cities with the target city removed, used as sensitivity.

``C_comparable_cities_equal_weight``
    Every comparable reportable city in the same quarter, equal weight. This is
    the future national-expansion capability and must never be presented as the
    client template.

The national pooled ratio is available as a separate metric and can never stand
in for the five-city mean.
"""
from __future__ import annotations

from dataclasses import dataclass, field
from pathlib import Path
from typing import TYPE_CHECKING

import polars as pl
import yaml

from .periods import quarter_bounds, quarter_day_count

if TYPE_CHECKING:  # pragma: no cover
    from .factpack import ProductStore


@dataclass(frozen=True)
class ReferenceStatistic:
    statistic_id: str
    label: str
    role: str
    include_target_city: bool
    cohort: str


@dataclass
class ReferencePolicy:
    policy_id: str
    version: str
    approved_by_client: bool
    approval_status: str
    city_ids: list[str]
    city_names: list[str]
    weighting: str
    min_sample_size: int
    min_topic_coverage: float
    min_issue_support: int
    min_observed_days_ratio: float
    quarter_alignment: str
    observation_window_policy: str
    missing_city_policy: str
    statistics: list[ReferenceStatistic] = field(default_factory=list)
    national_pooled_enabled: bool = True
    min_delta_pp: float = 0.0
    require_target_city_comparable: bool = True
    min_history_reference_support: int = 0
    history_seasonal_disclosure_required: bool = True
    aggregation_completeness_required: bool = True

    @classmethod
    def load(cls, path: Path) -> "ReferencePolicy":
        raw = yaml.safe_load(Path(path).read_text(encoding="utf-8"))
        return cls(
            policy_id=str(raw["reference_policy_id"]),
            version=str(raw["version"]),
            approved_by_client=bool(raw["approved_by_client"]),
            approval_status=str(raw["approval_status"]),
            city_ids=[str(x) for x in raw["reference_city_ids"]],
            city_names=[str(x) for x in raw["reference_city_names"]],
            weighting=str(raw["weighting"]),
            min_sample_size=int(raw["minimum_sample_size"]),
            min_topic_coverage=float(raw["minimum_topic_coverage"]),
            min_issue_support=int(raw["minimum_issue_support"]),
            min_observed_days_ratio=float(raw["minimum_observed_days_ratio"]),
            quarter_alignment=str(raw["quarter_alignment"]),
            observation_window_policy=str(raw["observation_window_policy"]),
            missing_city_policy=str(raw["missing_city_policy"]),
            statistics=[
                ReferenceStatistic(
                    statistic_id=str(s["statistic_id"]),
                    label=str(s["label"]),
                    role=str(s["role"]),
                    include_target_city=bool(s["include_target_city"]),
                    cohort=str(s["cohort"]),
                )
                for s in raw["statistics"]
            ],
            national_pooled_enabled=bool(raw["national_pooled_ratio"]["enabled"]),
            min_delta_pp=float(raw.get("minimum_delta_pp", 0.0)),
            require_target_city_comparable=bool(raw.get("require_target_city_comparable", True)),
            min_history_reference_support=int(raw.get("minimum_history_reference_support", 0)),
            history_seasonal_disclosure_required=bool(
                raw.get("history_seasonal_disclosure_required", True)
            ),
            aggregation_completeness_required=bool(
                raw.get("aggregation_completeness_required", True)
            ),
        )

    def statistic(self, statistic_id: str) -> ReferenceStatistic:
        for s in self.statistics:
            if s.statistic_id == statistic_id:
                return s
        raise KeyError(statistic_id)


def coverage_fields(row: dict, quarter: str) -> dict:
    """Four distinct coverage concepts; only the first is measured from the data."""
    days = quarter_day_count(quarter)
    observed = int(row.get("observed_days") or 0)
    ratio = round(observed / days, 4) if days else 0.0
    start = row.get("observed_start")
    end = row.get("observed_end")
    return {
        "observed_days": observed,
        "quarter_days": days,
        "observed_days_ratio": ratio,
        "observed_date_span": {
            "start": None if start is None else str(start),
            "end": None if end is None else str(end),
        },
        "acquisition_coverage": "UNKNOWN",
        "quarter_completeness": "UNKNOWN",
        "note": (
            "observed_days_ratio 只是样本中出现留言的天数比例，不等于真实采集覆盖率；"
            "observed_date_span 不能证明中间日期采集完整。"
        ),
    }


def city_qualifies(row: dict | None, policy: ReferencePolicy, quarter: str) -> tuple[bool, str]:
    if row is None:
        return False, "该季度无数据"
    topic_ok = int(row["topic_ok_rows"])
    if topic_ok < policy.min_sample_size:
        return False, f"主题成功分类量 {topic_ok} 低于下限 {policy.min_sample_size}"
    messages = int(row["messages"])
    coverage = topic_ok / messages if messages else 0.0
    if coverage < policy.min_topic_coverage:
        return False, f"主题分类覆盖率 {coverage:.4f} 低于下限 {policy.min_topic_coverage}"
    coverage = coverage_fields(row, quarter)
    if coverage["observed_days_ratio"] < policy.min_observed_days_ratio:
        return False, (
            f"观测天数比例 {coverage['observed_days_ratio']:.4f} 低于下限 "
            f"{policy.min_observed_days_ratio}，无法确认时间可比性"
        )
    return True, ""


def target_comparability(
    store: ProductStore,
    policy: ReferencePolicy,
    city_id: str,
    quarter: str,
) -> dict:
    """Whether the target city itself meets the comparability thresholds.

    Before policy 1.2.0 the target's own share was always used, so a city that
    would have been excluded from any reference cohort could still produce a
    strong cross-city comparison.
    """
    row = store.quarter_row(city_id, quarter)
    ok, reason = city_qualifies(row, policy, quarter)
    return {
        "comparable": bool(ok),
        "reason": reason or None,
        "required": policy.require_target_city_comparable,
    }


def aggregation_completeness(
    store: ProductStore,
    city_id: str,
    quarter: str,
) -> dict:
    """The L2 counts must sum to the topic-success denominator.

    A mismatch means the issue product is truncated, partitioned differently, or
    the denominator is from another caliber. Percentages must not be published
    in that case, and a missing partition must never be read as zero.
    """
    row = store.quarter_row(city_id, quarter)
    if row is None:
        return {
            "available": False,
            "complete": False,
            "reason": "该城市该季度无数据行",
            "l2_sum": None,
            "topic_ok_rows": None,
            "delta": None,
        }
    topic_ok = int(row["topic_ok_rows"])
    l2_sum = int(sum(int(r["messages"]) for r in store.l2_rows(city_id, quarter)))
    return {
        "available": True,
        "complete": l2_sum == topic_ok,
        "reason": None if l2_sum == topic_ok else (
            f"二级议题计数合计 {l2_sum} 与主题成功分类分母 {topic_ok} 不一致，"
            "聚合不完整或分母口径不同；不得输出占比类结论"
        ),
        "l2_sum": l2_sum,
        "topic_ok_rows": topic_ok,
        "delta": l2_sum - topic_ok,
    }


def cohort_city_ids(
    store: ProductStore,
    policy: ReferencePolicy,
    statistic: ReferenceStatistic,
    city_id: str,
    quarter: str,
) -> tuple[list[str], list[dict]]:
    if statistic.cohort == "reference_city_ids":
        candidates = list(policy.city_ids)
    else:
        candidates = sorted(
            {
                r["reporting_city_id"]
                for r in store.cq.filter(pl.col("quarter_effective") == quarter).to_dicts()
            }
        )

    used: list[dict] = []
    excluded: list[dict] = []
    for cid in candidates:
        if not statistic.include_target_city and cid == city_id:
            excluded.append({"city_id": cid, "reason": "留一法剔除目标城市"})
            continue
        row = store.quarter_row(cid, quarter)
        ok, reason = city_qualifies(row, policy, quarter)
        if not ok:
            excluded.append({"city_id": cid, "reason": reason})
            continue
        used.append(
            {
                "city_id": cid,
                "city_name": store.city_meta(cid)["reporting_city_name"] if store.city_meta(cid) else cid,
                "topic_ok_rows": int(row["topic_ok_rows"]),
                "messages": int(row["messages"]),
                **coverage_fields(row, quarter),
            }
        )
    return [u["city_id"] for u in used], used + [{"excluded": True, **e} for e in excluded]


def equal_weight_share(issue_counts: dict[str, int], denominators: dict[str, int]) -> float | None:
    """Equal-weight mean of each city's own issue share, TRUE ZEROS INCLUDED.

    A city with a valid quarter denominator and no records for the issue
    contributes 0%. A city without a valid denominator must already have been
    excluded by the cohort filter (missing != zero).
    """
    shares = []
    for cid, denom in denominators.items():
        if denom <= 0:
            continue
        shares.append(issue_counts.get(cid, 0) / denom)
    if not shares:
        return None
    return sum(shares) / len(shares)


def per_issue_reference(
    store: ProductStore,
    policy: ReferencePolicy,
    used_ids: list[str],
    quarter: str,
    issue_ids: list[str],
) -> dict[str, dict]:
    """Equal-weight mean of each reference city's own issue share.

    Zero semantics (policy 1.1.0):
      * a used city with a valid topic denominator and no records for the issue
        contributes 0% (true zero);
      * a city without a valid quarter row is excluded upstream (missing), so
        the two states are never confused;
      * support is the TOTAL number of matching records across the cohort.
    """
    counts: dict[str, dict[str, int]] = {}
    denominators: dict[str, int] = {}
    for cid in used_ids:
        row = store.quarter_row(cid, quarter)
        denominators[cid] = int(row["topic_ok_rows"]) if row is not None else 0
        rows = store.l2_rows(cid, quarter)
        counts[cid] = {r["v3_topic_l2_id"]: int(r["messages"]) for r in rows}

    result: dict[str, dict] = {}
    for issue in issue_ids:
        issue_counts = {cid: counts[cid].get(issue, 0) for cid in used_ids}
        mean = equal_weight_share(issue_counts, denominators)
        total_support = int(sum(issue_counts.values()))
        if mean is None:
            result[issue] = {
                "reference_share": None,
                "reference_city_count": 0,
                "reference_city_shares": {},
                "reference_city_messages": issue_counts,
                "min_reference_city_messages": 0,
                "total_reference_messages": 0,
                "low_support": True,
            }
            continue
        city_shares: dict[str, float] = {}
        for cid in used_ids:
            denom = denominators.get(cid, 0)
            city_shares[cid] = round(issue_counts[cid] / denom, 6) if denom else 0.0
        result[issue] = {
            "reference_share": round(mean, 6),
            "reference_city_count": sum(1 for d in denominators.values() if d > 0),
            "reference_city_shares": dict(sorted(city_shares.items())),
            "reference_city_messages": dict(sorted(issue_counts.items())),
            "min_reference_city_messages": min(issue_counts.values()) if issue_counts else 0,
            "total_reference_messages": total_support,
            "low_support": bool(total_support < policy.min_issue_support),
        }
    return result


def cohort_quality_status(actual: int, planned: int) -> str:
    if planned <= 0:
        return "NO_PLANNED_COHORT"
    if actual >= planned:
        return "FULL_COHORT"
    if actual >= 2:
        return "PARTIAL_COHORT"
    if actual == 1:
        return "SINGLE_CITY_ONLY"
    return "INSUFFICIENT"


def comparability_status(used: list[dict], policy: ReferencePolicy, quarter: str) -> str:
    active = [u for u in used if not u.get("excluded")]
    if not active:
        return "not_comparable"
    ratios = [u["observed_days_ratio"] for u in active]
    if all(c >= policy.min_observed_days_ratio for c in ratios):
        return "comparable"
    if any(c >= policy.min_observed_days_ratio for c in ratios):
        return "partially_comparable"
    return "not_comparable"


def national_pooled_share(store: ProductStore, quarter: str, issue_id: str) -> float | None:
    """National pooled ratio. Separate metric; never a substitute for the cohort mean."""
    rows = store.cq_l2.filter(
        (store.cq_l2["quarter_effective"] == quarter) & (store.cq_l2["v3_topic_l2_id"] == issue_id)
    )
    if rows.height == 0:
        return None
    issue_total = int(rows["messages"].sum())
    denom = int(
        store.cq.filter(store.cq["quarter_effective"] == quarter)["topic_ok_rows"].sum()
    )
    if not denom:
        return None
    return round(issue_total / denom, 6)
