"""City-quarter fact packs and report eligibility.

A fact pack is assembled only from the small pre-aggregated product tables, so
rendering a report never scans the national fact table. Every number carries its
denominator, and the report id binds the city, quarter, release, statistics
version, taxonomy version, template version and a hash of the facts themselves.
"""
from __future__ import annotations

import hashlib
import json
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import polars as pl

from .config import Phase42Config
from .departments import CATEGORY_LABELS, classify, preferred_category_order
from .taxonomy import Taxonomy

from .periods import (  # noqa: F401  (re-exported for callers)
    QUARTER_CN,
    parse_quarter,
    previous_quarter,
    quarter_bounds,
    quarter_day_count,
    quarter_label,
)

LEVEL_ORDER = (
    "NO_DATA",
    "GEOGRAPHY_UNVERIFIED",
    "INSUFFICIENT_SAMPLE",
    "DESCRIPTIVE_ONLY",
    "COMPLETE",
)

SECTION_STATUS = {
    "cases": ("CASE_UNAVAILABLE", "AVAILABLE"),
    "changes": ("NO_COMPARABLE_QUARTER", "AVAILABLE"),
    "features": ("REFERENCE_UNAVAILABLE", "AVAILABLE"),
}


def _canonical_json(payload: Any) -> str:
    return json.dumps(payload, ensure_ascii=False, sort_keys=True, separators=(",", ":"))


def _quarter_days(quarter: str) -> int:
    return quarter_day_count(quarter)


def facts_hash(payload: Any) -> str:
    return hashlib.sha256(_canonical_json(payload).encode("utf-8")).hexdigest()


@dataclass
class ProductStore:
    cfg: Phase42Config
    taxonomy: Taxonomy

    def __post_init__(self) -> None:
        stats = self.cfg.output_path("statistics_dir")
        mapd = self.cfg.output_path("map_dir")
        self.cq = pl.read_parquet(stats / "city_quarter_index.parquet")
        self.cq_l1 = pl.read_parquet(mapd / "city_quarter_topic_l1.parquet")
        self.cq_l2 = pl.read_parquet(mapd / "city_quarter_topic_l2.parquet")
        self.cq_ctype = pl.read_parquet(mapd / "city_quarter_ctype.parquet")
        self.cq_l2_ctype = pl.read_parquet(mapd / "city_quarter_l2_ctype.parquet")
        self.cq_dept = pl.read_parquet(stats / "city_quarter_department.parquet")
        self.cq_l2_v2 = pl.read_parquet(stats / "city_quarter_topic_l2_v2.parquet")
        self.cq_l2_hc = pl.read_parquet(stats / "city_quarter_topic_l2_high_conf.parquet")
        self.city = pl.read_parquet(stats / "city.parquet")
        self.national_l2 = pl.read_parquet(stats / "national_l2.parquet")
        self.overview = json.loads((stats / "national_overview.json").read_text(encoding="utf-8"))
        self._l2_support = {
            row["v3_topic_l2_id"]: row for row in self.national_l2.to_dicts()
        }
        self._city_meta = {row["reporting_city_id"]: row for row in self.city.to_dicts()}
        self._cq_index = {
            (row["reporting_city_id"], row["quarter_effective"]): row for row in self.cq.to_dicts()
        }

    # ---- lookups -------------------------------------------------------

    def city_meta(self, city_id: str) -> dict | None:
        return self._city_meta.get(city_id)

    def quarter_row(self, city_id: str, quarter: str) -> dict | None:
        return self._cq_index.get((city_id, quarter))

    def l2_rows(self, city_id: str, quarter: str) -> list[dict]:
        return self.cq_l2.filter(
            (pl.col("reporting_city_id") == city_id) & (pl.col("quarter_effective") == quarter)
        ).to_dicts()

    def l1_rows(self, city_id: str, quarter: str) -> list[dict]:
        return self.cq_l1.filter(
            (pl.col("reporting_city_id") == city_id) & (pl.col("quarter_effective") == quarter)
        ).to_dicts()

    def dept_rows(self, city_id: str, quarter: str) -> list[dict]:
        return self.cq_dept.filter(
            (pl.col("reporting_city_id") == city_id) & (pl.col("quarter_effective") == quarter)
        ).sort("messages", descending=True).to_dicts()

    def ctype_rows(self, city_id: str, quarter: str) -> list[dict]:
        return self.cq_ctype.filter(
            (pl.col("reporting_city_id") == city_id) & (pl.col("quarter_effective") == quarter)
        ).sort("messages", descending=True).to_dicts()

    def l2_ctype_rows(self, city_id: str, quarter: str, l2_id: str | None = None) -> list[dict]:
        frame = self.cq_l2_ctype.filter(
            (pl.col("reporting_city_id") == city_id) & (pl.col("quarter_effective") == quarter)
        )
        if l2_id is not None:
            frame = frame.filter(pl.col("v3_topic_l2_id") == l2_id)
        return frame.sort(["messages", "v3_predicted_type"], descending=[True, False]).to_dicts()

    def l2_rows_v2(self, city_id: str, quarter: str) -> list[dict]:
        return self.cq_l2_v2.filter(
            (pl.col("reporting_city_id") == city_id) & (pl.col("quarter_effective") == quarter)
        ).to_dicts()

    def l2_rows_high_conf(self, city_id: str, quarter: str) -> list[dict]:
        return self.cq_l2_hc.filter(
            (pl.col("reporting_city_id") == city_id) & (pl.col("quarter_effective") == quarter)
        ).to_dicts()

    def national_l2_support(self, l2_id: str) -> dict | None:
        return self._l2_support.get(l2_id)

    def all_city_quarters(self) -> list[tuple[str, str]]:
        return [(r["reporting_city_id"], r["quarter_effective"]) for r in self.cq.to_dicts()]


def _share(part: int, whole: int) -> float | None:
    if not whole:
        return None
    return round(part / whole, 6)


def _pct(share: float | None) -> float | None:
    return None if share is None else round(share * 100, 2)


def select_main_department(dept_rows: list[dict]) -> dict:
    """Pick the brief's department card, preferring functional departments."""
    if not dept_rows:
        return {
            "status": "UNAVAILABLE",
            "reason": "该城市季度没有任何带回复部门的记录",
            "name": None,
            "category": None,
            "category_label": None,
            "messages": None,
            "denominator": 0,
            "selection_policy": "functional_first",
            "top_overall": [],
        }
    # deterministic tie-break: count desc, then normalized name
    dept_rows = sorted(
        dept_rows, key=lambda r: (-int(r["messages"]), str(r["department_normalized"]))
    )
    total = sum(int(r["messages"]) for r in dept_rows)
    classified = []
    for row in dept_rows:
        info = classify(row["department_normalized"])
        classified.append(
            {
                "name": row["department_normalized"],
                "messages": int(row["messages"]),
                "share": _share(int(row["messages"]), total),
                "category": info.category,
                "category_label": CATEGORY_LABELS[info.category],
                "rule": info.rule,
            }
        )
    top_overall = classified[:5]
    chosen = None
    for category in preferred_category_order():
        candidates = [c for c in classified if c["category"] == category]
        if candidates:
            chosen = candidates[0]
            break
    if chosen is None:
        chosen = classified[0]
    return {
        "status": "AVAILABLE",
        "name": chosen["name"],
        "category": chosen["category"],
        "category_label": chosen["category_label"],
        "messages": chosen["messages"],
        "share": chosen["share"],
        "denominator": total,
        "denominator_definition": "该城市季度内带回复部门的记录数",
        "selection_policy": "functional_first",
        "selection_note": (
            "数据仅记录回复部门，因此卡片名称为“主要回复部门”，不代表实际承办部门。"
            "优先选择职能部门；若无职能部门记录则按 企事业单位 → 其他 → 属地单位 → 受理渠道 依次回退。"
        ),
        "top_overall": top_overall,
    }



def compute_history_reference(
    store: "ProductStore",
    city_id: str,
    quarter: str,
    issue_ids: list[str],
    max_quarters: int = 4,
) -> dict:
    """Same-city historical structure reference (candidate level 3).

    Uses up to four earlier quarters of the same city that pass the sample and
    observed-days thresholds. Periods are reported explicitly; this level is
    never a cross-city comparison.
    """
    policy_cfg = store.cfg.section("policy")
    min_topic = int(policy_cfg.get("min_messages_descriptive", 30))
    min_ratio = float(policy_cfg.get("min_observed_days_ratio", 0.6))
    periods: list[str] = []
    counts: dict[str, int] = {}
    denom = 0
    q = quarter
    for _ in range(8):
        q = previous_quarter(q)
        row = store.quarter_row(city_id, q)
        if row is None:
            continue
        ok = int(row["topic_ok_rows"])
        ratio = int(row.get("observed_days") or 0) / max(1, quarter_day_count(q))
        if ok < min_topic or ratio < min_ratio:
            continue
        periods.append(q)
        denom += ok
        for r in store.l2_rows(city_id, q):
            counts[r["v3_topic_l2_id"]] = counts.get(r["v3_topic_l2_id"], 0) + int(r["messages"])
        if len(periods) >= max_quarters:
            break
    if len(periods) < 2 or denom <= 0:
        return {
            "status": "UNAVAILABLE",
            "reason": "同一城市满足样本与观测天数门槛的历史季度少于 2 个",
            "periods": sorted(periods),
        }
    shares = {issue: counts.get(issue, 0) / denom for issue in issue_ids}
    return {
        "status": "AVAILABLE",
        "periods": sorted(periods),
        "reference_denominator": denom,
        "reference_shares": {k: round(v, 6) for k, v in shares.items()},
        "reference_messages": {issue: counts.get(issue, 0) for issue in issue_ids},
    }


def _reference_status(
    *,
    policy,
    display_level: str,
    primary_cohort: dict,
    target_cmp: dict,
    completeness: dict,
    reliable_item_count: int,
) -> dict:
    """The seven reference-status dimensions the report must keep separate.

    ``official_feature_met`` used to stand for all of them at once, which let a
    partial cohort under an unapproved policy be described as meeting the
    official distinctive-issue caliber.
    """
    planned = int(primary_cohort.get("planned_city_count") or 0)
    actual = int(primary_cohort.get("actual_city_count") or 0)
    fixed_complete = bool(planned > 0 and actual >= planned)
    fixed_partial = bool(planned > 0 and 0 < actual < planned)
    # Whether the target is inside the reference is decided by the cities that
    # were actually used, never by the configured include_target_city flag.
    target_id = primary_cohort.get("target_city_id")
    used_ids = [str(x.get("city_id")) for x in (primary_cohort.get("used") or [])]
    includes_target = bool(target_id is not None and str(target_id) in used_ids)
    statistically_valid = bool(
        completeness.get("complete")
        and target_cmp.get("comparable")
        and reliable_item_count > 0
    )
    policy_approved = bool(policy.approved_by_client)
    return {
        "schema": "rads-reference-status-v1",
        "comparison_method": display_level,
        "template_form_matches_client": display_level == "A_fixed_five",
        "fixed_cohort_planned_cities": planned,
        "fixed_cohort_actual_cities": actual,
        "fixed_cohort_complete": fixed_complete,
        "fixed_cohort_partial": fixed_partial,
        "fixed_cohort_includes_target": includes_target,
        "statistically_valid": statistically_valid,
        "target_city_comparable": bool(target_cmp.get("comparable")),
        "target_city_comparability_reason": target_cmp.get("reason"),
        "aggregation_complete": bool(completeness.get("complete")),
        "aggregation_reason": completeness.get("reason"),
        "reliable_item_count": reliable_item_count,
        "policy_approved_by_client": policy_approved,
        "formal_conclusion_allowed": bool(statistically_valid and policy_approved),
        "official_feature_met": bool(
            display_level == "A_fixed_five" and fixed_complete and statistically_valid
        ),
        "official_feature_met_note": (
            "该字段仅表示固定五城口径在技术上成立（参考集合完整、聚合完整、"
            "目标城市可比、存在可靠议题），不代表甲方已批准，也不代表可作正式研究结论；"
            "正式结论以 formal_conclusion_allowed 为准。"
        ),
    }


def compute_features(
    store: ProductStore,
    city_id: str,
    quarter: str,
    city_l2: list[dict],
    topic_ok: int,
) -> dict:
    """Reference-cohort comparison for the "本市特色" section.

    Statistics A, B and C are computed and returned separately and are never
    mixed. A is the candidate for the client template, B is the leave-one-out
    sensitivity, C is the future national-expansion capability.
    """
    from .reference import (
        ReferencePolicy,
        aggregation_completeness,
        cohort_city_ids,
        cohort_quality_status,
        comparability_status,
        national_pooled_share,
        per_issue_reference,
        target_comparability,
    )

    report_cfg = store.cfg.section("report")
    policy_cfg = store.cfg.section("policy")
    max_featured = int(report_cfg["max_featured_issues"])
    min_ref = int(policy_cfg["min_reference_cities"])
    min_issue_messages = int(policy_cfg.get("min_feature_issue_messages", 20))

    policy = ReferencePolicy.load(store.cfg.package_config("reference_cohort_policy.yaml"))
    policy_payload = {
        "policy_id": policy.policy_id,
        "version": policy.version,
        "approval_status": policy.approval_status,
        "approved_by_client": policy.approved_by_client,
        "weighting": policy.weighting,
        "quarter_alignment": policy.quarter_alignment,
        "observation_window_policy": policy.observation_window_policy,
        "minimum_sample_size": policy.min_sample_size,
        "minimum_topic_coverage": policy.min_topic_coverage,
        "minimum_issue_support": policy.min_issue_support,
        "minimum_observed_days_ratio": policy.min_observed_days_ratio,
        "minimum_delta_pp": policy.min_delta_pp,
        "require_target_city_comparable": policy.require_target_city_comparable,
        "mixing_prohibited": True,
    }

    target_cmp = target_comparability(store, policy, city_id, quarter)
    completeness = aggregation_completeness(store, city_id, quarter)

    if topic_ok <= 0:
        return {
            "status": "REFERENCE_UNAVAILABLE",
            "reason": "该城市季度主题成功分类量为 0，无法计算占比",
            "policy": policy_payload,
            "items": [],
            "chart": None,
            "target_comparability": target_cmp,
            "aggregation_completeness": completeness,
            "reference_status": _reference_status(
                policy=policy,
                display_level="structure_observation",
                primary_cohort={},
                target_cmp=target_cmp,
                completeness=completeness,
                reliable_item_count=0,
            ),
        }

    candidate_issues = [
        r["v3_topic_l2_id"]
        for r in city_l2
        if int(r["messages"]) >= min_issue_messages
        and not bool((store.national_l2_support(r["v3_topic_l2_id"]) or {}).get("low_support"))
    ]

    statistic_results: dict[str, dict] = {}
    cohorts: dict[str, dict] = {}
    for stat in policy.statistics:
        used_ids, detail = cohort_city_ids(store, policy, stat, city_id, quarter)
        used = [d for d in detail if not d.get("excluded")]
        excluded = [d for d in detail if d.get("excluded")]
        reason_counts: dict[str, int] = {}
        for e in excluded:
            reason = str(e.get("reason", ""))
            key = reason.split(" ")[0] if reason else "unknown"
            reason_counts[key] = reason_counts.get(key, 0) + 1
        planned_count = (
            len(policy.city_ids) if stat.cohort == "reference_city_ids" else len(used)
        )
        cohorts[stat.statistic_id] = {
            "label": stat.label,
            "role": stat.role,
            "include_target_city": stat.include_target_city,
            "target_city_id": city_id,
            "cohort": stat.cohort,
            "planned_city_count": planned_count,
            "planned_city_ids": (
                list(policy.city_ids) if stat.cohort == "reference_city_ids" else None
            ),
            "actual_city_count": len(used),
            "reference_quality_status": cohort_quality_status(len(used), planned_count),
            "effective_weighting": (
                f"equal_weight_each_{round(1 / len(used), 6)}" if used else None
            ),
            "is_full_cohort": len(used) >= planned_count,
            "reference_city_count": len(used),
            "reference_city_ids": used_ids,
            "used": used,
            "excluded_count": len(excluded),
            "excluded_reason_counts": reason_counts,
            "excluded_sample": excluded[:10],
            "comparability_status": comparability_status(used, policy, quarter),
        }
        statistic_results[stat.statistic_id] = {
            "per_issue": per_issue_reference(store, policy, used_ids, quarter, candidate_issues),
            "cohort": cohorts[stat.statistic_id],
        }

    primary_id = "A_fixed_five_equal_weight"
    primary = statistic_results[primary_id]
    a_cohort_ok = primary["cohort"]["reference_city_count"] >= min_ref

    policy_payload.update({
        "zero_semantics": "参考城市有有效主题分母而议题无记录时按真实 0 参与等权；整城缺失不参与。",
        "low_support_definition": f"参考集合该议题合计条数 < {policy.min_issue_support}",
        "selection_rule": "A_fixed_five -> C_comparable -> historical_self -> current_structure",
    })

    city_shares = {r["v3_topic_l2_id"]: int(r["messages"]) / topic_ok for r in city_l2}

    candidates: list[dict] = []
    for l2_id in candidate_issues:
        city_share = city_shares.get(l2_id, 0.0)
        stats_payload: dict[str, dict] = {}
        for stat in policy.statistics:
            result = statistic_results[stat.statistic_id]
            issue_ref = result["per_issue"].get(l2_id)
            cohort = result["cohort"]
            if issue_ref is None or issue_ref["reference_share"] is None:
                stats_payload[stat.statistic_id] = {
                    "policy_id": policy.policy_id,
                    "reference_label": stat.label,
                    "reference_city_count": cohort["reference_city_count"],
                    "reference_city_ids": cohort["reference_city_ids"],
                    "city_share": round(city_share, 6),
                    "reference_share": None,
                    "delta_pp": None,
                    "sample_support": None,
                    "comparability_status": cohort["comparability_status"],
                    "sensitivity": None,
                    "limitations": ["该议题在参考集合中没有可用数据"],
                }
                continue
            reference_share = issue_ref["reference_share"]
            stats_payload[stat.statistic_id] = {
                "policy_id": policy.policy_id,
                "reference_label": stat.label,
                "reference_city_count": issue_ref["reference_city_count"],
                "reference_city_ids": cohort["reference_city_ids"],
                "city_share": round(city_share, 6),
                "reference_share": reference_share,
                "delta_pp": round((city_share - reference_share) * 100, 2),
                "sample_support": {
                    "city_messages": int(round(city_share * topic_ok)),
                    "reference_city_messages": issue_ref["reference_city_messages"],
                    "min_reference_city_messages": issue_ref["min_reference_city_messages"],
                    "total_reference_messages": issue_ref.get("total_reference_messages"),
                    "low_support": issue_ref["low_support"],
                },
                "comparability_status": cohort["comparability_status"],
                "sensitivity": {"reference_city_shares": issue_ref["reference_city_shares"]},
                "limitations": (
                    ["参考集合该议题合计条数低于支持阈值，参考均值噪声较大"]
                    if issue_ref["low_support"] else []
                ),
            }

        candidates.append(
            {
                "l2_id": l2_id,
                "l2_name": store.taxonomy.l2_name(l2_id),
                "l1_id": store.taxonomy.l2_parent(l2_id),
                "l1_name": store.taxonomy.l1_name(store.taxonomy.l2_parent(l2_id)),
                "messages": int(round(city_share * topic_ok)),
                "city_share": round(city_share, 6),
                "statistics": stats_payload,
                "national_pooled_share": (
                    national_pooled_share(store, quarter, l2_id)
                    if policy.national_pooled_enabled
                    else None
                ),
                "primary_delta_pp": stats_payload[primary_id]["delta_pp"],
            }
        )

    def pick_items(stat_id: str) -> list[dict]:
        """Distinctive issues that survive every reliability gate.

        Gates (policy 1.2.0): a real reference value exists, the difference is
        positive and at least ``minimum_delta_pp``, and the issue is not
        low-support in the cohort. Low-support issues stay in the fact pack but
        must never be presented as a reliable distinctive issue.
        """
        picked = []
        for c in candidates:
            st = c["statistics"].get(stat_id) or {}
            delta = st.get("delta_pp")
            if delta is None or delta <= 0:
                continue
            support = st.get("sample_support") or {}
            if support.get("low_support"):
                continue
            if policy.min_delta_pp and delta < policy.min_delta_pp:
                continue
            picked.append(
                {
                    "l2_id": c["l2_id"],
                    "l2_name": c["l2_name"],
                    "l1_id": c["l1_id"],
                    "l1_name": c["l1_name"],
                    "messages": c["messages"],
                    "city_share": c["city_share"],
                    "city_share_pct": _pct(c["city_share"]),
                    "reference_share": st.get("reference_share"),
                    "reference_share_pct": _pct(st.get("reference_share")),
                    "delta_pp": delta,
                    "support": support,
                    "comparability_status": st.get("comparability_status"),
                    "limitations": st.get("limitations") or [],
                    "statistic_id": stat_id,
                }
            )
        picked.sort(key=lambda x: -x["delta_pp"])
        return picked[:max_featured]

    # A cross-city comparison is only allowed when the target city itself is
    # comparable and the issue aggregation is complete (policy 1.2.0).
    gates_ok = bool(completeness.get("complete")) and (
        bool(target_cmp.get("comparable")) or not policy.require_target_city_comparable
    )

    a_items = pick_items(primary_id) if (a_cohort_ok and gates_ok) else []
    c_stat_id = "C_comparable_cities_equal_weight"
    c_result = statistic_results.get(c_stat_id) or {}
    c_cohort = c_result.get("cohort")
    c_items = pick_items(c_stat_id) if (c_cohort and gates_ok) else []
    c_ok = bool(c_cohort and c_cohort["reference_city_count"] >= min_ref)

    history = compute_history_reference(store, city_id, quarter, candidate_issues)
    history_items: list[dict] = []
    if history["status"] == "AVAILABLE" and gates_ok:
        for c in candidates:
            ref = history["reference_shares"].get(c["l2_id"])
            if ref is None:
                continue
            delta = (c["city_share"] - ref) * 100
            if delta <= 0:
                continue
            if policy.min_delta_pp and delta < policy.min_delta_pp:
                continue
            ref_messages = int(history["reference_messages"].get(c["l2_id"], 0))
            low_history_support = ref_messages < policy.min_history_reference_support
            if low_history_support:
                continue
            history_items.append(
                {
                    "l2_id": c["l2_id"],
                    "l2_name": c["l2_name"],
                    "l1_id": c["l1_id"],
                    "l1_name": c["l1_name"],
                    "messages": c["messages"],
                    "city_share": c["city_share"],
                    "city_share_pct": _pct(c["city_share"]),
                    "reference_share": ref,
                    "reference_share_pct": _pct(ref),
                    "delta_pp": round(delta, 2),
                    "support": {
                        "reference_messages": ref_messages,
                        "reference_quarters": history["periods"],
                        "low_support": False,
                    },
                    "comparability_status": "historical_self",
                    "limitations": (
                        ["本市历史参考季度可能跨不同季节，不构成严格同期比较"]
                        if policy.history_seasonal_disclosure_required
                        else []
                    ),
                    "statistic_id": "historical_self_reference",
                }
            )
        history_items.sort(key=lambda x: -x["delta_pp"])
        history_items = history_items[:max_featured]

    # A structure observation is still a percentage claim. Below the minimum
    # sample it must not be produced at all — a 4-record city previously drew a
    # "25%" bar here while section 02 correctly refused to rank anything.
    observation_allowed = topic_ok >= policy.min_sample_size
    observation_items = (
        [
            {
                "l2_id": r["v3_topic_l2_id"],
                "l2_name": store.taxonomy.l2_name(r["v3_topic_l2_id"]),
                "l1_id": r["v3_topic_l1_id"],
                "l1_name": store.taxonomy.l1_name(r["v3_topic_l1_id"]),
                "messages": int(r["messages"]),
                "city_share": round(int(r["messages"]) / topic_ok, 6),
                "city_share_pct": _pct(int(r["messages"]) / topic_ok),
                "reference_share": None,
                "reference_share_pct": None,
                "delta_pp": None,
                "support": None,
                "comparability_status": "observation_only",
                "limitations": ["本期结构观察，不含跨城比较"],
                "statistic_id": "current_structure_observation",
            }
            for r in sorted(
                city_l2, key=lambda x: (-int(x["messages"]), str(x["v3_topic_l2_id"]))
            )[:5]
        ]
        if observation_allowed
        else []
    )

    levels = {
        "A_fixed_five": {
            "status": "AVAILABLE" if a_items else ("NO_POSITIVE_DELTA" if a_cohort_ok else "REFERENCE_UNAVAILABLE"),
            "cohort_city_count": primary["cohort"]["reference_city_count"],
            "includes_target": primary["cohort"]["include_target_city"],
            "item_count": len(a_items),
            "note": "甲方模板候选口径；未经甲方批准。",
        },
        "C_comparable": {
            "status": ("AVAILABLE" if (c_ok and c_items) else ("NO_POSITIVE_DELTA" if c_ok else "REFERENCE_UNAVAILABLE")),
            "cohort_city_count": c_cohort["reference_city_count"] if c_cohort else 0,
            "includes_target": c_cohort["include_target_city"] if c_cohort else None,
            "item_count": len(c_items),
            "note": "同期可比城市等权，含本市；不得冒充固定五城口径。",
        },
        "historical_self": {
            "status": "AVAILABLE" if history_items else history["status"],
            "periods": history.get("periods", []),
            "item_count": len(history_items),
            "note": "同一城市历史季度合并结构，非跨城比较。",
        },
        "structure_observation": {
            "status": "AVAILABLE" if observation_items else "UNAVAILABLE",
            "item_count": len(observation_items),
            "note": "本期集中议题观察，不作跨城特色判断。",
        },
    }

    if a_items:
        display_level = "A_fixed_five"
        display = {
            "level": display_level,
            "label": "固定五城等权参考（甲方模板候选，尚未批准）",
            "reference_label": primary["cohort"]["label"],
            "items": a_items,
        }
    elif c_ok and c_items:
        display_level = "C_comparable"
        display = {
            "level": display_level,
            "label": f"同期可比城市等权参考（{c_cohort['reference_city_count']} 城，含本市；非五城口径）",
            "reference_label": c_cohort["label"],
            "items": c_items,
        }
    elif history_items:
        display_level = "historical_self"
        display = {
            "level": display_level,
            "label": f"本市历史结构参考（{'、'.join(history['periods'])} 合并）",
            "reference_label": "本市历史结构",
            "items": history_items,
        }
    else:
        display_level = "structure_observation"
        display = {
            "level": display_level,
            "label": "本期结构观察（不做跨城比较）",
            "reference_label": None,
            "items": observation_items,
        }

    ref_status = _reference_status(
        policy=policy,
        display_level=display_level,
        primary_cohort=primary["cohort"],
        target_cmp=target_cmp,
        completeness=completeness,
        reliable_item_count=len(display["items"]),
    )
    display["official_feature_met"] = ref_status["official_feature_met"]

    legacy_status = (
        "AVAILABLE" if a_items
        else ("NO_SUPPORTED_FEATURE" if a_cohort_ok else "REFERENCE_UNAVAILABLE")
    )

    return {
        "status": legacy_status,
        "reason": None if a_items else (
            "固定五城参考未满足条件；已按候选层级提供替代分析" if not a_cohort_ok
            else "固定五城参考可用，但没有显著高于参考的本市议题"
        ),
        "policy": policy_payload,
        "primary_statistic_id": primary_id,
        "reference_cohorts": cohorts,
        "items": a_items,
        "candidate_count": len(candidates),
        "reference_levels": levels,
        "display": display,
        "target_comparability": target_cmp,
        "aggregation_completeness": completeness,
        "reference_status": ref_status,
        "chart": {
            "type": "horizontal_bar_with_reference_marker",
            "bars": [
                {
                    "l2_id": c["l2_id"],
                    "label": c["l2_name"],
                    "city_share": c["city_share"],
                    "reference_share": c.get("reference_share"),
                    "delta_pp": c.get("delta_pp"),
                }
                for c in display["items"]
            ],
            "reference_marker": "per_issue" if display["level"] != "structure_observation" else None,
            "primary_statistic_id": display["level"],
            "reference_note": display["label"],
        },
    }


def compute_changes(
    store: "ProductStore",
    city_id: str,
    quarter: str,
    city_l2: list[dict],
    topic_ok: int,
) -> dict:
    """Quarter-over-quarter share changes over the UNION of both labels.

    True zero transitions participate: a label with records in only one of the
    two valid quarters is compared against a real 0%. Missing quarters or
    below-threshold samples yield NO_COMPARABLE_QUARTER; thin observation
    windows yield EXPLORATORY_SAMPLE_DIFF instead of a strong trend.
    """
    report_cfg = store.cfg.section("report")
    policy = store.cfg.section("policy")
    max_cards = int(report_cfg["max_change_cards"])
    min_cards = int(report_cfg["min_change_cards"])
    min_messages = int(policy["min_messages_descriptive"])
    min_ratio = float(policy.get("min_observed_days_ratio", 0.6))

    prev = previous_quarter(quarter)
    prev_row = store.quarter_row(city_id, prev)
    if prev_row is None:
        return {
            "status": "NO_COMPARABLE_QUARTER",
            "reason": f"上一季度 {prev} 无该城市数据，无法进行同口径季度比较",
            "previous_quarter": prev,
            "items": [],
        }
    prev_ok = int(prev_row["topic_ok_rows"])
    if prev_ok < min_messages or topic_ok < min_messages:
        return {
            "status": "NO_COMPARABLE_QUARTER",
            "reason": (
                f"可比性不足：本期主题成功分类量 {topic_ok}，上期 {prev_ok}，"
                f"低于比较下限 {min_messages}"
            ),
            "previous_quarter": prev,
            "items": [],
        }

    curr_row = store.quarter_row(city_id, quarter)
    curr_ratio = (
        round(int(curr_row["observed_days"]) / max(1, _quarter_days(quarter)), 4)
        if curr_row is not None else None
    )
    prev_ratio = round(int(prev_row["observed_days"]) / max(1, _quarter_days(prev)), 4)

    curr_counts = {r["v3_topic_l2_id"]: int(r["messages"]) for r in city_l2}
    prev_counts = {r["v3_topic_l2_id"]: int(r["messages"]) for r in store.l2_rows(city_id, prev)}
    issue_union = sorted(set(curr_counts) | set(prev_counts))

    items: list[dict] = []
    for l2_id in issue_union:
        cc = curr_counts.get(l2_id, 0)
        pc = prev_counts.get(l2_id, 0)
        support = store.national_l2_support(l2_id) or {}
        diff = (cc / topic_ok - pc / prev_ok) * 100
        items.append(
            {
                "l2_id": l2_id,
                "l2_name": store.taxonomy.l2_name(l2_id),
                "l1_id": store.taxonomy.l2_parent(l2_id),
                "l1_name": store.taxonomy.l1_name(store.taxonomy.l2_parent(l2_id)),
                "previous_share_pct": round(pc / prev_ok * 100, 2),
                "current_share_pct": round(cc / topic_ok * 100, 2),
                "diff_pp": round(diff, 2),
                "direction": "up" if diff > 0 else ("down" if diff < 0 else "flat"),
                "previous_messages": pc,
                "current_messages": cc,
                "zero_transition": bool(cc == 0 or pc == 0),
                "national_low_support": bool(support.get("low_support")),
            }
        )

    items.sort(key=lambda x: (-abs(x["diff_pp"]), x["l2_id"]))
    selected = items[:max_cards]
    if len(selected) < min_cards:
        return {
            "status": "NO_COMPARABLE_QUARTER",
            "reason": (
                f"可比较议题仅 {len(selected)} 项，少于下限 {min_cards}，不生成变化卡片"
            ),
            "previous_quarter": prev,
            "items": [],
        }

    weak = curr_ratio is not None and (curr_ratio < min_ratio or prev_ratio < min_ratio)
    coverage_warning = None
    if weak:
        coverage_warning = (
            f"本期观测天数比例 {curr_ratio:.1%}、上期 {prev_ratio:.1%}"
            f"（最低要求 {min_ratio:.0%}）；任一季度覆盖不足时，占比变化仅作探索性样本差异，"
            "不构成完整季度趋势。"
        )

    # Both periods must aggregate completely, otherwise the shares are computed
    # against a denominator the issue product does not add up to.
    curr_sum = sum(curr_counts.values())
    prev_sum = sum(prev_counts.values())
    aggregation_ok = curr_sum == topic_ok and prev_sum == prev_ok
    aggregation_reason = None if aggregation_ok else (
        f"议题聚合不完整：本期二级议题合计 {curr_sum} / 分母 {topic_ok}，"
        f"上期 {prev_sum} / {prev_ok}；不得输出占比变化结论"
    )

    # Percentages from a thin exploratory sample read as precise numbers they are
    # not (Shenyang 2025-Q1 drew "26.67% -> 0.00%" from 32 records).
    min_complete = int(policy.get("min_messages_complete", 200))
    percentages_suppressed = bool(weak and min(topic_ok, prev_ok) < min_complete)

    return {
        "status": "EXPLORATORY_SAMPLE_DIFF" if weak else "AVAILABLE",
        "previous_quarter": prev,
        "previous_quarter_label": quarter_label(prev),
        "percentages_suppressed": percentages_suppressed,
        "comparability": {
            "same_model": True,
            "same_statistics_policy": True,
            "same_model_verification": (
                "两个季度的议题统计均来自同一发布目录的同一张城市季度二级议题表与同一主题分母列；"
                "模型版本与统计政策由发布绑定统一给出，未跨版本混用。"
            ),
            "aggregation_complete": aggregation_ok,
            "aggregation_reason": aggregation_reason,
            "current_topic_ok_rows": topic_ok,
            "previous_topic_ok_rows": prev_ok,
            "current_observed_days_ratio": curr_ratio,
            "previous_observed_days_ratio": prev_ratio,
            "current_quarter_complete": bool(curr_ratio is not None and curr_ratio >= min_ratio),
            "previous_quarter_complete": bool(prev_ratio >= min_ratio),
            "coverage_warning": coverage_warning,
            "item_scope": "union_of_both_quarters",
            "zero_semantics": "仅出现在一期的议题按另一期为真实 0% 参与变化计算",
            "note": "两个季度使用同一 V3 模型与同一统计政策；变化幅度为占比百分点差异，不代表治理成效。",
        },
        "items": selected,
    }


def compute_stability(
    store: ProductStore,
    city_id: str,
    quarter: str,
    city_l2: list[dict],
    topic_ok: int,
    changes: dict,
) -> dict:
    """V2/V3 and high-confidence stability indicators required by the report policy."""
    top_n = int(store.cfg.section("report")["top_n_issues"])
    v3_top = [
        r["v3_topic_l2_id"]
        for r in sorted(city_l2, key=lambda r: int(r["messages"]), reverse=True)[:top_n]
    ]
    v2_rows = store.l2_rows_v2(city_id, quarter)
    v2_total = sum(int(r["messages"]) for r in v2_rows)
    v2_top = [
        r["v2_topic_l2_id"]
        for r in sorted(v2_rows, key=lambda r: int(r["messages"]), reverse=True)[:top_n]
    ]
    hc_rows = store.l2_rows_high_conf(city_id, quarter)
    hc_top = [
        r["v3_topic_l2_id"]
        for r in sorted(hc_rows, key=lambda r: int(r["messages"]), reverse=True)[:top_n]
    ]

    def jaccard(a: list[str], b: list[str]) -> float | None:
        sa, sb = set(a), set(b)
        if not sa and not sb:
            return None
        return round(len(sa & sb) / len(sa | sb), 4)

    v3_l1 = [
        r["v3_topic_l1_id"]
        for r in sorted(store.l1_rows(city_id, quarter), key=lambda r: int(r["messages"]), reverse=True)[:3]
    ]

    direction_agreement = None
    if changes.get("status") == "AVAILABLE":
        prev = changes["previous_quarter"]
        prev_ok = int(store.quarter_row(city_id, prev)["topic_ok_rows"])
        v2_curr = {r["v2_topic_l2_id"]: int(r["messages"]) / v2_total for r in v2_rows} if v2_total else {}
        v2_prev_rows = store.l2_rows_v2(city_id, prev)
        v2_prev_total = sum(int(r["messages"]) for r in v2_prev_rows)
        v2_prev = (
            {r["v2_topic_l2_id"]: int(r["messages"]) / v2_prev_total for r in v2_prev_rows}
            if v2_prev_total
            else {}
        )
        agree = 0
        compared = 0
        for item in changes["items"]:
            l2_id = item["l2_id"]
            if l2_id in v2_curr and l2_id in v2_prev:
                v2_diff = (v2_curr[l2_id] - v2_prev[l2_id]) * 100
                compared += 1
                if (v2_diff > 0) == (item["diff_pp"] > 0):
                    agree += 1
        direction_agreement = None if compared == 0 else round(agree / compared, 4)

    return {
        "topic_classification_coverage": _share(topic_ok, int(store.quarter_row(city_id, quarter)["messages"])),
        "top10_l2_v3": v3_top,
        "top10_l2_v2": v2_top,
        "top10_jaccard_v2_v3": jaccard(v2_top, v3_top),
        "top3_l1_v3": v3_l1,
        "high_confidence_top10_l2": hc_top,
        "top10_jaccard_full_vs_high_confidence": jaccard(v3_top, hc_top),
        "high_confidence_rows": int(sum(int(r["messages"]) for r in hc_rows)),
        "quarter_change_direction_agreement_v2_v3": direction_agreement,
        "note": (
            "高置信度子集仅作为敏感性分析，不用于抬高全国准确率；"
            "V2/V3 差异属模型口径差异，不得解释为真实社会趋势。"
        ),
    }


def build_aggregate_issue_descriptions(
    store: "ProductStore",
    city_id: str,
    quarter: str,
    top_items: list[dict],
    ctype_items: list[dict],
    topic_ok: int,
    min_descriptive: int,
) -> list[dict]:
    """Level-3 content for section four: aggregate issue descriptions.

    Each card uses the TRUE joint L2 x ctype product for that issue, never the
    city-wide ctype mix. These are aggregate statistics, not resident quotes.
    """
    descriptions: list[dict] = []
    stable_rank = topic_ok >= min_descriptive
    for rank, item in enumerate(top_items[:2], start=1):
        if not item.get("conclusive", True):
            continue
        l2_id = item["l2_id"]
        messages = int(item["messages"])
        share_txt = f"{float(item['share_pct']):.2f}%"

        if not stable_rank:
            # Below the descriptive floor a percentage is misleading: 1 of 4
            # records reads as "25%" and a single-class issue as "100%".
            # Only the order-of-magnitude fact is reported.
            lead = f"本期「{item['l2_name']}」相关诉求 {messages:,} 条。"
            ctype_clause = ""
            joint_denom = 0
        else:
            if rank == 1:
                lead = f"「{item['l2_name']}」相关诉求 {messages:,} 条，占已成功分类诉求的 {share_txt}。"
            else:
                lead = f"另一集中议题为「{item['l2_name']}」（{messages:,} 条，{share_txt}）。"

            joint = store.l2_ctype_rows(city_id, quarter, l2_id)
            joint_denom = sum(int(r["messages"]) for r in joint)
            ctype_clause = ""
            if joint and joint_denom > 0:
                ordered = sorted(
                    joint,
                    key=lambda r: (-int(r["messages"]), str(r["v3_predicted_type"])),
                )
                top_type = ordered[0]
                top_share = int(top_type["messages"]) / joint_denom
                second_clause = ""
                if len(ordered) >= 2:
                    second = ordered[1]
                    second_share = int(second["messages"]) / joint_denom
                    if second_share >= 0.15:
                        second_clause = (
                            f"，{second['v3_predicted_type']}类占 {second_share:.1%}"
                            f"（{int(second['messages']):,} 条）"
                        )
                opener = "在本议题内" if rank == 1 else "该议题内"
                ctype_clause = (
                    f"{opener}，{top_type['v3_predicted_type']}类占 {top_share:.1%}"
                    f"（{int(top_type['messages']):,} 条）{second_clause}。"
                )

        text = lead + ctype_clause
        if not stable_rank:
            text += (
                f"本期主题成功分类量 {topic_ok:,} 条，低于描述性统计下限 {min_descriptive}，"
                "不展示占比、位次与结构结论。"
            )

        descriptions.append(
            {
                "display_type": "AGGREGATE_ISSUE_DESCRIPTION",
                "topic_id": l2_id,
                "topic_name": item["l2_name"],
                "text": text,
                "is_resident_quote": False,
                "display_status": "AVAILABLE",
                "review_status": "AGGREGATE_STAT_ONLY",
                "joint_basis": "city_quarter_l2_ctype",
                "joint_denominator": joint_denom,
                "percentages_suppressed": not stable_rank,
                "limitations": [
                    "议题级聚合描述，不含任何具体居民信息",
                    "不得作为居民引语引用",
                ],
            }
        )
    return descriptions



def _fmt_n(n: int | float | None) -> str:
    if n is None:
        return "—"
    return f"{int(round(n)):,}"


def _fmt_pctv(v: float | None, digits: int = 2) -> str:
    if v is None:
        return "—"
    return f"{v:.{digits}f}%"


def _fmt_ppv(v: float | None) -> str:
    if v is None:
        return "—"
    sign = "+" if v > 0 else ""
    return f"{sign}{v:.2f}"


REPORT_MODES = {
    "A_STANDARD": "标准研究简报",
    "B_ALTERNATIVE": "替代对照研究简报",
    "C_DESCRIPTIVE": "描述性简报",
    "D_DATA_NOTE": "数据情况说明",
}

SECTION_HEADINGS = {
    "profile": "01 城市画像",
    "top10": "02 最关注的十大问题",
    "features": "03 本市特色",
    "voices": "04 典型市民声音",
    "changes": "05 本季变化",
    "data_note": "02 数据情况说明",
}


def build_report_status(pack: dict) -> dict:
    """The single authoritative description of what this report is and shows.

    Every renderer (web, HTML, Markdown, PDF, fact pack, report index) must read
    this instead of inferring status on its own — the header/body/footer
    contradictions came from each renderer re-deriving availability.
    """
    level = pack.get("level") or "NO_DATA"
    p2 = pack.get("part2_top_issues") or {}
    p3 = pack.get("part3_features") or {}
    p4 = pack.get("part4_cases") or {}
    p5 = pack.get("part5_changes") or {}
    ref_status = p3.get("reference_status") or {}
    denominators = pack.get("denominators") or {}
    period = pack.get("period") or {}

    comparison_method = (p3.get("display") or {}).get("level") or "none"
    ref_items = (p3.get("display") or {}).get("items") or []

    if level in ("NO_DATA", "INSUFFICIENT_SAMPLE"):
        mode = "D_DATA_NOTE"
    elif (
        comparison_method == "A_fixed_five"
        and ref_status.get("official_feature_met")
        and ref_items
    ):
        mode = "A_STANDARD"
    elif comparison_method in ("A_fixed_five", "C_comparable", "historical_self") and ref_items:
        # A partial fixed cohort, a same-quarter alternative or a historical
        # reference are all real comparisons, just not the complete official
        # caliber — that is exactly the B mode.
        mode = "B_ALTERNATIVE"
    else:
        mode = "C_DESCRIPTIVE"

    change_status = p5.get("status") or "NO_COMPARABLE_QUARTER"
    change_mode = (
        "trend"
        if change_status == "AVAILABLE"
        else "exploratory"
        if change_status == "EXPLORATORY_SAMPLE_DIFF"
        else "none"
    )

    def _entry(section_id: str, status: str, reason: str) -> dict:
        return {
            "id": section_id,
            "heading": SECTION_HEADINGS[section_id],
            "status": status,
            "reason": reason,
        }

    profile = pack.get("part1_profile") or {}
    dept_status = (profile.get("department") or {}).get("status")
    profile_status = (
        "unavailable"
        if not profile
        else "degraded"
        if dept_status not in (None, "AVAILABLE")
        else "available"
    )

    sections: list[dict] = [
        _entry("profile", profile_status, "")
    ]

    if mode == "D_DATA_NOTE":
        reasons = []
        if level == "NO_DATA":
            reasons.append("该城市该季度没有可用记录")
        else:
            reasons.append(
                f"该城市该季度仅 {int(denominators.get('messages') or 0)} 条记录，"
                "低于描述性统计下限，不生成占比、排名或结构结论"
            )
        if not period.get("observed_start"):
            reasons.append("该季度样本没有有效发帖日期")
        sections.append(_entry("data_note", "available", "；".join(reasons)))
    else:
        p2_status = p2.get("status") or "NO_TOPIC_DATA"
        sections.append(
            _entry(
                "top10",
                {"AVAILABLE": "available", "INSUFFICIENT_SAMPLE": "degraded"}.get(
                    p2_status, "unavailable"
                ),
                p2.get("warning") or "",
            )
        )
        if not ref_items:
            sections.append(
                _entry(
                    "features",
                    "unavailable",
                    (p3.get("target_comparability") or {}).get("reason")
                    or (p3.get("aggregation_completeness") or {}).get("reason")
                    or "本期不具备可用的参考或样本条件",
                )
            )
        else:
            sections.append(
                _entry(
                    "features",
                    "available" if mode in ("A_STANDARD", "B_ALTERNATIVE") else "degraded",
                    "",
                )
            )
        case_status = p4.get("status") or "CASE_UNAVAILABLE"
        sections.append(
            _entry(
                "voices",
                "available" if case_status == "AVAILABLE" else (
                    "degraded" if case_status == "AGGREGATE_ONLY" else "unavailable"
                ),
                p4.get("reason_for_no_quotes") or p4.get("reason") or "",
            )
        )
        sections.append(
            _entry(
                "changes",
                "available" if change_mode == "trend" else (
                    "degraded" if change_mode == "exploratory" else "unavailable"
                ),
                p5.get("reason") or "",
            )
        )

    reading_mode = {
        "A_STANDARD": "full",
        "B_ALTERNATIVE": "full",
        "C_DESCRIPTIVE": "reduced",
        "D_DATA_NOTE": "note",
    }[mode]

    return {
        "schema": "rads-report-status-v1",
        "mode": mode,
        "mode_label": REPORT_MODES[mode],
        "data_readiness": level,
        "profile_status": profile_status,
        "hotspot_status": p2.get("status") or "NO_TOPIC_DATA",
        "comparison_method": comparison_method,
        "reference_availability": (
            "NONE"
            if comparison_method in ("structure_observation", "none")
            else "FULL"
            if ref_status.get("fixed_cohort_complete")
            else "PARTIAL"
        ),
        "reference_includes_target": bool(ref_status.get("fixed_cohort_includes_target")),
        "target_city_comparable": bool(ref_status.get("target_city_comparable")),
        "case_display_status": p4.get("status") or "CASE_UNAVAILABLE",
        "quarter_change_mode": change_mode,
        "reading_mode": reading_mode,
        "approval": {
            "policy_approved_by_client": bool(ref_status.get("policy_approved_by_client")),
            "formal_conclusion_allowed": bool(ref_status.get("formal_conclusion_allowed")),
            "manual_validation": (pack.get("data_status") or {}).get("manual_validation"),
            "data_status": (pack.get("data_status") or {}).get("approval_status"),
        },
        "sections": sections,
    }


def build_content_model(pack: dict) -> dict:
    """Single deterministic prose model shared by web, HTML, Markdown and PDF."""
    city = pack.get("city") or {}
    period = pack.get("period") or {}
    city_name = city.get("city_name") or ""
    province = city.get("province") or ""
    region = city.get("region") or ""
    level = pack.get("level") or ""
    level_text = {
        "COMPLETE": "结构完整",
        "DESCRIPTIVE_ONLY": "描述性报告（不做结论性推断）",
        "INSUFFICIENT_SAMPLE": "样本不足",
        "NO_COMPARABLE_QUARTER": "无可比季度",
        "GEOGRAPHY_UNVERIFIED": "地域未验证",
        "NO_DATA": "无可用数据",
    }.get(level, level)

    sections: dict[str, dict] = {}

    profile = pack.get("part1_profile") or {}
    cards = profile.get("cards") or []
    card_rows = []
    for c in cards:
        value = c.get("value")
        value_text = _fmt_n(value) if isinstance(value, (int, float)) else (value or "不可用")
        unit = c.get("unit") or ""
        sub = ""
        if c.get("key") == "total_messages":
            sub = "该城市该季度的当前身份记录数"
        elif c.get("key") == "period":
            sub = f"观测 {c.get('observed') or ''}".strip()
        elif c.get("key") == "main_department" and value:
            sub = f"{c.get('category_label') or ''}"
            if c.get("messages") is not None:
                sub += f" · {_fmt_n(c.get('messages'))} 条（{_fmt_pctv(c.get('share_pct'))}）"
        card_rows.append({"label": c.get("label") or "", "value_text": f"{value_text}{unit}", "sub_text": sub})
    sections["profile"] = {
        "heading": "01 城市画像",
        "cards": card_rows,
        "note": "画像卡口径：诉求总量为当前身份记录数；时段为自然季度；部门为「主要回复部门」（回复部门口径，不代表实际承办部门）。",
    }

    p2 = pack.get("part2_top_issues") or {}
    items = p2.get("items") or []
    # One sentence summarising the top three. The previous "lead" repeated the
    # same three names immediately before this sentence.
    summary = p2.get("summary_sentence") or ""
    if items and p2.get("denominator"):
        denom = int(p2["denominator"])
        head = items[:3]
        parts_txt = "、".join(f"{i['l2_name']}（{i['messages'] / denom * 100:.2f}%）" for i in head)
        total_pct = sum(int(i["messages"]) for i in head) / denom * 100
        summary = f"本期诉求最集中于{parts_txt}，前三项合计占已成功分类诉求的{total_pct:.2f}%。"
    available_count = len(items)
    sections["top10"] = {
        "heading": "02 最关注的十大问题",
        "lead": "",
        "summary": summary,
        "note": (
            f"占比分母为本季度主题成功分类记录（{_fmt_n(p2.get('denominator'))} 条）；"
            f"横轴为占比，自 0 起始，{'十项' if available_count >= 10 else f'实际 {available_count} 项'}共用同一尺度。"
            if p2.get("denominator") else
            "该季度议题数据不可用或样本不足，未生成十大问题排名。"
        ),
        "warning": p2.get("warning"),
        "status": p2.get("status"),
    }

    p3 = pack.get("part3_features") or {}
    display = p3.get("display") or {}
    ref_status = p3.get("reference_status") or {}
    level_id = display.get("level") or "structure_observation"
    f_items = display.get("items") or []
    feature_lines = []
    low_support_names = []
    for it in f_items:
        if it.get("reference_share_pct") is None:
            feature_lines.append(
                f"「{it['l2_name']}」本期 {_fmt_n(it.get('messages'))} 条，占 {_fmt_pctv(it.get('city_share_pct'))}。"
            )
        else:
            feature_lines.append(
                f"「{it['l2_name']}」本市 {_fmt_pctv(it.get('city_share_pct'))}，"
                f"参考 {_fmt_pctv(it.get('reference_share_pct'))}，"
                f"差异 {_fmt_ppv(it.get('delta_pp'))} 个百分点"
            )
        support = it.get("support") or {}
        if support.get("low_support"):
            low_support_names.append(it["l2_name"])
    if level_id == "A_fixed_five":
        f_lead = "柱长为该市议题占比，虚线为固定五城等权参考均值（含本市；甲方模板候选，尚未批准）；柱越过虚线即高于参考平均。"
    elif level_id == "C_comparable":
        f_lead = "固定五城参考本期不可用或未达门槛；以下改为同期可比城市等权参考（非甲方五城口径）。"
    elif level_id == "historical_self":
        f_lead = "本期无可靠跨城参考；以下为本市历史结构参考（非跨城比较，且参考季度可能跨不同季节）。"
    else:
        f_lead = "本期不具备可靠的跨城参考，以下为本期集中议题的结构观察，不作城市特色判断。"
    cohorts = p3.get("reference_cohorts") or {}
    primary_id = p3.get("primary_statistic_id") or "A_fixed_five_equal_weight"
    primary_cohort = cohorts.get(primary_id) or {}
    c_cohort_info = cohorts.get("C_comparable_cities_equal_weight") or {}
    target_city_id = str((pack.get("city") or {}).get("city_id") or "")
    if level_id == "A_fixed_five":
        planned = primary_cohort.get("planned_city_count") or 0
        actual = primary_cohort.get("actual_city_count") or primary_cohort.get("reference_city_count") or 0
        names = primary_cohort.get("used") or []
        name_txt = "、".join(x.get("city_name") or "" for x in names if x.get("city_name"))
        partial = actual < planned
        # Membership is decided by the cities actually used, never by the
        # configured include_target_city flag.
        includes = any(str(x.get("city_id")) == target_city_id for x in names)
        cohort_note = (
            f"固定参考组：{actual}/{planned} 城，等权计算"
            f"{'（部分参考）' if partial else ''}{'，含本市' if includes else '，不含本市'}。"
            f"参考城市：{name_txt or '见事实包'}。"
            "有有效主题分母而该议题无记录的参考城市，按真实 0 参与等权平均，不被排除。"
            "政策为甲方模板候选，未经甲方批准。"
        )
    elif level_id == "C_comparable":
        actual = c_cohort_info.get("actual_city_count") or 0
        names = c_cohort_info.get("used") or []
        includes = any(str(x.get("city_id")) == target_city_id for x in names)
        cohort_note = (
            f"参考集合：同期可比城市 {actual} 城等权{'，含本市' if includes else '，不含本市'}；"
            "非甲方固定五城口径，未经甲方批准，不得作为正式城市特色结论。"
        )
    elif level_id == "historical_self":
        periods = (p3.get("reference_levels", {}).get("historical_self", {}) or {}).get("periods") or []
        cohort_note = (
            f"参考集合：本市历史结构（{'、'.join(periods)} 合并）；非跨城比较，"
            "参考季度可能跨不同季节，不构成严格同期比较，不得作为城市间特色结论。"
        )
    else:
        cohort_note = "本期结构观察：不含跨城比较，不计为甲方特色章节通过。"
    if not f_items:
        cohort_note = "本期样本或参考条件不足，未生成特色议题分析。"
    sections["features"] = {
        "heading": "03 本市特色",
        "level": level_id,
        "level_label": display.get("label") or "",
        "official_feature_met": bool(ref_status.get("official_feature_met")),
        "formal_conclusion_allowed": bool(ref_status.get("formal_conclusion_allowed")),
        "policy_approved_by_client": bool(ref_status.get("policy_approved_by_client")),
        "fixed_cohort": (
            f"{ref_status.get('fixed_cohort_actual_cities')}/{ref_status.get('fixed_cohort_planned_cities')} 城"
            if ref_status.get("fixed_cohort_planned_cities")
            else ""
        ),
        "lead": f_lead,
        "items": feature_lines,
        "cohort_note": cohort_note,
        "low_support_note": (
            f"参考支持受限：{'、'.join(low_support_names)} 在参考集合中的合计条数低于支持阈值，相关虚线仅作方向性参考。"
            if low_support_names else ""
        ),
        "unavailable_reason": (
            ""
            if f_items
            else (
                (p3.get("target_comparability") or {}).get("reason")
                or (p3.get("aggregation_completeness") or {}).get("reason")
                or "本期不具备可用的参考或样本条件"
            )
        ),
    }

    p4 = pack.get("part4_cases") or {}
    voice_cards = []
    for d in (p4.get("aggregate_descriptions") or []):
        voice_cards.append(
            {
                "topic": d.get("topic_name") or "",
                "text": d.get("text") or "",
                "is_resident_quote": bool(d.get("is_resident_quote")),
                "percentages_suppressed": bool(d.get("percentages_suppressed")),
            }
        )
    approved_quotes = len(p4.get("cases") or [])
    sections["voices"] = {
        "heading": "04 典型市民声音",
        "lead": (
            "以下为已获展示授权的脱敏居民原声摘录。"
            if approved_quotes
            else "本期没有获准展示的居民原声。以下为基于真实统计的议题级摘要，不是居民原话。"
        ),
        "cards": voice_cards,
        "note": (
            "议题级摘要基于本期真实统计，不含任何具体居民信息；"
            "各议题内的性质占比使用该议题自身的性质分类分母，不代表全市性质结构。"
        ),
        "footer": (
            f"获准展示的居民原声 {approved_quotes} 条；直接引用居民原话需逐条复核与展示授权。"
        ),
        "reason": "" if approved_quotes or voice_cards else (p4.get("reason") or ""),
    }

    p5 = pack.get("part5_changes") or {}
    status5 = p5.get("status") or "NO_COMPARABLE_QUARTER"
    comp = p5.get("comparability") or {}
    exploratory = status5 == "EXPLORATORY_SAMPLE_DIFF"
    suppress_pct = bool(p5.get("percentages_suppressed"))
    change_cards = []
    for it in p5.get("items") or []:
        if suppress_pct:
            shares = f"{_fmt_n(it.get('previous_messages'))} 条 → {_fmt_n(it.get('current_messages'))} 条"
            delta_text = ""
            delta_pp = None
        else:
            shares = f"{_fmt_pctv(it.get('previous_share_pct'))} → {_fmt_pctv(it.get('current_share_pct'))}"
            delta_text = (
                ""
                if exploratory
                else f"{'↗' if (it.get('diff_pp') or 0) > 0 else '↘' if (it.get('diff_pp') or 0) < 0 else '·'} {abs(it.get('diff_pp') or 0):.1f}"
            )
            delta_pp = it.get("diff_pp")
        change_cards.append(
            {
                "name": it.get("l2_name") or "",
                "l1": it.get("l1_name") or "",
                "shares": shares,
                "delta_text": delta_text,
                "delta_pp": delta_pp,
                "direction": it.get("direction"),
                "zero_transition": bool(it.get("zero_transition")),
                "exploratory": exploratory,
                "percentages_suppressed": suppress_pct,
            }
        )
    if status5 == "AVAILABLE":
        c_lead = f"较上季（{p5.get('previous_quarter_label') or p5.get('previous_quarter')}）议题占比变动（百分点）。"
        c_note = "占比变化仅代表议题结构变化，不代表治理成效或问题严重程度。"
    elif exploratory:
        c_lead = "上期或本期观测覆盖不足，以下差异仅作探索性样本结构观察，不构成季度趋势。"
        c_note = (
            "本期与上期样本量较小，只列条数变化，不展示占比；探索性差异不得作为正式季度变化结论。"
            if suppress_pct
            else "探索性差异不得作为正式季度变化结论。"
        )
    else:
        c_lead = ""
        c_note = p5.get("reason") or "无上一可比季度（首季或上季不可比），本部分留空。"
    sections["changes"] = {
        "heading": "05 本季变化",
        "mode": "trend" if status5 == "AVAILABLE" else ("exploratory" if exploratory else "none"),
        "status": status5,
        "percentages_suppressed": suppress_pct,
        "lead": c_lead,
        "note": c_note,
        "warning": comp.get("coverage_warning") or "",
        "cards": change_cards,
    }

    binding = pack.get("binding") or {}
    footer = {
        "binding": (
            f"数据绑定：{binding.get('release_id') or '—'} · {binding.get('statistics_version') or '—'} · "
            f"{binding.get('taxonomy_version') or '—'} · 模板 {binding.get('template_version') or '—'} · "
            f"事实哈希 {(pack.get('facts_hash_stable') or pack.get('facts_hash') or '')[:12]}…"
        ),
        "disclaimer": "本简报为研究候选版本，人工质量验证尚未完成，不构成官方结论。",
    }

    status = pack.get("report_status") or {}
    if status.get("mode") == "D_DATA_NOTE":
        denominators = pack.get("denominators") or {}
        note_lines = []
        for entry in status.get("sections") or []:
            if entry["id"] == "data_note" and entry.get("reason"):
                note_lines.append(entry["reason"])
        sections["data_note"] = {
            "heading": SECTION_HEADINGS["data_note"],
            "lines": note_lines,
            "counts": {
                "messages": denominators.get("messages"),
                "topic_ok_rows": denominators.get("topic_ok_rows"),
            },
            "note": "本期数据条件不足以生成占比、排名或结构结论；本报告只说明数据情况。",
        }

    return {
        "schema": "rads-content-v2",
        "title": f"{city_name}居民政策诉求季度简报",
        "kicker": f"{province} · {region}".strip(" ·"),
        "period_label": period.get("label") or "",
        "level_text": level_text,
        "mode": status.get("mode"),
        "mode_label": status.get("mode_label"),
        "section_order": [e["id"] for e in (status.get("sections") or [])],
        "section_status": {e["id"]: {"status": e["status"], "reason": e["reason"]} for e in (status.get("sections") or [])},
        "sections": sections,
        "limitations": pack.get("limitations") or [],
        "footer": footer,
    }

def assemble_fact_pack(
    store: ProductStore,
    city_id: str,
    quarter: str,
    cases: dict | None = None,
) -> dict:
    cfg = store.cfg
    taxonomy = store.taxonomy
    policy = cfg.section("policy")
    report_cfg = cfg.section("report")
    quality_cfg = cfg.section("quality")

    meta = store.city_meta(city_id)
    row = store.quarter_row(city_id, quarter)

    binding = {
        "city_id": city_id,
        "quarter": quarter,
        "release_id": cfg.release_id,
        "statistics_version": cfg.statistics_version,
        "taxonomy_version": cfg.taxonomy_version,
        "template_version": cfg.template_version,
    }

    if row is None:
        level = "NO_DATA"
        degradations = ["NO_DATA"]
        overview_nodata = store.overview
        payload = {
            "binding": binding,
            "level": level,
            "data_readiness": level,
            "sections_status": {
                "profile": "unavailable",
                "top_issues": "unavailable",
                "features": "unavailable",
                "cases": "unavailable",
                "changes": "unavailable",
            },
            "full_report_available": False,
            "identity_accounting": {
                "identity_count": int(overview_nodata.get("identity_rows") or 0),
                "statistical_record_count": int(overview_nodata.get("current_identity_rows") or 0),
                "confirmed_duplicate_count": int(overview_nodata.get("duplicate_ingestion_rows") or 0),
                "topic_classified_count": int(overview_nodata.get("topic_ok_rows") or 0),
                "ctype_classified_count": int(overview_nodata.get("ctype_ok_rows") or 0),
                "duplicate_policy_version": "statistical-duplicate-policy-v1/1.0.0",
            },
            "degradations": degradations,
            "city": meta,
            "period": {
                "quarter": quarter,
                "label": quarter_label(quarter),
                "bounds": dict(zip(("start", "end"), quarter_bounds(quarter))),
                "observed_start": None,
                "observed_end": None,
                "coverage": {
                    "complete": False,
                    "observed_days": 0,
                    "observed_days_ratio": 0.0,
                    "observed_date_span": {"start": None, "end": None},
                    "acquisition_coverage": "UNKNOWN",
                    "quarter_completeness": "UNKNOWN",
                    "note": "该城市季度没有有效记录",
                },
            },
            "denominators": {"messages": 0, "topic_ok_rows": 0},
            "part1_profile": None,
            "part2_top_issues": None,
            "part3_features": None,
            "part4_cases": {"status": "CASE_UNAVAILABLE", "reason": "该城市季度无数据", "cases": []},
            "part5_changes": {"status": "NO_COMPARABLE_QUARTER", "reason": "该城市季度无数据", "items": []},
            "limitations": ["该城市季度没有任何记录；不生成统计与结论。"],
        }
        payload["facts_hash"] = facts_hash(payload)
        stable = {k: v for k, v in payload.items() if k not in ("generated_at_utc", "facts_hash", "report_id", "content_model", "report_status")}
        payload["facts_hash_stable"] = facts_hash(stable)
        payload["report_id"] = f"{city_id}-{quarter}-{cfg.release_id}-{payload['facts_hash_stable'][:12]}"
        payload["report_status"] = build_report_status(payload)
        payload["content_model"] = build_content_model(payload)
        return payload

    messages = int(row["messages"])
    topic_ok = int(row["topic_ok_rows"])
    ctype_ok = int(row["ctype_ok_rows"])
    city_l2 = store.l2_rows(city_id, quarter)

    degradations: list[str] = []
    if messages < int(policy["min_messages_descriptive"]):
        level = "INSUFFICIENT_SAMPLE"
        degradations.append("INSUFFICIENT_SAMPLE")
    elif messages < int(policy["min_messages_complete"]):
        level = "DESCRIPTIVE_ONLY"
        degradations.append("DESCRIPTIVE_ONLY")
    else:
        level = "COMPLETE"

    coverage = _share(topic_ok, messages)
    if coverage is not None and coverage < float(policy["min_topic_classified_ratio"]):
        if level == "COMPLETE":
            level = "DESCRIPTIVE_ONLY"
        degradations.append("DESCRIPTIVE_ONLY")

    start, end = quarter_bounds(quarter)
    observed_start = row.get("observed_start")
    observed_end = row.get("observed_end")
    observed_end_str = None if observed_end is None else str(observed_end)
    coverage_complete = observed_end_str is not None and observed_end_str >= end
    coverage = {
        "quarter_start": start,
        "quarter_end": end,
        "observed_start": None if observed_start is None else str(observed_start),
        "observed_end": observed_end_str,
        "complete": bool(coverage_complete),
        "observed_days": int(row.get("observed_days") or 0),
        "observed_days_ratio": round(
            int(row.get("observed_days") or 0) / max(1, _quarter_days(quarter)), 4
        ),
        "observed_date_span": {"start": None if observed_start is None else str(observed_start), "end": observed_end_str},
        "acquisition_coverage": "UNKNOWN",
        "quarter_completeness": "UNKNOWN",
        "note": (
            "样本最后一条留言日期到达季度末，也不能证明此前每一天均有完整采集；"
            "采集覆盖率与季度完整度均无证据，保持 UNKNOWN。"
            if coverage_complete
            else f"该季度样本仅覆盖至 {observed_end_str}，未覆盖至季度末 {end}；"
            "本期数量与占比反映的是已采集数据，不代表完整季度。"
        ),
    }

    dept = select_main_department(store.dept_rows(city_id, quarter))
    if dept["status"] != "AVAILABLE":
        degradations.append("DEPARTMENT_UNAVAILABLE")

    top_n = int(report_cfg["top_n_issues"])
    denom = topic_ok
    sorted_l2 = sorted(city_l2, key=lambda r: (-int(r["messages"]), str(r["v3_topic_l2_id"])))
    top_items = []
    for r in sorted_l2[:top_n]:
        l2_id = r["v3_topic_l2_id"]
        support = store.national_l2_support(l2_id) or {}
        msgs = int(r["messages"])
        top_items.append(
            {
                "l2_id": l2_id,
                "l2_name": taxonomy.l2_name(l2_id),
                "l1_id": r["v3_topic_l1_id"],
                "l1_name": taxonomy.l1_name(r["v3_topic_l1_id"]),
                "messages": msgs,
                "share": _share(msgs, denom),
                "share_pct": _pct(_share(msgs, denom)),
                "denominator": denom,
                "denominator_definition": "该城市季度内 V3 主题分类状态为 ok 的记录数",
                "mean_l2_confidence": (
                    None if r.get("mean_l2_confidence") is None else round(float(r["mean_l2_confidence"]), 4)
                ),
                "low_confidence_rows": int(r.get("low_confidence_rows") or 0),
                "national_support": int(support.get("messages") or 0),
                "low_support": bool(support.get("low_support") or False),
            }
        )

    summary_n = int(report_cfg["top_n_summary"])
    head = top_items[:summary_n]
    if head:
        parts = "、".join(f"{i['l2_name']}（{i['share_pct']}%）" for i in head)
        # Sum raw item counts before rounding: adding already-rounded shares can
        # drift by 0.01pp (e.g. 9.82+4.70+3.73=18.25 vs true 132/723=18.26).
        head_messages = sum(int(i["messages"]) for i in head)
        total_pct = round(100.0 * head_messages / denom, 2) if denom else 0.0
        summary_sentence = f"本期诉求最集中于{parts}，前三项合计占已成功分类诉求的{total_pct}%。"
    else:
        summary_sentence = "该城市季度没有可用于排名的二级议题。"

    low_sample = messages < int(policy["min_messages_descriptive"])
    part2_status = "AVAILABLE" if top_items else "NO_TOPIC_DATA"
    part2_warning = None
    if low_sample and top_items:
        part2_status = "INSUFFICIENT_SAMPLE"
        part2_warning = (
            f"该城市季度仅 {messages} 条记录，低于描述性统计下限 "
            f"{policy['min_messages_descriptive']}；本报告不展示十大问题排名与议题位次，"
            "仅提供有限描述，也不得据此作议题结构结论。"
        )

    features = compute_features(store, city_id, quarter, city_l2, topic_ok)
    feature_display = features.get("display") or {}
    feature_items = feature_display.get("items") or []
    feature_ref_status = features.get("reference_status") or {}
    if not feature_items:
        degradations.append("FEATURE_UNAVAILABLE")
    elif feature_display.get("level") != "A_fixed_five":
        degradations.append("FEATURE_ALTERNATIVE_REFERENCE")
    elif feature_ref_status.get("fixed_cohort_partial"):
        degradations.append("FEATURE_FIXED_COHORT_PARTIAL")
    if not (features.get("target_comparability") or {}).get("comparable"):
        degradations.append("TARGET_CITY_NOT_COMPARABLE")
    if not (features.get("aggregation_completeness") or {}).get("complete"):
        degradations.append("AGGREGATION_INCOMPLETE")

    changes = compute_changes(store, city_id, quarter, city_l2, topic_ok)
    if changes["status"] == "NO_COMPARABLE_QUARTER":
        degradations.append("NO_COMPARABLE_QUARTER")
    elif changes["status"] == "EXPLORATORY_SAMPLE_DIFF":
        degradations.append("EXPLORATORY_SAMPLE_DIFF")

    ctype_rows = store.ctype_rows(city_id, quarter)
    ctype_items_pre = [
        {
            "predicted_type": r["v3_predicted_type"],
            "messages": int(r["messages"]),
            "share_pct": _pct(_share(int(r["messages"]), ctype_ok)),
            "high_confidence_rows": int(r.get("high_confidence_rows") or 0),
            "high_confidence_share_pct": _pct(
                _share(int(r.get("high_confidence_rows") or 0), int(r["messages"]))
            ),
            "conclusive": r["v3_predicted_type"]
            not in set(quality_cfg.get("non_conclusive_ctype", [])),
        }
        for r in ctype_rows
    ]
    aggregate_descriptions = build_aggregate_issue_descriptions(
        store,
        city_id,
        quarter,
        top_items,
        ctype_items_pre,
        topic_ok,
        int(policy["min_messages_descriptive"]),
    )
    if cases is None:
        part4 = {
            "status": "CASE_UNAVAILABLE",
            "reason": "未提供案例候选集",
            "cases": [],
        }
    else:
        part4 = dict(cases)
    part4.setdefault("resident_quotes_available", part4.get("status") == "AVAILABLE")
    if part4.get("status") != "AVAILABLE":
        if aggregate_descriptions:
            part4["status"] = "AGGREGATE_ONLY"
            part4["aggregate_descriptions"] = aggregate_descriptions
            part4["display_level"] = "AGGREGATE_ISSUE_DESCRIPTION"
            part4.setdefault(
                "reason_for_no_quotes",
                "真实脱敏原声与匿名化摘要均需逐条复核与展示授权；本轮尚未完成，"
                "因此以议题级聚合描述提供真实可追溯内容。",
            )
            degradations.append("CASE_AGGREGATE_ONLY")
        else:
            degradations.append("CASE_UNAVAILABLE")

    stability = compute_stability(store, city_id, quarter, city_l2, topic_ok, changes)

    if changes.get("status") == "AVAILABLE":
        prev_q = changes["previous_quarter"]
        prev_row = store.quarter_row(city_id, prev_q)
        prev_end = str(prev_row["observed_end"]) if prev_row and prev_row.get("observed_end") else None
        # completeness flags/warnings are ratio-based and already set in
        # compute_changes; only the raw previous end date is added here.
        changes["comparability"]["previous_observed_end"] = prev_end

    ctype_items = ctype_items_pre

    limitations = [
        "主题标签来自 V3 模型候选，参考来源为同源 AI 盲标（SAME_SOURCE_BLIND_REFERENCE），不是人工真值。",
        f"人工质量验证状态：{quality_cfg.get('manual_validation', 'PENDING_MANUAL_VALIDATION')}。",
        "V3 独立测试 L1 Macro-F1 0.7283、L2 支持类≥3 Macro-F1 0.6461；未达到挑战目标，低支持议题不得作为强结论。",
        "诉求性质（ctype）为模型预测候选；高置信度子集仅作辅助展示，不代表全部诉求结构。",
        store.cfg.section("policy").get("reply_interval_note", "回复日期间隔为公开的来件与回复日期间隔，不等同于行政办结耗时。"),
        "未知与未确认归属的地域记录单列，未并入任何城市。",
        "主要回复部门为回复部门口径，不代表实际承办部门。",
    ]
    if part4.get("status") == "AGGREGATE_ONLY":
        limitations.append(
            "典型市民声音以议题级聚合描述呈现（非居民原语）；"
            "真实脱敏原声与匿名化摘要需逐条复核与展示授权，本轮尚未完成。"
        )
    elif part4.get("status") != "AVAILABLE":
        limitations.append(f"典型市民声音不可用：{part4.get('reason', '')}")
    if changes["status"] == "NO_COMPARABLE_QUARTER":
        limitations.append(
            f"本季变化不可用：{changes.get('reason') or '无上一可比季度'}"
        )
    elif changes["status"] == "EXPLORATORY_SAMPLE_DIFF":
        limitations.append(
            "本季变化为探索性样本差异：上期或本期观测覆盖不足，"
            "差异不构成季度趋势，也不得作为正式季度变化结论。"
        )
    if not (features.get("target_comparability") or {}).get("comparable"):
        limitations.append(
            "目标城市本期未通过可比性门槛："
            f"{(features.get('target_comparability') or {}).get('reason') or '样本或观测条件不足'}；"
            "不得输出跨城强比较结论。"
        )
    if not (features.get("aggregation_completeness") or {}).get("complete"):
        limitations.append(
            "议题聚合不完整："
            f"{(features.get('aggregation_completeness') or {}).get('reason') or '计数与分母不一致'}。"
        )
    if not coverage_complete:
        limitations.append(coverage["note"])
    if part2_warning:
        limitations.append(part2_warning)
    excluded_candidates = int(features.get("candidate_count") or 0) - len(
        (features.get("display") or {}).get("items") or []
    )
    if excluded_candidates > 0:
        limitations.append(
            f"本期有 {excluded_candidates} 个候选议题未进入特色展示："
            "参考支持不足、差异未达展示门槛或参考不可用；相关数值仍保留在事实包中。"
        )

    # sections_status is the legacy API field; it is now derived from the single
    # authoritative status model so no renderer can disagree with another.
    _pre_payload = {
        "level": level,
        "part2_top_issues": {"status": part2_status, "warning": part2_warning},
        "part3_features": features,
        "part4_cases": part4,
        "part5_changes": changes,
        "denominators": {"messages": messages, "topic_ok_rows": topic_ok},
        "period": {"observed_start": None if observed_start is None else str(observed_start)},
    }
    _status = build_report_status(_pre_payload)
    sections_status = {
        e["id"]: e["status"] for e in _status["sections"] if e["id"] != "data_note"
    }
    for legacy_key in ("profile", "top_issues", "features", "cases", "changes"):
        sections_status.setdefault(legacy_key, "unavailable")
    sections_status["top_issues"] = sections_status.pop("top10", "unavailable")
    full_report_available = all(v == "available" for v in sections_status.values())

    overview = store.overview
    identity_accounting = {
        "identity_count": int(overview.get("identity_rows") or 0),
        "statistical_record_count": int(overview.get("current_identity_rows") or 0),
        "confirmed_duplicate_count": int(overview.get("duplicate_ingestion_rows") or 0),
        "topic_classified_count": int(overview.get("topic_ok_rows") or 0),
        "ctype_classified_count": int(overview.get("ctype_ok_rows") or 0),
        "duplicate_policy_version": "statistical-duplicate-policy-v1/1.0.0",
        "note": "身份量与统计量是两个不同指标，不能互相覆盖。",
    }

    payload = {
        "binding": binding,
        "level": level,
        "data_readiness": level,
        "sections_status": sections_status,
        "full_report_available": full_report_available,
        "identity_accounting": identity_accounting,
        "degradations": sorted(set(degradations)),
        "generated_at_utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
        "city": {
            "city_id": city_id,
            "city_name": meta["reporting_city_name"] if meta else None,
            "province": meta["reporting_province"] if meta else None,
            "region": meta["reporting_region"] if meta else None,
            "macro_region": meta["reporting_macro_region"] if meta else None,
        },
        "period": {
            "quarter": quarter,
            "label": quarter_label(quarter),
            "bounds": {"start": start, "end": end},
            "observed_start": None if observed_start is None else str(observed_start),
            "observed_end": observed_end_str,
            "coverage": coverage,
        },
        "denominators": {
            "messages": messages,
            "messages_definition": "该城市该季度的当前身份记录数",
            "topic_ok_rows": topic_ok,
            "topic_ok_definition": "V3 主题分类状态为 ok 的记录数",
            "ctype_ok_rows": ctype_ok,
            "valid_post_date_rows": int(row["valid_post_date_rows"]),
            "reply_date_present_rows": int(row["reply_date_present_rows"]),
            "reply_date_effective_rows": int(row["reply_date_effective_rows"]),
            "valid_reply_interval_rows": int(row["valid_reply_interval_rows"]),
            "privacy_flagged_rows": int(row["privacy_flagged_rows"]),
            "data_quality_ok_rows": int(row["data_quality_ok_rows"]),
            "low_confidence_rows": int(row["low_confidence_rows"]),
            "conf_ge_0_6_rows": int(row["conf_ge_0_6_rows"]),
            "conf_ge_0_8_rows": int(row["conf_ge_0_8_rows"]),
            "conf_ge_0_9_rows": int(row["conf_ge_0_9_rows"]),
        },
        "part1_profile": {
            "header": {
                "city": meta["reporting_city_name"] if meta else None,
                "province": meta["reporting_province"] if meta else None,
                "region": meta["reporting_region"] if meta else None,
            },
            "cards": [
                {
                    "key": "total_messages",
                    "label": "诉求总量",
                    "value": messages,
                    "unit": "条",
                    "definition": "该城市该季度的当前身份记录数",
                },
                {
                    "key": "period",
                    "label": "统计时段",
                    "value": quarter_label(quarter),
                    "observed": (
                        None
                        if observed_start is None
                        else f"{observed_start} 至 {observed_end}"
                    ),
                },
                {
                    "key": "main_department",
                    "label": "主要回复部门",
                    "value": dept.get("name"),
                    "category_label": dept.get("category_label"),
                    "messages": dept.get("messages"),
                    "share_pct": _pct(dept.get("share")),
                    "denominator": dept.get("denominator"),
                },
            ],
            "department": dept,
        },
        "part2_top_issues": {
            "status": part2_status,
            "warning": part2_warning,
            "denominator": denom,
            "denominator_definition": "该城市季度内 V3 主题分类状态为 ok 的记录数",
            "items": top_items,
            "available_issue_count": len(sorted_l2),
            "summary_sentence": summary_sentence,
            "topic_coverage": _share(topic_ok, messages),
            "low_confidence_share": _share(int(row["low_confidence_rows"]), topic_ok),
            "data_quality": {
                "privacy_flagged_rows": int(row["privacy_flagged_rows"]),
                "data_quality_ok_rows": int(row["data_quality_ok_rows"]),
                "messages": messages,
            },
        },
        "part3_features": features,
        "part4_cases": part4,
        "part5_changes": changes,
        "ctype": {
            "denominator": ctype_ok,
            "items": ctype_items,
            "non_conclusive_classes": list(quality_cfg.get("non_conclusive_ctype", [])),
        },
        "stability": stability,
        "limitations": limitations,
        "data_status": {
            "release_id": cfg.release_id,
            "statistics_version": cfg.statistics_version,
            "taxonomy_version": cfg.taxonomy_version,
            "template_version": cfg.template_version,
            "approval_status": cfg.raw["release"]["approval_status"],
            "manual_validation": quality_cfg.get("manual_validation"),
        },
    }

    payload["facts_hash"] = facts_hash(payload)
    stable = {k: v for k, v in payload.items() if k not in ("generated_at_utc", "facts_hash", "report_id", "content_model", "report_status")}
    payload["facts_hash_stable"] = facts_hash(stable)
    payload["report_id"] = f"{city_id}-{quarter}-{cfg.release_id}-{payload['facts_hash_stable'][:12]}"
    payload["report_status"] = build_report_status(payload)
    payload["content_model"] = build_content_model(payload)
    return payload


def build_eligibility_index(store: ProductStore) -> pl.DataFrame:
    """Report eligibility for every city-quarter combination that has data."""
    policy = store.cfg.section("policy")
    min_desc = int(policy["min_messages_descriptive"])
    min_full = int(policy["min_messages_complete"])
    min_cov = float(policy["min_topic_classified_ratio"])

    rows: list[dict] = []
    for city_id, quarter in store.all_city_quarters():
        row = store.quarter_row(city_id, quarter)
        messages = int(row["messages"])
        topic_ok = int(row["topic_ok_rows"])
        coverage = _share(topic_ok, messages) or 0.0
        prev = previous_quarter(quarter)
        has_prev = store.quarter_row(city_id, prev) is not None
        if messages < min_desc:
            level = "INSUFFICIENT_SAMPLE"
        elif messages < min_full or coverage < min_cov:
            level = "DESCRIPTIVE_ONLY"
        else:
            level = "COMPLETE"
        rows.append(
            {
                "reporting_city_id": city_id,
                "quarter": quarter,
                "messages": messages,
                "topic_ok_rows": topic_ok,
                "topic_coverage": coverage,
                "has_previous_quarter": has_prev,
                "previous_quarter": prev,
                "level": level,
            }
        )
    return pl.DataFrame(rows)
