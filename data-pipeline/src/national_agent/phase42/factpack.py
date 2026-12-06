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
        cohort_city_ids,
        cohort_quality_status,
        comparability_status,
        national_pooled_share,
        per_issue_reference,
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
        "mixing_prohibited": True,
    }

    if topic_ok <= 0:
        return {
            "status": "REFERENCE_UNAVAILABLE",
            "reason": "该城市季度主题成功分类量为 0，无法计算占比",
            "policy": policy_payload,
            "items": [],
            "chart": None,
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
    if primary["cohort"]["reference_city_count"] < min_ref:
        return {
            "status": "REFERENCE_UNAVAILABLE",
            "reason": (
                f"主统计 {primary_id} 可用参考城市 "
                f"{primary['cohort']['reference_city_count']} 个，少于下限 {min_ref}"
            ),
            "policy": policy_payload,
            "reference_cohorts": cohorts,
            "items": [],
            "chart": None,
        }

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
                    "low_support": issue_ref["low_support"],
                },
                "comparability_status": cohort["comparability_status"],
                "sensitivity": {"reference_city_shares": issue_ref["reference_city_shares"]},
                "limitations": (
                    ["参考城市该议题条数过低，参考均值噪声较大"] if issue_ref["low_support"] else []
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

    candidates.sort(key=lambda c: (c["primary_delta_pp"] is None, -(c["primary_delta_pp"] or 0)))
    selected = [c for c in candidates if (c["primary_delta_pp"] or 0) > 0][:max_featured]

    if not selected:
        return {
            "status": "NO_SUPPORTED_FEATURE",
            "reason": "没有议题同时满足样本量、参考城市可用性与高于参考均值的要求，因此不生成特色议题",
            "policy": policy_payload,
            "reference_cohorts": cohorts,
            "items": [],
            "chart": None,
        }

    return {
        "status": "AVAILABLE",
        "policy": policy_payload,
        "primary_statistic_id": primary_id,
        "reference_cohorts": cohorts,
        "items": selected,
        "candidate_count": len(candidates),
        "chart": {
            "type": "horizontal_bar_with_reference_marker",
            "bars": [
                {
                    "l2_id": c["l2_id"],
                    "label": c["l2_name"],
                    "city_share": c["city_share"],
                    "reference_share": c["statistics"][primary_id]["reference_share"],
                    "delta_pp": c["statistics"][primary_id]["delta_pp"],
                }
                for c in selected
            ],
            "reference_marker": "per_issue",
            "primary_statistic_id": primary_id,
            "reference_note": (
                "甲方 PDF 的虚线为「全国（现为五城）均值」。每个议题的参考均值不同，"
                "因此按议题分别给出虚线位置；A/B/C 三个统计分别返回，不得混用。"
            ),
        },
    }



def compute_changes(
    store: ProductStore,
    city_id: str,
    quarter: str,
    city_l2: list[dict],
    topic_ok: int,
) -> dict:
    report_cfg = store.cfg.section("report")
    policy = store.cfg.section("policy")
    max_cards = int(report_cfg["max_change_cards"])
    min_cards = int(report_cfg["min_change_cards"])
    min_messages = int(policy["min_messages_descriptive"])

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

    prev_shares = {
        r["v3_topic_l2_id"]: int(r["messages"]) / prev_ok for r in store.l2_rows(city_id, prev)
    }
    curr_shares = {r["v3_topic_l2_id"]: int(r["messages"]) / topic_ok for r in city_l2}

    items: list[dict] = []
    for l2_id, curr in curr_shares.items():
        prev_share = prev_shares.get(l2_id)
        if prev_share is None:
            continue
        support = store.national_l2_support(l2_id)
        if support and bool(support.get("low_support")):
            continue
        diff = (curr - prev_share) * 100
        items.append(
            {
                "l2_id": l2_id,
                "l2_name": store.taxonomy.l2_name(l2_id),
                "l1_id": store.taxonomy.l2_parent(l2_id),
                "l1_name": store.taxonomy.l1_name(store.taxonomy.l2_parent(l2_id)),
                "previous_share_pct": round(prev_share * 100, 2),
                "current_share_pct": round(curr * 100, 2),
                "diff_pp": round(diff, 2),
                "direction": "up" if diff > 0 else ("down" if diff < 0 else "flat"),
                "previous_messages": int(round(prev_share * prev_ok)),
                "current_messages": int(round(curr * topic_ok)),
            }
        )

    items.sort(key=lambda x: (-abs(x["diff_pp"]), x["l2_id"]))
    selected = items[:max_cards]
    if len(selected) < min_cards:
        return {
            "status": "NO_COMPARABLE_QUARTER",
            "reason": (
                f"可比较且有充分支持的议题变化仅 {len(selected)} 项，少于下限 {min_cards}，不生成变化卡片"
            ),
            "previous_quarter": prev,
            "items": [],
        }

    curr_row = store.quarter_row(city_id, quarter)
    min_ratio = float(policy.get("min_observed_days_ratio", 0.6))
    curr_ratio = (
        round(int(curr_row["observed_days"]) / _quarter_days(quarter), 4) if curr_row is not None else None
    )
    prev_ratio = round(int(prev_row["observed_days"]) / _quarter_days(prev), 4)
    curr_complete = bool(curr_ratio is not None and curr_ratio >= min_ratio)
    prev_complete = bool(prev_ratio >= min_ratio)
    coverage_warning = None
    if not curr_complete or not prev_complete:
        coverage_warning = (
            f"本期观测天数比例 {curr_ratio:.1%}、上期 {prev_ratio:.1%}"
            f"（最低要求 {min_ratio:.0%}）；季度覆盖不足时，占比变化可能受采集进度影响。"
        )

    return {
        "status": "AVAILABLE",
        "previous_quarter": prev,
        "previous_quarter_label": quarter_label(prev),
        "comparability": {
            "same_model": True,
            "same_statistics_policy": True,
            "current_topic_ok_rows": topic_ok,
            "previous_topic_ok_rows": prev_ok,
            "current_observed_days_ratio": curr_ratio,
            "previous_observed_days_ratio": prev_ratio,
            "current_quarter_complete": curr_complete,
            "previous_quarter_complete": prev_complete,
            "coverage_warning": coverage_warning,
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

    These are derived from real statistics and are explicitly *not* resident
    quotes, so they can be shown without an individual case review. They never
    contain case text, names, addresses or exact dates.
    """
    descriptions: list[dict] = []
    top_ctype = ctype_items[0] if ctype_items else None
    stable_rank = topic_ok >= min_descriptive
    for rank, item in enumerate(top_items[:2], start=1):
        if not item.get("conclusive", True):
            continue
        rank_part = f"，位列第 {rank}" if stable_rank else ""
        text = (
            f"本期该市「{item['l2_name']}」相关诉求 {int(item['messages']):,} 条，"
            f"占已成功分类诉求的 {float(item['share_pct']):.2f}%{rank_part}。"
        )
        if top_ctype is not None:
            text += (
                f"该市本期诉求性质以「{top_ctype['predicted_type']}」为主，"
                f"占已分类诉求的 {float(top_ctype['share_pct']):.2f}%。"
            )
        if not stable_rank:
            text += "（本季主题成功分类量低于稳定排名的样本下限，不标注具体位次。）"
        descriptions.append(
            {
                "display_type": "AGGREGATE_ISSUE_DESCRIPTION",
                "topic_id": item["l2_id"],
                "topic_name": item["l2_name"],
                "text": text,
                "is_resident_quote": False,
                "display_status": "AVAILABLE",
                "review_status": "AGGREGATE_STAT_ONLY",
                "source_description": "基于本期真实统计与合规案例归纳，不是具体居民案例，也不是居民原话。",
                "limitations": [
                    "议题级聚合描述，不含任何具体居民信息",
                    "不得作为居民引语引用",
                ],
            }
        )
    return descriptions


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
        stable = {k: v for k, v in payload.items() if k not in ("generated_at_utc", "facts_hash", "report_id")}
        payload["facts_hash_stable"] = facts_hash(stable)
        payload["report_id"] = f"{city_id}-{quarter}-{cfg.release_id}-{payload['facts_hash_stable'][:12]}"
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
    if features["status"] != "AVAILABLE":
        degradations.append("FEATURE_UNAVAILABLE")

    changes = compute_changes(store, city_id, quarter, city_l2, topic_ok)
    if changes["status"] != "AVAILABLE":
        degradations.append("NO_COMPARABLE_QUARTER")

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
        "回复日期间隔为公开的来件与回复日期间隔，不等同于行政办结耗时。",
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
    if changes["status"] != "AVAILABLE":
        limitations.append(f"本季变化不可用：{changes.get('reason', '')}")
    if not coverage_complete:
        limitations.append(coverage["note"])
    if part2_warning:
        limitations.append(part2_warning)
    for item in features.get("items") or []:
        if item.get("reference_low_support"):
            limitations.append(
                f"特色议题 {item['l2_name']} 的参考均值中，存在参考城市该议题条数仅 "
                f"{item['min_reference_city_messages']} 条，参考均值噪声较大，差异幅度需谨慎解读。"
            )

    def _section_status_profile() -> str:
        if not dept or dept.get("status") != "AVAILABLE":
            return "degraded"
        return "available"

    def _section_status_issues() -> str:
        status = part2_status
        if status == "AVAILABLE":
            return "available"
        if status == "INSUFFICIENT_SAMPLE":
            return "degraded"
        return "unavailable"

    def _section_status_features() -> str:
        if features.get("status") != "AVAILABLE":
            return "unavailable"
        if not features.get("policy", {}).get("approved_by_client"):
            return "degraded"
        cohorts = features.get("reference_cohorts") or {}
        if any(not c.get("is_full_cohort") for c in cohorts.values()):
            return "degraded"
        return "available"

    def _section_status_cases() -> str:
        status = part4.get("status")
        if status == "AVAILABLE":
            return "available"
        if status == "AGGREGATE_ONLY":
            return "degraded"
        if status == "PENDING_APPROVAL":
            return "pending_approval"
        return "unavailable"

    def _section_status_changes() -> str:
        return "available" if changes.get("status") == "AVAILABLE" else "unavailable"

    sections_status = {
        "profile": _section_status_profile(),
        "top_issues": _section_status_issues(),
        "features": _section_status_features(),
        "cases": _section_status_cases(),
        "changes": _section_status_changes(),
    }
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
    stable = {k: v for k, v in payload.items() if k not in ("generated_at_utc", "facts_hash", "report_id")}
    payload["facts_hash_stable"] = facts_hash(stable)
    payload["report_id"] = f"{city_id}-{quarter}-{cfg.release_id}-{payload['facts_hash_stable'][:12]}"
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
