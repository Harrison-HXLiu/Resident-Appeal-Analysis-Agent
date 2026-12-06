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

QUARTER_CN = {1: "一", 2: "二", 3: "三", 4: "四"}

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


def parse_quarter(quarter: str) -> tuple[int, int]:
    year_s, q_s = quarter.split("-Q")
    return int(year_s), int(q_s)


def previous_quarter(quarter: str) -> str:
    year, q = parse_quarter(quarter)
    if q == 1:
        return f"{year - 1}-Q4"
    return f"{year}-Q{q - 1}"


def quarter_label(quarter: str) -> str:
    year, q = parse_quarter(quarter)
    return f"{year}年第{QUARTER_CN[q]}季度"


def quarter_bounds(quarter: str) -> tuple[str, str]:
    year, q = parse_quarter(quarter)
    start_month = (q - 1) * 3 + 1
    end_month = start_month + 2
    last_day = {1: 31, 2: 28, 3: 31, 4: 30, 5: 31, 6: 30, 7: 31, 8: 31, 9: 30, 10: 31, 11: 30, 12: 31}[
        end_month
    ]
    if end_month == 2 and (year % 4 == 0 and (year % 100 != 0 or year % 400 == 0)):
        last_day = 29
    return f"{year}-{start_month:02d}-01", f"{year}-{end_month:02d}-{last_day:02d}"


def _canonical_json(payload: Any) -> str:
    return json.dumps(payload, ensure_ascii=False, sort_keys=True, separators=(",", ":"))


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


def build_reference_means(
    store: ProductStore,
    city_id: str,
    quarter: str,
) -> dict:
    ref_cfg = store.cfg.section("reference_cities")
    ref_ids: list[str] = [str(x) for x in ref_cfg["ids"]]
    ref_names = list(ref_cfg["names"])
    min_city_messages = int(ref_cfg.get("min_city_messages", 30))

    used: list[dict] = []
    excluded: list[dict] = []
    per_city_shares: dict[str, dict[str, float]] = {}
    per_city_counts: dict[str, dict[str, int]] = {}

    for rid, rname in zip(ref_ids, ref_names):
        row = store.quarter_row(rid, quarter)
        if row is None:
            excluded.append({"city_id": rid, "city_name": rname, "reason": "该季度无数据"})
            continue
        denom = int(row["topic_ok_rows"])
        if denom < min_city_messages:
            excluded.append(
                {
                    "city_id": rid,
                    "city_name": rname,
                    "reason": f"该季度主题成功分类量 {denom} 低于参考城市下限 {min_city_messages}",
                }
            )
            continue
        rows = store.l2_rows(rid, quarter)
        per_city_counts[rid] = {r["v3_topic_l2_id"]: int(r["messages"]) for r in rows}
        per_city_shares[rid] = {
            r["v3_topic_l2_id"]: int(r["messages"]) / denom for r in rows
        }
        used.append(
            {
                "city_id": rid,
                "city_name": rname,
                "topic_ok_rows": denom,
                "messages": int(row["messages"]),
            }
        )

    return {
        "reference_city_ids": ref_ids,
        "reference_city_names": ref_names,
        "weighting": ref_cfg.get("weighting", "equal_city_weight"),
        "primary_includes_target": bool(ref_cfg.get("primary_includes_target", True)),
        "sensitivity": ref_cfg.get("sensitivity", "leave_one_out"),
        "assumption_status": ref_cfg.get("assumption_status", "NOT_APPROVED_BY_CLIENT"),
        "min_city_messages": min_city_messages,
        "quarter": quarter,
        "used": used,
        "excluded": excluded,
        "per_city_shares": per_city_shares,
        "per_city_counts": per_city_counts,
    }


def compute_features(
    store: ProductStore,
    city_id: str,
    quarter: str,
    city_l2: list[dict],
    topic_ok: int,
) -> dict:
    report_cfg = store.cfg.section("report")
    policy = store.cfg.section("policy")
    max_featured = int(report_cfg["max_featured_issues"])
    min_ref = int(policy["min_reference_cities"])
    min_issue_messages = int(policy.get("min_feature_issue_messages", 20))
    min_ref_issue_messages = int(policy.get("min_reference_city_issue_messages", 10))

    ref = build_reference_means(store, city_id, quarter)
    used_ids = [u["city_id"] for u in ref["used"]]

    if len(used_ids) < min_ref or topic_ok <= 0:
        return {
            "status": "REFERENCE_UNAVAILABLE",
            "reason": (
                f"可用参考城市 {len(used_ids)} 个，少于下限 {min_ref}；或该城市季度主题成功分类量为 0"
            ),
            "reference": {k: v for k, v in ref.items() if k != "per_city_shares"},
            "items": [],
            "chart": None,
        }

    candidates: list[dict] = []
    for row in city_l2:
        l2_id = row["v3_topic_l2_id"]
        messages = int(row["messages"])
        if messages < min_issue_messages:
            continue
        support = store.national_l2_support(l2_id)
        if support and bool(support.get("low_support")):
            continue
        city_share = messages / topic_ok
        available = {cid: ref["per_city_shares"][cid].get(l2_id) for cid in used_ids}
        present = {cid: v for cid, v in available.items() if v is not None}
        if len(present) < min_ref:
            continue
        counts = {cid: ref["per_city_counts"][cid].get(l2_id, 0) for cid in present}
        min_ref_count = min(counts.values()) if counts else 0
        mean_all = sum(present.values()) / len(present)
        loo_values = {cid: v for cid, v in present.items() if cid != city_id}
        mean_loo = (sum(loo_values.values()) / len(loo_values)) if loo_values else None
        candidates.append(
            {
                "l2_id": l2_id,
                "l2_name": store.taxonomy.l2_name(l2_id),
                "l1_id": row["v3_topic_l1_id"],
                "l1_name": store.taxonomy.l1_name(row["v3_topic_l1_id"]),
                "messages": messages,
                "city_share": round(city_share, 6),
                "city_share_pct": round(city_share * 100, 2),
                "reference_mean": round(mean_all, 6),
                "reference_mean_pct": round(mean_all * 100, 2),
                "diff_pp": round((city_share - mean_all) * 100, 2),
                "reference_city_count": len(present),
                "reference_city_shares_pct": {
                    cid: round(v * 100, 2) for cid, v in sorted(present.items())
                },
                "reference_city_messages": {cid: int(n) for cid, n in sorted(counts.items())},
                "min_reference_city_messages": int(min_ref_count),
                "reference_low_support": bool(min_ref_count < min_ref_issue_messages),
                "leave_one_out_mean_pct": None if mean_loo is None else round(mean_loo * 100, 2),
                "leave_one_out_diff_pp": (
                    None if mean_loo is None else round((city_share - mean_loo) * 100, 2)
                ),
            }
        )

    candidates.sort(key=lambda c: c["diff_pp"], reverse=True)
    selected = [c for c in candidates if c["diff_pp"] > 0][:max_featured]

    if not selected:
        return {
            "status": "NO_SUPPORTED_FEATURE",
            "reason": "没有议题同时满足样本量、参考城市可用性与高于参考均值的要求，因此不生成特色议题",
            "reference": {k: v for k, v in ref.items() if k != "per_city_shares"},
            "items": [],
            "chart": None,
        }

    return {
        "status": "AVAILABLE",
        "reference": {k: v for k, v in ref.items() if k != "per_city_shares"},
        "items": selected,
        "candidate_count": len(candidates),
        "chart": {
            "type": "horizontal_bar_with_reference_marker",
            "bars": [
                {
                    "l2_id": c["l2_id"],
                    "label": c["l2_name"],
                    "city_share_pct": c["city_share_pct"],
                    "reference_mean_pct": c["reference_mean_pct"],
                    "diff_pp": c["diff_pp"],
                }
                for c in selected
            ],
            "reference_marker": "per_issue",
            "reference_note": (
                "甲方 PDF 的虚线为“全国（现为五城）均值”。每个议题的参考均值不同，"
                "因此按议题分别给出虚线位置；前端可为每个柱子叠加对应虚线标记。"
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

    items.sort(key=lambda x: abs(x["diff_pp"]), reverse=True)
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

    return {
        "status": "AVAILABLE",
        "previous_quarter": prev,
        "previous_quarter_label": quarter_label(prev),
        "comparability": {
            "same_model": True,
            "same_statistics_policy": True,
            "current_topic_ok_rows": topic_ok,
            "previous_topic_ok_rows": prev_ok,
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
        payload = {
            "binding": binding,
            "level": level,
            "degradations": degradations,
            "city": meta,
            "part1_profile": None,
            "part2_top_issues": None,
            "part3_features": None,
            "part4_cases": {"status": "CASE_UNAVAILABLE", "reason": "该城市季度无数据", "cases": []},
            "part5_changes": {"status": "NO_COMPARABLE_QUARTER", "reason": "该城市季度无数据", "items": []},
        }
        payload["facts_hash"] = facts_hash(payload)
        payload["report_id"] = f"{city_id}-{quarter}-{cfg.release_id}-{payload['facts_hash'][:12]}"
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
        "note": (
            "该季度实际观测已覆盖整个季度。"
            if coverage_complete
            else f"该季度实际观测仅覆盖至 {observed_end_str}，未覆盖至季度末 {end}；"
            "本期数量与占比反映的是已采集数据，不代表完整季度。"
        ),
    }

    dept = select_main_department(store.dept_rows(city_id, quarter))
    if dept["status"] != "AVAILABLE":
        degradations.append("DEPARTMENT_UNAVAILABLE")

    top_n = int(report_cfg["top_n_issues"])
    denom = topic_ok
    sorted_l2 = sorted(city_l2, key=lambda r: int(r["messages"]), reverse=True)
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
        total_pct = round(sum(i["share_pct"] or 0 for i in head), 2)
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
            f"{policy['min_messages_descriptive']}；下列排名仅反映极小样本，不得作为议题结构结论。"
        )

    features = compute_features(store, city_id, quarter, city_l2, topic_ok)
    if features["status"] != "AVAILABLE":
        degradations.append("FEATURE_UNAVAILABLE")

    changes = compute_changes(store, city_id, quarter, city_l2, topic_ok)
    if changes["status"] != "AVAILABLE":
        degradations.append("NO_COMPARABLE_QUARTER")

    if cases is None:
        part4 = {
            "status": "CASE_UNAVAILABLE",
            "reason": "未提供案例候选集",
            "cases": [],
        }
    else:
        part4 = cases
    if part4["status"] != "AVAILABLE":
        degradations.append("CASE_UNAVAILABLE")

    stability = compute_stability(store, city_id, quarter, city_l2, topic_ok, changes)

    if changes.get("status") == "AVAILABLE":
        prev_q = changes["previous_quarter"]
        prev_row = store.quarter_row(city_id, prev_q)
        prev_end = str(prev_row["observed_end"]) if prev_row and prev_row.get("observed_end") else None
        prev_start, prev_quarter_end = quarter_bounds(prev_q)
        prev_complete = prev_end is not None and prev_end >= prev_quarter_end
        changes["comparability"]["current_quarter_complete"] = bool(coverage_complete)
        changes["comparability"]["previous_quarter_complete"] = bool(prev_complete)
        changes["comparability"]["previous_observed_end"] = prev_end
        if not coverage_complete or not prev_complete:
            changes["comparability"]["coverage_warning"] = (
                f"本期观测至 {observed_end_str}，上期观测至 {prev_end}；"
                "任一季度未覆盖完整季度时，占比变化可能受采集进度影响。"
            )

    ctype_items = [
        {
            "predicted_type": r["v3_predicted_type"],
            "messages": int(r["messages"]),
            "share_pct": _pct(_share(int(r["messages"]), ctype_ok)),
            "high_confidence_rows": int(r.get("high_confidence_rows") or 0),
            "high_confidence_share_pct": _pct(
                _share(int(r.get("high_confidence_rows") or 0), int(r["messages"]))
            ),
            "conclusive": r["v3_predicted_type"] not in set(quality_cfg.get("non_conclusive_ctype", [])),
        }
        for r in store.ctype_rows(city_id, quarter)
    ]

    limitations = [
        "主题标签来自 V3 模型候选，参考来源为同源 AI 盲标（SAME_SOURCE_BLIND_REFERENCE），不是人工真值。",
        f"人工质量验证状态：{quality_cfg.get('manual_validation', 'PENDING_MANUAL_VALIDATION')}。",
        "V3 独立测试 L1 Macro-F1 0.7283、L2 支持类≥3 Macro-F1 0.6461；未达到挑战目标，低支持议题不得作为强结论。",
        "诉求性质（ctype）为模型预测候选；高置信度子集仅作辅助展示，不代表全部诉求结构。",
        "回复日期间隔为公开的来件与回复日期间隔，不等同于行政办结耗时。",
        "未知与未确认归属的地域记录单列，未并入任何城市。",
        "主要回复部门为回复部门口径，不代表实际承办部门。",
    ]
    if part4["status"] != "AVAILABLE":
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

    payload = {
        "binding": binding,
        "level": level,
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
    payload["report_id"] = f"{city_id}-{quarter}-{cfg.release_id}-{payload['facts_hash'][:12]}"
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
