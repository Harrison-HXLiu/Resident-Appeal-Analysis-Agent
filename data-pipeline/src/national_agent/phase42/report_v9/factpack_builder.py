"""Deterministic factpack builder for the Phase 9.0 national report engine.

Dependencies: Python stdlib + polars (+ PyYAML only for reading taxonomy YAML).
Never reads resident text files, never touches controlled semantic excerpts, and
never imports pandas/numpy.
"""
from __future__ import annotations

import csv
import hashlib
import json
import math
import re
from collections import Counter
from pathlib import Path
from typing import Any, Iterable

import polars as pl

from .definitions import (
    DIMENSION_SPECS,
    NBS_PROVINCE_TO_REGION,
    build_definitions,
    nbs_region_for_province,
)
from .grouping import (
    RULES_MODE_DEFAULT,
    RULES_VERSION,
    TIE_RULE,
    assign_groups_for_cities,
    clean_year,
    compute_industry_cutpoints,
    tercile_cutpoints,
    to_float,
)

FACTPACK_SCHEMA = "rads-phase9-national-factpack-v1"
FACTPACK_VERSION = "national-factpack-v9.0.0"
TEMPLATE_VERSION = "national-report-v9.0.0"

MIN_WINDOW_TOPIC_OK = 50000
MIN_WINDOW_CITIES = 40
MIN_QUARTER_VOLUME_RATIO = 0.2
MIN_QUARTER_CITY_RATIO = 0.2

PHRASE_BLOCKLIST_EXACT = sorted([
    "石沉大海", "十全十美", "严重影响", "十分严重", "情况严重", "谢谢", "谢谢领导",
    "感谢领导", "领导您好", "尊敬的领导", "希望解决", "领导",
])
PHRASE_GENERIC_EXACT = sorted(["问题", "反映问题", "投诉", "建议"])
PHRASE_BLOCKLIST_SUBSTR = sorted(["谢谢", "感谢领导", "尊敬的领导", "领导您好"])
GENERIC_EXACT_SET = set(PHRASE_BLOCKLIST_EXACT) | set(PHRASE_GENERIC_EXACT)

NUMERIC_MASTER_COLUMNS = {
    "city_size_pop_wan", "gdp_per_capita_yuan", "urban_income_yuan",
    "first_industry_value_yi", "second_industry_value_yi", "third_industry_value_yi",
    "first_industry_share", "second_industry_share", "third_industry_share",
    "permanent_pop_wan", "registered_pop_wan", "population_m_pct",
    "pop_struct_perm_wan", "pop_struct_reg_wan",
}
YEAR_MASTER_COLUMNS = {
    "gdp_per_capita_year", "urban_income_year", "industry_value_year",
    "industry_share_year", "permanent_pop_year", "registered_pop_year", "pop_struct_year",
}
GROUP_MASTER_COLUMNS = {
    "city_size_group_4", "economic_group", "income_group", "industry_structure_group",
    "population_structure_group", "region_official",
}

PHRASES_DISPLAY_NOTE = (
    "语义短语均来自公开版分层抽样聚类归并结果，为真实留言抽取的短表述而非完整原句；"
    "正文统一引用“样本中含该表述的比例”（样本中含该主短语表述的留言占比，分母为该二级事项分层抽样样本量），"
    "该抽样来自约199万条去重标注候选池的平台均衡分层抽样（单个二级事项样本上限400条），与发布包全量统计分母不同，"
    "抽样内比例绝不直接外推为全国总体发生率或全量留言人数；轮廓系数偏低的二级事项短语仅作软语义方向参考；"
    "内容短语仅用于研究语义归并，不构成新增正式三级标签。"
)


def canonical_json_bytes(obj: dict) -> bytes:
    return json.dumps(obj, ensure_ascii=False, sort_keys=True, separators=(",", ":")).encode("utf-8")


def canonical_factpack_without_hash(factpack: dict) -> dict:
    return {k: v for k, v in factpack.items() if k != "factpack_sha256"}


def compute_factpack_sha256(factpack: dict) -> str:
    return hashlib.sha256(canonical_json_bytes(canonical_factpack_without_hash(factpack))).hexdigest()


def factpack_sha256(factpack: dict) -> str:
    """Return stored hash after verifying integrity (or compute if absent)."""
    stored = factpack.get("factpack_sha256")
    calc = compute_factpack_sha256(factpack)
    if stored and stored != calc:
        raise ValueError(f"factpack_sha256 mismatch: stored={stored} computed={calc}")
    return calc


def save_factpack(factpack: dict, path: Path | str, indent: int | None = None) -> str:
    """Set deterministic hash and write canonical-key-order JSON. Returns sha256."""
    factpack["factpack_sha256"] = compute_factpack_sha256(factpack)
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    if indent is None:
        text = json.dumps(factpack, ensure_ascii=False, sort_keys=True, separators=(",", ":"))
    else:
        text = json.dumps(factpack, ensure_ascii=False, sort_keys=True, indent=indent)
    path.write_text(text, encoding="utf-8")
    return factpack["factpack_sha256"]


def sha256_file(path: Path) -> str:
    h = hashlib.sha256()
    with Path(path).open("rb") as f:
        for chunk in iter(lambda: f.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


# ---------------------------------------------------------------------------
# Period helpers
# ---------------------------------------------------------------------------

def parse_period(period: str) -> tuple[int | None, str]:
    p = str(period).strip()
    if p == "all":
        return None, "ALL_SCOPE"
    m = re.fullmatch(r"(\d{4})-(ALL|H1|Q[1-4])", p)
    if not m:
        raise ValueError(f"Unsupported period format: {period!r} (expected YYYY-ALL, YYYY-H1, YYYY-Q1…Q4 or all)")
    return int(m.group(1)), m.group(2)


def required_quarter_numbers(period: str) -> list[int] | None:
    _, wt = parse_period(period)
    if period == "all" or wt == "ALL_SCOPE":
        return None
    if wt.startswith("Q"):
        return [int(wt[1])]
    return [1, 2, 3, 4] if wt == "ALL" else [1, 2]


def quarters_for_period(period: str) -> list[str] | None:
    y, wt = parse_period(period)
    if y is None:
        return None
    qnums = required_quarter_numbers(period) or []
    return [f"{y}-Q{q}" for q in qnums]


def period_label(period: str) -> str:
    if period == "all":
        return "全部历史观察期"
    y, wt = parse_period(period)
    if wt.startswith("Q"):
        return f"{y}年第{'一二三四'[int(wt[1])-1]}季度"
    return f"{y}年全年" if wt == "ALL" else f"{y}年上半年"


def window_type_of(period: str) -> str:
    _, wt = parse_period(period)
    return "ALL" if wt == "ALL_SCOPE" else wt


def trend_window_type_for_period(period: str) -> str:
    return window_type_of(period)


# ---------------------------------------------------------------------------
# Taxonomy & master loading
# ---------------------------------------------------------------------------

def load_taxonomy(taxonomy_yaml: Path | str) -> dict[str, Any]:
    import yaml  # PyYAML is available in rads-data container

    raw = yaml.safe_load(Path(taxonomy_yaml).read_text(encoding="utf-8"))
    retired = {str(r["retired_id"]) for r in raw.get("retired_topics", [])}
    l1_ids: list[str] = []
    l1_names: dict[str, str] = {}
    l2_meta: dict[str, dict[str, Any]] = {}
    l1_children: dict[str, list[str]] = {}
    for entry in raw["labels"]:
        l1_id = str(entry["label_id"]).split("_", 1)[0]
        l1_name = str(entry["name"])
        l1_ids.append(l1_id)
        l1_names[l1_id] = l1_name
        children: list[str] = []
        for sec in entry.get("secondary", []):
            l2_id = str(sec["l2_id"])
            if l2_id in retired:
                continue
            children.append(l2_id)
            l2_meta[l2_id] = {
                "l2_id": l2_id,
                "l2_name": str(sec["l2_name"]),
                "l1_id": str(sec.get("l1_id") or l1_id).split("_", 1)[0],
                "l1_name": l1_name,
                "definition": str(sec.get("l2_definition") or "").replace("「", "").replace("」", ""),
            }
        l1_children[l1_id] = children
    l1_ids = sorted(l1_ids)
    l2_ids = sorted(l2_meta)
    return {
        "taxonomy_version": str(raw["taxonomy_version"]),
        "l1_ids": l1_ids,
        "l1_names": l1_names,
        "l1_children": l1_children,
        "l2_meta": l2_meta,
        "l2_ids": l2_ids,
        "l1_count": len(l1_ids),
        "l2_count": len(l2_ids),
        "retired_l2_ids": sorted(retired),
    }


def load_master_csv(master_csv: Path | str) -> list[dict[str, Any]]:
    path = Path(master_csv)
    with path.open(encoding="utf-8-sig", newline="") as f:
        reader = csv.DictReader(f)
        out: list[dict[str, Any]] = []
        for raw in reader:
            row: dict[str, Any] = {}
            for k, v in raw.items():
                if k is None:
                    continue
                if k in NUMERIC_MASTER_COLUMNS:
                    row[k] = to_float(v)
                elif k in YEAR_MASTER_COLUMNS:
                    row[k] = clean_year(v)
                elif k in GROUP_MASTER_COLUMNS:
                    s = (v or "").strip()
                    row[k] = "" if s in ("", "UNKNOWN", "None", "nan", "NULL") else s
                elif k == "reporting_city_id":
                    s = (v or "").strip()
                    row[k] = s.zfill(6) if s.isdigit() and len(s) < 6 else s
                else:
                    row[k] = (v or "").strip() if isinstance(v, str) else v
            out.append(row)
    out.sort(key=lambda r: str(r.get("reporting_city_id", "")))
    return out


# ---------------------------------------------------------------------------
# Release loading, eligibility & denominator reconciliation
# ---------------------------------------------------------------------------

def _apply_eligibility_filters(df: pl.DataFrame) -> pl.DataFrame:
    # Release map/statistics parquets are pre-filtered aggregates; apply explicit flags if present.
    if "statistics_eligible" in df.columns:
        df = df.filter(pl.col("statistics_eligible") == True)  # noqa: E712
    if "v3_status" in df.columns:
        df = df.filter(pl.col("v3_status") == "ok")
    if "topic_status" in df.columns and "v3_status" not in df.columns:
        df = df.filter(pl.col("topic_status") == "ok")
    return df


def load_release_tables(release_dir: Path | str) -> dict[str, Any]:
    rel = Path(release_dir)
    idx = _apply_eligibility_filters(pl.read_parquet(rel / "statistics" / "city_quarter_index.parquet"))
    l1 = _apply_eligibility_filters(pl.read_parquet(rel / "map" / "city_quarter_topic_l1.parquet"))
    l2 = _apply_eligibility_filters(pl.read_parquet(rel / "map" / "city_quarter_topic_l2.parquet"))
    city = pl.read_parquet(rel / "statistics" / "city.parquet")
    nat_l1 = pl.read_parquet(rel / "statistics" / "national_l1.parquet")
    nat_l2 = pl.read_parquet(rel / "statistics" / "national_l2.parquet")
    national_overview = json.loads((rel / "statistics" / "national_overview.json").read_text(encoding="utf-8"))
    manifest = json.loads((rel / "RELEASE_MANIFEST.json").read_text(encoding="utf-8")) if (rel / "RELEASE_MANIFEST.json").exists() else {}
    attrs_path = rel / "statistics" / "attributes_overview.json"
    attrs = json.loads(attrs_path.read_text(encoding="utf-8")) if attrs_path.exists() else {}
    reply_sum_path = rel / "statistics" / "reply_interval_summary.json"
    reply_sum = json.loads(reply_sum_path.read_text(encoding="utf-8")) if reply_sum_path.exists() else {}
    return {
        "idx": idx,
        "l1": l1,
        "l2": l2,
        "city": city,
        "nat_l1": nat_l1,
        "nat_l2": nat_l2,
        "national_overview": national_overview,
        "manifest": manifest,
        "attributes_overview": attrs,
        "reply_interval_summary": reply_sum,
        "release_dir": str(rel),
    }


def _reconcile_denominators(tables: dict[str, Any], tax: dict[str, Any]) -> tuple[dict[str, Any], dict[str, Any]]:
    idx = tables["idx"]
    l1 = tables["l1"]
    l2 = tables["l2"]
    city = tables["city"]
    nat_over = tables["national_overview"]

    # Filter L2 to active taxonomy L2 with matching L1 parent (0 dropped expected on verified release)
    l2_meta = tax["l2_meta"]
    l2_valid_expr = pl.col("v3_topic_l2_id").is_in(list(l2_meta.keys()))
    l2_active = l2.filter(l2_valid_expr)
    l2_dropped_unknown = int(l2.height - l2_active.height)
    tax_map_df = pl.DataFrame({
        "v3_topic_l2_id": [k for k in sorted(l2_meta.keys())],
        "tax_l1_id": [l2_meta[k]["l1_id"] for k in sorted(l2_meta.keys())],
    })
    l2_join_tax = l2_active.join(tax_map_df, on="v3_topic_l2_id", how="left")
    parent_mismatch_rows = int(l2_join_tax.filter(pl.col("tax_l1_id") != pl.col("v3_topic_l1_id"))["messages"].sum())
    l1_dropped = int(l1.filter(~pl.col("v3_topic_l1_id").is_in(tax["l1_ids"]))["messages"].sum())

    idx_cq = idx.group_by(["reporting_city_id", "quarter_effective"]).agg(pl.col("topic_ok_rows").sum().alias("idx_ok"))
    l1_cq = l1.group_by(["reporting_city_id", "quarter_effective"]).agg(pl.col("messages").sum().alias("l1_m"))
    l2_cq = l2.group_by(["reporting_city_id", "quarter_effective"]).agg(pl.col("messages").sum().alias("l2_m"))
    j = (
        idx_cq.join(l1_cq, on=["reporting_city_id", "quarter_effective"], how="full", coalesce=True)
        .join(l2_cq, on=["reporting_city_id", "quarter_effective"], how="full", coalesce=True)
        .fill_null(0)
    )
    idx_vs_l1_cells = int(j.filter(pl.col("idx_ok") != pl.col("l1_m")).height)
    l1_vs_l2_cells = int(j.filter(pl.col("l1_m") != pl.col("l2_m")).height)
    l1_vs_l2_by_l1 = l1.group_by(["reporting_city_id", "quarter_effective", "v3_topic_l1_id"]).agg(pl.col("messages").sum().alias("a")).join(
        l2.group_by(["reporting_city_id", "quarter_effective", "v3_topic_l1_id"]).agg(pl.col("messages").sum().alias("b")),
        on=["reporting_city_id", "quarter_effective", "v3_topic_l1_id"], how="full", coalesce=True,
    ).fill_null(0)
    parent_cell_mismatches = int(l1_vs_l2_by_l1.filter(pl.col("a") != pl.col("b")).height)

    index_ok_sum = int(idx["topic_ok_rows"].sum())
    index_msg_sum = int(idx["messages"].sum())
    l1_sum = int(l1["messages"].sum())
    l2_sum = int(l2["messages"].sum())
    city_ok_sum = int(city["topic_ok_rows"].sum())
    city_msg_sum = int(city["messages"].sum())
    nat_ok = int(nat_over["topic_ok_rows"])
    nat_identity = int(nat_over["current_identity_rows"])
    nat_l1_sum = int(tables["nat_l1"]["messages"].sum())
    nat_l2_sum = int(tables["nat_l2"]["messages"].sum())

    city_to_index_diff = city_ok_sum - index_ok_sum
    national_to_city_diff = nat_ok - city_ok_sum

    reconciliation = {
        "scope_rule": (
            "城市可比口径（地图可报告口径 map_scope_rows）：geo_status=reportable、quarter_effective非空且v3_status=ok的留言；"
            "报告全国概览、年度趋势和城市六维分组统一使用该口径分母，确保分子（L1/L2聚合表messages）与分母严格同范围。"
        ),
        "index_topic_ok_sum": index_ok_sum,
        "index_messages_sum": index_msg_sum,
        "l1_messages_sum": l1_sum,
        "l2_messages_sum": l2_sum,
        "l1_active_taxonomy_filtered_out_messages": l1_dropped,
        "l2_unknown_l2_filtered_out_rows": l2_dropped_unknown,
        "l2_parent_l1_mismatch_messages": parent_mismatch_rows,
        "city_parquet_topic_ok_sum": city_ok_sum,
        "city_parquet_messages_sum": city_msg_sum,
        "national_overview_topic_ok_rows": nat_ok,
        "national_l1_messages_sum": nat_l1_sum,
        "national_l2_messages_sum": nat_l2_sum,
        "national_overview_current_identity_rows": nat_identity,
        "national_overview_map_scope_rows": int(nat_over.get("map_scope_rows", index_ok_sum)),
        "index_equals_l1_equals_l2": bool(index_ok_sum == l1_sum == l2_sum and l1_dropped == 0 and l2_dropped_unknown == 0),
        "index_vs_l1_mismatch_city_quarter_cells": idx_vs_l1_cells,
        "l1_vs_l2_mismatch_city_quarter_cells": l1_vs_l2_cells,
        "l1_vs_l2_parent_mismatch_cells": parent_cell_mismatches,
        "difference_city_parquet_minus_index_topic_ok": city_to_index_diff,
        "difference_national_minus_city_parquet_topic_ok": national_to_city_diff,
        "difference_national_minus_index_topic_ok": nat_ok - index_ok_sum,
        "national_to_map_difference_decomposition": (
            f"全国topic_ok_rows={nat_ok}较城市-季度索引口径{index_ok_sum}多{nat_ok - index_ok_sum}条，"
            f"可精确分解为：可报告城市但无有效季度索引归属的topic_ok差额{city_to_index_diff}条（city.parquet合计{city_ok_sum}减索引{index_ok_sum}）"
            f"加未知地理归属城市的topic_ok差额{national_to_city_diff}条（全国{nat_ok}减city.parquet合计{city_ok_sum}）；"
            f"对应national_overview记录unknown_geography_rows={nat_over.get('unknown_geography_rows')}（含少量非topic_ok记录）、"
            f"reportable_no_valid_quarter_rows={nat_over.get('reportable_no_valid_quarter_rows')}（messages口径）。"
        ),
        "denominator_formula": (
            "本期分母 D(period) = Σ city_quarter_index.topic_ok_rows（quarter_effective 属于本期季度集合）"
            " = Σ L1聚合messages = Σ L2聚合messages；一级占比 = 该一级L1聚合messages / D；"
            "L1内二级占比 = 该二级L2聚合messages / 所属L1有效分类messages；"
            "二级全国占比与趋势二级占比 = 该二级L2聚合messages / D。"
        ),
        "national_overview_forbidden_internal_fields_excluded": True,
    }
    filtered_tables = {
        **tables,
        "l1": l1.filter(pl.col("v3_topic_l1_id").is_in(tax["l1_ids"])),
        "l2": l2.filter(pl.col("v3_topic_l2_id").is_in(list(l2_meta.keys()))),
    }
    return reconciliation, filtered_tables


# ---------------------------------------------------------------------------
# Window coverage & period selection
# ---------------------------------------------------------------------------

QUARTERS = {f"Q{n}": [n] for n in range(1, 5)}


def _complete(st, wt):
    if wt in QUARTERS:
        return bool(st["windows"][wt]["observed_quarters"])
    return st["complete_full_year"] if wt == "ALL" else st["complete_h1"]


def _build_window_stats(
    idx: pl.DataFrame,
    min_topic_ok: int = MIN_WINDOW_TOPIC_OK,
    min_cities: int = MIN_WINDOW_CITIES,
) -> tuple[dict[str, dict[str, Any]], dict[str, dict[str, Any]], list[str]]:
    sub = idx.with_columns([
        pl.col("quarter_effective").str.slice(0, 4).alias("year"),
        pl.col("quarter_effective").str.split("-Q").list.get(1).cast(pl.Int32).alias("q"),
    ])
    all_years = sorted(sub["year"].unique().to_list())
    all_quarters_observed = sorted(idx["quarter_effective"].unique().to_list())

    q_nat = sub.group_by(["year", "q", "quarter_effective"]).agg([
        pl.col("topic_ok_rows").sum().alias("ok"),
        pl.col("messages").sum().alias("msg"),
    ])
    q_nat_dict = {(r["year"], int(r["q"])): r for r in q_nat.to_dicts()}
    q_cpos_df = sub.filter(pl.col("topic_ok_rows") > 0).group_by(["year", "q"]).agg(pl.col("reporting_city_id").n_unique().alias("cpos"))
    q_cpos = {(r["year"], int(r["q"])): int(r["cpos"]) for r in q_cpos_df.to_dicts()}

    # Per-year city window aggregates
    year_stats: dict[str, dict[str, Any]] = {}
    for y in all_years:
        q_obs = sorted([int(r["q"]) for r in q_nat.to_dicts() if int(r["year"]) == int(y)])
        oks = [int(q_nat_dict[(y, q)]["ok"]) for q in q_obs]
        cps = [int(q_cpos.get((y, q), 0)) for q in q_obs]
        min_vol_ratio = (min(oks) / max(oks)) if oks and max(oks) > 0 else 0.0
        min_c_ratio = (min(cps) / max(cps)) if cps and max(cps) > 0 else 0.0
        all4_present = all(q in q_obs for q in (1, 2, 3, 4))
        complete_full = bool(all4_present and min_vol_ratio >= MIN_QUARTER_VOLUME_RATIO and min_c_ratio >= MIN_QUARTER_CITY_RATIO)
        h1_present = all(q in q_obs for q in (1, 2))
        h1_oks = [int(q_nat_dict[(y, q)]["ok"]) for q in (1, 2) if (y, q) in q_nat_dict]
        h1_cps = [int(q_cpos.get((y, q), 0)) for q in (1, 2) if (y, q) in q_nat_dict]
        h1_min_vol = (min(h1_oks) / max(h1_oks)) if h1_oks and max(h1_oks) > 0 else 0.0
        h1_min_c = (min(h1_cps) / max(h1_cps)) if h1_cps and max(h1_cps) > 0 else 0.0
        complete_h1 = bool(h1_present and h1_min_vol >= MIN_QUARTER_VOLUME_RATIO and h1_min_c >= MIN_QUARTER_CITY_RATIO)

        entry: dict[str, Any] = {
            "observed_quarters": [f"{y}-Q{q}" for q in q_obs],
            "missing_quarters_ALL": [f"{y}-Q{q}" for q in (1, 2, 3, 4) if q not in q_obs],
            "all_quarters_present": all4_present,
            "min_quarter_volume_ratio_ALL": round(min_vol_ratio, 4),
            "min_quarter_city_ratio_ALL": round(min_c_ratio, 4),
            "complete_full_year": complete_full,
            "complete_h1": complete_h1,
            "h1_min_quarter_volume_ratio": round(h1_min_vol, 4),
            "h1_min_quarter_city_ratio": round(h1_min_c, 4),
            "windows": {},
        }
        for wt, req_qs in (("ALL", [1, 2, 3, 4]), ("H1", [1, 2]), *QUARTERS.items()):
            qkeys = [f"{y}-Q{q}" for q in req_qs]
            present_qkeys = [qk for qk in qkeys if qk in all_quarters_observed]
            wdf = idx.filter(pl.col("quarter_effective").is_in(qkeys))
            ok_sum = int(wdf["topic_ok_rows"].sum())
            msg_sum = int(wdf["messages"].sum())
            c_agg = wdf.group_by("reporting_city_id").agg([
                pl.col("quarter_effective").n_unique().alias("nq"),
                pl.col("topic_ok_rows").sum().alias("ok"),
            ])
            c_pos = int(c_agg.filter(pl.col("ok") > 0).height)
            c_all_q = int(c_agg.filter(pl.col("nq") == len(req_qs)).height)
            c_all_q_pos = int(c_agg.filter((pl.col("nq") == len(req_qs)) & (pl.col("ok") > 0)).height)
            entry["windows"][wt] = {
                "window_type": wt,
                "required_quarters": qkeys,
                "observed_quarters": present_qkeys,
                "observed_quarters_national": len(present_qkeys),
                "total_classified": ok_sum,
                "total_messages": msg_sum,
                "cities_with_data": c_pos,
                "cities_with_all_quarters_in_window": c_all_q,
                "cities_with_all_quarters_and_positive_classified": c_all_q_pos,
                "min_topic_ok_threshold": int(min_topic_ok),
                "min_cities_threshold": int(min_cities),
                "meets_volume_and_city_threshold": bool(ok_sum >= min_topic_ok and c_pos >= min_cities),
            }
        year_stats[str(y)] = entry

    period_windows: dict[str, dict[str, Any]] = {}
    for y in all_years:
        for wt in ("ALL", "H1", *QUARTERS):
            p = f"{y}-{wt}"
            w = year_stats[str(y)]["windows"][wt]
            period_windows[p] = {
                "period": p,
                "period_label": period_label(p),
                "window_type": wt,
                "quarters": w["required_quarters"],
                "observed_quarters": w["observed_quarters"],
                "observed_quarters_national": w["observed_quarters_national"],
                "complete_window": _complete(year_stats[str(y)], wt),
                "total_classified": w["total_classified"],
                "cities_with_data": w["cities_with_data"],
            }
    return year_stats, period_windows, all_quarters_observed


def _select_available_periods(year_stats: dict[str, dict[str, Any]], master_rows: list[dict], idx: pl.DataFrame, *, quarters=False) -> tuple[list[str], str, dict[str, Any]]:
    complete_all_years = sorted([int(y) for y, s in year_stats.items() if s["complete_full_year"]])
    if not complete_all_years:
        raise ValueError("No complete full years found in city_quarter_index")
    default_period = f"{max(complete_all_years)}-ALL"

    # Non-empty master group labels per dimension for zero-group exclusion check
    non_empty_groups: dict[str, dict[str, list[str]]] = {}
    for spec in DIMENSION_SPECS:
        col = spec["column"]
        labels = [g for g in spec["group_order"] if any(str(r.get(col) or "") == g for r in master_rows)]
        non_empty_groups[spec["key"]] = {
            g: [str(r["reporting_city_id"]) for r in master_rows if str(r.get(col) or "") == g]
            for g in labels
        }

    candidates: list[tuple[str, str]] = []
    for y in sorted(year_stats.keys(), key=int):
        st = year_stats[y]
        for wt in (QUARTERS if quarters else ("ALL","H1")):
            complete_ok = _complete(st, wt)
            w = st["windows"][wt]
            if not complete_ok:
                continue
            if not w["meets_volume_and_city_threshold"]:
                continue
            candidates.append((f"{y}-{wt}", wt))

    auto_periods: list[str] = []
    zero_group_exclusions: dict[str, list[str]] = {}
    for p, wt in candidates:
        qs = quarters_for_period(p) or []
        wdf = idx.filter(pl.col("quarter_effective").is_in(qs))
        zero_groups: list[str] = []
        for dk, gmap in non_empty_groups.items():
            for g, ids in gmap.items():
                s = int(wdf.filter(pl.col("reporting_city_id").is_in(ids))["topic_ok_rows"].sum())
                if s <= 0:
                    zero_groups.append(f"{dk}:{g}")
        if zero_groups:
            zero_group_exclusions[p] = zero_groups
            continue
        auto_periods.append(p)

    # Order descending by (year, ALL before H1)
    auto_periods.sort(key=lambda p: (int(p[:4]), 1 if p.endswith("-ALL") else 0), reverse=True)
    if quarters:
        if not auto_periods:
            raise ValueError("没有达到既有全国样本要求的季度")
        default_period = max(auto_periods)
    if default_period not in auto_periods:
        auto_periods.insert(0, default_period)
        auto_periods.sort(key=lambda p: (int(p[:4]), 1 if p.endswith("-ALL") else 0), reverse=True)

    rule = {
        "default_period_rule": "在Q1—Q4均出现在全国季度索引且各季度有效分类量与城市覆盖不低于当年最大季度的20%的完整年度中，取最新年份（排除观察截止附近的尾记录季度，如2026年仅1城有Q3/Q4少量记录）",
        "complete_window_thresholds": {
            "min_quarter_volume_ratio": MIN_QUARTER_VOLUME_RATIO,
            "min_quarter_city_ratio": MIN_QUARTER_CITY_RATIO,
            "min_window_topic_ok_rows": MIN_WINDOW_TOPIC_OK,
            "min_window_cities_with_data": MIN_WINDOW_CITIES,
            "require_all_non_empty_master_groups_positive_classified": True,
        },
        "effective_window_thresholds": {
            "min_window_topic_ok_rows": int(min((w["min_topic_ok_threshold"] for s in year_stats.values() for w in [s["windows"]["ALL"]]), default=MIN_WINDOW_TOPIC_OK)),
            "min_window_cities_with_data": int(min((w["min_cities_threshold"] for s in year_stats.values() for w in [s["windows"]["ALL"]]), default=MIN_WINDOW_CITIES)),
        },
        "default_period": default_period,
        "complete_full_years_all": [f"{y}-ALL" for y in complete_all_years],
        "zero_group_excluded_candidates": zero_group_exclusions,
        "selected_count": len(auto_periods),
    }
    return auto_periods, default_period, rule

# ---------------------------------------------------------------------------
# Aggregation from release frames for a single scope period
# ---------------------------------------------------------------------------

def _aggregate_scope_frames(
    idx: pl.DataFrame,
    l1: pl.DataFrame,
    l2: pl.DataFrame,
    period: str,
) -> dict[str, Any]:
    qs = quarters_for_period(period)
    idx_q = idx if qs is None else idx.filter(pl.col("quarter_effective").is_in(qs))
    l1_q = l1 if qs is None else l1.filter(pl.col("quarter_effective").is_in(qs))
    l2_q = l2 if qs is None else l2.filter(pl.col("quarter_effective").is_in(qs))

    idx_city = idx_q.group_by("reporting_city_id").agg([
        pl.col("topic_ok_rows").sum().alias("ok"),
        pl.col("messages").sum().alias("msg"),
        pl.col("reply_date_present_rows").sum().alias("reply_present") if "reply_date_present_rows" in idx_q.columns else pl.lit(0).alias("reply_present"),
        pl.col("valid_reply_interval_rows").sum().alias("reply_valid") if "valid_reply_interval_rows" in idx_q.columns else pl.lit(0).alias("reply_valid"),
    ])
    city_ok: dict[str, int] = {}
    city_msg: dict[str, int] = {}
    reply_present_by_city: dict[str, int] = {}
    reply_valid_by_city: dict[str, int] = {}
    for r in idx_city.to_dicts():
        cid = str(r["reporting_city_id"])
        city_ok[cid] = int(r["ok"])
        city_msg[cid] = int(r["msg"])
        reply_present_by_city[cid] = int(r["reply_present"])
        reply_valid_by_city[cid] = int(r["reply_valid"])

    total_classified = sum(city_ok.values())
    total_messages = sum(city_msg.values())

    l1_g = l1_q.group_by(["reporting_city_id", "v3_topic_l1_id"]).agg(pl.col("messages").sum().alias("count"))
    city_l1_items: dict[str, list[tuple[str, int]]] = {}
    l1_totals: dict[str, int] = {}
    for r in l1_g.to_dicts():
        cid = str(r["reporting_city_id"])
        lid = str(r["v3_topic_l1_id"])
        c = int(r["count"])
        city_l1_items.setdefault(cid, []).append((lid, c))
        l1_totals[lid] = l1_totals.get(lid, 0) + c

    l2_g = l2_q.group_by(["reporting_city_id", "v3_topic_l2_id"]).agg(pl.col("messages").sum().alias("count"))
    city_l2_items: dict[str, list[tuple[str, int]]] = {}
    l2_totals: dict[str, int] = {}
    for r in l2_g.to_dicts():
        cid = str(r["reporting_city_id"])
        tid = str(r["v3_topic_l2_id"])
        c = int(r["count"])
        city_l2_items.setdefault(cid, []).append((tid, c))
        l2_totals[tid] = l2_totals.get(tid, 0) + c

    reply_present_sum = sum(reply_present_by_city.values())
    reply_valid_sum = sum(reply_valid_by_city.values())
    reply_comp = {
        "scope": f"{period}城市-季度索引范围（messages口径与topic_ok_rows口径分列）",
        "index_messages_rows": total_messages,
        "index_topic_ok_rows": total_classified,
        "reply_date_present_rows": reply_present_sum,
        "valid_reply_interval_rows": reply_valid_sum,
        "reply_date_present_share_of_messages_pct": round(reply_present_sum / total_messages * 100, 4) if total_messages else 0.0,
        "valid_reply_interval_share_of_messages_pct": round(reply_valid_sum / total_messages * 100, 4) if total_messages else 0.0,
        "period_p90_days": None,
        "period_p90_note": "发布包城市-季度索引仅含计数不含区间分位明细，不虚构本期P90；全国历史中位数/P90单独标注口径引用。",
    }
    return {
        "period": period,
        "total_classified": total_classified,
        "total_messages": total_messages,
        "city_ok": city_ok,
        "city_msg": city_msg,
        "city_l1_items": city_l1_items,
        "city_l2_items": city_l2_items,
        "l1_totals": l1_totals,
        "l2_totals": l2_totals,
        "response_completeness": reply_comp,
    }


def _compute_cutpoints_from_master(master_rows: list[dict]) -> dict[str, Any]:
    eco_vals = [v for v in (to_float(r.get("gdp_per_capita_yuan")) for r in master_rows) if v is not None]
    inc_vals = [v for v in (to_float(r.get("urban_income_yuan")) for r in master_rows) if v is not None]
    eco_c1, eco_c2 = tercile_cutpoints(eco_vals)
    inc_c1, inc_c2 = tercile_cutpoints(inc_vals)
    ind_cp = compute_industry_cutpoints(master_rows, rules_mode=RULES_MODE_DEFAULT)
    return {
        "city_size": {"boundaries_wan": [50.0, 100.0, 500.0]},
        "economic": {"cut1": eco_c1, "cut2": eco_c2, "n_values": len(eco_vals), "unit": "元/人"},
        "income": {"cut1": inc_c1, "cut2": inc_c2, "n_values": len(inc_vals), "unit": "元"},
        "industry": {**ind_cp, "unit": "%"},
        "population": {"lower_pct": -10.0, "upper_pct": 10.0, "unit": "%"},
    }


def _compute_overview_from_agg(agg: dict[str, Any], tax: dict[str, Any], period: str) -> dict[str, Any]:
    l1_ids = tax["l1_ids"]
    l1_names = tax["l1_names"]
    l1_children = tax["l1_children"]
    l2_meta = tax["l2_meta"]
    l2_totals = agg["l2_totals"]
    l1_totals = agg["l1_totals"]
    denom = int(agg["total_classified"])
    l1_sum = sum(l1_totals.get(l, 0) for l in l1_ids)
    l2_sum = sum(l2_totals.get(t, 0) for t in l2_meta)
    eff_denom = denom if denom > 0 else l1_sum

    l1_rows = []
    for lid in l1_ids:
        c = int(l1_totals.get(lid, 0))
        l1_rows.append({
            "l1_id": lid,
            "l1_name": l1_names[lid],
            "count": c,
            "share_pct": round(c / eff_denom * 100, 4) if eff_denom else 0.0,
        })
    l1_sorted = sorted(l1_rows, key=lambda r: (-r["count"], r["l1_id"]))
    for i, r in enumerate(l1_sorted, 1):
        r["rank"] = i

    top10 = []
    for r in l1_sorted[:10]:
        lid = r["l1_id"]
        l1c = r["count"]
        children = [t for t in l1_children.get(lid, []) if t in l2_meta]
        child_counts = sorted(
            ((t, int(l2_totals.get(t, 0))) for t in children),
            key=lambda kv: (-kv[1], kv[0]),
        )
        top3_items = []
        for rank, (t, c) in enumerate(child_counts[:3], 1):
            top3_items.append({
                "rank": rank,
                "l2_id": t,
                "l2_name": l2_meta[t]["l2_name"],
                "l1_id": lid,
                "l1_name": l1_names[lid],
                "count": c,
                "share_in_l1_pct": round(c / l1c * 100, 4) if l1c else 0.0,
                "share_overall_pct": round(c / eff_denom * 100, 4) if eff_denom else 0.0,
            })
        top3_sum_count = sum(x["count"] for x in top3_items)
        other_count = l1c - top3_sum_count
        other_types_n = max(0, sum(1 for t in children if l2_totals.get(t, 0) > 0) - sum(1 for x in top3_items if x["count"] > 0))
        top10.append({
            **r,
            "top3_l2": top3_items,
            "top3_l2_count_sum": top3_sum_count,
            "top3_l2_share_sum_in_l1_pct": round(top3_sum_count / l1c * 100, 4) if l1c else 0.0,
            "other_l2_in_l1": {
                "count": other_count,
                "share_in_l1_pct": round(other_count / l1c * 100, 4) if l1c else 0.0,
                "share_overall_pct": round(other_count / eff_denom * 100, 4) if eff_denom else 0.0,
                "other_l2_types_n": other_types_n,
                "label": "其他二级事项",
            },
        })

    all_l2_sorted = sorted(l2_totals.items(), key=lambda kv: (-kv[1], kv[0]))
    top_l2_overall = []
    for rank, (t, c) in enumerate(all_l2_sorted[:3], 1):
        meta = l2_meta.get(t)
        if not meta:
            continue
        top_l2_overall.append({
            "rank": rank,
            "l2_id": t,
            "l2_name": meta["l2_name"],
            "l1_id": meta["l1_id"],
            "l1_name": meta["l1_name"],
            "count": c,
            "share_overall_pct": round(c / eff_denom * 100, 4) if eff_denom else 0.0,
        })

    return {
        "period": period,
        "period_label": period_label(period),
        "total_classified": denom,
        "total_topic_ok_rows": denom,
        "denominator_used": eff_denom,
        "denominator_field": "topic_ok_rows",
        "total_messages_context": int(agg["total_messages"]),
        "l1_count_sum": l1_sum,
        "l2_count_sum": l2_sum,
        "cities_with_classified_rows": sum(1 for v in agg["city_ok"].values() if v > 0),
        "top10_l1": top10,
        "all_l1": [{**r} for r in l1_sorted],
        "l1_by_id": {r["l1_id"]: dict(r) for r in l1_sorted},
        "top10_share_sum_pct": round(sum(r["count"] for r in l1_sorted[:10]) / eff_denom * 100, 4) if eff_denom else 0.0,
        "top5_share_sum_pct": round(sum(r["count"] for r in l1_sorted[:5]) / eff_denom * 100, 4) if eff_denom else 0.0,
        "top10_count_sum": sum(r["count"] for r in l1_sorted[:10]),
        "top5_count_sum": sum(r["count"] for r in l1_sorted[:5]),
        "other_beyond_top10_count": eff_denom - sum(r["count"] for r in l1_sorted[:10]) if eff_denom else 0,
        "other_beyond_top10_share_pct": round(max(0, eff_denom - sum(r["count"] for r in l1_sorted[:10])) / eff_denom * 100, 4) if eff_denom else 0.0,
        "top_l2_overall": top_l2_overall,
    }


def _structure_from_agg(
    agg: dict[str, Any],
    master_rows: list[dict],
    tax: dict[str, Any],
    cutpoints: dict[str, Any] | None = None,
    definitions_map: dict[str, dict] | None = None,
    overview: dict[str, Any] | None = None,
) -> dict[str, Any]:
    period = agg["period"]
    l1_ids = tax["l1_ids"]
    l1_names = tax["l1_names"]
    l2_meta = tax["l2_meta"]
    l1_children = tax["l1_children"]
    l1_totals = agg["l1_totals"]
    l2_totals = agg["l2_totals"]
    city_ok = agg["city_ok"]
    city_l1_items = agg["city_l1_items"]
    city_l2_items = agg["city_l2_items"]
    scope_total = int(agg["total_classified"])
    scope_l1_sum = sum(l1_totals.get(l, 0) for l in l1_ids)
    eff_scope_denom = scope_total if scope_total > 0 else scope_l1_sum
    master_total = len(master_rows)

    if overview is None:
        overview = _compute_overview_from_agg(agg, tax, period)
    top6_overall_l1_ids = [r["l1_id"] for r in overview["all_l1"][:6]]
    top3_major_l1 = [r for r in overview["all_l1"][:3]]
    l1_overall_top10 = [
        {"l1_id": r["l1_id"], "l1_name": r["l1_name"], "count": r["count"], "share_pct": r["share_pct"]}
        for r in overview["top10_l1"]
    ]

    nat_l1_shares = [(l1_totals.get(l, 0) / scope_l1_sum * 100.0 if scope_l1_sum else 0.0) for l in l1_ids]
    nat_l1_shares_r = [round(v, 4) for v in nat_l1_shares]
    nat_l1_by_id = {lid: nat_l1_shares[i] for i, lid in enumerate(l1_ids)}

    cp = cutpoints or _compute_cutpoints_from_master(master_rows)
    defs = definitions_map or build_definitions(cp)

    # Pre-index city L1 dict for fast city-equal means
    city_l1_dict = {cid: dict(items) for cid, items in city_l1_items.items()}

    dimensions: list[dict[str, Any]] = []
    master_city_ids = {str(r.get("reporting_city_id")) for r in master_rows}
    cities_in_release_denominator = sum(1 for cid in master_city_ids if city_ok.get(cid, 0) > 0)

    for spec in DIMENSION_SPECS:
        dkey = spec["key"]
        col = spec["column"]
        gorder = spec["group_order"]
        dmeta = defs[dkey]

        group_map: dict[str, str] = {}
        year_dist: Counter = Counter()
        basis_counts: Counter = Counter()
        for r in master_rows:
            cid = str(r.get("reporting_city_id", ""))
            g = str(r.get(col) or "")
            if g in gorder:
                group_map[cid] = g
                if dkey == "city_size":
                    year_dist["2022"] += 1
                elif dkey == "region":
                    pass
                else:
                    ycol = spec["year_column"]
                    yr = clean_year(r.get(ycol)) or "未标注年份"
                    year_dist[yr] += 1
                if dkey == "economic":
                    basis_counts[str(r.get("gdp_per_capita_basis") or "未标注")] += 1

        group_cities = {g: sorted(cid for cid, lbl in group_map.items() if lbl == g) for g in gorder}
        group_cities = {g: ids for g, ids in group_cities.items() if len(ids) > 0}
        sample_cities = len(group_map)
        missing_cities = master_total - sample_cities

        valid_attr_classified = sum(city_ok.get(cid, 0) for cid in group_map)
        message_cov_pct = round(valid_attr_classified / eff_scope_denom * 100, 4) if eff_scope_denom else 0.0

        groups_out: list[dict[str, Any]] = []
        # Keep group share lists (unrounded for spread math, rounded for output)
        pooled_unrounded_by_g: dict[str, list[float]] = {}
        eq_unrounded_by_g: dict[str, list[float]] = {}

        for g, cids in group_cities.items():
            l1_counts_map = {l: 0 for l in l1_ids}
            l2_counts_map: dict[str, int] = {}
            group_ok = sum(city_ok.get(cid, 0) for cid in cids)
            for cid in cids:
                for lid, c in city_l1_items.get(cid, ()):
                    if lid in l1_counts_map:
                        l1_counts_map[lid] += c
                for tid, c in city_l2_items.get(cid, ()):
                    l2_counts_map[tid] = l2_counts_map.get(tid, 0) + c

            group_l1_sum = sum(l1_counts_map.values())
            pooled_den = group_l1_sum if group_l1_sum > 0 else group_ok
            g_l1_counts_list = [l1_counts_map[l] for l in l1_ids]
            pooled_u = [(c / pooled_den * 100.0 if pooled_den else 0.0) for c in g_l1_counts_list]
            pooled_u_by_l1 = dict(zip(l1_ids, pooled_u))
            pooled_unrounded_by_g[g] = pooled_u
            pooled_r = [round(v, 4) for v in pooled_u]

            eq_cities = [cid for cid in cids if city_ok.get(cid, 0) > 0]
            eq_l1_lists: list[list[float]] = []
            for cid in eq_cities:
                c_den = city_ok[cid]
                cdict = city_l1_dict.get(cid, {})
                eq_l1_lists.append([(cdict.get(l, 0) / c_den * 100.0) for l in l1_ids])
            if eq_l1_lists:
                eq_u = [sum(row[j] for row in eq_l1_lists) / len(eq_l1_lists) for j in range(len(l1_ids))]
            else:
                eq_u = [0.0 for _ in l1_ids]
            eq_u_by_l1 = dict(zip(l1_ids, eq_u))
            eq_unrounded_by_g[g] = eq_u
            eq_r = [round(v, 4) for v in eq_u]

            l1_shares_of_all = [round((l1_counts_map[l] / eff_scope_denom * 100.0 if eff_scope_denom else 0.0), 4) for l in l1_ids]

            top_l2_pairs = sorted(
                ((t, c) for t, c in l2_counts_map.items() if t in l2_meta and c > 0),
                key=lambda kv: (-kv[1], kv[0]),
            )
            top_l2 = [
                {
                    "l2_id": t,
                    "l2_name": l2_meta[t]["l2_name"],
                    "l1_id": l2_meta[t]["l1_id"],
                    "l1_name": l2_meta[t]["l1_name"],
                    "count": c,
                    "share_in_group_pct": round(c / group_ok * 100, 4) if group_ok else round(c / pooled_den * 100, 4),
                    "share_overall_pct": round(c / eff_scope_denom * 100, 4) if eff_scope_denom else 0.0,
                }
                for t, c in top_l2_pairs[:5]
            ]

            top_l2_by_major_l1: list[dict[str, Any]] = []
            for maj in top3_major_l1:
                mlid = maj["l1_id"]
                children = l1_children.get(mlid, [])
                m_l1_count = l1_counts_map.get(mlid, 0)
                c_items = sorted(
                    ((t, l2_counts_map.get(t, 0)) for t in children if l2_counts_map.get(t, 0) > 0),
                    key=lambda kv: (-kv[1], kv[0]),
                )[:2]
                for rk, (t, c) in enumerate(c_items, 1):
                    top_l2_by_major_l1.append({
                        "major_l1_id": mlid,
                        "major_l1_name": l1_names[mlid],
                        "rank_in_l1_in_group": rk,
                        "l2_id": t,
                        "l2_name": l2_meta[t]["l2_name"],
                        "count": c,
                        "share_in_group_pct": round(c / group_ok * 100, 4) if group_ok else 0.0,
                        "share_in_l1_in_group_pct": round(c / m_l1_count * 100, 4) if m_l1_count else 0.0,
                    })

            focus_all = []
            for i, lid in enumerate(l1_ids):
                diff_pp = pooled_u[i] - nat_l1_shares[i]
                focus_all.append({
                    "l1_id": lid,
                    "l1_name": l1_names[lid],
                    "group_share_pct": round(pooled_u[i], 4),
                    "national_share_pct": nat_l1_shares_r[i],
                    "diff_pp": round(diff_pp, 4),
                    "abs_diff_pp": round(abs(diff_pp), 4),
                    "direction": "高于全国池化占比" if diff_pp > 0 else ("低于全国池化占比" if diff_pp < 0 else "与全国池化占比持平"),
                })
            focus_sorted_abs = sorted(focus_all, key=lambda d: (-d["abs_diff_pp"], d["l1_id"]))[:5]
            pos_sorted = sorted([d for d in focus_all if d["diff_pp"] > 0], key=lambda d: (-d["diff_pp"], d["l1_id"]))
            neg_sorted = sorted([d for d in focus_all if d["diff_pp"] < 0], key=lambda d: (d["diff_pp"], d["l1_id"]))

            share_of_scope = round(group_ok / eff_scope_denom * 100, 4) if eff_scope_denom else 0.0
            groups_out.append({
                "group": g,
                "cities": len(cids),
                "city_ids": cids,
                "topic_ok_rows": group_ok,
                "group_l1_count_sum": group_l1_sum,
                "share_of_all_classified_pct": share_of_scope,
                "share_of_scope_classified_pct": share_of_scope,
                "l1_counts": l1_counts_map,
                "l1_counts_list": g_l1_counts_list,
                "l1_shares_pooled_pct": pooled_r,
                "l1_shares_pooled_dict": {l: pooled_r[i] for i, l in enumerate(l1_ids)},
                "l1_shares_city_equal_pct": eq_r,
                "l1_shares_city_equal_dict": {l: eq_r[i] for i, l in enumerate(l1_ids)},
                "l1_shares_of_all_pct": l1_shares_of_all,
                "l1_shares_of_all_dict": {l: l1_shares_of_all[i] for i, l in enumerate(l1_ids)},
                "cities_in_equal_weight_n": len(eq_cities),
                "equal_weight_note": "城市等权口径为组内本期分类留言数>0城市的城市层面L1占比简单平均（每城权重相同，非人口或留言量加权）",
                "top_l2": top_l2,
                "top_l2_by_major_l1": top_l2_by_major_l1,
                "top_l2_by_major_l1_note": "取本期全国排名前3的一级领域，分别列出本组内该领域占比或数量居前2位的二级事项；share_in_group_pct分母为本组有效分类留言，share_in_l1_in_group_pct分母为本组该一级领域有效分类留言",
                "top_l2_by_l1_note": "见top_l2_by_major_l1与top_l2_by_major_l1_note（本组内主要一级领域的前2位二级事项及组内分母占比）",
                "focus_comparisons": focus_sorted_abs,
                "max_positive_diff": pos_sorted[0] if pos_sorted else None,
                "max_negative_diff": neg_sorted[0] if neg_sorted else None,
            })

        spread_by_l1 = []
        for i, lid in enumerate(l1_ids):
            if pooled_unrounded_by_g and all(g in pooled_unrounded_by_g for g in group_cities):
                valid_gs = [g for g in group_cities if next((gr["topic_ok_rows"] for gr in groups_out if gr["group"] == g), 0) > 0]
            else:
                valid_gs = list(group_cities.keys())
            if valid_gs:
                max_g = max(valid_gs, key=lambda g: (pooled_unrounded_by_g[g][i], -gorder.index(g) if g in gorder else 0))
                min_g = min(valid_gs, key=lambda g: (pooled_unrounded_by_g[g][i], gorder.index(g) if g in gorder else 0))
                mx = pooled_unrounded_by_g[max_g][i]
                mn = pooled_unrounded_by_g[min_g][i]
                spread_by_l1.append({
                    "l1_id": lid,
                    "l1_name": l1_names[lid],
                    "max_group": max_g,
                    "min_group": min_g,
                    "max_share_pct": round(mx, 4),
                    "min_share_pct": round(mn, 4),
                    "spread_pp": round(mx - mn, 4),
                })
        spread_top6_vals = [
            next(s["spread_pp"] for s in spread_by_l1 if s["l1_id"] == lid)
            for lid in top6_overall_l1_ids if any(s["l1_id"] == lid for s in spread_by_l1)
        ]
        descriptive_spread = round(sum(spread_top6_vals) / len(spread_top6_vals), 4) if spread_top6_vals else 0.0
        all18_sp = [s["spread_pp"] for s in spread_by_l1]
        descriptive_spread_all18 = round(sum(all18_sp) / len(all18_sp), 4) if all18_sp else 0.0

        # Missing cities message volume (informative coverage reconciliation)
        missing_attr_city_ok = sum(city_ok.get(str(r.get("reporting_city_id", "")), 0) for r in master_rows if str(r.get("reporting_city_id", "")) not in group_map)

        dim_obj = {
            "key": dkey,
            "label": dmeta["label"],
            "group_column": col,
            "definition": dmeta["definition"],
            "formula": dmeta["formula"],
            "classification_text": dmeta["classification_text"],
            "classification_text_detail": dmeta["classification_text_detail"],
            "classification_standard_text": dmeta["classification_text"],
            "cutpoints": dmeta["cutpoints"],
            "tie_rule": dmeta.get("tie_rule", TIE_RULE),
            "quantile_method": dmeta.get("quantile_method", ""),
            "year_note": dmeta.get("year_note", ""),
            "source_note": dmeta.get("source_note", ""),
            "caliber_notes": list(dmeta.get("caliber_notes", [])),
            "sample_cities": sample_cities,
            "coverage_cities": sample_cities,
            "missing_cities": missing_cities,
            "master_cities_total": master_total,
            "cities_in_release_denominator": cities_in_release_denominator,
            "missing_share_of_cities_pct": round(missing_cities / master_total * 100, 4) if master_total else 0.0,
            "sample_share_of_cities_pct": round(sample_cities / master_total * 100, 4) if master_total else 0.0,
            "coverage_pct": round(sample_cities / master_total * 100, 4) if master_total else 0.0,
            "attribute_valid_cities_with_scope_messages": sum(1 for cid in group_map if city_ok.get(cid, 0) > 0),
            "year_distribution": dict(sorted(year_dist.items(), key=lambda kv: kv[0])),
            "gdp_basis_city_counts": dict(sorted(basis_counts.items())) if dkey == "economic" else {},
            "message_coverage_share_pct": message_cov_pct,
            "message_coverage_classified_rows": valid_attr_classified,
            "message_coverage_denominator_rows": eff_scope_denom,
            "missing_attribute_cities_classified_rows": missing_attr_city_ok,
            "l1_ids": list(l1_ids),
            "l1_names": [l1_names[l] for l in l1_ids],
            "l1_overall_pooled_shares_pct": nat_l1_shares_r,
            "groups": groups_out,
            "descriptive_spread": descriptive_spread,
            "descriptive_spread_basis": "本期全国排名前6位一级领域在各组间（组内pooled占比）最大值减最小值之差的平均（单位：个百分点）",
            "descriptive_spread_l1_ids": top6_overall_l1_ids,
            "descriptive_spread_all18": descriptive_spread_all18,
            "spread_by_l1": spread_by_l1,
        }
        dimensions.append(dim_obj)

    # Independent overlapping resource-city comparison (industry dimension)
    res_cities = sorted(str(r["reporting_city_id"]) for r in master_rows if str(r.get("resource_city_2013") or "") == "YES")
    nonres_cities = sorted(str(r["reporting_city_id"]) for r in master_rows if str(r.get("resource_city_2013") or "") not in ("", "YES"))
    missing_res_cities = master_total - len(res_cities) - len(nonres_cities)

    def _build_res_side(key: str, label: str, short_label: str, cids: list[str]) -> dict[str, Any]:
        ok_sum = sum(city_ok.get(cid, 0) for cid in cids)
        l1_cnt = {l: 0 for l in l1_ids}
        l2_cnt: dict[str, int] = {}
        for cid in cids:
            for l, c in city_l1_items.get(cid, ()):
                if l in l1_cnt:
                    l1_cnt[l] += c
            for t, c in city_l2_items.get(cid, ()):
                l2_cnt[t] = l2_cnt.get(t, 0) + c
        l1_sum_g = sum(l1_cnt.values())
        den = l1_sum_g if l1_sum_g else ok_sum
        shares_u = [(l1_cnt[l] / den * 100.0 if den else 0.0) for l in l1_ids]
        shares_r = [round(v, 4) for v in shares_u]
        top_l1 = [
            {"l1_id": l1_ids[i], "l1_name": l1_names[l1_ids[i]], "count": l1_cnt[l1_ids[i]], "share_pct": shares_r[i]}
            for i in sorted(range(len(l1_ids)), key=lambda i: (-l1_cnt[l1_ids[i]], l1_ids[i]))[:5]
        ]
        top_l2 = [
            {
                "l2_id": t, "l2_name": l2_meta[t]["l2_name"], "l1_id": l2_meta[t]["l1_id"],
                "count": c, "share_in_group_pct": round(c / ok_sum * 100, 4) if ok_sum else 0.0,
            }
            for t, c in sorted(l2_cnt.items(), key=lambda kv: (-kv[1], kv[0])) if t in l2_meta and c > 0
        ][:5]
        return {
            "key": key,
            "label": label,
            "short_label": short_label,
            "cities": len(cids),
            "topic_ok_rows": ok_sum,
            "share_of_scope_classified_pct": round(ok_sum / eff_scope_denom * 100, 4) if eff_scope_denom else 0.0,
            "l1_counts": l1_cnt,
            "l1_shares_pooled_pct": shares_r,
            "l1_shares_pooled_dict": {l: shares_r[i] for i, l in enumerate(l1_ids)},
            "top_l1": top_l1,
            "top_l2": top_l2,
            "focus_l2": top_l2,
            "_shares_u": shares_u,
        }

    res_g = _build_res_side("resource", "资源型城市（2013年国家名单）", "资源型城市", res_cities)
    nonres_g = _build_res_side("non_resource", "未列入2013资源型城市名单的城市", "非资源型城市（未列入2013名单）", nonres_cities)
    res_diff_table = []
    for i, lid in enumerate(l1_ids):
        diff = res_g["_shares_u"][i] - nonres_g["_shares_u"][i]
        res_diff_table.append({
            "l1_id": lid,
            "l1_name": l1_names[lid],
            "resource_share_pct": round(res_g["_shares_u"][i], 4),
            "non_resource_share_pct": round(nonres_g["_shares_u"][i], 4),
            "diff_pp_resource_minus_non": round(diff, 4),
            "abs_diff_pp": round(abs(diff), 4),
        })
    res_diff_sorted = sorted(res_diff_table, key=lambda d: (-d["abs_diff_pp"], d["l1_id"]))
    del res_g["_shares_u"]
    del nonres_g["_shares_u"]
    focus_l1 = res_diff_sorted[:5]

    resource_comparison = {
        "resource_group": res_g,
        "non_resource_group": nonres_g,
        "resource_cities_missing_attribute": missing_res_cities,
        "focus_l1": focus_l1,
        "focus_l1_ids": [d["l1_id"] for d in focus_l1],
        "focus_l1_for_chart": focus_l1[:4],
        "l1_difference_table": res_diff_sorted,
        "classification_note": "资源型属性依据2013年国家名录独立识别，与生产制造型/服务业主导型/综合型分组相互重叠；未列入名单不等于不是资源型城市",
        "denominator_note": "分母分别为资源型组内有效分类留言与非资源型组内有效分类留言（组内pooled占比，两组各自合计约100%）",
    }
    for dim_obj in dimensions:
        if dim_obj["key"] == "industry":
            dim_obj["resource_comparison"] = resource_comparison

    return {
        "period": period,
        "period_label": period_label(period),
        "window_type": window_type_of(period),
        "total_classified": scope_total,
        "total_messages_context": int(agg["total_messages"]),
        "l1_total_classified_sum": scope_l1_sum,
        "denominator_rule": (
            "组内合并占比的分母为该组有效分类留言数；组内城市等权占比为组内本期有分类留言城市的城市层面占比简单平均；"
            "各组占全部有效留言比例的分母为本期全部有效分类留言数（与各一级领域合计一致）"
        ),
        "weighting_note": "合并占比口径受头部城市留言量影响，城市等权口径为城市简单平均、不代表城市人口或全市居民，两者并列参考；缺失属性城市不插补、直接剔除出该维度分组",
        "master_cities_total": master_total,
        "cities_in_release_denominator": cities_in_release_denominator,
        "dimensions": dimensions,
        "resource_comparison": resource_comparison,
        "l1_overall_top10": l1_overall_top10,
    }


def compute_structure_for_scope(
    period: str,
    release_dir: Path | str | None = None,
    master_csv: Path | str | None = None,
    taxonomy_yaml: Path | str | None = None,
    *,
    city_l1: pl.DataFrame | None = None,
    city_l2: pl.DataFrame | None = None,
    city_quarter_index: pl.DataFrame | None = None,
    master_rows: list[dict] | None = None,
    l1_ids: list[str] | None = None,
    l1_names: dict[str, str] | None = None,
    l2_meta: dict[str, dict] | None = None,
    l1_children: dict[str, list[str]] | None = None,
    taxonomy: dict[str, Any] | None = None,
    cutpoints: dict[str, Any] | None = None,
    definitions_map: dict[str, dict] | None = None,
) -> dict[str, Any]:
    """Compute six-dimension structure for ``period`` (YYYY-ALL, YYYY-H1 or 'all').

    Pure with respect to inputs: given preloaded frames/master/taxonomy it performs no
    disk reads; alternatively pass ``release_dir``/``master_csv``/``taxonomy_yaml``.
    Used identically for factpack precomputation and GET /api/v1/city-profile/structure.
    """
    if taxonomy is None:
        if taxonomy_yaml is None:
            raise ValueError("taxonomy or taxonomy_yaml is required")
        taxonomy = load_taxonomy(taxonomy_yaml)
    if master_rows is None:
        if master_csv is None:
            raise ValueError("master_rows or master_csv is required")
        master_rows = load_master_csv(master_csv)

    if city_quarter_index is None or city_l1 is None or city_l2 is None:
        if release_dir is None:
            raise ValueError("Provide city_quarter_index/city_l1/city_l2 frames or release_dir")
        rel = Path(release_dir)
        if city_quarter_index is None:
            city_quarter_index = _apply_eligibility_filters(pl.read_parquet(rel / "statistics" / "city_quarter_index.parquet"))
        if city_l1 is None:
            city_l1 = _apply_eligibility_filters(pl.read_parquet(rel / "map" / "city_quarter_topic_l1.parquet"))
        if city_l2 is None:
            city_l2 = _apply_eligibility_filters(pl.read_parquet(rel / "map" / "city_quarter_topic_l2.parquet"))
        active_l2 = set(taxonomy["l2_ids"])
        active_l1 = set(taxonomy["l1_ids"])
        city_l1 = city_l1.filter(pl.col("v3_topic_l1_id").is_in(list(active_l1)))
        city_l2 = city_l2.filter(pl.col("v3_topic_l2_id").is_in(list(active_l2)))

    agg = _aggregate_scope_frames(city_quarter_index, city_l1, city_l2, period)
    overview = _compute_overview_from_agg(agg, taxonomy, period)
    return _structure_from_agg(
        agg, master_rows, taxonomy,
        cutpoints=cutpoints, definitions_map=definitions_map, overview=overview,
    )

# ---------------------------------------------------------------------------
# Long-term trends (ALL full years and H1 same-period years)
# ---------------------------------------------------------------------------

PLATFORM_SOURCE_CAVEAT = "发布包聚合表无平台来源维度，无法直接剔除平台结构效应，因此跨期比较同时给出固定连续城市对照组序列"


def _build_window_trend_base(wt: str, year_stats: dict[str, dict[str, Any]], idx: pl.DataFrame, l1: pl.DataFrame, l2: pl.DataFrame, tax: dict[str, Any]) -> dict[str, Any]:
    sample_w = next(iter(year_stats.values()))["windows"][wt] if year_stats else {}
    min_topic_ok_threshold = int(sample_w.get("min_topic_ok_threshold", MIN_WINDOW_TOPIC_OK))
    min_cities_threshold = int(sample_w.get("min_cities_threshold", MIN_WINDOW_CITIES))
    years: list[str] = []
    excluded_years: list[dict[str, Any]] = []
    for y in sorted(year_stats.keys(), key=int):
        st = year_stats[y]
        w = st["windows"][wt]
        complete = _complete(st, wt)
        if not complete:
            if not w["observed_quarters"] or len(w["observed_quarters"]) < len(w["required_quarters"]):
                obs_set = set(w["observed_quarters"])
                missing = [q for q in w["required_quarters"] if q not in obs_set]
                reason = f"观察窗口内仅见{'、'.join(w['observed_quarters']) or '无'}季度记录，缺少{'、'.join(missing)}，窗口季度不完整"
            else:
                ratio = st["min_quarter_volume_ratio_ALL"] if wt == "ALL" else st["h1_min_quarter_volume_ratio"]
                cratio = st["min_quarter_city_ratio_ALL"] if wt == "ALL" else st["h1_min_quarter_city_ratio"]
                reason = (
                    f"虽有全部窗口季度标签，但最低季度有效分类量仅为最高季度的{ratio * 100:.1f}%、"
                    f"最低季度城市覆盖为最高季度的{cratio * 100:.1f}%（低于20%完整性下限，属观察截止附近个别城市尾记录），非完整可比窗口"
                )
            excluded_years.append({"year": y, "window_type": wt, "reason": reason})
            continue
        if not w["meets_volume_and_city_threshold"]:
            reason = (
                f"窗口有效分类留言{w['total_classified']}条、有有效分类留言城市{w['cities_with_data']}个，"
                f"低于长期可比序列下限（有效分类≥{w.get('min_topic_ok_threshold', MIN_WINDOW_TOPIC_OK)}条"
                f"且有留言城市≥{w.get('min_cities_threshold', MIN_WINDOW_CITIES)}个），属平台早期覆盖扩展阶段"
            )
            excluded_years.append({"year": y, "window_type": wt, "reason": reason})
            continue
        years.append(y)

    if len(years) < 3:
        raise ValueError(f"Too few comparable years for trend window {wt}: {years}")

    qnums = QUARTERS[wt] if wt in QUARTERS else ([1, 2] if wt == "H1" else [1, 2, 3, 4])
    qkeys = [f"{y}-Q{q}" for y in years for q in qnums]
    sub_idx = idx.filter(pl.col("quarter_effective").is_in(qkeys)).with_columns(pl.col("quarter_effective").str.slice(0, 4).alias("year"))
    sub_l1 = l1.filter(pl.col("quarter_effective").is_in(qkeys)).with_columns(pl.col("quarter_effective").str.slice(0, 4).alias("year"))
    sub_l2 = l2.filter(pl.col("quarter_effective").is_in(qkeys)).with_columns(pl.col("quarter_effective").str.slice(0, 4).alias("year"))

    den_rows = sub_idx.group_by("year").agg(pl.col("topic_ok_rows").sum().alias("ok")).to_dicts()
    den_by_y = {str(r["year"]): int(r["ok"]) for r in den_rows}
    denominator_by_year = {y: int(den_by_y.get(y, 0)) for y in years}

    l1_cnt: dict[str, dict[str, int]] = {lid: {} for lid in tax["l1_ids"]}
    for r in sub_l1.group_by(["year", "v3_topic_l1_id"]).agg(pl.col("messages").sum().alias("c")).to_dicts():
        l1_cnt[str(r["v3_topic_l1_id"])][str(r["year"])] = int(r["c"])
    l2_cnt: dict[str, dict[str, int]] = {tid: {} for tid in tax["l2_ids"]}
    for r in sub_l2.group_by(["year", "v3_topic_l2_id"]).agg(pl.col("messages").sum().alias("c")).to_dicts():
        l2_cnt[str(r["v3_topic_l2_id"])][str(r["year"])] = int(r["c"])

    # Fixed cohort: cities with all required quarter keys in city_quarter_index in EVERY trend year
    q_cov = sub_idx.group_by(["year", "reporting_city_id"]).agg(pl.col("quarter_effective").n_unique().alias("nq"))
    cohort_sets: list[set[str]] = []
    for y in years:
        s = {str(r["reporting_city_id"]) for r in q_cov.filter((pl.col("year") == y) & (pl.col("nq") == len(qnums))).to_dicts()}
        cohort_sets.append(s)
    cohort_ids = sorted(set.intersection(*cohort_sets)) if cohort_sets else []

    cden_rows = sub_idx.filter(pl.col("reporting_city_id").is_in(cohort_ids)).group_by("year").agg(pl.col("topic_ok_rows").sum().alias("ok")).to_dicts()
    cden_raw = {str(r["year"]): int(r["ok"]) for r in cden_rows}
    cohort_den_by_y = {y: int(cden_raw.get(y, 0)) for y in years}

    cl1_cnt: dict[str, dict[str, int]] = {lid: {} for lid in tax["l1_ids"]}
    for r in sub_l1.filter(pl.col("reporting_city_id").is_in(cohort_ids)).group_by(["year", "v3_topic_l1_id"]).agg(pl.col("messages").sum().alias("c")).to_dicts():
        cl1_cnt[str(r["v3_topic_l1_id"])][str(r["year"])] = int(r["c"])
    cl2_cnt: dict[str, dict[str, int]] = {tid: {} for tid in tax["l2_ids"]}
    for r in sub_l2.filter(pl.col("reporting_city_id").is_in(cohort_ids)).group_by(["year", "v3_topic_l2_id"]).agg(pl.col("messages").sum().alias("c")).to_dicts():
        cl2_cnt[str(r["v3_topic_l2_id"])][str(r["year"])] = int(r["c"])

    l1_year_matrix = []
    for lid in tax["l1_ids"]:
        by_y = {}
        for y in years:
            d = denominator_by_year[y]
            c = int(l1_cnt[lid].get(y, 0))
            by_y[y] = {"count": c, "share_pct": round(c / d * 100, 4) if d else 0.0}
        l1_year_matrix.append({"l1_id": lid, "l1_name": tax["l1_names"][lid], "by_year": by_y})

    l2_year_matrix = []
    for tid in tax["l2_ids"]:
        m = tax["l2_meta"][tid]
        by_y = {}
        for y in years:
            d = denominator_by_year[y]
            c = int(l2_cnt[tid].get(y, 0))
            by_y[y] = {"count": c, "share_pct": round(c / d * 100, 4) if d else 0.0}
        l2_year_matrix.append({"l2_id": tid, "l2_name": m["l2_name"], "l1_id": m["l1_id"], "l1_name": m["l1_name"], "by_year": by_y})

    l1_cohort_matrix = []
    for lid in tax["l1_ids"]:
        by_y = {}
        for y in years:
            cd = cohort_den_by_y[y]
            c = int(cl1_cnt[lid].get(y, 0))
            by_y[y] = {"count": c, "share_pct": round(c / cd * 100, 4) if cd else 0.0}
        l1_cohort_matrix.append({"l1_id": lid, "l1_name": tax["l1_names"][lid], "by_year": by_y})

    l2_cohort_matrix = []
    for tid in tax["l2_ids"]:
        by_y = {}
        for y in years:
            cd = cohort_den_by_y[y]
            c = int(cl2_cnt[tid].get(y, 0))
            by_y[y] = {"count": c, "share_pct": round(c / cd * 100, 4) if cd else 0.0}
        l2_cohort_matrix.append({"l2_id": tid, "l2_name": tax["l2_meta"][tid]["l2_name"], "by_year": by_y})

    coverage_by_year = {y: dict(year_stats[y]["windows"][wt]) for y in years}
    for y in years:
        coverage_by_year[y]["cohort_classified_rows"] = cohort_den_by_y[y]
        coverage_by_year[y]["cohort_denominator_by_year"] = cohort_den_by_y[y]

    y0, y1 = years[0], years[-1]
    cov0, cov1 = coverage_by_year[y0], coverage_by_year[y1]
    win_label = "全年（Q1—Q4）" if wt == "ALL" else "上半年同期（Q1+Q2）"
    if wt in QUARTERS:
        win_label = f"第{'一二三四'[int(wt[1])-1]}季度同期（{wt}）"
    warnings = [
        (
            f"{win_label}趋势窗口为{y0}—{y1}年共{len(years)}个可比年份：有有效分类留言城市数由{y0}年的{cov0['cities_with_data']}个"
            f"变为{y1}年的{cov1['cities_with_data']}个，具备窗口全部季度索引记录的城市数由{cov0['cities_with_all_quarters_in_window']}个"
            f"变为{cov1['cities_with_all_quarters_in_window']}个；同期全国有效分类分母由{denominator_by_year[y0]}条变为{denominator_by_year[y1]}条。"
        ),
        (
            f"固定连续城市对照组共{len(cohort_ids)}个城市（在{y0}—{y1}年每一年均具备窗口要求的全部季度索引记录），"
            f"该固定组有效分类分母由{y0}年的{cohort_den_by_y[y0]}条变为{y1}年的{cohort_den_by_y[y1]}条，"
            f"固定组内不同平台活跃度仍会变化，故固定城市对照只能部分而非完全消除结构效应。"
        ),
        PLATFORM_SOURCE_CAVEAT,
        (
            f"趋势仅纳入完整可比窗口年份（共{len(years)}年），未纳入的观察年份共{len(excluded_years)}个"
            f"（如{ '、'.join(e['year'] for e in excluded_years[:5]) }等），具体剔除原因逐条列于excluded_years。"
        ),
    ]
    return {
        "window_type": wt,
        "window_label": win_label,
        "years": years,
        "denominator_by_year": denominator_by_year,
        "l1_year_matrix": l1_year_matrix,
        "l2_year_matrix": l2_year_matrix,
        "l2_all_series": l2_year_matrix,
        "cohort": {
            "definition": f"在{y0}—{y1}年全部{len(years)}个可比年份中，每一年均具备窗口要求的{len(qnums)}个季度索引记录的城市固定集合",
            "cohort_city_count": len(cohort_ids),
            "cohort_city_ids": cohort_ids,
            "denominator_by_year": cohort_den_by_y,
            "l1_cohort_matrix": l1_cohort_matrix,
            "l2_cohort_matrix": l2_cohort_matrix,
        },
        "coverage_by_year": coverage_by_year,
        "excluded_years": excluded_years,
        "coverage_warnings": warnings,
        "comparable_year_rule": (
            f"完整窗口判据（Q1—Q4齐全或Q1+Q2齐全，且最小季度量与最小季度城市数不低于窗口最大季度的20%），"
            f"且窗口有效分类留言≥{min_topic_ok_threshold}条、有留言城市≥{min_cities_threshold}个"
        ),
    }


def _lookup_matrix(matrix: list[dict], key_name: str) -> dict[str, dict]:
    return {row[key_name]: row["by_year"] for row in matrix}


def compute_internal_l1_shifts(l2_year_matrix: list[dict], l1_ids_to_analyze: list[str], l1_names: dict[str, str], years: list[str], baseline_min_share_pct: float = 0.5) -> list[dict[str, Any]]:
    y0, y1 = years[0], years[-1]
    by_l1_children: dict[str, list[dict]] = {}
    for row in l2_year_matrix:
        by_l1_children.setdefault(row["l1_id"], []).append(row)
    out = []
    for lid in l1_ids_to_analyze:
        children = by_l1_children.get(lid, [])
        eligible = [r for r in children if r["by_year"].get(y0, {}).get("share_pct", 0.0) >= baseline_min_share_pct]
        changes = []
        for r in eligible:
            s0 = r["by_year"][y0]["share_pct"]
            s1 = r["by_year"][y1]["share_pct"]
            changes.append({
                "l2_id": r["l2_id"],
                "l2_name": r["l2_name"],
                "l1_id": lid,
                "start_share_pct": s0,
                "end_share_pct": s1,
                "change_pp": round(s1 - s0, 4),
                "start_count": r["by_year"][y0]["count"],
                "end_count": r["by_year"][y1]["count"],
                "max_share_pct": max(r["by_year"][y]["share_pct"] for y in years),
                "min_share_pct": min(r["by_year"][y]["share_pct"] for y in years),
            })
        risers = sorted(changes, key=lambda d: (-d["change_pp"], d["l2_id"]))
        fallers = sorted(changes, key=lambda d: (d["change_pp"], d["l2_id"]))
        out.append({
            "l1_id": lid,
            "l1_name": l1_names.get(lid, lid),
            "baseline_year": y0,
            "end_year": y1,
            "baseline_min_share_pct": baseline_min_share_pct,
            "filter_rule": f"仅纳入基期（{y0}年同窗口）占全国有效分类留言比重≥{baseline_min_share_pct}%的该领域二级事项，避免极小基数波动干扰",
            "total_child_l2_n": len(children),
            "eligible_child_l2_n": len(eligible),
            "largest_increase": risers[0] if risers else None,
            "largest_decrease": fallers[0] if fallers else None,
            "top3_risers": risers[:3],
            "top3_fallers": fallers[:3],
        })
    return out


def trend_for_period(factpack: dict, period: str | None = None, *, include_l2_matrix: bool = True, include_internal_shifts: bool = True) -> dict[str, Any]:
    """Build period-specific trend view from cached ``trend_by_window_type`` matrices.

    Uses period P's own top10/top5 L1 and overall top3 L2 as tracked items, while
    denominators and years come from the comparable window type (ALL or H1).
    """
    p = period or factpack["default_period"]
    wt = trend_window_type_for_period(p)
    base = factpack["trend_by_window_type"][wt]
    years = list(base["years"])
    den_by_y = {y: base["denominator_by_year"][y] for y in years}
    coh = base["cohort"]
    cden_by_y = {y: coh["denominator_by_year"][y] for y in years}

    bp = factpack["by_period"].get(p) or factpack["by_period"][factpack["default_period"]]
    ov = bp["overview"]
    tax = factpack["taxonomy"]
    l1_names = tax["l1_names"]

    l1_full = _lookup_matrix(base["l1_year_matrix"], "l1_id")
    l2_full = _lookup_matrix(base["l2_year_matrix"], "l2_id")
    cl1_full = _lookup_matrix(coh["l1_cohort_matrix"], "l1_id")
    cl2_full = _lookup_matrix(coh["l2_cohort_matrix"], "l2_id")

    l1_series = []
    for r in ov["top10_l1"]:
        lid = r["l1_id"]
        vals = [l1_full[lid][y]["share_pct"] for y in years]
        counts = [l1_full[lid][y]["count"] for y in years]
        cvals = [cl1_full[lid][y]["share_pct"] for y in years]
        l1_series.append({
            "l1_id": lid,
            "name": r["l1_name"],
            "l1_name": r["l1_name"],
            "values_pct": vals,
            "values_count": counts,
            "cohort_values_pct": cvals,
            "start_share_pct": vals[0],
            "end_share_pct": vals[-1],
            "change_pp": round(vals[-1] - vals[0], 4),
        })

    top3_l2_series = []
    for r in ov["top_l2_overall"]:
        tid = r["l2_id"]
        vals = [l2_full[tid][y]["share_pct"] for y in years]
        counts = [l2_full[tid][y]["count"] for y in years]
        cvals = [cl2_full[tid][y]["share_pct"] for y in years]
        top3_l2_series.append({
            "name": r["l2_name"],
            "l2_name": r["l2_name"],
            "l2_id": tid,
            "l1_id": r["l1_id"],
            "l1_name": r["l1_name"],
            "values_pct": vals,
            "values_count": counts,
            "cohort_values_pct": cvals,
            "denominator_by_year": [den_by_y[y] for y in years],
            "cohort_denominator_by_year": [cden_by_y[y] for y in years],
            "start_share_pct": vals[0],
            "end_share_pct": vals[-1],
            "change_pp": round(vals[-1] - vals[0], 4),
        })

    top5_l1 = l1_series[:5]
    internal_shifts = None
    if include_internal_shifts:
        top10_l1_ids = [r["l1_id"] for r in ov["all_l1"][:10]]
        internal_shifts = compute_internal_l1_shifts(base["l2_year_matrix"], top10_l1_ids, l1_names, years)

    result = {
        "period": p,
        "period_label": period_label(p),
        "window_type": wt,
        "window_label": base["window_label"],
        "years": years,
        "denominator_by_year": [den_by_y[y] for y in years],
        "denominator_by_year_dict": den_by_y,
        "cohort_denominator_by_year": [cden_by_y[y] for y in years],
        "cohort_denominator_by_year_dict": cden_by_y,
        "l1_series": l1_series,
        "top5_l1_series": top5_l1,
        "top3_l2_series": top3_l2_series,
        "top3_l2_cohort_share_pct": {item["l2_id"]: item["cohort_values_pct"] for item in top3_l2_series},
        "top3_l2_cohort_series": [{"name": item["name"], "l2_id": item["l2_id"], "values_pct": item["cohort_values_pct"]} for item in top3_l2_series],
        "fixed_cohort": {
            "definition": coh["definition"],
            "cohort_city_count": coh["cohort_city_count"],
            "cohort_city_ids": coh["cohort_city_ids"],
            "denominator_by_year": cden_by_y,
        },
        "coverage_by_year": {y: base["coverage_by_year"][y] for y in years},
        "excluded_years": base["excluded_years"],
        "coverage_warnings": base["coverage_warnings"],
        "baseline_filter_rule": "领域内部结构变化分析仅纳入基期占全国有效分类留言比重≥0.5%的二级事项，避免极小基数放大百分比点变化",
    }
    if include_internal_shifts and internal_shifts is not None:
        result["internal_l1_shifts"] = internal_shifts
    if include_l2_matrix:
        result["l2_all_series"] = base["l2_year_matrix"]
        result["l2_year_matrix"] = base["l2_year_matrix"]
    else:
        result["l2_matrix_ref"] = f"trend_by_window_type.{wt}.l2_year_matrix"
    return result


# ---------------------------------------------------------------------------
# Public semantic evidence (never touches controlled excerpts)
# ---------------------------------------------------------------------------

def _is_clean_phrase(p: Any, max_len: int = 12) -> bool:
    if not isinstance(p, str):
        return False
    s = p.strip()
    if s != p or not (3 <= len(s) <= max_len):
        return False
    if s in GENERIC_EXACT_SET:
        return False
    if any(b in s for b in PHRASE_BLOCKLIST_SUBSTR):
        return False
    if not re.search(r"[一-鿿]", s):
        return False
    return True


def _build_semantic_evidence(semantic_json: Path | str, referenced_l2_ids: list[str], tax: dict[str, Any]) -> tuple[dict[str, Any], list[str], list[str]]:
    path = Path(semantic_json)
    if "CONTROLLED" in path.name.upper():
        raise ValueError("Only SEMANTIC_EVIDENCE_PUBLIC JSON is permitted; controlled trace files are forbidden")
    raw = json.loads(path.read_text(encoding="utf-8"))
    by_l2 = raw.get("by_l2", {})
    all_keys = sorted(set(referenced_l2_ids) | set(by_l2.keys()))
    out: dict[str, Any] = {}
    l2_meta = tax["l2_meta"]

    for lid in all_keys:
        if lid not in by_l2:
            meta = l2_meta.get(lid, {})
            out[lid] = {
                "l2_id": lid,
                "l2_name": meta.get("l2_name", lid),
                "l1_id": meta.get("l1_id", ""),
                "l1_name": meta.get("l1_name", ""),
                "covered": False,
                "note": "该二级事项未纳入本轮公开语义抽样归并，正文仅引用其真实数量、占比、排名与变化，不推断具体痛点短语。",
            }
            continue
        e = by_l2[lid]
        clean_issues = []
        seen_primary: set[str] = set()
        for issue in e.get("concrete_issues", []):
            ph = issue.get("phrase")
            if not _is_clean_phrase(ph, max_len=12):
                continue
            if issue.get("support_in_l2_sample_share") is None or issue.get("support_in_sample_share") is None:
                continue
            if issue.get("support_in_l2_sample_n") is None:
                continue
            ph_s = str(ph)
            if ph_s in seen_primary:
                continue
            seen_primary.add(ph_s)
            kps = []
            for kp in issue.get("keyphrases", []) or []:
                if _is_clean_phrase(kp, max_len=12) and kp != ph_s and kp not in kps:
                    kps.append(kp)
            clean_issues.append({
                "phrase": ph_s,
                "keyphrases": kps,
                "support_in_sample_n": int(issue["support_in_sample_n"]),
                "support_in_sample_share": float(issue["support_in_sample_share"]),
                "support_in_l2_sample_n": int(issue["support_in_l2_sample_n"]),
                "support_in_l2_sample_share": float(issue["support_in_l2_sample_share"]),
            })
        # Display phrases: primary phrases only (exact phrase-containment share verified), ranked by phrase sample share
        ordered = sorted(clean_issues, key=lambda d: (-d["support_in_l2_sample_share"], d["phrase"]))
        display_phrases: list[str] = []
        display_details: dict[str, Any] = {}
        for d in ordered:
            p = d["phrase"]
            if any(p in q or q in p for q in display_phrases):
                continue
            display_phrases.append(p)
            display_details[p] = {
                "support_in_l2_sample_n": d["support_in_l2_sample_n"],
                "support_in_l2_sample_share": d["support_in_l2_sample_share"],
                "support_in_l2_sample_share_pct": round(d["support_in_l2_sample_share"] * 100.0, 4),
                "support_in_sample_share_pct": round(d["support_in_sample_share"] * 100.0, 4),
            }
            if len(display_phrases) >= 4:
                break

        low_sil = bool(e.get("low_silhouette_flag", False))
        sil = round(float(e.get("silhouette", 0.0)), 6)
        low_caveat = (
            f"该二级事项聚类轮廓系数为{sil:.3f}，低于软语义参考阈值（low_silhouette_flag=true），"
            "短语方向仅作定性线索参考，不解释为边界清晰的固定子类。" if low_sil else ""
        )
        meta = l2_meta.get(lid, {})
        out[lid] = {
            "l2_id": lid,
            "l2_name": str(e.get("l2_name") or meta.get("l2_name", lid)),
            "l1_id": str(e.get("l1_id") or meta.get("l1_id", "")),
            "l1_name": str(e.get("l1_name") or meta.get("l1_name", "")),
            "covered": True,
            "sample_n": int(e["sample_n"]),
            "pool_l2_count": int(e.get("pool_l2_count", 0)),
            "sample_top_platform_share_pct": round(float(e.get("top_platform_sample_share", 0.0)) * 100.0, 4),
            "silhouette": sil,
            "low_silhouette_flag": low_sil,
            "low_silhouette_note": low_sil,
            "low_silhouette_caveat": low_caveat,
            "support_metric_key": "support_in_l2_sample_share",
            "support_metric_label": "样本中含该表述的比例",
            "concrete_issues": clean_issues,
            "display_phrases": display_phrases,
            "display_phrase_details": display_details,
            "phrases_display_note": PHRASES_DISPLAY_NOTE,
        }

    allowed: set[str] = set()
    for entry in out.values():
        if not entry.get("covered"):
            continue
        for issue in entry.get("concrete_issues", []):
            ph = issue.get("phrase")
            if isinstance(ph, str) and len(ph) <= 14:
                allowed.add(ph)
            for kp in issue.get("keyphrases", []):
                if isinstance(kp, str) and len(kp) <= 14:
                    allowed.add(kp)
    allowed_list = sorted(allowed)
    return out, all_keys, allowed_list


def _build_response_context(tables: dict[str, Any], default_reply_comp: dict[str, Any]) -> dict[str, Any]:
    attrs = tables.get("attributes_overview", {}) or {}
    dims = attrs.get("dimensions", {}) or {}
    re_dim = dims.get("response_efficiency", {}) or {}
    dn = re_dim.get("duration_nonnegative", {}) or {}
    cov = re_dim.get("coverage", {}) or {}
    rates = re_dim.get("observation_window_reply_rates_pct", {}) or {}
    anom = re_dim.get("anomalies", {}) or {}
    scope_summary = attrs.get("data_scope_summary", {}) or {}
    re_scope_n = (scope_summary.get("response_efficiency", {}) or {}).get("n")
    rm_scope_n = (scope_summary.get("response_mode", {}) or {}).get("n")

    def _f(d: dict, k: str) -> float | None:
        v = d.get(k)
        return float(v) if isinstance(v, (int, float)) else None

    hist = {
        "metric_name": "已记录回复时间差",
        "scope": "全量正式历史已记录回复时间差（单一回复时间字段，不等同行政办结耗时）",
        "source_file": "statistics/attributes_overview.json -> dimensions.response_efficiency（仅提取确定性数值字段）",
        "duration_nonnegative": {
            "n": int(dn["n"]) if dn.get("n") is not None else None,
            "median_days": _f(dn, "median_days"),
            "p75_days": _f(dn, "p75_days"),
            "p90_days": _f(dn, "p90_days"),
            "within7d_pct": _f(dn, "within7d_pct"),
        },
        "time_coverage": {
            "message_time_coverage_pct": _f(cov, "message_time_coverage_pct"),
            "reply_time_coverage_pct": _f(cov, "reply_time_coverage_pct"),
            "no_usable_reply_pct": _f(cov, "no_usable_reply_pct"),
        },
        "observation_window_reply_rates_pct": {
            "reply_within_1d": _f(rates, "reply_within_1d"),
            "reply_within_3d": _f(rates, "reply_within_3d"),
            "reply_within_7d": _f(rates, "reply_within_7d"),
            "reply_within_30d": _f(rates, "reply_within_30d"),
            "reply_within_90d": _f(rates, "reply_within_90d"),
        },
        "anomalies": {"negative_rows_excluded_from_nonnegative": int(anom["negative_rows"]) if anom.get("negative_rows") is not None else None},
        "formal_history_scope_rows_in_attr_summary": int(re_scope_n) if isinstance(re_scope_n, (int, float)) else None,
        "denominator_notes": [
            "duration_nonnegative指标（中位数、P75、P90、7天内占比within7d_pct）的分母为该字段n（时间非负的有效回复时间差样本量），缺失时间不按0天处理。",
            "observation_window_reply_rates_pct为带右截断观察窗口口径的累计回复比例，与within7d_pct（非负样本内占比）分母不同，引用时必须标明口径、不得混用。",
        ],
    }

    rs = tables.get("reply_interval_summary", {}) or {}
    vs = rs.get("valid_interval_stats", {}) or {}
    ps = rs.get("positive_only_stats", {}) or {}
    release_rs = {
        "source_file": "statistics/reply_interval_summary.json",
        "metric_name": str(rs.get("metric_name", "已记录回复时间差")),
        "definition": str(rs.get("definition", "平台记录的回复时间减留言发布时间（天）；单一回复时间字段无法区分首次与最新回复，不等同于行政办结耗时。")),
        "valid_interval_rows": int(rs["valid_interval_rows"]) if rs.get("valid_interval_rows") is not None else None,
        "median_days": _f(vs, "median_days"),
        "p90_days": _f(vs, "p90_days"),
        "zero_day_rows": int(vs["zero_day_rows"]) if vs.get("zero_day_rows") is not None else None,
        "positive_only_median_days": _f(ps, "median_days"),
        "positive_only_p90_days": _f(ps, "p90_days"),
    }

    mode_note_n = int(rm_scope_n) if isinstance(rm_scope_n, (int, float)) else None
    response_mode_note = (
        f"政府回应方式目前仅有样本研究基础（回复模式专项盲标样本量n={mode_note_n}，非全国完整分布），"
        "尚不具备全国全量确定性统计条件，因此本报告不列示回应方式占比，避免以样本比例冒充全国总体结构。"
    )
    return {
        "historical_response_efficiency": hist,
        "release_reply_interval_summary": release_rs,
        "default_period_reply_completeness": default_reply_comp,
        "scope_separation_note": (
            "全国历史中位数/P90等回应时间指标覆盖全量正式历史时间记录（独立口径），与本期议题分类统计的城市-季度topic_ok_rows范围不同，"
            "两者分母严格分开标注，不将全国历史P90冒充为本期P90。"
        ),
        "response_mode_scope_note": response_mode_note,
    }


# ---------------------------------------------------------------------------
# Main factpack builder
# ---------------------------------------------------------------------------

def build_factpack(
    release_dir: Path,
    master_csv: Path,
    taxonomy_yaml: Path,
    semantic_json: Path,
    periods: list[str] | None = None,
    default_period: str | None = None,
    *,
    city_master_version: str | None = None,
    quarters: bool = False,
) -> dict:
    release_dir = Path(release_dir)
    master_csv = Path(master_csv)
    taxonomy_yaml = Path(taxonomy_yaml)
    semantic_json = Path(semantic_json)

    tax = load_taxonomy(taxonomy_yaml)
    master_rows = load_master_csv(master_csv)
    master_total = len(master_rows)
    if master_total == 0:
        raise ValueError("Master CSV has no rows")
    master_ids = [str(r.get("reporting_city_id", "")) for r in master_rows]
    if any(not cid for cid in master_ids) or len(set(master_ids)) != len(master_ids):
        raise ValueError("Master CSV reporting_city_id must be non-empty and unique")

    tables = load_release_tables(release_dir)
    reconciliation, ftables = _reconcile_denominators(tables, tax)
    idx = ftables["idx"]
    l1 = ftables["l1"]
    l2 = ftables["l2"]

    n_rel_cities = int(idx["reporting_city_id"].n_unique())
    if n_rel_cities >= 100:
        eff_min_topic_ok, eff_min_cities = MIN_WINDOW_TOPIC_OK, MIN_WINDOW_CITIES
    else:
        # Scale comparability floors only for tiny unit-test fixtures; production (289 cities) uses policy floors above.
        eff_min_cities = max(2, min(MIN_WINDOW_CITIES, int(n_rel_cities * 0.4)))
        eff_min_topic_ok = min(MIN_WINDOW_TOPIC_OK, max(20, int(idx["topic_ok_rows"].sum() * 0.0005)))
    year_stats, period_windows, all_quarters_observed = _build_window_stats(idx, min_topic_ok=eff_min_topic_ok, min_cities=eff_min_cities)
    auto_periods, auto_default, period_rule = _select_available_periods(year_stats, master_rows, idx, quarters=quarters)
    dp = default_period or auto_default

    def _validate_period_observed(p: str) -> None:
        qs = quarters_for_period(p)
        if p == "all":
            return
        obs_set = set(all_quarters_observed)
        present = [q for q in (qs or []) if q in obs_set]
        if not present:
            raise ValueError(f"Period {p} has no observed quarters in release index")

    _validate_period_observed(dp)
    if periods is not None:
        avail = []
        for p in periods:
            if p == "all":
                continue
            _validate_period_observed(p)
            if p not in avail:
                avail.append(p)
        avail.sort(key=lambda p: (int(p[:4]), 1 if p.endswith("-ALL") else 0), reverse=True)
        period_rule["explicit_periods_parameter_used"] = list(periods)
    else:
        avail = list(auto_periods)
    if dp not in avail:
        avail.append(dp)
        avail.sort(key=lambda p: (int(p[:4]), 1 if p.endswith("-ALL") else 0), reverse=True)

    # Periods not in available_periods still get their incomplete-window coverage note when explicitly selected
    for p in avail:
        if p not in period_windows:
            qs = quarters_for_period(p) or []
            present = [q for q in qs if q in set(all_quarters_observed)]
            sub = idx.filter(pl.col("quarter_effective").is_in(present))
            period_windows[p] = {
                "period": p,
                "period_label": period_label(p),
                "window_type": window_type_of(p),
                "quarters": qs,
                "observed_quarters": present,
                "observed_quarters_national": len(present),
                "complete_window": False,
                "total_classified": int(sub["topic_ok_rows"].sum()),
                "cities_with_data": int(sub.filter(pl.col("topic_ok_rows") > 0)["reporting_city_id"].n_unique()),
            }

    cutpoints = _compute_cutpoints_from_master(master_rows)
    definitions_map = build_definitions(cutpoints)

    # Group consistency check vs shared grouping implementation (master labels remain authoritative)
    grouped_check, rules_meta = assign_groups_for_cities(master_rows, rules_mode=RULES_MODE_DEFAULT)
    check_by_id = {str(r["reporting_city_id"]): r for r in grouped_check}
    group_consistency = {}
    for spec in DIMENSION_SPECS:
        col = spec["column"]
        mismatches = sum(
            1 for r in master_rows
            if str(r.get(col) or "") != str(check_by_id[str(r["reporting_city_id"])].get(col) or "")
        )
        group_consistency[col] = {
            "consistent_cities": master_total - mismatches,
            "mismatched_cities": mismatches,
            "mismatch_share_pct": round(mismatches / master_total * 100, 4) if master_total else 0.0,
        }

    # NBS region verification
    nbs_mismatches = []
    for r in master_rows:
        expect_reg = nbs_region_for_province(r.get("province"))
        if expect_reg and str(r.get("region_official") or "") != expect_reg:
            nbs_mismatches.append({"reporting_city_id": r["reporting_city_id"], "province": r.get("province"), "master_region": r.get("region_official"), "nbs_region": expect_reg})

    # Fixed-city coverage across release
    release_city_ids = set(idx["reporting_city_id"].unique().to_list())
    master_id_set = set(master_ids)

    built_at = str(tables["manifest"].get("generated_at_utc") or tables["national_overview"].get("generated_at_utc") or "")
    nat_over = tables["national_overview"]

    # Precomputed identity vs statistics-eligible vs UNKNOWN denominator facts (never mislabel current_identity_rows as identity_rows)
    _cur_elig = int(nat_over["current_identity_rows"])
    _dup_rows = int(nat_over.get("duplicate_ingestion_rows") or 0)
    _ident_rows = int(nat_over.get("identity_rows") or (_cur_elig + _dup_rows))
    _unk_geo = int(nat_over.get("unknown_geography_rows") or 0)
    _nat_tok = int(nat_over["topic_ok_rows"])
    _non_tok = max(0, _cur_elig - _nat_tok)
    _unk_geo_tok_gap = int(reconciliation.get("difference_national_minus_city_parquet_topic_ok") or 0)

    def _pct2(num: int, den: int) -> float:
        return round(float(num) / float(den) * 100.0, 2) if den > 0 else 0.0

    factpack: dict[str, Any] = {
        "schema": FACTPACK_SCHEMA,
        "factpack_version": FACTPACK_VERSION,
        "template_version": TEMPLATE_VERSION,
        "built_at": built_at,
        "release_id": str(nat_over.get("release_id") or tables["manifest"].get("release_id") or ""),
        "statistics_version": str(nat_over.get("statistics_version") or ""),
        "taxonomy_version": tax["taxonomy_version"],
        "city_master_version": city_master_version or master_csv.stem,
        "city_master_sha256": sha256_file(master_csv),
        "date_cutoff": nat_over.get("date_cutoff", ""),
        "default_period": dp,
        "available_periods": avail,
        "period_selection_rule": period_rule,
        "period_windows": {p: period_windows[p] for p in avail if p in period_windows},
        "national_context": {
            "identity_rows": _ident_rows,
            "duplicate_ingestion_rows": _dup_rows,
            "unknown_geography_rows": _unk_geo,
            "current_identity_rows": _cur_elig,
            "stats_eligible_share_of_identity_pct": _pct2(_cur_elig, _ident_rows),
            "duplicate_share_of_identity_pct": _pct2(_dup_rows, _ident_rows),
            "unknown_geo_share_of_current_eligible_pct": _pct2(_unk_geo, _cur_elig),
            "topic_ok_share_of_current_eligible_pct": _pct2(_nat_tok, _cur_elig),
            "non_topic_ok_eligible_rows": _non_tok,
            "non_topic_ok_share_of_current_eligible_pct": _pct2(_non_tok, _cur_elig),
            "unknown_geo_topic_ok_gap_rows": _unk_geo_tok_gap,
            "unknown_geo_topic_ok_share_of_national_topic_ok_pct": _pct2(_unk_geo_tok_gap, _nat_tok),
            "classification_input_rows": int(nat_over["classification_input_rows"]),
            "topic_ok_rows": int(nat_over["topic_ok_rows"]),
            "map_scope_rows": int(nat_over.get("map_scope_rows", reconciliation["index_topic_ok_sum"])),
            "reportable_geography_rows": int(nat_over["reportable_geography_rows"]),
            "valid_reply_date_rows": int(nat_over["valid_reply_date_rows"]),
            "reply_date_present_rows": int(nat_over["reply_date_present_rows"]),
            "valid_reply_interval_rows": int(nat_over["valid_reply_interval_rows"]),
            "distinct_reporting_city_ids": int(nat_over["distinct_reporting_city_ids"]),
            "distinct_quarters": int(nat_over["distinct_quarters"]),
            "distinct_l1": int(nat_over["distinct_l1"]),
            "distinct_l2": int(nat_over["distinct_l2"]),
            "observed_start": str(nat_over["observed_start"]),
            "observed_end": str(nat_over["observed_end"]),
            "observed_start_year": int(str(nat_over["observed_start"])[:4]),
            "observed_end_year": int(str(nat_over["observed_end"])[:4]),
        },
        "denominator_reconciliation": reconciliation,
        "taxonomy": tax,
        "l2_table": {tid: {"l2_id": m["l2_id"], "l2_name": m["l2_name"], "l1_id": m["l1_id"], "l1_name": m["l1_name"]} for tid, m in tax["l2_meta"].items()},
        "l1_order": list(tax["l1_ids"]),
        "l1_names": dict(tax["l1_names"]),
        "grouping_rules": {
            "rules_version": RULES_VERSION,
            "rules_mode": RULES_MODE_DEFAULT,
            "tie_rule": TIE_RULE,
            "cutpoints": cutpoints,
            "rules_metadata": rules_meta,
            "group_consistency_with_shared_rules": group_consistency,
            "grouping_source": "城市属性底表CSV分组列为分组依据（由共享assign_groups_for_cities生成），结构聚合严格读取底表分组标签",
        },
        "master_coverage": {
            "master_cities_total": master_total,
            "master_ids_in_release": len(master_id_set & release_city_ids),
            "master_ids_missing_in_release_count": len(master_id_set - release_city_ids),
            "release_cities_not_in_master_count": len(release_city_ids - master_id_set),
            "nbs_region_check": {
                "checked_cities": master_total,
                "mismatch_count": len(nbs_mismatches),
                "mismatches_sample": nbs_mismatches[:20],
            },
            "resource_city_2013_counts": {
                "YES": sum(1 for r in master_rows if str(r.get("resource_city_2013") or "") == "YES"),
                "NOT_IN_2013_LIST": sum(1 for r in master_rows if str(r.get("resource_city_2013") or "") == "NOT_IN_2013_LIST"),
                "other_or_missing": sum(1 for r in master_rows if str(r.get("resource_city_2013") or "") not in ("YES", "NOT_IN_2013_LIST")),
            },
        },
        "by_period": {},
        "trend_by_window_type": {
            wt: _build_window_trend_base(wt, year_stats, idx, l1, l2, tax)
            for wt in (("Q1", "Q2", "Q3", "Q4") if quarters else ("ALL", "H1"))
        },
        "coverage_by_year": {
            y: {
                wt: year_stats[y]["windows"][wt]
                for wt in (("Q1", "Q2", "Q3", "Q4") if quarters else ("ALL", "H1"))
            }
            for y in sorted(year_stats.keys(), key=int)
        },
        "all_observed_quarters_national": all_quarters_observed,
    }

    # Precompute per-period overview + structure (and 'all' for city-profile/structure reuse; omitted in quarters pack)
    extra_scope_periods = [] if quarters else ["all"]
    periods_to_precompute = list(dict.fromkeys(list(avail) + extra_scope_periods))
    for p in periods_to_precompute:
        agg = _aggregate_scope_frames(idx, l1, l2, p)
        overview = _compute_overview_from_agg(agg, tax, p)
        six = _structure_from_agg(agg, master_rows, tax, cutpoints=cutpoints, definitions_map=definitions_map, overview=overview)
        factpack["by_period"][p] = {
            "period": p,
            "period_label": period_label(p),
            "overview": overview,
            "top_l2_overall": overview["top_l2_overall"],
            "six_dim_structure": six,
            "response_completeness": agg["response_completeness"],
            "period_window_coverage": {
                "observed_quarters": (period_windows.get(p) or {}).get("observed_quarters", all_quarters_observed),
                "observed_quarters_national": (period_windows.get(p) or {}).get("observed_quarters_national", len(all_quarters_observed)),
                "complete_window": (period_windows.get(p) or {}).get("complete_window", True),
            },
        }

    # Period-specific trend views (compact in by_period; full matrix view at top level)
    for p in list(avail) + extra_scope_periods:
        factpack["by_period"][p]["yearly_trends"] = trend_for_period(factpack, p, include_l2_matrix=False, include_internal_shifts=True)

    default_trend = trend_for_period(factpack, dp, include_l2_matrix=True, include_internal_shifts=True)
    factpack["trend"] = default_trend
    factpack["yearly_trends"] = default_trend
    factpack["overview"] = factpack["by_period"][dp]["overview"]
    factpack["top_l2_overall"] = factpack["by_period"][dp]["top_l2_overall"]
    factpack["six_dim_structure"] = factpack["by_period"][dp]["six_dim_structure"]
    factpack["cross_period_warnings"] = list(default_trend["coverage_warnings"])
    factpack["coverage_warnings"] = list(default_trend["coverage_warnings"])
    factpack["response_context"] = _build_response_context(tables, factpack["by_period"][dp]["response_completeness"])

    # Referenced L2 set (bounded & recorded): top3 per top10 L1, overall top3, internal trend changers used in narrative
    ref_l2: set[str] = set()
    for p in avail:
        ov = factpack["by_period"][p]["overview"]
        for r in ov["top10_l1"]:
            for item in r["top3_l2"]:
                ref_l2.add(item["l2_id"])
        for item in ov["top_l2_overall"]:
            ref_l2.add(item["l2_id"])
        tr = factpack["by_period"][p]["yearly_trends"]
        for sh in tr.get("internal_l1_shifts", []):
            for key in ("largest_increase", "largest_decrease"):
                if sh.get(key):
                    ref_l2.add(sh[key]["l2_id"])
            for item in sh.get("top3_risers", [])[:2] + sh.get("top3_fallers", [])[:2]:
                ref_l2.add(item["l2_id"])
    referenced_l2_ids = sorted(ref_l2)

    sem_by_l2, sem_keys, allowed_phrases = _build_semantic_evidence(semantic_json, referenced_l2_ids, tax)
    factpack["semantic_by_l2"] = sem_by_l2
    factpack["referenced_l2_ids"] = referenced_l2_ids
    factpack["semantic_covered_l2_ids"] = sorted(lid for lid, e in sem_by_l2.items() if e.get("covered"))
    factpack["allowed_public_phrases"] = allowed_phrases
    factpack["semantic_display_filter"] = {
        "blocklist_exact": PHRASE_BLOCKLIST_EXACT,
        "blocklist_generic_exact": PHRASE_GENERIC_EXACT,
        "blocklist_substring": PHRASE_BLOCKLIST_SUBSTR,
        "selection_rule": "优先使用concrete_issues中通过过滤的主短语phrase（每条主短语均有精确核对的support_in_l2_sample_share），按样本内含表述比例降序选取至多4条互不包含的干净短语；keyphrases仅作补充索引不作含短语比例归属",
        "support_metric_key": "support_in_l2_sample_share",
        "support_metric_label": "样本中含该表述的比例",
        "phrases_display_note": PHRASES_DISPLAY_NOTE,
        "semantic_source_file": path_name_safe(semantic_json),
        "controlled_trace_used": False,
        "semantic_pool_scope_note": str(json.loads(semantic_json.read_text(encoding="utf-8")).get("label_pool_scope", "1.99M去重标注候选池")),
        "public_evidence_entry_count": len(sem_keys),
    }

    factpack["factpack_sha256"] = compute_factpack_sha256(factpack)
    return factpack


def path_name_safe(p: Path | str) -> str:
    return Path(p).name
