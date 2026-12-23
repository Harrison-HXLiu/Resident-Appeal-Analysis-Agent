"""Lightweight offline master CSV builder from amv.assemble city_values (exact match to finalize_city_master.py master_version/CSV)."""
from __future__ import annotations

import csv
import hashlib
import io
import json
import math
from collections import Counter

import pandas as pd

NUM_COLS = [
    "city_size_pop_wan", "gdp_per_capita_yuan", "urban_income_yuan",
    "first_industry_value_yi", "second_industry_value_yi", "third_industry_value_yi",
    "first_industry_share", "second_industry_share", "third_industry_share",
    "permanent_pop_wan", "registered_pop_wan", "population_m_pct",
    "pop_struct_perm_wan", "pop_struct_reg_wan",
]
YEAR_COLS = [
    "gdp_per_capita_year", "urban_income_year", "industry_value_year", "industry_share_year",
    "permanent_pop_year", "registered_pop_year", "pop_struct_year",
]


def clean_s(v) -> str:
    if v is None:
        return ""
    s = str(v).strip()
    if s.lower() in ("nan", "none", "null", "unknown"):
        return ""
    return s


def to_f(v):
    s = clean_s(v)
    if not s:
        return None
    try:
        f = float(s.replace(",", ""))
    except ValueError:
        return None
    return f if math.isfinite(f) else None


def to_year_s(v) -> str:
    s = clean_s(v)
    if not s:
        return ""
    f = to_f(s)
    if f is not None and f.is_integer():
        return str(int(f))
    return s.split(".")[0]


def quantile_linear(vals: list, q: float):
    if not vals:
        return None
    arr = sorted(vals)
    pos = (len(arr) - 1) * q
    lo = int(math.floor(pos))
    hi = min(lo + 1, len(arr) - 1)
    return arr[lo] + (pos - lo) * (arr[hi] - arr[lo])


def phase82_quartile_labels(vals: list) -> list:
    import numpy as np
    valid = np.array(sorted({v for v in vals if v is not None}), dtype=float)
    out = []
    labels = ["Q1低", "Q2中低", "Q3中高", "Q4高"]
    for v in vals:
        if v is None or len(valid) == 0:
            out.append("")
            continue
        idx = int(np.searchsorted(valid, v, side="left"))
        qcode = min((idx * 4 // len(valid)), 3)
        out.append(labels[qcode])
    return out


def build_master_from_city_values(city_values_df: pd.DataFrame, grouping_mod):
    # Round-trip via CSV strings so dtype=str conversion matches finalize_city_master.py line 119 exactly
    buf = io.StringIO()
    city_values_df.to_csv(buf, index=False, encoding="utf-8")
    buf.seek(0)
    base_df = pd.read_csv(buf, dtype=str, keep_default_na=False)
    assert len(base_df) == 289 and base_df["reporting_city_id"].nunique() == 289

    raw_rows = []
    for r in base_df.to_dict(orient="records"):
        row = dict(r)
        for c in NUM_COLS:
            row[c] = to_f(r.get(c))
        for c in YEAR_COLS:
            row[c] = to_year_s(r.get(c))
        row["resource_city_2013"] = "YES" if clean_s(r.get("resource_city_2013")) == "YES" else "NOT_IN_2013_LIST"
        row["resource_city_label"] = "是" if row["resource_city_2013"] == "YES" else "否（未列入2013名单）"
        row["city_size_group_2022"] = clean_s(r.get("city_size_group_2022"))
        if not row["city_size_group_2022"] or row["city_size_group_2022"] == "UNKNOWN":
            row["city_size_group_2022"] = ""
        raw_rows.append(row)

    assigned, group_meta = grouping_mod.assign_groups_for_cities(raw_rows, rules_mode=grouping_mod.RULES_MODE_DEFAULT)

    sec_nr_vals = [r["second_industry_share"] for r in assigned if r["resource_city_2013"] != "YES" and r["second_industry_share"] is not None]
    sec_q25, sec_q75 = quantile_linear(sec_nr_vals, 0.25), quantile_linear(sec_nr_vals, 0.75)
    gdp_q_labels = phase82_quartile_labels([r["gdp_per_capita_yuan"] for r in assigned])
    inc_q_labels = phase82_quartile_labels([r["urban_income_yuan"] for r in assigned])

    for idx, r in enumerate(assigned):
        sec = r["second_industry_share"]
        if r["resource_city_2013"] == "YES":
            p82_ind = "资源型城市"
        elif sec is None:
            p82_ind = ""
        elif sec >= sec_q75:
            p82_ind = "生产制造型"
        elif sec <= sec_q25:
            p82_ind = "服务业主导型"
        else:
            p82_ind = "综合型"
        r["industry_group_phase82"] = p82_ind
        r["economic_group_phase82_quartile"] = gdp_q_labels[idx]
        r["income_group_phase82_quartile"] = inc_q_labels[idx]
        r["population_m"] = r["population_m_pct"]
        r["urban_population_2022"] = clean_s(r.get("urban_population_2022")) or r.get("city_size_pop_wan") or ""
        r["gdp_per_capita_basis"] = clean_s(r.get("gdp_per_capita_basis"))

    nonres_ind_mismatch = [
        r["reporting_city_id"] for r in assigned
        if r["industry_group_phase82"] != "资源型城市" and r["industry_group_phase82"] != r["industry_structure_group"]
    ]
    assert not nonres_ind_mismatch, f"non-resource industry mismatch: {nonres_ind_mismatch[:10]}"

    MASTER_SCHEMA_COLUMNS = grouping_mod.MASTER_SCHEMA_COLUMNS
    core_bytes = json.dumps(
        [{c: r.get(c) for c in sorted(MASTER_SCHEMA_COLUMNS)} for r in sorted(assigned, key=lambda x: x["reporting_city_id"])],
        ensure_ascii=False, sort_keys=True, separators=(",", ":"), default=str,
    ).encode("utf-8")
    master_version = "CITY-MASTER-V1-" + hashlib.sha256(core_bytes).hexdigest()[:12]
    for r in assigned:
        r["master_version"] = master_version

    extra_cols = [
        "master_version", "city_size_group_2022", "urban_population_2022", "urban_population_2022_wan",
        "urban_temporary_pop_2022_wan", "urban_resident_pop_2022_proxy", "city_size_missing_reason_code",
        "city_size_missing_reason_detail", "gdp_per_capita_official_only_yuan", "gdp_per_capita_official_only_year",
        "second_industry_share_official_only", "industry_group_phase82", "economic_group_phase82_quartile",
        "income_group_phase82_quartile", "population_m", "pop_struct_perm_wan_alias",
    ]
    cols_ordered = list(MASTER_SCHEMA_COLUMNS) + [c for c in extra_cols if c not in MASTER_SCHEMA_COLUMNS]

    def csv_val(c, v):
        if v is None:
            return ""
        if isinstance(v, float):
            if not math.isfinite(v):
                return ""
            if v.is_integer() and c not in NUM_COLS:
                return str(int(v))
            return f"{v:.6f}".rstrip("0").rstrip(".") if c in NUM_COLS else str(v)
        return v

    out_buf = io.StringIO()
    w = csv.DictWriter(out_buf, fieldnames=cols_ordered, lineterminator="\r\n")
    w.writeheader()
    by_cid = {}
    for r in sorted(assigned, key=lambda x: x["reporting_city_id"]):
        row_out = {c: csv_val(c, r.get(c)) for c in cols_ordered}
        by_cid[r["reporting_city_id"]] = row_out
        w.writerow(row_out)
    # Match Python csv.DictWriter default lineterminator on utf-8-sig file: finalize used newline="" (default \r\n)
    return by_cid, master_version, out_buf.getvalue(), cols_ordered
