"""Tests for Phase 9.0 deterministic national report engine (report_v9).

Unit tests use synthetic mini release parquets + synthetic master CSV + repo taxonomy
so they run without E: drive paths and without pandas. Real-data integration tests are
skipped ONLY when the external local release / V94 / public semantic files are absent.
"""
from __future__ import annotations

import copy
import csv
import json
import os
import re
import subprocess
import sys
import xml.etree.ElementTree as ET
from pathlib import Path

import polars as pl
import pytest

SCRIPT_FILE = Path(__file__).resolve()
DATA_PIPELINE_DIR = SCRIPT_FILE.parents[1]
SRC_DIR = DATA_PIPELINE_DIR / "src"
sys.path.insert(0, str(SRC_DIR))

from national_agent.phase42.report_v9 import exporters, renderer, svg_charts, validate  # noqa: E402
from national_agent.phase42.report_v9.definitions import nbs_region_for_province  # noqa: E402
from national_agent.phase42.report_v9.factpack_builder import (  # noqa: E402
    build_factpack,
    canonical_json_bytes,
    compute_factpack_sha256,
    compute_structure_for_scope,
    factpack_sha256,
    load_taxonomy,
    save_factpack,
)
from national_agent.phase42.report_v9.grouping import (  # noqa: E402
    MASTER_SCHEMA_COLUMNS,
    SIZE_SEVEN_TO_FOUR,
    assign_groups_for_cities,
    build_master_rows_from_v94_dicts,
)

REPO_TAXONOMY = DATA_PIPELINE_DIR / "configs" / "taxonomy_phase83_v02.yaml"
EXTERNAL_RELEASE = Path(r"E:\居民政治诉求分析AGENT\02_ACTIVE\phase82_delivery_integration\11_tencent\phase83_pkg")
EXTERNAL_SEMANTIC_PUBLIC = Path(r"E:\居民政治诉求分析AGENT\02_ACTIVE\phase90_infrastructure_upgrade\03_report\semantic_evidence\SEMANTIC_EVIDENCE_PUBLIC_V1.json")
EXTERNAL_V94_CSV = Path(r"E:\居民政治诉求分析AGENT\02_ACTIVE\phase83_taxonomy_update\05_deploy\city_profile\CITY_PROFILE_289_WITH_METRICS_V94.csv")


def _apportion(total: int, weights: list[int]) -> list[int]:
    wsum = sum(weights)
    if total <= 0 or wsum <= 0:
        return [0 for _ in weights]
    exact = [total * w / wsum for w in weights]
    base = [int(x) for x in exact]
    rem = total - sum(base)
    order = sorted(range(len(weights)), key=lambda i: (-(exact[i] - base[i]), i))
    for k in range(rem):
        base[order[k % len(order)]] += 1
    return base


def _build_synthetic_release(root: Path, tax: dict, city_ids: list[str]) -> dict:
    (root / "map").mkdir(parents=True, exist_ok=True)
    (root / "statistics").mkdir(parents=True, exist_ok=True)
    l1_ids = tax["l1_ids"]
    l2_meta = tax["l2_meta"]

    idx_rows, l1_rows, l2_rows = [], [], []
    years = [2022, 2023, 2024, 2025]
    for yi, y in enumerate(years):
        for q in (1, 2, 3, 4):
            qkey = f"{y}-Q{q}"
            for ci, cid in enumerate(city_ids):
                # One city misses Q4 in 2022 (incomplete-quarter coverage test)
                if y == 2022 and q == 4 and ci == len(city_ids) - 1:
                    continue
                topic_ok = 1600 + ci * 53 + yi * 140 + q * 41
                if y == 2022 and q == 1 and ci == 0:
                    topic_ok = 0  # zero-classified cell with positive messages (reconciliation test)
                msg = topic_ok + (30 + ci) if topic_ok > 0 else 25
                idx_rows.append({
                    "reporting_city_id": cid,
                    "quarter_effective": qkey,
                    "messages": msg,
                    "topic_ok_rows": topic_ok,
                    "reply_date_present_rows": int(msg * 0.96),
                    "valid_reply_interval_rows": int(msg * 0.94),
                })
                if topic_ok <= 0:
                    continue
                # L1 weights vary by city and year -> dynamic rankings and trends
                w_l1 = [((j * 7 + ci * 5 + yi * 3 + q) % 17) + 1 for j in range(len(l1_ids))]
                # Boost a couple of L1s over years to create strong real shifts
                w_l1[0] += yi * 6
                w_l1[3] += (3 - yi) * 5
                l1_counts = _apportion(topic_ok, w_l1)
                for lid, lc in zip(l1_ids, l1_counts):
                    if lc <= 0:
                        continue
                    l1_rows.append({"reporting_city_id": cid, "quarter_effective": qkey, "v3_topic_l1_id": lid, "messages": lc})
                    children = tax["l1_children"][lid]
                    cw = [((k * 11 + ci * 3 + yi * 5) % 19) + 1 for k in range(len(children))]
                    c_counts = _apportion(lc, cw)
                    for tid, tc in zip(children, c_counts):
                        if tc <= 0:
                            continue
                        l2_rows.append({
                            "reporting_city_id": cid,
                            "quarter_effective": qkey,
                            "v3_topic_l1_id": lid,
                            "v3_topic_l2_id": tid,
                            "messages": tc,
                        })

    pl.DataFrame(idx_rows).write_parquet(root / "statistics" / "city_quarter_index.parquet")
    pl.DataFrame(l1_rows).write_parquet(root / "map" / "city_quarter_topic_l1.parquet")
    pl.DataFrame(l2_rows).write_parquet(root / "map" / "city_quarter_topic_l2.parquet")

    city_rows = []
    for cid in city_ids:
        sub = [r for r in idx_rows if r["reporting_city_id"] == cid]
        city_rows.append({
            "reporting_city_id": cid,
            "messages": sum(r["messages"] for r in sub),
            "topic_ok_rows": sum(r["topic_ok_rows"] for r in sub),
        })
    pl.DataFrame(city_rows).write_parquet(root / "statistics" / "city.parquet")

    index_ok_sum = sum(r["topic_ok_rows"] for r in idx_rows)
    nat_extra = 777
    nat_ok = index_ok_sum + nat_extra
    nat_l1_rows = [{"v3_topic_l1_id": l1_ids[j], "messages": nat_ok // 18 + (1 if j < nat_ok % 18 else 0)} for j in range(18)]
    pl.DataFrame(nat_l1_rows).write_parquet(root / "statistics" / "national_l1.parquet")
    nat_l2_rows = [{"v3_topic_l2_id": tid, "messages": 10} for tid in sorted(l2_meta.keys())]
    pl.DataFrame(nat_l2_rows).write_parquet(root / "statistics" / "national_l2.parquet")

    nat_overview = {
        "release_id": "synthetic-unit-test-release",
        "statistics_version": "SYNTHETIC_TEST_STATS_V1",
        "generated_at_utc": "2026-01-01T00:00:00Z",
        "current_identity_rows": nat_ok + 2000,
        "classification_input_rows": nat_ok,
        "topic_ok_rows": nat_ok,
        "map_scope_rows": index_ok_sum,
        "reportable_geography_rows": sum(r["messages"] for r in city_rows),
        "unknown_geography_rows": nat_extra,
        "reportable_no_valid_quarter_rows": 0,
        "valid_reply_date_rows": int(nat_ok * 0.95),
        "reply_date_present_rows": int(nat_ok * 0.96),
        "valid_reply_interval_rows": int(nat_ok * 0.93),
        "distinct_reporting_city_ids": len(city_ids),
        "distinct_quarters": len(set(r["quarter_effective"] for r in idx_rows)),
        "distinct_l1": 18,
        "distinct_l2": 158,
        "observed_start": "2022-01-05",
        "observed_end": "2025-11-30",
        "date_cutoff": "2025-12-14",
    }
    (root / "statistics" / "national_overview.json").write_text(json.dumps(nat_overview, ensure_ascii=False, indent=2), encoding="utf-8")
    attrs = {
        "dimensions": {
            "response_efficiency": {
                "duration_nonnegative": {"n": 12345, "median_days": 4.0, "p75_days": 7.0, "p90_days": 12.5, "within7d_pct": 71.2},
                "coverage": {"message_time_coverage_pct": 99.1, "reply_time_coverage_pct": 95.3, "no_usable_reply_pct": 4.7},
                "observation_window_reply_rates_pct": {
                    "reply_within_1d": 22.1, "reply_within_3d": 40.2, "reply_within_7d": 65.5,
                    "reply_within_30d": 91.4, "reply_within_90d": 94.0,
                },
                "anomalies": {"negative_rows": 88},
            }
        },
        "data_scope_summary": {"response_efficiency": {"n": 12345}, "response_mode": {"n": 900}},
    }
    (root / "statistics" / "attributes_overview.json").write_text(json.dumps(attrs, ensure_ascii=False, indent=2), encoding="utf-8")
    (root / "statistics" / "reply_interval_summary.json").write_text(json.dumps({
        "metric_name": "已记录回复时间差",
        "definition": "平台记录的回复时间减留言发布时间（天）；单一回复时间字段无法区分首次与最新回复，不等同于行政办结耗时。",
        "valid_interval_rows": 12000,
        "valid_interval_stats": {"median_days": 4.0, "p90_days": 13.0, "zero_day_rows": 3000},
        "positive_only_stats": {"median_days": 5.0, "p90_days": 14.0},
    }, ensure_ascii=False, indent=2), encoding="utf-8")
    (root / "RELEASE_MANIFEST.json").write_text(json.dumps({
        "release_id": "synthetic-unit-test-release", "generated_at_utc": "2026-01-01T00:00:00Z",
    }, ensure_ascii=False), encoding="utf-8")
    return {"national_ok": nat_ok, "index_ok_sum": index_ok_sum}


def _build_synthetic_master_rows() -> list[dict]:
    provs = ["北京市", "天津市", "河北省", "山东省", "广东省", "山西省", "河南省", "湖北省", "四川省", "陕西省", "辽宁省", "吉林省"]
    sizes = [600.0, 520.0, 180.0, 120.0, 80.0, 60.0, 30.0, 25.0, 800.0, 150.0, 70.0, None]
    gdps = [120000.0, 110000.0, 100000.0, 95000.0, 90000.0, 80000.0, 70000.0, 60000.0, 50000.0, 45000.0, None, 30000.0]
    incs = [70000.0, 65000.0, 60000.0, 55000.0, 50000.0, 48000.0, 45000.0, 40000.0, 38000.0, 35000.0, None, None]
    secs = [45.0, 42.0, 38.0, 35.0, 33.0, 30.0, 28.0, 25.0, 22.0, 20.0, None, 50.0]
    m_vals = [25.0, 15.0, 5.0, -5.0, -15.0, -20.0, 12.0, -12.0, 0.0, None, None, None]
    rows = []
    for i in range(12):
        cid = str(910001 + i)
        m = m_vals[i]
        perm = 100.0 if m is not None else None
        reg = (100.0 / (1.0 + m / 100.0)) if m is not None else None
        sec = secs[i]
        gdp_yi = 1000.0 if sec is not None else None
        rows.append({
            "reporting_city_id": cid,
            "city_name": f"测试城{i+1}",
            "province": provs[i],
            "region_official": nbs_region_for_province(provs[i]),
            "city_size_pop_wan": sizes[i],
            "city_size_caliber": "PROXY: 城区人口+城区暂住人口（单元测试构造数据）",
            "gdp_per_capita_yuan": gdps[i],
            "gdp_per_capita_year": "2023" if i % 3 == 0 else "2024",
            "gdp_per_capita_basis": "official_published" if i % 2 == 0 else "derived_same_year_official",
            "urban_income_yuan": incs[i],
            "urban_income_year": "2024",
            "first_industry_value_yi": 50.0 if gdp_yi else None,
            "second_industry_value_yi": (gdp_yi * sec / 100.0) if gdp_yi is not None and sec is not None else None,
            "third_industry_value_yi": 500.0 if gdp_yi else None,
            "industry_value_year": "2024" if sec is not None else "",
            "first_industry_share": 5.0 if sec is not None else None,
            "second_industry_share": sec,
            "third_industry_share": (95.0 - sec) if sec is not None else None,
            "industry_share_year": "2024" if sec is not None else "",
            "industry_share_basis": "synthetic_test_share",
            "permanent_pop_wan": perm,
            "permanent_pop_year": "2024" if perm is not None else "",
            "registered_pop_wan": reg,
            "registered_pop_year": "2024" if reg is not None else "",
            "population_m_pct": m,
            "pop_struct_perm_wan": perm,
            "pop_struct_reg_wan": reg,
            "pop_struct_year": "2024" if m is not None else "",
            "resource_city_2013": "YES" if i in (1, 4, 7) else "NOT_IN_2013_LIST",
            "resource_city_label": "是（测试构造）" if i in (1, 4, 7) else "否（测试构造）",
            "resource_city_type_2013": "",
        })
    annotated, _ = assign_groups_for_cities(rows)
    return [{col: r.get(col) for col in MASTER_SCHEMA_COLUMNS} for r in annotated]


def _write_master_csv(rows: list[dict], path: Path) -> Path:
    with path.open("w", encoding="utf-8-sig", newline="") as f:
        w = csv.DictWriter(f, fieldnames=MASTER_SCHEMA_COLUMNS)
        w.writeheader()
        for r in rows:
            w.writerow(r)
    return path


def _build_synthetic_semantic_json(path: Path, tax: dict) -> Path:
    # Clean synthetic short phrases (not resident text); cover 130 of 158 L2 so both covered/not-covered paths run
    seeds = ["维修响应慢", "收费公示少", "手续材料多", "进度查询难", "跨区衔接难", "网点排队长", "夜间照明暗", "通道被占用"]
    by_l2 = {}
    for idx, lid in enumerate(sorted(tax["l2_ids"])):
        if idx >= 130:
            break
        m = tax["l2_meta"][lid]
        issues = []
        for j in range(4):
            ph = f"{seeds[(idx + j) % len(seeds)]}{lid[1:]}"
            # Keep <=12 chars and non-substring of each other
            ph = ph[:12]
            issues.append({
                "phrase": ph,
                "keyphrases": [f"{seeds[j]}相关{k}" for k in (1, 2)],
                "support_in_sample_n": 40 - j * 5,
                "support_in_sample_share": round(0.1 - j * 0.012, 8),
                "support_in_l2_sample_n": 60 - j * 9,
                "support_in_l2_sample_share": round(0.15 - j * 0.0225, 8),
            })
        by_l2[lid] = {
            "l2_id": lid, "l2_name": m["l2_name"], "l1_id": m["l1_id"], "l1_name": m["l1_name"],
            "pool_l2_count": 8000, "sample_n": 400, "top_platform_sample_share": 0.09,
            "silhouette": 0.08 if idx % 3 == 0 else 0.22,
            "low_silhouette_flag": bool(idx % 3 == 0),
            "concrete_issues": issues,
        }
    path.write_text(json.dumps({"schema": "synthetic-public-test", "by_l2": by_l2}, ensure_ascii=False), encoding="utf-8")
    return path


@pytest.fixture(scope="module")
def synth(tmp_path_factory) -> dict:
    base = tmp_path_factory.mktemp("rads_v9_synth_unit")
    tax = load_taxonomy(REPO_TAXONOMY)
    city_ids = [str(910001 + i) for i in range(12)]
    rel = base / "release"
    rel.mkdir()
    rec_info = _build_synthetic_release(rel, tax, city_ids)
    mrows = _build_synthetic_master_rows()
    mcsv = _write_master_csv(mrows, base / "SYNTHETIC_MASTER_TEST_ONLY.csv")
    sem_json = _build_synthetic_semantic_json(base / "SEMANTIC_PUBLIC_TEST.json", tax)
    fp = build_factpack(rel, mcsv, REPO_TAXONOMY, sem_json)
    fp_json_path = base / "factpack_saved.json"
    save_factpack(fp, fp_json_path)
    return {
        "base": base, "release_dir": rel, "master_csv": mcsv, "taxonomy": REPO_TAXONOMY,
        "semantic_json": sem_json, "factpack": fp, "factpack_json_path": fp_json_path,
        "rec_info": rec_info,
    }


# ---------------------------------------------------------------------------
# Grouping rules unit tests
# ---------------------------------------------------------------------------

def test_grouping_tie_safety_and_size_boundaries():
    rows = []
    # Many identical values to force ties at cutpoints
    vals = [100.0] * 10 + [200.0] * 10 + [300.0] * 10
    sizes = [49.99, 50.0, 99.99, 100.0, 499.99, 500.0, 20.0, 75.0, 150.0, 1000.0, 49.0, 99.0]
    for i in range(30):
        v = vals[i]
        rows.append({
            "reporting_city_id": f"{100000 + i}",
            "city_size_pop_wan": sizes[i % len(sizes)] if i < 12 else float(50 + i * 10),
            "gdp_per_capita_yuan": v,
            "urban_income_yuan": v * 0.5,
            "second_industry_share": 20.0 + (i % 5) * 10.0,  # heavy ties in industry too
            "pop_struct_perm_wan": 100.0,
            "pop_struct_reg_wan": 100.0,
            "pop_struct_year": "2024",
            "resource_city_2013": "YES" if i % 4 == 0 else "NOT_IN_2013_LIST",
        })
    out, meta = assign_groups_for_cities(rows)
    for col, valcol in [
        ("economic_group", "gdp_per_capita_yuan"),
        ("income_group", "urban_income_yuan"),
        ("industry_structure_group", "second_industry_share"),
        ("city_size_group_4", "city_size_pop_wan"),
    ]:
        by_val: dict[float, set[str]] = {}
        for r in out:
            by_val.setdefault(float(r[valcol]), set()).add(r[col])
        for val, groups_set in by_val.items():
            assert len(groups_set) == 1, f"Tie broken across groups for {col} value {val}: {groups_set}"
    assert meta["tie_rule"] == "并列值按同一数值比较切点，绝不跨组拆分"
    assert meta["cutpoints"]["economic"]["cut1"] is not None

    # Exact size boundaries check via single helper
    size_expect = {49.9: "小城市", 50.0: "中等城市", 99.9: "中等城市", 100.0: "大城市", 499.9: "大城市", 500.0: "超大及特大城市"}
    srows = [{"reporting_city_id": f"{200000+i}", "city_size_pop_wan": k} for i, k in enumerate(size_expect)]
    sout, _ = assign_groups_for_cities(srows)
    for r, k in zip(sout, size_expect):
        assert r["city_size_group_4"] == size_expect[k], f"size {k} -> {r['city_size_group_4']}"


def test_industry_nonresource_q25_q75_rule_and_population_m():
    # 20 non-resource cities with second share 10,11,...,29 -> linear q25 = 14.75, q75 = 24.25
    rows = []
    for i in range(20):
        rows.append({
            "reporting_city_id": f"{300000+i}",
            "second_industry_share": float(10 + i),
            "resource_city_2013": "NOT_IN_2013_LIST",
            "pop_struct_perm_wan": 110.0 if i % 4 == 0 else (105.0 if i % 4 == 1 else 95.0),
            "pop_struct_reg_wan": 100.0,
            "pop_struct_year": "2024",
        })
    # Add resource YES cities at extremes of sec share -> still classified by non-resource q25/q75
    rows.append({"reporting_city_id": "310001", "second_industry_share": 12.0, "resource_city_2013": "YES", "pop_struct_perm_wan": 80.0, "pop_struct_reg_wan": 100.0, "pop_struct_year": "2024"})
    rows.append({"reporting_city_id": "310002", "second_industry_share": 27.0, "resource_city_2013": "YES", "pop_struct_perm_wan": 90.0, "pop_struct_reg_wan": 100.0, "pop_struct_year": "2024"})
    out, meta = assign_groups_for_cities(rows)
    cp = meta["cutpoints"]["industry"]
    assert abs(cp["q25"] - 14.75) < 1e-9 and abs(cp["q75"] - 24.25) < 1e-9
    assert cp["n_base"] == 20  # resource cities excluded from cutpoint base
    by_id = {r["reporting_city_id"]: r for r in out}
    assert by_id["310001"]["industry_structure_group"] == "服务业主导型"
    assert by_id["310002"]["industry_structure_group"] == "生产制造型"
    for r in out:
        assert r["industry_structure_group"] in {"生产制造型", "服务业主导型", "综合型"}
    # M thresholds: m = (110-100)/100 = 10.0 -> 平衡; 5% -> 平衡; -5% -> 平衡; -20% -> 外流
    assert by_id["300000"]["population_structure_group"] == "人口基本平衡型"  # M exactly 10
    assert by_id["300001"]["population_structure_group"] == "人口基本平衡型"  # M = 5
    assert by_id["310001"]["population_structure_group"] == "人口外流型"  # M = -20

    # Missing reg / missing pop_struct_year never imputed when no explicit population_m_pct
    bad_rows = [
        {"reporting_city_id": "1", "pop_struct_perm_wan": 100.0, "pop_struct_reg_wan": 0.0, "pop_struct_year": "2024"},
        {"reporting_city_id": "2", "pop_struct_perm_wan": 100.0, "pop_struct_reg_wan": 90.0, "pop_struct_year": ""},
        {"reporting_city_id": "3", "gdp_per_capita_yuan": None, "urban_income_yuan": None},
    ]
    bout, _ = assign_groups_for_cities(bad_rows)
    assert all(r["population_structure_group"] == "" for r in bout)
    assert bout[2]["economic_group"] == "" and bout[2]["income_group"] == ""


def test_v94_mapping_size_7_to_4_and_nbs_region():
    if not EXTERNAL_V94_CSV.exists():
        pytest.skip("External V94 CSV absent")
    with EXTERNAL_V94_CSV.open(encoding="utf-8-sig", newline="") as f:
        vrows = list(csv.DictReader(f))
    mrows, _ = build_master_rows_from_v94_dicts(vrows)
    assert len(mrows) == 289
    vmap = {str(r["reporting_city_id"]): r for r in vrows}
    for r in mrows:
        v = vmap[str(r["reporting_city_id"])]
        g7 = v["city_size_group_2022"]
        expected_g4 = SIZE_SEVEN_TO_FOUR.get(g7, "")
        assert (r["city_size_group_4"] or "") == (expected_g4 or "")
        assert r["region_official"] == nbs_region_for_province(r["province"])
        # Strict urban income only
        assert r["urban_income_yuan"] == (float(v["urban_income_yuan"]) if v["urban_income_yuan"] else None)


# ---------------------------------------------------------------------------
# Synthetic factpack, renderer, validator, exporters tests (CI-safe, no E: needed)
# ---------------------------------------------------------------------------

def test_synthetic_factpack_determinism_reconciliation_and_structure_reuse(synth):
    fp = synth["factpack"]
    assert fp["default_period"] == "2025-ALL"  # computed latest complete full year
    assert len(fp["available_periods"]) >= 3
    assert "2024-ALL" in fp["available_periods"]
    rec = fp["denominator_reconciliation"]
    assert rec["index_equals_l1_equals_l2"] is True
    assert rec["index_topic_ok_sum"] == synth["rec_info"]["index_ok_sum"]
    assert rec["national_overview_topic_ok_rows"] == synth["rec_info"]["national_ok"]

    # Fixed-cohort smaller than cities_with_data because one city lacks Q4 in 2022
    tr_all = fp["trend_by_window_type"]["ALL"]
    assert 0 < tr_all["cohort"]["cohort_city_count"] < 12
    assert len(tr_all["l2_year_matrix"]) == 158

    # Determinism of build and canonical hash
    fp2 = build_factpack(synth["release_dir"], synth["master_csv"], synth["taxonomy"], synth["semantic_json"])
    assert fp2["factpack_sha256"] == fp["factpack_sha256"]
    assert canonical_json_bytes(fp2) == canonical_json_bytes(fp)
    loaded = json.loads(synth["factpack_json_path"].read_text(encoding="utf-8"))
    assert factpack_sha256(loaded) == fp["factpack_sha256"]
    assert compute_factpack_sha256(loaded) == fp["factpack_sha256"]

    # compute_structure_for_scope standalone and preloaded paths reuse same function
    p = "2024-ALL"
    direct = compute_structure_for_scope(p, release_dir=synth["release_dir"], master_csv=synth["master_csv"], taxonomy_yaml=synth["taxonomy"])
    pre = fp["by_period"][p]["six_dim_structure"]
    assert direct["dimensions"] == pre["dimensions"]
    assert direct["resource_comparison"] == pre["resource_comparison"]
    s_all = compute_structure_for_scope("all", release_dir=synth["release_dir"], master_csv=synth["master_csv"], taxonomy_yaml=synth["taxonomy"])
    assert s_all["total_classified"] == rec["index_topic_ok_sum"]
    assert s_all["dimensions"] == fp["by_period"]["all"]["six_dim_structure"]["dimensions"]

    # All 158 L2 in l2_table active; retired T149 absent, T161 present
    assert len(fp["l2_table"]) == 158
    assert "T149" not in fp["l2_table"] and "T150" in fp["l2_table"] and "T161" in fp["l2_table"]


def test_synthetic_render_validate_and_exporters_all_periods(synth):
    fp = synth["factpack"]
    for p in fp["available_periods"]:
        rep = renderer.render_report(fp, p)
        val = validate.validate_report(rep, fp)
        assert val["status"] == "PASS", f"{p} failed validation: {val['problems']}"
        assert 4000 <= rep["han_char_count"] <= 5000
        # Deterministic repeat render
        rep2 = renderer.render_report(fp, p)
        assert json.dumps(rep, ensure_ascii=False, sort_keys=True) == json.dumps(rep2, ensure_ascii=False, sort_keys=True)

        for b in rep["blocks"]:
            if b["type"] == "chart":
                svg_str = svg_charts.render_svg(b["chart"])
                root_el = ET.fromstring(svg_str)
                assert root_el.tag.endswith("svg")
                assert "分母" in b["chart"]["note"]

        md = exporters.render_markdown(rep)
        assert "| --- |" in md and "分母" in md
        html_str = exporters.render_html(rep)
        assert html_str.startswith("<!DOCTYPE html>")
        assert "<svg" in html_str and "@media print" in html_str and "@page" in html_str
        assert "<script" not in html_str.lower()


def test_no_pandas_in_sys_modules_inprocess(synth, monkeypatch):
    # Remove pandas from sys.modules if some plugin imported it; verify report_v9 never imports it
    monkeypatch.delitem(sys.modules, "pandas", raising=False)
    import importlib

    for mod_name in ("renderer", "exporters", "validate", "svg_charts"):
        mod = importlib.import_module(f"national_agent.phase42.report_v9.{mod_name}")
        importlib.reload(mod)
    assert "pandas" not in sys.modules
    fp = synth["factpack"]
    rep = renderer.render_report(fp, fp["default_period"])
    val = validate.validate_report(rep, fp)
    assert val["status"] == "PASS"
    assert "pandas" not in sys.modules
    assert len(exporters.render_html(rep)) > 10000
    assert "pandas" not in sys.modules


def test_no_pandas_subprocess_blocked_heavy_packages(synth):
    fp = synth["factpack"]
    code = r"""
import sys, json, builtins, xml.etree.ElementTree as ET
sys.path.insert(0, sys.argv[1])
import builtins
_real_import = builtins.__import__
BLOCK = {'pandas', 'matplotlib', 'reportlab', 'openpyxl', 'jieba'}
def _blocked_import(name, globals=None, locals=None, fromlist=(), level=0):
    if name.split('.')[0] in BLOCK:
        raise ImportError('blocked in simulated rads-data container (no such package): ' + name)
    return _real_import(name, globals, locals, fromlist, level)
builtins.__import__ = _blocked_import
assert 'pandas' not in sys.modules
from national_agent.phase42.report_v9 import renderer, exporters, validate, factpack_builder, svg_charts
assert 'pandas' not in sys.modules
fp = json.loads(open(sys.argv[2], encoding='utf-8').read())
rep = renderer.render_report(fp, fp['default_period'])
val = validate.validate_report(rep, fp)
assert val['status'] == 'PASS', val['problems']
for b in rep['blocks']:
    if b['type'] == 'chart':
        ET.fromstring(svg_charts.render_svg(b['chart']))
assert '<svg' in exporters.render_html(rep)
assert '| --- |' in exporters.render_markdown(rep)
st = factpack_builder.compute_structure_for_scope(
    sys.argv[3], release_dir=sys.argv[4], master_csv=sys.argv[5], taxonomy_yaml=sys.argv[6]
)
assert len(st['dimensions']) == 6
assert 'pandas' not in sys.modules
print('SUBPROCESS_OK')
"""
    proc = subprocess.run(
        [
            sys.executable, "-s", "-X", "utf8", "-c", code,
            str(SRC_DIR), str(synth["factpack_json_path"]), fp["default_period"],
            str(synth["release_dir"]), str(synth["master_csv"]), str(synth["taxonomy"]),
        ],
        capture_output=True, text=True, encoding="utf-8",
        env={**os.environ, "PYTHONNOUSERSITE": "1", "PYTEST_DISABLE_PLUGIN_AUTOLOAD": "1"},
        timeout=120,
    )
    assert proc.returncode == 0, f"subprocess failed:\n{proc.stdout}\n{proc.stderr}"
    assert "SUBPROCESS_OK" in proc.stdout


def test_controlled_trace_semantic_file_rejected(synth):
    fake_controlled_name = synth["base"] / "SEMANTIC_EVIDENCE_TRACE_CONTROLLED_V1.json"
    with pytest.raises(ValueError):
        build_factpack(synth["release_dir"], synth["master_csv"], synth["taxonomy"], fake_controlled_name)

# ---------------------------------------------------------------------------
# Validator positive & negative tests (synthetic + real)
# ---------------------------------------------------------------------------

def _recompute_and_set_counts(rep: dict) -> None:
    p_texts = [b["text"] for b in rep["blocks"] if b.get("type") == "p"]
    rep["han_char_count"] = sum(len(re.findall(r"[一-鿿]", t)) for t in p_texts)
    rep["non_space_char_count"] = sum(len(re.sub(r"\s+", "", t)) for t in p_texts)


def _first_p_mutator(suffix: str):
    def fn(rep: dict) -> None:
        for b in rep["blocks"]:
            if b.get("type") == "p":
                b["text"] = b["text"] + suffix
                return
    return fn


def test_validator_positive_and_negative_synthetic(synth):
    fp = synth["factpack"]
    rep = renderer.render_report(fp, fp["default_period"])
    # Also works without factpack (pure report checks)
    assert validate.validate_report(rep)["status"] == "PASS"
    assert validate.validate_report(rep, fp)["status"] == "PASS"

    # 1. Char-count tamper (+600 Han chars)
    r1 = copy.deepcopy(rep)
    _first_p_mutator("测" * 600)(r1)
    v1 = validate.validate_report(r1, fp)
    assert v1["status"] == "FAIL"
    assert v1["checks"]["han_reported_matches"] is False and v1["checks"]["han_in_4000_5000"] is False

    # 2. Forbidden token injection
    r2 = copy.deepcopy(rep)
    _first_p_mutator(" Phase 8")(r2)
    v2 = validate.validate_report(r2, fp)
    assert v2["status"] == "FAIL" and v2["checks"]["forbidden_strings_absent"] is False

    # 2b. Additional forbidden contract tokens parametrized inline
    for tok in validate.FORBIDDEN_IN_PUBLIC_TEXT:
        r_t = copy.deepcopy(rep)
        _first_p_mutator(tok)(r_t)
        vt = validate.validate_report(r_t, fp)
        assert vt["status"] == "FAIL" and vt["checks"]["forbidden_strings_absent"] is False, tok

    # 3. Fake phrase in 「」 brackets (length <= 14 so membership guard specifically catches it)
    r3 = copy.deepcopy(rep)
    _first_p_mutator("「不存在的虚构痛点」")(r3)
    v3 = validate.validate_report(r3, fp)
    assert v3["status"] == "FAIL" and v3["checks"]["semantic_quotes_verified"] is False
    # Overlong phrase also fails
    r3b = copy.deepcopy(rep)
    _first_p_mutator("「这是一个长度明显超过十四字的虚构居民痛点表述短语」")(r3b)
    v3b = validate.validate_report(r3b, fp)
    assert v3b["status"] == "FAIL" and v3b["checks"]["semantic_quotes_verified"] is False

    # 4. Tamper stacked bar row sum
    r4 = copy.deepcopy(rep)
    for b in r4["blocks"]:
        if b.get("type") == "chart" and b["chart"]["kind"] == "stacked_barh":
            b["chart"]["series"][0]["values"][0] = b["chart"]["series"][0]["values"][0] + 5.0
            break
    v4 = validate.validate_report(r4, fp)
    assert v4["status"] == "FAIL" and v4["checks"]["stacked_barh_rows_sum_100"] is False

    # 5. Break chart note denominator
    r5 = copy.deepcopy(rep)
    for b in r5["blocks"]:
        if b.get("type") == "chart":
            b["chart"]["note"] = "简单图注"
            break
    v5 = validate.validate_report(r5, fp)
    assert v5["status"] == "FAIL" and v5["checks"]["chart_notes_denominator"] is False

    # 6. Numeric provenance: inject fake 99.99% AND update char-count fields -> still caught by reference provenance
    r6 = copy.deepcopy(rep)
    _first_p_mutator("另注占比99.99%。")(r6)
    _recompute_and_set_counts(r6)
    v6 = validate.validate_report(r6, fp)
    assert v6["status"] == "FAIL"
    assert v6["checks"]["han_in_4000_5000"] is True and v6["checks"]["han_reported_matches"] is True
    assert v6["checks"]["numeric_provenance_reference_render"] is False

    # 7. Numeric swap keeping han count unchanged (replace first decimal% with 99.99%) -> provenance catches it
    r7 = copy.deepcopy(rep)
    for b in r7["blocks"]:
        if b.get("type") == "p" and re.search(r"\d+\.\d+%", b["text"]):
            b["text"] = re.sub(r"\d+\.\d+%", "99.99%", b["text"], count=1)
            break
    _recompute_and_set_counts(r7)
    v7 = validate.validate_report(r7, fp)
    assert v7["status"] == "FAIL"
    assert v7["checks"]["han_reported_matches"] is True
    assert v7["checks"]["numeric_provenance_reference_render"] is False

    # 8. Heatmap matrix convention tamper
    r8 = copy.deepcopy(rep)
    for b in r8["blocks"]:
        if b.get("type") == "chart" and b["chart"]["kind"] == "heatmap":
            b["chart"]["extra"]["matrix"][0][0] += 1.0
            break
    v8 = validate.validate_report(r8, fp)
    assert v8["status"] == "FAIL" and v8["checks"]["heatmap_matrix_convention"] is False


# ---------------------------------------------------------------------------
# Real release integration (guarded only on external files presence)
# ---------------------------------------------------------------------------

@pytest.fixture(scope="module")
def real_pack(tmp_path_factory):
    if not (EXTERNAL_RELEASE.is_dir() and EXTERNAL_SEMANTIC_PUBLIC.is_file() and EXTERNAL_V94_CSV.is_file() and REPO_TAXONOMY.is_file()):
        pytest.skip("External local release package / public semantic evidence / V94 CSV absent")
    base = tmp_path_factory.mktemp("rads_v9_real_integration")
    with EXTERNAL_V94_CSV.open(encoding="utf-8-sig", newline="") as f:
        vrows = list(csv.DictReader(f))
    mrows, _ = build_master_rows_from_v94_dicts(vrows)
    mcsv = _write_master_csv(mrows, base / "CITY_PROFILE_289_SIX_DIM_MASTER_V1_TEST_ONLY.csv")
    fp = build_factpack(
        EXTERNAL_RELEASE, mcsv, REPO_TAXONOMY, EXTERNAL_SEMANTIC_PUBLIC,
        city_master_version="CITY_PROFILE_289_V94_TEST_ONLY_DERIVED",
    )
    return {"base": base, "master_csv": mcsv, "factpack": fp}


def test_real_denominator_taxonomy_periods_and_structure(real_pack):
    fp = real_pack["factpack"]
    rec = fp["denominator_reconciliation"]
    assert rec["index_topic_ok_sum"] == 4_265_715
    assert rec["l1_messages_sum"] == 4_265_715
    assert rec["l2_messages_sum"] == 4_265_715
    assert rec["city_parquet_topic_ok_sum"] == 4_288_116
    assert rec["national_overview_topic_ok_rows"] == 4_509_311
    assert rec["difference_city_parquet_minus_index_topic_ok"] == 22_401
    assert rec["difference_national_minus_city_parquet_topic_ok"] == 221_195
    assert rec["index_equals_l1_equals_l2"] is True
    assert rec["index_vs_l1_mismatch_city_quarter_cells"] == 0
    assert rec["l1_vs_l2_mismatch_city_quarter_cells"] == 0

    assert fp["default_period"] == "2025-ALL"
    for p in ("2025-ALL", "2025-H1", "2024-ALL", "2024-H1"):
        assert p in fp["available_periods"]
    assert "2026-ALL" not in fp["available_periods"]  # 2026 Q3/Q4 only tiny 1-city tail rows -> not complete full year
    assert "2026-H1" in fp["available_periods"]

    assert len(fp["l2_table"]) == 158 and len(fp["l1_order"]) == 18
    assert "T149" not in fp["l2_table"] and "T161" in fp["l2_table"]
    ov = fp["by_period"]["2025-ALL"]["overview"]
    assert ov["total_classified"] == 317_947
    top3_overall_ids = [r["l2_id"] for r in ov["top_l2_overall"]]
    assert top3_overall_ids == ["T110", "T092", "T077"]
    assert [r["count"] for r in ov["top_l2_overall"]] == [16461, 13656, 10433]
    for r in ov["top_l2_overall"]:
        assert r["l2_name"] == fp["l2_table"][r["l2_id"]]["l2_name"]

    six = fp["by_period"]["2025-ALL"]["six_dim_structure"]
    dims_by_key = {d["key"]: d for d in six["dimensions"]}
    assert dims_by_key["city_size"]["sample_cities"] == 239 and dims_by_key["city_size"]["missing_cities"] == 50
    assert dims_by_key["population"]["sample_cities"] == 44 and dims_by_key["population"]["missing_cities"] == 245
    assert dims_by_key["population"]["year_distribution"]  # non-empty year counts
    assert dims_by_key["economic"]["gdp_basis_city_counts"].get("official_published", 0) > 0
    assert dims_by_key["economic"]["gdp_basis_city_counts"].get("derived_same_year_official", 0) > 0
    rc = six["resource_comparison"]
    assert rc["resource_group"]["cities"] == 107 and rc["non_resource_group"]["cities"] == 182
    assert "资源型" in rc["resource_group"]["label"] and "NOT_IN_2013_LIST" not in rc["non_resource_group"]["label"]
    assert len(rc["focus_l1"]) >= 3

    # compute_structure_for_scope standalone reproduces precomputed per-period and 'all' structures
    for p in ("2024-ALL", "all"):
        direct = compute_structure_for_scope(p, release_dir=EXTERNAL_RELEASE, master_csv=real_pack["master_csv"], taxonomy_yaml=REPO_TAXONOMY)
        pre = fp["by_period"][p]["six_dim_structure"]
        assert direct["dimensions"] == pre["dimensions"]
        assert direct["resource_comparison"]["resource_group"]["l1_shares_pooled_pct"] == pre["resource_comparison"]["resource_group"]["l1_shares_pooled_pct"]
    s_all = compute_structure_for_scope("all", release_dir=EXTERNAL_RELEASE, master_csv=real_pack["master_csv"], taxonomy_yaml=REPO_TAXONOMY)
    assert s_all["total_classified"] == 4_265_715


def test_real_render_validate_all_available_periods_and_svg(real_pack):
    fp = real_pack["factpack"]
    assert len(fp["available_periods"]) >= 5
    han_by_period = {}
    for p in fp["available_periods"]:
        rep = renderer.render_report(fp, p)
        val = validate.validate_report(rep, fp)
        assert val["status"] == "PASS", f"{p}: {val['problems']}"
        assert 4000 <= rep["han_char_count"] <= 5000
        han_by_period[p] = rep["han_char_count"]
        assert rep["paid_api_used"] is False
        charts = [b["chart"] for b in rep["blocks"] if b["type"] == "chart"]
        assert len(charts) >= 11
        for c in charts:
            ET.fromstring(svg_charts.render_svg(c))

    # Explicit named periods (default + another ALL + H1)
    for p in ("2025-ALL", "2024-ALL", "2025-H1"):
        assert p in han_by_period and 4000 <= han_by_period[p] <= 5000

    # Full exports on default + 2 other periods
    for p in (fp["default_period"], "2024-ALL", "2025-H1"):
        rep = renderer.render_report(fp, p)
        md = exporters.render_markdown(rep)
        ht = exporters.render_html(rep)
        assert len(md) > 15000 and "| --- |" in md and "分母" in md
        assert ht.startswith("<!DOCTYPE html>") and ht.count("<svg") >= 11 and "<script" not in ht.lower()
        assert "@media print" in ht and "@page" in ht
        # No controlled trace excerpts in report JSON
        assert "excerpt_masked" not in json.dumps(rep, ensure_ascii=False)


def test_real_factpack_reproducible_sha_and_report(real_pack):
    fp = real_pack["factpack"]
    assert compute_factpack_sha256(fp) == fp["factpack_sha256"]
    fp2 = build_factpack(
        EXTERNAL_RELEASE, real_pack["master_csv"], REPO_TAXONOMY, EXTERNAL_SEMANTIC_PUBLIC,
        city_master_version="CITY_PROFILE_289_V94_TEST_ONLY_DERIVED",
    )
    assert fp2["factpack_sha256"] == fp["factpack_sha256"]
    r1 = renderer.render_report(fp, fp["default_period"])
    r2 = renderer.render_report(fp2, fp["default_period"])
    assert json.dumps(r1, ensure_ascii=False, sort_keys=True) == json.dumps(r2, ensure_ascii=False, sort_keys=True)
    assert validate.validate_report(r1, fp)["status"] == "PASS"


def test_real_validator_negative_cases(real_pack):
    fp = real_pack["factpack"]
    rep = renderer.render_report(fp, fp["default_period"])
    assert validate.validate_report(rep, fp)["status"] == "PASS"

    r_char = copy.deepcopy(rep)
    _first_p_mutator("测" * 600)(r_char)
    assert validate.validate_report(r_char, fp)["status"] == "FAIL"

    r_forb = copy.deepcopy(rep)
    _first_p_mutator("Phase 8")(r_forb)
    vf = validate.validate_report(r_forb, fp)
    assert vf["status"] == "FAIL" and vf["checks"]["forbidden_strings_absent"] is False

    r_q = copy.deepcopy(rep)
    _first_p_mutator("「不存在的虚构痛点」")(r_q)
    vq = validate.validate_report(r_q, fp)
    assert vq["status"] == "FAIL" and vq["checks"]["semantic_quotes_verified"] is False

    r_st = copy.deepcopy(rep)
    for b in r_st["blocks"]:
        if b.get("type") == "chart" and b["chart"]["kind"] == "stacked_barh":
            b["chart"]["series"][1]["values"][2] += 3.0
            break
    vs = validate.validate_report(r_st, fp)
    assert vs["status"] == "FAIL" and vs["checks"]["stacked_barh_rows_sum_100"] is False

    r_n = copy.deepcopy(rep)
    for b in r_n["blocks"]:
        if b.get("type") == "chart":
            b["chart"]["note"] = ""
            break
    vn = validate.validate_report(r_n, fp)
    assert vn["status"] == "FAIL" and vn["checks"]["chart_notes_denominator"] is False

    r_num = copy.deepcopy(rep)
    _first_p_mutator("占比99.99%。")(r_num)
    _recompute_and_set_counts(r_num)
    vnum = validate.validate_report(r_num, fp)
    assert vnum["status"] == "FAIL" and vnum["checks"]["numeric_provenance_reference_render"] is False


def test_phase91_report_quality_positive_and_negative(synth):
    """Phase 9.1 quality closure: zero phrase repetition, no internal field names, identity labels, positive+negative."""
    import re as _re
    from collections import Counter as _Counter

    fp = synth["factpack"]
    for p in fp["available_periods"]:
        rep = renderer.render_report(fp, p)
        val = validate.validate_report(rep, fp)
        assert val["status"] == "PASS", (p, val["problems"])
        assert 4000 <= rep["han_char_count"] <= 5000
        p_texts = [b["text"] for b in rep["blocks"] if b.get("type") == "p"]
        n_texts = [b["text"] for b in rep["blocks"] if b.get("type") == "note"]
        all_p = "\n".join(p_texts)
        qc = _Counter(_re.findall(r"「([^」]+)」", all_p))
        assert all(c <= 1 for c in qc.values()), (p, qc.most_common(3))
        all_vis = all_p + "\n" + "\n".join(n_texts)
        assert "topic_ok_rows" not in all_vis and "extra.cutpoints" not in all_vis
        assert "（差-" not in all_vis
        assert "统计可用记录" in all_vis

    # Negative: tampering numeric tokens or factpack hash must fail validate_report
    rep_bad = copy.deepcopy(renderer.render_report(fp, fp["default_period"]))
    p_idx = next(i for i, b in enumerate(rep_bad["blocks"]) if b.get("type") == "p")
    m_num = _re.search(r"\d{3,}", rep_bad["blocks"][p_idx]["text"])
    assert m_num is not None
    orig_s = rep_bad["blocks"][p_idx]["text"]
    rep_bad["blocks"][p_idx]["text"] = orig_s[:m_num.start()] + str(int(m_num.group(0)) + 12345) + orig_s[m_num.end():]
    assert validate.validate_report(rep_bad, fp)["status"] == "FAIL"

    rep_hash_bad = copy.deepcopy(renderer.render_report(fp, fp["default_period"]))
    rep_hash_bad["factpack_sha256"] = "0" * 64
    assert validate.validate_report(rep_hash_bad, fp)["status"] == "FAIL"
