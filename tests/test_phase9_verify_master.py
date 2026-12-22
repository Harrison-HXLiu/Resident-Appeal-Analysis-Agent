from __future__ import annotations

import csv
import sys
from pathlib import Path

import pytest

REPO = Path(__file__).resolve().parents[1]
CP_DIR = REPO / "research" / "phase90" / "city_profile"
if str(CP_DIR) not in sys.path:
    sys.path.insert(0, str(CP_DIR))

from verify_master import verify_master_rows  # noqa: E402

import os
MASTER_PATH = Path(os.environ.get("RADS_MASTER_CSV_FOR_TEST", str(REPO.parent / "02_city_profile" / "final_master" / "CITY_PROFILE_289_SIX_DIM_MASTER_V1.csv")))


def _minimal_valid_rows(n: int = 10) -> list[dict]:
    out = []
    for i in range(n):
        out.append({
            "reporting_city_id": f"{370000 + i:06d}", "city_name": f"测试{i}", "province": "山东省",
            "region_official": ["东部", "中部", "西部", "东北"][i % 4],
            "city_size_pop_wan": str(100 + i * 50), "city_size_group_4": "超大及特大城市" if 100 + i * 50 >= 500 else "大城市",
            "city_size_group_2022": ("特大城市" if 100 + i * 50 >= 500 else ("Ⅰ型大城市" if 100 + i * 50 >= 300 else "Ⅱ型大城市")),
            "city_size_caliber": "2022代理", "gdp_per_capita_yuan": "80000", "gdp_per_capita_year": "2024",
            "gdp_per_capita_basis": "official_published", "economic_group": "中经济发展水平",
            "urban_income_yuan": "50000", "urban_income_year": "2024", "income_group": "中收入水平城市",
            "second_industry_share": "40.0", "first_industry_share": "10.0", "third_industry_share": "50.0",
            "industry_share_year": "2024", "industry_structure_group": "综合型",
            "population_m_pct": "10.0", "pop_struct_perm_wan": "110.0", "pop_struct_reg_wan": "100.0", "pop_struct_year": "2024",
            "population_structure_group": "人口基本平衡型", "resource_city_2013": "NOT_IN_2013_LIST", "resource_city_label": "否（未列入2013名单）",
        })
    return out


def test_synthetic_positive_and_negative_rules():
    rows = _minimal_valid_rows(10)
    res = verify_master_rows(rows, expected_cities=10)
    assert res["status"] == "READY", res["failed_checks"]

    bad = [dict(r) for r in rows]
    bad[0]["population_m_pct"] = "25.0"  # wrong M arithmetic
    assert verify_master_rows(bad, expected_cities=10)["status"] == "FAIL"

    bad2 = [dict(r) for r in rows]
    bad2[1]["gdp_per_capita_year"] = ""  # missing year on non-null value
    assert "nonnull_values_have_year_or_caliber" in verify_master_rows(bad2, expected_cities=10)["failed_checks"]

    bad3 = [dict(r) for r in rows]
    bad3[2]["city_size_pop_wan"] = "20"  # below 50 -> should be 小城市, group still 大城市
    assert "city_size_group4_thresholds" in verify_master_rows(bad3, expected_cities=10)["failed_checks"]

    bad4 = [dict(r) for r in rows]
    bad4[3]["industry_structure_group"] = ""  # group missing while value present
    assert "group_present_iff_value_present" in verify_master_rows(bad4, expected_cities=10)["failed_checks"]


@pytest.mark.skipif(not MASTER_PATH.is_file(), reason="final master not generated yet")
def test_real_generated_master_passes_all_rules():
    with MASTER_PATH.open(encoding="utf-8-sig", newline="") as f:
        rows = list(csv.DictReader(f))
    res = verify_master_rows(rows)
    assert res["status"] == "READY", [(c["check_id"], c["failure_samples"]) for c in res["checks"] if not c["pass"]]
