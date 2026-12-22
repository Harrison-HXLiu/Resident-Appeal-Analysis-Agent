from __future__ import annotations

import os
from pathlib import Path

import polars as pl
import pytest

from national_agent.phase42.geo import (
    MACRO_REGION_BY_PROVINCE,
    macro_region_from_province,
    normalize_macro_region_frame,
)


def test_nbs_province_mapping_counts():
    assert len(MACRO_REGION_BY_PROVINCE) == 31
    counts = {r: list(MACRO_REGION_BY_PROVINCE.values()).count(r) for r in ("东部", "中部", "西部", "东北")}
    assert counts == {"东部": 10, "中部": 6, "西部": 12, "东北": 3}
    # Previously corrupted cases (58 cities in production release)
    assert macro_region_from_province("山西省") == "中部"
    assert macro_region_from_province("安徽省") == "中部"
    assert macro_region_from_province("江西省") == "中部"
    assert macro_region_from_province("广西壮族自治区") == "西部"
    assert macro_region_from_province("内蒙古自治区") == "西部"
    assert macro_region_from_province("不存在的省") == "未知"
    assert macro_region_from_province(None) == "未知"


def test_normalize_frame_by_province_and_by_city_id():
    df = pl.DataFrame({
        "reporting_city_id": ["110000", "140100", "450100", "230100"],
        "reporting_province": ["北京市", "山西省", "广西壮族自治区", "黑龙江省"],
        "reporting_macro_region": ["东部", "东部", "东部", "东北"],
        "n": [10, 20, 30, 40],
    })
    out = normalize_macro_region_frame(df)
    assert out["reporting_macro_region"].to_list() == ["东部", "中部", "西部", "东北"]
    assert out["n"].to_list() == [10, 20, 30, 40]
    out2 = normalize_macro_region_frame(df.drop("reporting_province"))
    assert out2["reporting_macro_region"].to_list() == ["东部", "中部", "西部", "东北"]
    assert set(out2.columns) == set(df.drop("reporting_province").columns)
    # unknown province must become 未知, not a fabricated region
    bad = normalize_macro_region_frame(pl.DataFrame({"reporting_province": ["未知省"], "reporting_macro_region": ["东部"]}))
    assert bad["reporting_macro_region"].to_list() == ["未知"]


def test_real_release_city_parquet_matches_v94_region_official():
    default_pkg = Path("E:/居民政治诉求分析AGENT/02_ACTIVE/phase82_delivery_integration/11_tencent/phase83_pkg")
    default_v94 = Path("E:/居民政治诉求分析AGENT/02_ACTIVE/phase83_taxonomy_update/05_deploy/city_profile/CITY_PROFILE_289_WITH_METRICS_V94.csv")
    pkg = Path(os.environ.get("RADS_TEST_PHASE83_PKG", str(default_pkg)))
    v94_path = Path(os.environ.get("RADS_TEST_V94_CSV", str(default_v94)))
    if not (pkg / "statistics" / "city.parquet").exists() or not v94_path.exists():
        pytest.skip("local release/V94 reference files not present on this machine")
    raw = pl.read_parquet(pkg / "statistics" / "city.parquet")
    fixed = normalize_macro_region_frame(raw)
    assert fixed.height == 289
    raw_bad = sum(1 for r in raw.to_dicts() if r["reporting_macro_region"] != MACRO_REGION_BY_PROVINCE.get(r["reporting_province"]))
    assert raw_bad == 58  # proves test actually exercises corrupted input
    dist = {r: fixed.filter(pl.col("reporting_macro_region") == r).height for r in ("东部", "中部", "西部", "东北")}
    assert dist == {"东部": 80, "中部": 66, "西部": 116, "东北": 27}
    v94 = pl.read_csv(v94_path, columns=["reporting_city_id", "region_official"])
    v94 = v94.with_columns(pl.col("reporting_city_id").cast(pl.Utf8))
    joined = fixed.select(["reporting_city_id", "reporting_macro_region"]).join(v94, on="reporting_city_id", how="inner")
    assert joined.height == 289
    assert (joined["reporting_macro_region"] == joined["region_official"]).all()
