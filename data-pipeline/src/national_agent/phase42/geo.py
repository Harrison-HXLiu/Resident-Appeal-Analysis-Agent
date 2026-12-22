"""Reporting-city geography for the Phase 4.2 products.

Only verified ``reporting_city_id`` values are used for maps and city briefs.
Source codes that cannot be attributed are isolated in the ``UNKNOWN`` bucket and
are never guessed from a name.

Province and region are derived from the GB/T 2260 two-digit prefix of the
official city code. The derivation is validated against the province/region
values already present in the frozen index; any disagreement is reported rather
than silently overwritten.
"""
from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path

import pyarrow.parquet as pq

UNKNOWN_CITY = "UNKNOWN"
UNKNOWN_REGION = "未知"

PROVINCE_BY_PREFIX = {
    "11": "北京市",
    "12": "天津市",
    "13": "河北省",
    "14": "山西省",
    "15": "内蒙古自治区",
    "21": "辽宁省",
    "22": "吉林省",
    "23": "黑龙江省",
    "31": "上海市",
    "32": "江苏省",
    "33": "浙江省",
    "34": "安徽省",
    "35": "福建省",
    "36": "江西省",
    "37": "山东省",
    "41": "河南省",
    "42": "湖北省",
    "43": "湖南省",
    "44": "广东省",
    "45": "广西壮族自治区",
    "46": "海南省",
    "50": "重庆市",
    "51": "四川省",
    "52": "贵州省",
    "53": "云南省",
    "54": "西藏自治区",
    "61": "陕西省",
    "62": "甘肃省",
    "63": "青海省",
    "64": "宁夏回族自治区",
    "65": "新疆维吾尔自治区",
    "71": "台湾省",
    "81": "香港特别行政区",
    "82": "澳门特别行政区",
}

REGION_BY_PROVINCE = {
    "北京市": "华北",
    "天津市": "华北",
    "河北省": "华北",
    "山西省": "华北",
    "内蒙古自治区": "华北",
    "辽宁省": "东北",
    "吉林省": "东北",
    "黑龙江省": "东北",
    "上海市": "华东",
    "江苏省": "华东",
    "浙江省": "华东",
    "安徽省": "华东",
    "福建省": "华东",
    "江西省": "华东",
    "山东省": "华东",
    "台湾省": "华东",
    "河南省": "华中",
    "湖北省": "华中",
    "湖南省": "华中",
    "广东省": "华南",
    "广西壮族自治区": "华南",
    "海南省": "华南",
    "香港特别行政区": "华南",
    "澳门特别行政区": "华南",
    "重庆市": "西南",
    "四川省": "西南",
    "贵州省": "西南",
    "云南省": "西南",
    "西藏自治区": "西南",
    "陕西省": "西北",
    "甘肃省": "西北",
    "青海省": "西北",
    "宁夏回族自治区": "西北",
    "新疆维吾尔自治区": "西北",
}

MACRO_REGION_BY_PROVINCE = {
    "北京市": "东部",
    "天津市": "东部",
    "河北省": "东部",
    "上海市": "东部",
    "江苏省": "东部",
    "浙江省": "东部",
    "福建省": "东部",
    "山东省": "东部",
    "广东省": "东部",
    "海南省": "东部",
    "山西省": "中部",
    "安徽省": "中部",
    "江西省": "中部",
    "河南省": "中部",
    "湖北省": "中部",
    "湖南省": "中部",
    "内蒙古自治区": "西部",
    "广西壮族自治区": "西部",
    "重庆市": "西部",
    "四川省": "西部",
    "贵州省": "西部",
    "云南省": "西部",
    "西藏自治区": "西部",
    "陕西省": "西部",
    "甘肃省": "西部",
    "青海省": "西部",
    "宁夏回族自治区": "西部",
    "新疆维吾尔自治区": "西部",
    "辽宁省": "东北",
    "吉林省": "东北",
    "黑龙江省": "东北",
}


def macro_region_from_province(province: str | None) -> str:
    """国家统计局四大地区：必须按省级行政区划分，不能从华东/华北六分区硬转。"""
    if not province:
        return UNKNOWN_REGION
    return MACRO_REGION_BY_PROVINCE.get(str(province).strip(), UNKNOWN_REGION)


def normalize_macro_region_frame(df):
    """Recompute ``reporting_macro_region`` from province on any loaded product table.

    Legacy release parquet files baked in an incorrect six-region -> four-region
    mapping (58/289 cities misclassified). Normalizing in memory at load time makes
    existing releases serve NBS-correct regions without rewriting large parquets.
    """
    if "reporting_macro_region" not in df.columns:
        return df
    import polars as pl

    if "reporting_province" in df.columns:
        prov_expr = pl.col("reporting_province")
    elif "reporting_city_id" in df.columns:
        prefix_map = dict(PROVINCE_BY_PREFIX)
        # derive province via small join on 2-digit prefix
        prov_lookup = pl.DataFrame({"_prov_prefix": list(prefix_map.keys()), "_prov_name": list(prefix_map.values())})
        out = df.with_columns(pl.col("reporting_city_id").cast(pl.Utf8).str.slice(0, 2).alias("_prov_prefix")).join(prov_lookup, on="_prov_prefix", how="left")
        out = out.drop("_prov_prefix").rename({"_prov_name": "_resolved_province"})
        out = out.with_columns(pl.coalesce(["_resolved_province"]).alias("_prov_for_macro"))
        macro_lookup = pl.DataFrame({"_prov_for_macro": list(MACRO_REGION_BY_PROVINCE.keys()), "_macro_fixed": list(MACRO_REGION_BY_PROVINCE.values())})
        out = out.join(macro_lookup, on="_prov_for_macro", how="left").with_columns(
            pl.col("_macro_fixed").fill_null(UNKNOWN_REGION).alias("reporting_macro_region")
        ).drop(["_resolved_province", "_prov_for_macro", "_macro_fixed"])
        return out
    else:
        return df
    macro_lookup = pl.DataFrame({"_prov_for_macro": list(MACRO_REGION_BY_PROVINCE.keys()), "_macro_fixed": list(MACRO_REGION_BY_PROVINCE.values())})
    return df.with_columns(prov_expr.alias("_prov_for_macro")).join(macro_lookup, on="_prov_for_macro", how="left").with_columns(
        pl.col("_macro_fixed").fill_null(UNKNOWN_REGION).alias("reporting_macro_region")
    ).drop(["_prov_for_macro", "_macro_fixed"])


def province_from_code(code: str | None) -> str | None:
    if not code or len(code) < 2:
        return None
    return PROVINCE_BY_PREFIX.get(code[:2])


def region_from_province(province: str | None) -> str:
    if not province:
        return UNKNOWN_REGION
    return REGION_BY_PROVINCE.get(province, UNKNOWN_REGION)


def macro_region_from_region(region: str | None) -> str:
    """Legacy six-region helper; ambiguous for 华北/华东/华南 — do not use for reporting."""
    if not region:
        return UNKNOWN_REGION
    legacy = {"东北": "东北"}
    if region in legacy:
        return legacy[region]
    return UNKNOWN_REGION


@dataclass(frozen=True)
class CityRecord:
    reporting_city_id: str
    city_name: str
    province: str
    region: str
    macro_region: str
    map_feature_code: str
    mapping_status: str


class ReportingCityIndex:
    """Verified source-code -> reporting-city mapping plus derived geography."""

    def __init__(self, source_map_path: Path, reporting_index_path: Path) -> None:
        src = pq.read_table(source_map_path).to_pydict()
        idx = pq.read_table(reporting_index_path).to_pydict()

        self._source_to_reporting: dict[str, str] = {}
        self._source_status: dict[str, str] = {}
        for code, rid, status in zip(
            src["source_city_code"], src["reporting_city_id"], src["mapping_status"]
        ):
            self._source_to_reporting[str(code)] = str(rid)
            self._source_status[str(code)] = str(status)

        self._records: dict[str, CityRecord] = {}
        self.derivation_conflicts: list[dict] = []
        self.derived_province_fills: list[dict] = []

        for rid, name, province, region, feature, status in zip(
            idx["reporting_city_id"],
            idx["city_name"],
            idx["province"],
            idx["region"],
            idx["map_feature_code"],
            idx["mapping_status"],
        ):
            rid = str(rid)
            derived_province = province_from_code(rid)
            if derived_province is None:
                derived_province = str(province)
            if str(province) in ("unknown", "未知", "", "None") or province is None:
                self.derived_province_fills.append(
                    {"reporting_city_id": rid, "city_name": name, "was": province, "now": derived_province}
                )
            elif derived_province != str(province):
                self.derivation_conflicts.append(
                    {
                        "reporting_city_id": rid,
                        "city_name": name,
                        "index_province": province,
                        "derived_province": derived_province,
                    }
                )
            final_province = derived_province
            final_region = region_from_province(final_province)
            if str(region) not in ("未知", "unknown", "", "None") and final_region != str(region):
                self.derivation_conflicts.append(
                    {
                        "reporting_city_id": rid,
                        "city_name": name,
                        "index_region": region,
                        "derived_region": final_region,
                    }
                )
            self._records[rid] = CityRecord(
                reporting_city_id=rid,
                city_name=str(name),
                province=final_province,
                region=final_region,
                macro_region=macro_region_from_province(final_province),
                map_feature_code=str(feature),
                mapping_status=str(status),
            )

    @property
    def source_codes(self) -> list[str]:
        return sorted(self._source_to_reporting)

    @property
    def reporting_ids(self) -> list[str]:
        return sorted(self._records)

    def map_source_code(self, code: str | None) -> str:
        if code is None:
            return UNKNOWN_CITY
        return self._source_to_reporting.get(str(code), UNKNOWN_CITY)

    def source_status(self, code: str | None) -> str:
        if code is None:
            return "unknown"
        return self._source_status.get(str(code), "unmapped")

    def record(self, reporting_city_id: str) -> CityRecord | None:
        return self._records.get(str(reporting_city_id))

    def summary(self) -> dict:
        return {
            "source_codes": len(self._source_to_reporting),
            "reporting_cities": len(self._records),
            "merged_county_sources": sorted(
                c for c, s in self._source_status.items() if s == "merged_county"
            ),
            "province_derivation_fills": self.derived_province_fills,
            "province_derivation_fill_count": len(self.derived_province_fills),
            "derivation_conflicts": self.derivation_conflicts,
            "derivation_conflict_count": len(self.derivation_conflicts),
            "regions": sorted({r.region for r in self._records.values()}),
        }
