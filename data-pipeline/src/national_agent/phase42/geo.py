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

MACRO_REGION_BY_REGION = {
    "华北": "东部",
    "华东": "东部",
    "华南": "东部",
    "华中": "中部",
    "西南": "西部",
    "西北": "西部",
    "东北": "东北",
}


def province_from_code(code: str | None) -> str | None:
    if not code or len(code) < 2:
        return None
    return PROVINCE_BY_PREFIX.get(code[:2])


def region_from_province(province: str | None) -> str:
    if not province:
        return UNKNOWN_REGION
    return REGION_BY_PROVINCE.get(province, UNKNOWN_REGION)


def macro_region_from_region(region: str | None) -> str:
    if not region:
        return UNKNOWN_REGION
    return MACRO_REGION_BY_REGION.get(region, UNKNOWN_REGION)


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
                macro_region=macro_region_from_region(final_region),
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
