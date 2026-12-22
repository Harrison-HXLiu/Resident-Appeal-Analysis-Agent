"""Build deterministic administrative lookup JSON for People.cn board mapping.

Inputs are public administrative references already in the repository/release package:
- release ``statistics/city.parquet`` (289 report cities and reporting_city_id)
- repo ``frontend/public/map/china_provinces.json`` and ``china_cities.geojson`` (adcode/name/level/parent)

Output contains only public administrative codes and names (no resident data).
"""
from __future__ import annotations

import argparse
import json
from pathlib import Path

import pyarrow.parquet as pq


MUNICIPALITIES = {"北京市", "天津市", "上海市", "重庆市"}


def _strip_shi(name: str) -> str:
    return name[:-1] if name and name.endswith("市") else name


def build(city_parquet: Path, provinces_json: Path, cities_geojson: Path) -> dict:
    cities = pq.read_table(city_parquet).to_pylist()
    prov_raw = json.loads(provinces_json.read_text(encoding="utf-8"))
    city_raw = json.loads(cities_geojson.read_text(encoding="utf-8"))

    provinces = []
    for f in prov_raw["features"]:
        p = f["properties"]
        if p.get("level") == "province":
            provinces.append({"adcode": str(p["adcode"]), "name": p["name"]})
    prov_by_code = {p["adcode"]: p["name"] for p in provinces}
    assert len(provinces) >= 31, f"unexpected province count {len(provinces)}"

    prefectures = []
    for f in city_raw["features"]:
        p = f["properties"]
        if p.get("level") != "city":
            continue
        parent_code = str(p.get("parent") or "")
        if parent_code[:2] != str(p["adcode"])[:2]:
            continue
        prefectures.append({
            "adcode": str(p["adcode"]),
            "name": p["name"],
            "province_adcode": parent_code,
        })
    # Municipalities act as their own prefecture with province-level reporting_city_id.
    for p in provinces:
        if p["name"] in MUNICIPALITIES:
            prefectures.append({"adcode": p["adcode"], "name": p["name"], "province_adcode": p["adcode"]})

    districts = []
    for f in city_raw["features"]:
        p = f["properties"]
        if p.get("level") == "district":
            districts.append({
                "adcode": str(p["adcode"]),
                "name": p["name"],
                "parent_adcode": str(p.get("parent") or ""),
            })

    report_city_to_pref = {}
    unmatched = []
    multi = []
    for c in cities:
        name = c["reporting_city_name"]
        prov_name = c["reporting_province"]
        prov_codes = [p["adcode"] for p in provinces if p["name"] == prov_name]
        if not prov_codes:
            unmatched.append((name, prov_name, "province_not_found"))
            continue
        pc = prov_codes[0]
        cands = [
            pf for pf in prefectures
            if pf["province_adcode"] == pc and pf["name"] in (name, _strip_shi(name))
        ]
        # also accept geojson prefecture name with 市 suffix stripped when city.parquet has 市
        if len(cands) != 1:
            cands = [
                pf for pf in prefectures
                if pf["province_adcode"] == pc and _strip_shi(pf["name"]) == _strip_shi(name)
            ]
        if not cands:
            unmatched.append((name, prov_name, "prefecture_not_found"))
        elif len(cands) > 1:
            multi.append((name, prov_name, [x["adcode"] for x in cands]))
        else:
            report_city_to_pref[c["reporting_city_id"]] = {
                "reporting_city_name": name,
                "reporting_province": prov_name,
                "prefecture_adcode": cands[0]["adcode"],
            }
    assert not unmatched, f"unmatched report cities: {unmatched}"
    assert not multi, f"ambiguous report cities: {multi}"
    assert len(report_city_to_pref) == 289, f"expected 289 report cities, got {len(report_city_to_pref)}"

    return {
        "schema": "rads-phase9-admin-lookup-v1",
        "provenance": {
            "report_cities": str(city_parquet),
            "provinces": str(provinces_json),
            "prefectures_and_districts": str(cities_geojson),
            "adcode_source_note": "GeoJSON adcode / report-city reporting_city_id; public administrative codes only",
        },
        "provinces": provinces,
        "prefectures": prefectures,
        "districts": districts,
        "report_cities_by_id": {
            r["reporting_city_id"]: {
                "reporting_city_id": r["reporting_city_id"],
                "reporting_city_name": r["reporting_city_name"],
                "reporting_province": r["reporting_province"],
                "reporting_macro_region": r["reporting_macro_region"],
            }
            for r in cities
        },
        "report_city_id_by_prefecture_adcode": {
            v["prefecture_adcode"]: k
            for k, v in report_city_to_pref.items()
        },
    }


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--city-parquet", type=Path, required=True)
    ap.add_argument("--provinces", type=Path, required=True)
    ap.add_argument("--cities-geojson", type=Path, required=True)
    ap.add_argument("--out", type=Path, required=True)
    args = ap.parse_args()
    data = build(args.city_parquet, args.provinces, args.cities_geojson)
    args.out.parent.mkdir(parents=True, exist_ok=True)
    args.out.write_text(json.dumps(data, ensure_ascii=False, separators=(",", ":")), encoding="utf-8")
    print(json.dumps({
        "out": str(args.out),
        "provinces": len(data["provinces"]),
        "prefectures": len(data["prefectures"]),
        "districts": len(data["districts"]),
        "report_cities_mapped": len(data["report_city_id_by_prefecture_adcode"]),
    }, ensure_ascii=False))


if __name__ == "__main__":
    main()
