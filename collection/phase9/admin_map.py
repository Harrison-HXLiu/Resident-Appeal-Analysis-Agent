"""Board-administration mapping from verified breadcrumb / pForumNames / lookup dict.

Mappings use only verified province/prefecture names from public board metadata and
official city_lookup.json (derived from release city.parquet and GeoAtlas adcodes).
Missing districts/cities remain None. Ministry boards map to MINISTRY_BOARD_NO_CITY.
"""
from __future__ import annotations

import json
import os
from pathlib import Path
from typing import Any

REPO_ROOT = Path(__file__).resolve().parents[2]
MUNICIPALITIES = {"北京市", "天津市", "上海市", "重庆市"}


class BoardAdminMapper:
    def __init__(self, lookup_path: Path | None = None):
        p = lookup_path or Path(os.getenv("RADS_P9_ADMIN_LOOKUP") or (REPO_ROOT / "configs" / "collection_phase9" / "city_lookup.json"))
        data = json.loads(Path(p).read_text(encoding="utf-8"))
        self.prov_by_name = {x["name"]: x["adcode"] for x in data["provinces"]}
        for x in data["provinces"]:
            short = x["name"]
            for suf in ("壮族自治区", "回族自治区", "维吾尔自治区", "自治区", "省"):
                if short.endswith(suf):
                    short = short[: -len(suf)]
                    break
            self.prov_by_name.setdefault(short, x["adcode"])
        self.prov_name_by_code = {x["adcode"]: x["name"] for x in data["provinces"]}
        self.prefectures = data["prefectures"]
        self.report_cities = data["report_cities_by_id"]
        self.pref_to_report = data["report_city_id_by_prefecture_adcode"]
        self.pref_by_prov_and_name: dict[tuple[str, str], list[dict]] = {}
        for pf in self.prefectures:
            for key_name in {pf["name"], self._strip_shi(pf["name"])}:
                self.pref_by_prov_and_name.setdefault((pf["province_adcode"], key_name), []).append(pf)

    @staticmethod
    def _strip_shi(name: str) -> str:
        return name[:-1] if name.endswith("市") else name

    def _match_pref(self, name: str, prov_code: str) -> dict | None:
        cands = self.pref_by_prov_and_name.get((prov_code, name), [])
        if not cands:
            cands = self.pref_by_prov_and_name.get((prov_code, self._strip_shi(name)), [])
        uniq = {c["adcode"]: c for c in cands}
        return next(iter(uniq.values())) if len(uniq) == 1 else None

    def resolve(self, path_names: list[str] | None = None, forum_name: str | None = None,
                p_forum_names: list[str] | None = None, has_child: int | bool = 0,
                crumb_text: str | None = None) -> dict[str, Any]:
        crumb_parts: list[str] = []
        is_ministry = False
        if crumb_text:
            raw = str(crumb_text).replace("当前位置：", "").strip()
            is_ministry = raw.startswith("部委领导")
            parts = [p.strip() for p in raw.split(">") if p.strip()]
            if parts and parts[0] in ("地方领导", "部委领导"):
                parts = parts[1:]
            crumb_parts = parts

        names = [str(x).strip() for x in (path_names or []) if x and str(x).strip()]
        flags: list[str] = []

        prov_code = None
        prov_name = None
        for source in (names, crumb_parts, p_forum_names or []):
            for candidate in source[:4]:
                pc = self.prov_by_name.get(str(candidate).strip())
                if pc:
                    prov_code, prov_name = pc, self.prov_name_by_code[pc]
                    break
            if prov_code:
                break

        if prov_code is None:
            if is_ministry:
                return {
                    "province": None, "city": None, "district": None, "city_code": "unknown",
                    "reporting_city_id": None, "reporting_province": None,
                    "mapping_status": "MINISTRY_BOARD_NO_CITY", "mapping_method": "official_ministry_breadcrumb",
                    "mapping_confidence": "high", "quality_flags": ["MINISTRY_BOARD_CITY_NULL"],
                }
            return {
                "province": None, "city": None, "district": None, "city_code": "unknown",
                "reporting_city_id": None, "reporting_province": None,
                "mapping_status": "UNMAPPED_REVIEW_REQUIRED", "mapping_method": "breadcrumb_or_forum_meta",
                "mapping_confidence": "unknown", "quality_flags": ["ADMIN_PROVINCE_UNMAPPED"],
            }

        pref = None
        method_pref = "directory_path"
        for source_name, source in (("p_forum_names", p_forum_names or []), ("crumb", crumb_parts), ("path", names)):
            for item in source:
                m = self._match_pref(str(item).strip(), prov_code)
                if m is not None:
                    pref = m
                    method_pref = f"{source_name}_prefecture_dictionary_match"
                    break
            if pref is not None:
                break
        if pref is None and prov_name in MUNICIPALITIES:
            pref = next((pf for pf in self.prefectures if pf["adcode"] == prov_code), None)

        district = None
        if prov_name in MUNICIPALITIES:
            for item in (p_forum_names or [])[1:] + crumb_parts[1:]:
                s = str(item).strip()
                if s and s != prov_name and self._match_pref(s, prov_code) is None:
                    # district name from public breadcrumb/forum hierarchy (no code fabrication)
                    if len(s) <= 20:
                        district = s
                        break

        city = None
        city_code = "unknown"
        reporting_city_id = None
        if pref is not None:
            city = pref["name"]
            city_code = pref["adcode"]
            reporting_city_id = self.pref_to_report.get(pref["adcode"])
            if reporting_city_id:
                city = self.report_cities[reporting_city_id]["reporting_city_name"]
            status = "MATCHED_289_REPORT_CITY" if reporting_city_id else "MATCHED_OTHER_PREFECTURE_NOT_IN_289"
            method = "verified_" + method_pref
            conf = "high"
        else:
            status = "PROVINCE_LEVEL_BOARD_NO_PREFECTURE"
            method = "verified_province_only_no_prefecture"
            conf = "high"
            flags.append("PROVINCE_BOARD_CITY_LEFT_NULL")

        return {
            "province": prov_name,
            "city": city,
            "district": district,
            "city_code": city_code,
            "reporting_city_id": reporting_city_id,
            "reporting_province": prov_name,
            "mapping_status": status,
            "mapping_method": method,
            "mapping_confidence": conf,
            "quality_flags": flags,
        }
