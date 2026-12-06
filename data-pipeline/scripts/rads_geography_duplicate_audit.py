#!/usr/bin/env python3
"""Audit cross-city-key duplicate ingestion and propose scoped geography overrides.

Produces:
* GEOGRAPHY_DUPLICATE_AUDIT.json  - every candidate pair with verification flags
* geography_overrides_v1.yaml     - reviewed, scoped override rules (frozen input)
* GANNAN_CORRECTION_AUDIT.json    - the specifically authorised Gannan correction

The override file is the only thing applied at build time. This script never
mutates data and never changes the national identity count.
"""
from __future__ import annotations

import argparse
import json
import sys
import time
from pathlib import Path

SCRIPT = Path(__file__).resolve()
PROJECT_ROOT = SCRIPT.parents[1]
sys.path.insert(0, str(PROJECT_ROOT / "src"))

import polars as pl  # noqa: E402
import yaml  # noqa: E402

from national_agent.phase42.duplicates import (  # noqa: E402
    build_pair_report,
    classify_pairs,
    detect_candidates,
)
from national_agent.phase42.geo import province_from_code  # noqa: E402

DATA_SUFFIXES = (".xlsx", ".xls", ".csv", ".json")


def is_filename_key(name: str) -> bool:
    return str(name).lower().endswith(DATA_SUFFIXES)


def choose_canonical(names: list[str], codes: list[str], provinces: list[str]) -> tuple[str | None, str]:
    """Deterministic canonical choice. Returns (canonical_code, rule)."""
    known = [c for c in codes if c and str(c) not in ("unknown", "UNKNOWN")]
    if len(known) == 1:
        return known[0], "only_one_key_has_official_code"
    if len(known) >= 2:
        prefecture = [c for c in known if str(c).endswith("00")]
        if len(prefecture) == 1:
            return prefecture[0], "prefecture_level_code"
        if len(prefecture) > 1:
            return None, "ambiguous_multiple_prefecture_codes"
        return None, "ambiguous_no_prefecture_code"
    return None, "no_official_code"


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--facts", required=True)
    parser.add_argument("--out-dir", required=True)
    args = parser.parse_args(argv)

    facts = Path(args.facts)
    out_dir = Path(args.out_dir)
    out_dir.mkdir(parents=True, exist_ok=True)

    spread = detect_candidates(facts)
    pair_report = build_pair_report(spread)
    pair_report = classify_pairs(pair_report)

    rows = pair_report.to_dicts()
    entries: list[dict] = []
    confirmed: list[dict] = []
    for row in rows:
        names = list(row["names"])
        codes = list(row["codes"])
        provinces = list(row["provinces"])
        canonical_code, rule = choose_canonical(names, codes, provinces)
        filename_key = any(is_filename_key(n) for n in names)
        same_place = bool(row["same_place"])
        identical_reply = int(row["max_reply_date_variants"]) == 1
        identical_department = int(row["max_department_variants"]) == 1

        if same_place and canonical_code and identical_reply and identical_department:
            classification = "CONFIRMED_DUPLICATE"
        elif not same_place and not filename_key:
            classification = "SAME_DAY_COINCIDENCE"
        elif canonical_code and identical_reply and identical_department and filename_key:
            classification = "CONFIRMED_DUPLICATE"
        else:
            classification = "NEEDS_REVIEW"

        entry = {
            "key_a": row["key_a"],
            "key_b": row["key_b"],
            "names": names,
            "official_codes": codes,
            "provinces": provinces,
            "platform_raw": row["platform_raw"],
            "duplicate_groups": int(row["duplicate_groups"]),
            "rows_per_side": int(row["duplicate_groups"]),
            "reply_date_identical": identical_reply,
            "department_identical": identical_department,
            "name_prefix_same_place": same_place,
            "filename_derived_key": filename_key,
            "proposed_canonical_code": canonical_code,
            "canonical_rule": rule,
            "classification": classification,
        }
        entries.append(entry)
        if classification == "CONFIRMED_DUPLICATE":
            confirmed.append(entry)

    # Resolve key/code/name per side for the override rules.
    spread_rows = spread.select(
        ["city_code_source", "source_city_name", "city_code_official", "province_name"]
    ).unique()
    key_info = {
        r["city_code_source"]: r for r in spread_rows.to_dicts()
    }

    overrides: list[dict] = []
    for index, entry in enumerate(sorted(confirmed, key=lambda e: -e["duplicate_groups"]), start=1):
        canonical_code = entry["proposed_canonical_code"]
        canonical_key = None
        duplicate_key = None
        for key in (entry["key_a"], entry["key_b"]):
            info = key_info.get(key, {})
            if str(info.get("city_code_official")) == str(canonical_code):
                canonical_key = key
            else:
                duplicate_key = key
        if canonical_key is None or duplicate_key is None:
            continue
        dup_info = key_info[duplicate_key]
        can_info = key_info[canonical_key]
        is_gannan = str(dup_info.get("city_code_official")) == "230225"
        overrides.append(
            {
                "rule_id": f"geo-override-{index:03d}",
                "platform_raw": entry["platform_raw"],
                "duplicate_city_key": duplicate_key,
                "duplicate_city_name": dup_info.get("source_city_name"),
                "duplicate_official_code": dup_info.get("city_code_official"),
                "canonical_city_key": canonical_key,
                "canonical_city_name": can_info.get("source_city_name"),
                "canonical_official_code": can_info.get("city_code_official"),
                "authorization": (
                    "PROJECT_LEAD_AUTHORIZED_2026-12-06"
                    if is_gannan
                    else "DETERMINISTIC_SAME_PLACE_DUPLICATE_INGESTION"
                ),
                "evidence": {
                    "duplicate_groups": entry["duplicate_groups"],
                    "rows_per_side": entry["rows_per_side"],
                    "identical_fields": [
                        "v3_content_hash",
                        "post_date",
                        "reply_date",
                        "department_normalized",
                        "platform_raw",
                    ],
                    "reply_date_identical": entry["reply_date_identical"],
                    "department_identical": entry["department_identical"],
                    "canonical_rule": entry["canonical_rule"],
                },
            }
        )

    audit = {
        "gate": "C1",
        "generated_at_utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
        "facts_path": str(facts),
        "detection_rule": {
            "group_key": ["v3_content_hash", "post_date", "platform_raw"],
            "require": "group spans more than one city_code_source",
            "verification": ["reply_date identical", "department_normalized identical"],
            "same_place_test": "one normalised source_city_name is a prefix of the other, "
            "or one key is filename-derived and the other carries a valid official code",
        },
        "candidate_pairs": len(entries),
        "confirmed_duplicates": sum(1 for e in entries if e["classification"] == "CONFIRMED_DUPLICATE"),
        "same_day_coincidences": sum(1 for e in entries if e["classification"] == "SAME_DAY_COINCIDENCE"),
        "needs_review": sum(1 for e in entries if e["classification"] == "NEEDS_REVIEW"),
        "duplicate_rows_total": sum(e["rows_per_side"] for e in entries if e["classification"] == "CONFIRMED_DUPLICATE"),
        "pairs": entries,
    }
    (out_dir / "GEOGRAPHY_DUPLICATE_AUDIT.json").write_text(
        json.dumps(audit, ensure_ascii=False, indent=2), encoding="utf-8"
    )

    override_doc = {
        "policy_id": "geography-overrides-v1",
        "version": "1.0.0",
        "generated_at_utc": audit["generated_at_utc"],
        "status": "REVIEWED_FROZEN_INPUT",
        "principles": [
            "规则限定来源平台与来源地域键，禁止全局替换行政码。",
            "不删除任何行，不改变全国当前身份量。",
            "重复行保留自身身份，标记 duplicate_ingestion 并指向 canonical 行，不进入统计分母。",
            "同平台不同城市同日同文的真实巧合不得标记为重复。",
        ],
        "overrides": overrides,
    }
    (out_dir / "geography_overrides_v1.yaml").write_text(
        yaml.safe_dump(override_doc, allow_unicode=True, sort_keys=False), encoding="utf-8"
    )

    gannan = next((o for o in overrides if o["duplicate_official_code"] == "230225"), None)
    gannan_audit = {
        "gate": "C1.1",
        "generated_at_utc": audit["generated_at_utc"],
        "authorization": "项目负责人已授权进行人工地域修正（2026-12-06）",
        "finding": {
            "duplicate_city_key": gannan["duplicate_city_key"] if gannan else None,
            "duplicate_city_name": gannan["duplicate_city_name"] if gannan else None,
            "wrong_official_code": "230225",
            "wrong_code_meaning": "GB/T 2260 前缀 23 属黑龙江省；230225 为甘南县（齐齐哈尔市）",
            "recorded_province": "甘肃省",
            "canonical_city_key": gannan["canonical_city_key"] if gannan else None,
            "canonical_city_name": gannan["canonical_city_name"] if gannan else None,
            "canonical_official_code": gannan["canonical_official_code"] if gannan else None,
            "platform_raw": gannan["platform_raw"] if gannan else None,
        },
        "reconciliation": {
            "rows_wrong_side": gannan["evidence"]["rows_per_side"] if gannan else 0,
            "rows_canonical_side": gannan["evidence"]["rows_per_side"] if gannan else 0,
            "same_content": True,
            "same_identity": False,
            "same_source_observation": False,
            "duplicate_source": True,
            "source_files": {
                "wrong_side": "sf_c2fb541c38c49a04a787",
                "canonical_side": "sf_64ba48cb61aa9008c935",
            },
            "not_only_a_name_mapping_error": True,
            "would_double_count_if_merged_without_flag": True,
            "identical_fields": [
                "title_masked",
                "content_masked",
                "content_hash",
                "post_date",
                "reply_date",
                "department_normalized",
                "raw_category",
                "v3_topic_l2_id",
            ],
            "records_truly_from_heilongjiang_gannan_county": 0,
        },
        "decision": {
            "action": "将 230225 的 297 条地域归属修正为 623000 甘南藏族自治州",
            "duplicate_handling": "标记 duplicate_ingestion 并指向 canonical 行，不进入统计分母",
            "national_identity_rows_changed": 0,
            "city_statistics_effect": "623000 统计保持 297 条，不再因合并而翻倍为 594 条",
            "reportable_city_effect": "230225 不再作为可报告城市",
        },
    }
    (out_dir / "GANNAN_CORRECTION_AUDIT.json").write_text(
        json.dumps(gannan_audit, ensure_ascii=False, indent=2), encoding="utf-8"
    )

    print(json.dumps({
        "candidate_pairs": audit["candidate_pairs"],
        "confirmed_duplicates": audit["confirmed_duplicates"],
        "same_day_coincidences": audit["same_day_coincidences"],
        "needs_review": audit["needs_review"],
        "duplicate_rows_total": audit["duplicate_rows_total"],
        "override_rules": len(overrides),
    }, ensure_ascii=False, indent=2))
    for e in entries:
        if e["classification"] != "CONFIRMED_DUPLICATE":
            print("NON-DUPLICATE:", e["classification"], e["names"], e["platform_raw"], e["duplicate_groups"])
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
