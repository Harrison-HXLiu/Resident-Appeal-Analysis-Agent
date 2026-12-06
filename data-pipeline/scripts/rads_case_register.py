#!/usr/bin/env python3
"""Gate C3: case review register, display layering and safe publishable library.

Reads the controlled candidate file, verifies every candidate against the V5 fact
table (canonical representative, correct city/quarter/topic), runs a local PII
scan, assigns a display layer and writes:

* CASE_REVIEW_REGISTER.json      - full register, controlled area only
* CASE_DISPLAY_LIBRARY_PUBLIC.json - publishable items (no message_id, no raw text)
"""
from __future__ import annotations

import argparse
import hashlib
import json
import re
import sys
import time
from pathlib import Path

SCRIPT = Path(__file__).resolve()
PROJECT_ROOT = SCRIPT.parents[1]
sys.path.insert(0, str(PROJECT_ROOT / "src"))

import polars as pl  # noqa: E402
import yaml  # noqa: E402

PII_PATTERNS = {
    "phone": r"1[3-9]\d{9}",
    "id_card": r"\d{15,19}",
    "email": r"[\w.+-]+@[\w-]+\.[\w.]+",
    "url": r"(?:https?://|www\.)[^\s，。；、]+",
    "explicit_name_marker": r"\[姓名已脱敏\]",
    "address_marker": r"\[(?:详细)?地址已脱敏\]",
    "link_marker": r"\[链接已脱敏\]",
    "phone_marker": r"\[(?:手机号|号码)已脱敏\]",
    "id_marker": r"\[证件号已脱敏\]",
    "date_marker": r"\[日期已脱敏\]",
    "residual_cn_name_hint": r"(?:先生|女士|同志|阿姨|叔叔|大爷|大妈)(?![已脱])",
}

LAYERS = [
    "ORIGINAL_CONTROLLED",
    "REVIEW_PENDING",
    "REDACTED_EXCERPT",
    "ANONYMIZED_SUMMARY",
    "DISPLAY_APPROVED",
    "CASE_UNAVAILABLE",
]

DISPLAY_TYPES = [
    "REDACTED_EXCERPT",
    "ANONYMIZED_SUMMARY",
    "AGGREGATE_ISSUE_DESCRIPTION",
    "CASE_UNAVAILABLE",
]


def scan_pii(text: str) -> dict:
    hits = {}
    for name, pattern in PII_PATTERNS.items():
        found = re.findall(pattern, text)
        if found:
            hits[name] = len(found)
    return hits


def opaque_id(case: dict) -> str:
    raw = f"{case['city_id']}|{case['quarter']}|{case['message_id']}"
    return "case_" + hashlib.sha256(raw.encode("utf-8")).hexdigest()[:16]


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--candidates", required=True)
    parser.add_argument("--facts", required=True)
    parser.add_argument("--out-dir", required=True)
    args = parser.parse_args(argv)

    candidates = json.loads(Path(args.candidates).read_text(encoding="utf-8"))
    out_dir = Path(args.out_dir)
    out_dir.mkdir(parents=True, exist_ok=True)

    facts = pl.read_parquet(
        args.facts,
        columns=[
            "message_id",
            "reporting_city_id",
            "quarter_effective",
            "v3_topic_l1_id",
            "v3_topic_l2_id",
            "v3_status",
            "statistics_eligible",
            "geo_status",
            "canonical_message_id",
            "department_normalized",
            "platform_raw",
            "priority" if False else "privacy_review_status",
        ],
    )
    index = {r["message_id"]: r for r in facts.to_dicts()}

    register: list[dict] = []
    public_items: list[dict] = []

    for block in candidates["candidates"]:
        city_id = block["city_id"]
        quarter = block["quarter"]
        for item in block["items"]:
            mid = item["message_id"]
            fact = index.get(mid)
            checks = {
                "in_fact_table": fact is not None,
                "city_matches": bool(fact and fact["reporting_city_id"] == city_id),
                "quarter_matches": bool(fact and fact["quarter_effective"] == quarter),
                "topic_matches": bool(fact and fact["v3_topic_l2_id"] == item["l2_id"]),
                "topic_ok": bool(fact and fact["v3_status"] == "ok"),
                "is_canonical_representative": bool(
                    fact and fact["statistics_eligible"] and fact["geo_status"] == "reportable"
                ),
                "not_a_duplicate": bool(fact and fact["statistics_eligible"]),
            }
            excerpt = item.get("desensitized_excerpt") or ""
            pii = scan_pii(excerpt)

            eligible = all(checks.values())
            if not eligible:
                layer = "CASE_UNAVAILABLE"
                display_status = "CASE_UNAVAILABLE"
            elif pii and any(k for k in pii if k != "explicit_name_marker"):
                # residual identifiers found by the local scan
                layer = "REVIEW_PENDING"
                display_status = "PENDING_APPROVAL"
            else:
                layer = "REVIEW_PENDING"
                display_status = "PENDING_APPROVAL"

            record = {
                "opaque_case_id": opaque_id({"city_id": city_id, "quarter": quarter, "message_id": mid}),
                "city_id": city_id,
                "quarter": quarter,
                "topic_l1_id": item["l1_id"],
                "topic_l2_id": item["l2_id"],
                "topic_l2_name": item["l2_name"],
                "message_id_controlled": mid,
                "source_platform": item["selection_basis"].get("platform"),
                "replying_department": item["selection_basis"].get("department"),
                "post_date": item.get("post_date"),
                "verification": checks,
                "local_pii_scan": pii,
                "layer": layer,
                "display_status": display_status,
                "authorization_status": "PENDING_CASE_REVIEW",
                "publishable": False,
                "notes": [
                    "上游文本为确定性脱敏，未经逐条案例复核。",
                    "本地扫描仅覆盖已知模式，不能证明不存在全部个人标识。",
                    "未经授权不得进入公开发布包。",
                ],
            }
            register.append(record)

            if display_status == "PENDING_APPROVAL":
                public_items.append(
                    {
                        "opaque_case_id": record["opaque_case_id"],
                        "city_id": city_id,
                        "quarter": quarter,
                        "topic_id": item["l2_id"],
                        "display_type": "ANONYMIZED_SUMMARY",
                        "display_text": item["anonymized_summary"],
                        "display_status": "PENDING_APPROVAL",
                        "review_status": "AUTO_GENERALIZED_NOT_HUMAN_APPROVED",
                        "source_description": "真实留言，经确定性脱敏与二次泛化；非居民原话。",
                        "limitations": [
                            "未经人工或甲方展示审批",
                            "不得作为公开发布包中的居民引语",
                        ],
                    }
                )

    by_layer: dict[str, int] = {}
    for r in register:
        by_layer[r["layer"]] = by_layer.get(r["layer"], 0) + 1

    summary = {
        "gate": "C3",
        "generated_at_utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
        "candidates_total": len(register),
        "all_verified": all(all(r["verification"].values()) for r in register),
        "by_layer": by_layer,
        "pii_scan_hits": sum(1 for r in register if r["local_pii_scan"]),
        "display_approved": sum(1 for r in register if r["display_status"] == "DISPLAY_APPROVED"),
        "pending_approval": sum(1 for r in register if r["display_status"] == "PENDING_APPROVAL"),
        "case_unavailable": sum(1 for r in register if r["display_status"] == "CASE_UNAVAILABLE"),
        "layers_defined": LAYERS,
        "display_types_defined": DISPLAY_TYPES,
        "note": (
            "本轮未完成逐条人工复核与展示授权，因此没有 DISPLAY_APPROVED 原声；"
            "报告第四部分以议题级聚合描述（非居民原语）提供真实可追溯内容。"
        ),
    }
    (out_dir / "CASE_REVIEW_REGISTER.json").write_text(
        json.dumps({"summary": summary, "cases": register}, ensure_ascii=False, indent=2),
        encoding="utf-8",
    )
    (out_dir / "CASE_DISPLAY_LIBRARY_PUBLIC.json").write_text(
        json.dumps(
            {
                "schema_version": "r ads-case-public-1.0.0".replace(" ", ""),
                "generated_at_utc": summary["generated_at_utc"],
                "publishable": False,
                "note": "当前没有任何 DISPLAY_APPROVED 条目；本文件仅列出待审条目供评审，不得直接进入发布包。",
                "items": public_items,
            },
            ensure_ascii=False,
            indent=2,
        ),
        encoding="utf-8",
    )
    print(json.dumps(summary, ensure_ascii=False, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
