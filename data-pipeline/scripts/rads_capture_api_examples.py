#!/usr/bin/env python3
"""Capture real request/response examples and emit a synthetic interface fixture.

Examples are captured from a running API instance so the contract documents show
actual payloads. The synthetic fixture contains no real resident data and exists
so the frontend can be developed before the release package is deployed.
"""
from __future__ import annotations

import argparse
import json
import time
import urllib.error
import urllib.request
from pathlib import Path

EXAMPLE_ENDPOINTS = [
    ("health", "/api/v1/health"),
    ("ready", "/api/v1/ready"),
    ("data_versions", "/api/v1/data/versions"),
    ("map_overview", "/api/v1/map/overview"),
    ("map_cities", "/api/v1/map/cities?limit=3"),
    ("statistics_national", "/api/v1/statistics/national"),
    ("statistics_provinces", "/api/v1/statistics/provinces"),
    ("statistics_cities", "/api/v1/statistics/cities?limit=3"),
    ("statistics_city", "/api/v1/statistics/city/330100"),
    ("statistics_city_quarters", "/api/v1/statistics/city/330100/quarters"),
    ("statistics_city_topics_quarter", "/api/v1/statistics/city/330100/topics?quarter=2025-Q4&level=l2&limit=3"),
    ("statistics_city_topics_all", "/api/v1/statistics/city/330100/topics?level=l1&limit=3"),
    ("reports_index", "/api/v1/reports/index?limit=3"),
    ("report_city_json", "/api/v1/reports/city/330100/2025-Q4"),
    ("report_city_markdown", "/api/v1/reports/city/330100/2025-Q4?format=markdown"),
    ("report_fact_pack", "/api/v1/reports/city/330100/2025-Q4/fact-pack"),
    ("quality_coverage", "/api/v1/quality/coverage"),
    ("quality_classification", "/api/v1/quality/classification"),
    ("error_404_city", "/api/v1/statistics/city/999999"),
    ("error_404_quarter", "/api/v1/reports/city/330100/1999-Q1"),
    ("error_422_param", "/api/v1/map/cities?limit=0"),
    ("error_409_release", "/api/v1/data/versions?release_id=wrong-release"),
    ("error_404_task", "/api/v1/tasks/does-not-exist"),
]

SYNTHETIC = {
    "fixture_version": "phase42-synthetic-1.0.0",
    "note": "完全合成的接口夹具，不含任何真实居民数据；仅用于前端开发与契约测试。",
    "envelope": {
        "api_version": "phase42-api-1.0.0",
        "schema_version": "phase42-response-1.0.0",
        "release_id": "synthetic-release",
        "statistics_version": "SYNTHETIC",
        "taxonomy_version": "synthetic-taxonomy",
        "data_status": "synthetic",
        "manual_validation": "SYNTHETIC",
        "generated_at": "2026-01-01T00:00:00Z",
        "data": {},
    },
    "map_cities": {
        "data": [
            {
                "reporting_city_id": "000000",
                "reporting_city_name": "合成市",
                "reporting_province": "合成省",
                "reporting_region": "华北",
                "reporting_macro_region": "东部",
                "messages": 1000,
                "topic_ok_rows": 990,
                "ctype_ok_rows": 990,
                "valid_reply_interval_rows": 800,
                "distinct_quarters": 4,
                "distinct_years": 1,
            }
        ],
        "pagination": {"total": 1, "limit": 100, "offset": 0},
        "limitations": ["合成数据"],
    },
    "report_fact_pack": {
        "binding": {
            "city_id": "000000",
            "quarter": "2026-Q2",
            "release_id": "synthetic-release",
            "statistics_version": "SYNTHETIC",
            "taxonomy_version": "synthetic-taxonomy",
            "template_version": "synthetic-template",
        },
        "level": "COMPLETE",
        "degradations": ["CASE_UNAVAILABLE"],
        "city": {
            "city_id": "000000",
            "city_name": "合成市",
            "province": "合成省",
            "region": "华北",
            "macro_region": "东部",
        },
        "period": {
            "quarter": "2026-Q2",
            "label": "2026年第二季度",
            "bounds": {"start": "2026-04-01", "end": "2026-06-30"},
            "observed_start": "2026-04-01",
            "observed_end": "2026-06-30",
            "coverage": {"complete": True, "note": "该季度实际观测已覆盖整个季度。"},
        },
        "denominators": {
            "messages": 1000,
            "topic_ok_rows": 990,
            "ctype_ok_rows": 990,
            "valid_post_date_rows": 1000,
            "reply_date_present_rows": 900,
            "valid_reply_interval_rows": 800,
        },
        "part1_profile": {
            "header": {"city": "合成市", "province": "合成省", "region": "华北"},
            "cards": [
                {"key": "total_messages", "label": "诉求总量", "value": 1000, "unit": "条"},
                {"key": "period", "label": "统计时段", "value": "2026年第二季度"},
                {
                    "key": "main_department",
                    "label": "主要回复部门",
                    "value": "合成市交通运输局",
                    "category_label": "职能部门",
                    "messages": 100,
                    "denominator": 1000,
                },
            ],
        },
        "part2_top_issues": {
            "status": "AVAILABLE",
            "warning": None,
            "denominator": 990,
            "items": [
                {
                    "l2_id": "c05s01",
                    "l2_name": "公交地铁",
                    "l1_id": "c05",
                    "l1_name": "交通出行",
                    "messages": 200,
                    "share_pct": 20.2,
                    "low_support": False,
                }
            ],
            "summary_sentence": "本期诉求最集中于公交地铁（20.2%）。",
            "topic_coverage": 0.99,
        },
        "part3_features": {
            "status": "AVAILABLE",
            "reference": {
                "reference_city_names": ["合成市"],
                "assumption_status": "NOT_APPROVED_BY_CLIENT",
                "used": [],
                "excluded": [],
            },
            "items": [
                {
                    "l2_id": "c05s01",
                    "l2_name": "公交地铁",
                    "city_share_pct": 20.2,
                    "reference_mean_pct": 5.0,
                    "diff_pp": 15.2,
                    "reference_low_support": False,
                }
            ],
            "chart": {"type": "horizontal_bar_with_reference_marker", "bars": []},
        },
        "part4_cases": {
            "status": "CASE_UNAVAILABLE",
            "reason": "合成夹具不含真实案例",
            "cases": [],
        },
        "part5_changes": {
            "status": "NO_COMPARABLE_QUARTER",
            "reason": "合成夹具无上季数据",
            "items": [],
        },
        "limitations": ["合成数据"],
    },
    "errors": {
        "404": {
            "api_version": "phase42-api-1.0.0",
            "schema_version": "phase42-response-1.0.0",
            "release_id": "synthetic-release",
            "generated_at": "2026-01-01T00:00:00Z",
            "error": {"status": 404, "detail": "unknown city_id 999999"},
        },
        "422": {
            "api_version": "phase42-api-1.0.0",
            "schema_version": "phase42-response-1.0.0",
            "release_id": "synthetic-release",
            "generated_at": "2026-01-01T00:00:00Z",
            "error": {"status": 422, "detail": "validation error"},
        },
        "409": {
            "api_version": "phase42-api-1.0.0",
            "schema_version": "phase42-response-1.0.0",
            "release_id": "synthetic-release",
            "generated_at": "2026-01-01T00:00:00Z",
            "error": {"status": 409, "detail": "requested release_id does not match served release"},
        },
        "503": {
            "api_version": "phase42-api-1.0.0",
            "schema_version": "phase42-response-1.0.0",
            "release_id": "synthetic-release",
            "generated_at": "2026-01-01T00:00:00Z",
            "error": {"status": 503, "detail": "missing product files: national_overview.json"},
        },
    },
}


def fetch(base_url: str, path: str, timeout: float = 60.0) -> dict:
    url = base_url.rstrip("/") + path
    started = time.perf_counter()
    try:
        with urllib.request.urlopen(url, timeout=timeout) as resp:
            body = resp.read().decode("utf-8", errors="replace")
            status = resp.status
            content_type = resp.headers.get("content-type", "")
    except urllib.error.HTTPError as exc:
        body = exc.read().decode("utf-8", errors="replace")
        status = exc.code
        content_type = exc.headers.get("content-type", "")
    return {
        "request": {"method": "GET", "path": path},
        "response": {
            "status": status,
            "content_type": content_type,
            "latency_ms": round((time.perf_counter() - started) * 1000, 2),
            "body": body if len(body) <= 20000 else body[:20000] + "\n...[truncated]",
        },
    }


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--base-url", default="http://127.0.0.1:8080")
    parser.add_argument("--out-dir", required=True)
    args = parser.parse_args(argv)

    out_dir = Path(args.out_dir)
    examples_dir = out_dir / "examples"
    synthetic_dir = out_dir / "synthetic"
    examples_dir.mkdir(parents=True, exist_ok=True)
    synthetic_dir.mkdir(parents=True, exist_ok=True)

    index = []
    for name, path in EXAMPLE_ENDPOINTS:
        record = fetch(args.base_url, path)
        (examples_dir / f"{name}.json").write_text(
            json.dumps(record, ensure_ascii=False, indent=2), encoding="utf-8"
        )
        index.append(
            {
                "name": name,
                "path": path,
                "status": record["response"]["status"],
                "content_type": record["response"]["content_type"],
            }
        )

    (examples_dir / "INDEX.json").write_text(
        json.dumps(
            {
                "generated_at_utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
                "base_url": args.base_url,
                "examples": index,
            },
            ensure_ascii=False,
            indent=2,
        ),
        encoding="utf-8",
    )

    (synthetic_dir / "interface_fixture.json").write_text(
        json.dumps(SYNTHETIC, ensure_ascii=False, indent=2), encoding="utf-8"
    )

    print(f"examples={len(index)} synthetic=1 out={out_dir}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
