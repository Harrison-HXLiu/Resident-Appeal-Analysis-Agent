#!/usr/bin/env python3
"""Real HTTP contract check against a running Phase 4.2 API server.

Uses only the standard library so no extra client dependency is required.
Issues real HTTP requests to a served instance and records status codes,
latencies and response bindings as evidence.
"""
from __future__ import annotations

import argparse
import json
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
from pathlib import Path

GOOD_ENDPOINTS = [
    "/health",
    "/ready",
    "/data/versions",
    "/map/overview",
    "/map/cities?limit=5",
    "/statistics/national",
    "/statistics/provinces",
    "/statistics/cities?limit=5",
    "/statistics/city/330100",
    "/statistics/city/330100/quarters",
    "/statistics/city/330100/topics?quarter=2025-Q4&level=l2&limit=5",
    "/statistics/city/330100/topics?level=l1&limit=5",
    "/reports/index?limit=5",
    "/reports/city/330100/2025-Q4",
    "/reports/city/330100/2025-Q4/fact-pack",
    "/reports/city/330100/2025-Q4?format=markdown",
    "/reports/city/330100/2025-Q4?format=html",
    "/quality/coverage",
    "/quality/classification",
    "/api/v1/health",
    "/api/v1/data/versions",
    "/api/v1/reports/city/330100/2025-Q4/fact-pack",
]

BAD_ENDPOINTS = [
    ("/statistics/city/999999", 404),
    ("/statistics/city/330100/topics?quarter=1999-Q1", 404),
    ("/reports/city/330100/1999-Q1", 404),
    ("/reports/city/330100/2025-Q4?format=pdf", 422),
    ("/map/cities?limit=0", 422),
    ("/map/cities?limit=abc", 422),
    ("/data/versions?release_id=wrong-release", 409),
]


def request(base_url: str, path: str, method: str = "GET", timeout: float = 60.0):
    url = base_url.rstrip("/") + path
    req = urllib.request.Request(url, method=method)
    started = time.perf_counter()
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            body = resp.read()
            status = resp.status
            content_type = resp.headers.get("content-type", "")
    except urllib.error.HTTPError as exc:
        body = exc.read()
        status = exc.code
        content_type = exc.headers.get("content-type", "")
    latency_ms = round((time.perf_counter() - started) * 1000, 2)
    return status, content_type, body, latency_ms


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--base-url", default="http://127.0.0.1:8080")
    parser.add_argument("--out", required=True)
    parser.add_argument("--timeout", type=float, default=60.0)
    args = parser.parse_args(argv)

    results: dict = {"good": [], "bad": []}

    for path in GOOD_ENDPOINTS:
        status, content_type, body, latency_ms = request(args.base_url, path, timeout=args.timeout)
        text = body.decode("utf-8", errors="replace")
        entry = {
            "path": path,
            "status": status,
            "latency_ms": latency_ms,
            "content_type": content_type,
            "bytes": len(body),
        }
        if content_type.startswith("application/json"):
            try:
                parsed = json.loads(text)
            except json.JSONDecodeError:
                parsed = {}
            entry["release_id"] = parsed.get("release_id")
            entry["schema_version"] = parsed.get("schema_version")
            entry["data_status"] = parsed.get("data_status")
            entry["has_generated_at"] = "generated_at" in parsed
        entry["leaks_absolute_path"] = ("E:\\" in text) or ("E:/" in text)
        entry["verdict"] = "PASS" if status == 200 else "FAIL"
        results["good"].append(entry)

    for path, expected in BAD_ENDPOINTS:
        status, content_type, body, latency_ms = request(args.base_url, path, timeout=args.timeout)
        detail = None
        if content_type.startswith("application/json"):
            try:
                detail = (json.loads(body.decode("utf-8")).get("error") or {}).get("detail")
            except json.JSONDecodeError:
                detail = None
        results["bad"].append(
            {
                "path": path,
                "expected_status": expected,
                "status": status,
                "latency_ms": latency_ms,
                "error_detail": detail,
                "verdict": "PASS" if status == expected else "FAIL",
            }
        )

    status, content_type, body, latency_ms = request(
        args.base_url,
        "/api/v1/tasks/report-export?city_id=330100&quarter=2025-Q4",
        method="POST",
        timeout=args.timeout,
    )
    task_id = None
    if status == 200:
        try:
            task_id = (json.loads(body.decode("utf-8")).get("data") or {}).get("task_id")
        except json.JSONDecodeError:
            task_id = None
    download_status = None
    if task_id:
        download_status, _, _, _ = request(
            args.base_url, f"/api/v1/tasks/{task_id}?download=true", timeout=args.timeout
        )
    results["post_export"] = {
        "status": status,
        "task_id": task_id,
        "download_status": download_status,
        "verdict": "PASS" if status == 200 and download_status == 200 else "FAIL",
    }

    status, _, _, _ = request(args.base_url, "/api/v1/tasks/does-not-exist", timeout=args.timeout)
    results["bad"].append(
        {
            "path": "/api/v1/tasks/does-not-exist",
            "expected_status": 404,
            "status": status,
            "verdict": "PASS" if status == 404 else "FAIL",
        }
    )

    summary = {
        "base_url": args.base_url,
        "checked_at_utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
        "good_total": len(results["good"]),
        "good_pass": sum(1 for r in results["good"] if r["verdict"] == "PASS"),
        "bad_total": len(results["bad"]),
        "bad_pass": sum(1 for r in results["bad"] if r["verdict"] == "PASS"),
        "post_export_verdict": results["post_export"]["verdict"],
        "leak_detected": any(r.get("leaks_absolute_path") for r in results["good"]),
    }
    summary["all_passed"] = (
        summary["good_pass"] == summary["good_total"]
        and summary["bad_pass"] == summary["bad_total"]
        and summary["post_export_verdict"] == "PASS"
        and not summary["leak_detected"]
    )
    results["summary"] = summary

    out = Path(args.out)
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(json.dumps(results, ensure_ascii=False, indent=2), encoding="utf-8")
    print(json.dumps(summary, ensure_ascii=False, indent=2))
    for entry in results["good"]:
        if entry["verdict"] != "PASS":
            print("GOOD FAIL", entry["path"], entry["status"])
    for entry in results["bad"]:
        if entry["verdict"] != "PASS":
            print("BAD FAIL", entry["path"], entry["status"], "expected", entry["expected_status"])
    return 0 if summary["all_passed"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
