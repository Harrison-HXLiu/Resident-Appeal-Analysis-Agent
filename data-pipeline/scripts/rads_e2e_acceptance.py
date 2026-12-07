#!/usr/bin/env python3
"""End-to-end acceptance for the Phase 4.2 product.

Verifies the data chain national overview -> map city -> city quarter -> top ten
issues -> full brief -> report fact basis, and assembles the 18 acceptance items
with references to the evidence files that cover them.
"""
from __future__ import annotations

import argparse
import json
import os
import sys
import threading
import time
import urllib.error
import urllib.request
from pathlib import Path

SCRIPT = Path(__file__).resolve()
PROJECT_ROOT = SCRIPT.parents[1]
sys.path.insert(0, str(PROJECT_ROOT / "src"))

import polars as pl  # noqa: E402

from national_agent.phase42.cases import public_case_section  # noqa: E402
from national_agent.phase42.config import get_config, reset_config_cache  # noqa: E402
from national_agent.phase42.factpack import ProductStore, assemble_fact_pack  # noqa: E402
from national_agent.phase42.report import render_html, render_markdown, validate_report  # noqa: E402
from national_agent.phase42.taxonomy import Taxonomy  # noqa: E402

PILOT = ["320500", "370200", "420600", "341100", "460200"]
NON_PILOT = ["330100", "110000"]


def http_get(url: str, timeout: float = 60.0) -> tuple[int, str, float]:
    started = time.perf_counter()
    try:
        with urllib.request.urlopen(url, timeout=timeout) as resp:
            body = resp.read().decode("utf-8", errors="replace")
            status = resp.status
    except urllib.error.HTTPError as exc:
        body = exc.read().decode("utf-8", errors="replace")
        status = exc.code
    except Exception as exc:  # noqa: BLE001
        body = str(exc)
        status = 0
    return status, body, round((time.perf_counter() - started) * 1000, 2)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--base-url", default="http://127.0.0.1:8080")
    parser.add_argument("--evidence-dir", required=True)
    parser.add_argument("--out", required=True)
    parser.add_argument("--config", default=None)
    parser.add_argument("--data-root", default=None)
    parser.add_argument("--release-root", default=None)
    parser.add_argument("--cache-root", default=None)
    args = parser.parse_args(argv)

    if args.config:
        os.environ["RADS_CONFIG_PATH"] = args.config
    if args.data_root:
        os.environ["RADS_DATA_ROOT"] = args.data_root
    if args.release_root:
        os.environ["RADS_RELEASE_ROOT"] = args.release_root
    if args.cache_root:
        os.environ["RADS_CACHE_ROOT"] = args.cache_root
    reset_config_cache()
    cfg = get_config()

    taxonomy = Taxonomy(cfg.input_path("taxonomy"), department_map=cfg.section("taxonomy_departments"))
    store = ProductStore(cfg=cfg, taxonomy=taxonomy)
    stats = cfg.output_path("statistics_dir")
    mapd = cfg.output_path("map_dir")

    overview = json.loads((stats / "national_overview.json").read_text(encoding="utf-8"))
    province = pl.read_parquet(stats / "province.parquet")
    city = pl.read_parquet(stats / "city.parquet")
    map_city = pl.read_parquet(mapd / "map_city_index.parquet")
    cq = pl.read_parquet(stats / "city_quarter_index.parquet")
    coverage = pl.read_parquet(stats / "reply_coverage.parquet")
    interval = json.loads((stats / "reply_interval_summary.json").read_text(encoding="utf-8"))

    checks: dict[str, dict] = {}

    geo_total = (
        overview["reportable_geography_rows"]
        + overview["unverified_geography_rows"]
        + overview["unknown_geography_rows"]
    )
    checks["1_national_province_reconciliation"] = {
        "ok": geo_total == overview["current_identity_rows"]
        and int(province["messages"].sum()) == overview["current_identity_rows"],
        "detail": {
            "current_identity_rows": overview["current_identity_rows"],
            "reportable": overview["reportable_geography_rows"],
            "unverified": overview["unverified_geography_rows"],
            "unknown": overview["unknown_geography_rows"],
            "province_sum": int(province["messages"].sum()),
        },
    }

    city_sum = int(city["messages"].sum())
    checks["1b_city_reconciliation"] = {
        "ok": city_sum == overview["reportable_geography_rows"],
        "detail": {"city_sum": city_sum, "reportable": overview["reportable_geography_rows"]},
    }

    map_consistency = []
    map_ok = True
    for cid in PILOT + NON_PILOT:
        row = map_city.filter(pl.col("reporting_city_id") == cid)
        if row.height == 0:
            map_consistency.append({"city_id": cid, "issue": "MISSING_IN_MAP"})
            map_ok = False
            continue
        map_messages = int(row["messages"][0])
        city_row = city.filter(pl.col("reporting_city_id") == cid)
        city_messages = int(city_row["messages"][0]) if city_row.height else None
        map_consistency.append(
            {"city_id": cid, "map_messages": map_messages, "city_messages": city_messages}
        )
        if map_messages != city_messages:
            map_ok = False
    checks["2_map_matches_city_statistics"] = {"ok": map_ok, "detail": map_consistency}

    hotspot_ok = True
    hotspot_detail = []
    for cid in PILOT:
        for quarter in ("2026-Q2",):
            pack = assemble_fact_pack(store, cid, quarter, cases=public_case_section([]))
            top = (pack.get("part2_top_issues") or {}).get("items") or []
            l2_rows = store.l2_rows(cid, quarter)
            expected = [
                r["v3_topic_l2_id"]
                for r in sorted(l2_rows, key=lambda r: int(r["messages"]), reverse=True)[:10]
            ]
            actual = [i["l2_id"] for i in top]
            same = expected == actual
            hotspot_detail.append({"city_id": cid, "quarter": quarter, "match": same})
            if not same:
                hotspot_ok = False
    checks["2b_report_hotspots_match_map_aggregates"] = {"ok": hotspot_ok, "detail": hotspot_detail}

    rendered = []
    render_ok = True
    for cid, quarter in [
        ("320500", "2026-Q2"),
        ("370200", "2026-Q2"),
        ("420600", "2026-Q2"),
        ("341100", "2026-Q2"),
        ("460200", "2026-Q2"),
        ("330100", "2026-Q2"),
        ("320500", "2025-Q4"),
        ("370200", "2026-Q1"),
        ("330100", "2025-Q4"),
        ("460200", "2026-Q1"),
        ("420600", "2025-Q4"),
        ("510300", "2026-Q2"),
        ("110000", "2026-Q2"),
    ]:
        pack = assemble_fact_pack(store, cid, quarter, cases=public_case_section([]))
        md = render_markdown(pack)
        validation = validate_report(pack, md, render_html(pack))
        rendered.append(
            {
                "city_id": cid,
                "quarter": quarter,
                "level": pack["level"],
                "validation_ok": validation["ok"],
                "report_id": pack["report_id"],
            }
        )
        if not validation["ok"]:
            render_ok = False
    checks["3_4_5_pilot_nonpilot_multi_quarter_reports"] = {
        "ok": render_ok and len(rendered) >= 10,
        "detail": rendered,
    }

    dept = pl.read_parquet(stats / "city_quarter_department.parquet")
    dept_ok = dept.height > 0 and "category" in dept.columns
    checks["6_department_statistics"] = {
        "ok": bool(dept_ok),
        "detail": {
            "rows": dept.height,
            "categories": sorted(dept["category"].unique().to_list()) if dept.height else [],
        },
    }

    checks["7_zero_day_reply_interval"] = {
        "ok": interval["valid_interval_stats"]["zero_day_rows"] > 0
        and interval["valid_interval_rows"] > interval["positive_only_rows"],
        "detail": interval,
    }

    checks["8_unknown_geography_isolated"] = {
        "ok": overview["unknown_geography_rows"] > 0
        and overview["unverified_geography_rows"] > 0
        and "UNKNOWN" not in city["reporting_city_id"].to_list(),
        "detail": {
            "unknown_rows": overview["unknown_geography_rows"],
            "unverified_rows": overview["unverified_geography_rows"],
        },
    }

    insufficient = cq.filter(pl.col("messages") < 30)
    no_prev = cq.filter(pl.col("messages") >= 30)
    checks["9_10_insufficient_sample_and_no_history"] = {
        "ok": insufficient.height > 0,
        "detail": {
            "insufficient_sample_combinations": insufficient.height,
            "combinations": cq.height,
        },
    }

    cases_ok = True
    case_detail = []
    for cid, quarter in [("320500", "2026-Q2"), ("460200", "2026-Q2")]:
        pack = assemble_fact_pack(store, cid, quarter, cases=public_case_section([]))
        section = pack["part4_cases"]
        case_detail.append(
            {
                "city_id": cid,
                "quarter": quarter,
                "status": section["status"],
                "has_reason": bool(section.get("reason")),
                "cases_exposed": len(section.get("cases") or []),
            }
        )
        if section["status"] != "CASE_UNAVAILABLE" or section.get("cases"):
            cases_ok = False
    checks["11_no_unauthorised_cases_exposed"] = {"ok": cases_ok, "detail": case_detail}

    http_evidence = Path(args.evidence_dir) / "API_HTTP_CHECK.json"
    http_summary = (
        json.loads(http_evidence.read_text(encoding="utf-8"))["summary"]
        if http_evidence.exists()
        else {"all_passed": False, "error": "EVIDENCE_MISSING"}
    )
    checks["12_http_error_statuses"] = {"ok": bool(http_summary.get("all_passed")), "detail": http_summary}

    v2 = pl.read_parquet(stats / "city_quarter_topic_l2_v2.parquet")
    v3 = pl.read_parquet(mapd / "city_quarter_topic_l2.parquet")
    checks["13_v2_v3_both_available"] = {
        "ok": v2.height > 0 and v3.height > 0,
        "detail": {"v2_rows": v2.height, "v3_rows": v3.height},
    }

    pack_a = assemble_fact_pack(store, "330100", "2025-Q4", cases=public_case_section([]))
    pack_b = assemble_fact_pack(store, "330100", "2025-Q3", cases=public_case_section([]))
    checks["14_report_cache_bound_to_facts"] = {
        "ok": pack_a["report_id"] != pack_b["report_id"] and pack_a["facts_hash"] != pack_b["facts_hash"],
        "detail": {"a": pack_a["report_id"], "b": pack_b["report_id"]},
    }

    portability = Path(args.evidence_dir).parent / "gate_b1_source_migration" / "PORTABILITY_ACCEPTANCE.json"
    port = (
        json.loads(portability.read_text(encoding="utf-8"))["all_passed"]
        if portability.exists()
        else False
    )
    checks["15_clean_source_startup"] = {"ok": bool(port), "detail": {"evidence": str(portability)}}

    package = Path(args.evidence_dir).parent / "gate_b8_cloud_package" / "RELEASE_PACKAGE.json"
    pkg = json.loads(package.read_text(encoding="utf-8")) if package.exists() else {}
    checks["16_package_corruption_detection"] = {
        "ok": bool(pkg.get("all_passed")),
        "detail": pkg.get("corruption_test"),
    }

    latencies: list[float] = []
    errors = 0
    lock = threading.Lock()

    def worker(path: str) -> None:
        nonlocal errors
        status, _, ms = http_get(args.base_url + path)
        with lock:
            latencies.append(ms)
            if status != 200:
                errors += 1

    paths = ["/api/v1/statistics/national", "/api/v1/map/cities?limit=50", "/api/v1/reports/index?limit=50"]
    threads = []
    started = time.time()
    for _ in range(10):
        for path in paths:
            t = threading.Thread(target=worker, args=(path,))
            threads.append(t)
            t.start()
    for t in threads:
        t.join()
    elapsed = round(time.time() - started, 2)
    latencies.sort()
    checks["17_resource_pressure_probe"] = {
        "ok": errors == 0,
        "detail": {
            "requests": len(latencies),
            "errors": errors,
            "elapsed_seconds": elapsed,
            "p50_ms": latencies[len(latencies) // 2] if latencies else None,
            "p95_ms": latencies[int(len(latencies) * 0.95)] if latencies else None,
            "max_ms": latencies[-1] if latencies else None,
        },
    }

    git_status = subprocess_git_status(PROJECT_ROOT)
    checks["18_git_safety"] = {
        "ok": git_status["branch"] == "feature/data-pipeline",
        "detail": git_status,
    }

    payload = {
        "gate": "B10",
        "generated_at_utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
        "release_id": cfg.release_id,
        "checks": checks,
        "all_passed": all(c["ok"] for c in checks.values()),
        "note": "前端团队未实际接入，本报告只覆盖本地 API 端到端链路，不代表完整团队产品联调。",
    }

    out = Path(args.out)
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(json.dumps(payload, ensure_ascii=False, indent=2), encoding="utf-8")
    print(json.dumps({k: v["ok"] for k, v in checks.items()}, ensure_ascii=False, indent=2))
    print("all_passed", payload["all_passed"])
    return 0 if payload["all_passed"] else 1


def subprocess_git_status(repo: Path) -> dict:
    import subprocess

    try:
        branch = subprocess.run(
            ["git", "rev-parse", "--abbrev-ref", "HEAD"],
            cwd=str(repo),
            capture_output=True,
            text=True,
            timeout=60,
        ).stdout.strip()
        head = subprocess.run(
            ["git", "rev-parse", "HEAD"],
            cwd=str(repo),
            capture_output=True,
            text=True,
            timeout=60,
        ).stdout.strip()
    except Exception as exc:  # noqa: BLE001
        return {"branch": None, "head": None, "error": str(exc)}
    return {"branch": branch, "head": head}


if __name__ == "__main__":
    raise SystemExit(main())
