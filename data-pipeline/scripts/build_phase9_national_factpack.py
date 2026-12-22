#!/usr/bin/env python3
"""Build Phase 9 national report factpack, rendered reports and validation report.

Offline, deterministic, never calls external APIs, never writes into release_dir.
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

from national_agent.phase42.report_v9.exporters import render_html, render_markdown  # noqa: E402
from national_agent.phase42.report_v9.factpack_builder import build_factpack, save_factpack  # noqa: E402
from national_agent.phase42.report_v9.renderer import render_report  # noqa: E402
from national_agent.phase42.report_v9.validate import validate_report  # noqa: E402


def _resolve_formats(raw: str) -> set[str]:
    aliases = {"md": "markdown", "htm": "html", "json": "json", "markdown": "markdown", "html": "html"}
    out = set()
    for part in str(raw).split(","):
        p = part.strip().lower()
        if not p:
            continue
        if p not in aliases:
            raise ValueError(f"Unsupported export format {part!r}; choose from json,markdown,html")
        out.add(aliases[p])
    return out or {"json"}


def main() -> int:
    default_tax = PROJECT_ROOT / "configs" / "taxonomy_phase83_v02.yaml"
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--release-dir", required=True, help="Release package root (read-only)")
    parser.add_argument("--master-csv", required=True, help="CITY_PROFILE_289_SIX_DIM_MASTER CSV path (read-only)")
    parser.add_argument("--taxonomy", default=str(default_tax), help="taxonomy_phase83_v02.yaml path")
    parser.add_argument("--semantic-json", required=True, help="SEMANTIC_EVIDENCE_PUBLIC_V1.json path (never controlled trace)")
    parser.add_argument("--out-dir", required=True, help="Output directory for factpack, reports and VALIDATION_REPORT.json")
    parser.add_argument("--period", default=None, help="Optional override for default period (e.g. 2025-ALL, 2025-H1)")
    parser.add_argument("--export-formats", default="json,markdown,html", help="Comma-separated subset of json,markdown,html")
    parser.add_argument("--city-master-version", default=None, help="Optional master version label override")
    args = parser.parse_args()

    release_dir = Path(args.release_dir).resolve()
    master_csv = Path(args.master_csv).resolve()
    taxonomy = Path(args.taxonomy).resolve()
    semantic_json = Path(args.semantic_json).resolve()
    out_dir = Path(args.out_dir).resolve()

    # Guard: never write into the release package or overwrite input files
    if out_dir == release_dir or release_dir in out_dir.parents:
        raise ValueError(f"--out-dir ({out_dir}) must not be inside release_dir ({release_dir})")
    for input_file in (master_csv, taxonomy, semantic_json):
        if input_file == out_dir:
            raise ValueError(f"--out-dir collides with input file {input_file}")

    formats = _resolve_formats(args.export_formats)
    out_dir.mkdir(parents=True, exist_ok=True)

    t0 = time.time()
    kw = {}
    if args.city_master_version:
        kw["city_master_version"] = args.city_master_version
    factpack = build_factpack(
        release_dir=release_dir,
        master_csv=master_csv,
        taxonomy_yaml=taxonomy,
        semantic_json=semantic_json,
        default_period=args.period,
        **kw,
    )
    t1 = time.time()
    factpack_path = out_dir / "NATIONAL_REPORT_FACTPACK_V1.json"
    fp_sha = save_factpack(factpack, factpack_path)

    default_period = factpack["default_period"]
    periods_to_validate = list(dict.fromkeys([default_period] + list(factpack["available_periods"])))

    validation_results = {}
    written_files = [str(factpack_path)]
    for p in periods_to_validate:
        report = render_report(factpack, p)
        val = validate_report(report, factpack)
        validation_results[p] = val
        if p == default_period or p in factpack["available_periods"]:
            if "json" in formats:
                jp = out_dir / f"national_report_{p}.json"
                jp.write_text(json.dumps(report, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
                written_files.append(str(jp))
            if "markdown" in formats:
                mp = out_dir / f"national_report_{p}.md"
                mp.write_text(render_markdown(report), encoding="utf-8")
                written_files.append(str(mp))
            if "html" in formats:
                hp = out_dir / f"national_report_{p}.html"
                hp.write_text(render_html(report), encoding="utf-8")
                written_files.append(str(hp))

    all_pass = all(v["status"] == "PASS" for v in validation_results.values())
    summary = {
        "schema": "rads-phase9-national-report-validation-summary-v1",
        "default_period": default_period,
        "factpack_sha256": fp_sha,
        "factpack_build_seconds": round(t1 - t0, 3),
        "available_periods": list(factpack["available_periods"]),
        "periods_tested": periods_to_validate,
        "all_pass": all_pass,
        "export_formats": sorted(formats),
        "results": validation_results,
        "written_files": written_files,
    }
    val_path = out_dir / "VALIDATION_REPORT.json"
    val_path.write_text(json.dumps(summary, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")

    brief = {
        "default_period": default_period,
        "available_periods_count": len(factpack["available_periods"]),
        "factpack_sha256": fp_sha,
        "all_pass": all_pass,
        "han_char_counts": {p: validation_results[p]["stats"]["han_char_count"] for p in periods_to_validate},
        "factpack_path": str(factpack_path),
        "validation_report_path": str(val_path),
        "total_seconds": round(time.time() - t0, 2),
    }
    print(json.dumps(brief, ensure_ascii=False, indent=2))
    return 0 if all_pass else 1


if __name__ == "__main__":
    raise SystemExit(main())
