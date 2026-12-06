#!/usr/bin/env python3
"""Build versioned report fact packs from deterministic statistics outputs."""
from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

SCRIPT = Path(__file__).resolve()
PROJECT_ROOT = SCRIPT.parents[1]
AGENT_ROOT = SCRIPT.parents[4]
sys.path.insert(0, str(PROJECT_ROOT / "src"))

import polars as pl  # noqa: E402

from national_agent.reporting.fact_packs import (  # noqa: E402
    build_city_quarter_fact_pack,
    build_national_fact_pack,
    validate_fact_pack,
    write_fact_pack,
)
from national_agent.statistics.engine import metric_registry  # noqa: E402

PHASE3 = AGENT_ROOT / "_phase3_classification_statistics"
DEFAULT_STATS = PHASE3 / "statistics_results"
DEFAULT_OUTPUT = PHASE3 / "report_fact_packs"


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest="command", required=True)
    catalog = sub.add_parser("catalog", help="write REPORT_METRIC_CATALOG.csv")
    catalog.add_argument("--output", default=str(DEFAULT_OUTPUT))
    national = sub.add_parser("national", help="write a national fact pack")
    national.add_argument("--stats", default=str(DEFAULT_STATS))
    national.add_argument("--output", default=str(DEFAULT_OUTPUT))
    city = sub.add_parser("city", help="write a city-quarter fact pack")
    city.add_argument("--stats", default=str(DEFAULT_STATS))
    city.add_argument("--city", required=True)
    city.add_argument("--quarter", required=True)
    city.add_argument("--output", default=str(DEFAULT_OUTPUT))
    check = sub.add_parser("validate", help="validate an existing fact pack JSON")
    check.add_argument("--path", required=True)
    args = parser.parse_args()

    if args.command == "catalog":
        output = Path(args.output)
        output.mkdir(parents=True, exist_ok=True)
        from dataclasses import asdict

        frame = pl.DataFrame([asdict(item) for item in metric_registry()])
        target = output / "REPORT_METRIC_CATALOG.csv"
        frame.write_csv(target)
        print(json.dumps({"catalog": str(target), "metrics": frame.height}, ensure_ascii=False, indent=2))
        return 0
    if args.command == "national":
        output = Path(args.output)
        pack = build_national_fact_pack(args.stats)
        target = output / "national_fact_pack.json"
        write_fact_pack(pack, target)
        print(json.dumps({"fact_pack": str(target), "fact_pack_id": pack["fact_pack_id"]}, ensure_ascii=False, indent=2))
        return 0
    if args.command == "city":
        output = Path(args.output) / f"city_{args.city}_{args.quarter}.json"
        pack = build_city_quarter_fact_pack(args.stats, args.city, args.quarter)
        write_fact_pack(pack, output)
        print(json.dumps({"fact_pack": str(output), "fact_pack_id": pack["fact_pack_id"],
                          "coverage_status": pack["data_coverage"]["coverage_status"]}, ensure_ascii=False, indent=2))
        return 0
    pack = json.loads(Path(args.path).read_text(encoding="utf-8"))
    validate_fact_pack(pack)
    print(json.dumps({"status": "VALID", "path": args.path}, ensure_ascii=False, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
