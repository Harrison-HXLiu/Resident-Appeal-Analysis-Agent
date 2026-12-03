#!/usr/bin/env python3
"""Local CLI for the Phase 3 team interface contract."""
from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

SCRIPT = Path(__file__).resolve()
PROJECT_ROOT = SCRIPT.parents[1]
sys.path.insert(0, str(PROJECT_ROOT / "src"))

from national_agent.interfaces import (  # noqa: E402
    ERROR_CODES,
    INTERFACE_VERSION,
    InterfaceError,
    clean_and_validate_batch,
    export_classification_inputs,
    get_city_quarter_fact_pack,
    get_national_fact_pack,
    get_quality_status,
    get_task_status,
    list_candidate_versions,
    query_metric,
    register_incremental_batch,
    writeback_classification_results,
)


def _print(payload: dict, compact: bool) -> None:
    print(json.dumps(payload, ensure_ascii=False, indent=None if compact else 2))


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", default=None, help="Agent root; defaults to the local Phase 3 root")
    parser.add_argument("--compact", action="store_true", help="Print single-line JSON")
    sub = parser.add_subparsers(dest="command", required=True)

    ingest = sub.add_parser("ingest-batch", help="Validate a synthetic incremental batch (contract-only)")
    ingest.add_argument("--request", required=True, help="Path to a JSON request file")

    clean = sub.add_parser("clean", help="Query cleaning status for a registered batch (contract-only)")
    clean.add_argument("--task", required=True)

    sub.add_parser("candidates", help="List candidate versions")

    export = sub.add_parser("export-inputs", help="Export masked classification inputs to controlled local storage")
    export.add_argument("--limit", type=int, default=1000)
    export.add_argument("--output-name", default="classification_input_export.parquet")
    export.add_argument("--confirm-masked-local-export", action="store_true")

    writeback = sub.add_parser("writeback", help="Write back weak-label pilot classification results")
    writeback.add_argument("--results", required=True)

    metric = sub.add_parser("metric", help="Query a deterministic statistics metric")
    metric.add_argument("--metric", required=True)
    metric.add_argument("--region-type", required=True, choices=["national", "province", "city"])
    metric.add_argument("--region-id", default=None)
    metric.add_argument("--period", default=None)

    city = sub.add_parser("city-pack", help="Build a city-quarter fact pack")
    city.add_argument("--city", required=True)
    city.add_argument("--quarter", required=True)

    sub.add_parser("national-pack", help="Build a national fact pack")

    task = sub.add_parser("task", help="Query a task record")
    task.add_argument("--task", required=True)

    sub.add_parser("quality", help="Query quality and validation status")
    sub.add_parser("contract", help="Print interface versions, error codes and boundaries")

    args = parser.parse_args()
    root = args.root
    try:
        if args.command == "ingest-batch":
            request = json.loads(Path(args.request).read_text(encoding="utf-8"))
            result = register_incremental_batch(request, root=root)
        elif args.command == "clean":
            result = clean_and_validate_batch(args.task, root=root)
        elif args.command == "candidates":
            result = list_candidate_versions(root=root)
        elif args.command == "export-inputs":
            if not args.confirm_masked_local_export:
                result = {
                    "status": "error", "error_code": "UNAUTHORIZED_DATA",
                    "message": "masked resident text export requires --confirm-masked-local-export",
                    "detail": "controlled local storage only; never return text through the interface",
                }
            else:
                result = export_classification_inputs(args.limit, root=root, output_name=args.output_name)
        elif args.command == "writeback":
            result = writeback_classification_results(args.results, root=root)
        elif args.command == "metric":
            result = query_metric(args.metric, args.region_type, args.region_id, args.period, root=root)
        elif args.command == "city-pack":
            result = get_city_quarter_fact_pack(args.city, args.quarter, root=root)
        elif args.command == "national-pack":
            result = get_national_fact_pack(root=root)
        elif args.command == "task":
            result = get_task_status(args.task, root=root)
        elif args.command == "quality":
            result = get_quality_status(root=root)
        else:
            result = {
                "status": "ok",
                "interface_version": INTERFACE_VERSION,
                "data": {
                    "error_codes": ERROR_CODES,
                    "commands": [
                        "ingest-batch", "clean", "candidates", "export-inputs", "writeback",
                        "metric", "city-pack", "national-pack", "task", "quality",
                    ],
                    "implemented": [
                        "candidate_version_query", "classification_input_export",
                        "classification_result_writeback", "statistics_query",
                        "city_quarter_fact_pack", "national_fact_pack", "task_status", "quality_status",
                    ],
                    "contract_only": ["incremental_ingestion", "cleaning_validation"],
                    "boundaries": {
                        "formal_national_classification": False,
                        "golden_labels": False,
                        "raw_text_accepted": False,
                        "network_service": False,
                        "approval_status": "PENDING_APPROVAL",
                    },
                },
            }
    except InterfaceError as exc:
        _print({"status": "error", "error_code": exc.code, "message": ERROR_CODES[exc.code], "detail": exc.detail}, args.compact)
        return 2
    except Exception as exc:
        _print({"status": "error", "error_code": "INVALID_REQUEST", "message": "unexpected interface failure",
                "detail": f"{type(exc).__name__}: {exc}"}, args.compact)
        return 2
    _print(result, args.compact)
    return 0 if result.get("status") == "ok" else 1


if __name__ == "__main__":
    raise SystemExit(main())
