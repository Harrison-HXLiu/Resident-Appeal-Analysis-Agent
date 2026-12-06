#!/usr/bin/env python3
"""Build an immutable API gold snapshot from Phase 0 or pipeline aggregates.

Only the designated interpreter may run this script:
  <approved-python> scripts/build_gold.py

No raw source files are opened and no LLM/classification code is imported.
"""

from __future__ import annotations

import argparse
import json
import shutil
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

SCRIPT = Path(__file__).resolve()
PROJECT_ROOT = SCRIPT.parents[2]
NATIONAL_AGENT_ROOT = SCRIPT.parents[1]
SRC = NATIONAL_AGENT_ROOT / "src"
if str(SRC) not in sys.path:
    sys.path.insert(0, str(SRC))

from national_agent.config import get_settings  # noqa: E402
from national_agent.contracts import CONTRACT_NAMES, contract_path  # noqa: E402
from national_agent.statistics.core import report_url  # noqa: E402
from national_agent.statistics.gold import file_sha256, resolve_gold_dir, write_json  # noqa: E402
from national_agent.statistics.phase0 import build_phase0_gold  # noqa: E402
from national_agent.statistics.pipeline import build_pipeline_gold  # noqa: E402
from national_agent.statistics.store import GoldStore  # noqa: E402


def _now() -> str:
    return datetime.now(timezone(timedelta(hours=8))).isoformat(timespec="seconds")


def _pick_report(rows: list[dict[str, Any]], city_name: str, quarter: str, statuses: str | tuple[str, ...]) -> dict[str, Any]:
    accepted = (statuses,) if isinstance(statuses, str) else statuses
    for status in accepted:
        for row in rows:
            report = row["report_json"]
            if report["city"]["name"] == city_name and report["quarter"] == quarter and report["report_status"] == status:
                return report
    for status in accepted:
        for row in rows:
            if row["report_status"] == status:
                return row["report_json"]
    raise RuntimeError(f"no report with status {accepted} available for examples")


def _write_examples(
    bundle: dict[str, Any],
    evidence_dir: Path,
    *,
    report_city: str,
    report_quarter: str,
    missing_city: str,
    missing_quarter: str,
) -> dict[str, Any]:
    examples = evidence_dir / "examples"
    contracts = evidence_dir / "contracts"
    examples.mkdir(parents=True, exist_ok=True)
    contracts.mkdir(parents=True, exist_ok=True)
    for name in CONTRACT_NAMES:
        shutil.copyfile(contract_path(name), contracts / f"{name}_schema.json")

    descriptive = _pick_report(bundle["quarter_rows"], report_city, report_quarter, ("descriptive", "full"))
    try:
        unavailable = _pick_report(bundle["quarter_rows"], missing_city, missing_quarter, "unavailable")
    except RuntimeError:
        unavailable = None
    store = GoldStore(bundle["summary"]["output_dir"])
    descriptive_city = next(
        city for city in store.map_index["cities"]
        if city["name"] == descriptive["city"]["name"] and city["province"] == descriptive["city"]["province"]
    )
    write_json(examples / "city_report_descriptive.json", descriptive)
    unavailable_path = examples / "city_report_unavailable.json"
    if unavailable is not None:
        write_json(unavailable_path, unavailable)
    elif unavailable_path.is_file() and unavailable_path.resolve().parent == examples.resolve():
        unavailable_path.unlink()
    write_json(examples / "map_index.json", store.map_index)
    write_json(examples / "cities.json", store.cities())
    write_json(examples / "city_quarters.json", store.quarters(descriptive_city["city_code"]))
    write_json(examples / "data_release.json", store.data_release())
    write_json(examples / "health.json", store.health())
    write_json(examples / "error_quarter_not_found.json", {
        "error": {
            "code": "quarter_not_found",
            "message": f"unknown quarter '1900-Q1' for city_code '{descriptive_city['city_code']}'",
            "data_snapshot_id": store.data_snapshot_id,
            "city_code": descriptive_city["city_code"],
            "quarter": "1900-Q1",
        }
    })
    write_json(evidence_dir / "build_summary.json", bundle["summary"])
    return {
        "descriptive_report": str((examples / "city_report_descriptive.json").relative_to(PROJECT_ROOT)),
        "descriptive_city_code": descriptive_city["city_code"],
        "descriptive_quarter": descriptive["quarter"],
        "unavailable_report": str(unavailable_path.relative_to(PROJECT_ROOT)) if unavailable is not None else None,
        "unavailable_city_code": next(
            (
                city["city_code"] for city in store.map_index["cities"]
                if city["name"] == unavailable["city"]["name"] and city["province"] == unavailable["city"]["province"]
            ),
            None,
        ) if unavailable is not None else None,
        "unavailable_quarter": unavailable["quarter"] if unavailable is not None else None,
        "report_url": report_url(descriptive_city["city_code"], descriptive["quarter"]),
    }


def _manifest(evidence_dir: Path, project_root: Path = PROJECT_ROOT) -> dict[str, Any]:
    paths = list(evidence_dir.rglob("*"))
    for relative in (
        "national-agent/src/national_agent/contracts",
        "national-agent/src/national_agent/statistics",
        "national-agent/src/national_agent/api",
        "warehouse/gold_api",
    ):
        source_root = project_root / relative
        if source_root.is_dir():
            if relative == "warehouse/gold_api":
                paths.extend(resolve_gold_dir(source_root).rglob("*"))
                pointer = source_root / "CURRENT"
                if pointer.is_file():
                    paths.append(pointer)
            else:
                paths.extend(source_root.rglob("*"))
    for relative in (
        "national-agent/scripts/build_gold.py",
        "national-agent/tests/test_statistics.py",
        "national-agent/tests/test_api.py",
    ):
        path = project_root / relative
        if path.is_file():
            paths.append(path)
    files = []
    seen = set()
    for path in sorted(paths):
        if not path.is_file() or path.name == "manifest.json" or "__pycache__" in path.parts:
            continue
        resolved = path.resolve()
        if resolved in seen:
            continue
        seen.add(resolved)
        files.append({
            "path": str(path.relative_to(project_root)).replace("\\", "/"),
            "bytes": path.stat().st_size,
            "sha256": file_sha256(path),
        })
    manifest = {
        "schema_version": "1.1.0",
        "generated_at": _now(),
        "files": files,
        "note": "Hashes cover task-8 source, tests, API contracts, examples, gold parquet, documentation and validation evidence.",
    }
    write_json(evidence_dir / "manifest.json", manifest)
    return manifest


def main(argv: list[str] | None = None) -> int:
    settings = get_settings()
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--mode", choices=("phase0", "pipeline"), default="phase0")
    parser.add_argument("--project-root", type=Path, default=PROJECT_ROOT)
    parser.add_argument("--phase0-dir", type=Path, default=settings.phase0_dir)
    parser.add_argument("--input-dir", type=Path, default=settings.warehouse_dir / "gold", help="pipeline mode gold input")
    parser.add_argument("--output-dir", type=Path, default=None)
    parser.add_argument("--evidence-dir", type=Path, default=settings.evidence_dir / "api")
    parser.add_argument("--generated-at", default=_now())
    parser.add_argument("--snapshot-id")
    parser.add_argument("--report-city", default="东莞市")
    parser.add_argument("--report-quarter", default="2026-Q2")
    parser.add_argument("--missing-city", default="保山市")
    parser.add_argument("--missing-quarter", default="2015-Q2")
    args = parser.parse_args(argv)

    evidence = args.evidence_dir.resolve()
    output = (args.output_dir or (evidence / "gold" / ("phase0-prototype" if args.mode == "phase0" else "pipeline"))).resolve()
    if args.mode == "phase0":
        bundle = build_phase0_gold(
            args.phase0_dir,
            output,
            generated_at=args.generated_at,
            snapshot_id=args.snapshot_id,
        )
    else:
        bundle = build_pipeline_gold(
            args.input_dir,
            output,
            generated_at=args.generated_at,
            snapshot_id=args.snapshot_id,
        )
    example_info = _write_examples(
        bundle,
        evidence,
        report_city=args.report_city,
        report_quarter=args.report_quarter,
        missing_city=args.missing_city,
        missing_quarter=args.missing_quarter,
    )
    bundle["summary"]["examples"] = example_info
    write_json(evidence / "build_summary.json", bundle["summary"])
    manifest = _manifest(evidence, args.project_root)
    print(json.dumps({
        "data_snapshot_id": bundle["release"]["data_snapshot_id"],
        "mode": args.mode,
        "output_dir": str(output),
        "counts": bundle["release"]["counts"],
        "examples": example_info,
        "manifest_files": len(manifest["files"]),
        "raw_data_scanned": False,
        "llm_called": False,
    }, ensure_ascii=False, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
