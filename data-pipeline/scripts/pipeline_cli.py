from __future__ import annotations

import argparse
import json
import logging
import sys
from pathlib import Path

SCRIPT_DIR = Path(__file__).resolve().parent
PROJECT_ROOT = SCRIPT_DIR.parents[1]
SRC_DIR = PROJECT_ROOT / "national-agent" / "src"
if str(SRC_DIR) not in sys.path:
    sys.path.insert(0, str(SRC_DIR))

from national_agent.pipeline.engine import PipelineRunner  # noqa: E402
from national_agent.pipeline.schema import REQUIRED_SILVER_FIELDS, validate_silver_schema  # noqa: E402
from national_agent.registries.build import build_registries  # noqa: E402


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="National Phase1 streaming data pipeline")
    parser.add_argument("--project-root", type=Path, default=PROJECT_ROOT)
    parser.add_argument("--phase0-dir", type=Path, default=None)
    parser.add_argument("--warehouse-dir", type=Path, default=None)
    parser.add_argument("--evidence-dir", type=Path, default=None)
    parser.add_argument("--config", type=Path, default=PROJECT_ROOT / "national-agent" / "configs" / "pipeline.yaml")
    subparsers = parser.add_subparsers(dest="command", required=True)
    subparsers.add_parser("build-registries", help="Build or refresh the seven registry manifests")
    run = subparsers.add_parser("run", help="Run streaming ingest, dedupe/version, enrichment, gold and release")
    run.add_argument("--sample", action="store_true", help="Run a four-file bounded sample in the evidence sample directory")
    run.add_argument("--force", action="store_true", help="Reprocess selected files even when checkpoint state matches")
    run.add_argument("--finalize-only", action="store_true", help="Reuse valid checkpoint/silver files and rebuild dedupe/enriched/gold/releases without raw re-ingest")
    run.add_argument("--max-files", type=int, default=None)
    run.add_argument("--max-records-per-file", type=int, default=None)
    validate = subparsers.add_parser("validate", help="Validate manifests, silver interface and release outputs")
    validate.add_argument("--sample", action="store_true")
    return parser


def _paths(args: argparse.Namespace, sample: bool = False) -> tuple[Path, Path, Path]:
    root = args.project_root.resolve()
    phase0 = (args.phase0_dir or root / "_phase0_audit").resolve()
    if sample:
        warehouse = (args.warehouse_dir or root / "_phase1_evidence" / "pipeline" / "sample" / "warehouse").resolve()
        evidence = (args.evidence_dir or root / "_phase1_evidence" / "pipeline" / "sample" / "evidence").resolve()
    else:
        warehouse = (args.warehouse_dir or root / "warehouse").resolve()
        evidence = (args.evidence_dir or root / "_phase1_evidence" / "pipeline").resolve()
    return phase0, warehouse, evidence


def _configure_logging(evidence_dir: Path) -> None:
    evidence_dir.mkdir(parents=True, exist_ok=True)
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(message)s",
        handlers=[logging.StreamHandler(sys.stdout), logging.FileHandler(evidence_dir / "pipeline.log", encoding="utf-8")],
        force=True,
    )


def _validate(warehouse: Path, evidence: Path) -> dict:
    import pyarrow.parquet as pq

    required_manifests = [
        "source_file_registry.csv",
        "platform_registry.csv",
        "city_registry.csv",
        "department_registry.csv",
        "source_city_mapping.csv",
        "mapping_conflicts.csv",
        "mapping_review_queue.csv",
    ]
    missing = [name for name in required_manifests if not (warehouse / "manifests" / name).is_file()]
    if missing:
        raise FileNotFoundError(f"missing manifests: {missing}")
    silver_files = sorted((warehouse / "silver" / "messages").glob("**/*.parquet"))
    if not silver_files:
        raise FileNotFoundError("no silver message Parquet files")
    silver_rows = 0
    for path in silver_files:
        parquet = pq.ParquetFile(path)
        validate_silver_schema(parquet.schema_arrow)
        silver_rows += parquet.metadata.num_rows
    for relative in (
        "gold/city_quarter/part-00000.parquet",
        "gold/map_index/part-00000.parquet",
        "releases/catalog.parquet",
        "releases/current_message_index.parquet",
    ):
        if not (warehouse / relative).is_file():
            raise FileNotFoundError(relative)
    temp_files = [
        str(path)
        for directory in (warehouse / "bronze", warehouse / "silver", warehouse / "enriched", warehouse / "gold")
        if directory.exists()
        for path in directory.rglob("*.tmp")
    ]
    if (warehouse / "releases").exists():
        temp_files.extend(str(path) for path in (warehouse / "releases").glob("*.tmp"))
    if temp_files:
        raise RuntimeError(f"unfinished temporary files remain: {temp_files[:20]}")
    result = {
        "valid": True,
        "manifests": required_manifests,
        "silver_files": len(silver_files),
        "silver_rows": silver_rows,
        "required_silver_fields": REQUIRED_SILVER_FIELDS,
        "temporary_files": temp_files,
        "warehouse": str(warehouse),
        "evidence": str(evidence),
    }
    (evidence / "validation.json").write_text(json.dumps(result, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    return result


def main(argv: list[str] | None = None) -> int:
    args = _parser().parse_args(argv)
    phase0, warehouse, evidence = _paths(args, sample=getattr(args, "sample", False))
    _configure_logging(evidence)
    if args.command == "build-registries":
        config = json.loads(args.config.read_text(encoding="utf-8"))
        result = build_registries(
            args.project_root.resolve(),
            phase0,
            warehouse,
            evidence,
            config.get("mapping_version", "mapping-v0.1"),
            config.get("pipeline_version", "phase1-v0.1"),
            config.get("source_priority", {}),
        )
    elif args.command == "run":
        runner = PipelineRunner(
            args.project_root.resolve(),
            phase0,
            warehouse,
            evidence,
            args.config,
            sample=args.sample,
            force=args.force,
            max_files=args.max_files,
            max_records_per_file=args.max_records_per_file,
        )
        result = runner.run(finalize_only=args.finalize_only)
        if args.sample or args.max_files is not None or args.max_records_per_file is not None:
            result["validation"] = _validate(warehouse, evidence)
    else:
        result = _validate(warehouse, evidence)
    print(json.dumps(result, ensure_ascii=False, indent=2), flush=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
