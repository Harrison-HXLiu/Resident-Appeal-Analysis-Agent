#!/usr/bin/env python3
"""Phase 3 annotation release CLI. Run with PYTHONNOUSERSITE=1 and the approved Python."""
from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

SCRIPT = Path(__file__).resolve()
PROJECT_ROOT = SCRIPT.parents[1]
REPO_ROOT = SCRIPT.parents[2]
AGENT_ROOT = SCRIPT.parents[4]
sys.path.insert(0, str(PROJECT_ROOT / "src"))

import pandas as pd  # noqa: E402

from national_agent.classification.annotation import (  # noqa: E402
    AnnotationBuildConfig,
    AnnotationError,
    build_annotation_release,
    compute_agreement,
    export_annotation_tasks,
    freeze_golden_test,
    validate_annotation_rows,
)
from national_agent.classification.taxonomy import Taxonomy  # noqa: E402

PHASE3_DIR = AGENT_ROOT / "_phase3_classification_statistics"
DEFAULT_OVERLAY = AGENT_ROOT / "_phase26_recovery_v2" / "overlay" / "rads_phase2_overlay_v2"
DEFAULT_PILOT = AGENT_ROOT / "warehouse" / "releases" / "classification_pilot" / "pilot_all.parquet"
DEFAULT_RELEASE = PHASE3_DIR / "annotation_release"
DEFAULT_TAXONOMY = PROJECT_ROOT / "configs" / "taxonomy_v1_candidate.yaml"
DEFAULT_LOW_FREQUENCY = PROJECT_ROOT / "configs" / "annotation_low_frequency_l2.yaml"


def _write_json(path: Path, value: object) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(value, ensure_ascii=False, indent=2), encoding="utf-8")


def _print(value: object) -> None:
    print(json.dumps(value, ensure_ascii=False, indent=2))


def build_command(args: argparse.Namespace) -> None:
    config = AnnotationBuildConfig(
        dev_rows=args.dev_rows,
        validation_rows=args.validation_rows,
        golden_rows=args.golden_rows,
        review_rows=args.review_rows,
        low_frequency_rows=args.low_frequency_rows,
        ambiguity_rows=args.ambiguity_rows,
        cross_city_rows=args.cross_city_rows,
        cross_time_rows=args.cross_time_rows,
        seed=args.seed,
        max_text_chars=args.max_text_chars,
        max_per_stratum=args.max_per_stratum,
        holdout_city_count=args.holdout_city_count,
        holdout_quarter=args.holdout_quarter,
        min_holdout_city_rows=args.min_holdout_city_rows,
        buffer_multiplier=args.buffer_multiplier,
        min_margin=args.min_margin,
    )
    taxonomy = Taxonomy.load(args.taxonomy)
    pilot = None if args.no_pilot else Path(args.pilot)
    manifest = build_annotation_release(
        args.overlay, args.output, taxonomy, pilot, args.low_frequency, config,
    )
    summary = {
        "release_id": manifest["release_id"],
        "status": manifest["status"],
        "output": str(Path(args.output).resolve()),
        "counts": manifest["counts"],
        "hash_verification": manifest["hash_verification"],
        "leakage_status": manifest["leakage_control"]["status"],
        "legacy_pilot": manifest["legacy_pilot"],
        "manual_annotation_count": manifest["manual_annotation_count"],
    }
    _print(summary)
    if args.summary_json:
        _write_json(Path(args.summary_json), summary)


def export_command(args: argparse.Namespace) -> None:
    manifest = export_annotation_tasks(args.release, args.output, include_preannotation=args.include_preannotation)
    _print(manifest)


def validate_command(args: argparse.Namespace) -> None:
    taxonomy = Taxonomy.load(args.taxonomy)
    annotations = pd.read_csv(args.annotations, dtype=str, keep_default_na=False)
    report = validate_annotation_rows(annotations, args.release, taxonomy)
    _print(report)
    if args.output:
        _write_json(Path(args.output), report)
    if report["status"] != "PASS":
        raise SystemExit(2)


def agreement_command(args: argparse.Namespace) -> None:
    taxonomy = Taxonomy.load(args.taxonomy)
    annotations = pd.read_csv(args.annotations, dtype=str, keep_default_na=False)
    report = compute_agreement(annotations, taxonomy)
    _print(report)
    if args.output:
        _write_json(Path(args.output), report)


def freeze_command(args: argparse.Namespace) -> None:
    taxonomy = Taxonomy.load(args.taxonomy)
    manifest = freeze_golden_test(
        args.release, args.adjudication, args.output, taxonomy, args.annotators,
    )
    _print(manifest)


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=__doc__)
    subparsers = parser.add_subparsers(dest="command", required=True)

    build = subparsers.add_parser("build", help="build a leakage-safe annotation release from RC2 overlay")
    build.add_argument("--overlay", default=str(DEFAULT_OVERLAY))
    build.add_argument("--output", default=str(DEFAULT_RELEASE))
    build.add_argument("--pilot", default=str(DEFAULT_PILOT))
    build.add_argument("--no-pilot", action="store_true", help="do not reconcile the historical pilot")
    build.add_argument("--taxonomy", default=str(DEFAULT_TAXONOMY))
    build.add_argument("--low-frequency", default=str(DEFAULT_LOW_FREQUENCY))
    build.add_argument("--dev-rows", type=int, default=3000)
    build.add_argument("--validation-rows", type=int, default=750)
    build.add_argument("--golden-rows", type=int, default=1600)
    build.add_argument("--review-rows", type=int, default=400)
    build.add_argument("--low-frequency-rows", type=int, default=500)
    build.add_argument("--ambiguity-rows", type=int, default=200)
    build.add_argument("--cross-city-rows", type=int, default=400)
    build.add_argument("--cross-time-rows", type=int, default=400)
    build.add_argument("--seed", type=int, default=20261203)
    build.add_argument("--max-text-chars", type=int, default=4000)
    build.add_argument("--max-per-stratum", type=int, default=1)
    build.add_argument("--holdout-city-count", type=int, default=6)
    build.add_argument("--holdout-quarter", default="2024Q3")
    build.add_argument("--min-holdout-city-rows", type=int, default=20000)
    build.add_argument("--buffer-multiplier", type=float, default=1.5)
    build.add_argument("--min-margin", type=float, default=0.08)
    build.add_argument("--summary-json", default=str(PHASE3_DIR / "GATE3_ANNOTATION_BUILD.json"))
    build.set_defaults(func=build_command)

    export = subparsers.add_parser("export-tasks", help="write blind annotator task CSVs")
    export.add_argument("--release", default=str(DEFAULT_RELEASE))
    export.add_argument("--output", default=str(DEFAULT_RELEASE / "annotation_tasks"))
    export.add_argument("--include-preannotation", action="store_true")
    export.set_defaults(func=export_command)

    validate = subparsers.add_parser("validate", help="validate an annotation CSV against the release")
    validate.add_argument("--release", default=str(DEFAULT_RELEASE))
    validate.add_argument("--annotations", required=True)
    validate.add_argument("--taxonomy", default=str(DEFAULT_TAXONOMY))
    validate.add_argument("--output", default=None)
    validate.set_defaults(func=validate_command)

    agreement = subparsers.add_parser("agreement", help="compute observed agreement and Cohen's kappa")
    agreement.add_argument("--annotations", required=True)
    agreement.add_argument("--taxonomy", default=str(DEFAULT_TAXONOMY))
    agreement.add_argument("--output", default=None)
    agreement.set_defaults(func=agreement_command)

    freeze = subparsers.add_parser("freeze-golden", help="freeze golden test only after full human adjudication")
    freeze.add_argument("--release", default=str(DEFAULT_RELEASE))
    freeze.add_argument("--adjudication", required=True)
    freeze.add_argument("--annotators", nargs="+", required=True, help="two or more independent annotator CSV files")
    freeze.add_argument("--output", default=str(DEFAULT_RELEASE / "golden_test.parquet"))
    freeze.add_argument("--taxonomy", default=str(DEFAULT_TAXONOMY))
    freeze.set_defaults(func=freeze_command)
    return parser


def main() -> None:
    args = build_parser().parse_args()
    try:
        args.func(args)
    except (AnnotationError, FileNotFoundError, ValueError) as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        raise SystemExit(1)


if __name__ == "__main__":
    main()
