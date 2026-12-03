#!/usr/bin/env python3
"""Run Phase 3 weak-supervision classification experiments from an annotation release."""
from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

SCRIPT = Path(__file__).resolve()
PROJECT_ROOT = SCRIPT.parents[1]
AGENT_ROOT = SCRIPT.parents[4]
sys.path.insert(0, str(PROJECT_ROOT / "src"))

import pandas as pd  # noqa: E402

from national_agent.classification.experiments import (  # noqa: E402
    ExperimentConfig,
    run_weak_supervision_experiment,
)
from national_agent.classification.taxonomy import Taxonomy  # noqa: E402

PHASE3 = AGENT_ROOT / "_phase3_classification_statistics"
DEFAULT_RELEASE = PHASE3 / "annotation_release"
DEFAULT_OUTPUT = PHASE3 / "classification_experiments"
DEFAULT_TAXONOMY = PROJECT_ROOT / "configs" / "taxonomy_v1_candidate.yaml"


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--release", default=str(DEFAULT_RELEASE))
    parser.add_argument("--output", default=str(DEFAULT_OUTPUT))
    parser.add_argument("--taxonomy", default=str(DEFAULT_TAXONOMY))
    parser.add_argument("--seed", type=int, default=20261203)
    parser.add_argument("--random-state", type=int, default=42)
    parser.add_argument("--max-text-chars", type=int, default=4000)
    args = parser.parse_args()

    release = Path(args.release)
    dev = pd.read_parquet(release / "dev.parquet")
    validation = pd.read_parquet(release / "validation.parquet")
    manifest_path = release / "annotation_dataset_manifest.json"
    manifest = json.loads(manifest_path.read_text(encoding="utf-8")) if manifest_path.is_file() else None
    taxonomy = Taxonomy.load(args.taxonomy)
    result = run_weak_supervision_experiment(
        dev, validation, taxonomy, args.output,
        ExperimentConfig(seed=args.seed, random_state=args.random_state, max_text_chars=args.max_text_chars),
        annotation_manifest=manifest,
    )
    summary = {
        "status": result["status"],
        "evaluation_status": result["evaluation_status"],
        "models": [
            {
                "model_id": item["model_id"],
                "coverage": item["coverage"],
                "accuracy": item["accuracy"],
                "macro_f1": item["macro_f1"],
                "micro_f1": item["micro_f1"],
            }
            for item in result["models"]
        ],
        "output": str(Path(args.output).resolve()),
        "golden_candidate_used": result["golden_candidate_used"],
    }
    print(json.dumps(summary, ensure_ascii=False, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
