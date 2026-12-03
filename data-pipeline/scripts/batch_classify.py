#!/usr/bin/env python3
"""Run resumable Phase 3 pilot batch classification over masked appeal rows."""
from __future__ import annotations

import argparse
import hashlib
import json
import sys
from pathlib import Path
from typing import Any, Iterable, Iterator, Sequence

SCRIPT = Path(__file__).resolve()
PROJECT_ROOT = SCRIPT.parents[1]
AGENT_ROOT = SCRIPT.parents[4]
sys.path.insert(0, str(PROJECT_ROOT / "src"))

import pandas as pd  # noqa: E402

from national_agent.classification.inference import (  # noqa: E402
    BatchInferenceConfig,
    ClassificationBatchRunner,
)
from national_agent.classification.ml import TfidfClassifier  # noqa: E402
from national_agent.classification.rules import RuleClassifier  # noqa: E402
from national_agent.classification.taxonomy import Taxonomy  # noqa: E402

PHASE3 = AGENT_ROOT / "_phase3_classification_statistics"
DEFAULT_TAXONOMY = PROJECT_ROOT / "configs" / "taxonomy_v1_candidate.yaml"
DEFAULT_OVERLAY = AGENT_ROOT / "_phase26_recovery_v2" / "overlay" / "rads_phase2_overlay_v2"
REQUIRED_COLUMNS = (
    "message_id", "content_hash", "title_masked", "content_masked",
    "privacy_version", "classification_input_hash",
)


class RulePredictor:
    def __init__(self, classifier: RuleClassifier):
        self.classifier = classifier
        self.model_version = classifier.model_version
        self.taxonomy = classifier.taxonomy

    def predict(self, texts: Sequence[str]) -> list:
        return [self.classifier.classify(text, None) for text in texts]


def _parquet_batches(path: Path, batch_size: int, limit: int | None) -> Iterator[list[dict[str, Any]]]:
    if path.is_dir():
        import pyarrow.dataset as dataset

        remaining = limit
        scanner = dataset.dataset(str(path), format="parquet", exclude_invalid_files=True).scanner(
            columns=list(REQUIRED_COLUMNS), batch_size=batch_size,
        )
        for batch in scanner.to_batches():
            rows = batch.to_pylist()
            if remaining is not None:
                if remaining <= 0:
                    break
                rows = rows[:remaining]
                remaining -= len(rows)
            if rows:
                yield rows
        return
    frame = pd.read_parquet(path, columns=list(REQUIRED_COLUMNS))
    if limit is not None:
        frame = frame.head(limit)
    for start in range(0, len(frame), batch_size):
        yield frame.iloc[start:start + batch_size].to_dict("records")


def _load_predictor(args: argparse.Namespace, taxonomy: Taxonomy):
    if args.backend == "rule":
        return RulePredictor(RuleClassifier(taxonomy, rule=args.rule))
    model_path = Path(args.model)
    digest = None
    if args.model_sha256:
        digest = args.model_sha256
    model = TfidfClassifier.load(model_path, expected_sha256=digest)
    if model.taxonomy.version != taxonomy.version:
        raise SystemExit(f"model taxonomy {model.taxonomy.version} != {taxonomy.version}")
    return model


def _input_fingerprint(path: Path, limit: int | None) -> str:
    digest = hashlib.sha256()
    digest.update(f"limit={limit}|columns={','.join(REQUIRED_COLUMNS)}".encode("utf-8"))
    if path.is_file():
        digest.update(path.read_bytes())
        return digest.hexdigest()
    for item in sorted(path.rglob("*.parquet")):
        stat = item.stat()
        digest.update(f"{item.relative_to(path).as_posix()}|{stat.st_size}|{stat.st_mtime_ns}\n".encode("utf-8"))
    return digest.hexdigest()


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--input", default=str(DEFAULT_OVERLAY), help="masked parquet file or overlay directory")
    parser.add_argument("--output", required=True)
    parser.add_argument("--backend", choices=("rule", "tfidf"), default="rule")
    parser.add_argument("--rule", choices=("A", "B"), default="B")
    parser.add_argument("--model", default="")
    parser.add_argument("--model-sha256", default="")
    parser.add_argument("--taxonomy", default=str(DEFAULT_TAXONOMY))
    parser.add_argument("--batch-size", type=int, default=500)
    parser.add_argument("--max-text-chars", type=int, default=4000)
    parser.add_argument("--device", choices=("cpu", "cuda", "auto"), default="cpu")
    parser.add_argument("--limit", type=int, default=None)
    parser.add_argument("--run-id", default="")
    args = parser.parse_args()

    if args.backend == "tfidf" and not args.model:
        raise SystemExit("--model is required for the tfidf backend")
    input_path = Path(args.input)
    if not input_path.exists():
        raise SystemExit(f"input not found: {input_path}")
    taxonomy = Taxonomy.load(args.taxonomy)
    predictor = _load_predictor(args, taxonomy)
    run_id = args.run_id or hashlib.sha256(
        f"{input_path.resolve()}|{args.limit}|{args.backend}|{args.rule}|{predictor.model_version}|{taxonomy.version}".encode("utf-8")
    ).hexdigest()[:16]
    config = BatchInferenceConfig(
        batch_size=args.batch_size, max_text_chars=args.max_text_chars, device=args.device,
    )
    runner = ClassificationBatchRunner(predictor, taxonomy, config)
    manifest = runner.run(
        _parquet_batches(input_path, args.batch_size, args.limit),
        args.output, run_id=run_id,
        input_fingerprint=_input_fingerprint(input_path, args.limit),
    )
    print(json.dumps({
        "run_id": run_id,
        "processed_rows": manifest["processed_rows"],
        "cache_hits": manifest["cache_hits"],
        "shards": len(manifest["shards"]),
        "elapsed_seconds": manifest["elapsed_seconds"],
        "status": manifest["status"],
        "output": str(Path(args.output).resolve()),
    }, ensure_ascii=False, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
