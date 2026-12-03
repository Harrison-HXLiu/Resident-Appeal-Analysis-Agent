#!/usr/bin/env python3
"""Phase 1 local classification CLI. Run with PYTHONNOUSERSITE=1."""
from __future__ import annotations

import argparse
import csv
from datetime import date
import json
from pathlib import Path
import shutil
import sys

PROJECT_ROOT = Path(__file__).resolve().parents[1]
WORKSPACE_ROOT = PROJECT_ROOT.parent
sys.path.insert(0, str(PROJECT_ROOT / "src"))

from national_agent.classification.benchmark import measure_real_throughput
from national_agent.classification.dataset import SplitConfig, discover_parquet, grouped_split, input_scope_for_path, stream_sample, validate_training_frame, write_pilot_release
from national_agent.classification.environment import inspect_environment, write_environment_report
from national_agent.classification.gates import check_deepseek_gate, check_embedding_gate
from national_agent.classification.ml import TfidfClassifier
from national_agent.classification.rules import RuleClassifier
from national_agent.classification.taxonomy import Taxonomy

EVIDENCE = WORKSPACE_ROOT / "_phase1_evidence" / "classification"
RELEASE = WORKSPACE_ROOT / "warehouse" / "releases" / "classification_pilot"
DEFAULT_SILVER_INPUT = WORKSPACE_ROOT / "warehouse" / "silver" / "messages"


def write_json(path: Path, value: object) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(value, ensure_ascii=False, indent=2), encoding="utf-8")


def publish_evidence(filename: str, release_dir: Path) -> None:
    """Keep the release self-contained; evidence remains authoritative."""
    destination = release_dir / filename
    shutil.copyfile(EVIDENCE / filename, destination)


def dictionary_command(args: argparse.Namespace) -> None:
    taxonomy = Taxonomy.load(args.taxonomy)
    EVIDENCE.mkdir(parents=True, exist_ok=True)
    rows = taxonomy.dictionary_rows()
    write_json(EVIDENCE / "taxonomy_dictionary.json", {
        "taxonomy_version": taxonomy.version, "taxonomy_status": taxonomy.status,
        "approval_status": taxonomy.approval_status, "is_gold": False, "labels": rows,
    })
    with (EVIDENCE / "taxonomy_dictionary.csv").open("w", encoding="utf-8-sig", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=list(rows[0]))
        writer.writeheader()
        writer.writerows(rows)
    write_json(EVIDENCE / "suzhou13_mapping.json", {
        "mapping_version": taxonomy.suzhou_mapping_version,
        "mapping_status": "candidate_pending_approval", "is_gold": False,
        "mappings": [taxonomy.map_suzhou(item.source_topic) for item in taxonomy.suzhou_mappings],
    })
    print(json.dumps({"status": "ok", "labels": len(rows), "evidence": str(EVIDENCE)}, ensure_ascii=False))


def environment_command(args: argparse.Namespace) -> None:
    report = inspect_environment(args.python)
    report["embedding_gate"] = check_embedding_gate(args.local_model).__dict__
    report["deepseek_gate"] = check_deepseek_gate().__dict__
    write_environment_report(EVIDENCE / "environment_check.json", report)
    print(json.dumps(report, ensure_ascii=False, indent=2))


def sample_command(args: argparse.Namespace) -> None:
    taxonomy = Taxonomy.load(args.taxonomy)
    input_root = Path(args.input) if args.input else DEFAULT_SILVER_INPUT
    paths = discover_parquet(input_root)
    if not paths:
        raise RuntimeError("no silver messages parquet found; pipeline is not ready")
    config = SplitConfig(target_rows=args.target, max_candidates=args.max_candidates, review_candidates=args.review, seed=args.seed, audit_date=args.audit_date)
    try:
        frame, sample_manifest = stream_sample(paths, taxonomy, config)
    except Exception as exc:
        error_manifest = {
            "status": "failed", "input_root": str(input_root), "input_scope": input_scope_for_path(input_root),
            "audit_date": args.audit_date.isoformat(), "error": str(exc),
            "strict_current_errors": 1 if "is_current" in str(exc) else 0,
            "accuracy_claimed": False, "raw_text_in_evidence": False,
        }
        write_json(EVIDENCE / "dataset_manifest.json", error_manifest)
        raise
    splits, split_manifest = grouped_split(frame, config)
    input_scope = input_scope_for_path(input_root)
    release_manifest = write_pilot_release(
        splits, {**sample_manifest, **split_manifest, "input_root": str(input_root), "input_scope": input_scope}, args.release,
    )
    write_json(EVIDENCE / "dataset_manifest.json", release_manifest)
    publish_evidence("dataset_manifest.json", Path(args.release))
    print(json.dumps({"status": sample_manifest["status"], "rows": split_manifest["rows"], "evidence": str(EVIDENCE / "dataset_manifest.json")}, ensure_ascii=False, indent=2))


def train_command(args: argparse.Namespace) -> None:
    import pandas as pd

    taxonomy = Taxonomy.load(args.taxonomy)
    frame = pd.read_parquet(args.input)
    required = {"split", "title_redacted", "body_redacted", "weak_label_id", "review_status"}
    if required - set(frame.columns):
        raise RuntimeError(f"training input missing {sorted(required - set(frame.columns))}")
    validate_training_frame(frame)
    # Training is permitted on weak labels, but evaluation/accuracy is not.
    frame = frame[frame["review_status"] == "pending_review"]
    texts = [f"{row.title_redacted}\n{row.body_redacted}" for row in frame.itertuples()]
    labels = frame["weak_label_id"].astype(str).tolist()
    model = TfidfClassifier(taxonomy, kind=args.model, backend=args.backend, threshold=args.threshold)
    model.fit(texts, labels)
    model.save(args.output)
    dataset_manifest_path = EVIDENCE / "dataset_manifest.json"
    manifest_scope = json.loads(dataset_manifest_path.read_text(encoding="utf-8")).get("input_scope", "unknown") if dataset_manifest_path.exists() else "unknown"
    input_scope = args.input_scope or manifest_scope
    training_evidence = {
        **model.metadata, "taxonomy_status": taxonomy.status, "input_scope": input_scope,
        "training_label_status": "weak_labeled_pending_review", "is_gold": False,
        "accuracy_claimed": False, "artifact": str(Path(args.output)),
        "artifact_sha256": __import__("hashlib").sha256(Path(args.output).read_bytes()).hexdigest(),
    }
    write_json(EVIDENCE / f"model_training_{args.model}.json", training_evidence)
    combined_path = EVIDENCE / "model_training.json"
    combined = json.loads(combined_path.read_text(encoding="utf-8")) if combined_path.exists() else {"models": []}
    combined["models"] = [item for item in combined.get("models", []) if item.get("kind") != args.model and item.get("input_scope") == input_scope] + [training_evidence]
    combined["accuracy_claimed"] = False
    combined["training_label_status"] = "weak_labeled_pending_review"
    combined["input_scope"] = input_scope
    write_json(combined_path, combined)
    publish_evidence("model_training.json", Path(args.output).parent)
    print(json.dumps(model.metadata, ensure_ascii=False, indent=2))


def benchmark_command(args: argparse.Namespace) -> None:
    taxonomy = Taxonomy.load(args.taxonomy)
    input_root = Path(args.input) if args.input else DEFAULT_SILVER_INPUT
    paths = discover_parquet(input_root)
    if not paths:
        raise RuntimeError("no silver messages parquet found; pipeline is not ready")
    input_scope = input_scope_for_path(input_root)
    model_hashes: dict[str, str] = {}
    if args.models:
        training_path = EVIDENCE / "model_training.json"
        if not training_path.exists():
            raise RuntimeError("model_training.json is required to pin benchmark model SHA256")
        training = json.loads(training_path.read_text(encoding="utf-8"))
        candidates = [item for item in training.get("models", []) if item.get("input_scope") == input_scope]
        for model_path in args.models:
            resolved = str(Path(model_path).resolve())
            matches = [item for item in candidates if str(Path(item.get("artifact", "")).resolve()) == resolved]
            if len(matches) != 1 or not matches[0].get("artifact_sha256"):
                raise RuntimeError(f"no unique trusted SHA256 record for {input_scope} model: {model_path}")
            model_hashes[resolved] = str(matches[0]["artifact_sha256"])
    report = measure_real_throughput(paths, taxonomy, sizes=args.sizes, output_dir=EVIDENCE, rule=args.rule, model_paths=args.models, batch_size=args.batch_size, input_scope=input_scope, model_hashes=model_hashes)
    publish_evidence("throughput_benchmark.json", RELEASE)
    print(json.dumps(report, ensure_ascii=False, indent=2))


def rule_command(args: argparse.Namespace) -> None:
    taxonomy = Taxonomy.load(args.taxonomy)
    classifier = RuleClassifier(taxonomy, args.rule)
    texts = [args.text] if args.text else [line.rstrip("\n") for line in sys.stdin if line.strip()]
    results = [classifier.classify(text, None).to_dict() for text in texts]
    print(json.dumps(results, ensure_ascii=False, indent=2))


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--taxonomy", default=str(PROJECT_ROOT / "configs" / "taxonomy.yaml"))
    subparsers = parser.add_subparsers(dest="command", required=True)
    dictionary = subparsers.add_parser("dictionary", help="write versioned dictionary and Suzhou mapping evidence")
    dictionary.set_defaults(func=dictionary_command)
    environment = subparsers.add_parser("env-check", help="inspect local packages/GPU/model cache without network")
    environment.add_argument("--python", default=sys.executable)
    environment.add_argument("--local-model", default=None)
    environment.set_defaults(func=environment_command)
    sample = subparsers.add_parser("sample", help="stream real silver Parquet into leakage-safe weak-label pilot")
    sample.add_argument("--input", default=None, help="default: warehouse/silver/messages (input_scope=pipeline_full)")
    sample.add_argument("--release", default=str(RELEASE))
    sample.add_argument("--target", type=int, default=2500)
    sample.add_argument("--max-candidates", type=int, default=3000)
    sample.add_argument("--review", type=int, default=400)
    sample.add_argument("--seed", type=int, default=20261201)
    sample.add_argument("--audit-date", type=date.fromisoformat, default=date(2026, 12, 1))
    sample.set_defaults(func=sample_command)
    train = subparsers.add_parser("train", help="fit local TF-IDF model on weak labels; never report accuracy")
    train.add_argument("--input", default=str(RELEASE / "train.parquet"))
    train.add_argument("--output", default=str(RELEASE / "weak_label_model.pkl"))
    train.add_argument("--model", choices=["logistic_regression", "linear_svc"], default="logistic_regression")
    train.add_argument("--backend", choices=["auto", "sklearn", "numpy"], default="auto")
    train.add_argument("--threshold", type=float, default=0.35)
    train.add_argument("--input-scope", default=None, help="override scope recorded from dataset_manifest.json")
    train.set_defaults(func=train_command)
    benchmark = subparsers.add_parser("benchmark", help="measure 10k/100k real silver throughput")
    benchmark.add_argument("--input", default=None, help="default: warehouse/silver/messages (input_scope=pipeline_full)")
    benchmark.add_argument("--sizes", nargs="+", type=int, default=[10000, 100000])
    benchmark.add_argument("--rule", choices=["A", "B"], default="B")
    benchmark.add_argument("--models", nargs="*", default=[], help="local TF-IDF model artifacts to benchmark after the rule backend")
    benchmark.add_argument("--batch-size", type=int, default=512)
    benchmark.set_defaults(func=benchmark_command)
    rule = subparsers.add_parser("rule", help="classify local text with rule A/B (no network)")
    rule.add_argument("--rule", choices=["A", "B"], default="B")
    rule.add_argument("--text", default=None)
    rule.set_defaults(func=rule_command)
    return parser


def main() -> None:
    parser = build_parser()
    args = parser.parse_args()
    args.func(args)


if __name__ == "__main__":
    main()
