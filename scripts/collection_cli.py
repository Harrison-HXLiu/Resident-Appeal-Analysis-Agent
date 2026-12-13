#!/usr/bin/env python3
"""Phase-8 collection CLI: offline-safe by default.

Examples:
  python scripts/collection_cli.py validate-candidates --workspace E:/居民政治诉求分析AGENT
  python scripts/collection_cli.py build-source-registry --inventory ... --out ...
  python scripts/collection_cli.py run-monthly --runtime runtime --drop-root runtime/drop
"""
from __future__ import annotations

import argparse
import csv
import json
import sys
from dataclasses import asdict
from datetime import datetime
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(PROJECT_ROOT))

from collection.adapters import FixtureTransport, make_adapter  # noqa: E402
from collection.importers import validate_batch_file  # noqa: E402
from collection.legacy_audit import audit_legacy_tree  # noqa: E402
from collection.models import JobStatus, JobWindow  # noqa: E402
from collection.pipeline import MonthlyPipeline  # noqa: E402
from collection.registry import (audit_authorization_evidence, build_source_registry,  # noqa: E402
                                 load_aggregate_sources, load_import_sources, load_specs,
                                 static_validate)
from collection.scan_audit import audit_scan_dir, audit_scan_manifest  # noqa: E402
from collection.scheduler import Scheduler  # noqa: E402
from collection.warehouse import HistoricalIndex  # noqa: E402

CONFIG = PROJECT_ROOT / "configs" / "adapters.yaml"


def _write_json(path: Path, payload: object) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(payload, ensure_ascii=False, indent=2, sort_keys=True, default=str),
                    encoding="utf-8")


def cmd_validate_candidates(args: argparse.Namespace) -> int:
    specs = load_specs(args.config, args.evidence_dir)
    rows, blockers = [], []
    out_dir = Path(args.out)
    out_dir.mkdir(parents=True, exist_ok=True)
    for spec in specs.values():
        check = static_validate(spec, Path(args.workspace))
        rows.append({"source_id": spec.source_id, "city": spec.city, "structure": spec.structure,
                     "access_state": spec.access_state, "blocker_code": spec.blocker_code,
                     "legacy_code": spec.legacy_code, "validation_status": check["validation_status"],
                     "checks": json.dumps(check["checks"], ensure_ascii=False, sort_keys=True),
                     "errors": "; ".join(check["errors"])})
        blockers.append({"source_id": spec.source_id, "blocker_code": spec.blocker_code,
                         "required_evidence": "甲方/平台书面授权、允许端点、频率、字段、留存与历史回复刷新范围"})
    with (out_dir / "candidate_adapter_validation.csv").open("w", encoding="utf-8-sig", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=list(rows[0]) if rows else ["source_id"])
        writer.writeheader()
        writer.writerows(rows)
    _write_json(out_dir / "candidate_blockers.json", blockers)
    audit = audit_authorization_evidence(Path(args.workspace), args.config)
    _write_json(out_dir / "authorization_evidence_audit.json", audit)
    static_ok = 0
    for row in rows:
        checks = json.loads(row["checks"])
        static_ok += int(all(value for key, value in checks.items() if key != "authorization_explicit"))
    result = {"adapters": len(rows), "blocked": sum(1 for row in blockers),
              "static_checks_pass": static_ok,
              "authorized": sum(1 for row in rows if row["validation_status"] == "PASS_STATIC"),
              "authorization_verdict": audit["verdict"], "out": str(out_dir)}
    print(json.dumps(result, ensure_ascii=False))
    return 0


def cmd_run_one(args: argparse.Namespace) -> int:
    specs = load_specs(args.config, args.evidence_dir)
    if args.source not in specs:
        print(json.dumps({"status": "UNKNOWN_SOURCE", "source": args.source}, ensure_ascii=False))
        return 2
    spec = specs[args.source]
    fixture = json.loads(Path(args.offline_fixture).read_text(encoding="utf-8")) if args.offline_fixture else None
    # Even a fixture cannot execute a production source declared BLOCKED.
    if not fixture or not spec.authorized:
        print(json.dumps({"status": "BLOCKED", "source_id": args.source,
                          "reason": "offline fixture plus authorized declaration required"},
                         ensure_ascii=False))
        return 2
    out = Path(args.out)
    adapter = make_adapter(spec, FixtureTransport(fixture))
    scheduler = Scheduler({args.source: adapter}, out / "checkpoints", out / "output", out / "logs", offline=True)
    window = JobWindow(args.source, datetime.fromisoformat(args.start), datetime.fromisoformat(args.end))
    result = scheduler.run_job(window)
    print(json.dumps({"status": result.status.value, "records": len(result.records),
                      "coverage": result.coverage}, ensure_ascii=False))
    return 0 if result.status == JobStatus.SUCCEEDED else 1


def cmd_build_registry(args: argparse.Namespace) -> int:
    registry = build_source_registry(Path(args.inventory), args.config, Path(args.out))
    print(json.dumps({"counts": registry["counts"], "out": args.out}, ensure_ascii=False))
    return 0


def cmd_audit_legacy(args: argparse.Namespace) -> int:
    summary = audit_legacy_tree(Path(args.workspace), args.legacy_root,
                                Path(args.phase0_csv) if args.phase0_csv else None,
                                Path(args.out))
    print(json.dumps({"files": summary["files"], "total_lines": summary["total_lines"],
                      "security_findings": summary["security_findings"], "out": args.out},
                     ensure_ascii=False))
    return 0


def cmd_audit_scan(args: argparse.Namespace) -> int:
    payload = {}
    if args.dir:
        payload["directory_audit"] = audit_scan_dir(Path(args.dir))
    if args.manifest:
        payload["manifest_audit"] = audit_scan_manifest(Path(args.manifest))
    _write_json(Path(args.out), payload)
    print(json.dumps(payload, ensure_ascii=False)[:1500])
    return 0


def cmd_build_historical_index(args: argparse.Namespace) -> int:
    manifest = HistoricalIndex.build(args.silver_glob, Path(args.out))
    print(json.dumps(manifest, ensure_ascii=False))
    return 0


def cmd_verify_batch(args: argparse.Namespace) -> int:
    result = validate_batch_file(Path(args.file))
    print(json.dumps(result, ensure_ascii=False)[:2000])
    return 0 if result["valid"] else 1


def cmd_run_monthly(args: argparse.Namespace) -> int:
    runtime = Path(args.runtime)
    import_specs = load_import_sources(Path(args.import_config)) if args.import_config else {}
    aggregate_specs = load_aggregate_sources(Path(args.aggregate_config)) if args.aggregate_config else {}
    pipeline = MonthlyPipeline(runtime, historical_index=Path(args.historical_index) if args.historical_index else None)
    result = pipeline.run(import_specs=import_specs, aggregate_specs=aggregate_specs,
                          drop_root=Path(args.drop_root), source_ids=args.source_id,
                          classifier_cmd=args.classifier_cmd, abort_after_rows=args.abort_after_rows,
                          force_stats=args.force_stats)
    print(json.dumps(result, ensure_ascii=False, default=str)[:4000])
    return 0 if result["status"] in ("SUCCEEDED", "NOOP", "PARTIAL") else 1


def cmd_status(args: argparse.Namespace) -> int:
    pipeline = MonthlyPipeline(Path(args.runtime))
    print(json.dumps(pipeline.status(), ensure_ascii=False, default=str)[:4000])
    return 0


def cmd_recover(args: argparse.Namespace) -> int:
    pipeline = MonthlyPipeline(Path(args.runtime))
    result = pipeline.warehouse.recover()
    print(json.dumps(result, ensure_ascii=False))
    return 0


def cmd_rollback(args: argparse.Namespace) -> int:
    pipeline = MonthlyPipeline(Path(args.runtime))
    result = pipeline.warehouse.rollback(args.txn)
    print(json.dumps(result, ensure_ascii=False))
    return 0 if result["status"] == "ROLLED_BACK" else 1


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--config", type=Path, default=CONFIG)
    sub = parser.add_subparsers(dest="command", required=True)

    p = sub.add_parser("validate-candidates", help="static validation of the ten candidate adapters")
    p.add_argument("--workspace", default=str(PROJECT_ROOT.parent))
    p.add_argument("--evidence-dir", type=Path)
    p.add_argument("--out", default=str(PROJECT_ROOT / "runtime" / "candidate_validation"))
    p.set_defaults(func=cmd_validate_candidates)

    p = sub.add_parser("run-one", help="offline fixture run for one authorized source")
    p.add_argument("--source", required=True)
    p.add_argument("--start", required=True)
    p.add_argument("--end", required=True)
    p.add_argument("--offline-fixture", type=Path)
    p.add_argument("--evidence-dir", type=Path)
    p.add_argument("--out", default=str(PROJECT_ROOT / "runtime" / "run_one"))
    p.set_defaults(func=cmd_run_one)

    p = sub.add_parser("build-source-registry", help="build the national source/authorization register")
    p.add_argument("--inventory", required=True)
    p.add_argument("--out", required=True)
    p.set_defaults(func=cmd_build_registry)

    p = sub.add_parser("audit-legacy", help="static audit of legacy crawler code (never executes it)")
    p.add_argument("--workspace", default="E:/居民政治诉求分析AGENT")
    p.add_argument("--legacy-root", default="data/地方政府留言项目爬虫程序")
    p.add_argument("--phase0-csv")
    p.add_argument("--out", required=True)
    p.set_defaults(func=cmd_audit_legacy)

    p = sub.add_parser("audit-scan", help="audit model versions of existing scan shards")
    p.add_argument("--dir")
    p.add_argument("--manifest")
    p.add_argument("--out", required=True)
    p.set_defaults(func=cmd_audit_scan)

    p = sub.add_parser("build-historical-index", help="build compact dedupe index from read-only silver")
    p.add_argument("--silver-glob", required=True)
    p.add_argument("--out", required=True)
    p.set_defaults(func=cmd_build_historical_index)

    p = sub.add_parser("verify-batch", help="strict Task-8 batch validation")
    p.add_argument("--file", required=True)
    p.set_defaults(func=cmd_verify_batch)

    p = sub.add_parser("run-monthly", help="run the monthly update loop against the candidate warehouse")
    p.add_argument("--runtime", default=str(PROJECT_ROOT / "runtime"))
    p.add_argument("--import-config", default=str(PROJECT_ROOT / "configs" / "import_sources.yaml"))
    p.add_argument("--aggregate-config", default=str(PROJECT_ROOT / "configs" / "aggregate_sources.yaml"))
    p.add_argument("--drop-root", default=str(PROJECT_ROOT / "runtime" / "drop"))
    p.add_argument("--source-id", action="append")
    p.add_argument("--classifier-cmd")
    p.add_argument("--abort-after-rows", type=int)
    p.add_argument("--force-stats", action="store_true")
    p.add_argument("--historical-index")
    p.set_defaults(func=cmd_run_monthly)

    p = sub.add_parser("status", help="show pipeline state and heartbeat")
    p.add_argument("--runtime", default=str(PROJECT_ROOT / "runtime"))
    p.set_defaults(func=cmd_status)

    p = sub.add_parser("recover", help="abort staged transactions left by an interrupted commit")
    p.add_argument("--runtime", default=str(PROJECT_ROOT / "runtime"))
    p.set_defaults(func=cmd_recover)

    p = sub.add_parser("rollback", help="roll back one committed transaction")
    p.add_argument("--runtime", default=str(PROJECT_ROOT / "runtime"))
    p.add_argument("--txn", required=True)
    p.set_defaults(func=cmd_rollback)

    args = parser.parse_args()
    return args.func(args)


if __name__ == "__main__":
    raise SystemExit(main())
