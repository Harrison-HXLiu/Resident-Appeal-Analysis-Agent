"""Standalone CPU CLI for RADS Phase 2 cleaning, storage and handoff.

No AI Agent, GPU, network service or paid API is required at runtime.
"""
from __future__ import annotations

import argparse
import datetime as dt
import json
import logging
import os
import sys
import time
from pathlib import Path

SCRIPT_DIR = Path(__file__).resolve().parent
PROJECT_ROOT = SCRIPT_DIR.parents[1]
SRC_DIR = PROJECT_ROOT / "national-agent" / "src"
if str(SRC_DIR) not in sys.path:
    sys.path.insert(0, str(SRC_DIR))

from national_agent.phase2.runtime import (  # noqa: E402
    Phase2Paths, error_result, ensure_phase2_dirs, read_json, utc_now, write_json_atomic,
)


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="RADS V1.0 candidate data cleaning and storage CLI")
    parser.add_argument("--project-root", type=Path, default=PROJECT_ROOT)
    parser.add_argument("--warehouse-dir", type=Path, default=None)
    parser.add_argument("--evidence-dir", type=Path, default=None)
    parser.add_argument("--config", type=Path, default=None)
    parser.add_argument("--audit-date", type=dt.date, default=None, help="Observation cutoff YYYY-MM-DD; defaults to RADS config")
    sub = parser.add_subparsers(dest="command", required=True)

    validate = sub.add_parser("validate-batch", help="Validate a crawler JSONL/Parquet ingest batch")
    validate.add_argument("--input", type=Path, required=True)

    history = sub.add_parser("process-history", help="Standardize read-only Phase 1 Silver into a new candidate staging dataset")
    history.add_argument("--batch-id", default=None)
    history.add_argument("--output-dir", type=Path, default=None)
    history.add_argument("--batch-size", type=int, default=50_000)
    history.add_argument("--max-files", type=int, default=None, help="Bounded real-data smoke test; omit for full history")
    history.add_argument("--workers", type=int, default=6, help="CPU worker processes; default 6")

    incremental = sub.add_parser("process-incremental", help="Validate and merge a new historical/collection batch into a new candidate")
    incremental.add_argument("--input", type=Path, required=True)
    incremental.add_argument("--batch-id", default=None)
    incremental.add_argument("--base-snapshot", default=None, help="Default: current candidate CURRENT pointer")
    incremental.add_argument("--output-dir", type=Path, default=None)
    incremental.add_argument("--publish", action="store_true", help="Publish only after all checks pass")

    quality = sub.add_parser("quality", help="Validate a candidate snapshot and produce quality evidence")
    quality.add_argument("--snapshot", type=Path, required=True)

    export = sub.add_parser("export-classification-input", help="Export masked current classification input")
    export.add_argument("--snapshot", type=Path, required=True)
    export.add_argument("--output", type=Path, required=True)

    import_results = sub.add_parser("import-classification-results", help="Validate and import downstream classification results")
    import_results.add_argument("--input", type=Path, required=True)
    import_results.add_argument("--snapshot", type=Path, required=True)
    import_results.add_argument("--output", type=Path, required=True)
    import_results.add_argument("--cache-identity-source", type=Path, required=True,
                                help="External Parquet/JSONL/directory with message_id and both cache hashes")
    for version in ("privacy", "schema", "cleaning"):
        import_results.add_argument(f"--{version}-version", required=True,
                                    help=f"Expected {version} version for imported classification results")

    build = sub.add_parser("build-snapshot", help="Seal a staged dataset into an immutable candidate snapshot")
    build.add_argument("--input-dir", type=Path, required=True)
    build.add_argument("--snapshot-id", default=None)

    publish = sub.add_parser("publish", help="Atomically point candidate CURRENT at a verified snapshot")
    publish.add_argument("--snapshot-id", required=True)

    rollback = sub.add_parser("rollback", help="Atomically restore a previous verified candidate snapshot")
    rollback.add_argument("--snapshot-id", required=True)

    sub.add_parser("status", help="Show candidate pointer, snapshots and recent run state")
    benchmark = sub.add_parser("benchmark", help="Measure candidate read/export throughput and resources")
    benchmark.add_argument("--snapshot", type=Path, required=True)
    benchmark.add_argument("--output-dir", type=Path, default=None)
    return parser


def _configure_logging(paths: Phase2Paths) -> None:
    ensure_phase2_dirs(paths)
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(message)s",
        handlers=[logging.StreamHandler(sys.stdout), logging.FileHandler(paths.evidence / "data_pipeline.log", encoding="utf-8")],
        force=True,
    )


def _snapshot_path(paths: Phase2Paths, value: str | Path | None) -> Path:
    if value:
        path = Path(value)
        return path.resolve() if path.is_absolute() else (paths.project_root / path).resolve()
    pointer = paths.release_root / "CURRENT"
    if not pointer.is_file():
        raise FileNotFoundError("no candidate CURRENT pointer; build and publish a snapshot first")
    target = (paths.release_root / pointer.read_text(encoding="utf-8").strip()).resolve()
    if not target.is_relative_to(paths.release_root.resolve()):
        raise ValueError("candidate CURRENT pointer escapes release root")
    return target


def _sync_state_after_pointer_change(paths: Phase2Paths, snapshot_id: str) -> dict:
    """Reuse matching state only when sealed dataset hashes are identical."""
    from national_agent.phase2.processing import _state_snapshot_id, rebuild_incremental_state, set_state_snapshot_id, snapshot_dataset_hashes

    state_path = paths.state_dir / "current_index.sqlite"
    if not state_path.is_file():
        return {"state_path": str(state_path), "sync": "not_present"}
    state_snapshot_id = _state_snapshot_id(paths)
    target_dir = paths.release_root / "snapshots" / snapshot_id
    if state_snapshot_id:
        old_dir = paths.release_root / "snapshots" / state_snapshot_id
        old_hashes = snapshot_dataset_hashes(old_dir)
        target_hashes = snapshot_dataset_hashes(target_dir)
        if old_hashes and old_hashes == target_hashes:
            result = set_state_snapshot_id(paths, snapshot_id)
            return {**result, "sync": "reused_identical_content", "dataset_count": len(target_hashes)}
    result = rebuild_incremental_state(paths, target_dir)
    return {**result, "sync": "rebuilt_from_snapshot"}


def _restore_pointer(paths: Phase2Paths, previous: str | None) -> None:
    pointer = paths.release_root / "CURRENT"
    if previous is None:
        if pointer.is_file():
            pointer.unlink()
        return
    pointer.parent.mkdir(parents=True, exist_ok=True)
    temporary = pointer.with_name(pointer.name + ".phase25-restore.tmp")
    try:
        with temporary.open("w", encoding="utf-8", newline="\n") as handle:
            handle.write(previous)
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(temporary, pointer)
    finally:
        if temporary.exists():
            temporary.unlink()


def _pointer_transaction(paths: Phase2Paths, operation, snapshot_id: str) -> dict:
    """Keep CURRENT and incremental state consistent when post-pointer work fails."""
    from national_agent.phase2.processing import _state_snapshot_id, prune_processed_batches_to_snapshot

    pointer = paths.release_root / "CURRENT"
    previous = pointer.read_text(encoding="utf-8") if pointer.is_file() else None
    state_path = paths.state_dir / "current_index.sqlite"
    state_existed_before = state_path.is_file()
    try:
        old_state_id = _state_snapshot_id(paths)
    except Exception:
        old_state_id = None
    try:
        result = operation()
        result["incremental_state"] = _sync_state_after_pointer_change(paths, result["current_snapshot_id"])
        target = paths.release_root / "snapshots" / result["current_snapshot_id"]
        result["processed_batches_cleanup"] = prune_processed_batches_to_snapshot(paths, target)
        return result
    except BaseException as exc:
        recovery = {
            "status": "RECOVERY_REQUIRED",
            "failed_snapshot_id": snapshot_id,
            "previous_pointer": previous,
            "previous_state_snapshot_id": old_state_id,
            "state_existed_before": state_existed_before,
            "error_type": type(exc).__name__,
            "finished_at": utc_now(),
        }
        try:
            write_json_atomic(paths.state_dir / "pointer_recovery.json", recovery)
        except Exception as evidence_exc:
            recovery["initial_evidence_write_error_type"] = type(evidence_exc).__name__
        try:
            _restore_pointer(paths, previous)
            recovery["pointer_restored"] = True
        except Exception as restore_exc:
            recovery["pointer_restored"] = False
            recovery["pointer_restore_error_type"] = type(restore_exc).__name__
        previous_snapshot_id = Path(previous.strip()).name if previous else None
        recovery["previous_snapshot_id"] = previous_snapshot_id
        if recovery["pointer_restored"] is not True:
            recovery["state_restored"] = "skipped_pointer_restore_failed"
        elif old_state_id or previous_snapshot_id:
            restore_snapshot_id = old_state_id or previous_snapshot_id
            try:
                _sync_state_after_pointer_change(paths, restore_snapshot_id)
                old_target = paths.release_root / "snapshots" / restore_snapshot_id
                prune_processed_batches_to_snapshot(paths, old_target)
                recovery["state_restored"] = True
            except Exception as state_exc:
                recovery["state_restored"] = False
                recovery["state_restore_error_type"] = type(state_exc).__name__
        elif state_path.is_file():
            quarantine = paths.state_dir / f"current_index.sqlite.unbound-recovery-{int(time.time())}"
            os.replace(state_path, quarantine)
            recovery["state_restored"] = "quarantined_unbound"
            recovery["state_quarantine_path"] = str(quarantine)
        else:
            recovery["state_restored"] = "not_present"
        try:
            write_json_atomic(paths.state_dir / "pointer_recovery.json", recovery)
        except Exception as evidence_exc:
            recovery["final_evidence_write_error_type"] = type(evidence_exc).__name__
        raise


def _run(paths: Phase2Paths, args: argparse.Namespace) -> dict:
    command = args.command
    if command == "validate-batch":
        from national_agent.phase2.contracts import validate_batch
        result = validate_batch(args.input)
        if not result.get("valid", False):
            result["exit_code"] = 2
        return result

    if command == "process-history":
        from national_agent.phase2.processing import process_history
        return process_history(paths, output_dir=args.output_dir, batch_id=args.batch_id,
                               audit_date=args.audit_date, batch_size=args.batch_size, max_files=args.max_files,
                               workers=args.workers)

    if command == "process-incremental":
        from national_agent.phase2.processing import process_incremental
        return process_incremental(paths, args.input, batch_id=args.batch_id, audit_date=args.audit_date,
                                   base_snapshot=_snapshot_path(paths, args.base_snapshot),
                                   output_dir=args.output_dir, publish=args.publish)

    if command == "quality":
        from national_agent.phase2.validation import validate_snapshot
        result = validate_snapshot(args.snapshot, paths.phase1_warehouse, paths.evidence)
        if result.get("status") != "PASS":
            result["exit_code"] = 3
        return result

    if command == "export-classification-input":
        from national_agent.phase2.processing import export_classification_input
        return export_classification_input(args.snapshot, args.output, paths=paths)

    if command == "import-classification-results":
        from national_agent.phase2.processing import import_classification_results
        return import_classification_results(paths, args.input, args.snapshot, args.output,
                                             cache_identity_source=args.cache_identity_source,
                                             expected_cache_context={
                                                 "privacy_version": args.privacy_version,
                                                 "schema_version": args.schema_version,
                                                 "cleaning_version": args.cleaning_version,
                                             })

    if command == "build-snapshot":
        from national_agent.phase2.snapshot import build_candidate_snapshot
        return build_candidate_snapshot(input_dir=args.input_dir, output_root=paths.release_root,
                                        manifest=None, snapshot_id=args.snapshot_id)

    if command == "publish":
        from national_agent.phase2.snapshot import candidate_writer_lock, publish_snapshot
        with candidate_writer_lock(paths.release_root):
            return _pointer_transaction(paths, lambda: publish_snapshot(paths.release_root, args.snapshot_id), args.snapshot_id)

    if command == "rollback":
        from national_agent.phase2.snapshot import candidate_writer_lock, rollback_snapshot
        with candidate_writer_lock(paths.release_root):
            return _pointer_transaction(paths, lambda: rollback_snapshot(paths.release_root, args.snapshot_id), args.snapshot_id)

    if command == "status":
        pointer = paths.release_root / "CURRENT"
        snapshots = sorted(path.name for path in (paths.release_root / "snapshots").glob("*") if path.is_dir()) if (paths.release_root / "snapshots").exists() else []
        state = read_json(paths.state_dir / "last_run.json", {})
        return {"status": "ok", "current": pointer.read_text(encoding="utf-8").strip() if pointer.is_file() else None,
                "snapshots": snapshots, "last_run": state, "checked_at": utc_now()}

    if command == "benchmark":
        from national_agent.phase2.validation import benchmark_processing
        from national_agent.phase2.processing import export_classification_input
        output_dir = args.output_dir or paths.evidence / "benchmarks"
        output_dir.mkdir(parents=True, exist_ok=True)
        export_path = output_dir / "classification_input_export.parquet"
        return benchmark_processing(export_classification_input, args.snapshot, export_path,
                                    total_rows=None, evidence_dir=paths.evidence,
                                    input_paths=[args.snapshot], output_dir=output_dir)
    raise ValueError(f"unsupported command: {command}")


def main(argv: list[str] | None = None) -> int:
    args = _parser().parse_args(argv)
    paths = Phase2Paths.from_args(args.project_root, args.warehouse_dir, args.evidence_dir, args.config)
    _configure_logging(paths)
    started = utc_now()
    try:
        result = _run(paths, args)
        result = dict(result)
        result.setdefault("command", args.command)
        result.setdefault("status", "ok")
        result.setdefault("started_at", started)
        result.setdefault("finished_at", utc_now())
        exit_code = int(result.get("exit_code", 0))
    except Exception as error:
        logging.exception("Phase 2 command failed: %s", args.command)
        result = error_result(args.command, error)
        exit_code = 2 if args.command == "validate-batch" else 3
    run_id = dt.datetime.now(dt.timezone.utc).strftime("%Y%m%dT%H%M%S%fZ")
    write_json_atomic(paths.runs_dir / f"{run_id}_{args.command}.json", result)
    write_json_atomic(paths.state_dir / "last_run.json", result)
    print(json.dumps(result, ensure_ascii=False, indent=2), flush=True)
    return exit_code


if __name__ == "__main__":
    raise SystemExit(main())
