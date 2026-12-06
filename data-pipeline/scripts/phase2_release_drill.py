#!/usr/bin/env python3
"""Build, validate, publish and roll back the real Phase 2 candidate snapshot."""
from __future__ import annotations

import argparse
import json
import os
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
if str(ROOT / "national-agent" / "src") not in sys.path:
    sys.path.insert(0, str(ROOT / "national-agent" / "src"))

from national_agent.phase2.processing import (  # noqa: E402
    _state_snapshot_id, prune_processed_batches_to_snapshot, rebuild_incremental_state,
)
from national_agent.phase2.runtime import Phase2Paths, read_json, sha256_file, utc_now, write_json_atomic  # noqa: E402
from national_agent.phase2.snapshot import (  # noqa: E402
    build_candidate_snapshot, candidate_writer_lock, publish_snapshot, rollback_snapshot, verify_snapshot,
    write_backup_restore_plan,
)
from national_agent.phase2.validation import snapshot_content_status, validate_release, validate_snapshot  # noqa: E402

try:  # Support both module import and direct script execution.
    from .data_cli import _restore_pointer, _sync_state_after_pointer_change
except ImportError:  # pragma: no cover - direct script path
    from data_cli import _restore_pointer, _sync_state_after_pointer_change


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--staging-dir", type=Path, required=True)
    parser.add_argument("--snapshot-id", default="rads-v1.0-candidate-001")
    parser.add_argument("--drill-snapshot-id", default="rads-v1.0-candidate-002")
    parser.add_argument("--reuse-existing-state", action="store_true", help="Reuse state built from the same staging directory")
    args = parser.parse_args()
    paths = Phase2Paths.from_args(ROOT, ROOT / "warehouse", ROOT / "_phase2_data_evidence", None)
    release_evidence = paths.evidence / "release"
    validation_evidence = paths.evidence / "validation" / "candidate"
    release_evidence.mkdir(parents=True, exist_ok=True)
    started = time.perf_counter()
    operations: list[dict] = []

    snapshot = build_candidate_snapshot(input_dir=args.staging_dir, output_root=paths.candidate_root, snapshot_id=args.snapshot_id)
    snapshot_dir = Path(snapshot["snapshot_dir"])
    operations.append({"operation": "build", "snapshot_id": args.snapshot_id, "verification": verify_snapshot(paths.candidate_root, args.snapshot_id)})
    validation = validate_snapshot(snapshot_dir, paths.phase1_warehouse, validation_evidence, project_root=paths.project_root)
    content_gate = snapshot_content_status(validation)
    if content_gate["status"] == "BLOCKED":
        write_json_atomic(release_evidence / "release_drill_results.json", {"status": "FAIL", "reason": "candidate content validation blocked", "content_gate": content_gate, "validation": validation, "operations": operations})
        raise SystemExit(2)

    pointer_path = paths.candidate_root / "CURRENT"
    previous_pointer = None
    previous_state_id = None
    state_existed_before = False
    pointer_changed = False
    last_published_snapshot_id = None
    try:
        with candidate_writer_lock(paths.candidate_root, timeout=30.0):
            previous_pointer = pointer_path.read_text(encoding="utf-8") if pointer_path.is_file() else None
            try:
                previous_state_id = _state_snapshot_id(paths)
            except Exception:
                previous_state_id = None
            state_existed_before = (paths.state_dir / "current_index.sqlite").is_file()
            published = publish_snapshot(paths.candidate_root, args.snapshot_id)
            pointer_changed = True
            last_published_snapshot_id = args.snapshot_id
            state = (
                _sync_state_after_pointer_change(paths, args.snapshot_id)
                if args.reuse_existing_state
                else rebuild_incremental_state(paths, snapshot_dir)
            )
            operations.append({"operation": "publish", "snapshot_id": args.snapshot_id, "published_at": published.get("published_at"), "incremental_state": state})

            drill = build_candidate_snapshot(
                input_dir=args.staging_dir, output_root=paths.candidate_root, snapshot_id=args.drill_snapshot_id,
                manifest={"release_drill": True, "reason": "full-scale publish/rollback verification", "base_snapshot_id": args.snapshot_id},
            )
            drill_published = publish_snapshot(paths.candidate_root, args.drill_snapshot_id)
            last_published_snapshot_id = args.drill_snapshot_id
            drill_state = _sync_state_after_pointer_change(paths, args.drill_snapshot_id)
            operations.append({"operation": "publish_drill", "snapshot_id": args.drill_snapshot_id, "published_at": drill_published.get("published_at"), "incremental_state": drill_state})

            rolled_back = rollback_snapshot(paths.candidate_root, args.snapshot_id)
            last_published_snapshot_id = args.snapshot_id
            rollback_state = _sync_state_after_pointer_change(paths, args.snapshot_id)
            prune_result = prune_processed_batches_to_snapshot(paths, snapshot_dir)
            operations.append({"operation": "rollback", "snapshot_id": args.snapshot_id, "rolled_back_at": rolled_back.get("rolled_back_at"), "incremental_state": rollback_state, "processed_batch_prune": prune_result})

            final_verification = verify_snapshot(paths.candidate_root, args.snapshot_id)
            pointer = pointer_path.read_text(encoding="utf-8").strip()
            snapshot_manifest = read_json(snapshot_dir / "manifest.json", {})
            snapshot_manifest_sha256 = sha256_file(snapshot_dir / "manifest.json")
            prior_validation_path = validation_evidence / "validation.json"
            prior_validation_sha256 = sha256_file(prior_validation_path)
            protected = read_json(paths.evidence / "validation" / "protected_integrity.json", {})
            release_manifest = {
                **snapshot_manifest,
                "release_status": "candidate",
                "approval_status": "pending_approval",
                "approved_for_production": False,
                "candidate_root": str(paths.candidate_root.resolve()),
                "manifest_sha256": snapshot_manifest_sha256,
                "current_snapshot_id": args.snapshot_id,
                "current_pointer": pointer,
                "validation_status": "PENDING",
                "validation_evidence": str(paths.evidence / "validation" / "candidate_release" / "release_validation.json"),
                "pre_publish_validation_status": content_gate["status"],
                "pre_publish_validation_raw_status": validation["status"],
                "pre_publish_content_gate": content_gate,
                "prior_validation_sha256": prior_validation_sha256,
                "protected_integrity_status": protected.get("status", "NOT_RUN"),
                "rollback_drill": {"status": "PASS", "drill_snapshot_id": args.drill_snapshot_id, "restored_snapshot_id": args.snapshot_id},
                "generated_at": utc_now(),
            }
            results = {
                "status": "PASS",
                "started_at": snapshot_manifest.get("created_at"),
                "finished_at": utc_now(),
                "elapsed_seconds": round(time.perf_counter() - started, 3),
                "candidate_root": str(paths.candidate_root.resolve()),
                "manifest_sha256": snapshot_manifest_sha256,
                "restored_snapshot_id": args.snapshot_id,
                "drill_snapshot_id": args.drill_snapshot_id,
                "current_pointer": pointer,
                "pre_publish_validation_status": content_gate["status"],
                "prior_validation_sha256": prior_validation_sha256,
                "operations": operations,
                "final_verification": final_verification,
                "phase1_mutated": False,
                "network_used": False,
                "gpu_used": False,
                "model_training": False,
            }
            final_validation = validate_release(
                paths.candidate_root,
                args.snapshot_id,
                paths.evidence / "validation" / "candidate_release",
                prior_validation=prior_validation_path,
                release_manifest=release_manifest,
                rollback_evidence=results,
            )
            allowed_release_reviews = {"release_manifest", "prior_content_acceptance"}
            blocking_checks = [
                name for name, item in final_validation.get("checks", {}).items()
                if item.get("status") in {"FAIL", "BLOCKED", "NOT_RUN"}
                or (item.get("status") == "REVIEW_REQUIRED" and name not in allowed_release_reviews)
            ]
            if (
                not final_verification.get("valid")
                or pointer != f"snapshots/{args.snapshot_id}"
                or final_validation["status"] not in {"PASS", "REVIEW_REQUIRED"}
                or blocking_checks
            ):
                release_manifest["validation_status"] = "FAIL"
                results["status"] = "FAIL"
                results["final_validation"] = final_validation
                results["blocking_checks"] = blocking_checks
                write_json_atomic(release_evidence / "DATA_RELEASE_MANIFEST.json", release_manifest)
                write_json_atomic(release_evidence / "release_drill_results.json", results)
                raise RuntimeError("final candidate verification, CURRENT pointer or acceptance failed")

            release_validation_path = paths.evidence / "validation" / "candidate_release" / "release_validation.json"
            release_validation_sha256 = sha256_file(release_validation_path)
            release_manifest["validation_status"] = final_validation["status"]
            release_manifest["release_validation_sha256"] = release_validation_sha256
            results["status"] = final_validation["status"]
            results["validation_status"] = final_validation["status"]
            results["final_validation"] = final_validation
            results["release_validation_sha256"] = release_validation_sha256
            results["finished_at"] = utc_now()
            results["elapsed_seconds"] = round(time.perf_counter() - started, 3)
            write_json_atomic(release_evidence / "DATA_RELEASE_MANIFEST.json", release_manifest)
            write_backup_restore_plan(release_evidence / "BACKUP_AND_RECOVERY.json", args.snapshot_id, paths.candidate_root)
            write_json_atomic(release_evidence / "release_drill_results.json", results)
    except BaseException as exc:
        recovery = {
            "status": "RECOVERY_REQUIRED",
            "failed_snapshot_id": args.snapshot_id,
            "previous_pointer": previous_pointer,
            "previous_state_snapshot_id": previous_state_id,
            "pointer_changed": pointer_changed,
            "state_existed_before": state_existed_before,
            "error_type": type(exc).__name__,
            "finished_at": utc_now(),
        }
        if pointer_changed:
            with candidate_writer_lock(paths.candidate_root, timeout=30.0):
                observed_pointer = pointer_path.read_text(encoding="utf-8").strip() if pointer_path.is_file() else None
                expected_failed_pointer = f"snapshots/{last_published_snapshot_id}" if last_published_snapshot_id else None
                recovery["observed_pointer_before_recovery"] = observed_pointer
                if observed_pointer != expected_failed_pointer:
                    recovery["pointer_restored"] = "skipped_concurrent_change"
                    recovery["state_restored"] = "skipped_concurrent_change"
                else:
                    try:
                        _restore_pointer(paths, previous_pointer)
                        recovery["pointer_restored"] = True
                    except Exception as restore_exc:
                        recovery["pointer_restored"] = False
                        recovery["pointer_restore_error_type"] = type(restore_exc).__name__
                    previous_snapshot_id = Path(previous_pointer.strip()).name if previous_pointer else None
                    recovery["previous_snapshot_id"] = previous_snapshot_id
                    if recovery["pointer_restored"] is not True:
                        recovery["state_restored"] = "skipped_pointer_restore_failed"
                    elif previous_state_id or previous_snapshot_id:
                        restore_snapshot_id = previous_state_id or previous_snapshot_id
                        try:
                            _sync_state_after_pointer_change(paths, restore_snapshot_id)
                            prune_processed_batches_to_snapshot(paths, paths.candidate_root / "snapshots" / restore_snapshot_id)
                            recovery["state_restored"] = True
                        except Exception as state_exc:
                            recovery["state_restored"] = False
                            recovery["state_restore_error_type"] = type(state_exc).__name__
                    else:
                        state_path = paths.state_dir / "current_index.sqlite"
                        if state_path.is_file():
                            quarantine = paths.state_dir / f"current_index.sqlite.unbound-recovery-{int(time.time())}"
                            os.replace(state_path, quarantine)
                            recovery["state_restored"] = "quarantined_unbound"
                            recovery["state_quarantine_path"] = str(quarantine)
                        else:
                            recovery["state_restored"] = "not_present"
        write_json_atomic(release_evidence / "release_recovery.json", recovery)
        raise

    print(json.dumps({key: value for key, value in results.items() if key not in {"operations", "final_validation", "final_verification"}}, ensure_ascii=False, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
