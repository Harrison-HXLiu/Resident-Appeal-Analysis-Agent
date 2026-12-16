#!/usr/bin/env python3
"""Build an offline, authorization-gated collection task plan (no network).

Reads the candidate adapter config plus offline import/aggregate source configs and
emits a task plan showing which tasks are READY_OFFLINE_DROP and which are BLOCKED
pending written authorization. Never performs network access.
"""
from __future__ import annotations

import argparse
import json
import sys
import time
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(PROJECT_ROOT))

from collection.registry import load_aggregate_sources, load_import_sources, load_specs  # noqa: E402
from collection.transport import ReviewedHttpFetchTransport  # noqa: E402


def build_plan(adapters_config: Path, import_config: Path, aggregate_config: Path, evidence_dir: Path | None = None) -> dict:
    specs = load_specs(adapters_config, evidence_dir)
    tasks: list[dict] = []
    for spec in specs.values():
        authorized = bool(spec.authorized)
        rp = dict(spec.request_params or {})
        bridge_supported = spec.structure in ReviewedHttpFetchTransport.SUPPORTED_STRUCTURES
        request_params_complete = bool(rp.get("page_param"))
        tasks.append({
            "task_kind": "candidate_adapter",
            "source_id": spec.source_id,
            "platform_key": spec.platform_key,
            "city": spec.city,
            "structure": spec.structure,
            "source_url": spec.source_url,
            "access_state": spec.access_state,
            "blocker_code": spec.blocker_code,
            "authorized": authorized,
            "authorization_evidence_present": bool(spec.authorization_evidence.strip()),
            "online_bridge_supported_structure": bridge_supported,
            "request_params_complete": request_params_complete,
            "online_wiring_ready_if_authorized": bool(bridge_supported and request_params_complete),
            "status": "READY_FOR_OFFLINE_FIXTURE" if authorized else "BLOCKED_AUTHORIZATION_REQUIRED",
            "network_allowed_now": False,
            "window_policy": {
                "overlap_days": spec.overlap_days,
                "checkpoint_mode": spec.checkpoint_mode,
                "historical_refresh_required": spec.historical_refresh_required,
                "rate_limit_per_minute": spec.rate_limit_per_minute,
                "max_retries": spec.max_retries,
            },
            "required_before_live": [
                "written authorization evidence recorded in adapters.yaml",
                "reviewed live transport adapter behind explicit flag",
                "offline fixture run -> bounded live test -> monthly candidate warehouse",
            ],
        })
    imports = []
    for spec in load_import_sources(import_config).values():
        enabled = bool(spec.enabled)
        imports.append({
            "task_kind": "offline_import",
            "source_id": spec.source_id,
            "data_type": spec.data_type,
            "format": spec.format,
            "drop_glob": spec.drop_glob,
            "enabled": enabled,
            "synthetic": bool(spec.synthetic),
            "status": "READY_OFFLINE_DROP" if enabled else "DISABLED_PENDING_DELIVERY_OR_AUTHORIZATION",
            "network_allowed_now": False,
            "authorization_basis_present": bool(spec.authorization_basis.strip()),
        })
    aggregates = []
    for spec in load_aggregate_sources(aggregate_config).values():
        enabled = bool(spec.enabled)
        aggregates.append({
            "task_kind": "offline_aggregate",
            "source_id": spec.source_id,
            "data_type": spec.data_type,
            "drop_glob": spec.drop_glob,
            "enabled": enabled,
            "status": "READY_OFFLINE_DROP" if enabled else "DISABLED_MANUAL_DOWNLOAD_PENDING",
            "network_allowed_now": False,
            "authorization_basis_present": bool(spec.authorization_basis.strip()),
        })
    summary = {
        "candidate_adapters_total": len(tasks),
        "candidate_adapters_authorized": sum(1 for t in tasks if t["authorized"]),
        "candidate_adapters_blocked": sum(1 for t in tasks if not t["authorized"]),
        "offline_import_sources_total": len(imports),
        "offline_import_sources_enabled": sum(1 for t in imports if t["enabled"]),
        "offline_aggregate_sources_total": len(aggregates),
        "offline_aggregate_sources_enabled": sum(1 for t in aggregates if t["enabled"]),
        "network_tasks_runnable_now": 0,
        "online_wiring_ready_if_authorized": sum(1 for t in tasks if t["online_wiring_ready_if_authorized"]),
        "request_params_for_online_bridge_pending": sum(1 for t in tasks if not t["request_params_complete"]),
        "offline_tasks_runnable_now": sum(1 for t in imports + aggregates if t["enabled"]),
    }
    return {
        "schema": "rads-collection-task-plan-v1",
        "generated_at": time.strftime("%Y-%m-%dT%H:%M:%S%z"),
        "network_executed": False,
        "execution_gate": "fail-closed: Scheduler blocks any non-offline task unless spec.authorized (access_state=AUTHORIZED + non-empty authorization_evidence)",
        "summary": summary,
        "candidate_adapter_tasks": tasks,
        "offline_import_tasks": imports,
        "offline_aggregate_tasks": aggregates,
        "notes": [
            "No network request is made by this planner.",
            "Candidate adapters remain BLOCKED until written authorization is recorded and reviewed.",
            "Official aggregate reports stay separate from message-level counts and are manual-download only until license/robots review.",
        ],
    }


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--adapters-config", default=str(PROJECT_ROOT / "configs" / "adapters.yaml"))
    ap.add_argument("--import-config", default=str(PROJECT_ROOT / "configs" / "import_sources.yaml"))
    ap.add_argument("--aggregate-config", default=str(PROJECT_ROOT / "configs" / "aggregate_sources.yaml"))
    ap.add_argument("--evidence-dir", default=None)
    ap.add_argument("--out", required=True)
    args = ap.parse_args(argv)
    plan = build_plan(Path(args.adapters_config), Path(args.import_config), Path(args.aggregate_config),
                      Path(args.evidence_dir) if args.evidence_dir else None)
    out = Path(args.out)
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(json.dumps(plan, ensure_ascii=False, indent=2), encoding="utf-8")
    print(json.dumps({"out": str(out), "summary": plan["summary"]}, ensure_ascii=False))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
