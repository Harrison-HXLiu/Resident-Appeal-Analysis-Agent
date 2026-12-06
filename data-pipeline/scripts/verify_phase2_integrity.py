#!/usr/bin/env python3
"""Verify protected Phase 1/raw files against their recorded SHA-256 inventories."""
from __future__ import annotations

import argparse
import csv
import json
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
if str(ROOT / "national-agent" / "src") not in sys.path:
    sys.path.insert(0, str(ROOT / "national-agent" / "src"))

from national_agent.phase2.runtime import sha256_file, write_json_atomic


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--skip-phase1-outputs", action="store_true")
    parser.add_argument("--skip-raw", action="store_true")
    parser.add_argument("--output", type=Path, default=ROOT / "_phase2_data_evidence" / "validation" / "protected_integrity.json")
    args = parser.parse_args()
    started = time.perf_counter()
    mismatches: list[dict] = []
    raw_files = 0
    raw_bytes = 0
    registry = ROOT / "warehouse" / "manifests" / "source_file_registry.csv"
    registry_rows: list[dict[str, str]] = []
    if not args.skip_raw:
        with registry.open("r", encoding="utf-8-sig", newline="") as handle:
            registry_rows = list(csv.DictReader(handle))
    for row in registry_rows:
        if row.get("read_status") != "success":
            continue
        path = Path(row["absolute_path"])
        expected = row.get("raw_file_sha256")
        expected_bytes = int(row.get("size_bytes") or 0)
        raw_files += 1
        if not path.is_file():
            mismatches.append({"scope": "raw", "source_file_id": row.get("source_file_id"), "error": "missing"})
            continue
        actual_bytes = path.stat().st_size
        if actual_bytes != expected_bytes:
            mismatches.append({"scope": "raw", "source_file_id": row.get("source_file_id"), "error": "size_mismatch", "expected": expected_bytes, "actual": actual_bytes})
        actual = sha256_file(path)
        raw_bytes += actual_bytes
        if not expected or actual != expected:
            mismatches.append({"scope": "raw", "source_file_id": row.get("source_file_id"), "error": "sha256_mismatch", "expected": expected, "actual": actual})

    phase1_files = 0
    phase1_bytes = 0
    if not args.skip_phase1_outputs:
        inventory_path = ROOT / "_phase1_evidence" / "pipeline" / "output_hashes_after_replay.json"
        inventory = json.loads(inventory_path.read_text(encoding="utf-8"))
        for relative, expected in inventory.items():
            path = ROOT / relative
            phase1_files += 1
            if not path.is_file():
                mismatches.append({"scope": "phase1_output", "path": relative, "error": "missing"})
                continue
            expected_bytes = int(expected.get("bytes") or 0)
            actual_bytes = path.stat().st_size
            if actual_bytes != expected_bytes:
                mismatches.append({"scope": "phase1_output", "path": relative, "error": "size_mismatch", "expected": expected_bytes, "actual": actual_bytes})
            actual = sha256_file(path)
            phase1_bytes += actual_bytes
            if actual != expected.get("sha256"):
                mismatches.append({"scope": "phase1_output", "path": relative, "error": "sha256_mismatch", "expected": expected.get("sha256"), "actual": actual})

    result = {
        "status": "PASS" if not mismatches else "FAIL",
        "generated_at": time.strftime("%Y-%m-%dT%H:%M:%S%z"),
        "raw_files_checked": raw_files,
        "raw_bytes_checked": raw_bytes,
        "phase1_output_files_checked": phase1_files,
        "phase1_output_bytes_checked": phase1_bytes,
        "mismatch_count": len(mismatches),
        "mismatches": mismatches,
        "elapsed_seconds": round(time.perf_counter() - started, 3),
        "phase1_outputs_skipped": bool(args.skip_phase1_outputs),
        "raw_skipped": bool(args.skip_raw),
    }
    write_json_atomic(args.output, result)
    print(json.dumps({key: value for key, value in result.items() if key != "mismatches"}, ensure_ascii=False, indent=2))
    return 0 if not mismatches else 1


if __name__ == "__main__":
    raise SystemExit(main())
