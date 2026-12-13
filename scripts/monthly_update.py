#!/usr/bin/env python3
"""Monthly update entry point (manual or scheduled).

Runs the isolated monthly pipeline, writes a heartbeat/status file and keeps a
per-run log. Safe to re-run: file SHA-256 idempotency means an unchanged drop
directory produces a NOOP and never rewrites committed releases.
"""
from __future__ import annotations

import argparse
import json
import os
import subprocess
import sys
from datetime import datetime
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[1]
DEFAULT_RUNTIME = PROJECT_ROOT / "runtime"
ISOLATED_PYTHON = os.environ.get("PHASE8_PYTHON", sys.executable)


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--runtime", default=str(DEFAULT_RUNTIME))
    parser.add_argument("--drop-root", default=str(DEFAULT_RUNTIME / "drop"))
    parser.add_argument("--source-id", action="append")
    parser.add_argument("--classifier-cmd")
    parser.add_argument("--historical-index")
    parser.add_argument("--force-stats", action="store_true")
    args = parser.parse_args()
    runtime = Path(args.runtime)
    log_dir = runtime / "logs"
    log_dir.mkdir(parents=True, exist_ok=True)
    stamp = datetime.now().strftime("%Y%m%dT%H%M%S")
    log_path = log_dir / f"monthly_{stamp}.log"
    command = [ISOLATED_PYTHON, str(PROJECT_ROOT / "scripts" / "collection_cli.py"),
               "run-monthly", "--runtime", str(runtime), "--drop-root", args.drop_root]
    for source in args.source_id or []:
        command += ["--source-id", source]
    if args.classifier_cmd:
        command += ["--classifier-cmd", args.classifier_cmd]
    if args.historical_index:
        command += ["--historical-index", args.historical_index]
    if args.force_stats:
        command += ["--force-stats"]
    with log_path.open("w", encoding="utf-8") as log:
        log.write(f"# monthly update {stamp}\n# command: {command}\n")
        log.flush()
        completed = subprocess.run(command, stdout=log, stderr=subprocess.STDOUT,
                                   env={**os.environ, "PYTHONIOENCODING": "utf-8"})
        log.write(f"\n# exit={completed.returncode}\n")
    status_path = runtime / "last_monthly_run.json"
    status_path.write_text(json.dumps({
        "finished_at": datetime.now().astimezone().isoformat(),
        "returncode": completed.returncode,
        "log": str(log_path),
        "idempotent": True,
        "note": "rerun with an unchanged drop directory returns NOOP",
    }, ensure_ascii=False, indent=2), encoding="utf-8")
    print(json.dumps({"returncode": completed.returncode, "log": str(log_path)}))
    return completed.returncode


if __name__ == "__main__":
    raise SystemExit(main())
