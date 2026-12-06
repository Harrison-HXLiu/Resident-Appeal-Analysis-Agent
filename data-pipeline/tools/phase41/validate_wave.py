# -*- coding: utf-8 -*-
"""Sequentially run the real validator for a wave of batches.

Stops at the first failure so progress.json and teacher_predictions.jsonl only
advance over valid batches.
"""
import argparse
import json
import os
import subprocess
import sys
from datetime import datetime, timezone

import sys as _sys
import pathlib as _pl

for _p in _pl.Path(__file__).resolve().parents:
    if (_p / "legacy_paths.py").exists():
        _sys.path.insert(0, str(_p))
        break

from legacy_paths import project_root  # noqa: E402

ROOT = str(project_root())
TOOL = os.path.join(ROOT, "02_ACTIVE", "phase41_semantic_quality", "tools",
                    "annotation_workbench.py")
OUT = os.path.join(ROOT, "02_ACTIVE", "phase41_semantic_quality", "annotation_v2",
                   "validation")
PY = sys.executable
def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("batches", nargs="+")
    args = ap.parse_args()
    os.makedirs(OUT, exist_ok=True)
    log = {"started_at": datetime.now(timezone.utc).isoformat(), "batches": []}
    env = dict(os.environ, PYTHONNOUSERSITE="1", PYTHONIOENCODING="utf-8")
    for bid in args.batches:
        p = subprocess.run([PY, "-s", "-X", "utf8", TOOL, "validate", bid],
                           cwd=ROOT, env=env, capture_output=True, text=True,
                           encoding="utf-8")
        payload = None
        try:
            payload = json.loads(p.stdout.strip())
        except Exception:
            for line in reversed(p.stdout.strip().splitlines()):
                try:
                    payload = json.loads(line)
                    break
                except Exception:
                    continue
        log["batches"].append({"batch_id": bid, "returncode": p.returncode,
                               "result": payload})
        print(json.dumps({"batch_id": bid, "rc": p.returncode, "result": payload},
                         ensure_ascii=False))
        if p.returncode != 0 or not payload or payload.get("status") != "VALID":
            log["status"] = "STOPPED"
            log["stopped_at"] = bid
            break
    else:
        log["status"] = "COMPLETED"
    log["finished_at"] = datetime.now(timezone.utc).isoformat()
    name = "WAVE_LOG_" + datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ") + ".json"
    json.dump(log, open(os.path.join(OUT, name), "w", encoding="utf-8"),
              ensure_ascii=False, indent=1)
    print(json.dumps({"status": log["status"], "log": name}, ensure_ascii=False))
    raise SystemExit(0 if log["status"] == "COMPLETED" else 2)


if __name__ == "__main__":
    main()
