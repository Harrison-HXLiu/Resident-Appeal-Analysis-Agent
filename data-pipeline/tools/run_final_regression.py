from __future__ import annotations

import hashlib
import importlib.util
import json
import os
import subprocess
import sys
import xml.etree.ElementTree as ET
from datetime import datetime, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
PROJECT = ROOT
CLOSURE = Path(os.getenv("RADS_CLOSURE_ROOT", ROOT))
PYTHON = Path(os.getenv("RADS_PYTHON", sys.executable))
XML = CLOSURE / "logs" / "final_regression.xml"
LOG = CLOSURE / "logs" / "final_regression.log"
OUT = CLOSURE / "logs" / "final_regression.json"


def sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for block in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(block)
    return digest.hexdigest()


def regression_status(returncode: int, tests: int, failures: int, errors: int, skipped: int) -> str:
    if returncode != 0 or tests <= 0 or failures or errors or skipped:
        return "FAIL"
    return "PASS"


def regression_command(openpyxl_available: bool) -> tuple[list[str], list[dict]]:
    command = [str(PYTHON), "-s", "-X", "utf8", "-m", "pytest", "-q", "tests", f"--junitxml={XML}"]
    excluded = []
    if not openpyxl_available:
        command.append("--ignore=tests/test_pipeline.py")
        excluded.append({"path": "tests/test_pipeline.py", "reason": "openpyxl unavailable; dependency installation prohibited"})
    return command, excluded


def main() -> None:
    XML.parent.mkdir(parents=True, exist_ok=True)
    env = dict(os.environ)
    env.update({
        "PYTHONNOUSERSITE": "1",
        "PYTEST_DISABLE_PLUGIN_AUTOLOAD": "1",
        "POLARS_MAX_THREADS": "1",
        "CUDA_VISIBLE_DEVICES": "",
        "PYTHONPATH": str(PROJECT / "src"),
    })
    command, excluded = regression_command(importlib.util.find_spec("openpyxl") is not None)
    started = datetime.now(timezone.utc).isoformat()
    started_timestamp = datetime.fromisoformat(started).timestamp()
    window_path = CLOSURE / "execution_window.json"
    deadline = None
    timeout = None
    if window_path.is_file():
        window = json.loads(window_path.read_text(encoding="utf-8"))
        deadline = datetime.fromisoformat(str(window["deadline"]).replace("Z", "+00:00"))
        timeout = max(1.0, (deadline - datetime.now(timezone.utc)).total_seconds())
    with LOG.open("w", encoding="utf-8") as handle:
        try:
            completed = subprocess.run(command, cwd=PROJECT, env=env, stdout=handle, stderr=subprocess.STDOUT, check=False, timeout=timeout)
            returncode = completed.returncode
        except subprocess.TimeoutExpired:
            handle.write("\nFINAL_REGRESSION_DEADLINE_EXCEEDED\n")
            returncode = 124
    xml_current = XML.is_file() and XML.stat().st_mtime >= started_timestamp
    root = ET.parse(XML).getroot() if xml_current else ET.Element("testsuite")
    suites = [root] if root.tag == "testsuite" else list(root.iter("testsuite"))
    tests = sum(int(suite.get("tests", 0)) for suite in suites)
    failures = sum(int(suite.get("failures", 0)) for suite in suites)
    errors = sum(int(suite.get("errors", 0)) for suite in suites)
    skipped = sum(int(suite.get("skipped", 0)) for suite in suites)
    result = {
        "schema_version": "1.0",
        "generated_at_utc": datetime.now(timezone.utc).isoformat(),
        "started_at_utc": started,
        "status": regression_status(returncode, tests, failures, errors, skipped),
        "tests": tests,
        "passed": tests - failures - errors - skipped,
        "failed": failures,
        "errors": errors,
        "skipped": skipped,
        "returncode": returncode,
        "deadline_utc": deadline.isoformat() if deadline else None,
        "xml_from_current_run": xml_current,
        "command": command,
        "python_executable": str(PYTHON),
        "isolation": {"PYTHONNOUSERSITE": "1", "s_flag": True, "plugin_autoload": False},
        "excluded": excluded,
        "evidence": [
            {"path": XML.relative_to(ROOT).as_posix(), "sha256": sha256(XML), "bytes": XML.stat().st_size},
            {"path": LOG.relative_to(ROOT).as_posix(), "sha256": sha256(LOG), "bytes": LOG.stat().st_size},
        ],
    }
    OUT.write_text(json.dumps(result, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    print(json.dumps(result, ensure_ascii=False))
    if result["status"] != "PASS":
        raise SystemExit(1)


if __name__ == "__main__":
    main()
