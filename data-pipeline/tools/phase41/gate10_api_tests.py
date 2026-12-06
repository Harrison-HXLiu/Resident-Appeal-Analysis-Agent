# -*- coding: utf-8 -*-
"""Gate 10: real tests for the 15 read-only V2 APIs."""
import json
import os
import sys

import sys as _sys
import pathlib as _pl

for _p in _pl.Path(__file__).resolve().parents:
    if (_p / "legacy_paths.py").exists():
        _sys.path.insert(0, str(_p))
        break

from legacy_paths import project_root  # noqa: E402

ROOT = str(project_root())
WD = os.path.join(ROOT, "02_ACTIVE", "phase41_semantic_quality")
sys.path.insert(0, os.path.join(WD, "tools"))
from gate10_backend_api import call  # noqa: E402

OUT = os.path.join(WD, "gate10")
GOOD = [
    ("data_versions", {}),
    ("national_statistics", {}),
    ("province_statistics", {"limit": 5}),
    ("city_statistics", {"limit": 5}),
    ("city_detail", {"city_id": "320500"}),
    ("city_quarters", {"city_id": "320500"}),
    ("city_topics", {"city_id": "320500", "level": "l2", "top_n": 10}),
    ("city_hotspots", {"city_id": "320500", "top_n": 10}),
    ("map_overview", {}),
    ("map_cities", {"limit": 5}),
    ("reports_index", {"limit": 5}),
    ("report_meta", {"city_id": "320500", "quarter": "2026-Q2"}),
    ("report_fact_pack", {"city_id": "320500", "quarter": "2026-Q2"}),
    ("classification_quality", {}),
    ("coverage_quality", {}),
]
BAD = [
    ("city_topics", {"city_id": "320500", "level": "l3"}),
    ("city_detail", {"city_id": "999999"}),
    ("city_topics", {"city_id": "320500", "quarter": "1999-Q1"}),
    ("province_statistics", {"region": "火星"}),
    ("city_statistics", {"limit": "abc"}),
]


def main():
    os.makedirs(OUT, exist_ok=True)
    results = {"good": [], "bad": []}
    for name, params in GOOD:
        r = call(name, params)
        results["good"].append({"capability": name, "status": r["status"],
                                "error_code": r["error_code"], "latency_ms": r["latency_ms"]})
    for name, params in BAD:
        r = call(name, params)
        results["bad"].append({"capability": name, "params": params, "status": r["status"],
                               "error_code": r["error_code"]})
    ok_good = all(x["status"] == "OK" for x in results["good"])
    ok_bad = all(x["error_code"] in ("INVALID_ARGUMENT", "NOT_FOUND") for x in results["bad"])
    results["verdict"] = "PASS" if ok_good and ok_bad else "FAIL"
    json.dump(results, open(os.path.join(OUT, "API_TEST_RESULTS.json"), "w", encoding="utf-8"),
              ensure_ascii=False, indent=1)
    print(json.dumps(results, ensure_ascii=False, indent=1))
    raise SystemExit(0 if results["verdict"] == "PASS" else 2)


if __name__ == "__main__":
    main()
