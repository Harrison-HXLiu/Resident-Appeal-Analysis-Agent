# -*- coding: utf-8 -*-
"""Hash key Phase 4.2-A evidence files for audit."""
import hashlib
import json
import os
from datetime import datetime, timezone

import sys as _sys
import pathlib as _pl

for _p in _pl.Path(__file__).resolve().parents:
    if (_p / "legacy_paths.py").exists():
        _sys.path.insert(0, str(_p))
        break

from legacy_paths import project_root  # noqa: E402

ROOT = str(project_root())
B = os.path.join(ROOT, "02_ACTIVE", "phase42_model_freeze")
FILES = [
    "MODEL_FREEZE_MANIFEST.json",
    "PHASE42_OVERNIGHT_MASTER_REPORT.md",
    "PHASE42_MODEL_FREEZE_DECISION.md",
    "PHASE42_PROGRESS.json",
    "baseline/BASELINE_FREEZE.json",
    "test_v3/TEST_V3_MANIFEST.json",
    "test_v3/TEST_V3_REFERENCE_FREEZE.json",
    "test_v3/V2_TEST_METRICS.json",
    "training_supp/SUPP_ANNOTATION_SUMMARY.json",
    "training_supp/../experiments/SUPP_DATASET_MANIFEST.json",
    "experiments/model_Dplus_base.pt",
    "experiments/metrics_Dplus_base.json",
    "experiments/metrics_Dplus_supp.json",
    "experiments/TEST_METRICS_Dplus_base.json",
    "experiments/MODEL_SELECTION.json",
    "experiments/DPLUS_VARIANT_COMPARISON.json",
    "experiments/bge_head.pkl",
    "experiments/metrics_BGE.json",
    "experiments/A5_STABILITY_Dplus_base.json",
    "ctype/tfidf_plus_model.pkl",
    "ctype/tfidf_plus_metrics.json",
    "ctype/tfidf_plus_calibration.json",
    "ctype/CTYPE_MAPPING_V1.yaml",
    "geo/reporting_city_index_v42.parquet",
    "geo/A6_GEO_RECONCILIATION.json",
    "date_quality/DATE_QUALITY_REPORT.json",
    "date_quality/facts_v42_date_view.parquet",
    "national/national_ctype_v2_tfidf_candidate/ctype_manifest.json",
    "national/national_ctype_v2_tfidf_candidate/statistics/ctype_summary.json",
    "national/national_topic_v3_candidate/classification_manifest.json",
    "national/national_topic_v3_candidate/statistics/coverage.json",
    "national/national_topic_v3_candidate/statistics/V2_V3_COMPARISON.json",
]


def sha(path):
    h = hashlib.sha256()
    with open(path, "rb") as f:
        while True:
            b = f.read(1 << 20)
            if not b:
                break
            h.update(b)
    return h.hexdigest()


def main():
    out = {"generated_at_utc": datetime.now(timezone.utc).isoformat(), "files": {}}
    for rel in FILES:
        p = os.path.join(B, rel) if not rel.startswith("training_supp/../") else \
            os.path.join(B, rel.replace("training_supp/../", ""))
        p = os.path.normpath(p)
        if os.path.exists(p):
            out["files"][rel] = {"path": p, "bytes": os.path.getsize(p), "sha256": sha(p)}
        else:
            out["files"][rel] = {"path": p, "missing": True}
    json.dump(out, open(os.path.join(B, "freeze", "EVIDENCE_INDEX.json"), "w",
                        encoding="utf-8"), ensure_ascii=False, indent=1)
    print(json.dumps({"written": "freeze/EVIDENCE_INDEX.json",
                      "present": sum(1 for v in out["files"].values() if "sha256" in v),
                      "missing": [k for k, v in out["files"].items() if v.get("missing")]},
                     ensure_ascii=False, indent=1))


if __name__ == "__main__":
    main()
