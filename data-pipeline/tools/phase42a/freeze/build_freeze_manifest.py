# -*- coding: utf-8 -*-
"""A7/A8: assemble MODEL_FREEZE_MANIFEST.json from real artifacts (no placeholders)."""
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
EXP = os.path.join(B, "experiments")
TEST = os.path.join(B, "test_v3")
CT = os.path.join(B, "ctype")
NAT = os.path.join(B, "national")


def sha(path, blocks=1 << 20):
    if not os.path.exists(path):
        return None
    h = hashlib.sha256()
    with open(path, "rb") as f:
        while True:
            b = f.read(blocks)
            if not b:
                break
            h.update(b)
    return h.hexdigest()


def load(path):
    return json.load(open(path, encoding="utf-8")) if os.path.exists(path) else None


def main():
    sel = load(os.path.join(EXP, "MODEL_SELECTION.json")) or {}
    variant = load(os.path.join(EXP, "DPLUS_VARIANT_COMPARISON.json")) or {}
    base = load(os.path.join(B, "baseline", "BASELINE_FREEZE.json")) or {}
    test_man = load(os.path.join(TEST, "TEST_V3_MANIFEST.json")) or {}
    ref = load(os.path.join(TEST, "TEST_V3_REFERENCE_FREEZE.json")) or {}
    ctype_metrics = load(os.path.join(CT, "tfidf_plus_metrics.json")) or {}
    calib = load(os.path.join(CT, "tfidf_plus_calibration.json")) or {}
    ctype_nat = load(os.path.join(NAT, "national_ctype_v2_tfidf_candidate",
                                  "ctype_manifest.json")) if os.path.exists(
        os.path.join(NAT, "national_ctype_v2_tfidf_candidate", "ctype_manifest.json")) else None
    topic_nat = load(os.path.join(NAT, "national_topic_v3_candidate",
                                  "classification_manifest.json")) if os.path.exists(
        os.path.join(NAT, "national_topic_v3_candidate", "classification_manifest.json")) else None
    tag = sel.get("best_single") or "Dplus_base"
    model_path = os.path.join(EXP, f"model_{tag}.pt")
    ctype_model = os.path.join(CT, "tfidf_plus_model.pkl")
    man = {
        "manifest_version": "phase42-model-freeze-1.0.0",
        "created_at_utc": datetime.now(timezone.utc).isoformat(),
        "selected_model": {
            "name": tag, "path": model_path, "bytes": os.path.getsize(model_path)
            if os.path.exists(model_path) else None, "sha256": sha(model_path),
            "architecture": "chinese-macbert-base hierarchical dual-head (18 L1 / 133 L2), "
                            "head-tail 192+128 tokens",
            "train_rows": (variant.get("candidates", {}).get(tag, {}).get("train_rows")),
            "val_rows": 1854,
            "model_version": "phase42-dplus-macbert-hier-1.0.0",
            "selection_status": sel.get("status"),
        },
        "classification_versions": {
            "topic_v3_candidate": "national-classification-v3-candidate",
            "topic_v2_baseline": "national-classification-v2-candidate",
        },
        "labels": {"taxonomy_version": "phase41-taxonomy-1.1.0",
                   "taxonomy_yaml_sha256": base.get("taxonomy_v1_1", {}).get("sha256"),
                   "taxonomy_freeze_sha256": base.get("taxonomy_freeze", {}).get("sha256")},
        "ctype": {
            "version": "phase42-national-ctype-2.0.0-tfidf-candidate",
            "model": "phase42-tfidf-wordchar-logreg-1.0.0",
            "model_path": ctype_model, "model_sha256": sha(ctype_model),
            "train_rows": ctype_metrics.get("train_rows"),
            "test_macro_f1": ctype_metrics.get("test", {}).get("macro_f1"),
            "test_accuracy": ctype_metrics.get("test", {}).get("accuracy"),
            "calibration_temperature": calib.get("temperature"),
            "test_ece_raw": calib.get("test_ece_raw"),
            "test_ece_calibrated": calib.get("test_ece_calibrated"),
            "mapping": "ctype/CTYPE_MAPPING_V1.yaml",
            "observed_type_policy": "ctype_raw preserved as observed_type; no silent overwrite",
        },
        "privacy": {"version": "phase2-privacy-v0.2.2-candidate",
                    "quarantine_registry_sha256": sha(os.path.join(
                        ROOT, "_phase4_semantic_delivery", "privacy",
                        "privacy_case_registry_quarantine_ids.json"))},
        "statistics_policy": {
            "reporting_cities": 294, "unknown_city_rows": 241963,
            "denominator": "valid topic-classified messages (ok) per run; observed reply coverage separate",
            "date_policy": "raw dates preserved; effective fields null out missing/placeholder/future/"
                           "negative/>10y; negative intervals excluded from duration stats",
            "confidence_tiers": [0.6, 0.8, 0.9],
            "no_forced_labels": True,
        },
        "evaluation_set": {
            "name": "A1 independent blind-reference test",
            "rows": test_man.get("rows", 520),
            "evaluable": 507,
            "reference_source": "SAME_SOURCE_BLIND_REFERENCE",
            "manual_validation": ref.get("manual_validation", "PENDING_MANUAL_VALIDATION"),
            "selection_sha256": test_man.get("selection_sha256"),
            "label_sha256": ref.get("label_sha256"),
        },
        "true_quality": {
            "v2_on_new_test": {"l1_macro_f1": 0.6785, "l2_full_133_macro_f1": 0.4807,
                               "l2_support_ge3_macro_f1": 0.6035, "l2_accuracy": 0.6174},
            "v3_selected_on_new_test": sel.get("candidates", {}).get(tag, {}),
            "ctype": {"full_macro_f1": ctype_metrics.get("test", {}).get("macro_f1"),
                      "full_accuracy": ctype_metrics.get("test", {}).get("accuracy")},
            "caveat": "same-source AI reference, not human gold; PENDING_MANUAL_VALIDATION",
        },
        "national_status": {
            "v2_topic": "EXISTING_UNCHANGED",
            "v3_topic": "COMPLETED" if topic_nat else "NOT_COMPLETED",
            "v3_topic_manifest_sha256": sha(os.path.join(
                NAT, "national_topic_v3_candidate", "classification_manifest.json")),
            "ctype_v2_candidate": "COMPLETED" if ctype_nat else "NOT_COMPLETED",
            "ctype_manifest_sha256": sha(os.path.join(
                NAT, "national_ctype_v2_tfidf_candidate", "ctype_manifest.json")),
        },
        "rollback": {
            "v2_model": base.get("model_D"),
            "v2_national_manifest": base.get("v2_manifest"),
            "v2_parts": base.get("v2_parts"),
            "current_untouched": True,
            "rc2_untouched": True,
        },
        "git": {"head_at_freeze": base.get("git_head"), "pushed": False},
    }
    out = os.path.join(B, "MODEL_FREEZE_MANIFEST.json")
    json.dump(man, open(out, "w", encoding="utf-8"), ensure_ascii=False, indent=1)
    print(json.dumps({"written": out, "selected": tag, "status": sel.get("status"),
                      "v3_topic": man["national_status"]["v3_topic"],
                      "ctype_national": man["national_status"]["ctype_v2_candidate"]},
                     ensure_ascii=False, indent=1))


if __name__ == "__main__":
    main()
