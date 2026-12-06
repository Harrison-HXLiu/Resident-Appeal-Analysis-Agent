# -*- coding: utf-8 -*-
"""Build the Gate 4.3 candidate quota plan from Gate 1 support evidence."""
import json
import os

import yaml

import sys as _sys
import pathlib as _pl

for _p in _pl.Path(__file__).resolve().parents:
    if (_p / "legacy_paths.py").exists():
        _sys.path.insert(0, str(_p))
        break

from legacy_paths import project_root  # noqa: E402

ROOT = str(project_root())
WD = os.path.join(ROOT, "02_ACTIVE", "phase41_semantic_quality")
TAX = os.path.join(WD, "taxonomy_v1_1", "taxonomy_v1.1.yaml")
QUAL = os.path.join(WD, "gate1", "TEACHER_LABEL_QUALITY.json")
OUT = os.path.join(WD, "gate4", "CANDIDATE_QUOTA_PLAN.json")

QUOTA_ZERO = 150
QUOTA_LT5 = 100
QUOTA_MISSING_L1 = 100
QUOTA_BASE = 60
HARD_TARGET = 2000


def main():
    doc = yaml.safe_load(open(TAX, encoding="utf-8"))
    qual = json.load(open(QUAL, encoding="utf-8"))
    name2id = {s["l2_name"]: s["l2_id"] for l in doc["labels"] for s in l["secondary"]}
    zero = {name2id[n] for n in qual["training_l2_zero_support"]}
    lt5 = {name2id[n] for n in qual["training_l2_lt5"] if n in name2id}
    missing = {"c07", "c12", "c15", "c16"}
    rows = []
    total = 0
    for lv1 in doc["labels"]:
        for s in lv1["secondary"]:
            lid = s["l2_id"]
            l1 = lv1["label_id"].split("_")[0]
            if lid in zero:
                quota, tier = QUOTA_ZERO, "zero_support"
            elif lid in lt5:
                quota, tier = QUOTA_LT5, "lt5_support"
            elif l1 in missing:
                quota, tier = QUOTA_MISSING_L1, "missing_l1"
            else:
                quota, tier = QUOTA_BASE, "long_tail"
            rows.append({"l2_id": lid, "l2_name": s["l2_name"], "l1": l1,
                         "tier": tier, "quota": quota})
            total += quota
    plan = {
        "taxonomy_version": "phase41-taxonomy-1.1.0",
        "pool": os.path.join(ROOT, "_phase4_semantic_delivery", "taxonomy",
                             "topic_research_sample.parquet"),
        "exclude": "6,250 teacher rows (message_id join); template/hash dedup",
        "quota_policy": {
            "zero_support": QUOTA_ZERO,
            "lt5_support": QUOTA_LT5,
            "missing_l1": QUOTA_MISSING_L1,
            "long_tail": QUOTA_BASE,
            "hard_boundary_target": HARD_TARGET,
        },
        "l2_quota_total": total,
        "planned_total_with_hard": total + HARD_TARGET,
        "rows": rows,
    }
    os.makedirs(os.path.dirname(OUT), exist_ok=True)
    json.dump(plan, open(OUT, "w", encoding="utf-8"), ensure_ascii=False, indent=1)
    print(json.dumps({"l2_quota_total": total, "with_hard": total + HARD_TARGET,
                      "zero": len(zero), "lt5": len(lt5)},
                     ensure_ascii=False, indent=1))


if __name__ == "__main__":
    main()
