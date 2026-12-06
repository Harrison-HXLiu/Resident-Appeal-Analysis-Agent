# -*- coding: utf-8 -*-
"""Aggregate QA for validated Qoder annotations (no text is read)."""
import json
import os
from collections import Counter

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
AV2 = os.environ.get("RADS_ANNOTATION_WORKDIR") or os.path.join(WD, "annotation_v2")
PRED = os.path.join(AV2, "teacher_predictions.jsonl")
TAX = os.path.join(WD, "taxonomy_v1_1", "taxonomy_v1.1.yaml")
OUT = os.path.join(AV2, "validation", "COHORT_AUDIT.json")


def main():
    doc = yaml.safe_load(open(TAX, encoding="utf-8"))
    l2_parent = {}
    l1_ids = set()
    for lv1 in doc["labels"]:
        key = lv1["label_id"].split("_")[0]
        l1_ids.add(key)
        for s in lv1["secondary"]:
            l2_parent[s["l2_id"]] = key

    rows = []
    if os.path.exists(PRED):
        with open(PRED, encoding="utf-8") as f:
            rows = [json.loads(l) for l in f if l.strip()]

    per_l1 = Counter()
    per_l2 = Counter()
    per_nature = Counter()
    per_quality = Counter()
    per_batch = Counter()
    reasons = Counter()
    bad_parent = []
    missing_l1 = []
    conf = []
    amb = 0
    aux_n = Counter()
    for r in rows:
        l1 = (r.get("topic_l1_id") or "").split("_")[0]
        l2 = r.get("topic_l2_id")
        dq = r.get("data_quality_status")
        per_batch[r.get("batch_id")] += 1
        per_quality[dq] += 1
        if dq == "ok":
            if l1:
                per_l1[l1] += 1
            else:
                missing_l1.append(r.get("sample_id"))
            if l2:
                per_l2[l2] += 1
                if l2_parent.get(l2) != l1:
                    bad_parent.append((r.get("sample_id"), l1, l2))
            per_nature[r.get("ctype_normalized")] += 1
        if r.get("ambiguity_flag"):
            amb += 1
        c = r.get("confidence_level")
        if isinstance(c, (int, float)):
            conf.append(float(c))
        aux_n[len(r.get("auxiliary_topic_ids") or [])] += 1
        reasons[r.get("short_reason")] += 1

    dup_reasons = {k: v for k, v in reasons.items() if v > 1 and k}
    l1_cov = sorted(per_l1)
    summary = {
        "rows": len(rows),
        "batches": len(per_batch),
        "per_l1": dict(sorted(per_l1.items())),
        "l1_coverage": len(per_l1),
        "missing_l1": sorted(set(l1_ids) - set(per_l1)),
        "per_l2_distinct": len(per_l2),
        "per_nature": dict(per_nature.most_common()),
        "per_quality": dict(per_quality),
        "ambiguity_rate": round(amb / len(rows), 4) if rows else None,
        "mean_confidence": round(sum(conf) / len(conf), 4) if conf else None,
        "min_confidence": min(conf) if conf else None,
        "aux_len_distribution": dict(sorted(aux_n.items())),
        "duplicate_reason_values": len(dup_reasons),
        "duplicate_reason_rows": sum(dup_reasons.values()),
        "bad_parent_rows": len(bad_parent),
        "missing_l1_topic_rows": len(missing_l1),
        "c18_share_of_ok": round(per_l1.get("c18", 0) / sum(per_l1.values()), 4) if per_l1 else None,
        "per_batch": dict(sorted(per_batch.items())),
    }
    os.makedirs(os.path.dirname(OUT), exist_ok=True)
    with open(OUT, "w", encoding="utf-8") as f:
        json.dump(summary, f, ensure_ascii=False, indent=1)
    print(json.dumps(summary, ensure_ascii=False, indent=1))


if __name__ == "__main__":
    main()
