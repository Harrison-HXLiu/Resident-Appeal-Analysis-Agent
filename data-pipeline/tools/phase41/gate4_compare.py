# -*- coding: utf-8 -*-
"""Gate 4: compare Qoder v1.1 re-annotations against the Phase 4 teacher labels.

Reads annotation_v2/teacher_predictions.jsonl (only completed batches), joins the
private sample map for old labels, maps old L2 names to v1.1 IDs, and writes
aggregate evidence. Never prints sample text or the private mapping.
"""
import argparse
import json
import os
from collections import Counter, defaultdict

import polars as pl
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
AV2 = os.path.join(WD, "annotation_v2")
PRED = os.path.join(AV2, "teacher_predictions.jsonl")
MAP = os.path.join(AV2, "private", "sample_map.parquet")
TAX = os.path.join(WD, "taxonomy_v1_1", "taxonomy_v1.1.yaml")
MIG = os.path.join(WD, "taxonomy_v1_1", "taxonomy_migration_v1_to_v1.1.json")
OUT = os.path.join(WD, "gate4")


def load_taxonomy():
    y = yaml.safe_load(open(TAX, encoding="utf-8"))
    l1_name = {}
    l2_name = {}
    l2_parent = {}
    for lv1 in y["labels"]:
        key = lv1["label_id"].split("_")[0]
        l1_name[key] = lv1["name"]
        for s in lv1["secondary"]:
            l2_name[s["l2_id"]] = s["l2_name"]
            l2_parent[s["l2_id"]] = key
    return l1_name, l2_name, l2_parent


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--out-dir", default=OUT)
    args = ap.parse_args()
    os.makedirs(args.out_dir, exist_ok=True)

    l1_name, l2_name, l2_parent = load_taxonomy()
    old_by_parent = defaultdict(dict)
    for lid, name in l2_name.items():
        old_by_parent[l2_parent[lid]][name] = lid

    rows = []
    with open(PRED, encoding="utf-8") as f:
        for line in f:
            line = line.strip()
            if line:
                rows.append(json.loads(line))
    pred = pl.DataFrame(rows)
    if pred.height == 0:
        raise SystemExit("no teacher predictions yet")

    smap = pl.read_parquet(MAP).select(
        ["sample_id", "message_id", "old_l1", "old_l2", "old_row_status"])
    df = pred.join(smap, on="sample_id", how="left")

    total = df.height
    missing_map = df.filter(pl.col("message_id").is_null()).height

    def old_v11(l1, name):
        if not l1 or not name:
            return None
        if l1 == "c17" and name == "表扬感谢":
            return "RETIRED:c17s09"
        if l1 == "c18" and name == "平台表单噪声":
            return "RETIRED:c18s03"
        return old_by_parent.get(l1, {}).get(name)

    records = []
    for r in df.to_dicts():
        n_l1 = (r.get("topic_l1_id") or "").split("_")[0]
        n_l2 = r.get("topic_l2_id")
        o_l1 = r.get("old_l1")
        o_l2_name = r.get("old_l2")
        o_l2 = old_v11(o_l1, o_l2_name)
        records.append({
            "sample_id": r["sample_id"],
            "new_l1": n_l1,
            "new_l2": n_l2,
            "new_nature": r.get("ctype_normalized"),
            "new_dq": r.get("data_quality_status"),
            "old_l1": o_l1,
            "old_l2_name": o_l2_name,
            "old_l2_v11": o_l2,
            "l1_same": bool(n_l1 and o_l1 and n_l1 == o_l1),
            "l2_same": bool(n_l2 and o_l2 and n_l2 == o_l2),
            "old_unmapped": o_l2 is None,
            "old_retired": bool(o_l2 and o_l2.startswith("RETIRED:")),
        })
    rec = pl.DataFrame(records)
    rec.write_csv(os.path.join(args.out_dir, "OLD_VS_NEW_ROWS.csv"))

    l1_same = rec.filter(pl.col("l1_same")).height
    l2_same = rec.filter(pl.col("l2_same")).height
    unmapped = rec.filter(pl.col("old_unmapped")).height
    retired = rec.filter(pl.col("old_retired")).height
    ok = rec.filter(pl.col("new_dq") == "ok").height

    l1_conf = Counter()
    l2_conf = Counter()
    for r in records:
        if r["new_dq"] != "ok":
            continue
        l1_conf[(r["old_l1"], r["new_l1"])] += 1
        l2_conf[(r["old_l2_v11"], r["new_l2"])] += 1

    conf_rows = []
    for (ol1, nl1), n in l1_conf.most_common():
        conf_rows.append({"level": "L1", "old": ol1, "new": nl1, "count": n})
    for (ol2, nl2), n in l2_conf.most_common():
        conf_rows.append({"level": "L2", "old": ol2, "new": nl2, "count": n})
    pl.DataFrame(conf_rows).write_csv(os.path.join(args.out_dir, "OLD_VS_NEW_CONFUSION.csv"))

    per_l1 = Counter(r["new_l1"] for r in records if r["new_dq"] == "ok")
    summary = {
        "compared_rows": total,
        "map_missing": missing_map,
        "new_ok_rows": ok,
        "new_non_ok_rows": total - ok,
        "old_l2_unmapped": unmapped,
        "old_l2_retired_candidates": retired,
        "l1_agreement": round(l1_same / total, 4) if total else None,
        "l2_agreement": round(l2_same / total, 4) if total else None,
        "l1_agreement_ok_only": round(rec.filter(pl.col("new_dq") == "ok").filter(pl.col("l1_same")).height / ok, 4) if ok else None,
        "l2_agreement_ok_only": round(rec.filter(pl.col("new_dq") == "ok").filter(pl.col("l2_same")).height / ok, 4) if ok else None,
        "new_l1_distribution": dict(sorted(per_l1.items())),
        "taxonomy_version": "phase41-taxonomy-1.1.0",
    }
    with open(os.path.join(args.out_dir, "OLD_VS_NEW_SUMMARY.json"), "w", encoding="utf-8") as f:
        json.dump(summary, f, ensure_ascii=False, indent=1)
    print(json.dumps(summary, ensure_ascii=False, indent=1))


if __name__ == "__main__":
    main()
