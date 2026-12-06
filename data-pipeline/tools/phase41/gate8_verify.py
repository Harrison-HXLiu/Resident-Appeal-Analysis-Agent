# -*- coding: utf-8 -*-
"""Gate 8 national V2 verification."""
import glob
import hashlib
import json
import os
from collections import Counter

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
PRED = os.path.join(WD, "gate8", "national_classification_v2_candidate", "predictions")
OUT = os.path.join(WD, "gate8", "national_classification_v2_candidate")
INDEX = os.path.join(ROOT, "warehouse", "releases", "current_message_index.parquet")
TAX = os.path.join(WD, "taxonomy_v1_1", "taxonomy_v1.1.yaml")
V1MAN = os.path.join(ROOT, "_phase4_semantic_delivery", "national_classification",
                     "classification_manifest.json")


def main():
    tax = yaml.safe_load(open(TAX, encoding="utf-8"))
    l1s = {l["label_id"].split("_")[0] for l in tax["labels"]}
    parent = {s["l2_id"]: l["label_id"].split("_")[0] for l in tax["labels"] for s in l["secondary"]}
    p = pl.scan_parquet(os.path.join(PRED, "part-*.parquet"))
    rows = p.select(pl.len()).collect().item()
    uniq = p.select(pl.col("message_id").n_unique()).collect().item()
    status = {r["status"]: r["len"] for r in p.group_by("status").len().collect().to_dicts()}
    ok = p.filter(pl.col("status") == "ok")
    l1 = {r["l1_id"]: r["len"] for r in ok.group_by("l1_id").len().collect().to_dicts()}
    l2 = {r["l2_id"]: r["len"] for r in ok.group_by("l2_id").len().collect().to_dicts()}
    bad_l1 = sorted(set(l1) - l1s)
    bad_parent = int(ok.filter(pl.col("l2_id").is_not_null()
                               & (pl.col("l2_id").replace_strict(parent, default=None)
                                  != pl.col("l1_id"))).select(pl.len()).collect().item())
    low = int(ok.filter(pl.col("l1_confidence") < 0.5).select(pl.len()).collect().item())
    city = int(ok.filter(pl.col("city_code").is_not_null()).select(pl.len()).collect().item())
    quarter = int(ok.filter(pl.col("quarter").is_not_null()).select(pl.len()).collect().item())
    ok_total = sum(l1.values())
    top = max(l1.values()) / ok_total if ok_total else None
    idx = pl.scan_parquet(INDEX).select("message_id").unique()
    pm = p.select("message_id").unique()
    missing = idx.join(pm, on="message_id", how="anti").select(pl.len()).collect(engine="streaming").item()
    extra = pm.join(idx, on="message_id", how="anti").select(pl.len()).collect(engine="streaming").item()

    parts = sorted(glob.glob(os.path.join(PRED, "part-*.parquet")))
    sha_rows = []
    for f in parts:
        h = hashlib.sha256()
        with open(f, "rb") as fh:
            for b in iter(lambda: fh.read(1 << 20), b""):
                h.update(b)
        sha_rows.append({"part": os.path.basename(f), "sha256": h.hexdigest(),
                         "rows": pl.read_parquet(f).height})
    pl.DataFrame(sha_rows).write_csv(os.path.join(OUT, "PART_SHA256.csv"))

    v1 = json.load(open(V1MAN, encoding="utf-8"))
    v1dist = v1.get("l1_distribution", {})
    v1_total = sum(v for k, v in v1dist.items() if k and k != "null")
    change = {}
    for k in sorted(set(l1) | set(v1dist)):
        if k in (None, "null"):
            continue
        a = l1.get(k, 0) / ok_total if ok_total else 0
        b = v1dist.get(k, 0) / v1_total if v1_total else 0
        change[k] = {"v2_share": round(a, 4), "v1_share": round(b, 4),
                     "delta_pp": round((a - b) * 100, 2)}
    l2_names = {s["l2_id"]: s["l2_name"] for l in tax["labels"] for s in l["secondary"]}
    missing_l2 = sorted(set(l2_names) - set(l2))
    rec = {
        "rows": rows,
        "missing_l2": missing_l2,
        "missing_l2_names": [l2_names[x] for x in missing_l2], "unique_message_ids": uniq, "duplicate_message_ids": rows - uniq,
        "status_counts": status, "ok": ok_total,
        "l1_distinct": len(l1), "l2_distinct": len(l2),
        "bad_l1": bad_l1, "bad_l2_parent_rows": bad_parent,
        "low_confidence_rows": low,
        "low_confidence_ratio": round(low / ok_total, 4) if ok_total else None,
        "city_nonnull_rows": city, "quarter_nonnull_rows": quarter,
        "coverage_of_valid_text": round(ok_total / 4582418, 4),
        "top_l1_share": round(top, 4) if top else None,
        "missing_vs_current_index": missing, "extra_vs_current_index": extra,
        "four_missing_l1_v1": {k: l1.get(k, 0) for k in ("c07", "c12", "c15", "c16")},
        "l1_distribution": dict(sorted(l1.items())),
        "v1_v2_share_change": change,
        "part_files": len(parts),
        "part_sha256_csv": "PART_SHA256.csv",
        "note": "national V2 candidate; approval_status remains candidate_pending_approval",
    }
    json.dump(rec, open(os.path.join(OUT, "GATE8_VERIFICATION.json"), "w", encoding="utf-8"),
              ensure_ascii=False, indent=1)
    print(json.dumps({k: rec[k] for k in
                      ["rows", "unique_message_ids", "status_counts", "l1_distinct", "l2_distinct",
                       "bad_l1", "bad_l2_parent_rows", "missing_vs_current_index",
                       "extra_vs_current_index", "coverage_of_valid_text",
                       "four_missing_l1_v1"]}, ensure_ascii=False, indent=1))


if __name__ == "__main__":
    main()
