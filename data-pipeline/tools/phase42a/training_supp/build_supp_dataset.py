# -*- coding: utf-8 -*-
"""Merge validated supplement labels into the Phase 4.1 training split."""
import json
import os
import re
import sys

import polars as pl

import sys as _sys
import pathlib as _pl

for _p in _pl.Path(__file__).resolve().parents:
    if (_p / "legacy_paths.py").exists():
        _sys.path.insert(0, str(_p))
        break

from legacy_paths import project_root  # noqa: E402

ROOT = str(project_root())
WD = os.path.join(ROOT, "02_ACTIVE", "phase41_semantic_quality")
B = os.path.join(ROOT, "02_ACTIVE", "phase42_model_freeze")
SUP = os.path.join(B, "training_supp", "workbench")
OUT = os.path.join(B, "experiments")
sys.path.insert(0, os.path.join(WD, "tools"))
import annotation_workbench as aw  # noqa: E402


def norm(x):
    return re.sub(r"[\s\W_]+", "", x or "")


def main():
    os.makedirs(OUT, exist_ok=True)
    rows = []
    for line in open(os.path.join(SUP, "teacher_predictions.jsonl"), encoding="utf-8"):
        r = json.loads(line)
        if not (r.get("annotation_status") == "completed" and r.get("data_quality_status") == "ok"
                and r.get("topic_l1_id") and r.get("topic_l2_id")):
            continue
        rows.append(r)
    smap = pl.read_parquet(os.path.join(SUP, "private", "sample_map.parquet")).select(
        ["sample_id", "message_id"])
    inputs = pl.read_parquet(os.path.join(B, "training_supp", "supp_inputs.parquet"))
    terms = json.load(open(os.path.join(SUP, "private", "privacy_entity_terms.json"),
                           encoding="utf-8"))["approved_terms"]
    df = pl.DataFrame(rows).join(smap, on="sample_id", how="left").join(inputs, on="message_id", how="left")
    out = []
    for r in df.to_dicts():
        text = ((r["title_masked"] or "") + " " + (r["content_masked"] or "")).strip()
        safe, _, res = aw.sanitize(text, terms)
        if res or len(safe) < 10:
            continue
        out.append({"sample_id": r["sample_id"], "origin": "supplement", "text": safe,
                    "l1": r["topic_l1_id"].split("_")[0], "l2": r["topic_l2_id"],
                    "ctype": r["ctype_normalized"], "ambiguity": bool(r["ambiguity_flag"]),
                    "confidence": float(r["confidence_level"] or 0.0)})
    supp = pl.DataFrame(out)
    base = pl.read_parquet(os.path.join(WD, "gate6", "dataset_train.parquet"))
    have = {norm(x) for x in base["text"].to_list()}
    supp = supp.filter(~pl.col("text").map_elements(norm, return_dtype=pl.Utf8).is_in(list(have)))
    merged = pl.concat([base, supp.select(base.columns)], how="vertical")
    merged.write_parquet(os.path.join(OUT, "dataset_train_plus.parquet"))
    man = {"base_train": base.height, "supplement_labeled": len(rows),
           "supplement_usable": supp.height, "merged_train": merged.height,
           "supplement_c18s01": supp.filter(pl.col("l2") == "c18s01").height,
           "merged_c18s01": merged.filter(pl.col("l2") == "c18s01").height,
           "supplement_l2_distinct": supp["l2"].n_unique(),
           "val_unchanged": os.path.join(WD, "gate6", "dataset_val.parquet")}
    json.dump(man, open(os.path.join(OUT, "SUPP_DATASET_MANIFEST.json"), "w",
                        encoding="utf-8"), ensure_ascii=False, indent=1)
    print(json.dumps(man, ensure_ascii=False, indent=1))


if __name__ == "__main__":
    main()
