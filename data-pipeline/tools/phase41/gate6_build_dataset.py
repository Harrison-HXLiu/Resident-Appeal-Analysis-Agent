# -*- coding: utf-8 -*-
"""Build Gate 6 training/validation data from Qoder teacher + candidate labels.

Texts are re-sanitized locally; privacy_flagged and non-ok rows are dropped.
Gate 5 test rows are never included (candidate selection excluded them).
"""
import hashlib
import json
import os
import re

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
AV2 = os.path.join(WD, "annotation_v2")
CAND = os.path.join(WD, "annotation_v2_candidates")
TEACHER_TEXT = os.path.join(ROOT, "_phase3_classification_statistics", "annotation_release",
                            "annotation_all.parquet")
POOL_TEXT = os.path.join(ROOT, "_phase4_semantic_delivery", "taxonomy",
                         "topic_research_sample.parquet")
OUTDIR = os.path.join(WD, "gate6")
SEED = 20261205
VAL_RATIO = 0.10

import sys
sys.path.insert(0, os.path.join(WD, "tools"))
import annotation_workbench as aw  # noqa: E402


def load_preds(path):
    rows = []
    for line in open(path, encoding="utf-8"):
        r = json.loads(line)
        if (r.get("annotation_status") == "completed"
                and r.get("data_quality_status") == "ok"
                and r.get("topic_l1_id") and r.get("topic_l2_id")):
            rows.append(r)
    return pl.DataFrame(rows)


def main():
    terms = json.load(open(os.path.join(AV2, "private", "privacy_entity_terms.json"),
                           encoding="utf-8"))["approved_terms"]
    tpred = load_preds(os.path.join(AV2, "teacher_predictions.jsonl")).with_columns(
        pl.lit("teacher").alias("origin"))
    cpred = load_preds(os.path.join(CAND, "teacher_predictions.jsonl")).with_columns(
        pl.lit("candidate").alias("origin"))
    pred = pl.concat([tpred, cpred], how="diagonal_relaxed")
    pred = pred.select(["sample_id", "origin", "topic_l1_id", "topic_l2_id",
                        "ctype_normalized", "ambiguity_flag", "confidence_level"])

    tmap = pl.read_parquet(os.path.join(AV2, "private", "sample_map.parquet")).select(
        ["sample_id", "message_id"])
    cmap = pl.read_parquet(os.path.join(CAND, "private", "sample_map.parquet")).select(
        ["sample_id", "message_id"])
    smap = pl.concat([tmap, cmap], how="vertical")
    df = pred.join(smap, on="sample_id", how="left")

    ttext = pl.read_parquet(TEACHER_TEXT, columns=["message_id", "title_masked", "content_masked"])
    ptext = pl.read_parquet(POOL_TEXT, columns=["message_id", "title_masked", "content_masked"])
    text = pl.concat([ttext, ptext], how="vertical").unique("message_id", keep="first")
    df = df.join(text, on="message_id", how="left")

    rows = []
    seen = set()
    for r in df.to_dicts():
        raw = ((r["title_masked"] or "") + " " + (r["content_masked"] or "")).strip()
        safe, _, residual = aw.sanitize(raw, terms)
        if residual or len(safe) < 10:
            continue
        norm = re.sub(r"[\s\W_]+", "", safe)
        h = hashlib.sha1(norm.encode("utf-8")).hexdigest()
        if h in seen:
            continue
        seen.add(h)
        rows.append({"sample_id": r["sample_id"], "origin": r["origin"],
                     "text": safe, "l1": r["topic_l1_id"].split("_")[0],
                     "l2": r["topic_l2_id"], "ctype": r["ctype_normalized"],
                     "ambiguity": bool(r["ambiguity_flag"]),
                     "confidence": float(r["confidence_level"] or 0.0)})
    data = pl.DataFrame(rows)
    data = data.with_columns(pl.Series("_r", [hashlib.md5(
        (str(SEED) + x).encode()).hexdigest() for x in data["l2"]])).sort("_r").drop("_r")
    # stratified 10% validation by L2, at least 2 per sufficiently large class
    val_idx = set()
    for l2, group in data.group_by("l2"):
        idx = group["sample_id"].to_list()
        k = max(2, int(round(len(idx) * VAL_RATIO))) if len(idx) >= 5 else 1
        val_idx.update(idx[:k])
    train = data.filter(~pl.col("sample_id").is_in(list(val_idx)))
    val = data.filter(pl.col("sample_id").is_in(list(val_idx)))
    os.makedirs(OUTDIR, exist_ok=True)
    train.write_parquet(os.path.join(OUTDIR, "dataset_train.parquet"))
    val.write_parquet(os.path.join(OUTDIR, "dataset_val.parquet"))
    man = {"seed": SEED, "train_rows": train.height, "val_rows": val.height,
           "origins": dict(train.group_by("origin").len().iter_rows()),
           "l1_distinct": data["l1"].n_unique(), "l2_distinct": data["l2"].n_unique(),
           "excluded_privacy_or_nonok": True,
           "val_ratio": round(val.height / data.height, 4)}
    json.dump(man, open(os.path.join(OUTDIR, "DATASET_MANIFEST.json"), "w", encoding="utf-8"),
              ensure_ascii=False, indent=1)
    print(json.dumps(man, ensure_ascii=False, indent=1))


if __name__ == "__main__":
    main()
