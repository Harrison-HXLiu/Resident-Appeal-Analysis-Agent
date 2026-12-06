# -*- coding: utf-8 -*-
"""A2: select targeted supplementary training candidates (600) from RC2 overlay."""
import glob
import hashlib
import json
import os
import re
from collections import Counter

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
BASE = os.path.join(ROOT, "02_ACTIVE", "phase42_model_freeze")
OUT = os.path.join(BASE, "training_supp")
OVERLAY = os.path.join(ROOT, "_phase26_recovery_v2", "overlay", "rads_phase2_overlay_v2")
INDEX = os.path.join(ROOT, "warehouse", "releases", "current_message_index.parquet")
POOL = os.path.join(ROOT, "_phase4_semantic_delivery", "taxonomy", "topic_research_sample.parquet")
PRED = os.path.join(WD, "gate8", "national_classification_v2_candidate", "predictions", "part-*.parquet")
MAPS = [os.path.join(WD, "annotation_v2", "private", "sample_map.parquet"),
        os.path.join(WD, "annotation_v2_candidates", "private", "sample_map.parquet"),
        os.path.join(WD, "annotation_v2_tests", "private", "sample_map.parquet"),
        os.path.join(BASE, "test_v3", "workbench", "private", "sample_map.parquet")]
SEED = "phase42-supp-20261205"
RARE = {"c10s05": 60, "c07s02": 70, "c07s01": 50, "c11s05": 40, "c13s04": 30,
        "c13s06": 40, "c11s07": 30, "c08s06": 30, "c16s03": 30, "c07s03": 30}
N = 600


def norm(t):
    return re.sub(r"[\s\W_]+", "", t or "")


def h(mid):
    return hashlib.sha256((SEED + mid).encode()).hexdigest()


def main():
    os.makedirs(OUT, exist_ok=True)
    excluded = set(pl.read_parquet(POOL).select("message_id")["message_id"].to_list())
    for p in MAPS:
        if os.path.exists(p):
            excluded |= set(pl.read_parquet(p).select("message_id")["message_id"].to_list())
    idx = pl.scan_parquet(INDEX).select(["message_id", "content_hash"]).filter(
        pl.col("message_id").is_in(list(excluded))).collect(engine="streaming")
    excluded_h = set(x for x in idx["content_hash"].to_list() if x)
    p = pl.scan_parquet(PRED).select(
        ["message_id", "l1_id", "l2_id", "model_confidence"]).filter(
        ~pl.col("message_id").is_in(list(excluded))).collect(engine="streaming")
    chosen = []
    reasons = {}
    for l2, cap in RARE.items():
        ids = p.filter(pl.col("l2_id") == l2)["message_id"].to_list()
        ids = sorted(set(ids), key=h)[:cap]
        chosen += ids
        for x in ids:
            reasons[x] = "rare_l2:" + l2
    c18 = p.filter((pl.col("l1_id") == "c18") & (pl.col("l2_id") != "c18s01"))["message_id"].to_list()
    c18 = sorted(set(c18), key=h)[:100]
    chosen += c18
    for x in c18:
        reasons[x] = "c18_cross_domain"
    low = p.filter(pl.col("model_confidence") < 0.4)["message_id"].to_list()
    low = sorted(set(low) - set(chosen), key=h)[:150]
    chosen += low
    for x in low:
        reasons[x] = "low_confidence"
    chosen = list(dict.fromkeys(chosen))
    if len(chosen) < N:
        more = sorted(set(p["message_id"].to_list()) - set(excluded) - set(chosen), key=h)
        for x in more[:N - len(chosen)]:
            chosen.append(x); reasons[x] = "fill"
    chosen = chosen[:N]
    ov = pl.scan_parquet(os.path.join(OVERLAY, "part-*.parquet")).select(
        ["message_id", "title_masked", "content_masked", "content_hash", "city_code", "post_date"]).filter(
        pl.col("message_id").is_in(chosen)).collect(engine="streaming")
    # dedup normalized text vs excluded sources
    pool = pl.read_parquet(POOL, columns=["message_id", "title_masked", "content_masked"])
    poolh = {norm((r["title_masked"] or "") + " " + (r["content_masked"] or "")) for r in pool.to_dicts()}
    for pth in [os.path.join(ROOT, "_phase3_classification_statistics", "annotation_release", "annotation_all.parquet"),
                POOL, os.path.join(BASE, "test_v3", "test_inputs.parquet")]:
        t = pl.read_parquet(pth, columns=["message_id", "title_masked", "content_masked"])
        for r in t.to_dicts():
            poolh.add(norm((r["title_masked"] or "") + " " + (r["content_masked"] or "")))
    rows = []
    for r in ov.to_dicts():
        t = ((r["title_masked"] or "") + " " + (r["content_masked"] or "")).strip()
        if len(t) < 10 or norm(t) in poolh:
            continue
        rows.append({"message_id": r["message_id"], "title_masked": r["title_masked"],
                     "content_masked": r["content_masked"], "city_code": r["city_code"],
                     "post_date": r["post_date"], "hard_reason": reasons.get(r["message_id"], "fill")})
    df = pl.DataFrame(rows)
    df.select(["message_id", "title_masked", "content_masked"]).write_parquet(
        os.path.join(OUT, "supp_inputs.parquet"))
    sel = df.select(["message_id", "city_code", "post_date", "hard_reason"]).with_columns([
        pl.lit("supplement").alias("sample_type"), pl.lit(1).alias("weight"),
        pl.lit(0).alias("chars"), pl.col("post_date").cast(pl.Utf8).str.slice(0, 7).alias("quarter"),
    ])
    sel.write_parquet(os.path.join(OUT, "supp_selection.parquet"))
    man = {"selected": df.height, "requested": N, "reasons": dict(Counter(df["hard_reason"].to_list())),
           "excluded_ids": len(excluded), "excluded_hashes": len(excluded_h),
           "seed": SEED, "note": "targeted supplement; final labels by Qoder blind"}
    json.dump(man, open(os.path.join(OUT, "SUPP_MANIFEST.json"), "w", encoding="utf-8"),
              ensure_ascii=False, indent=1)
    print(json.dumps(man, ensure_ascii=False, indent=1))


if __name__ == "__main__":
    main()
