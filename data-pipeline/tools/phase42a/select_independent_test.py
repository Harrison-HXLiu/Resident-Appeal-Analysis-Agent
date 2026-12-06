# -*- coding: utf-8 -*-
"""Build Phase 4.2-A independent evaluation set from RC2 overlay.

Excludes 6,250 teacher, 13,070 candidate, old Gate5 200, 77,801 research pool,
and content-hash duplicates. 400 probability + 120 targeted hard rows.
"""
import glob
import hashlib
import json
import os
import re
from collections import Counter
from datetime import date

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
OUT = os.path.join(BASE, "test_v3")
OVERLAY = os.path.join(ROOT, "_phase26_recovery_v2", "overlay", "rads_phase2_overlay_v2")
INDEX = os.path.join(ROOT, "warehouse", "releases", "current_message_index.parquet")
POOL = os.path.join(ROOT, "_phase4_semantic_delivery", "taxonomy", "topic_research_sample.parquet")
PRED = os.path.join(WD, "gate8", "national_classification_v2_candidate", "predictions", "part-*.parquet")
TEACH_MAP = os.path.join(WD, "annotation_v2", "private", "sample_map.parquet")
CAND_MAP = os.path.join(WD, "annotation_v2_candidates", "private", "sample_map.parquet")
TEST_MAP = os.path.join(WD, "annotation_v2_tests", "private", "sample_map.parquet")
SEED = "phase42-independent-test-20261205"
N_PROB = 400
N_HARD = 120
PROB_BUFFER = 450
HARD_BUFFER = 160
RARE = {"c10s05", "c07s02", "c07s01", "c11s05", "c13s04", "c16s03", "c09s08"}
RARE2 = {"c13s05", "c13s06", "c11s07", "c08s06", "c07s03", "c12s04"}


def norm(t):
    return re.sub(r"[\s\W_]+", "", t or "")


def qtr(d):
    if d is None:
        return None
    try:
        return f"{d.year}-Q{(d.month - 1) // 3 + 1}"
    except Exception:
        return None


def main():
    os.makedirs(OUT, exist_ok=True)
    maps = [pl.read_parquet(p).select("message_id") for p in (TEACH_MAP, CAND_MAP, TEST_MAP)]
    excluded_ids = set()
    for m in maps:
        excluded_ids |= set(m["message_id"].to_list())
    pool = pl.read_parquet(POOL)
    excluded_ids |= set(pool["message_id"].to_list())
    print("excluded ids", len(excluded_ids))

    idx = pl.scan_parquet(INDEX).select(["message_id", "content_hash"]).filter(
        pl.col("message_id").is_in(list(excluded_ids))).collect(engine="streaming")
    excluded_hashes = set(x for x in idx["content_hash"].to_list() if x)
    print("excluded hashes", len(excluded_hashes))

    frame = pl.scan_parquet(os.path.join(OVERLAY, "part-*.parquet")).select(
        ["message_id", "content_hash"]).filter(
        ~pl.col("message_id").is_in(list(excluded_ids)) &
        ~pl.col("content_hash").is_in(list(excluded_hashes))).collect(engine="streaming")
    print("frame", frame.height)

    def h(mid):
        return hashlib.sha256((SEED + mid).encode("utf-8")).hexdigest()

    prob_pool = sorted(frame["message_id"].to_list(), key=h)[:PROB_BUFFER]
    prob_set = set(prob_pool)

    p = pl.scan_parquet(PRED).select(
        ["message_id", "l2_id", "model_confidence", "auxiliary_topic_ids"]).filter(
        ~pl.col("message_id").is_in(list(excluded_ids))).collect(engine="streaming")
    rare = p.filter(pl.col("l2_id").is_in(RARE))
    rare2 = p.filter(pl.col("l2_id").is_in(RARE2))
    multi = p.filter(pl.col("auxiliary_topic_ids").is_not_null()
                     & (pl.col("auxiliary_topic_ids") != "[]"))
    low = p.filter(pl.col("model_confidence") < 0.5)
    hard_candidates = []
    for sub, reason, cap in ((rare, "rare_l2", 80), (rare2, "rare_l2", 40),
                             (multi, "multi_topic", 50), (low, "low_confidence", 50)):
        ids = [x for x in sub["message_id"].to_list() if x not in prob_set and x not in excluded_ids]
        ids = sorted(set(ids), key=h)[:cap]
        hard_candidates += [(x, reason) for x in ids]
    hard_candidates = list(dict.fromkeys(hard_candidates))
    hard_ids = [x for x, _ in hard_candidates][:HARD_BUFFER]
    hard_reason = dict(hard_candidates)
    print("prob buffer", len(prob_pool), "hard buffer", len(hard_ids))

    selected = list(dict.fromkeys(prob_pool + hard_ids))
    ov = pl.scan_parquet(os.path.join(OVERLAY, "part-*.parquet")).select(
        ["message_id", "title_masked", "content_masked", "city_code", "post_date", "ctype_raw"]).filter(
        pl.col("message_id").is_in(selected)).collect(engine="streaming")
    print("fetched", ov.height)

    # excluded normalized text hashes (pool + teacher/candidate/test sources)
    pool_text = set(norm((r["title_masked"] or "") + " " + (r["content_masked"] or ""))
                    for r in pool.select(["title_masked", "content_masked"]).to_dicts())
    text_sources = [
        os.path.join(ROOT, "_phase3_classification_statistics", "annotation_release", "annotation_all.parquet"),
        POOL,
    ]
    texts = pl.concat([pl.read_parquet(s, columns=["message_id", "title_masked", "content_masked"])
                       for s in text_sources]).unique("message_id", keep="first")
    tmap = {r["message_id"]: norm((r["title_masked"] or "") + " " + (r["content_masked"] or ""))
            for r in texts.to_dicts()}
    for m in (pl.read_parquet(TEACH_MAP), pl.read_parquet(CAND_MAP), pl.read_parquet(TEST_MAP)):
        for mid in m["message_id"].to_list():
            if mid in tmap:
                pool_text.add(tmap[mid])

    rows = ov.to_dicts()
    good = []
    for r in rows:
        t = ((r["title_masked"] or "") + " " + (r["content_masked"] or "")).strip()
        n = norm(t)
        if len(t) < 10 or n in pool_text:
            continue
        good.append(r)
    good_ids = {r["message_id"] for r in good}
    probs = [x for x in prob_pool if x in good_ids][:N_PROB]
    hard_good = [x for x in hard_ids if x in good_ids]
    # choose 20 longest hard rows + fill
    bylen = sorted(hard_good, key=lambda x: -len(next(r["content_masked"] or "" for r in good if r["message_id"] == x)))
    long_ids = bylen[:20]
    rest = [x for x in hard_good if x not in long_ids]
    hard_sel = long_ids + rest[:N_HARD - len(long_ids)]
    hard_sel = list(dict.fromkeys(hard_sel))
    print("usable prob", len(probs), "usable hard", len(hard_sel))

    meta = {r["message_id"]: r for r in good}
    sel_rows = []
    for x in probs:
        meta[x]["_type"] = "probability"; meta[x]["_reason"] = ""
    for x in hard_sel:
        meta[x]["_type"] = "hard"; meta[x]["_reason"] = "long" if x in long_ids else hard_reason.get(x, "hard")
    for x in probs + hard_sel:
        r = meta[x]
        sel_rows.append({
            "message_id": x, "sample_type": r["_type"], "hard_reason": r["_reason"],
            "stratum": r["city_code"], "weight": round(1 / (len(probs) / frame.height), 8) if r["_type"] == "probability" else None,
            "chars": len((r["content_masked"] or "")), "city_code": r["city_code"],
            "quarter": qtr(r["post_date"]), "ctype_raw": r["ctype_raw"],
        })
    sel = pl.DataFrame(sel_rows)
    sel.write_parquet(os.path.join(OUT, "test_selection.parquet"))
    pl.DataFrame([{"message_id": r["message_id"], "title_masked": r["title_masked"],
                   "content_masked": r["content_masked"]} for r in good if r["message_id"] in set(probs + hard_sel)]) \
        .write_parquet(os.path.join(OUT, "test_inputs.parquet"))
    man = {
        "seed": SEED, "frame_rows": frame.height, "excluded_ids": len(excluded_ids),
        "excluded_content_hashes": len(excluded_hashes),
        "probability_rows": len(probs), "hard_rows": len(hard_sel),
        "probability_inclusion": round(len(probs) / frame.height, 10),
        "hard_reasons": dict(Counter(meta[x]["_reason"] or "hard" for x in hard_sel)),
        "selection_sha256": hashlib.sha256(sel.write_csv(None).encode("utf-8")).hexdigest(),
        "text_written_in_test_inputs_only": True,
        "note": "independent of 77,801 pool/teacher/candidate/old test; no model predictions used to label",
    }
    json.dump(man, open(os.path.join(OUT, "TEST_V3_MANIFEST.json"), "w", encoding="utf-8"),
              ensure_ascii=False, indent=1)
    print(json.dumps(man, ensure_ascii=False, indent=1))


if __name__ == "__main__":
    main()
