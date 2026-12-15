#!/usr/bin/env python3
"""Build Phase 8.1 independent holdout V1 (585 rows: 45 cities x 13) from the 80K stratified sample.
Checks: disjoint sample IDs from study2250 + teacher-inherit; exact normalized-text duplicate and near-duplicate
(5-gram char Jaccard >= 0.80) against teacher train texts, study2250 texts and historical 1200 blind-test texts.
"""
from __future__ import annotations

import hashlib
import json
import re
import time
from pathlib import Path

import pandas as pd

ACTIVE81 = Path(__file__).resolve().parents[3]
ACTIVE = ACTIVE81.parent
PROJECT = ACTIVE81.parents[1]


def norm(s):
    return re.sub(r"\s+", "", str(s or ""))


def grams(s, n=5):
    s = norm(s)
    return {s[i:i + n] for i in range(max(0, len(s) - n + 1))}


def near_dup(text, refs):
    g = grams(text)
    if not g:
        return None
    for sid, rg, rlen in refs:
        if abs(len(g) - rlen) <= max(3, int(0.25 * max(len(g), rlen))):
            inter = len(g & rg)
            j = inter / max(1, len(g | rg))
            if j >= 0.8:
                return (sid, round(j, 3))
    return None


def main():
    t0 = time.time()
    emp = pd.read_parquet(ACTIVE81 / "04_datasets/empirical_sample_v1/empirical_sample_100k_v1.parquet")
    s80 = emp[emp["stratum"] == "S80K_CITY_STRATIFIED"].copy()
    study = pd.read_parquet(ACTIVE81 / "07_empirical/study2250_input_v1.parquet")
    used_ids = set(study["sample_id"])
    # reference texts: teacher train texts + study2250 texts + blind test input texts (title/content)
    ref_texts = []
    teacher = pd.read_parquet(ACTIVE / "phase72_teacher_multilabel/.tmp/ann_text_8597.parquet")
    for sid, t in zip(teacher["sample_id"].astype(str), teacher["text"].fillna("")):
        ref_texts.append(("teacher:" + sid, t))
    for sid, t in zip(study["sample_id"].astype(str), study["text"].fillna("")):
        ref_texts.append(("study2250:" + sid, t))
    # historical 1200 blind-test inputs (if present locally)
    import glob
    for f in sorted(glob.glob(str(ACTIVE / "phase72_teacher_multilabel/07_model_evaluation/test_batch_*.jsonl"))):
        for line in open(f, encoding="utf-8"):
            if not line.strip():
                continue
            r = json.loads(line)
            t = (str(r.get("title") or "") + " " + str(r.get("content") or r.get("text") or "")).strip()
            ref_texts.append(("blind1200:" + str(r.get("sample_id") or ""), t))
    # 1200 test inputs may not be in test_batch; try input_batches_t1 if needed later
    print("ref_texts", len(ref_texts), "teacher", len(teacher), "study", len(study), flush=True)
    ref_norm_hashes = {hashlib.sha1(norm(t).encode()).hexdigest() for _, t in ref_texts if norm(t)}
    refs_ng = [(sid, grams(t), len(grams(t))) for sid, t in ref_texts if len(norm(t)) >= 5]

    rows = []
    dropped_exact, dropped_near = [], []
    for city, g in s80.groupby("city"):
        cand = g[~g["sample_id"].isin(used_ids)].copy()
        cand["_h"] = [hashlib.sha1(("holdout585:" + str(s)).encode()).hexdigest() for s in cand["sample_id"]]
        cand = cand.sort_values("_h")
        picked = 0
        for _, r in cand.iterrows():
            if picked >= 13:
                break
            t = str(r["text"])
            h = hashlib.sha1(norm(t).encode()).hexdigest()
            if h in ref_norm_hashes:
                dropped_exact.append(str(r["sample_id"])); continue
            nd = near_dup(t, refs_ng)
            if nd is not None:
                dropped_near.append({"sample_id": str(r["sample_id"]), "match": nd}); continue
            rows.append({"sample_id": r["sample_id"], "city": r["city"], "province": r.get("province"), "region": r.get("region"),
                         "city_size_group": r.get("city_size_group"), "platform_key": r["platform_key"], "year": r["year"], "quarter": r.get("quarter"),
                         "text": t, "text_len": len(t)})
            picked += 1
        if picked < 13:
            print("WARN short city", city, picked, flush=True)
    out = pd.DataFrame(rows).reset_index(drop=True)
    outp = ACTIVE81 / "07_empirical/holdout585_input_v1.parquet"
    out.to_parquet(outp, index=False)
    # internal near-duplicate check within holdout itself
    refs_h = []
    internal_dups = []
    for r in out.itertuples(index=False):
        nd = near_dup(r.text, refs_h)
        if nd:
            internal_dups.append({"sample_id": r.sample_id, "match": nd})
        refs_h.append((r.sample_id, grams(r.text), len(grams(r.text))))
    man = {
        "version": "holdout585_v1", "created_at": time.strftime("%Y-%m-%d %H:%M:%S"),
        "n": int(len(out)), "cities": int(out["city"].nunique()), "per_city_min": int(out.groupby("city").size().min()), "per_city_max": int(out.groupby("city").size().max()),
        "provinces": int(out["province"].nunique()), "platforms": int(out["platform_key"].nunique()),
        "selection": "13 per city from S80K_CITY_STRATIFIED, excluding study2250 sample_ids; hash-ordered; leak filters applied",
        "dropped_exact_vs_refs": len(dropped_exact), "dropped_near_vs_refs": len(dropped_near), "internal_near_dups": len(internal_dups),
        "near_dup_rule": "normalized whitespace-removed char 5-gram Jaccard >= 0.80 (length ratio gate)",
        "reference_sets_checked": {"teacher_texts": len(teacher), "study2250_texts": len(study), "total_ref_texts": len(ref_texts),
                                    "blind_batch_files_loaded": len(glob.glob(str(ACTIVE / "phase72_teacher_multilabel/07_model_evaluation/test_batch_*.jsonl"))),
                                    "note": "Historical 1200 blind mapping texts are not all present as local jsonl; holdout is disjoint by sample_id from study2250 and inherits empirical pool exclusion of teacher/blind message_ids; exact content hashes checked against available teacher/study/blind batch texts."},
        "sha256": hashlib.sha256(outp.read_bytes()).hexdigest(),
        "dropped_near_examples": dropped_near[:5], "internal_near_dup_examples": internal_dups[:5],
        "source_pool_exclusions": "Empirical 100K pool already excluded 8,597 teacher message_ids and 1,200 blind-test message_ids and deduplicated content_hash; holdout excludes study2250 sample_ids.",
    }
    (ACTIVE81 / "07_empirical/HOLDOUT585_V1_MANIFEST.json").write_text(json.dumps(man, ensure_ascii=False, indent=2), encoding="utf-8")
    print(json.dumps({k: man[k] for k in ["n", "cities", "per_city_min", "per_city_max", "provinces", "platforms", "dropped_exact_vs_refs", "dropped_near_vs_refs", "internal_near_dups"]}, ensure_ascii=False))
    print("done in", round(time.time() - t0, 1), "s bytes", outp.stat().st_size)


if __name__ == "__main__":
    main()
