# -*- coding: utf-8 -*-
"""Gate 4.3 candidate selection with local BGE embeddings.

Selects training candidates from the 77,801-row research pool by cosine
similarity between BGE embeddings of L2 label descriptions and precomputed
sample embeddings. No text is written to the selection output.
"""
import hashlib
import json
import os
import re
from collections import Counter, defaultdict

import numpy as np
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
TAX = os.path.join(WD, "taxonomy_v1_1", "taxonomy_v1.1.yaml")
PLAN = os.path.join(WD, "gate4", "CANDIDATE_QUOTA_PLAN.json")
POOL = os.path.join(ROOT, "_phase4_semantic_delivery", "taxonomy", "topic_research_sample.parquet")
EMB = os.path.join(ROOT, "_phase4_semantic_delivery", "taxonomy", "sample_embeddings.npy")
MAP = os.path.join(WD, "annotation_v2", "private", "sample_map.parquet")
MODEL = os.path.join(ROOT, "_phase4_semantic_delivery", "model_cache", "BAAI--bge-base-zh-v1.5")
OUT = os.path.join(WD, "gate4", "candidates_selected.parquet")
SUMMARY = os.path.join(WD, "gate4", "CANDIDATE_SELECTION_SUMMARY.json")

CITY_CAP = 25
SIM_FLOOR = 0.35
HARD_TARGET = 2000


def norm_text(t):
    return re.sub(r"[\s\W_]+", "", t or "")


def main():
    tax = yaml.safe_load(open(TAX, encoding="utf-8"))
    plan = json.load(open(PLAN, encoding="utf-8"))
    quotas = {r["l2_id"]: r for r in plan["rows"]}
    l2_desc = {}
    for lv1 in tax["labels"]:
        for s in lv1["secondary"]:
            l2_desc[s["l2_id"]] = "。".join(
                [s["l2_name"], s.get("definition", "")] + list(s.get("include", [])))

    pool = pl.read_parquet(POOL).with_columns(
        (pl.col("title_masked").fill_null("") + " " + pl.col("content_masked").fill_null(""))
        .str.strip_chars().alias("text"))
    keep = []
    seen = set()
    excluded = set(pl.read_parquet(MAP).select("message_id").to_series().to_list())
    texts = pool["text"].to_list()
    ids = pool["message_id"].to_list()
    cities = pool["city_code"].to_list()
    quarters = pool["quarter"].to_list()
    for i, (mid, t) in enumerate(zip(ids, texts)):
        if mid in excluded or len(t) < 10:
            continue
        h = hashlib.sha1(norm_text(t).encode("utf-8")).hexdigest()
        if h in seen:
            continue
        seen.add(h)
        keep.append(i)
    print(json.dumps({"pool_rows": pool.height, "usable_rows": len(keep),
                      "excluded_or_dup": pool.height - len(keep)}, ensure_ascii=False))

    from sentence_transformers import SentenceTransformer
    model = SentenceTransformer(MODEL, device="cpu")
    l2_ids = [r["l2_id"] for r in plan["rows"]]
    lem = model.encode([l2_desc[x] for x in l2_ids], normalize_embeddings=True,
                       batch_size=16, show_progress_bar=False).astype(np.float32)
    emb = np.load(EMB, mmap_mode="r")
    mat = np.asarray(emb[keep], dtype=np.float32)
    sims = lem @ mat.T  # (n_l2, n_usable)
    print("sims", sims.shape)

    city_arr = [cities[i] for i in keep]
    q_arr = [quarters[i] for i in keep]
    char_arr = [len(texts[i]) for i in keep]
    mid_arr = [ids[i] for i in keep]

    selected = {}
    city_counts = defaultdict(Counter)
    order = sorted(range(len(l2_ids)), key=lambda k: (
        {"zero_support": 0, "lt5_support": 1, "missing_l1": 2, "long_tail": 3}[quotas[l2_ids[k]]["tier"]],
        l2_ids[k]))
    for k in order:
        lid = l2_ids[k]
        quota = quotas[lid]["quota"]
        row = sims[k]
        cand = np.argsort(-row)
        got = 0
        for idx in cand:
            if got >= quota:
                break
            s = float(row[idx])
            if s < SIM_FLOOR:
                break
            if idx in selected:
                continue
            city = city_arr[idx]
            if city_counts[lid][city] >= CITY_CAP:
                continue
            selected[idx] = (lid, s, False)
            city_counts[lid][city] += 1
            got += 1
    # hard/boundary: top1-top2 margin or long text
    top2 = np.partition(sims, -2, axis=0)[-2:, :]
    top1 = top2[1]
    margin = top1 - top2[0]
    hard_order = np.argsort(margin)
    hard_added = 0
    for idx in hard_order:
        if hard_added >= HARD_TARGET:
            break
        if idx in selected:
            continue
        if margin[idx] < 0.02 or char_arr[idx] > 1500:
            selected[idx] = (None, float(top1[idx]), True)
            hard_added += 1

    rows = []
    for idx, (lid, s, hard) in selected.items():
        rows.append({"message_id": mid_arr[idx], "target_l2": lid, "similarity": round(s, 6),
                     "is_hard": hard, "city_code": city_arr[idx], "quarter": q_arr[idx],
                     "chars": char_arr[idx]})
    out = pl.DataFrame(rows)
    out.write_parquet(OUT)

    per_l2 = Counter(r["target_l2"] for r in rows if r["target_l2"])
    shortfall = {lid: quotas[lid]["quota"] - per_l2.get(lid, 0)
                 for lid in l2_ids if per_l2.get(lid, 0) < quotas[lid]["quota"]}
    summary = {
        "pool_rows": pool.height, "usable_rows": len(keep),
        "selected_rows": len(rows), "rare_quota_rows": len(rows) - hard_added,
        "hard_rows": hard_added, "per_l2": dict(sorted(per_l2.items())),
        "shortfall_l2": shortfall, "sim_floor": SIM_FLOOR, "city_cap": CITY_CAP,
        "label_model": MODEL,
        "note": "target_l2 is a retrieval hint only; Qoder assigns final labels independently",
    }
    json.dump(summary, open(SUMMARY, "w", encoding="utf-8"), ensure_ascii=False, indent=1)
    print(json.dumps({k: summary[k] for k in
                      ["selected_rows", "rare_quota_rows", "hard_rows", "usable_rows"]},
                     ensure_ascii=False, indent=1))
    print("shortfall_l2", len(shortfall))


if __name__ == "__main__":
    main()
