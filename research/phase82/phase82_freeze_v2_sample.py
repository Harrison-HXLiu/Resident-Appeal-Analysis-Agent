#!/usr/bin/env python3
"""Phase 8.2 — build a clean complementary frozen evaluation set v2 (1,000 hash-random rows from the 1,992,550 pool),
disjoint by pid and text hash from freeze v1, holdout533, all training sets and all candidate/annotation pools."""
from __future__ import annotations

import glob
import hashlib
import json
import re
import time
from pathlib import Path

import numpy as np
import pandas as pd

P82 = Path("/root/autodl-tmp/rads")
POOL = P82 / "datasets/phase82/national_pool_v1"
OUT = P82 / "datasets/phase82/freeze_eval_v2_input_v1.parquet"
MAN = P82 / "outputs/phase82/freeze_eval_v2_manifest_v1.json"
SEEN = [
    P82 / "datasets/phase82/freeze_eval_input_v1.parquet",
    P82 / "datasets/phase82/holdout533_ai_ref_eval_v1.parquet",
    P82 / "datasets/phase82/missing26_candidates_input_v1.parquet",
    P82 / "datasets/phase82/secondary_candidates_input_v1.parquet",
    P82 / "datasets/phase82/round2_underfilled_input_v1.parquet",
    P82 / "datasets/phase82/targeted_3class_input_v1.parquet",
    P82 / "datasets/phase82/round3_errorclass_input_v1.parquet",
    P82 / "datasets/phase81/v2_expand_train_v1.parquet",
    P82 / "datasets/phase82/v3_train_v1.parquet",
    P82 / "datasets/phase82/v4_train_v1.parquet",
    P82 / "datasets/phase82/v5_train_v1.parquet",
]
N = 1000


def th(t):
    return hashlib.sha1(re.sub(r"\s+", "", str(t or "")).encode("utf-8")).hexdigest()


def hval(pid):
    return int(hashlib.sha1(("freeze_v2:" + str(pid)).encode("utf-8")).hexdigest()[:12], 16)


def main():
    t0 = time.time()
    excl_pids = set((P82 / "datasets/phase82/exclude_pids_freeze.txt").read_text().split())
    seen_th = set()
    for f in SEEN:
        if f.exists():
            d = pd.read_parquet(f, columns=["text"])
            seen_th |= {th(t) for t in d["text"].astype(str)}
    files = sorted(glob.glob(str(POOL / "pool_chunk_*.parquet")))
    hs = []
    for f in files:
        d = pd.read_parquet(f, columns=["pid"])
        hs.append(np.fromiter((hval(p) for p in d["pid"].tolist()), dtype=np.int64, count=len(d)))
    all_h = np.concatenate(hs)
    cut = int(np.partition(all_h, N * 3)[N * 3])
    picked = []
    for f in files:
        d = pd.read_parquet(f)
        h = np.fromiter((hval(p) for p in d["pid"].tolist()), dtype=np.int64, count=len(d))
        sel = d[h <= cut].copy(); sel["_h"] = h[h <= cut]
        picked.append(sel)
    df = pd.concat(picked, ignore_index=True)
    df = df[~df["pid"].isin(excl_pids)]
    df = df[[th(t) not in seen_th for t in df["text"].astype(str)]]
    df = df.drop_duplicates("content_hash").drop_duplicates("pid")
    df = df.sort_values(["_h", "pid"]).head(N).reset_index(drop=True)
    df["sample_id"] = [f"F{i+1:05d}" for i in range(len(df))]
    df["stratum"] = "HASH_RANDOM_V2"
    out = df[["sample_id", "pid", "city", "platform_key", "message_date", "text", "stratum"]].copy()
    out.to_parquet(OUT, index=False)
    man = {"schema": "rads-freeze-eval-v2-manifest", "generated_at": time.strftime("%Y-%m-%dT%H:%M:%S%z"),
           "rows": int(len(out)), "cities": int(out["city"].nunique()), "platforms": int(out["platform_key"].nunique()),
           "method": "smallest sha1('freeze_v2:'+pid) rank after excluding freeze v1 pids, all seen/annotated/train text hashes; hash-random (unstratified) complementary frozen set",
           "excluded_hashes": len(seen_th), "excluded_pids": len(excl_pids),
           "sha256": hashlib.sha256(OUT.read_bytes()).hexdigest(), "elapsed_s": round(time.time() - t0, 1),
           "note": "Fresh frozen set; only evaluate if a new model (v5) is selected by dev and never used in training/tuning."}
    MAN.write_text(json.dumps(man, ensure_ascii=False, indent=2), encoding="utf-8")
    print(json.dumps({k: man[k] for k in ["rows", "cities", "platforms", "excluded_hashes", "elapsed_s"]}, ensure_ascii=False))


if __name__ == "__main__":
    main()
