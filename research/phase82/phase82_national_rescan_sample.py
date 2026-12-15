#!/usr/bin/env python3
"""Phase 8.2 — national_rescan_v2_2026 sample design (server CPU, deterministic, resumable shards).
Draws exactly 10,000 rows from the 1,992,550-row sanitized national pool by smallest sha1('national_rescan_v2_2026:'+pid),
splits into 10 x 1,000 shards for lease/resume inference, and a 500-row stratified QC sample (year x text-length bucket)."""
from __future__ import annotations

import glob
import hashlib
import json
import time
from pathlib import Path

import numpy as np
import pandas as pd

POOL = Path("/root/autodl-tmp/rads/datasets/phase82/national_pool_v1")
OUT = Path("/root/autodl-tmp/rads/outputs/phase82/national_rescan_v2_2026")
N_SAMPLE = 10_000
N_QC = 500
N_SHARDS = 10


def hval(pid: str) -> int:
    return int(hashlib.sha1(("national_rescan_v2_2026:" + str(pid)).encode("utf-8")).hexdigest()[:12], 16)


def main():
    t0 = time.time()
    OUT.mkdir(parents=True, exist_ok=True)
    (OUT / "shards").mkdir(parents=True, exist_ok=True)
    files = sorted(glob.glob(str(POOL / "pool_chunk_*.parquet")))
    # pass 1: hash values
    hs = []
    for f in files:
        d = pd.read_parquet(f, columns=["pid"])
        hs.append(np.fromiter((hval(p) for p in d["pid"].tolist()), dtype=np.int64, count=len(d)))
    all_h = np.concatenate(hs)
    total = int(len(all_h))
    cut = int(np.partition(all_h, N_SAMPLE - 1)[N_SAMPLE - 1])
    print(f"pool_rows={total} threshold={cut} elapsed={time.time()-t0:.1f}s", flush=True)
    # pass 2: collect rows with h <= cut (ties broken below)
    picked = []
    for f in files:
        d = pd.read_parquet(f)
        h = np.fromiter((hval(p) for p in d["pid"].tolist()), dtype=np.int64, count=len(d))
        sel = d[h <= cut].copy()
        sel["_h"] = h[h <= cut]
        picked.append(sel)
    df = pd.concat(picked, ignore_index=True)
    df = df.sort_values(["_h", "pid"]).head(N_SAMPLE).reset_index(drop=True)
    df["rescan_rank"] = np.arange(len(df))
    df = df.drop(columns=["_h"])
    print(f"selected={len(df)} threshold_ties={int((all_h==cut).sum())} elapsed={time.time()-t0:.1f}s", flush=True)
    df.to_parquet(OUT / "sample_10k.parquet", index=False)
    shard_manifest = []
    for i in range(N_SHARDS):
        s = df.iloc[i * (N_SAMPLE // N_SHARDS):(i + 1) * (N_SAMPLE // N_SHARDS)].reset_index(drop=True)
        p = OUT / "shards" / f"shard_{i:02d}.parquet"
        s.to_parquet(p, index=False)
        shard_manifest.append({"shard": i, "file": f"shards/shard_{i:02d}.parquet", "rows": int(len(s)),
                               "sha256": hashlib.sha256(p.read_bytes()).hexdigest(),
                               "first_rank": int(s["rescan_rank"].iloc[0]), "last_rank": int(s["rescan_rank"].iloc[-1])})
        print(f"wrote shard_{i:02d} rows={len(s)}", flush=True)
    # 500-row stratified QC sample: year x text-length bucket, proportional largest-remainder, hash order inside stratum
    q = df.copy()
    q["year"] = q["message_date"].astype(str).str[:4]
    L = q["text"].astype(str).str.len()
    q["len_bucket"] = pd.cut(L, bins=[0, 80, 250, 800, 10**9], labels=["lte80", "81_250", "251_800", "gt800"]).astype(str)
    q["stratum"] = q["year"] + "|" + q["len_bucket"]
    q["_h"] = [hval(pid) for pid in q["pid"].tolist()]
    counts = q["stratum"].value_counts()
    quotas = counts * (N_QC / len(q))
    base = np.floor(quotas).astype(int)
    rem = N_QC - int(base.sum())
    order = (quotas - base).sort_values(ascending=False).index.tolist()
    quota = base.to_dict()
    for s in order[:rem]:
        quota[s] = quota.get(s, 0) + 1
    chosen = []
    for s, k in quota.items():
        if k <= 0:
            continue
        g = q[q["stratum"] == s].sort_values(["_h", "pid"]).head(int(k))
        chosen.append(g)
    qc = pd.concat(chosen, ignore_index=True).sort_values(["_h", "pid"]).reset_index(drop=True)
    qc = qc.drop(columns=["_h"])
    qc.to_parquet(OUT / "qc_500_input.parquet", index=False)
    manifest = {
        "schema": "rads-national-rescan-v2-2026-sample-v1",
        "generated_at": time.strftime("%Y-%m-%dT%H:%M:%S%z"),
        "namespace": "national_rescan_v2_2026",
        "pool": {"path": str(POOL), "rows": total, "chunks": len(files), "expected_rows": 1992550},
        "sampling": {"method": "smallest sha1('national_rescan_v2_2026:'+pid) 12-hex rank over full pool", "n": int(len(df)), "threshold": cut},
        "sample_10k": {"file": "sample_10k.parquet", "rows": int(len(df)),
                       "sha256": hashlib.sha256((OUT / "sample_10k.parquet").read_bytes()).hexdigest(),
                       "cities": int(df["city"].nunique()), "platforms": int(df["platform_key"].nunique()),
                       "has_reply_true": int(df["has_reply"].sum())},
        "shards": shard_manifest,
        "qc_500": {"file": "qc_500_input.parquet", "rows": int(len(qc)), "n_strata": int(qc["stratum"].nunique()),
                   "strata": "message year x text-length bucket (<=80, 81-250, 251-800, >800); proportional largest-remainder; hash order within stratum",
                   "sha256": hashlib.sha256((OUT / "qc_500_input.parquet").read_bytes()).hexdigest(),
                   "stratum_counts": qc["stratum"].value_counts().to_dict()},
        "elapsed_s": round(time.time() - t0, 1),
    }
    (OUT / "NATIONAL_RESCAN_SAMPLE_MANIFEST_V1.json").write_text(json.dumps(manifest, ensure_ascii=False, indent=2), encoding="utf-8")
    print(json.dumps({"rows": len(df), "cities": manifest["sample_10k"]["cities"], "platforms": manifest["sample_10k"]["platforms"],
                      "qc_rows": len(qc), "qc_strata": manifest["qc_500"]["n_strata"]}, ensure_ascii=False))


if __name__ == "__main__":
    main()
