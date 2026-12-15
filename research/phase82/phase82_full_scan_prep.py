#!/usr/bin/env python3
"""Phase 8.2 — full national rescan prep (namespace national_rescan_v2_2026):
splits the 1,992,550-row sanitized dedup pool into 997 resumable shards (~2,000 rows each) with sample_id=pid for
Phase 8.1 bench_infer.py, and writes shard manifest + lease/progress scaffolding."""
from __future__ import annotations

import hashlib
import json
import time
from pathlib import Path

import pandas as pd

POOL = Path("/root/autodl-tmp/rads/datasets/phase82/national_pool_v1")
OUT = Path("/root/autodl-tmp/rads/datasets/phase82/national_full_scan_v1")
MAN = Path("/root/autodl-tmp/rads/outputs/phase82/national_rescan_v2_2026/FULL_SCAN_MANIFEST_V1.json")
SHARD = 2000


def main():
    t0 = time.time()
    OUT.mkdir(parents=True, exist_ok=True)
    files = sorted(POOL.glob("pool_chunk_*.parquet"))
    shards = []
    idx = 0
    total = 0
    for f in files:
        d = pd.read_parquet(f, columns=["pid", "city", "platform_key", "message_date", "text"])
        n = len(d)
        for s in range(0, n, SHARD):
            part = d.iloc[s:s + SHARD].copy()
            part["sample_id"] = part["pid"].astype(str)
            part = part[["sample_id", "pid", "city", "platform_key", "message_date", "text"]].reset_index(drop=True)
            name = f"fullscan_shard_{idx:03d}.parquet"
            p = OUT / name
            part.to_parquet(p, index=False)
            shards.append({"shard": idx, "file": name, "rows": int(len(part)),
                           "sha256": hashlib.sha256(p.read_bytes()).hexdigest(),
                           "source_chunk": f.name})
            total += len(part)
            idx += 1
        print(f"{f.name}: {n} rows -> shards up to {idx-1} total={total} elapsed={time.time()-t0:.1f}s", flush=True)
    man = {"schema": "rads-national-full-scan-manifest-v1", "generated_at": time.strftime("%Y-%m-%dT%H:%M:%S%z"),
           "namespace": "national_rescan_v2_2026", "scope": "full 1,992,550-row sanitized dedup pool (349 cities)",
           "route": "SFT v3_r16 constrained (bench_infer.py, adapter checkpoints/phase82/v3_r16/latest, batch32 max_len768 max_new80)",
           "shard_rows": SHARD, "n_shards": len(shards), "total_rows": int(total),
           "dataset_dir": str(OUT), "output_dir": "/root/autodl-tmp/rads/outputs/phase82/national_rescan_v2_2026/full_scan_v1",
           "expected_rows_from_reconciliation": 1992550, "rows_match": bool(total == 1992550),
           "shards": shards, "note": "Resumable: runner skips shards whose .json and .parquet exist and are non-empty. sample_id=pid; text is local-pre-upload sanitized pool text."}
    MAN.parent.mkdir(parents=True, exist_ok=True)
    MAN.write_text(json.dumps(man, ensure_ascii=False, indent=2), encoding="utf-8")
    print(json.dumps({"n_shards": len(shards), "total_rows": int(total), "rows_match": bool(total == 1992550), "elapsed_s": round(time.time()-t0, 1)}, ensure_ascii=False))


if __name__ == "__main__":
    main()
