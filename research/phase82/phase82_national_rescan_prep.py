#!/usr/bin/env python3
"""Phase 8.2 — server-side prep for national_rescan_v2_2026 10K inference:
adds sample_id=pid + stratum to sample_10k.parquet for reuse with Phase 8.1 bench_infer.py, and writes/updates manifest."""
from __future__ import annotations

import hashlib
import json
import time
from pathlib import Path

import pandas as pd

D = Path("/root/autodl-tmp/rads/outputs/phase82/national_rescan_v2_2026")


def main():
    df = pd.read_parquet(D / "sample_10k.parquet")
    df["sample_id"] = df["pid"].astype(str)
    # keep a light metadata stratum: city-size/len bucket for optional QC stratification
    df["stratum"] = "rescan10k"
    out = D / "sample_10k_with_sid.parquet"
    df.to_parquet(out, index=False)
    mpath = D / "NATIONAL_RESCAN_SAMPLE_MANIFEST_V1.json"
    m = json.load(open(mpath, encoding="utf-8"))
    m["sample_with_sid"] = {"file": "sample_10k_with_sid.parquet", "rows": int(len(df)),
                            "columns": list(df.columns), "sha256": hashlib.sha256(out.read_bytes()).hexdigest(),
                            "note": "sample_id=pid added for bench_infer reuse; 10 x 1000 slices via --offset/--limit."}
    m["updated_at"] = time.strftime("%Y-%m-%dT%H:%M:%S%z")
    mpath.write_text(json.dumps(m, ensure_ascii=False, indent=2), encoding="utf-8")
    print(json.dumps({"rows": len(df), "cols": list(df.columns), "sha256": m["sample_with_sid"]["sha256"]}, ensure_ascii=False))


if __name__ == "__main__":
    main()
