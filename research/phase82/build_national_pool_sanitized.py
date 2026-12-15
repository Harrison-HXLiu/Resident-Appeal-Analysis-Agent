#!/usr/bin/env python3
"""Phase 8.2 — local pre-upload PACKAGING ONLY (streaming, low memory): redact and shard the dedup research pool
(1,992,550 rows) so all retrieval/labeling/national-scan work can run on AutoDL. Raw corpus never uploaded.
Output columns: pid (pseudonymous), identity_key, content_hash, city, platform_key, message_date, has_reply, raw_category, text(redacted)."""
from __future__ import annotations

import glob
import hashlib
import json
import re
import sys
import time
from pathlib import Path

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

ACTIVE82 = Path(__file__).resolve().parents[3]
ROOT = ACTIVE82.parents[1]
REPO = ACTIVE82 / "repo"
sys.path.insert(0, str(REPO))
from collection.privacy import redact_text  # noqa: E402

EXTRA_PATTERNS = [re.compile(r"(?<!\d)1[3-9]\d[-\s]?\d{4}[-\s]?\d{4}(?!\d)"), re.compile(r"(?<!\d)0\d{2,3}\d{7,8}(?!\d)")]
RESIDUAL = [re.compile(r"(?<!\d)1[3-9]\d{9}(?!\d)"), re.compile(r"(?<!\d)\d{17}[\dXx](?!\d)"), re.compile(r"[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}")]
QUICK = re.compile(r"@|\d{7,}")
CHUNK_ROWS = 100_000


def redact_fast(t: str):
    if not QUICK.search(t):
        return t, False, False
    rt, h = redact_text(t)
    hit = bool(h)
    for p in EXTRA_PATTERNS:
        rt, n = p.subn("[EXTRA]", rt)
        if n:
            hit = True
    resid = any(p.search(rt) for p in RESIDUAL)
    return rt, hit, resid


def main():
    out_dir = ACTIVE82 / "02_data/upload_phase82/national_pool_v1"
    out_dir.mkdir(parents=True, exist_ok=True)
    for old in out_dir.glob("pool_chunk_*.parquet"):
        old.unlink()
    ann_map = pd.read_parquet(ROOT / "02_ACTIVE/phase72_teacher_multilabel/04_datasets/ALL_TEACHER_MAPPING.parquet")
    ann_ids = set(ann_map["message_id"].dropna().astype(str))
    test_map = pd.read_parquet(ROOT / "02_ACTIVE/phase72_teacher_multilabel/07_model_evaluation/INDEPENDENT_TEST_MAPPING.parquet")
    test_ids = set(test_map["message_id"].dropna().astype(str))
    files = sorted(glob.glob(str(ROOT / "warehouse/enriched/messages/*.parquet")))
    cols = ["message_id", "record_city_name", "source_city_name", "platform_key", "message_date", "reply_date",
            "raw_category", "title", "body", "is_current", "analytics_eligible", "content_hash", "identity_key"]
    seen_ch = set(); seen_mid = set()
    buf = []; buf_rows = 0; chunk_idx = 0; total = 0; redacted_total = 0; residual_total = 0
    manifest_files = []
    t0 = time.time()

    def flush():
        nonlocal buf, buf_rows, chunk_idx
        if not buf:
            return
        df = pd.concat(buf, ignore_index=True)
        name = f"pool_chunk_{chunk_idx:02d}.parquet"
        path = out_dir / name
        df.to_parquet(path, index=False)
        manifest_files.append({"file": name, "rows": int(len(df)), "bytes": int(path.stat().st_size),
                               "sha256": hashlib.sha256(path.read_bytes()).hexdigest()})
        chunk_idx += 1
        buf = []; buf_rows = 0
        print(f"wrote {name} rows={len(df)} total={total} elapsed={time.time()-t0:.1f}s", flush=True)

    for i, f in enumerate(files):
        d = pd.read_parquet(f, columns=cols)
        d = d[(d["is_current"] == True) & (d["analytics_eligible"] == True)]
        if not len(d):
            continue
        d = d.assign(city=d["record_city_name"].fillna(d["source_city_name"]))
        d = d[d["city"].notna()]
        d = d[~d["message_id"].astype(str).isin(ann_ids | test_ids)]
        text = (d["title"].fillna("") + " " + d["body"].fillna("")).str.strip()
        d = d.assign(text=text)
        d = d[(d["text"].str.len() >= 15) & (d["text"].str.len() <= 2000)]
        if not len(d):
            continue
        # dedupe by content_hash then message_id (streaming)
        keep = []
        for ch, mid in zip(d["content_hash"].astype(str), d["message_id"].astype(str)):
            if ch in seen_ch or mid in seen_mid:
                keep.append(False)
                continue
            seen_ch.add(ch); seen_mid.add(mid); keep.append(True)
        d = d[keep]
        if not len(d):
            continue
        outs, hits, resids = [], [], []
        for t in d["text"].tolist():
            rt, h, r = redact_fast(str(t))
            outs.append(rt); hits.append(h); resids.append(r)
        redacted_total += sum(hits); residual_total += sum(resids)
        d = d.assign(pid=[hashlib.sha1(("p82:" + m).encode("utf-8")).hexdigest()[:16] for m in d["message_id"].astype(str)],
                     has_reply=d["reply_date"].notna() & (d["reply_date"].astype(str).str.strip() != ""),
                     text=outs)
        part = d[["pid", "identity_key", "content_hash", "city", "platform_key", "message_date", "has_reply", "raw_category", "text"]]
        buf.append(part); buf_rows += len(part); total += len(part)
        while buf_rows >= CHUNK_ROWS:
            flush()
        if i % 100 == 0:
            print(f"read {i}/{len(files)} pool_total={total} elapsed={time.time()-t0:.1f}s", flush=True)
    flush()
    manifest = {"generated_at": time.strftime("%Y-%m-%dT%H:%M:%S%z"), "rows": int(total), "chunks": len(manifest_files),
                "redacted_rows": int(redacted_total), "residual_pii_hits": int(residual_total), "files": manifest_files,
                "columns": ["pid", "identity_key", "content_hash", "city", "platform_key", "message_date", "has_reply", "raw_category", "text"],
                "note": "Local pre-upload packaging with streaming redaction (same rules as Phase 8.1). Pseudonymous pid only; no raw message ids/reply bodies/departments uploaded."}
    (out_dir / "MANIFEST_NATIONAL_POOL_V1.json").write_text(json.dumps(manifest, ensure_ascii=False, indent=2), encoding="utf-8")
    print(json.dumps({k: manifest[k] for k in ["rows", "chunks", "redacted_rows", "residual_pii_hits"]}, ensure_ascii=False))


if __name__ == "__main__":
    main()
