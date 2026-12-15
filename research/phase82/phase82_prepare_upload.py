#!/usr/bin/env python3
"""Phase 8.2 — redact and package freeze-eval and missing-26 candidate subsets for AutoDL annotation.
Only privacy-minimized text + minimal metadata leave the local machine. Raw corpus never uploaded."""
from __future__ import annotations

import hashlib
import json
import re
import sys
import time
from pathlib import Path

import pandas as pd

ACTIVE82 = Path(__file__).resolve().parents[3]
ROOT = ACTIVE82.parents[1]
ACTIVE81 = ROOT / "02_ACTIVE/phase81_cloud_research"
REPO = ACTIVE82 / "repo"
sys.path.insert(0, str(REPO))
from collection.privacy import redact_text  # noqa: E402

EXTRA_PATTERNS = {
    "MOBILE_SEP": re.compile(r"(?<!\d)1[3-9]\d[-\s]?\d{4}[-\s]?\d{4}(?!\d)"),
    "LANDLINE_BARE": re.compile(r"(?<!\d)0\d{2,3}\d{7,8}(?!\d)"),
}
RESIDUAL = {
    "MOBILE": re.compile(r"(?<!\d)1[3-9]\d{9}(?!\d)"),
    "ID18": re.compile(r"(?<!\d)\d{17}[\dXx](?!\d)"),
    "EMAIL": re.compile(r"[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}"),
}


def redact(text: str):
    t, h = redact_text(text or "")
    hits = dict(h or {})
    for k, p in EXTRA_PATTERNS.items():
        t, n = p.subn(f"[{k}]", t or "")
        if n:
            hits[k] = hits.get(k, 0) + n
    return t, hits


def residual_hits(t: str):
    return sum(1 for p in RESIDUAL.values() if p.search(t or ""))


def main():
    out_dir = ACTIVE82 / "02_data/upload_phase82"
    out_dir.mkdir(parents=True, exist_ok=True)
    manifest = {"generated_at": time.strftime("%Y-%m-%dT%H:%M:%S%z"), "files": {}}
    # freeze eval candidates
    fz = pd.read_parquet(ACTIVE82 / "02_data/freeze_eval_candidates_v1_local.parquet").reset_index(drop=True)
    fz["sample_id"] = [f"F{i+1:04d}" for i in range(len(fz))]
    red, hits, resid = [], 0, 0
    for t in fz["text"].astype(str):
        rt, h = redact(t)
        red.append(rt)
        hits += int(bool(h))
        resid += residual_hits(rt)
    fz["text"] = red
    fz_out = fz[["sample_id", "stratum", "city", "platform_key", "message_date", "text"]].copy()
    fz_out.to_parquet(out_dir / "freeze_eval_input_v1.parquet", index=False)
    manifest["files"]["freeze_eval_input_v1.parquet"] = {"rows": int(len(fz_out)), "redacted_rows": hits, "residual_pii_hits": resid,
                                                        "sha256": hashlib.sha256((out_dir / "freeze_eval_input_v1.parquet").read_bytes()).hexdigest()}
    # missing-26 candidates
    m26 = pd.read_parquet(ACTIVE82 / "02_data/missing26_candidates_v1_local.parquet").reset_index(drop=True)
    m26["sample_id"] = [f"M{i+1:04d}" for i in range(len(m26))]
    red, hits, resid = [], 0, 0
    for t in m26["text"].astype(str):
        rt, h = redact(t)
        red.append(rt)
        hits += int(bool(h))
        resid += residual_hits(rt)
    m26["text"] = red
    m26_out = m26[["sample_id", "target_l2", "city", "platform_key", "message_date", "text"]].copy()
    m26_out.to_parquet(out_dir / "missing26_candidates_input_v1.parquet", index=False)
    manifest["files"]["missing26_candidates_input_v1.parquet"] = {"rows": int(len(m26_out)), "redacted_rows": hits, "residual_pii_hits": resid,
                                                                  "sha256": hashlib.sha256((out_dir / "missing26_candidates_input_v1.parquet").read_bytes()).hexdigest()}
    (out_dir / "UPLOAD_MANIFEST_PHASE82_V1.json").write_text(json.dumps(manifest, ensure_ascii=False, indent=2), encoding="utf-8")
    # also keep sample_id -> message_id mapping local only (for future joins / disjointness checks)
    fz[["sample_id", "message_id", "stratum"]].to_parquet(ACTIVE82 / "02_data/freeze_eval_ids_v1_local.parquet", index=False)
    m26[["sample_id", "message_id", "target_l2"]].to_parquet(ACTIVE82 / "02_data/missing26_ids_v1_local.parquet", index=False)
    print(json.dumps(manifest, ensure_ascii=False)[:800])


if __name__ == "__main__":
    main()
