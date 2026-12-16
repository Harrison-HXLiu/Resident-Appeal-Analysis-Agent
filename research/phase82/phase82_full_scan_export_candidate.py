#!/usr/bin/env python3
"""Phase 8.2 — export sanitized candidate-label package from full-scan shard predictions.

Reads ONLY pseudonymized outputs (sample_id=pid + AI-reference labels); no raw text, no message_id.
Strict mode requires FULL_SCAN_PROGRESS status DONE, 1,002 shards and 1,992,550 rows.
Output: candidate_labels_v3_r16.parquet + CANDIDATE_EXPORT_MANIFEST_V1.json (sha256, counts, status).
Intended for the isolated Tencent staging import (CANDIDATE_FULL_SCAN_IMPORT_PLAN_V1.md); not production.
"""
from __future__ import annotations

import argparse
import hashlib
import json
import time
from pathlib import Path

import pandas as pd

BASE = Path("/root/autodl-tmp/rads/outputs/phase82/national_rescan_v2_2026")
SCAN_DIR = BASE / "full_scan_v1"
ADAPTER = Path("/root/autodl-tmp/rads/checkpoints/phase82/v3_r16/latest")
RELEASE_ID = "rads-phase82-v3_r16-research-candidate"
NAMESPACE = "national_rescan_v2_2026"
EXPECTED_ROWS = 1992550
EXPECTED_SHARDS = 1002


def sha256_file(p: Path) -> str:
    h = hashlib.sha256()
    with open(p, "rb") as f:
        for chunk in iter(lambda: f.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--out-dir", default=str(BASE / "full_scan_candidate_export_v1"))
    ap.add_argument("--allow-partial", action="store_true", help="test only: export whatever shards exist, manifest marked PARTIAL")
    args = ap.parse_args()
    out = Path(args.out_dir)
    prog = json.load(open(BASE / "FULL_SCAN_PROGRESS_V1.json", encoding="utf-8"))
    complete = bool(prog.get("status") == "DONE" and int(prog.get("rows_done", 0)) == EXPECTED_ROWS and int(prog.get("n_shards_done", 0)) == EXPECTED_SHARDS)
    if not complete and not args.allow_partial:
        raise SystemExit(f"REFUSE: scan not complete (status={prog.get('status')} shards={prog.get('n_shards_done')} rows={prog.get('rows_done')}); pass --allow-partial only for tests")
    shard_files = sorted(SCAN_DIR.glob("shard_*.pred.parquet"))
    if not shard_files:
        raise SystemExit("no prediction shards found")
    frames = []
    per_shard = []
    for i, pf in enumerate(shard_files):
        df = pd.read_parquet(pf, columns=["sample_id", "primary_l1", "primary_l2", "primary_name", "legal_l2", "parse_ok", "mean_logprob"])
        part = pd.DataFrame({
            "pid": df["sample_id"].astype(str),
            "l1_id": df["primary_l1"].astype(str),
            "l2_id": df["primary_l2"].astype(str),
            "l2_name": df["primary_name"].astype(str),
            "parse_ok": df["parse_ok"].astype(bool),
            "legal_l2": df["legal_l2"].astype(bool),
            "mean_logprob": df["mean_logprob"].astype(float),
        })
        part["v3_status"] = (part["parse_ok"] & part["legal_l2"]).map({True: "ok", False: "flagged"})
        part["release_id"] = RELEASE_ID
        frames.append(part)
        per_shard.append((pf.name, int(len(part))))
        if (i + 1) % 100 == 0:
            print(f"read {i + 1}/{len(shard_files)} shards rows={sum(n for _, n in per_shard)}", flush=True)
    allp = pd.concat(frames, ignore_index=True)
    order = ["pid", "l1_id", "l2_id", "l2_name", "v3_status", "parse_ok", "legal_l2", "mean_logprob", "release_id"]
    allp = allp[order]
    n = int(len(allp)); uniq = int(allp["pid"].nunique()); dup = n - uniq
    ok = int((allp["v3_status"] == "ok").sum())
    parse_rate = float(allp["parse_ok"].mean()) if n else 0.0
    legal_rate = float(allp["legal_l2"].mean()) if n else 0.0
    if complete:
        assert n == EXPECTED_ROWS, f"row count mismatch {n} != {EXPECTED_ROWS}"
        assert dup == 0, f"duplicate pid in export: {dup}"
    out.mkdir(parents=True, exist_ok=True)
    pq = out / "candidate_labels_v3_r16.parquet"
    allp.to_parquet(pq, index=False)
    adapter_file = ADAPTER / "adapter_model.safetensors"
    manifest = {
        "schema": "rads-full-scan-candidate-export-v1",
        "generated_at": time.strftime("%Y-%m-%dT%H:%M:%S%z"),
        "status": "COMPLETE" if complete else "PARTIAL_TEST",
        "namespace": NAMESPACE,
        "release_id": RELEASE_ID,
        "model_version": "v3_r16",
        "adapter_dir": str(ADAPTER),
        "adapter_model_sha256": sha256_file(adapter_file) if adapter_file.exists() else None,
        "shards_used": len(shard_files),
        "rows": n,
        "unique_pid": uniq,
        "duplicate_pid": dup,
        "ok_rows": ok,
        "flagged_rows": n - ok,
        "parse_rate": round(parse_rate, 6),
        "legal_l2_rate": round(legal_rate, 6),
        "scan_progress": {k: prog.get(k) for k in ["status", "n_shards_done", "n_shards_total", "rows_done", "rows_total", "pct_done", "parse_rate_done", "legal_l2_rate_done"]},
        "columns": order,
        "notes": [
            "sample_id=pid is pseudonymized; no raw text or message_id included.",
            "Labels are AI reference (v3_r16 constrained SFT), not human gold; not production-approved.",
            "mean_logprob is raw sequence mean logprob; not a calibrated confidence; do not write to l1_confidence/l2_confidence without calibration.",
            "secondary labels intentionally excluded from this candidate import package (weak F1).",
            "For isolated Tencent staging import candidate only; production switch requires separate approval.",
        ],
        "output": {"path": str(pq), "bytes": pq.stat().st_size, "sha256": sha256_file(pq)},
    }
    mp = out / "CANDIDATE_EXPORT_MANIFEST_V1.json"
    mp.write_text(json.dumps(manifest, ensure_ascii=False, indent=2), encoding="utf-8")
    print(json.dumps({k: manifest[k] for k in ["status", "rows", "unique_pid", "duplicate_pid", "parse_rate", "legal_l2_rate", "shards_used"]} | {"parquet_sha256": manifest["output"]["sha256"]}, ensure_ascii=False))


if __name__ == "__main__":
    main()
