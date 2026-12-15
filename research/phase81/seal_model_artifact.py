#!/usr/bin/env python3
"""Seal a Qwen3.5-9B Phase 8.1 adapter artifact with complete integrity/provenance manifest."""
from __future__ import annotations

import argparse
import hashlib
import json
import os
import time
from pathlib import Path


def sha256(p: Path):
    h = hashlib.sha256()
    with open(p, "rb") as f:
        for b in iter(lambda: f.read(1 << 20), b""):
            h.update(b)
    return h.hexdigest()


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--adapter-dir", required=True)
    ap.add_argument("--out", required=True)
    ap.add_argument("--model-dir", default="/root/autodl-tmp/rads/models/Qwen3.5-9B")
    ap.add_argument("--taxonomy", default="/root/autodl-tmp/rads/datasets/phase81/taxonomy/TAXONOMY_V01.json")
    ap.add_argument("--criterion", default="rads-taxonomy-v0.1-l1-confirmed")
    ap.add_argument("--base-manifest", default="/root/autodl-tmp/rads/models/Qwen3.5-9B/DOWNLOAD_MANIFEST.json")
    ap.add_argument("--tokenizer-check", default="/root/autodl-tmp/rads/outputs/phase81/TOKENIZER_CHECK.json")
    ap.add_argument("--train-summary", default="")
    args = ap.parse_args()
    ad = Path(args.adapter_dir)
    files = {}
    for p in sorted(ad.rglob("*")):
        if p.is_file():
            files[str(p.relative_to(ad))] = {"bytes": p.stat().st_size, "sha256": sha256(p)}
    base_man = json.load(open(args.base_manifest, encoding="utf-8")) if Path(args.base_manifest).exists() else None
    tok = json.load(open(args.tokenizer_check, encoding="utf-8")) if Path(args.tokenizer_check).exists() else None
    summary = json.load(open(args.train_summary, encoding="utf-8")) if args.train_summary and Path(args.train_summary).exists() else None
    manifest = {
        "artifact_schema": "rads-phase81-qwen35-lora-artifact-v1",
        "sealed_at": time.strftime("%Y-%m-%d %H:%M:%S"),
        "artifact_dir": str(ad),
        "base_model": {"id": "Qwen/Qwen3.5-9B", "hf_revision": base_man.get("hf_revision") if base_man else None,
                       "license": "apache-2.0", "total_bytes": base_man.get("total_bytes") if base_man else None,
                       "download_manifest_sha256": sha256(Path(args.base_manifest)) if base_man else None},
        "taxonomy": {"version": args.criterion, "file_sha256": sha256(Path(args.taxonomy)),
                     "structure": {"l1": 18, "l2": 158}},
        "tokenizer_health": tok.get("checks") if tok else None,
        "training_summary": summary,
        "adapter_files": files,
        "loading_validation": {
            "tokenizer_class": tok.get("tokenizer_class") if tok else None,
            "vocab_size": tok.get("vocab_size") if tok else None,
            "no_unk_tokens": (tok or {}).get("checks", {}).get("no_unk_tokens"),
            "not_constant_collapse": (tok or {}).get("checks", {}).get("not_constant_collapse"),
            "note": "Load via base Qwen3.5-9B (hf_revision above) + PEFT adapter; verify adapter_config base_model_name_or_path and taxonomy version before use.",
        },
        "training_data": {
            "inherit_parquet": "/root/autodl-tmp/rads/datasets/phase81/teacher_v01_inherit_train.parquet",
            "inherit_parquet_sha256_local_manifest": "d4d7918622fde683443abed1962134520a02a9acd0d2d76fa5444e8d8c457360",
            "inherit_rows": 4794, "review_queue_rows": 3403, "provenance": "Teacher v2.1 annotations mapped via CROSSWALK_V21_TO_V01, INHERIT_ELIGIBLE only; AI-assisted research labels, not human gold.",
        },
    }
    outp = Path(args.out); outp.parent.mkdir(parents=True, exist_ok=True)
    outp.write_text(json.dumps(manifest, ensure_ascii=False, indent=2), encoding="utf-8")
    print(json.dumps({"out": str(outp), "adapter_files": len(files), "adapter_bytes": sum(v["bytes"] for v in files.values())}, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
