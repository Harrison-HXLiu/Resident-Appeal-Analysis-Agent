#!/usr/bin/env python3
"""Phase 8.2 — resumable full-batch nature+sentiment inference with existing attr_r16 (no new models).

Runs on AutoDL only after the national topic scan GPU is free and the small-sample benchmark is reviewed.
Input: privacy-minimized pool chunks (pid, text) under national_pool_v1. Output: per-tile parquet
(pid, nature, sentiment, raw_out, parse flags) + manifest; reruns skip completed tiles.

Scope guard:
- nature + sentiment only; AI_REFERENCE_NOT_HUMAN_GOLD.
- response_mode is NOT inferred here (needs valid reply body via existing response-mode prompt program).
- no inference on empty text; no personal profiling / political attitude targeting.
"""
from __future__ import annotations

import argparse
import json
import sys
import time
from pathlib import Path

import pandas as pd
import pyarrow.parquet as pq
import torch

SCRIPT_DIR = Path(__file__).resolve().parent
sys.path.insert(0, str(SCRIPT_DIR))
import phase82_attr_batch_bench as bench  # noqa: E402

NATURE = bench.NATURE
SENT = bench.SENT
PROMPT_HEAD = bench.PROMPT_HEAD
parse_out = bench.parse_out


def load_model(model_dir: str, adapter_dir: str):
    from transformers import AutoTokenizer, AutoModelForImageTextToText
    from peft import PeftModel

    tok = AutoTokenizer.from_pretrained(model_dir, local_files_only=True)
    if tok.pad_token_id is None:
        tok.pad_token = tok.eos_token
    eos_ids = [tok.eos_token_id]
    im = tok.convert_tokens_to_ids("<|im_end|>")
    if im is not None and im not in eos_ids:
        eos_ids.append(im)
    base = AutoModelForImageTextToText.from_pretrained(
        model_dir, dtype=torch.bfloat16, attn_implementation="sdpa",
        local_files_only=True, low_cpu_mem_usage=True,
    )
    if hasattr(base, "set_use_kernels"):
        try:
            base.set_use_kernels(False)
        except Exception:
            pass
    model = PeftModel.from_pretrained(base, adapter_dir)
    model.to("cuda")
    model.eval()
    return tok, model, eos_ids


def generate(tok, model, prompts, bs, max_new, eos_ids):
    pad = tok.pad_token_id
    out = []
    for start in range(0, len(prompts), bs):
        chunk = prompts[start:start + bs]
        ids_l = []
        for user in chunk:
            try:
                pr = tok.apply_chat_template([{"role": "user", "content": user}], tokenize=False,
                                             add_generation_prompt=True, enable_thinking=False)
            except TypeError:
                pr = tok.apply_chat_template([{"role": "user", "content": user}], tokenize=False,
                                             add_generation_prompt=True)
            ids_l.append(tok(pr, add_special_tokens=False)["input_ids"])
        mlen = max(len(x) for x in ids_l)
        ids = torch.tensor([[pad] * (mlen - len(x)) + x for x in ids_l], dtype=torch.long, device="cuda")
        attn = torch.tensor([[0] * (mlen - len(x)) + [1] * len(x) for x in ids_l], dtype=torch.long, device="cuda")
        with torch.no_grad():
            gen = model.generate(input_ids=ids, attention_mask=attn, max_new_tokens=max_new, do_sample=False,
                                 use_cache=True, pad_token_id=pad, eos_token_id=eos_ids)
        for j in range(len(chunk)):
            out.append(tok.decode(gen[j, mlen:], skip_special_tokens=True).strip())
    return out


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--pool-dir", default="/root/autodl-tmp/rads/datasets/phase82/national_pool_v1")
    ap.add_argument("--out-dir", default="/root/autodl-tmp/rads/outputs/phase82/attr_batch_full_v1")
    ap.add_argument("--model-dir", default="/root/autodl-tmp/rads/models/Qwen3.5-9B")
    ap.add_argument("--adapter-dir", default="/root/autodl-tmp/rads/checkpoints/phase82/attr_r16/latest")
    ap.add_argument("--tile-rows", type=int, default=20000)
    ap.add_argument("--batch-size", type=int, default=16)
    ap.add_argument("--max-chars", type=int, default=800)
    ap.add_argument("--max-new", type=int, default=24)
    ap.add_argument("--max-tiles", type=int, default=0, help="0 = all; >0 stops after N new tiles (smoke)")
    args = ap.parse_args()

    pool_dir = Path(args.pool_dir)
    out_dir = Path(args.out_dir)
    out_dir.mkdir(parents=True, exist_ok=True)
    chunks = sorted(pool_dir.glob("pool_chunk_*.parquet"))
    if not chunks:
        raise SystemExit(f"no pool chunks in {pool_dir}")

    plan = []
    for ci, cp in enumerate(chunks):
        meta = pq.ParquetFile(cp).metadata
        n_rows = meta.num_rows
        for ti, start in enumerate(range(0, n_rows, args.tile_rows)):
            plan.append({"chunk": cp.name, "chunk_idx": ci, "tile_idx": ti, "start": start,
                         "end": min(start + args.tile_rows, n_rows), "file": f"tile_c{ci:02d}_t{ti:03d}.parquet"})
    todo = [p for p in plan if not (out_dir / p["file"]).exists()]
    print(json.dumps({"chunks": len(chunks), "tiles_total": len(plan), "tiles_done": len(plan) - len(todo), "tiles_todo": len(todo)}), flush=True)

    done_new = 0
    max_tiles = args.max_tiles if args.max_tiles > 0 else len(todo)
    if todo and max_tiles > 0:
        tok, model, eos_ids = load_model(args.model_dir, args.adapter_dir)
        t_start = time.time()
        by_chunk = {}
        for p in todo:
            by_chunk.setdefault(p["chunk"], []).append(p)
        for cp in chunks:
            plist = by_chunk.get(cp.name)
            if not plist:
                continue
            pdf = pd.read_parquet(cp)
            for p in plist:
                out_path = out_dir / p["file"]
                if out_path.exists():
                    continue
                if done_new >= max_tiles:
                    break
                sub = pdf.iloc[p["start"]:p["end"]].reset_index(drop=True)
                texts = sub["text"].fillna("").astype(str).tolist()
                pids = sub["pid"].astype(str).tolist() if "pid" in sub.columns else None
                prompts = [PROMPT_HEAD + t[:args.max_chars] for t in texts]
                t0 = time.time()
                raw = generate(tok, model, prompts, args.batch_size, args.max_new, eos_ids)
                parsed = [parse_out(x) for x in raw]
                df_out = pd.DataFrame({
                    "pid": pids if pids is not None else [None] * len(texts),
                    "nature": [a for a, _ in parsed],
                    "sentiment": [b for _, b in parsed],
                    "raw_out": raw,
                    "nature_parse_ok": [a is not None for a, _ in parsed],
                    "sentiment_parse_ok": [b is not None for _, b in parsed],
                })
                tmp = out_path.with_suffix(".tmp.parquet")
                df_out.to_parquet(tmp, index=False, compression="zstd")
                tmp.replace(out_path)
                done_new += 1
                elapsed = time.time() - t0
                print(json.dumps({"tile": p["file"], "rows": len(df_out), "elapsed_s": round(elapsed, 1),
                                  "rows_per_s": round(len(df_out) / max(elapsed, 1e-6), 3),
                                  "nature_parse_ok": int(df_out["nature_parse_ok"].sum()),
                                  "sentiment_parse_ok": int(df_out["sentiment_parse_ok"].sum()),
                                  "done_new": done_new, "total_elapsed_s": round(time.time() - t_start, 1)}), flush=True)
            if done_new >= max_tiles:
                break

    tiles = sorted(out_dir.glob("tile_c*_t*.parquet"))
    rows = nature_ok = sentiment_ok = 0
    for tf in tiles:
        t = pd.read_parquet(tf, columns=["nature_parse_ok", "sentiment_parse_ok"])
        rows += len(t)
        nature_ok += int(t["nature_parse_ok"].sum())
        sentiment_ok += int(t["sentiment_parse_ok"].sum())
    manifest = {
        "schema": "rads-phase82-attr-batch-full-v1",
        "updated_at": time.strftime("%Y-%m-%dT%H:%M:%S%z"),
        "adapter_dir": args.adapter_dir,
        "model_version": "phase82-attr_r16",
        "label_source": "AI_REFERENCE_NOT_HUMAN_GOLD",
        "scope": "nature+sentiment only; pool texts; response_mode excluded (requires valid reply body, existing prompt program)",
        "batch_size": args.batch_size, "max_chars": args.max_chars, "max_new": args.max_new,
        "tiles_planned": len(plan), "tiles_done": len(tiles), "rows_done": rows,
        "nature_parse_rate": round(nature_ok / max(1, rows), 4),
        "sentiment_parse_rate": round(sentiment_ok / max(1, rows), 4),
        "complete": len(tiles) == len(plan),
    }
    (out_dir / "ATTR_BATCH_FULL_MANIFEST_V1.json").write_text(json.dumps(manifest, ensure_ascii=False, indent=2), encoding="utf-8")
    print(json.dumps(manifest, ensure_ascii=False), flush=True)


if __name__ == "__main__":
    main()
