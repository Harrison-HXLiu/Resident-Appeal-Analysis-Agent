#!/usr/bin/env python3
"""Phase 8.3 — resumable AI review of social-security-card candidate messages on controlled CPU.

Model: local Qwen3.5-9B base, zero-shot YES/NO with new v0.2 boundary; CUDA disabled so the
running attribute-inference GPU job is not disturbed. Outputs shard parquet files + final result.
"""
from __future__ import annotations

import argparse, glob, json, math, os, re, time
from pathlib import Path
import pandas as pd
import torch
from transformers import AutoTokenizer, AutoModelForImageTextToText

ROOT = Path("/root/autodl-tmp/rads")
CAND = ROOT / "outputs/phase83/taxonomy_update/social_card/social_card_review_candidates_v1.parquet"
OUT = ROOT / "outputs/phase83/taxonomy_update/social_card/review_v1"
MODEL = ROOT / "models/Qwen3.5-9B"

PROMPT = ("判断留言的核心诉求是否属于“社会保障卡办理与服务”：社保卡（含实体卡、电子社保卡及群众俗称医保卡）"
    "本身的申领、补领、换领、挂失、解挂、激活、注销、密码重置、卡面信息变更、制卡进度、领取邮寄、网点服务。"
    "养老、医保报销缴费与待遇、综合社保缴纳转移、银行业务等不属于本类。只输出YES或NO，不要解释。" + chr(10) + "留言：")


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--batch-size", type=int, default=32)
    ap.add_argument("--shard-size", type=int, default=250)
    ap.add_argument("--max-chars", type=int, default=200)
    ap.add_argument("--limit", type=int, default=0)
    ap.add_argument("--out-dir", default=str(OUT))
    ap.add_argument("--worker-id", type=int, default=0)
    ap.add_argument("--workers", type=int, default=1)
    ap.add_argument("--skip-review-dir", action="append", default=[])
    args = ap.parse_args()
    out_dir = Path(args.out_dir); out_dir.mkdir(parents=True, exist_ok=True); shards = out_dir / "shards"; shards.mkdir(exist_ok=True)
    df = pd.read_parquet(CAND)
    if args.limit > 0:
        df = df.head(args.limit).copy()
    # prioritize messages mentioning 社保卡/社会保障卡 first for early coverage
    if args.skip_review_dir:
        skip = set()
        for sd in args.skip_review_dir:
            for fp in sorted(Path(sd).glob("shards/shard_*.parquet")):
                skip |= set(pd.read_parquet(fp, columns=["pid"])["pid"].astype(str).tolist())
        if skip:
            before = len(df); df = df[~df["pid"].astype(str).isin(skip)].reset_index(drop=True)
            print(f"SKIP_DONE pid={len(skip)} before={before} remain={len(df)}", flush=True)
    if args.workers > 1:
        import hashlib
        df = df[df["pid"].map(lambda x: int(hashlib.md5(str(x).encode()).hexdigest(), 16) % args.workers == args.worker_id)].reset_index(drop=True)
        print(f"WORKER {args.worker_id}/{args.workers} rows={len(df)}", flush=True)
    df["_prio"] = df["has_social_card"].astype(int)
    df["_len"] = df["text"].fillna("").astype(str).str.len()
    df = df.sort_values(["_prio", "_len", "pid"], ascending=[False, True, True]).drop(columns=["_len"]).reset_index(drop=True)
    os.environ["CUDA_VISIBLE_DEVICES"] = ""
    os.environ.setdefault("TORCHDYNAMO_DISABLE", "1")
    try:
        import torch._dynamo
        torch._dynamo.config.disable = True
    except Exception:
        pass
    torch.set_num_threads(int(os.getenv("OMP_NUM_THREADS", "20")))
    tok = AutoTokenizer.from_pretrained(str(MODEL), local_files_only=True)
    tok.padding_side = "left"
    pad = tok.pad_token_id or tok.eos_token_id
    eos = [tok.eos_token_id]
    yes_ids = tok.encode("YES", add_special_tokens=False); no_ids = tok.encode("NO", add_special_tokens=False)
    yes_tid = yes_ids[0] if len(yes_ids) == 1 else None
    no_tid = no_ids[0] if len(no_ids) == 1 else None
    t0 = time.time()
    model = AutoModelForImageTextToText.from_pretrained(str(MODEL), dtype=torch.bfloat16, attn_implementation="sdpa",
                                                        local_files_only=True, low_cpu_mem_usage=True)
    model.eval()
    print(f"MODEL_LOADED {time.time()-t0:.1f}s yes_tid={yes_tid} no_tid={no_tid} rows={len(df)}", flush=True)
    n_shards = (len(df) + args.shard_size - 1) // args.shard_size
    done_total = 0
    for si in range(n_shards):
        sp = shards / f"shard_{si:03d}.parquet"
        if sp.exists():
            try:
                done_total += len(pd.read_parquet(sp, columns=["pid"]))
                continue
            except Exception:
                pass
        part = df.iloc[si * args.shard_size:(si + 1) * args.shard_size].copy()
        part = part.assign(_len=part["text"].fillna("").astype(str).str.len()).sort_values("_len").drop(columns=["_len"]).reset_index(drop=True)
        texts = [str(x)[:args.max_chars] for x in part["text"].tolist()]
        preds, raws, confs, pyes, pnos = [], [], [], [], []
        t_s = time.time()
        for b0 in range(0, len(texts), args.batch_size):
            tt = time.time()
            bt = texts[b0:b0 + args.batch_size]
            ids = []
            for txt in bt:
                try:
                    pr = tok.apply_chat_template([{"role": "user", "content": PROMPT + txt}], tokenize=False, add_generation_prompt=True, enable_thinking=False)
                except TypeError:
                    pr = tok.apply_chat_template([{"role": "user", "content": PROMPT + txt}], tokenize=False, add_generation_prompt=True)
                ids.append(tok(pr, add_special_tokens=False)["input_ids"])
            ml = max(len(x) for x in ids)
            x = torch.tensor([[pad] * (ml - len(i)) + i for i in ids], dtype=torch.long)
            att = torch.tensor([[0] * (ml - len(i)) + [1] * len(i) for i in ids], dtype=torch.long)
            with torch.no_grad():
                out = model.generate(x, attention_mask=att, max_new_tokens=2, do_sample=False, pad_token_id=pad,
                                     eos_token_id=eos, return_dict_in_generate=True, output_scores=True)
            for j in range(len(bt)):
                raw = tok.decode(out.sequences[j, ml:], skip_special_tokens=True).strip()
                raw_up = raw.upper()
                if raw_up.startswith("YES") or raw_up.startswith("Y"):
                    pred = "YES"
                elif raw_up.startswith("NO") or raw_up.startswith("N"):
                    pred = "NO"
                else:
                    pred = "UNKNOWN"
                # probability from first generated token
                try:
                    logits = out.scores[0][j].float()
                    probs = torch.softmax(logits, dim=-1)
                    conf = float(probs.max().item())
                    py = float(probs[yes_tid].item()) if yes_tid is not None else None
                    pn = float(probs[no_tid].item()) if no_tid is not None else None
                except Exception:
                    conf = None; py = None; pn = None
                preds.append(pred); raws.append(raw[:20]); confs.append(conf); pyes.append(py); pnos.append(pn)
            print(f"    batch {b0//args.batch_size+1} rows={len(bt)} maxlen={max(len(x) for x in bt)} dt={time.time()-tt:.1f}s", flush=True)
        print(f"  shard {si} batches done elapsed={time.time()-t_s:.1f}s", flush=True)
        part["review_pred"] = preds; part["review_raw"] = raws; part["review_confidence"] = confs
        part["p_yes"] = pyes; part["p_no"] = pnos
        tmp = sp.with_suffix(".tmp.parquet")
        part.to_parquet(tmp, index=False, compression="zstd"); tmp.replace(sp)
        done_total += len(part)
        print(f"SHARD {si+1}/{n_shards} rows={len(part)} elapsed={time.time()-t_s:.1f}s total_done={done_total}/{len(df)} total_elapsed={time.time()-t0:.1f}s", flush=True)
    frames = [pd.read_parquet(p) for p in sorted(shards.glob("shard_*.parquet"))]
    allr = pd.concat(frames, ignore_index=True)
    if args.limit > 0:
        allr = allr.head(args.limit)
    out_path = out_dir / "social_card_review_results_v1.parquet"
    allr.to_parquet(out_path, index=False, compression="zstd")
    summary = {"schema": "rads-phase83-social-card-review-v1", "completed_at": time.strftime("%Y-%m-%dT%H:%M:%S%z"),
               "rows": int(len(allr)), "shards": int(n_shards), "model": "Qwen3.5-9B base local (CPU, zero-shot YES/NO)",
               "label_source": "AI_REFERENCE_NOT_HUMAN_GOLD", "prompt_version": "social-card-review-v1",
               "pred_counts": allr["review_pred"].value_counts().to_dict(),
               "pred_counts_has_social_card": allr[allr["has_social_card"]]["review_pred"].value_counts().to_dict(),
               "yes_confidence_quantiles": allr.loc[allr.review_pred == "YES", "review_confidence"].quantile([.1, .25, .5, .75, .9]).round(4).to_dict() if (allr.review_pred == "YES").any() else {},
               "output": str(out_path), "elapsed_s": round(time.time() - t0, 1)}
    (out_dir / "REVIEW_SUMMARY_V1.json").write_text(json.dumps(summary, ensure_ascii=False, indent=2), encoding="utf-8")
    print("REVIEW_DONE", json.dumps(summary, ensure_ascii=False))


if __name__ == "__main__":
    main()
