#!/usr/bin/env python3
"""Phase 8.3 — second-stage AI adjudication for borderline social-card candidates (local Qwen3.5-9B CPU)."""
from __future__ import annotations
import argparse, glob, os, time
from pathlib import Path
import pandas as pd
import torch
from transformers import AutoTokenizer, AutoModelForImageTextToText

ROOT = Path("/root/autodl-tmp/rads")
REVIEW_DIRS = [ROOT / "outputs/phase83/taxonomy_update/social_card/review_w0", ROOT / "outputs/phase83/taxonomy_update/social_card/review_w1"]
OUT = ROOT / "outputs/phase83/taxonomy_update/social_card/review_stage2_v1"
MODEL = ROOT / "models/Qwen3.5-9B"
PROMPT = (
    "判断居民留言的核心诉求是否属于“社会保障卡办理与服务”。"
    "属于：实体社保卡、电子社保卡及群众俗称医保卡的申领、首次办理、新生儿办卡、补卡、换卡、更换银行、挂失解挂、"
    "激活启用、注销、密码重置、卡面信息变更、制卡进度、领取邮寄、跨省通办、网点办理、社保转移后重新办卡、卡绑定关联等卡本身的事务。"
    "不属于：养老、医保、生育等待遇报销缴费、个人账户余额、刷卡就医购药、缴费记录查询、社保关系转移金额、银行业务收费、盗刷报警、证件遗失报警等。"
    "只输出YES或NO，不要解释。留言："
)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--lo", type=float, default=0.40)
    ap.add_argument("--hi", type=float, default=0.65)
    ap.add_argument("--batch-size", type=int, default=32)
    ap.add_argument("--shard-size", type=int, default=200)
    ap.add_argument("--max-chars", type=int, default=300)
    ap.add_argument("--out-dir", default=str(OUT))
    ap.add_argument("--worker-id", type=int, default=0)
    ap.add_argument("--workers", type=int, default=1)
    args = ap.parse_args()
    t0 = time.time(); out_dir = Path(args.out_dir); out_dir.mkdir(parents=True, exist_ok=True); shards = out_dir / "shards"; shards.mkdir(exist_ok=True)
    frames = []
    base_sc = ROOT / "outputs/phase83/taxonomy_update/social_card"
    for d in sorted(base_sc.glob("review_w*")):
        for p in sorted(Path(d).glob("shards/shard_*.parquet")):
            frames.append(pd.read_parquet(p))
    if not frames:
        raise SystemExit("no stage1 shards")
    allr = pd.concat(frames, ignore_index=True).drop_duplicates("pid").reset_index(drop=True)
    amb = allr[(allr["p_yes"] >= args.lo) & (allr["p_yes"] < args.hi)].copy()
    amb["_prio"] = amb["has_social_card"].astype(int)
    amb["_len"] = amb["text"].fillna("").astype(str).str.len()
    amb = amb.sort_values(["_prio", "_len", "pid"], ascending=[False, True, True]).drop(columns=["_len"]).reset_index(drop=True)
    if args.workers > 1:
        import hashlib
        amb = amb[amb["pid"].map(lambda x: int(hashlib.md5(str(x).encode()).hexdigest(), 16) % args.workers == args.worker_id)].reset_index(drop=True)
        print(f"WORKER2 {args.worker_id}/{args.workers} rows={len(amb)}", flush=True)
    # if workers not complete, allow filter; else all
    print(f"STAGE2_START rows={len(amb)} lo={args.lo} hi={args.hi}", flush=True)
    os.environ["CUDA_VISIBLE_DEVICES"] = ""
    os.environ.setdefault("TORCHDYNAMO_DISABLE", "1")
    try:
        import torch._dynamo; torch._dynamo.config.disable = True
    except Exception:
        pass
    torch.set_num_threads(int(os.getenv("OMP_NUM_THREADS", "20")))
    tok = AutoTokenizer.from_pretrained(str(MODEL), local_files_only=True)
    tok.padding_side = "left"; pad = tok.pad_token_id or tok.eos_token_id; eos = [tok.eos_token_id]
    yes_tid = tok.encode("YES", add_special_tokens=False)[0]; no_tid = tok.encode("NO", add_special_tokens=False)[0]
    model = AutoModelForImageTextToText.from_pretrained(str(MODEL), dtype=torch.bfloat16, attn_implementation="sdpa", local_files_only=True, low_cpu_mem_usage=True)
    model.eval()
    n_shards = (len(amb) + args.shard_size - 1) // args.shard_size
    for si in range(n_shards):
        sp = shards / f"shard_{si:03d}.parquet"
        if sp.exists():
            continue
        part = amb.iloc[si * args.shard_size:(si + 1) * args.shard_size].copy()
        texts = [str(x)[:args.max_chars] for x in part["text"].tolist()]
        preds, raws, confs, pyes = [], [], [], []
        t_s = time.time()
        for b0 in range(0, len(texts), args.batch_size):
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
                out = model.generate(x, attention_mask=att, max_new_tokens=1, do_sample=False, pad_token_id=pad, eos_token_id=eos, return_dict_in_generate=True, output_scores=True)
            for j in range(len(bt)):
                raw = tok.decode(out.sequences[j, ml:], skip_special_tokens=True).strip().upper()
                pred = "YES" if raw.startswith("Y") else ("NO" if raw.startswith("N") else "UNKNOWN")
                probs = torch.softmax(out.scores[0][j].float(), dim=-1)
                preds.append(pred); raws.append(raw[:10]); confs.append(float(probs.max().item())); pyes.append(float(probs[yes_tid].item()))
            print(f"  shard {si+1}/{n_shards} batch {b0//args.batch_size+1} dt={time.time()-t_s:.1f}s", flush=True)
        part["stage2_pred"] = preds; part["stage2_raw"] = raws; part["stage2_confidence"] = confs; part["stage2_p_yes"] = pyes
        tmp = sp.with_suffix(".tmp.parquet"); part.to_parquet(tmp, index=False, compression="zstd"); tmp.replace(sp)
        print(f"SHARD2 {si+1}/{n_shards} rows={len(part)} total_elapsed={time.time()-t0:.1f}s", flush=True)
    out = pd.concat([pd.read_parquet(p) for p in sorted(shards.glob("shard_*.parquet"))], ignore_index=True)
    out.to_parquet(out_dir / "social_card_review_stage2_results_v1.parquet", index=False, compression="zstd")
    print("STAGE2_DONE", len(out), out["stage2_pred"].value_counts().to_dict(), flush=True)


if __name__ == "__main__":
    main()
