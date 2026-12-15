#!/usr/bin/env python3
"""Qwen3.5-9B BF16 LoRA SFT for Phase 8.1 V0.1 taxonomy (structured single-line output).

Guards: non-empty supervised labels, finite loss, gradient clipping, skip accounting,
checkpoint save/resume, peak VRAM/throughput metrics.
"""
from __future__ import annotations

import argparse
import hashlib
import json
import math
import os
import random
import subprocess
import time
from pathlib import Path

import pandas as pd
import torch
import torch.nn as nn


def log_line(path: Path, msg: str):
    line = time.strftime("%Y-%m-%d %H:%M:%S ") + msg
    print(line, flush=True)
    path.parent.mkdir(parents=True, exist_ok=True)
    with open(path, "a", encoding="utf-8") as f:
        f.write(line + "\n")


def gpu_stat():
    try:
        out = subprocess.check_output(
            ["nvidia-smi", "--query-gpu=utilization.gpu,memory.used,power.draw,temperature.gpu", "--format=csv,noheader,nounits"],
            text=True, timeout=5).strip().splitlines()[0]
        parts = [x.strip() for x in out.split(",")]
        return {"gpu_util": float(parts[0]), "mem_used_mib": float(parts[1]), "power_w": float(parts[2]), "temp_c": float(parts[3])}
    except Exception:
        return {}


def build_example(row, tax, tokenizer, max_len, max_text_chars):
    l1s = tax["l1"]
    l2_by_id = {x["l2_id"]: x for x in tax["l2"]}
    l1_list = "；".join(f"{x['l1_id']} {x['l1_name']}" for x in l1s)
    text = str(row["text"])
    l1 = row["v01_primary_l1"]
    l2 = row["v01_primary_l2"]
    l2_name = l2_by_id[l2]["l2_name"]
    sec_ids = [s for s in str(row.get("secondary_l2_ids", "") or "").split("|") if s]
    sec_ids = [s for s in sec_ids if s in l2_by_id and s != l2]
    sec_txt = ", ".join(f"{s}|{l2_by_id[s]['l2_name']}" for s in sec_ids) if sec_ids else "无"
    target_text = f"主标签: {l1}|{l2}|{l2_name}；次标签: {sec_txt}"
    target_ids = tokenizer(target_text, add_special_tokens=False)["input_ids"]
    eos = tokenizer.eos_token_id
    if eos is None:
        eos = tokenizer.convert_tokens_to_ids("<|im_end|>")
    target_ids = target_ids + [eos]
    if len(target_ids) + 48 > max_len:
        raise RuntimeError(f"target too long ({len(target_ids)}) for max_len={max_len}")
    limits = [max_text_chars]
    cur = max_text_chars
    while cur > 20:
        cur = int(cur * 0.72)
        limits.append(cur)
    limits += [10, 5]
    last_ids = None
    for lim in limits:
        user = (
            "你是居民政策诉求分类助手。请阅读留言，从固定18个一级领域及158个二级事项中给出主要标签与独立次要议题。\n"
            f"一级领域：{l1_list}\n"
            "输出格式（仅一行）：主标签: Lxx|Txxx|二级名称；次标签: Txxx|二级名称, Txxx|二级名称（无则写“无”）\n"
            "判定规则：主要二级必须归属主要一级；无法确定二级时二级写“无”；次要议题须为独立议题，不得重复主标签，可跨一级；不要输出解释。\n"
            f"留言：{text[:lim]}"
        )
        try:
            prompt_text = tokenizer.apply_chat_template(
                [{"role": "user", "content": user}], tokenize=False, add_generation_prompt=True, enable_thinking=False)
        except TypeError:
            prompt_text = tokenizer.apply_chat_template(
                [{"role": "user", "content": user}], tokenize=False, add_generation_prompt=True)
        p_ids = tokenizer(prompt_text, add_special_tokens=False)["input_ids"]
        last_ids = p_ids
        if len(p_ids) + len(target_ids) <= max_len:
            return {"input_ids": p_ids + target_ids, "prompt_len": len(p_ids), "target_len": len(target_ids),
                    "text_chars": min(len(text), lim), "truncated_text": len(text) > lim}
    raise RuntimeError(f"cannot fit example in max_len={max_len}: prompt={len(last_ids)} target={len(target_ids)}")


def collate(items, pad_id):
    maxlen = max(len(x["input_ids"]) for x in items)
    ids, attn, labels = [], [], []
    for x in items:
        n = len(x["input_ids"])
        pad = maxlen - n
        ids.append(x["input_ids"] + [pad_id] * pad)
        attn.append([1] * n + [0] * pad)
        labels.append([-100] * x["prompt_len"] + x["input_ids"][x["prompt_len"]:] + [-100] * pad)
    return {
        "input_ids": torch.tensor(ids, dtype=torch.long),
        "attention_mask": torch.tensor(attn, dtype=torch.long),
        "labels": torch.tensor(labels, dtype=torch.long),
    }


def split_indices(df, seed, val_ratio=0.1):
    val, train = [], []
    for l2, grp in df.groupby("v01_primary_l2"):
        idx = list(grp.index)
        idx.sort(key=lambda i: hashlib.sha1(f"{seed}:{df.at[i, 'sample_id']}".encode()).hexdigest())
        n = len(idx)
        n_val = max(1, round(n * val_ratio)) if (n >= 4 and val_ratio > 0) else 0
        val += idx[:n_val]
        train += idx[n_val:]
    return sorted(train), sorted(val)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--model-dir", default="/root/autodl-tmp/rads/models/Qwen3.5-9B")
    ap.add_argument("--data", default="/root/autodl-tmp/rads/datasets/phase81/teacher_v01_inherit_train.parquet")
    ap.add_argument("--taxonomy", default="/root/autodl-tmp/rads/datasets/phase81/taxonomy/TAXONOMY_V01.json")
    ap.add_argument("--out-dir", default="/root/autodl-tmp/rads/checkpoints/phase81/qwen35_sft_lora_r16_v01")
    ap.add_argument("--max-len", type=int, default=768)
    ap.add_argument("--max-text-chars", type=int, default=900)
    ap.add_argument("--micro-batch", type=int, default=2)
    ap.add_argument("--grad-accum", type=int, default=8)
    ap.add_argument("--epochs", type=int, default=2)
    ap.add_argument("--max-steps", type=int, default=0, help="0 = full epochs; >0 cap optimizer steps for smoke/stability/resume")
    ap.add_argument("--lr", type=float, default=1e-4)
    ap.add_argument("--rank", type=int, default=16)
    ap.add_argument("--alpha", type=int, default=32)
    ap.add_argument("--dropout", type=float, default=0.05)
    ap.add_argument("--seed", type=int, default=20261214)
    ap.add_argument("--val-ratio", type=float, default=0.1)
    ap.add_argument("--save-every", type=int, default=50)
    ap.add_argument("--eval-every", type=int, default=50)
    ap.add_argument("--limit", type=int, default=0)
    ap.add_argument("--resume-from", default="")
    ap.add_argument("--init-adapter-from", default="", help="start a new run initialized from an adapter checkpoint")
    ap.add_argument("--run-tag", default="train")
    ap.add_argument("--skip-full-val", action="store_true")
    args = ap.parse_args()
    out_dir = Path(args.out_dir)
    out_dir.mkdir(parents=True, exist_ok=True)
    metrics_path = out_dir / f"metrics_{args.run_tag}.jsonl"
    log_path = out_dir / f"log_{args.run_tag}.txt"
    random.seed(args.seed)
    torch.manual_seed(args.seed)
    torch.cuda.manual_seed_all(args.seed)

    from transformers import AutoTokenizer, AutoModelForImageTextToText
    from peft import LoraConfig, get_peft_model, PeftModel
    from transformers import get_cosine_schedule_with_warmup

    tax = json.load(open(args.taxonomy, encoding="utf-8"))
    df = pd.read_parquet(args.data)
    if args.limit:
        df = df.sort_values("sample_id").head(args.limit).reset_index(drop=True)
    else:
        df = df.reset_index(drop=True)
    trunc_train, trunc_val = split_indices(df, args.seed, args.val_ratio)
    if args.limit and args.limit <= 8:
        trunc_train, trunc_val = list(range(len(df))), list(range(len(df)))

    tokenizer = AutoTokenizer.from_pretrained(args.model_dir, local_files_only=True)
    if tokenizer.pad_token_id is None:
        tokenizer.pad_token = tokenizer.eos_token
    examples = []
    t0 = time.time()
    for i, row in df.iterrows():
        ex = build_example(row, tax, tokenizer, args.max_len, args.max_text_chars)
        ex["idx"] = i
        examples.append(ex)
    log_line(log_path, f"tokenized examples={len(examples)} in {time.time()-t0:.1f}s max_len={args.max_len} "
                       f"travel={sum(e['truncated_text'] for e in examples)} mean_prompt={sum(e['prompt_len'] for e in examples)/len(examples):.1f} "
                       f"mean_target={sum(e['target_len'] for e in examples)/len(examples):.1f}")
    for name, idxs in [("train", trunc_train), ("val", trunc_val)]:
        log_line(log_path, f"split {name}={len(idxs)} l1={df.loc[idxs,'v01_primary_l1'].nunique()} l2={df.loc[idxs,'v01_primary_l2'].nunique()}")

    # ---- model ----
    load_t0 = time.time()
    if os.environ.get("HF_HUB_OFFLINE") != "1":
        log_line(log_path, "WARN HF_HUB_OFFLINE not set; forcing local_files_only=True")
    base = AutoModelForImageTextToText.from_pretrained(
        args.model_dir, dtype=torch.bfloat16, attn_implementation="sdpa",
        local_files_only=True, low_cpu_mem_usage=True)
    if hasattr(base, "set_use_kernels"):
        try:
            base.set_use_kernels(False)
        except Exception as e:
            log_line(log_path, f"set_use_kernels skipped: {e!r}")
    base.config.use_cache = False
    base.gradient_checkpointing_enable(gradient_checkpointing_kwargs={"use_reentrant": False})
    log_line(log_path, f"loaded base in {time.time()-load_t0:.1f}s class={base.__class__.__name__} params={sum(p.numel() for p in base.parameters())/1e9:.3f}B "
                       f"cuda_alloc={torch.cuda.memory_allocated()/2**30:.2f}GiB")

    allowed_leaves = {"q_proj", "k_proj", "v_proj", "o_proj", "gate_proj", "up_proj", "down_proj",
                      "in_proj_qkvz", "in_proj_ba", "out_proj", "in_proj_qkv", "in_proj_z", "in_proj_b", "in_proj_a"}
    target_names = []
    for name, mod in base.named_modules():
        if isinstance(mod, nn.Linear) and "language_model" in name:
            leaf = name.split(".")[-1]
            if leaf in allowed_leaves:
                target_names.append(name)
    if len(target_names) < 20:
        target_names = [n for n, m in base.named_modules() if isinstance(m, nn.Linear) and "language_model" in n and "embed" not in n]
    log_line(log_path, f"lora target linear modules={len(target_names)} sample={target_names[:6]} ... {target_names[-3:]}")

    if args.resume_from:
        model = PeftModel.from_pretrained(base, args.resume_from, is_trainable=True)
        log_line(log_path, f"resumed adapter from {args.resume_from}")
    elif args.init_adapter_from:
        model = PeftModel.from_pretrained(base, args.init_adapter_from, is_trainable=True)
        log_line(log_path, f"initialized adapter from {args.init_adapter_from} for new run")
    else:
        lora_cfg = LoraConfig(r=args.rank, lora_alpha=args.alpha, lora_dropout=args.dropout, bias="none",
                              task_type="CAUSAL_LM", target_modules=target_names)
        model = get_peft_model(base, lora_cfg)
    if hasattr(model, "enable_input_require_grads"):
        model.enable_input_require_grads()
    model.to("cuda")
    model.train()
    trainable = [p for p in model.parameters() if p.requires_grad]
    n_trainable = sum(p.numel() for p in trainable)
    log_line(log_path, f"trainable={n_trainable/1e6:.2f}M ({100*n_trainable/sum(p.numel() for p in model.parameters()):.3f}%) cuda_alloc={torch.cuda.memory_allocated()/2**30:.2f}GiB")

    # drop references to base before optimizer state allocation
    del base
    torch.cuda.empty_cache()

    per_opt_batch = args.micro_batch * args.grad_accum
    steps_per_epoch = math.ceil(len(trunc_train) / per_opt_batch)
    total_planned_steps = args.max_steps if args.max_steps > 0 else args.epochs * steps_per_epoch
    opt = torch.optim.AdamW(trainable, lr=args.lr, weight_decay=0.01, betas=(0.9, 0.999))
    sched = get_cosine_schedule_with_warmup(opt, num_warmup_steps=max(1, int(0.03 * total_planned_steps)), num_training_steps=max(1, total_planned_steps))

    start_epoch, start_mb, opt_step, skipped = 0, 0, 0, 0
    skipped_nonfinite, skipped_empty, best_val = 0, 0, float("inf")
    history = []
    if args.resume_from and (Path(args.resume_from) / "trainer_state.pt").exists():
        st = torch.load(Path(args.resume_from) / "trainer_state.pt", map_location="cpu", weights_only=False)
        opt.load_state_dict(st["optimizer"])
        sched.load_state_dict(st["scheduler"])
        opt_step = st["opt_step"]; start_epoch = st["epoch"]; start_mb = st["mb_idx"]
        skipped = st.get("skipped", 0); skipped_nonfinite = st.get("skipped_nonfinite", 0); skipped_empty = st.get("skipped_empty", 0)
        best_val = st.get("best_val", float("inf")); history = st.get("history", [])
        torch.set_rng_state(st["torch_rng"]); random.setstate(st["py_rng"])
        log_line(log_path, f"loaded trainer_state step={opt_step} epoch={start_epoch} mb_idx={start_mb} skipped={skipped}")

    def evaluate():
        if not trunc_val or args.skip_full_val:
            return None, None
        model.eval()
        tot_loss, tot_n, bad = 0.0, 0, 0
        ev_bs = max(args.micro_batch, 8)
        with torch.no_grad():
            for s in range(0, len(trunc_val), ev_bs):
                idxs = trunc_val[s:s + ev_bs]
                batch = collate([examples[i] for i in idxs], tokenizer.pad_token_id)
                batch = {k: v.to("cuda") for k, v in batch.items()}
                try:
                    out = model(**batch)
                    l = out.loss
                    if torch.isfinite(l):
                        tot_loss += float(l.detach().cpu()) * len(idxs); tot_n += len(idxs)
                    else:
                        bad += 1
                except Exception:
                    bad += 1
        model.train()
        return (tot_loss / tot_n if tot_n else None), bad

    def save_checkpoint(tag_dir: Path):
        tag_dir.mkdir(parents=True, exist_ok=True)
        model.save_pretrained(tag_dir, safe_serialization=True)
        tmp_state = tag_dir / "trainer_state.pt"
        torch.save({
            "optimizer": opt.state_dict(), "scheduler": sched.state_dict(), "opt_step": opt_step,
            "epoch": cur_epoch, "mb_idx": cur_mb, "skipped": skipped, "skipped_nonfinite": skipped_nonfinite,
            "skipped_empty": skipped_empty, "best_val": best_val, "history": history[-50:],
            "torch_rng": torch.get_rng_state(), "py_rng": random.getstate(),
            "args": vars(args), "saved_at": time.strftime("%Y-%m-%d %H:%M:%S"),
        }, tmp_state)
        (tag_dir / "checkpoint_meta.json").write_text(json.dumps({
            "opt_step": opt_step, "epoch": cur_epoch, "mb_idx": cur_mb, "skipped": skipped,
            "skipped_nonfinite": skipped_nonfinite, "skipped_empty": skipped_empty, "best_val": best_val,
            "saved_at": time.strftime("%Y-%m-%d %H:%M:%S")}, ensure_ascii=False, indent=2), encoding="utf-8")

    t_start = time.time()
    cur_epoch, cur_mb = start_epoch, start_mb
    stop = False
    for epoch in range(start_epoch, args.epochs):
        cur_epoch = epoch
        order = list(trunc_train)
        random.Random(args.seed + epoch).shuffle(order)
        n_mb = math.ceil(len(order) / args.micro_batch)
        mb = start_mb if epoch == start_epoch else 0
        while mb < n_mb:
            if args.max_steps > 0 and opt_step >= args.max_steps:
                stop = True
                break
            cur_mb = mb
            opt.zero_grad(set_to_none=True)
            micros, valid_tok, loss_acc = 0, 0, 0.0
            for _ in range(args.grad_accum):
                if mb >= n_mb:
                    break
                idxs = order[mb * args.micro_batch:(mb + 1) * args.micro_batch]
                mb += 1
                batch = collate([examples[i] for i in idxs], tokenizer.pad_token_id)
                batch = {k: v.to("cuda") for k, v in batch.items()}
                nvalid = int((batch["labels"] != -100).sum().item())
                if nvalid == 0:
                    skipped += 1; skipped_empty += 1
                    continue
                out = model(**batch)
                loss = out.loss
                if not torch.isfinite(loss):
                    skipped += 1; skipped_nonfinite += 1
                    log_line(log_path, f"NONFINITE step={opt_step} epoch={epoch} mb={mb} nvalid={nvalid} action=skip_microbatch")
                    continue
                (loss / args.grad_accum).backward()
                micros += 1; valid_tok += nvalid; loss_acc += float(loss.detach().cpu())
            if micros == 0:
                log_line(log_path, f"EMPTY_STEP step={opt_step} epoch={epoch} mb={mb} action=no_update")
                continue
            gn = torch.nn.utils.clip_grad_norm_(trainable, 1.0)
            gn = float(gn.detach().cpu() if torch.is_tensor(gn) else gn)
            if not math.isfinite(gn):
                skipped += 1; skipped_nonfinite += 1
                opt.zero_grad(set_to_none=True)
                log_line(log_path, f"NONFINITE_GRAD step={opt_step} epoch={epoch} action=skip_update")
                continue
            lr_now = opt.param_groups[0]["lr"]
            opt.step(); sched.step(); opt_step += 1
            peak_alloc = torch.cuda.max_memory_allocated() / 2**30
            peak_res = torch.cuda.max_memory_reserved() / 2**30
            rec = {
                "step": opt_step, "epoch": epoch, "mb_idx": mb, "micros": micros, "valid_tokens": valid_tok,
                "loss": loss_acc / micros, "grad_norm": gn, "lr": lr_now,
                "peak_alloc_gib": peak_alloc, "peak_reserved_gib": peak_res,
                "skipped_total": skipped, "skipped_nonfinite": skipped_nonfinite, "skipped_empty": skipped_empty,
                "elapsed_s": time.time() - t_start, "ts": time.strftime("%Y-%m-%d %H:%M:%S"),
            }
            if opt_step % 10 == 0 or opt_step == 1:
                rec.update(gpu_stat())
            with open(metrics_path, "a", encoding="utf-8") as f:
                f.write(json.dumps(rec, ensure_ascii=False) + "\n")
            if opt_step % 10 == 0 or opt_step == 1:
                log_line(log_path, f"step={opt_step} epoch={epoch} loss={rec['loss']:.4f} lr={lr_now:.2e} gn={gn:.3f} "
                                   f"valid_tok={valid_tok} peak={peak_alloc:.2f}/{peak_res:.2f}GiB skipped={skipped} "
                                   f"gpu={rec.get('gpu_util','?')}% {rec.get('mem_used_mib','?')}MiB {rec.get('power_w','?')}W")
            if args.eval_every > 0 and opt_step % args.eval_every == 0:
                vloss, vbad = evaluate()
                rec_v = {"step": opt_step, "val_loss": vloss, "val_bad_batches": vbad, "ts": time.strftime("%Y-%m-%d %H:%M:%S")}
                log_line(log_path, f"VAL step={opt_step} val_loss={vloss} bad={vbad}")
                with open(out_dir / f"val_{args.run_tag}.jsonl", "a", encoding="utf-8") as f:
                    f.write(json.dumps(rec_v, ensure_ascii=False) + "\n")
                if vloss is not None and vloss < best_val:
                    best_val = vloss
                    save_checkpoint(out_dir / "best")
            if args.save_every > 0 and (opt_step % args.save_every == 0):
                save_checkpoint(out_dir / "latest")
                log_line(log_path, f"SAVED step={opt_step} latest")
            if args.max_steps > 0 and opt_step >= args.max_steps:
                stop = True
                break
        start_mb = 0
        if stop:
            break
    # final save
    save_checkpoint(out_dir / "latest")
    final_v, final_bad = (None, None) if args.max_steps > 0 else evaluate()
    summary = {
        "run_tag": args.run_tag, "steps_completed": opt_step,
        "epochs_completed": round(opt_step * per_opt_batch / max(1, len(trunc_train)), 3) if (args.max_steps > 0 and stop) else int(args.epochs),
        "skipped_total": skipped, "skipped_nonfinite": skipped_nonfinite, "skipped_empty": skipped_empty,
        "final_val_loss": final_v, "best_val_loss": best_val if best_val != float("inf") else None,
        "trainable_params": n_trainable, "peak_alloc_gib": torch.cuda.max_memory_allocated() / 2**30,
        "peak_reserved_gib": torch.cuda.max_memory_reserved() / 2**30,
        "elapsed_s": time.time() - t_start, "args": vars(args), "finished_at": time.strftime("%Y-%m-%d %H:%M:%S"),
    }
    (out_dir / f"summary_{args.run_tag}.json").write_text(json.dumps(summary, ensure_ascii=False, indent=2), encoding="utf-8")
    log_line(log_path, f"DONE {json.dumps({k: summary[k] for k in ['steps_completed','skipped_total','skipped_nonfinite','skipped_empty','final_val_loss','peak_alloc_gib','peak_reserved_gib','elapsed_s']}, ensure_ascii=False)}")


if __name__ == "__main__":
    main()
