#!/usr/bin/env python3
"""Real-sample batched inference benchmark for Qwen3.5-9B (+optional LoRA adapter).
Records preprocessing, generation, write time, GPU util/power/temp, peak VRAM, samples/s, output tokens/s.
"""
from __future__ import annotations

import argparse
import json
import subprocess
import threading
import time
from pathlib import Path

import pandas as pd
import torch

from eval_sft import build_prompt, parse_output


def gpu_query():
    try:
        out = subprocess.check_output(["nvidia-smi", "--query-gpu=utilization.gpu,memory.used,power.draw,temperature.gpu",
                                       "--format=csv,noheader,nounits"], text=True, timeout=5).strip().splitlines()[0]
        p = [float(x.strip()) for x in out.split(",")]
        return {"util": p[0], "mem_mib": p[1], "power_w": p[2], "temp_c": p[3]}
    except Exception:
        return None


class GpuSampler(threading.Thread):
    def __init__(self, interval=0.5):
        super().__init__(daemon=True)
        self.interval = interval
        self.stop_evt = threading.Event()
        self.samples = []

    def run(self):
        while not self.stop_evt.is_set():
            s = gpu_query()
            if s:
                self.samples.append(s)
            self.stop_evt.wait(self.interval)

    def stop(self):
        self.stop_evt.set()
        self.join(timeout=5)
        return self.samples


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--model-dir", default="/root/autodl-tmp/rads/models/Qwen3.5-9B")
    ap.add_argument("--adapter-dir", default="")
    ap.add_argument("--data", default="/root/autodl-tmp/rads/datasets/phase81/empirical_sample_100k_v1.parquet")
    ap.add_argument("--taxonomy", default="/root/autodl-tmp/rads/datasets/phase81/taxonomy/TAXONOMY_V01.json")
    ap.add_argument("--out", required=True)
    ap.add_argument("--out-pred", required=True)
    ap.add_argument("--offset", type=int, default=0)
    ap.add_argument("--limit", type=int, default=1000)
    ap.add_argument("--batch-size", type=int, default=8)
    ap.add_argument("--max-len", type=int, default=768)
    ap.add_argument("--max-text-chars", type=int, default=900)
    ap.add_argument("--max-new-tokens", type=int, default=36)
    ap.add_argument("--constrained", action="store_true")
    args = ap.parse_args()
    # Phase 10 R2 GPU singleton lock: serialize Qwen GPU inference across wave labeler & People classifier to prevent CUDA OOM.
    import fcntl as _fcntl
    import os as _osGL
    from pathlib import Path as _PathGL
    _deploy_marker_p = _PathGL("/root/autodl-tmp/r2_gpu_lock_deploy_ts.txt")
    _deploy_ts = float(_deploy_marker_p.read_text().strip()) if _deploy_marker_p.exists() else time.time()
    _gpu_lock_fh = open("/root/autodl-tmp/rads_qwen_gpu_bench_singleton.lock", "w")
    _lt0 = time.time()
    _fcntl.flock(_gpu_lock_fh.fileno(), _fcntl.LOCK_EX)
    # Drain any pre-patch unprotected bench_infer.py processes (started before deploy marker) so no overlap during cutover
    while time.time() - _lt0 < 900:
        _old_alive = False
        for _proc in _PathGL("/proc").iterdir():
            if not _proc.name.isdigit() or int(_proc.name) == _osGL.getpid():
                continue
            try:
                _cmd = (_proc / "cmdline").read_bytes().replace(bytes([0]), b" ").decode("utf-8", "replace")
                if "bench_infer.py" not in _cmd:
                    continue
                _st = _proc.stat().st_mtime
                if _st < _deploy_ts - 1.0:
                    _old_alive = True
                    break
            except Exception:
                continue
        if not _old_alive:
            break
        time.sleep(3.0)
    _waited_s = round(time.time() - _lt0, 2)
    print(f"[gpu_singleton_lock] acquired after wait_s={_waited_s}", flush=True)
    from transformers import AutoTokenizer, AutoModelForImageTextToText, LogitsProcessorList
    from peft import PeftModel
    from constrained_decode import LabelGrammarLogitsProcessor

    tax = json.load(open(args.taxonomy, encoding="utf-8"))
    l2_by_id = {x["l2_id"]: x for x in tax["l2"]}
    t_all = time.time()
    df = pd.read_parquet(args.data).iloc[args.offset:args.offset + args.limit].reset_index(drop=True)
    tokenizer = AutoTokenizer.from_pretrained(args.model_dir, local_files_only=True)
    if tokenizer.pad_token_id is None:
        tokenizer.pad_token = tokenizer.eos_token
    tokenizer.padding_side = "left"
    eos_ids = [tokenizer.eos_token_id]
    im_end = tokenizer.convert_tokens_to_ids("<|im_end|>")
    if im_end is not None and im_end not in eos_ids:
        eos_ids.append(im_end)

    t0 = time.time()
    pre = []
    for _, row in df.iterrows():
        p = build_prompt(row, tax, tokenizer, args.max_len, args.max_text_chars)
        pre.append({"sample_id": row.get("sample_id"), "ids": p})
    preprocess_s = time.time() - t0

    model = AutoModelForImageTextToText.from_pretrained(args.model_dir, dtype=torch.bfloat16, attn_implementation="sdpa",
                                                        local_files_only=True, low_cpu_mem_usage=True)
    if hasattr(model, "set_use_kernels"):
        try:
            model.set_use_kernels(False)
        except Exception:
            pass
    if args.adapter_dir:
        model = PeftModel.from_pretrained(model, args.adapter_dir, is_trainable=False)
    model.to("cuda").eval()
    torch.cuda.reset_peak_memory_stats()
    sampler = GpuSampler()
    sampler.start()
    t1 = time.time()
    outs = []
    bs = max(1, args.batch_size)
    pad = tokenizer.pad_token_id
    n_new_tokens = 0
    for start in range(0, len(pre), bs):
        chunk = pre[start:start + bs]
        mlen = max(len(x["ids"]) for x in chunk)
        ids = [[pad] * (mlen - len(x["ids"])) + x["ids"] for x in chunk]
        attn = [[0] * (mlen - len(x["ids"])) + [1] * len(x["ids"]) for x in chunk]
        inp = torch.tensor(ids, dtype=torch.long, device="cuda")
        mask = torch.tensor(attn, dtype=torch.long, device="cuda")
        lps = None
        if args.constrained:
            gp = LabelGrammarLogitsProcessor(tax, tokenizer, eos_ids=eos_ids, max_sec=2)
            lps = LogitsProcessorList([gp])
        with torch.no_grad():
            gen_out = model.generate(input_ids=inp, attention_mask=mask, max_new_tokens=args.max_new_tokens, do_sample=False,
                                     use_cache=True, pad_token_id=pad, eos_token_id=eos_ids, logits_processor=lps,
                                     return_dict_in_generate=True, output_scores=True)
        gen = gen_out.sequences
        gen_part = gen[:, mlen:]
        bsz = gen_part.shape[0]
        seq_lp = torch.zeros(bsz, device="cuda", dtype=torch.float32)
        seq_n = torch.zeros(bsz, device="cuda", dtype=torch.float32)
        alive = torch.ones(bsz, device="cuda", dtype=torch.bool)
        eos_t = torch.tensor(eos_ids, device="cuda", dtype=torch.long)
        for t in range(gen_part.shape[1]):
            if t >= len(gen_out.scores):
                break
            step_lp = torch.log_softmax(gen_out.scores[t].float(), dim=-1)
            tok_t = gen_part[:, t]
            tok_lp = step_lp.gather(1, tok_t.unsqueeze(1)).squeeze(1)
            seq_lp += tok_lp * alive.float()
            seq_n += alive.float()
            alive = alive & ~torch.isin(tok_t, eos_t)
        for j, x in enumerate(chunk):
            oid = gen_part[j]
            n_new_tokens += int(len(oid))
            text = tokenizer.decode(oid, skip_special_tokens=True)
            p = parse_output(text, l2_by_id)
            p["sample_id"] = x["sample_id"]
            p["prompt_tokens"] = len(x["ids"])
            p["new_tokens"] = int(len(oid))
            ngen = float(seq_n[j].item())
            p["seq_logprob"] = float(seq_lp[j].item())
            p["mean_logprob"] = float(seq_lp[j].item() / ngen) if ngen > 0 else None
            p["n_gen_tokens_scored"] = int(ngen)
            outs.append(p)
        if start % (bs * 50) == 0 or start + bs >= len(pre):
            print(f"infer {min(start + bs, len(pre))}/{len(pre)} elapsed={time.time()-t1:.1f}s", flush=True)
    gen_s = time.time() - t1
    samples = sampler.stop()
    t2 = time.time()
    pred = pd.DataFrame(outs)
    pred.to_parquet(args.out_pred, index=False)
    write_s = time.time() - t2
    n = len(df)
    res = {
        "data": args.data, "offset": args.offset, "limit": args.limit, "n": n, "batch_size": bs,
        "max_len": args.max_len, "max_new_tokens": args.max_new_tokens, "adapter_dir": args.adapter_dir or None,
        "constrained": bool(args.constrained),
        "preprocess_s": round(preprocess_s, 3), "generation_s": round(gen_s, 3), "write_s": round(write_s, 3),
        "total_s": round(time.time() - t_all, 3),
        "samples_per_s_generation": round(n / max(gen_s, 1e-6), 3),
        "samples_per_s_end_to_end": round(n / max(preprocess_s + gen_s + write_s, 1e-6), 3),
        "output_tokens_per_s": round(n_new_tokens / max(gen_s, 1e-6), 2),
        "mean_new_tokens": round(n_new_tokens / max(n, 1), 2),
        "parse_rate": float(pred["parse_ok"].mean()) if n else None,
        "legal_l2_rate": float(pred["legal_l2"].mean()) if n else None,
        "peak_alloc_gib": round(torch.cuda.max_memory_allocated() / 2**30, 3),
        "peak_reserved_gib": round(torch.cuda.max_memory_reserved() / 2**30, 3),
        "gpu_sampling": {
            "samples": len(samples),
            "mean_util_pct": round(sum(s["util"] for s in samples) / len(samples), 2) if samples else None,
            "max_util_pct": max((s["util"] for s in samples), default=None),
            "mean_power_w": round(sum(s["power_w"] for s in samples) / len(samples), 2) if samples else None,
            "max_power_w": max((s["power_w"] for s in samples), default=None),
            "max_mem_mib": max((s["mem_mib"] for s in samples), default=None),
            "max_temp_c": max((s["temp_c"] for s in samples), default=None),
        },
    }
    outp = Path(args.out)
    outp.parent.mkdir(parents=True, exist_ok=True)
    outp.write_text(json.dumps(res, ensure_ascii=False, indent=2), encoding="utf-8")
    print(json.dumps(res, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
