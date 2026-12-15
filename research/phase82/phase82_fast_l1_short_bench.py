#!/usr/bin/env python3
"""Phase 8.2 — fast L1 route test: short prompt + constrained L1-code generation with the v2expand adapter.
Evaluates L1 accuracy on the clean AI-reference holdout533 (v2expand was NOT trained on it) and measures real throughput
on 3,000 empirical rows (speed only). Compares against the full structured SFT route (6.63/s e2e, L1 .8405 on holdout533)."""
from __future__ import annotations

import argparse
import collections
import json
import re
import threading
import time
from pathlib import Path

import pandas as pd
import torch
from transformers import LogitsProcessor, LogitsProcessorList


class GpuSampler(threading.Thread):
    def __init__(self):
        super().__init__(daemon=True)
        self.stop_evt = threading.Event()
        self.samples = []

    def run(self):
        import subprocess
        while not self.stop_evt.is_set():
            try:
                out = subprocess.check_output(["nvidia-smi", "--query-gpu=utilization.gpu,memory.used,power.draw,temperature.gpu",
                                               "--format=csv,noheader,nounits"], text=True, timeout=5).strip().splitlines()[0]
                p = [float(x.strip()) for x in out.split(",")]
                self.samples.append({"util": p[0], "mem": p[1], "power": p[2], "temp": p[3]})
            except Exception:
                pass
            self.stop_evt.wait(0.5)

    def stop(self):
        self.stop_evt.set(); self.join(timeout=5); return self.samples


class CodeTrieProcessor(LogitsProcessor):
    """Restrict generation to one of a fixed set of short code strings (e.g. L01..L18) then EOS."""
    def __init__(self, code_token_ids: dict, eos_ids: list, prompt_lens: torch.Tensor):
        # trie node: dict token -> node; terminal flagged by None key "__end__"
        self.root = {}
        for code, ids in code_token_ids.items():
            node = self.root
            for t in ids:
                node = node.setdefault(int(t), {})
            node["__end__"] = code
        self.eos_ids = set(int(x) for x in eos_ids)
        self.prompt_lens = prompt_lens

    def _walk(self, seq):
        node = self.root
        for t in seq:
            if t in node:
                node = node[t]
            else:
                return None
        return node

    def __call__(self, input_ids: torch.Tensor, scores: torch.Tensor) -> torch.Tensor:
        mask = torch.full_like(scores, float("-inf"))
        B = input_ids.shape[0]
        for i in range(B):
            pl = int(self.prompt_lens[i].item())
            gen = input_ids[i, pl:].tolist()
            node = self._walk(gen)
            if node is None:
                # invalid state fallback: allow eos
                for e in self.eos_ids:
                    mask[i, e] = scores[i, e]
                continue
            if "__end__" in node:
                for e in self.eos_ids:
                    mask[i, e] = scores[i, e]
                continue
            for k, v in node.items():
                if k == "__end__":
                    continue
                mask[i, int(k)] = scores[i, int(k)]
            # if no continuation, allow eos
            if not torch.isfinite(mask[i]).any():
                for e in self.eos_ids:
                    mask[i, e] = scores[i, e]
        return mask


def make_prompt(text, l1_line, max_chars):
    user = ("你是居民政策诉求分类助手。请阅读留言，判断其核心诉求属于哪一个一级领域，只输出一级领域编号（例如 L05），不要输出其他内容。\n"
            f"一级领域：{l1_line}\n"
            f"留言：{text[:max_chars]}")
    return user


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--model-dir", default="/root/autodl-tmp/rads/models/Qwen3.5-9B")
    ap.add_argument("--adapter-dir", default="/root/autodl-tmp/rads/checkpoints/phase81/v2_expand_r16/latest")
    ap.add_argument("--taxonomy", default="/root/autodl-tmp/rads/datasets/phase81/taxonomy/TAXONOMY_V01.json")
    ap.add_argument("--holdout-input", default="/root/autodl-tmp/rads/datasets/phase82/freeze_dev_holdout585_input.parquet")
    ap.add_argument("--holdout-pred", default="/root/autodl-tmp/rads/datasets/phase82/EVAL_v2expand_holdout533_constrained.pred.parquet")
    ap.add_argument("--speed-data", default="/root/autodl-tmp/rads/datasets/phase81/empirical_sample_100k_v1.parquet")
    ap.add_argument("--speed-limit", type=int, default=3000)
    ap.add_argument("--out-dir", default="/root/autodl-tmp/rads/outputs/phase82/fast_l1_short")
    ap.add_argument("--batch-size", type=int, default=64)
    ap.add_argument("--max-len", type=int, default=512)
    ap.add_argument("--max-chars", type=int, default=650)
    ap.add_argument("--max-new-tokens", type=int, default=8)
    args = ap.parse_args()
    from transformers import AutoTokenizer, AutoModelForImageTextToText
    from peft import PeftModel
    tax = json.load(open(args.taxonomy, encoding="utf-8"))
    l1s = tax["l1"]
    l1_line = "；".join(f"{x['l1_id']} {x['l1_name']}" for x in l1s)
    codes = [x["l1_id"] for x in l1s]
    tok = AutoTokenizer.from_pretrained(args.model_dir, local_files_only=True)
    if tok.pad_token_id is None:
        tok.pad_token = tok.eos_token
    tok.padding_side = "left"
    eos_ids = [tok.eos_token_id]
    im = tok.convert_tokens_to_ids("<|im_end|>")
    if im is not None and im not in eos_ids:
        eos_ids.append(im)
    code_ids = {c: tok(c, add_special_tokens=False)["input_ids"] for c in codes}
    print("code tokenizations:", code_ids, flush=True)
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
    pad = tok.pad_token_id

    def encode_prompts(texts):
        ids_l = []
        for t in texts:
            user = make_prompt(t, l1_line, args.max_chars)
            try:
                pr = tok.apply_chat_template([{"role": "user", "content": user}], tokenize=False, add_generation_prompt=True, enable_thinking=False)
            except TypeError:
                pr = tok.apply_chat_template([{"role": "user", "content": user}], tokenize=False, add_generation_prompt=True)
            ids = tok(pr, add_special_tokens=False)["input_ids"]
            ids = ids[-(args.max_len - args.max_new_tokens):]
            ids_l.append(ids)
        return ids_l

    def run_batch(ids_l, bs):
        outs = []
        n_new = 0
        for start in range(0, len(ids_l), bs):
            chunk = ids_l[start:start + bs]
            mlen = max(len(x) for x in chunk)
            ids = torch.tensor([[pad] * (mlen - len(x)) + x for x in chunk], dtype=torch.long, device="cuda")
            attn = torch.tensor([[0] * (mlen - len(x)) + [1] * len(x) for x in chunk], dtype=torch.long, device="cuda")
            plens = torch.tensor([mlen] * len(chunk), dtype=torch.long, device="cuda")
            lps = LogitsProcessorList([CodeTrieProcessor(code_ids, eos_ids, plens)])
            with torch.no_grad():
                gen = model.generate(input_ids=ids, attention_mask=attn, max_new_tokens=args.max_new_tokens, do_sample=False,
                                     use_cache=True, pad_token_id=pad, eos_token_id=eos_ids, logits_processor=lps)
            part = gen[:, mlen:]
            for j in range(len(chunk)):
                raw = tok.decode(part[j], skip_special_tokens=True).strip()
                m = re.search(r"(L\d{2})", raw)
                outs.append((m.group(1) if m and m.group(1) in set(codes) else None, raw[:20], int(part.shape[1])))
                n_new += int(part.shape[1])
            if start % (bs * 10) == 0 or start + bs >= len(ids_l):
                print(f"  fastL1 {min(start+bs,len(ids_l))}/{len(ids_l)}", flush=True)
        return outs, n_new

    out_dir = Path(args.out_dir); out_dir.mkdir(parents=True, exist_ok=True)
    t0 = time.time()
    # ---- accuracy on holdout533 ----
    hid = pd.read_parquet(args.holdout_input, columns=["sample_id", "text", "city"])
    hpred = pd.read_parquet(args.holdout_pred, columns=["sample_id", "gold_l1"])
    hd = hpred.merge(hid, on="sample_id", how="inner")
    ids_h = encode_prompts(hd["text"].tolist())
    t1 = time.time()
    outs_h, nnew_h = run_batch(ids_h, args.batch_size)
    acc_t = time.time() - t1
    ok = [o[0] == g for o, g in zip(outs_h, hd["gold_l1"])]
    per_l1 = {}
    for lid in codes:
        idx = [i for i, g in enumerate(hd["gold_l1"]) if g == lid]
        if idx:
            per_l1[lid] = {"support": len(idx), "recall": sum(1 for i in idx if ok[i]) / len(idx)}
    acc = {"n": len(hd), "parse_rate": sum(1 for o in outs_h if o[0]) / len(hd), "l1_accuracy": sum(ok) / len(hd),
           "elapsed_s": round(acc_t, 2), "samples_per_s": round(len(hd) / max(acc_t, 1e-6), 3), "mean_new_tokens": round(nnew_h / len(hd), 2),
           "per_l1": per_l1, "label_source": "AI_REFERENCE_HOLDOUT533_NOT_HUMAN_GOLD (v2expand NOT trained on holdout)"}
    # ---- speed on real empirical rows ----
    sp = pd.read_parquet(args.speed_data, columns=["sample_id", "text"]).head(args.speed_limit)
    ids_s = encode_prompts(sp["text"].astype(str).tolist())
    torch.cuda.reset_peak_memory_stats()
    sampler = GpuSampler(); sampler.start()
    t2 = time.time()
    outs_s, nnew_s = run_batch(ids_s, args.batch_size)
    gen_t = time.time() - t2
    samples = sampler.stop()
    speed = {"n": len(sp), "batch_size": args.batch_size, "max_len": args.max_len, "max_new_tokens": args.max_new_tokens,
             "generation_s": round(gen_t, 2), "samples_per_s_generation": round(len(sp) / max(gen_t, 1e-6), 3),
             "output_tokens_per_s": round(nnew_s / max(gen_t, 1e-6), 1), "mean_new_tokens": round(nnew_s / len(sp), 2),
             "parse_rate": sum(1 for o in outs_s if o[0]) / len(sp),
             "peak_alloc_gib": round(torch.cuda.max_memory_allocated() / 2**30, 3), "peak_reserved_gib": round(torch.cuda.max_memory_reserved() / 2**30, 3),
             "gpu_sampling": {"samples": len(samples), "mean_util_pct": round(sum(s["util"] for s in samples) / len(samples), 2) if samples else None,
                              "mean_power_w": round(sum(s["power"] for s in samples) / len(samples), 2) if samples else None,
                              "max_temp_c": max((s["temp"] for s in samples), default=None), "max_mem_mib": max((s["mem"] for s in samples), default=None)}}
    pred_df = pd.DataFrame({"sample_id": hd["sample_id"], "gold_l1": hd["gold_l1"], "pred_l1": [o[0] for o in outs_h], "raw": [o[1] for o in outs_h]})
    pred_df.to_parquet(out_dir / "FAST_L1_short_holdout533.pred.parquet", index=False)
    summary = {"route": "fast_l1_short_prompt_constrained_code_v2expand", "adapter_dir": args.adapter_dir,
               "prompt_style": "short: 18 L1 ids+names, only L1 code requested; constrained trie over L01..L18 then EOS",
               "accuracy_holdout533": acc, "speed_3000_empirical": speed,
               "comparison": {"full_structured_sft_100k_e2e_ex_s": 6.63, "full_structured_sft_holdout533_l1": 0.8405, "full_structured_sft_holdout533_l2": 0.6867},
               "elapsed_total_s": round(time.time() - t0, 1),
               "note": "Speed test rows are from the empirical 100K sample (used in studies/training); only throughput measured there. Accuracy measured on holdout533 AI reference (not human gold)."}
    (out_dir / "FAST_L1_SHORT_BENCH_V1.json").write_text(json.dumps(summary, ensure_ascii=False, indent=2), encoding="utf-8")
    print(json.dumps({"acc": {k: acc[k] for k in ["n", "parse_rate", "l1_accuracy", "samples_per_s", "mean_new_tokens"]}, "speed": speed}, ensure_ascii=False)[:1400])


if __name__ == "__main__":
    main()
