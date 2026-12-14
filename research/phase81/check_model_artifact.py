#!/usr/bin/env python3
"""Verify Qwen3.5-9B tokenizer/model artifact health before training or inference.
Catches the Phase 8.0 failure mode: tokenizer missing/UNK-degenerate causing constant predictions.
"""
from __future__ import annotations

import argparse
import hashlib
import json
import os
import time
from pathlib import Path

import torch

SYNTHETIC_TEXTS = [
    "小区物业长期不清理垃圾，楼道灯坏了半年没人修，请尽快处理。",
    "请问今年城乡居民医保的缴费截止时间是什么时候？",
    "公司拖欠我三个月工资，多次沟通无果，希望劳动监察部门介入。",
    "路口早高峰严重拥堵，建议延长绿灯通行时间并优化信号配时。",
    "我家附近工地夜间施工噪音很大，影响老人和孩子休息，请查处。",
    "咨询二手房不动产证办理需要哪些材料，星期六可以办理吗？",
    "农村宅基地边界纠纷，希望村委会和自然资源部门协调确权。",
    "学校课后服务收费政策不清楚，希望教育部门公开收费依据。",
    "公交车到站不停，司机服务态度不好，请公交公司核实处理。",
    "药店医保刷卡结算失败，工作人员推诿，请医保部门调查。",
    "城市公园健身器材损坏，要求尽快维修并加强日常管护。",
    "开发商延期交房一年以上，项目停工，业主请求保交楼专班介入。",
]


def sha256(path: Path):
    h = hashlib.sha256()
    with open(path, "rb") as f:
        for b in iter(lambda: f.read(1 << 20), b""):
            h.update(b)
    return h.hexdigest()


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--model-dir", default="/root/autodl-tmp/rads/models/Qwen3.5-9B")
    ap.add_argument("--out", default="/root/autodl-tmp/rads/outputs/phase81/TOKENIZER_CHECK.json")
    ap.add_argument("--smoke-forward", action="store_true")
    args = ap.parse_args()
    md = Path(args.model_dir)
    result = {"model_dir": str(md), "checked_at": time.strftime("%Y-%m-%d %H:%M:%S"), "checks": {}}
    manifest_p = md / "DOWNLOAD_MANIFEST.json"
    result["download_manifest_present"] = manifest_p.exists()
    if manifest_p.exists():
        man = json.load(open(manifest_p, encoding="utf-8"))
        result["hf_revision"] = man.get("hf_revision")
        result["verified_files"] = 0
        bad = []
        for name, info in man.get("files", {}).items():
            p = md / name
            if not p.exists() or p.stat().st_size != info["size"] or (info.get("sha256") and sha256(p) != info["sha256"]):
                bad.append(name)
            else:
                result["verified_files"] += 1
        result["bad_files"] = bad
    from transformers import AutoTokenizer, AutoConfig
    cfg = AutoConfig.from_pretrained(str(md), local_files_only=True)
    result["config_class"] = cfg.__class__.__name__
    result["model_type"] = getattr(cfg, "model_type", None)
    result["architectures"] = list(getattr(cfg, "architectures", []) or [])
    result["weight_files"] = sorted(p.name for p in md.glob("*.safetensors"))
    tok = AutoTokenizer.from_pretrained(str(md), local_files_only=True)
    result["tokenizer_class"] = tok.__class__.__name__
    result["vocab_size"] = tok.vocab_size
    result["len_tokenizer"] = len(tok)
    result["special_tokens"] = {k: tok.special_tokens_map.get(k) for k in ("bos_token", "eos_token", "unk_token", "pad_token")}
    result["unk_token_id"] = tok.unk_token_id
    result["eos_token_id"] = tok.eos_token_id
    result["pad_token_id"] = tok.pad_token_id
    result["chat_template_enable_thinking_supported"] = "enable_thinking" in (tok.chat_template or "")
    enc = []
    unk_total, tok_total, empty = 0, 0, 0
    first_ids, all_ids = [], []
    for t in SYNTHETIC_TEXTS:
        ids = tok(t, add_special_tokens=False)["input_ids"]
        toks = tok.convert_ids_to_tokens(ids)
        n_unk = sum(1 for i in ids if i == tok.unk_token_id) if tok.unk_token_id is not None else 0
        unk_total += n_unk
        tok_total += len(ids)
        if not ids:
            empty += 1
        first_ids.append(ids[0] if ids else None)
        all_ids.append(ids)
        enc.append({"chars": len(t), "n_tokens": len(ids), "n_unk": n_unk, "first_tokens": toks[:8],
                    "roundtrip_ok": tok.decode(ids, skip_special_tokens=True).replace(" ", "") == t.replace(" ", "")})
    distinct_sequences = len({tuple(x) for x in all_ids})
    result["checks"] = {
        "encode_nonempty": empty == 0,
        "no_unk_tokens": unk_total == 0,
        "unk_ratio": unk_total / max(1, tok_total),
        "distinct_encodings": distinct_sequences,
        "distinct_first_tokens": len(set(first_ids)),
        "not_constant_collapse": distinct_sequences >= len(SYNTHETIC_TEXTS) - 1 and len(set(first_ids)) >= 3,
        "roundtrip_all_ok": all(e["roundtrip_ok"] for e in enc),
    }
    result["examples"] = enc
    # chat template smoke
    try:
        prompt = tok.apply_chat_template([{"role": "user", "content": "你好，请回复“测试”。"}], tokenize=False,
                                         add_generation_prompt=True, enable_thinking=False)
        result["chat_template_prompt_ok"] = True
        result["chat_template_prompt_head"] = prompt[:160]
        result["chat_template_prompt_tail"] = prompt[-120:]
    except Exception as e:
        result["chat_template_prompt_ok"] = False
        result["chat_template_prompt_error"] = repr(e)

    if args.smoke_forward:
        from transformers import AutoModelForImageTextToText
        t0 = time.time()
        model = AutoModelForImageTextToText.from_pretrained(str(md), dtype=torch.bfloat16, attn_implementation="sdpa",
                                                             local_files_only=True, low_cpu_mem_usage=True)
        if hasattr(model, "set_use_kernels"):
            try:
                model.set_use_kernels(False)
            except Exception:
                pass
        model.to("cuda").eval()
        result["load_seconds"] = round(time.time() - t0, 2)
        result["load_cuda_alloc_gib"] = round(torch.cuda.memory_allocated() / 2**30, 3)
        outs = []
        with torch.no_grad():
            for t in SYNTHETIC_TEXTS[:3]:
                prompt = tok.apply_chat_template([{"role": "user", "content": f"请用一句话概括：{t}"}], tokenize=False,
                                                 add_generation_prompt=True, enable_thinking=False)
                ids = tok(prompt, return_tensors="pt", add_special_tokens=False).to("cuda")
                out = model(**ids)
                logits = out.logits[0, -1].float()
                gen = model.generate(**ids, max_new_tokens=12, do_sample=False)
                text = tok.decode(gen[0, ids["input_ids"].shape[1]:], skip_special_tokens=True)
                outs.append({"logits_finite": bool(torch.isfinite(logits).all()), "logits_std": float(logits.std()),
                             "top1_id": int(logits.argmax()), "generated": text})
        result["smoke_forward"] = {
            "all_finite": all(x["logits_finite"] for x in outs),
            "top1_distinct": len({x["top1_id"] for x in outs}),
            "samples": outs,
            "peak_alloc_gib": round(torch.cuda.max_memory_allocated() / 2**30, 3),
        }
        result["checks"]["forward_finite"] = result["smoke_forward"]["all_finite"]
        result["checks"]["forward_not_constant"] = result["smoke_forward"]["top1_distinct"] >= 2
    out = Path(args.out)
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(json.dumps(result, ensure_ascii=False, indent=2), encoding="utf-8")
    print(json.dumps({k: result[k] for k in ("checks", "tokenizer_class", "vocab_size", "unk_token_id", "chat_template_enable_thinking_supported", "download_manifest_present") if k in result}, ensure_ascii=False, indent=2))
    if "smoke_forward" in result:
        print(json.dumps(result["smoke_forward"], ensure_ascii=False, indent=2)[:1200])


if __name__ == "__main__":
    main()
