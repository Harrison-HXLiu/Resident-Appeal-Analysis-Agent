#!/usr/bin/env python3
"""Evaluate Qwen3.5-9B (+optional LoRA adapter) on V0.1 teacher-inherit validation split.
Greedy non-thinking decoding; reports parse/legal rates, L1/L2 accuracy, macro-F1 and secondary metrics.
"""
from __future__ import annotations

import argparse
import hashlib
import json
import re
import time
from pathlib import Path

import pandas as pd
import torch


def split_val(df, seed, val_ratio=0.1):
    val = []
    for l2, grp in df.groupby("v01_primary_l2"):
        idx = list(grp.index)
        idx.sort(key=lambda i: hashlib.sha1(f"{seed}:{df.at[i, 'sample_id']}".encode()).hexdigest())
        if len(idx) >= 4:
            val += idx[:max(1, round(len(idx) * val_ratio))]
    return sorted(val)


def build_prompt(row, tax, tokenizer, max_len, max_text_chars):
    l1_list = "；".join(f"{x['l1_id']} {x['l1_name']}" for x in tax["l1"])
    text = str(row["text"])
    cur = max_text_chars
    limits = [cur]
    while cur > 20:
        cur = int(cur * 0.72); limits.append(cur)
    limits += [10, 5]
    for lim in limits:
        user = (
            "你是居民政策诉求分类助手。请阅读留言，从固定18个一级领域及158个二级事项中给出主要标签与独立次要议题。\n"
            f"一级领域：{l1_list}\n"
            "输出格式（仅一行）：主标签: Lxx|Txxx|二级名称；次标签: Txxx|二级名称, Txxx|二级名称（无则写“无”）\n"
            "判定规则：主要二级必须归属主要一级；无法确定二级时二级写“无”；次要议题须为独立议题，不得重复主标签，可跨一级；不要输出解释。\n"
            f"留言：{text[:lim]}"
        )
        try:
            p = tokenizer.apply_chat_template([{"role": "user", "content": user}], tokenize=False,
                                              add_generation_prompt=True, enable_thinking=False)
        except TypeError:
            p = tokenizer.apply_chat_template([{"role": "user", "content": user}], tokenize=False, add_generation_prompt=True)
        ids = tokenizer(p, add_special_tokens=False)["input_ids"]
        if len(ids) <= max_len - 48:
            return ids
    return ids[:max_len - 48]


def parse_output(text, l2_by_id):
    t = text.strip().replace(" ", "")
    m = re.search(r"主标签[:：](L\d{2})\|(T\d{3})\|([^；;]+)", t)
    out = {"raw": text.strip(), "primary_l1": None, "primary_l2": None, "primary_name": None,
           "legal_l2": False, "parse_ok": False, "secondary_l2": [], "secondary_parse_ok": True}
    if not m:
        # allow L1-only secondary format
        m1 = re.search(r"主标签[:：](L\d{2})\|无", t)
        if m1:
            out.update(primary_l1=m1.group(1), parse_ok=True)
        return out
    l1, l2, name = m.group(1), m.group(2), m.group(3)
    out.update(primary_l1=l1, primary_l2=l2, primary_name=name, parse_ok=True)
    out["legal_l2"] = l2 in l2_by_id and l2_by_id[l2]["l1_id"] == l1
    rest = t[m.end():]
    ms = re.search(r"次标签[:：](.*)$", rest)
    if ms:
        sec_txt = ms.group(1).strip().rstrip("。")
        if sec_txt and sec_txt != "无":
            ids = re.findall(r"(T\d{3})\|[^,，;；]+", sec_txt)
            if not ids and not re.fullmatch(r"(无|无。)", sec_txt):
                out["secondary_parse_ok"] = False
            out["secondary_l2"] = [x for x in dict.fromkeys(ids) if x in l2_by_id and x != l2]
    return out


def macro_f1(gold, pred, labels):
    per = {}
    for lab in labels:
        tp = sum(1 for g, p in zip(gold, pred) if g == lab and p == lab)
        fp = sum(1 for g, p in zip(gold, pred) if g != lab and p == lab)
        fn = sum(1 for g, p in zip(gold, pred) if g == lab and p != lab)
        pr = tp / (tp + fp) if tp + fp else 0.0
        rc = tp / (tp + fn) if tp + fn else 0.0
        f1 = 2 * pr * rc / (pr + rc) if pr + rc else 0.0
        per[lab] = {"support": tp + fn, "precision": pr, "recall": rc, "f1": f1}
    present = [lab for lab in labels if per[lab]["support"] > 0]
    return (sum(per[l]["f1"] for l in present) / len(present) if present else 0.0), per


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--model-dir", default="/root/autodl-tmp/rads/models/Qwen3.5-9B")
    ap.add_argument("--adapter-dir", default="")
    ap.add_argument("--data", default="/root/autodl-tmp/rads/datasets/phase81/teacher_v01_inherit_train.parquet")
    ap.add_argument("--taxonomy", default="/root/autodl-tmp/rads/datasets/phase81/taxonomy/TAXONOMY_V01.json")
    ap.add_argument("--out", required=True)
    ap.add_argument("--tag", default="eval")
    ap.add_argument("--seed", type=int, default=20261214)
    ap.add_argument("--val-ratio", type=float, default=0.1)
    ap.add_argument("--max-len", type=int, default=768)
    ap.add_argument("--max-text-chars", type=int, default=900)
    ap.add_argument("--max-new-tokens", type=int, default=40)
    ap.add_argument("--batch-size", type=int, default=8)
    ap.add_argument("--constrained", action="store_true")
    ap.add_argument("--use-all", action="store_true", help="evaluate all rows (e.g., external holdout) instead of 10% val split")
    ap.add_argument("--limit", type=int, default=0)
    args = ap.parse_args()
    from transformers import AutoTokenizer, AutoModelForImageTextToText, LogitsProcessorList
    from peft import PeftModel
    from constrained_decode import LabelGrammarLogitsProcessor

    tax = json.load(open(args.taxonomy, encoding="utf-8"))
    l2_by_id = {x["l2_id"]: x for x in tax["l2"]}
    df = pd.read_parquet(args.data).reset_index(drop=True)
    val_idx = split_val(df, args.seed, args.val_ratio)
    if args.use_all:
        val_idx = list(range(len(df)))
    if args.limit:
        val_idx = val_idx[:args.limit]
    sub = df.loc[val_idx].reset_index(drop=True)
    tokenizer = AutoTokenizer.from_pretrained(args.model_dir, local_files_only=True)
    if tokenizer.pad_token_id is None:
        tokenizer.pad_token = tokenizer.eos_token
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
    eos_ids = [tokenizer.eos_token_id]
    im_end = tokenizer.convert_tokens_to_ids("<|im_end|>")
    if im_end is not None and im_end not in eos_ids:
        eos_ids.append(im_end)
    tokenizer.padding_side = "left"
    t0 = time.time()
    preds, new_tokens = [], 0
    bs = max(1, args.batch_size)
    for start in range(0, len(sub), bs):
        chunk = sub.iloc[start:start + bs]
        prompts = [build_prompt(row, tax, tokenizer, args.max_len, args.max_text_chars) for _, row in chunk.iterrows()]
        mlen = max(len(p) for p in prompts)
        pad = tokenizer.pad_token_id
        ids = [[pad] * (mlen - len(p)) + p for p in prompts]
        attn = [[0] * (mlen - len(p)) + [1] * len(p) for p in prompts]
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
            is_eos = torch.isin(tok_t, eos_t)
            alive = alive & ~is_eos
        for j, (_, row) in enumerate(chunk.iterrows()):
            out_ids = gen_part[j]
            text = tokenizer.decode(out_ids, skip_special_tokens=True)
            new_tokens += int(len(out_ids))
            p = parse_output(text, l2_by_id)
            p["sample_id"] = row["sample_id"]
            p["gold_l1"] = row["v01_primary_l1"]
            p["gold_l2"] = row["v01_primary_l2"]
            ngen = float(seq_n[j].item())
            p["seq_logprob"] = float(seq_lp[j].item())
            p["mean_logprob"] = float(seq_lp[j].item() / ngen) if ngen > 0 else None
            p["n_gen_tokens_scored"] = int(ngen)
            preds.append(p)
        if start % (bs * 10) == 0 or start + bs >= len(sub):
            print(f"eval {min(start + bs, len(sub))}/{len(sub)} elapsed={time.time()-t0:.1f}s", flush=True)
    elapsed = time.time() - t0
    gold_l1 = [p["gold_l1"] for p in preds]
    gold_l2 = [p["gold_l2"] for p in preds]
    pred_l1 = [p["primary_l1"] if p["primary_l1"] in {x["l1_id"] for x in tax["l1"]} else None for p in preds]
    pred_l2 = [p["primary_l2"] if p["legal_l2"] else None for p in preds]
    n = len(preds)
    l1_acc = sum(g == p for g, p in zip(gold_l1, pred_l1)) / n
    l2_acc = sum(g == p for g, p in zip(gold_l2, pred_l2)) / n
    l1_mf1, l1_per = macro_f1(gold_l1, pred_l1, [x["l1_id"] for x in tax["l1"]])
    l2_mf1, l2_per = macro_f1(gold_l2, pred_l2, [x["l2_id"] for x in tax["l2"]])
    # secondary microlabel metrics
    tp = fp = fn = 0
    gold_sec_nonempty = 0
    for p, (_, row) in zip(preds, sub.iterrows()):
        g = set(s for s in str(row.get("secondary_l2_ids", "") or "").split("|") if s)
        pr = set(p["secondary_l2"])
        if g:
            gold_sec_nonempty += 1
        tp += len(g & pr); fp += len(pr - g); fn += len(g - pr)
    sec_pr = tp / (tp + fp) if tp + fp else 0.0
    sec_rc = tp / (tp + fn) if tp + fn else 0.0
    sec_f1 = 2 * sec_pr * sec_rc / (sec_pr + sec_rc) if sec_pr + sec_rc else 0.0
    legal_rate = sum(p["legal_l2"] for p in preds) / n
    # confidence calibration / abstention curves using mean token log-probability
    conf_rows = []
    for p in preds:
        if p.get("mean_logprob") is None:
            continue
        conf_rows.append((float(p["mean_logprob"]), bool(p["legal_l2"] and p["primary_l2"] == p["gold_l2"]), bool(p["primary_l1"] == p["gold_l1"])))
    thresholds = [-0.01, -0.02, -0.05, -0.1, -0.2, -0.5, -1.0]
    thresh_stats = []
    for thr in thresholds:
        acc = [r for r in conf_rows if r[0] >= thr]
        thresh_stats.append({"threshold_mean_logprob": thr, "accepted_n": len(acc), "coverage": len(acc) / max(1, len(conf_rows)),
                             "l2_accuracy_accepted": sum(r[1] for r in acc) / len(acc) if acc else None,
                             "l1_accuracy_accepted": sum(r[2] for r in acc) / len(acc) if acc else None})
    ordered = sorted(conf_rows, key=lambda r: r[0])
    quantile_curves = []
    for frac in (0.0, 0.1, 0.2, 0.3, 0.4, 0.5):
        k = int(round(len(ordered) * frac))
        acc = ordered[k:]
        quantile_curves.append({"reject_lowest_fraction": frac, "rejected_n": k, "accepted_n": len(acc), "coverage": len(acc) / max(1, len(ordered)),
                                "l2_accuracy_accepted": sum(r[1] for r in acc) / len(acc) if acc else None,
                                "l1_accuracy_accepted": sum(r[2] for r in acc) / len(acc) if acc else None})
    bins = []
    nb = 5
    for b in range(nb):
        lo = int(len(ordered) * b / nb); hi = int(len(ordered) * (b + 1) / nb)
        seg = ordered[lo:hi]
        if seg:
            bins.append({"bin": b + 1, "n": len(seg), "mean_logprob_min": seg[0][0], "mean_logprob_max": seg[-1][0],
                         "l2_accuracy": sum(r[1] for r in seg) / len(seg), "l1_accuracy": sum(r[2] for r in seg) / len(seg)})
    confidence = {
        "basis": "mean token log-probability of generated label sequence (incl. constrained grammar when enabled); descriptive research candidate, not a formal administrative threshold",
        "n_scored": len(conf_rows), "threshold_curves": thresh_stats, "reject_lowest_quantile_curves": quantile_curves,
        "quintile_bins_by_confidence": bins,
    }
    result = {
        "tag": args.tag, "adapter_dir": args.adapter_dir or None, "n": n, "constrained": bool(args.constrained),
        "confidence_calibration": confidence,
        "parse_rate": sum(p["parse_ok"] for p in preds) / n,
        "legal_l2_rate": legal_rate,
        "l1_accuracy": l1_acc, "l2_accuracy": l2_acc,
        "l1_macro_f1": l1_mf1, "l2_macro_f1": l2_mf1,
        "l1_present_classes": sum(v["support"] > 0 for v in l1_per.values()),
        "l2_present_classes": sum(v["support"] > 0 for v in l2_per.values()),
        "secondary_precision": sec_pr, "secondary_recall": sec_rc, "secondary_f1": sec_f1,
        "secondary_gold_nonempty": gold_sec_nonempty,
        "elapsed_s": elapsed, "examples_per_s": n / max(elapsed, 1e-6), "output_tokens_per_s": new_tokens / max(elapsed, 1e-6),
        "mean_new_tokens": new_tokens / n, "peak_alloc_gib": torch.cuda.max_memory_allocated() / 2**30,
        "per_l1": l1_per, "per_l2": l2_per,
        "eval_data_sha256": hashlib.sha256(open(args.data, "rb").read()).hexdigest(),
    }
    outp = Path(args.out)
    outp.parent.mkdir(parents=True, exist_ok=True)
    outp.write_text(json.dumps(result, ensure_ascii=False, indent=2), encoding="utf-8")
    pd.DataFrame([{k: v for k, v in p.items() if k not in ("per_l1",)} for p in preds]).to_parquet(outp.with_suffix(".pred.parquet"), index=False)
    print(json.dumps({k: result[k] for k in ("n", "parse_rate", "legal_l2_rate", "l1_accuracy", "l2_accuracy", "l1_macro_f1", "l2_macro_f1", "secondary_f1", "elapsed_s", "examples_per_s", "output_tokens_per_s", "peak_alloc_gib")}, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
