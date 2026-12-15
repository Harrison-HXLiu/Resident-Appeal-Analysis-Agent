#!/usr/bin/env python3
"""Study 1 supplement — AI-assisted independent semantic triage of full-100K predictions.
Base Qwen3.5-9B (no SFT adapter) reviews a deterministic sample of v2expand predictions and assigns one
triage category. Clearly AI-assisted research evidence, NOT human gold; no taxonomy revision.
"""
from __future__ import annotations

import argparse
import collections
import hashlib
import json
import re
import time
from pathlib import Path

import numpy as np
import pandas as pd
import torch

ACTIVE81 = Path(__file__).resolve().parents[3]
CATS = ["NORMAL_MATCH", "L2_UNCOVERED", "BOUNDARY_AMBIGUOUS", "MULTI_TOPIC", "INSUFFICIENT_INFO", "WRONG_OR_OTHER"]


def pick(df, n, prefix):
    if n <= 0 or len(df) == 0:
        return df.iloc[0:0]
    h = [hashlib.sha1((prefix + ":" + str(s)).encode()).hexdigest() for s in df["sample_id"]]
    return df.assign(_h=h).sort_values("_h").head(n).drop(columns=["_h"])


def parse_review(raw):
    t = str(raw).replace("\n", " ").strip()
    m = re.search(r"判定\s*[:：]\s*([A-Z][A-Z0-9_]+)", t)
    cat = m.group(1) if (m and m.group(1) in CATS) else "INVALID"
    ifm = re.search(r"一级正确\s*[:：]\s*(是|否)", t)
    altm = re.search(r"其他合理二级\s*[:：]\s*([^|｜]+)", t)
    alts = re.findall(r"T\d{3}", altm.group(1))[:3] if altm else []
    reasm = re.search(r"说明\s*[:：]\s*(.+)$", t)
    return cat, ((ifm.group(1) == "是") if ifm else None), ",".join(alts), (reasm.group(1).strip()[:50] if reasm else "")


def write_outputs(rdf, out, args, elapsed_s, peak_gib):
    out.mkdir(parents=True, exist_ok=True)
    rdf.to_parquet(out / "STUDY1_TRIAGE_REVIEW_V1.parquet", index=False)
    valid = rdf[rdf["triage_category"] != "INVALID"]
    by_cat = valid["triage_category"].value_counts().to_dict()
    by_band = {b: {str(k): int(v) for k, v in g["triage_category"].value_counts().items()} for b, g in valid.groupby("conf_band")}
    l1_ok = rdf["l1_correct"].dropna()
    unc = valid[valid["triage_category"] == "L2_UNCOVERED"]
    summary = {
        "study": "Study 1 supplement — AI-assisted independent semantic triage of v2expand full-100K predictions (base Qwen3.5-9B reviewer, no adapter)",
        "sample": {"n": len(rdf), "design": f"low(< -0.05)={args.n_low}, mid(-0.05..-0.02)={args.n_mid}, high(>= -0.02)={args.n_high}, plus secondary={args.n_secondary}; deterministic sha1 sampling; NOT population-proportional",
                   "cities": int(rdf["city"].nunique()), "strata": rdf["stratum"].value_counts().to_dict()},
        "parse_ok_rate": float((rdf["triage_category"] != "INVALID").mean()),
        "triage_counts": by_cat,
        "triage_rates_among_parsed": {k: v / max(1, len(valid)) for k, v in by_cat.items()},
        "by_conf_band": by_band,
        "l1_correct_rate_among_reviewed": float(l1_ok.mean()) if len(l1_ok) else None,
        "l1_correct_count": int(l1_ok.sum()), "l1_judged": int(len(l1_ok)),
        "l1_wrong_total": int((rdf["l1_correct"] == False).sum()),
        "uncovered_breakdown": {
            "n": int(len(unc)), "with_alt_existing_l2": int((unc["alt_l2"].fillna("") != "").sum()) if len(unc) else 0,
            "without_alt": int((unc["alt_l2"].fillna("") == "").sum()) if len(unc) else 0,
            "l1_correct_rate_among_uncovered": float(unc["l1_correct"].mean()) if len(unc) and unc["l1_correct"].notna().any() else None,
            "note": "with_alt_existing_l2 suggests the reviewer found a sibling L2 that fits better (wrong prediction or untrained label); without_alt suggests no sibling fits (uncovered / wrong L1). Needs human validation.",
        },
        "non_normal_examples": valid[valid["triage_category"] != "NORMAL_MATCH"][["sample_id", "conf_band", "pred_l2", "pred_l2_name", "triage_category", "alt_l2", "reason"]].head(30).to_dict("records"),
        "notes": ["Reviewer is the base Qwen3.5-9B model (no SFT adapter), zero-shot; it also sees the predicted label, so this is AI-assisted triage, NOT independent human gold and NOT a formal taxonomy revision.",
                  "Sampling over-represents low-confidence rows by design; rates are descriptive of the triage sample, not unbiased population estimates.",
                  "Intended for Study 1 coverage discussion: closed-set constrained output cannot itself reveal uncovered / ambiguous / insufficient-information cases; this review provides indicative triage categories for human follow-up.",
                  "Reviewer sees predicted label (anchoring possible); L2_UNCOVERED should be validated by human review before any taxonomy decision."],
        "label_source": "AI_ASSISTED_QWEN35_9B_ZERO_SHOT_TRIAGE_NOT_HUMAN_GOLD",
        "elapsed_s": round(elapsed_s, 2), "peak_alloc_gib": round(peak_gib, 3),
    }
    (out / "STUDY1_TRIAGE_REVIEW_V1.json").write_text(json.dumps(summary, ensure_ascii=False, indent=2), encoding="utf-8")
    return summary


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--model-dir", default="/root/autodl-tmp/rads/models/Qwen3.5-9B")
    ap.add_argument("--taxonomy", default="/root/autodl-tmp/rads/datasets/phase81/taxonomy/TAXONOMY_V01.json")
    ap.add_argument("--shards-dir", default="/root/autodl-tmp/rads/outputs/phase81/full100k_v2_shards")
    ap.add_argument("--meta", default="/root/autodl-tmp/rads/datasets/phase81/empirical_sample_100k_v1.parquet")
    ap.add_argument("--out-dir", default="/root/autodl-tmp/rads/outputs/phase81/study1_review_v1")
    ap.add_argument("--n-low", type=int, default=400)
    ap.add_argument("--n-mid", type=int, default=200)
    ap.add_argument("--n-high", type=int, default=300)
    ap.add_argument("--n-secondary", type=int, default=100)
    ap.add_argument("--batch-size", type=int, default=24)
    ap.add_argument("--reparse-from", default="", help="reparse an existing parquet's raw column without running the model")
    ap.add_argument("--reparse-elapsed", type=float, default=0.0)
    ap.add_argument("--reparse-peak", type=float, default=0.0)
    args = ap.parse_args()

    if args.reparse_from:
        rdf = pd.read_parquet(args.reparse_from)
        parsed = [parse_review(t) for t in rdf["raw"]]
        rdf["triage_category"] = [p[0] for p in parsed]
        rdf["l1_correct"] = [p[1] for p in parsed]
        rdf["alt_l2"] = [p[2] for p in parsed]
        rdf["reason"] = [p[3] for p in parsed]
        summary = write_outputs(rdf, Path(args.out_dir), args, args.reparse_elapsed, args.reparse_peak)
        print(json.dumps({k: summary[k] for k in ["parse_ok_rate", "triage_counts", "l1_correct_rate_among_reviewed"]}, ensure_ascii=False))
        return

    tax = json.load(open(args.taxonomy, encoding="utf-8"))
    l1_name = {x["l1_id"]: x["l1_name"] for x in tax["l1"]}
    l2_by = {x["l2_id"]: x for x in tax["l2"]}
    children = collections.defaultdict(list)
    for x in tax["l2"]:
        children[x["l1_id"]].append(f"{x['l2_id']} {x['l2_name']}")

    parts = []
    for i in range(10):
        pp = Path(args.shards_dir) / f"shard_{i:02d}.parquet"
        if pp.exists():
            parts.append(pd.read_parquet(pp, columns=["sample_id", "primary_l1", "primary_l2", "secondary_l2", "parse_ok", "legal_l2", "mean_logprob"]))
    pred = pd.concat(parts, ignore_index=True)
    meta = pd.read_parquet(args.meta, columns=["sample_id", "stratum", "city", "text"])
    df = pred.merge(meta, on="sample_id", how="left")
    df = df[df["parse_ok"] & df["legal_l2"] & df["primary_l2"].isin(l2_by)].copy()
    lp = df["mean_logprob"].astype(float)
    df["has_sec"] = df["secondary_l2"].map(lambda x: len(x) > 0 if isinstance(x, (list, tuple, np.ndarray)) else False)
    df["conf_band"] = np.where(lp < -0.05, "low_lt_-0.05", np.where(lp < -0.02, "mid_-0.05_to_-0.02", "high_ge_-0.02"))

    seen = set()
    picks = []
    for band, n, pref in [("low_lt_-0.05", args.n_low, "s1r-low"), ("mid_-0.05_to_-0.02", args.n_mid, "s1r-mid"), ("high_ge_-0.02", args.n_high, "s1r-high")]:
        s = pick(df[(df["conf_band"] == band) & (~df["sample_id"].isin(seen))], n, pref)
        seen.update(s["sample_id"]); picks.append(s)
    s = pick(df[(df["has_sec"]) & (~df["sample_id"].isin(seen))], args.n_secondary, "s1r-sec")
    seen.update(s["sample_id"]); picks.append(s)
    sub = pd.concat(picks, ignore_index=True)

    tok_mod = __import__("transformers")
    AutoTokenizer, AutoModelForImageTextToText = tok_mod.AutoTokenizer, tok_mod.AutoModelForImageTextToText
    tok = AutoTokenizer.from_pretrained(args.model_dir, local_files_only=True)
    if tok.pad_token_id is None:
        tok.pad_token = tok.eos_token
    tok.padding_side = "left"
    eos_ids = [tok.eos_token_id]
    im = tok.convert_tokens_to_ids("<|im_end|>")
    if im is not None and im not in eos_ids:
        eos_ids.append(im)
    model = AutoModelForImageTextToText.from_pretrained(args.model_dir, dtype=torch.bfloat16, attn_implementation="sdpa",
                                                        local_files_only=True, low_cpu_mem_usage=True)
    if hasattr(model, "set_use_kernels"):
        try:
            model.set_use_kernels(False)
        except Exception:
            pass
    model.to("cuda").eval()
    pad = tok.pad_token_id; bs = max(1, args.batch_size)

    prompts = []
    for _, r in sub.iterrows():
        l1 = r["primary_l1"]; l2 = r["primary_l2"]
        sibs = "；".join(children[l1])
        sec = "、".join(l2_by[x]["l2_name"] for x in (r["secondary_l2"] if isinstance(r["secondary_l2"], (list, tuple, np.ndarray)) else [])) or "无"
        prompts.append(
            "你是社会科学研究助手，正在复核一条居民留言的主题分类结果。请只依据留言内容与所给候选标签判断，不要臆测个案细节。\n"
            f"留言：{str(r['text'])[:520]}\n"
            f"待复核的分类：一级={l1} {l1_name[l1]}；主要二级={l2} {l2_by[l2]['l2_name']}；次要议题={sec}\n"
            f"该一级下的二级标签：{sibs}\n"
            "请判断：1）主要二级是否恰当；2）若不够恰当，最属于哪类情形：\n"
            "NORMAL_MATCH=主要二级与留言主要事项正常匹配；L2_UNCOVERED=一级领域明确，但该一级下现有二级均未覆盖该事项；"
            "BOUNDARY_AMBIGUOUS=两个及以上二级都接近、边界难分；MULTI_TOPIC=留言包含多个相互独立的诉求；"
            "INSUFFICIENT_INFO=信息过少/过于模糊，无法确定主题；WRONG_OR_OTHER=一级本身选错或其他情形。\n"
            "只输出一行：判定: <上述英文类别之一> | 一级正确: <是|否> | 其他合理二级: <Txxx或两个以,分隔或 无> | 说明: <不超过25字>\n")

    t0 = time.time()
    outs = []
    for start in range(0, len(prompts), bs):
        chunk = prompts[start:start + bs]
        ids_l = []
        for user in chunk:
            try:
                pr = tok.apply_chat_template([{"role": "user", "content": user}], tokenize=False, add_generation_prompt=True, enable_thinking=False)
            except TypeError:
                pr = tok.apply_chat_template([{"role": "user", "content": user}], tokenize=False, add_generation_prompt=True)
            ids_l.append(tok(pr, add_special_tokens=False)["input_ids"])
        mlen = max(len(x) for x in ids_l)
        ids = torch.tensor([[pad] * (mlen - len(x)) + x for x in ids_l], dtype=torch.long, device="cuda")
        attn = torch.tensor([[0] * (mlen - len(x)) + [1] * len(x) for x in ids_l], dtype=torch.long, device="cuda")
        with torch.no_grad():
            gen = model.generate(input_ids=ids, attention_mask=attn, max_new_tokens=48, do_sample=False, use_cache=True, pad_token_id=pad, eos_token_id=eos_ids)
        for j in range(len(chunk)):
            outs.append(tok.decode(gen[j, mlen:], skip_special_tokens=True).strip())
        if start % (bs * 10) == 0 or start + bs >= len(prompts):
            print(f"review {min(start+bs, len(prompts))}/{len(prompts)} elapsed={time.time()-t0:.1f}s", flush=True)

    recs = []
    for (_, r), raw in zip(sub.iterrows(), outs):
        t = str(raw).replace("\n", " ").strip()
        cat, l1ok, alt_s, reason = parse_review(t)
        recs.append({
            "sample_id": r["sample_id"], "stratum": r["stratum"], "city": r["city"], "conf_band": r["conf_band"],
            "mean_logprob": float(r["mean_logprob"]), "pred_l1": r["primary_l1"], "pred_l2": r["primary_l2"],
            "pred_l1_name": l1_name[r["primary_l1"]], "pred_l2_name": l2_by[r["primary_l2"]]["l2_name"],
            "has_secondary": bool(r["has_sec"]),
            "triage_category": cat, "l1_correct": l1ok,
            "alt_l2": alt_s, "reason": reason, "raw": t[:160],
            "text_excerpt": str(r["text"])[:160],
        })
    rdf = pd.DataFrame(recs)
    elapsed = time.time() - t0
    peak = torch.cuda.max_memory_allocated() / 2**30
    summary = write_outputs(rdf, Path(args.out_dir), args, elapsed, peak)
    print(json.dumps({k: summary[k] for k in ["sample", "parse_ok_rate", "triage_counts", "l1_correct_rate_among_reviewed", "elapsed_s", "peak_alloc_gib"]}, ensure_ascii=False)[:1500])


if __name__ == "__main__":
    main()
