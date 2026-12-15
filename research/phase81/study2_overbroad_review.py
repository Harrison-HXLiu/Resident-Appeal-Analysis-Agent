#!/usr/bin/env python3
"""Study 2 supplement — AI-assisted internal-diversity review of overbroad L2 classes (full-100K predictions).
Base Qwen3.5-9B (no SFT adapter) induces one short sub-issue phrase per sampled message and judges whether
the sub-issue is inside the L2 definition. AI-assisted evidence, NOT human gold; no taxonomy change."""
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


def pick(df, n, prefix):
    if n <= 0 or len(df) == 0:
        return df.iloc[0:0]
    h = [hashlib.sha1((prefix + ":" + str(s)).encode()).hexdigest() for s in df["sample_id"]]
    return df.assign(_h=h).sort_values("_h").head(n).drop(columns=["_h"])


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--model-dir", default="/root/autodl-tmp/rads/models/Qwen3.5-9B")
    ap.add_argument("--taxonomy", default="/root/autodl-tmp/rads/datasets/phase81/taxonomy/TAXONOMY_V01.json")
    ap.add_argument("--shards-dir", default="/root/autodl-tmp/rads/outputs/phase81/full100k_v2_shards")
    ap.add_argument("--meta", default="/root/autodl-tmp/rads/datasets/phase81/empirical_sample_100k_v1.parquet")
    ap.add_argument("--out-dir", default="/root/autodl-tmp/rads/outputs/phase81/study2_overbroad_review")
    ap.add_argument("--classes", default="T092,T153,T068,T018,T063,T143,T146,T121")
    ap.add_argument("--per-class", type=int, default=40)
    ap.add_argument("--min-logprob", type=float, default=-0.02)
    ap.add_argument("--stratum", default="S80K_CITY_STRATIFIED")
    ap.add_argument("--batch-size", type=int, default=24)
    args = ap.parse_args()

    tax = json.load(open(args.taxonomy, encoding="utf-8"))
    l2_by = {x["l2_id"]: x for x in tax["l2"]}
    l1_name = {x["l1_id"]: x["l1_name"] for x in tax["l1"]}
    parts = []
    for i in range(10):
        pp = Path(args.shards_dir) / f"shard_{i:02d}.parquet"
        if pp.exists():
            parts.append(pd.read_parquet(pp, columns=["sample_id", "primary_l1", "primary_l2", "parse_ok", "legal_l2", "mean_logprob"]))
    pred = pd.concat(parts, ignore_index=True)
    meta = pd.read_parquet(args.meta, columns=["sample_id", "stratum", "city", "text"])
    df = pred.merge(meta, on="sample_id", how="left")
    df = df[df["parse_ok"] & df["legal_l2"] & df["primary_l2"].isin(l2_by)].copy()
    if args.stratum:
        df = df[df["stratum"] == args.stratum]
    df = df[df["mean_logprob"].astype(float) >= args.min_logprob]
    classes = [c.strip() for c in args.classes.split(",") if c.strip() in l2_by]
    subs = []
    for cid in classes:
        s = pick(df[df["primary_l2"] == cid], args.per_class, "obr:" + cid)
        if len(s):
            subs.append(s)
    sub = pd.concat(subs, ignore_index=True)
    print(f"sampled {len(sub)} rows over {len(classes)} classes", flush=True)

    from transformers import AutoTokenizer, AutoModelForImageTextToText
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
    pad = tok.pad_token_id
    bs = max(1, args.batch_size)

    prompts = []
    for _, r in sub.iterrows():
        l2 = l2_by[r["primary_l2"]]
        l1 = l2["l1_id"]
        prompts.append(
            "你是社会科学研究助手，正在检查一个主题标签内部是否包含多个不同子事项。\n"
            f"标签：{r['primary_l2']} {l2['l2_name']}（所属一级：{l1} {l1_name[l1]}）\n"
            f"标签定义：{str(l2.get('definition', ''))[:220]}\n"
            f"排除或转判范围：{str(l2.get('exclusion_or_transfer', ''))[:160]}\n"
            "请阅读居民留言：1）用1个类别级短语（不超过10字，不要写个案地名/人名/金额）概括它实际反映的具体子事项；"
            "2）判断该子事项是否属于上述标签定义范围。\n"
            "只输出一行：子事项: <短语> | 范围内: <是|否|部分> | 依据: <不超过20字>\n"
            f"留言：{str(r['text'])[:450]}\n")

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
            gen = model.generate(input_ids=ids, attention_mask=attn, max_new_tokens=40, do_sample=False, use_cache=True, pad_token_id=pad, eos_token_id=eos_ids)
        for j in range(len(chunk)):
            outs.append(tok.decode(gen[j, mlen:], skip_special_tokens=True).strip())
        if start % (bs * 4) == 0 or start + bs >= len(prompts):
            print(f"review {min(start + bs, len(prompts))}/{len(prompts)} elapsed={time.time() - t0:.1f}s", flush=True)

    recs = []
    for (_, r), raw in zip(sub.iterrows(), outs):
        t = str(raw).replace("\n", " ").strip()
        m = re.search(r"子事项\s*[:：]\s*([^|｜]+)", t)
        sc = re.search(r"范围内\s*[:：]\s*(是|否|部分)", t)
        rm = re.search(r"依据\s*[:：]\s*(.+)$", t)
        phrase = re.sub(r"\s+", "", m.group(1).strip(" 。.\"'“”")) if m else ""
        if len(phrase) > 16:
            phrase = phrase[:16]
        recs.append({
            "sample_id": r["sample_id"], "city": r["city"], "pred_l1": r["primary_l1"], "pred_l2": r["primary_l2"],
            "pred_l2_name": l2_by[r["primary_l2"]]["l2_name"], "mean_logprob": float(r["mean_logprob"]),
            "subissue": phrase, "scope": sc.group(1) if sc else None,
            "reason": (rm.group(1).strip()[:40] if rm else ""), "raw": t[:140],
            "parse_ok": bool(phrase), "text_excerpt": str(r["text"])[:140],
        })
    rdf = pd.DataFrame(recs)
    out = Path(args.out_dir)
    out.mkdir(parents=True, exist_ok=True)
    rdf.to_parquet(out / "STUDY2_OVERBROAD_REVIEW.parquet", index=False)

    classes_out = {}
    for cid in classes:
        g = rdf[rdf["pred_l2"] == cid]
        gv = g[g["parse_ok"]]
        n = len(g)
        cnt = collections.Counter(gv["subissue"].tolist())
        npar = len(gv)
        top = cnt.most_common(10)
        top1_share = (top[0][1] / npar) if npar and top else None
        top3_share = (sum(v for _, v in top[:3]) / npar) if npar and top else None
        ge3 = sum(1 for v in cnt.values() if v >= 3)
        scope_counts = {k: int(v) for k, v in gv["scope"].fillna("MISSING").value_counts().items()}
        if npar and len(cnt) >= 5 and top1_share is not None and top1_share < 0.25:
            signal = "POSSIBLE_INTERNAL_SUBTHEMES"
        elif npar and len(cnt) >= 4:
            signal = "MODERATE_DIVERSITY"
        else:
            signal = "COHESIVE_OR_NARROW"
        l2 = l2_by[cid]
        classes_out[cid] = {
            "l2_id": cid, "l2_name": l2["l2_name"], "l1_id": l2["l1_id"], "l1_name": l1_name[l2["l1_id"]],
            "n": int(n), "parsed": int(npar), "parse_ok_rate": float(npar / n) if n else None,
            "scope_counts": scope_counts, "in_scope_rate": float((gv["scope"].isin(["是", "部分"])).mean()) if npar else None,
            "out_of_scope_count": int((gv["scope"] == "否").sum()),
            "distinct_subissues": int(len(cnt)), "subissues_ge3": int(ge3), "top1_subissue_share": top1_share, "top3_subissue_share": top3_share,
            "top_subissues": [{"subissue": k, "count": v} for k, v in top],
            "out_of_scope_examples": gv[gv["scope"] == "否"][["subissue", "reason"]].head(6).to_dict("records"),
            "diversity_signal": signal,
        }
    summary = {
        "study": "Study 2 supplement — AI-assisted internal-diversity review of overbroad L2 classes (full-100K v2expand predictions)",
        "sample": {"n": int(len(rdf)), "per_class": args.per_class, "min_logprob": args.min_logprob, "stratum": args.stratum,
                   "classes": classes, "cities": int(rdf["city"].nunique())},
        "overall": {"parsed": int(rdf["parse_ok"].sum()), "parse_ok_rate": float(rdf["parse_ok"].mean()),
                    "scope_counts": {k: int(v) for k, v in rdf.loc[rdf["parse_ok"], "scope"].fillna("MISSING").value_counts().items()},
                    "distinct_subissues": int(rdf.loc[rdf["parse_ok"], "subissue"].nunique()) if rdf["parse_ok"].any() else 0},
        "classes": classes_out,
        "notes": [
            "Reviewer is base Qwen3.5-9B (no SFT adapter), zero-shot; it saw only L2 definition/exclusions, not other candidate labels; sampled S80K high-confidence (mean_logprob>=-0.02) rows per overbroad class; deterministic sha1 sampling.",
            "AI-assisted internal-diversity screening (sub-issue phrases NOT synonym-merged, no human gold); illustrates whether large classes contain multiple distinct sub-issues for human follow-up; NOT a taxonomy revision and NOT evidence for splitting.",
            "Overbroad flag rule was count>=max(15, 0.1% valid) and share_within_l1>=30% in S80K; 8 classes flagged by screening only.",
        ],
        "label_source": "AI_ASSISTED_QWEN35_9B_ZERO_SHOT_SUBISSUE_REVIEW_NOT_HUMAN_GOLD",
        "elapsed_s": round(time.time() - t0, 2), "peak_alloc_gib": round(torch.cuda.max_memory_allocated() / 2**30, 3),
    }
    (out / "STUDY2_OVERBROAD_REVIEW_V1.json").write_text(json.dumps(summary, ensure_ascii=False, indent=2), encoding="utf-8")
    print(json.dumps({k: summary[k] for k in ["sample", "overall", "elapsed_s", "peak_alloc_gib"]}, ensure_ascii=False)[:1200])
    for cid, c in classes_out.items():
        print(cid, c["l2_name"], "n", c["n"], "in_scope", c["in_scope_rate"], "distinct", c["distinct_subissues"], "top1", round(c["top1_subissue_share"] or 0, 2), c["diversity_signal"])


if __name__ == "__main__":
    main()
