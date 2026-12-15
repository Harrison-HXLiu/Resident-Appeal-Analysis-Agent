#!/usr/bin/env python3
"""Study 4 expansion — open-ended topic discovery on 990 S80K rows (45 cities x 22) from full-100K v2expand predictions.
Same two-stage AI-assisted zero-shot path as study4_open_topics_v2.py (category-level Stage A WITHOUT taxonomy names;
Stage B maps induced phrases to V0.1 L2 labels or NEW). AI-assisted research evidence, NOT human gold."""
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


def pick_sample(df, per_city=22):
    idx = []
    for city, g in df.groupby("city"):
        h = [hashlib.sha1(("open:" + str(s)).encode()).hexdigest() for s in g["sample_id"]]
        sub = g.assign(_h=h).sort_values("_h").head(per_city)
        idx += sub.index.tolist()
    return df.loc[sorted(idx)].reset_index(drop=True)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--model-dir", default="/root/autodl-tmp/rads/models/Qwen3.5-9B")
    ap.add_argument("--taxonomy", default="/root/autodl-tmp/rads/datasets/phase81/taxonomy/TAXONOMY_V01.json")
    ap.add_argument("--shards-dir", default="/root/autodl-tmp/rads/outputs/phase81/full100k_v2_shards")
    ap.add_argument("--meta", default="/root/autodl-tmp/rads/datasets/phase81/empirical_sample_100k_v1.parquet")
    ap.add_argument("--out-dir", default="/root/autodl-tmp/rads/outputs/phase81/study4_expanded_100k")
    ap.add_argument("--stratum", default="S80K_CITY_STRATIFIED")
    ap.add_argument("--per-city", type=int, default=22)
    ap.add_argument("--batch-size", type=int, default=24)
    args = ap.parse_args()
    from transformers import AutoTokenizer, AutoModelForImageTextToText
    tax = json.load(open(args.taxonomy, encoding="utf-8"))
    l2s = tax["l2"]; l2_by = {x["l2_id"]: x for x in l2s}
    parts = []
    for i in range(10):
        pp = Path(args.shards_dir) / f"shard_{i:02d}.parquet"
        if pp.exists():
            parts.append(pd.read_parquet(pp, columns=["sample_id", "primary_l1", "primary_l2", "parse_ok", "legal_l2"]))
    pred = pd.concat(parts, ignore_index=True)
    meta = pd.read_parquet(args.meta, columns=["sample_id", "stratum", "city", "text"])
    df = pred.merge(meta, on="sample_id", how="left")
    df = df[df["parse_ok"] & df["legal_l2"] & df["primary_l2"].isin(l2_by)].copy()
    if args.stratum:
        df = df[df["stratum"] == args.stratum]
    sub = pick_sample(df, args.per_city)
    print(f"sampled {len(sub)} rows, cities={sub['city'].nunique()}", flush=True)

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

    def generate(prompts, max_new, tag):
        outs = []
        t1 = time.time()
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
                gen = model.generate(input_ids=ids, attention_mask=attn, max_new_tokens=max_new, do_sample=False, use_cache=True, pad_token_id=pad, eos_token_id=eos_ids)
            for j in range(len(chunk)):
                outs.append(tok.decode(gen[j, mlen:], skip_special_tokens=True).strip())
            if start % (bs * 8) == 0 or start + bs >= len(prompts):
                print(f"{tag} {min(start + bs, len(prompts))}/{len(prompts)} elapsed={time.time() - t1:.1f}s", flush=True)
        return outs

    t0 = time.time()
    prompts_a = []
    for _, r in sub.iterrows():
        prompts_a.append(
            "你是社会科学研究助手，正在做开放式议题编码。不要使用任何预设主题标签体系、编号或先验分类。\n"
            "请阅读居民留言，忽略具体人名、地名、小区名、道路名、金额等个案细节，提炼这则留言涉及的可跨案例复用的议题类别（类别级名称，例如“无照经营”“停车收费”“欠薪讨薪”，而不是“某路某号增设照明”这类个案摘要）。\n"
            "请给出1—2个类别（每个不超过10字），并用一句依据说明。\n"
            "只输出一行：议题类别: 类别1; 类别2 | 依据: 不超过20字\n"
            f"留言：{str(r['text'])[:650]}\n")
    outs_a = generate(prompts_a, 56, "stageA")
    recs = []
    for (_, r), raw in zip(sub.iterrows(), outs_a):
        t = str(raw).replace("\n", " ").strip()
        mth = re.search(r"议题类别\s*[:：]\s*([^|｜]+)", t)
        phrases = []
        if mth:
            for ph in re.split(r"[;；,，、]", mth.group(1)):
                ph = ph.strip(" 。.\"'“”")
                if 1 <= len(ph) <= 16 and ph not in phrases and "依据" not in ph and "留言" not in ph:
                    phrases.append(ph)
        phrases = phrases[:2]
        mreason = re.search(r"依据\s*[:：]\s*(.+)$", t)
        recs.append({"sample_id": r["sample_id"], "city": r["city"], "pred_l1": r["primary_l1"], "pred_l2": r["primary_l2"],
                     "open_phrases": "|".join(phrases), "open_phrases_list": phrases,
                     "open_reason": (mreason.group(1).strip()[:80] if mreason else ""), "stage_a_raw": t[:180],
                     "stage_a_parse_ok": bool(phrases)})

    compact = "；".join(f"{x['l2_id']} {x['l1_name']}/{x['l2_name']}" for x in l2s)
    prompts_b = []
    for rec in recs:
        if not rec["open_phrases_list"]:
            prompts_b.append(None); continue
        prompts_b.append(
            "你是标签映射助手。下面是从居民留言中开放式归纳出的议题短语（未使用现有标签）。请将其映射到下列 V0.1 二级标签中最接近的一个；若现有体系没有合适项，输出 NEW。\n"
            f"V0.1 二级标签清单（共158类）：{compact}\n"
            f"留言摘录（前160字）：{str(sub.loc[sub['sample_id'] == rec['sample_id'], 'text'].iloc[0])[:160]}\n"
            f"开放议题短语：{'; '.join(rec['open_phrases_list'])}\n"
            "只输出一项：Txxx（来自清单）或 NEW，不要解释。\n")
    valid_idx = [i for i, x in enumerate(prompts_b) if x is not None]
    outs_b = generate([prompts_b[i] for i in valid_idx], 12, "stageB") if valid_idx else []
    bmap = {i: raw for i, raw in zip(valid_idx, outs_b)}
    for i, rec in enumerate(recs):
        raw = bmap.get(i, "")
        t = raw.strip()
        mm = re.search(r"(T\d{3})", t)
        if "NEW" in t.upper() and not mm:
            rec["mapped_status"] = "NEW"; rec["mapped_l2"] = None
        elif mm and mm.group(1) in l2_by:
            rec["mapped_status"] = "MAPPED"; rec["mapped_l2"] = mm.group(1)
        elif not rec["open_phrases_list"]:
            rec["mapped_status"] = "NO_OPEN_PHRASE"; rec["mapped_l2"] = None
        else:
            rec["mapped_status"] = "INVALID"; rec["mapped_l2"] = None
        rec["stage_b_raw"] = t[:60]
    out = Path(args.out_dir); out.mkdir(parents=True, exist_ok=True)
    rdf = pd.DataFrame(recs)
    rdf.drop(columns=["open_phrases_list"]).to_parquet(out / "STUDY4_OPEN_TOPICS.parquet", index=False)
    theme_counts = collections.Counter()
    theme_domains = collections.defaultdict(collections.Counter)
    for r in recs:
        for ph in r["open_phrases_list"]:
            key = ph.replace(" ", "")
            theme_counts[key] += 1
            theme_domains[key][r["pred_l1"]] += 1
    top_themes = [{"open_theme": k, "count": v, "top_pred_l1": theme_domains[k].most_common(2)} for k, v in theme_counts.most_common(40)]
    pd.DataFrame(top_themes).to_csv(out / "STUDY4_OPEN_THEMES.csv", index=False, encoding="utf-8-sig")
    p2 = pd.DataFrame(recs)
    mapped = p2[p2["mapped_status"] == "MAPPED"]
    new_rows = p2[p2["mapped_status"] == "NEW"]
    summary = {
        "study": "Study 4 expansion (open-ended topic discovery, category-level prompt, S80K 45 cities x 22 = 990 rows) — independent AI-assisted zero-shot path",
        "sample": {"n": int(len(recs)), "cities": int(sub["city"].nunique()), "per_city": args.per_city, "stratum": args.stratum, "note": "S80K-only expansion of the 225-row study4_v2m sample; same prompt, same deterministic 'open:' sha1 sampling (first 22 per city include the original first-5 selection)."},
        "stage_a": {"parse_ok_rate": float(rdf["stage_a_parse_ok"].mean()) if len(rdf) else None,
                    "total_phrases": int(sum(len(x) for x in rdf["open_phrases"].fillna("").str.split("|") if x != [""])) if len(rdf) else 0,
                    "distinct_themes": len(theme_counts), "themes_ge3": int(sum(1 for v in theme_counts.values() if v >= 3)),
                    "themes_ge5": int(sum(1 for v in theme_counts.values() if v >= 5)), "top_themes": top_themes[:25]},
        "stage_b": {"mapped_to_v01": int(len(mapped)), "new": int(len(new_rows)),
                    "mapped_rate_among_parsed": float(len(mapped) / max(1, len(mapped) + len(new_rows))),
                    "mapped_top_l2": mapped["mapped_l2"].value_counts().head(15).to_dict() if len(mapped) else {},
                    "new_theme_phrase_top": collections.Counter(new_rows["open_phrases"].tolist()).most_common(15) if len(new_rows) else []},
        "notes": ["Stage A did NOT provide existing taxonomy names/definitions to the induction prompt; Stage B only maps induced phrases to V0.1 labels or NEW.",
                  "Same prompt and sampling rule as study4_v2m (225 rows = first 5 per city); this 990-row expansion is a superset sample for more stable theme frequencies, not a replacement of the original denominator.",
                  "AI 辅助零样本开放归纳，非人工金标；主题短语未合并同义词，distinct_themes 仅作初筛，正式映射/合并需人工语义复核。历史 252 聚类 / 93,637 向量保持归档未重跑。"],
        "label_source": "AI_ASSISTED_QWEN35_9B_ZERO_SHOT_NOT_HUMAN_GOLD",
        "elapsed_s": round(time.time() - t0, 2), "peak_alloc_gib": round(torch.cuda.max_memory_allocated() / 2**30, 3),
    }
    (out / "STUDY4_OPEN_TOPICS_EXPANDED_V1.json").write_text(json.dumps(summary, ensure_ascii=False, indent=2), encoding="utf-8")
    print(json.dumps({k: summary[k] for k in ["sample", "elapsed_s", "peak_alloc_gib"]}, ensure_ascii=False))
    print(json.dumps(summary["stage_a"], ensure_ascii=False)[:700]); print(json.dumps(summary["stage_b"], ensure_ascii=False)[:700])


if __name__ == "__main__":
    main()
