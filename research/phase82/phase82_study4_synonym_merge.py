#!/usr/bin/env python3
"""Phase 8.2 — Study 4 open-phrase synonym consolidation (AI-assisted, exploratory only).
Input : STUDY4_OPEN_TOPICS_EXPANDED (990 rows; open_phrases '|' separated; 1,024 distinct phrases, 1,261 occurrences).
Method: batch-wise synonym grouping with BASE Qwen3.5-9B zero-shot (deterministic greedy), two rounds:
        round1 over phrases sorted by frequency, round2 over round1 canonical names to catch cross-batch synonyms.
        Validation: every input phrase assigned exactly once (missing -> singleton, duplicates -> first wins).
Output: canonical group mapping, merged theme frequency table, before/after stats."""
from __future__ import annotations

import argparse
import json
import re
import time
from collections import Counter, defaultdict
from pathlib import Path

import pandas as pd
import torch

MAX_CHUNK = 60


def generate(tok, model, prompts, bs, max_new, eos_ids, tag):
    pad = tok.pad_token_id
    out = []
    t0 = time.time()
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
            gen = model.generate(input_ids=ids, attention_mask=attn, max_new_tokens=max_new, do_sample=False, use_cache=True,
                                 pad_token_id=pad, eos_token_id=eos_ids)
        for j in range(len(chunk)):
            out.append(tok.decode(gen[j, mlen:], skip_special_tokens=True).strip())
        if start % (bs * 20) == 0 or start + bs >= len(prompts):
            print(f"{tag} {min(start+bs, len(prompts))}/{len(prompts)} elapsed={time.time()-t0:.1f}s", flush=True)
    return out


def merge_batch(phrases, raw, target):
    """Parse 'canonical: p1, p2' lines; return mapping phrase -> canonical for phrases in this batch."""
    mapping = {}
    for line in str(raw).replace("\r", "").split("\n"):
        line = line.strip()
        if not line:
            continue
        m = re.match(r"^[-*\d.、\s]*(.+?)\s*[:：]\s*(.+)$", line)
        if not m:
            continue
        canon = m.group(1).strip()
        parts = [x.strip() for x in re.split(r"[,，、|/;；]+", m.group(2)) if x.strip()]
        for p in parts:
            if p in target and p not in mapping and p not in mapping.values():
                mapping[p] = canon if canon else p
        if canon in target and canon not in mapping:
            mapping.setdefault(canon, canon)
    # every phrase not covered -> singleton
    for p in phrases:
        if p not in mapping:
            mapping[p] = p
    return mapping


def group_phrases(tok, model, counts: Counter, eos_ids, tag, bs=8):
    phrases = [p for p, _ in counts.most_common()]
    batches = [phrases[i:i + MAX_CHUNK] for i in range(0, len(phrases), MAX_CHUNK)]
    prompts = []
    for b in batches:
        numbered = "\n".join(f"{i+1}. {p}（出现{counts[p]}次）" for i, p in enumerate(b))
        prompts.append(
            "你是居民诉求开放主题整理助手。下面是一个批次内的开放短语（来自对居民留言的开放议题归纳，每个短语描述一个具体事项）。\n"
            "请把本批次中语义相同或近义、指同一具体事项的短语合并为一组，并为每组给出一个简洁规范的名称（优先取组内最常见或最准确的说法）。\n"
            "要求：1）只能合并本批次内列出的短语，不要添加新短语，不要改动只出现一次且没有近义的短语；2）每个短语必须且只能出现在一个组里；3）每组输出一行，格式：规范名称：短语1，短语2，短语3。\n"
            "只输出分组行，不要编号，不要解释，不要输出其他文字。\n"
            f"短语：\n{numbered}\n")
    outs = generate(tok, model, prompts, bs, 700, eos_ids, tag)
    global_map = {}
    for b, raw in zip(batches, outs):
        m = merge_batch(b, raw, set(b))
        for p, c in m.items():
            if p not in global_map:
                global_map[p] = c
    # validate: every phrase assigned; canonical must be a member or new label -> keep as label
    missing = [p for p in phrases if p not in global_map]
    for p in missing:
        global_map[p] = p
    return global_map


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--data", default="/root/autodl-tmp/rads/datasets/phase82/study4/STUDY4_OPEN_TOPICS_EXPANDED_V1.parquet")
    ap.add_argument("--out-dir", default="/root/autodl-tmp/rads/outputs/phase82/study4_synonym_merge_v1")
    ap.add_argument("--model-dir", default="/root/autodl-tmp/rads/models/Qwen3.5-9B")
    ap.add_argument("--batch-size", type=int, default=8)
    ap.add_argument("--rounds", type=int, default=2)
    args = ap.parse_args()
    t0 = time.time()
    from transformers import AutoTokenizer, AutoModelForImageTextToText
    df = pd.read_parquet(args.data)
    phrase_counts = Counter()
    for s in df["open_phrases"].fillna(""):
        for p in str(s).split("|"):
            p = p.strip()
            if p:
                phrase_counts[p] += 1
    distinct_before = len(phrase_counts)
    print(f"rows={len(df)} occurrences={sum(phrase_counts.values())} distinct={distinct_before}", flush=True)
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

    full_map = {p: p for p in phrase_counts}
    round_stats = []
    for r in range(args.rounds):
        cur_counts = Counter()
        for p, c in phrase_counts.items():
            cur_counts[full_map[p]] += c
        # only merge phrases that appear >=1; skip singletons that were unchanged? include all for consistency
        gmap = group_phrases(tok, model, cur_counts, eos_ids, f"round{r+1}", args.batch_size)
        changed = 0
        for p, c in cur_counts.items():
            newc = gmap.get(p, p)
            if newc != p:
                changed += 1
        # compose: original phrase -> round canonical -> next canonical
        inv = defaultdict(list)
        for p in cur_counts:
            inv[gmap.get(p, p)].append(p)
        new_full = {}
        for p in phrase_counts:
            c1 = full_map[p]
            new_full[p] = gmap.get(c1, c1)
        full_map = new_full
        n_after = len(set(full_map.values()))
        round_stats.append({"round": r + 1, "input_groups": len(cur_counts), "groups_merged": changed,
                            "output_groups": n_after, "elapsed_s": round(time.time() - t0, 1)})
        print(f"round{r+1}: input_groups={len(cur_counts)} merged={changed} output_groups={n_after}", flush=True)
        if changed == 0:
            break

    # map back to rows and build theme table
    theme_counts = Counter()
    theme_rows = []
    theme_l1 = defaultdict(Counter)
    for _, r in df.iterrows():
        themes = []
        for p in str(r["open_phrases"]).split("|"):
            p = p.strip()
            if p:
                themes.append(full_map.get(p, p))
        uniq = []
        for th in themes:
            if th not in uniq:
                uniq.append(th)
        theme_rows.append("|".join(uniq))
        for th in uniq:
            theme_counts[th] += 1
            theme_l1[th][str(r["pred_l1"])] += 1
    out = Path(args.out_dir); out.mkdir(parents=True, exist_ok=True)
    mapping_df = pd.DataFrame([{"open_phrase": p, "count": phrase_counts[p], "canonical_theme": full_map[p]} for p in phrase_counts])
    mapping_df.to_csv(out / "STUDY4_SYNONYM_MAPPING_V1.csv", index=False)
    theme_df = pd.DataFrame([{"canonical_theme": th, "count": c,
                              "top_pred_l1": json.dumps(theme_l1[th].most_common(3), ensure_ascii=False)} for th, c in theme_counts.most_common()])
    theme_df.to_csv(out / "STUDY4_OPEN_THEMES_MERGED_V1.csv", index=False)
    rows_df = df.drop(columns=["open_phrases"]).copy()
    rows_df["open_themes_merged"] = theme_rows
    rows_df.to_parquet(out / "STUDY4_OPEN_TOPICS_MERGED_V1.parquet", index=False)
    summary = {
        "schema": "rads-study4-synonym-merge-v1",
        "generated_at": time.strftime("%Y-%m-%dT%H:%M:%S%z"),
        "rows": int(len(df)),
        "occurrences": int(sum(phrase_counts.values())),
        "distinct_phrases_before": int(distinct_before),
        "canonical_themes_after": int(len(theme_counts)),
        "reduction": {"merged_away": int(distinct_before - len(theme_counts)),
                      "pct_reduction": round(100.0 * (distinct_before - len(theme_counts)) / max(1, distinct_before), 2)},
        "rounds": round_stats,
        "top_merged_themes": theme_df.head(25).to_dict(orient="records"),
        "method": "BASE Qwen3.5-9B zero-shot batch synonym grouping (greedy, 60 phrases/batch), two rounds; every phrase validated assigned exactly once; exploratory AI-assisted evidence, not formal taxonomy modification.",
        "label_source": "AI_REFERENCE_QWEN35_9B_ZERO_SHOT_BASE_EXPLORATORY",
        "elapsed_s": round(time.time() - t0, 1),
        "peak_alloc_gib": round(torch.cuda.max_memory_allocated() / 2**30, 3),
    }
    (out / "STUDY4_SYNONYM_MERGE_SUMMARY_V1.json").write_text(json.dumps(summary, ensure_ascii=False, indent=2), encoding="utf-8")
    print(json.dumps({"distinct_before": distinct_before, "after": len(theme_counts), "top3": theme_df.head(3).to_dict(orient="records")}, ensure_ascii=False))


if __name__ == "__main__":
    main()
