#!/usr/bin/env python3
"""Study 3 (label overlap) dedicated AI-assisted annotation on a subset of Study 2 sample.
Asks for same-matter alternative L2 candidates within predicted L1 + multi-issue flag + reason.
Clearly AI-assisted zero-shot, not human gold; does NOT use Top2 probabilities or embeddings as overlap.
"""
from __future__ import annotations

import argparse
import collections
import json
import re
import time
from pathlib import Path

import numpy as np
import pandas as pd
import torch

ACTIVE81 = Path(__file__).resolve().parents[3]


def select_subset(df, l2_by, n_target=300, per_l1=16):
    rng = np.random.RandomState(20261216)
    parts = []
    for lid, g in df.groupby("pred_l1"):
        parts.append(g.sample(n=min(per_l1, len(g)), random_state=int(rng.randint(0, 2**31 - 1))))
    sub = pd.concat(parts, ignore_index=True)
    if len(sub) < n_target:
        rest = df[~df["sample_id"].isin(sub["sample_id"])]
        # prioritise lower mean_logprob for remaining slots
        rest = rest.sort_values("mean_logprob").head(n_target - len(sub))
        sub = pd.concat([sub, rest], ignore_index=True)
    elif len(sub) > n_target:
        sub = sub.head(n_target)
    return sub.reset_index(drop=True)


def build_prompt(row, l2_by, l1_l2, max_text=700):
    cand_lines = "\n".join(f"- {x['l2_id']} {x['l2_name']}：{x['definition']}" for x in l1_l2)
    text = str(row["text"])[:max_text]
    return (
        "你是居民政策诉求二级标签边界评估助手。给定留言及当前主要一级/二级标签，请判断同一具体事项是否还可以合理归入同一一级下的其他二级标签（分类歧义），并单独判断留言是否包含多个相互独立的诉求（多主题）。\n"
        f"当前主要一级：{row['pred_l1']} {row['pred_l1_name'] if 'pred_l1_name' in row else ''}；当前主要二级：{row['pred_l2']} {l2_by[row['pred_l2']]['l2_name']}\n"
        f"同属该一级的候选二级标签：\n{cand_lines}\n"
        "输出要求：只输出一行，不要解释：\n"
        "候选: Txxx, Txxx（至多2个，且必须是上面同属该一级的候选；若该事项明确只对应当前主要二级则写“无”） | 多主题: 是/否 | 歧义原因: 不超过25字\n"
        "注意：候选标签仅用于“同一具体事项”可合理归入多个定义的歧义判断，不要把同一留言里的其他独立诉求列为候选；多主题单独判断。不要因为模型不确定就虚构候选。\n"
        f"留言：{text}\n"
    )


def parse_overlap(raw, primary, allowed_ids):
    t = str(raw or "").replace("\n", " ").strip()
    m = re.search(r"候选\s*[:：]\s*([^|｜]+)", t)
    cands = []
    if m:
        for tid in re.findall(r"T\d{3}", m.group(1)):
            if tid in allowed_ids and tid != primary and tid not in cands and tid in allowed_ids:
                cands.append(tid)
    cands = cands[:2]
    mm = re.search(r"多主题\s*[:：]\s*(是|否|yes|no|true|false)", t, re.I)
    multi = None
    if mm:
        multi = mm.group(1).lower() in ("是", "yes", "true")
    mr = re.search(r"歧义原因\s*[:：]\s*(.+)$", t)
    reason = mr.group(1).strip()[:80] if mr else ""
    return {"alt_candidates": cands, "multi_issue": multi, "ambiguity_reason": reason, "parse_ok": bool(m and mm), "raw": t[:200]}


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--model-dir", default="/root/autodl-tmp/rads/models/Qwen3.5-9B")
    ap.add_argument("--taxonomy", default=str(ACTIVE81 / "02_taxonomy/TAXONOMY_V01.json"))
    ap.add_argument("--pred", required=True)
    ap.add_argument("--meta", required=True)
    ap.add_argument("--out-dir", default=str(ACTIVE81 / "07_empirical/study3_v1"))
    ap.add_argument("--n-target", type=int, default=300)
    ap.add_argument("--batch-size", type=int, default=16)
    ap.add_argument("--max-new-tokens", type=int, default=64)
    args = ap.parse_args()
    from transformers import AutoTokenizer, AutoModelForImageTextToText
    tax = json.load(open(args.taxonomy, encoding="utf-8"))
    l2_by = {x["l2_id"]: x for x in tax["l2"]}
    by_l1 = collections.defaultdict(list)
    for x in tax["l2"]:
        by_l1[x["l1_id"]].append(x)
    p = pd.read_parquet(args.pred); m = pd.read_parquet(args.meta)
    df = p.merge(m, on="sample_id", how="left")
    df = df[df["legal_l2"] & df["primary_l2"].isin(l2_by)].copy()
    df["pred_l1"] = df["primary_l1"]; df["pred_l2"] = df["primary_l2"]
    df["pred_l1_name"] = df["pred_l1"].map({x["l1_id"]: x["l1_name"] for x in tax["l1"]})
    sub = select_subset(df, l2_by, args.n_target)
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
    pad = tok.pad_token_id; bs = max(1, args.batch_size); t0 = time.time(); recs = []
    for start in range(0, len(sub), bs):
        chunk = sub.iloc[start:start + bs]
        prompts = []
        for _, row in chunk.iterrows():
            user = build_prompt(row, l2_by, by_l1[row["pred_l1"]])
            try:
                pr = tok.apply_chat_template([{"role": "user", "content": user}], tokenize=False, add_generation_prompt=True, enable_thinking=False)
            except TypeError:
                pr = tok.apply_chat_template([{"role": "user", "content": user}], tokenize=False, add_generation_prompt=True)
            prompts.append(tok(pr, add_special_tokens=False)["input_ids"])
        mlen = max(len(x) for x in prompts)
        ids = torch.tensor([[pad] * (mlen - len(x)) + x for x in prompts], dtype=torch.long, device="cuda")
        attn = torch.tensor([[0] * (mlen - len(x)) + [1] * len(x) for x in prompts], dtype=torch.long, device="cuda")
        with torch.no_grad():
            gen = model.generate(input_ids=ids, attention_mask=attn, max_new_tokens=args.max_new_tokens, do_sample=False,
                                 use_cache=True, pad_token_id=pad, eos_token_id=eos_ids)
        for j, (_, row) in enumerate(chunk.iterrows()):
            raw = tok.decode(gen[j, mlen:], skip_special_tokens=True).strip()
            allowed = {x["l2_id"] for x in by_l1[row["pred_l1"]]}
            r = parse_overlap(raw, row["pred_l2"], allowed)
            recs.append({"sample_id": row["sample_id"], "city": row["city"], "pred_l1": row["pred_l1"], "pred_l2": row["pred_l2"],
                         "alt_candidates": "|".join(r["alt_candidates"]), "n_alt_candidates": len(r["alt_candidates"]),
                         "multi_issue": r["multi_issue"], "ambiguity_reason": r["ambiguity_reason"], "parse_ok": r["parse_ok"],
                         "raw_output": r["raw"], "has_secondary_pred": len(row["secondary_l2"]) > 0 if isinstance(row["secondary_l2"], (list, tuple, np.ndarray)) else False,
                         "secondary_pred": "|".join(row["secondary_l2"]) if isinstance(row["secondary_l2"], (list, tuple, np.ndarray)) else "",
                         "label_source": "AI_ASSISTED_QWEN35_9B_ZERO_SHOT_NOT_HUMAN_GOLD"})
        if start % (bs * 5) == 0 or start + bs >= len(sub):
            print(f"overlap {min(start+bs, len(sub))}/{len(sub)} elapsed={time.time()-t0:.1f}s", flush=True)
    out = Path(args.out_dir); out.mkdir(parents=True, exist_ok=True)
    rec_df = pd.DataFrame(recs); rec_df.to_parquet(out / "STUDY3_OVERLAP_ANNOTATIONS.parquet", index=False)
    # build overlap pairs within L1 (primary <-> alt candidates)
    pair_count = collections.Counter(); prim_count = collections.Counter()
    for r in recs:
        prim_count[(r["pred_l1"], r["pred_l2"])] += 1
        for alt in [x for x in r["alt_candidates"].split("|") if x]:
            a, b = sorted([r["pred_l2"], alt])
            pair_count[(r["pred_l1"], a, b)] += 1
    pairs = []
    for (lid, a, b), c in sorted(pair_count.items(), key=lambda kv: -kv[1]):
        denom = prim_count[(lid, a)] + prim_count[(lid, b)]
        pairs.append({"l1_id": lid, "l1_name": by_l1[lid][0].get("l1_name", "") if False else next(x["l1_name"] for x in tax["l1"] if x["l1_id"] == lid),
                      "l2_a": a, "l2_a_name": l2_by[a]["l2_name"], "l2_b": b, "l2_b_name": l2_by[b]["l2_name"],
                      "co_occurrence_count": c, "denominator_primary_count_in_subset": denom,
                      "rate_among_primary_rows": (c / denom) if denom else None})
    pd.DataFrame(pairs).to_csv(out / "STUDY3_WITHIN_L1_OVERLAP_PAIRS.csv", index=False, encoding="utf-8-sig") if pairs else pd.DataFrame(columns=["l1_id", "l2_a", "l2_b", "co_occurrence_count"]).to_csv(out / "STUDY3_WITHIN_L1_OVERLAP_PAIRS.csv", index=False, encoding="utf-8-sig")
    # cross-L1 multi-issue from secondary predictions (separate from same-matter overlap)
    cross = collections.Counter()
    for r in recs:
        for s in [x for x in r["secondary_pred"].split("|") if x]:
            if s in l2_by and l2_by[s]["l1_id"] != r["pred_l1"]:
                cross[tuple(sorted([r["pred_l1"], l2_by[s]["l1_id"]]))] += 1
    pd.DataFrame([{"l1_a": k[0], "l1_b": k[1], "multi_issue_row_count": v} for k, v in sorted(cross.items(), key=lambda kv: -kv[1])]).to_csv(out / "STUDY3_MULTI_ISSUE_CROSS_L1.csv", index=False, encoding="utf-8-sig")
    summary = {
        "study": "Study 3 (label overlap) — dedicated AI-assisted zero-shot subset annotation",
        "n": len(recs), "cities": int(sub["city"].nunique()), "parse_ok_rate": float(rec_df["parse_ok"].mean()) if len(rec_df) else None,
        "rows_with_alt_candidates": int((rec_df["n_alt_candidates"] > 0).sum()), "alt_candidate_rate": float((rec_df["n_alt_candidates"] > 0).mean()) if len(rec_df) else None,
        "multi_issue_yes": int((rec_df["multi_issue"] == True).sum()), "multi_issue_yes_rate": float((rec_df["multi_issue"] == True).mean()) if len(rec_df) else None,
        "multi_issue_unknown": int(rec_df["multi_issue"].isna().sum()),
        "within_l1_pairs": len(pairs), "top_within_l1_pairs": pairs[:15],
        "cross_l1_multi_issue_combos": len(cross), "top_cross_l1_combos": [{"l1_a": k[0], "l1_b": k[1], "count": v} for k, v in sorted(cross.items(), key=lambda kv: -kv[1])[:10]],
        "method_notes": [
            "候选限定在预测主要一级内部；同一事项的合理替代标签单独判断，不使用 Top2 概率或 Embedding 相似度替代重叠性。",
            "多主题为独立附加判断，跨一级组合来自 secondary_pred，与同事项歧义分开统计。",
            "AI 辅助零样本标注，非人工金标；仅覆盖按 L1 分层抽样的子集（每 L1 最多 16 条，低置信补足至目标）；未覆盖全部 158 类。",
        ],
        "label_source": "AI_ASSISTED_QWEN35_9B_ZERO_SHOT_NOT_HUMAN_GOLD",
        "elapsed_s": round(time.time() - t0, 2), "peak_alloc_gib": round(torch.cuda.max_memory_allocated() / 2**30, 3),
    }
    (out / "STUDY3_OVERLAP_V1.json").write_text(json.dumps(summary, ensure_ascii=False, indent=2), encoding="utf-8")
    print(json.dumps({k: summary[k] for k in ["n", "parse_ok_rate", "rows_with_alt_candidates", "alt_candidate_rate", "multi_issue_yes", "multi_issue_yes_rate", "within_l1_pairs", "elapsed_s", "peak_alloc_gib"]}, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
