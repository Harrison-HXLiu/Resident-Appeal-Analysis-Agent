#!/usr/bin/env python3
"""Phase 8.2 — blind two-stage AI reference annotation with BASE Qwen3.5-9B (no adapter, no model predictions shown).
Modes:
  freeze   : Stage1 L1 (18 domains + child names) -> Stage2 L2 among predicted L1 children or NONE -> Stage3 secondary (0-2 independent issues or 无)
  missing26: Stage1 L1 -> Stage2 L2 among predicted L1 children or NONE; used to confirm positive examples for the 26 unsupported classes.
Explicitly AI reference, NOT human gold. Freeze-eval annotations are never used for training/tuning."""
from __future__ import annotations

import argparse
import collections
import json
import re
import time
from pathlib import Path

import pandas as pd
import torch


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
            gen = model.generate(input_ids=ids, attention_mask=attn, max_new_tokens=max_new, do_sample=False, use_cache=True, pad_token_id=pad, eos_token_id=eos_ids)
        for j in range(len(chunk)):
            out.append(tok.decode(gen[j, mlen:], skip_special_tokens=True).strip())
        if start % (bs * 20) == 0 or start + bs >= len(prompts):
            print(f"{tag} {min(start+bs, len(prompts))}/{len(prompts)} elapsed={time.time()-t0:.1f}s", flush=True)
    return out


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--mode", choices=["freeze", "missing26"], required=True)
    ap.add_argument("--model-dir", default="/root/autodl-tmp/rads/models/Qwen3.5-9B")
    ap.add_argument("--taxonomy", default="/root/autodl-tmp/rads/datasets/phase81/taxonomy/TAXONOMY_V01.json")
    ap.add_argument("--data", required=True)
    ap.add_argument("--out-dir", required=True)
    ap.add_argument("--batch-size", type=int, default=32)
    ap.add_argument("--max-chars", type=int, default=650)
    args = ap.parse_args()
    from transformers import AutoTokenizer, AutoModelForImageTextToText
    tax = json.load(open(args.taxonomy, encoding="utf-8"))
    l1s = tax["l1"]; l2s = tax["l2"]; l2_by = {x["l2_id"]: x for x in l2s}
    l1_name = {x["l1_id"]: x["l1_name"] for x in l1s}
    children = collections.defaultdict(list)
    for x in l2s:
        children[x["l1_id"]].append(x)
    l1_list = "\n".join(f"- {x['l1_id']} {x['l1_name']}：{'、'.join(c['l2_name'] for c in children[x['l1_id']])}" for x in l1s)
    compact_l2 = "；".join(f"{x['l2_id']} {x['l1_name']}/{x['l2_name']}" for x in l2s)
    df = pd.read_parquet(args.data).reset_index(drop=True)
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
    t0 = time.time()
    # Stage 1: L1
    p1 = []
    for _, r in df.iterrows():
        p1.append("你是居民政策诉求分类助手。请阅读留言，从以下 18 个一级领域中选择最符合的一个（按居民希望解决的具体事项判断）。\n"
                  f"一级领域（括号内为所属二级事项名称）：\n{l1_list}\n"
                  "只输出一行：Lxx|一级名称\n"
                  f"留言：{str(r['text'])[:args.max_chars]}\n")
    out1 = generate(tok, model, p1, args.batch_size, 12, eos_ids, "stage1_L1")
    l1_parsed, l2_prompts, l2_idx = [], [], []
    for i, (_, r), raw in zip(range(len(df)), df.iterrows(), out1):
        t = str(raw).replace("\n", " ").strip()
        m = re.search(r"(L\d{2})", t)
        lid = m.group(1) if m and m.group(1) in l1_name else None
        l1_parsed.append((lid, t[:60]))
        if lid:
            cand_lines = "\n".join(f"- {c['l2_id']} {c['l2_name']}：纳入 {str(c.get('definition', ''))[:110]} ｜ 排除/转判 {str(c.get('exclusion_or_transfer', ''))[:80]}" for c in children[lid])
            l2_prompts.append("你是居民政策诉求二级标签复核助手。已确定留言属于一级领域："
                              f"{lid} {l1_name[lid]}。请从该一级下的二级事项中选择最符合的一个；若只能确定一级、无法确定二级，输出 NONE。\n"
                              f"候选二级事项：\n{cand_lines}\n"
                              "只输出一项：Txxx|二级名称 或 NONE\n"
                              f"留言：{str(r['text'])[:args.max_chars]}\n")
            l2_idx.append(i)
    out2_map = {}
    if l2_prompts:
        outs2 = generate(tok, model, l2_prompts, args.batch_size, 16, eos_ids, "stage2_L2")
        out2_map = {i: raw for i, raw in zip(l2_idx, outs2)}
    rows = []
    status_counter = collections.Counter()
    for i, (_, r) in enumerate(df.iterrows()):
        lid, raw1 = l1_parsed[i]
        raw2 = str(out2_map.get(i, "")).replace("\n", " ").strip()
        l2id = None; status = "NO_L1"; l2name = None
        if lid:
            up = raw2.upper()
            mm = re.search(r"(T\d{3})", raw2)
            if mm and mm.group(1) in l2_by and l2_by[mm.group(1)]["l1_id"] == lid:
                l2id = mm.group(1); l2name = l2_by[l2id]["l2_name"]; status = "MATCHED"
            elif "NONE" in up:
                status = "NONE_L1_ONLY"
            else:
                status = "INVALID_L2"
        status_counter[status] += 1
        rec = {"sample_id": r["sample_id"], "city": r.get("city"), "platform_key": r.get("platform_key"), "message_date": r.get("message_date"),
               "ai_ref_l1": lid, "ai_ref_l1_name": l1_name.get(lid), "ai_ref_l2": l2id, "ai_ref_l2_name": l2name,
               "ai_ref_l2_status": status, "stage1_raw": raw1, "stage2_raw": raw2[:120],
               "label_source": "AI_REFERENCE_QWEN35_9B_ZERO_SHOT_BASE_NOT_HUMAN_GOLD"}
        if args.mode == "freeze":
            rec["stratum"] = r.get("stratum")
        else:
            rec["target_l2"] = r.get("target_l2")
        rows.append(rec)

    # Stage 3 (freeze only): secondary independent issues
    if args.mode == "freeze":
        p3, p3_idx = [], []
        for i, rec in enumerate(rows):
            if not rec["ai_ref_l2"]:
                continue
            p3.append("你是居民政策诉求多议题标注助手。下面已给出留言的主要事项标签。请判断：除该主要事项外，留言是否还包含其他相互独立的诉求？"
                      "注意：同一事项的边界歧义不算多主题；不要把主要事项的同义重复当作附加诉求。\n"
                      f"主要二级：{rec['ai_ref_l2']} {rec['ai_ref_l2_name']}\n"
                      f"全部二级标签清单：{compact_l2}\n"
                      "若存在其他独立诉求，输出 0—2 个最符合的二级标签编号，用逗号分隔（不得与主要二级相同）；若无，输出 无。只输出标签编号或 无，不要解释。\n"
                      f"留言：{str(df.iloc[i]['text'])[:args.max_chars]}\n")
            p3_idx.append(i)
        out3_map = {}
        if p3:
            outs3 = generate(tok, model, p3, args.batch_size, 20, eos_ids, "stage3_secondary")
            out3_map = {i: raw for i, raw in zip(p3_idx, outs3)}
        sec_counts = 0
        for i, rec in enumerate(rows):
            raw3 = str(out3_map.get(i, "")).replace("\n", " ").strip()
            sec = []
            if raw3 and "无" not in raw3:
                for tid in re.findall(r"T\d{3}", raw3):
                    if tid in l2_by and tid != rec["ai_ref_l2"] and tid not in sec:
                        sec.append(tid)
                sec = sec[:2]
            rec["secondary_l2"] = "|".join(sec)
            rec["secondary_raw"] = raw3[:100]
            if sec:
                sec_counts += 1
    else:
        sec_counts = 0

    out = Path(args.out_dir); out.mkdir(parents=True, exist_ok=True)
    rdf = pd.DataFrame(rows)
    rdf.to_parquet(out / f"ANNOT_{args.mode}_V1.parquet", index=False)
    elapsed = round(time.time() - t0, 2)
    if args.mode == "freeze":
        by_stratum = {}
        for s, g in rdf.groupby("stratum"):
            sec_nonempty = int((g["secondary_l2"].fillna("") != "").sum())
            by_stratum[str(s)] = {"n": int(len(g)), "cities": int(g["city"].nunique()), "l1_parse_rate": float(g["ai_ref_l1"].notna().mean()),
                                  "l2_status_counts": g["ai_ref_l2_status"].value_counts().to_dict(),
                                  "l2_matched_rate": float((g["ai_ref_l2_status"] == "MATCHED").mean()),
                                  "distinct_l2": int(g["ai_ref_l2"].dropna().nunique()),
                                  "secondary_nonempty": sec_nonempty, "secondary_rate": float(sec_nonempty / len(g))}
        summary = {"mode": "freeze", "n": int(len(rdf)), "elapsed_s": elapsed, "samples_per_s": round(len(rdf) / max(elapsed, 1e-6), 3),
                   "l1_parse_rate": float(rdf["ai_ref_l1"].notna().mean()), "l2_status_counts": dict(status_counter),
                   "l1_distribution": rdf["ai_ref_l1"].value_counts().to_dict(), "l2_distinct_matched": int(rdf["ai_ref_l2"].dropna().nunique()),
                   "secondary_nonempty": int(sec_counts), "secondary_rate": float(sec_counts / max(1, len(rdf))), "by_stratum": by_stratum,
                   "label_source": "AI_REFERENCE_QWEN35_9B_ZERO_SHOT_BASE_NOT_HUMAN_GOLD",
                   "method_notes": ["Blind: no SFT predictions/confidence/original answers were shown; base Qwen3.5-9B zero-shot.",
                                    "Stage1 L1 from 18 domains with child L2 names; Stage2 L2 among predicted L1 children (definitions/exclusions) or NONE; Stage3 secondary 0-2 independent issues from full 158 list or 无.",
                                    "Frozen evaluation reference is AI reference (not human gold); never used for training/tuning."],
                   "peak_alloc_gib": round(torch.cuda.max_memory_allocated() / 2**30, 3)}
    else:
        per_class = {}
        for cid, g in rdf.groupby("target_l2"):
            matched = int((g["ai_ref_l2"] == cid).sum())
            per_class[str(cid)] = {"candidates": int(len(g)), "matched_target_positives": matched,
                                   "other_l2": int(((g["ai_ref_l2_status"] == "MATCHED") & (g["ai_ref_l2"] != cid)).sum()),
                                   "none": int((g["ai_ref_l2_status"] == "NONE_L1_ONLY").sum()), "no_l1_or_invalid": int(g["ai_ref_l2_status"].isin(["NO_L1", "INVALID_L2"]).sum())}
        summary = {"mode": "missing26", "n": int(len(rdf)), "elapsed_s": elapsed, "samples_per_s": round(len(rdf) / max(elapsed, 1e-6), 3),
                   "l1_parse_rate": float(rdf["ai_ref_l1"].notna().mean()), "l2_status_counts": dict(status_counter),
                   "per_target_class": per_class, "classes_with_positives": int(sum(1 for v in per_class.values() if v["matched_target_positives"] > 0)),
                   "classes_with_ge30_positives": int(sum(1 for v in per_class.values() if v["matched_target_positives"] >= 30)),
                   "label_source": "AI_REFERENCE_QWEN35_9B_ZERO_SHOT_BASE_NOT_HUMAN_GOLD",
                   "method_notes": ["Blind two-stage base Qwen3.5-9B zero-shot for keyword-retrieved candidates of the 26 L2 classes unsupported in v2expand training.",
                                    "Positive = blind predicted L2 equals target class; classes with too few positives stay evidence-insufficient (no fabricated messages)."],
                   "peak_alloc_gib": round(torch.cuda.max_memory_allocated() / 2**30, 3)}
    (out / f"ANNOT_{args.mode}_SUMMARY_V1.json").write_text(json.dumps(summary, ensure_ascii=False, indent=2), encoding="utf-8")
    print(json.dumps({k: summary[k] for k in ["mode", "n", "elapsed_s", "l1_parse_rate", "l2_status_counts"]} | ({"secondary_rate": summary["secondary_rate"]} if args.mode == "freeze" else {"classes_with_positives": summary["classes_with_positives"], "classes_with_ge30_positives": summary["classes_with_ge30_positives"]}), ensure_ascii=False))


if __name__ == "__main__":
    main()
