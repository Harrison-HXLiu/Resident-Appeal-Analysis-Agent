#!/usr/bin/env python3
"""Phase 8.2 — de-anchored blind re-review of the 145 rows previously flagged as "L2_UNCOVERED" (Study 1 triage).
Base Qwen3.5-9B zero-shot, two-stage blind (no previous predictions / alt candidates shown).
Categorises: BLIND_MATCHED (a legal L2 found), BLIND_NONE (still only L1), BLIND_INVALID/NO_L1. AI reference, not human gold."""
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
    print(f"{tag} done {len(prompts)} rows elapsed={time.time()-t0:.1f}s", flush=True)
    return out


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--model-dir", default="/root/autodl-tmp/rads/models/Qwen3.5-9B")
    ap.add_argument("--taxonomy", default="/root/autodl-tmp/rads/datasets/phase81/taxonomy/TAXONOMY_V01.json")
    ap.add_argument("--meta", default="/root/autodl-tmp/rads/datasets/phase82/triage145_meta_v1.parquet")
    ap.add_argument("--empirical", default="/root/autodl-tmp/rads/datasets/phase81/empirical_sample_100k_v1.parquet")
    ap.add_argument("--out-dir", default="/root/autodl-tmp/rads/outputs/phase82/rereview145_v1")
    ap.add_argument("--batch-size", type=int, default=16)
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
    meta = pd.read_parquet(args.meta).astype({"sample_id": str})
    emp = pd.read_parquet(args.empirical, columns=["sample_id", "text"]).astype({"sample_id": str})
    df = meta.merge(emp, on="sample_id", how="left")
    assert df["text"].notna().all(), "missing text join"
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
    p1 = []
    for _, r in df.iterrows():
        p1.append("你是居民政策诉求分类助手。请阅读留言，从以下 18 个一级领域中选择最符合的一个（按居民希望解决的具体事项判断）。\n"
                  f"一级领域（括号内为所属二级事项名称）：\n{l1_list}\n"
                  "只输出一行：Lxx|一级名称\n"
                  f"留言：{str(r['text'])[:args.max_chars]}\n")
    out1 = generate(tok, model, p1, args.batch_size, 12, eos_ids, "stage1_L1")
    l1p, l2p, l2idx = [], [], []
    for i, (_, r), raw in zip(range(len(df)), df.iterrows(), out1):
        t = str(raw).replace("\n", " ").strip()
        m = re.search(r"(L\d{2})", t); lid = m.group(1) if m and m.group(1) in l1_name else None
        l1p.append((lid, t[:60]))
        if lid:
            cand_lines = "\n".join(f"- {c['l2_id']} {c['l2_name']}：纳入 {str(c.get('definition', ''))[:110]} ｜ 排除/转判 {str(c.get('exclusion_or_transfer', ''))[:80]}" for c in children[lid])
            l2p.append("你是居民政策诉求二级标签复核助手。已确定留言属于一级领域："
                       f"{lid} {l1_name[lid]}。请从该一级下的二级事项中选择最符合的一个；若只能确定一级、无法确定二级，输出 NONE。\n"
                       f"候选二级事项：\n{cand_lines}\n"
                       "只输出一项：Txxx|二级名称 或 NONE\n"
                       f"留言：{str(r['text'])[:args.max_chars]}\n")
            l2idx.append(i)
    out2 = generate(tok, model, l2p, args.batch_size, 16, eos_ids, "stage2_L2") if l2p else []
    out2_map = {i: raw for i, raw in zip(l2idx, out2)}
    rows = []; cats = collections.Counter(); by_alt = collections.defaultdict(collections.Counter)
    for i, (_, r) in enumerate(df.iterrows()):
        lid, raw1 = l1p[i]; raw2 = str(out2_map.get(i, "")).replace("\n", " ").strip()
        l2id = None; st = "NO_L1"
        if lid:
            mm = re.search(r"(T\d{3})", raw2)
            if mm and mm.group(1) in l2_by and l2_by[mm.group(1)]["l1_id"] == lid:
                l2id = mm.group(1); st = "BLIND_MATCHED"
            elif "NONE" in raw2.upper():
                st = "BLIND_NONE"
            else:
                st = "BLIND_INVALID"
        cats[st] += 1
        had_alt = bool(r.get("had_alt"))
        by_alt["had_alt" if had_alt else "no_alt"][st] += 1
        rows.append({"sample_id": r["sample_id"], "had_alt": had_alt, "prev_pred_l1": r.get("pred_l1"), "prev_pred_l2": r.get("pred_l2"),
                     "prev_alt_l2": r.get("alt_l2"), "blind_l1": lid, "blind_l2": l2id, "blind_l2_name": l2_by[l2id]["l2_name"] if l2id else None,
                     "blind_status": st, "blind_l2_matches_prev_alt": (l2id is not None and str(r.get("alt_l2") or "") != "" and l2id in str(r.get("alt_l2") or "")),
                     "stage1_raw": raw1, "stage2_raw": raw2[:100]})
    out = Path(args.out_dir); out.mkdir(parents=True, exist_ok=True)
    rdf = pd.DataFrame(rows)
    rdf.to_parquet(out / "BLIND_REREVIEW_145_V1.parquet", index=False)
    summary = {"study": "De-anchored blind re-review of 145 rows previously flagged L2_UNCOVERED (base Qwen3.5-9B zero-shot, no prior labels shown)",
               "n": int(len(rdf)), "elapsed_s": round(time.time() - t0, 2), "status_counts": dict(cats),
               "by_prev_alt": {k: dict(v) for k, v in by_alt.items()},
               "had_alt_matched": int(((rdf["had_alt"]) & (rdf["blind_status"] == "BLIND_MATCHED")).sum()),
               "had_alt_matched_prev_alt": int(rdf["blind_l2_matches_prev_alt"].sum()),
               "no_alt_matched": int(((~rdf["had_alt"]) & (rdf["blind_status"] == "BLIND_MATCHED")).sum()),
               "no_alt_none": int(((~rdf["had_alt"]) & (rdf["blind_status"] == "BLIND_NONE")).sum()),
               "notes": ["Blind re-review does not show previous predicted labels or alt candidates; base Qwen3.5-9B zero-shot, AI reference (not human gold).",
                         "Previous 145 flags came from an anchored reviewer that saw predictions; this re-review tests stability of the L2-uncovered judgement.",
                         "Rows with had_alt=True were those where the anchored reviewer suggested a sibling L2; no_alt had no sibling suggestion."],
               "label_source": "AI_REFERENCE_QWEN35_9B_ZERO_SHOT_BASE_NOT_HUMAN_GOLD"}
    (out / "BLIND_REREVIEW_145_SUMMARY_V1.json").write_text(json.dumps(summary, ensure_ascii=False, indent=2), encoding="utf-8")
    print(json.dumps({k: summary[k] for k in ["n", "status_counts", "by_prev_alt", "had_alt_matched", "had_alt_matched_prev_alt", "no_alt_matched", "no_alt_none"]}, ensure_ascii=False))


if __name__ == "__main__":
    main()
