#!/usr/bin/env python3
"""Phase 8.2 — response-mode (政府回应方式) blind re-labeling with BASE Qwen3.5-9B zero-shot.
Two independent blind passes (different prompt wording/order) + codebook adjudication pass for disagreements.
Explicitly AI reference (not human gold). Simplified, boundary-explicit 6-mode multi-label scheme:
政策解释 / 转交处理 / 调查核实 / 办理说明 / 承诺措施 / 已采取措施, plus 不适用 and 无法判断.
"""
from __future__ import annotations

import argparse
import collections
import itertools
import json
import re
import time
from pathlib import Path

import pandas as pd
import torch

MODES = ["政策解释", "转交处理", "调查核实", "办理说明", "承诺措施", "已采取措施"]
SPECIAL = ["不适用", "无法判断"]
DEFS_A = [
    ("政策解释", "引用法律法规、政策文件或口径，解释依据、适用条件、办理标准、能否办理及原因；不涉及具体个案处置动作。"),
    ("转交处理", "告知已转交/转办/交办其他部门或属地，或建议向其他机构、渠道反映；不说明本部门后续具体办理。"),
    ("调查核实", "告知已受理、已安排或正在调查、核查、现场检查、联系留言人核实情况。"),
    ("办理说明", "说明办理流程、当前阶段、所需材料、受理条件或一般性办理要求；不含具体已完成处置，也不含未来整改承诺。"),
    ("承诺措施", "承诺后续将采取行动、整改、协调、督促、研究或给出计划/时限，但尚未说明已完成的具体处置。"),
    ("已采取措施", "明确说明已经完成的具体处置、整改、维修、查处、退款、调解、帮扶等事实结果。"),
]
DEFS_B = [
    ("已采取措施", "回复中明确写到已经做完的具体动作或结果（已修复、已整改、已查处、已退款、已调解、已答复处理结果等），有完成事实。"),
    ("承诺措施", "回复中写的是今后才做或将要做的事（将、下一步、拟、计划、限期），没有说明已经完成。"),
    ("办理说明", "回复只说明流程、阶段、材料、条件、一般性要求或不能办理的一般说明，没有具体完成动作，也没有明确未来承诺。"),
    ("调查核实", "回复表示已受理、正在或将要调查、核实、现场检查、联系留言人了解情况，尚未给出处置结果。"),
    ("转交处理", "回复表示已转交、转办、交办其他部门/属地，或让留言人向别处反映。"),
    ("政策解释", "回复引用政策、法规、文件或口径来解释依据、标准、条件或为何不能办理，不包含具体处置动作。"),
]


def build_prompt(text: str, reply: str, defs, order_note: str, max_text: int, max_reply: int) -> str:
    defs_block = "\n".join(f"- {n}：{d}" for n, d in defs)
    return ("你是政府回应方式标注助手。请阅读居民留言与政府回复正文，判断该回复实际表达了哪些回应方式（可多选）。\n"
            f"类别及边界：\n{defs_block}\n"
            "特殊类别：\n"
            "- 不适用：回复为空、无实质内容、纯模板问候/乱码/与回应无关，无法作为政府回应方式归类。\n"
            "- 无法判断：有回复正文但语义不清、截断严重，无法可靠判断。\n"
            "规则：\n"
            "1. 只有回复正文中明确出现相应表达才可标注；“将/拟/下一步”类只能是承诺措施，“已完成/已修复/已查处”类才可标已采取措施。\n"
            "2. 允许同时标注多个类别；按主要程度从高到低排序输出，第一个为主要回应方式，最多 4 个。\n"
            "3. 若输出 不适用 或 无法判断，则只输出该词。\n"
            f"4. {order_note}\n"
            "只输出一行：类别1|类别2|类别3（用 | 分隔，不要解释，不要输出其他文字）。\n"
            f"居民留言：{text[:max_text]}\n"
            f"政府回复：{reply[:max_reply]}\n")


def parse_labels(raw: str):
    t = str(raw).replace("\n", " ").strip()
    labels = []
    for token in re.split(r"[|｜,，、;；\s]+", t):
        token = token.strip()
        if token in MODES or token in SPECIAL:
            if token not in labels:
                labels.append(token)
    if any(x in SPECIAL for x in labels):
        special = [x for x in labels if x in SPECIAL]
        return special[:1]
    return labels[:4]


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
        if start % (bs * 10) == 0 or start + bs >= len(prompts):
            print(f"{tag} {min(start+bs, len(prompts))}/{len(prompts)} elapsed={time.time()-t0:.1f}s", flush=True)
    return out


def load_rows(data, extra, max_reply):
    a = pd.read_parquet(data)
    a["source"] = "new_sample_v1"
    a["pid"] = a["pid"].astype(str)
    for c in ["province", "message_date", "reply_date"]:
        if c not in a.columns:
            a[c] = None
    cols = ["pid", "source", "city", "province", "platform_key", "message_date", "reply_date", "text", "reply_body"]
    a = a[cols].copy()
    if extra:
        b = pd.read_parquet(extra)
        b["source"] = "prev_not_applicable_with_reply"
        b["pid"] = "prev:" + b["sample_id"].astype(str)
        b["city"] = b.get("city")
        b["province"] = None
        b["message_date"] = b.get("year").astype(str) + "-Q" + b.get("quarter").astype(str) if "year" in b.columns else None
        b["reply_date"] = None
        b = b[cols].copy()
        a = pd.concat([a, b], ignore_index=True)
    a["text"] = a["text"].fillna("").astype(str)
    a["reply_body"] = a["reply_body"].fillna("").astype(str).str.slice(0, max_reply)
    return a.reset_index(drop=True)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--data", default="/root/autodl-tmp/rads/datasets/phase82/response_v1/response_mode_sample_input_v1.parquet")
    ap.add_argument("--extra", default="/root/autodl-tmp/rads/datasets/phase82/response_v1/prev_not_applicable_with_reply_119_v1.parquet")
    ap.add_argument("--out-dir", default="/root/autodl-tmp/rads/outputs/phase82/response_mode_v1")
    ap.add_argument("--model-dir", default="/root/autodl-tmp/rads/models/Qwen3.5-9B")
    ap.add_argument("--batch-size", type=int, default=32)
    ap.add_argument("--max-text-chars", type=int, default=450)
    ap.add_argument("--max-reply-chars", type=int, default=1200)
    args = ap.parse_args()
    t0 = time.time()
    df = load_rows(args.data, args.extra, args.max_reply_chars)
    print(f"rows={len(df)} sources={df['source'].value_counts().to_dict()}", flush=True)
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

    # Pass A
    pa = [build_prompt(r["text"], r["reply_body"], DEFS_A, "若回复同时包含已完成的处置和未来承诺，两项都标（已采取措施|承诺措施）。", args.max_text_chars, args.max_reply_chars)
          for _, r in df.iterrows()]
    ra = generate(tok, model, pa, args.batch_size, 28, eos_ids, "passA")
    la = [parse_labels(x) for x in ra]
    # Pass B (independent, reworded definitions & reversed emphasis)
    pb = [build_prompt(r["text"], r["reply_body"], DEFS_B, "先判断是否已经完成具体处置（已采取措施）；未完成的动作只能标承诺措施；纯转办或纯解释按语义单选或复选。", args.max_text_chars, args.max_reply_chars)
          for _, r in df.iterrows()]
    rb = generate(tok, model, pb, args.batch_size, 28, eos_ids, "passB")
    lb = [parse_labels(x) for x in rb]

    # Adjudication pass for conflicts
    conflict_idx = [i for i in range(len(df)) if set(la[i]) != set(lb[i])]
    print(f"conflicts={len(conflict_idx)}", flush=True)
    adjud_prompts = []
    for i in conflict_idx:
        la_s = "|".join(la[i]) if la[i] else "(空)"
        lb_s = "|".join(lb[i]) if lb[i] else "(空)"
        defs_block = "\n".join(f"- {n}：{d}" for n, d in DEFS_A)
        adjud_prompts.append(
            "你是政府回应方式裁决助手。两位标注员对同一回复给出了不同结果，请依据类别定义与回复正文独立裁决（不要简单取多数）。\n"
            f"类别及边界：\n{defs_block}\n特殊类别：不适用（无实质回复内容）、无法判断（有正文但无法可靠归类）。\n"
            f"标注员A：{la_s}\n标注员B：{lb_s}\n"
            "请按主要程度从高到低给出最终类别，最多4个，用|分隔；若为不适用或无法判断则只输出该词。只输出一行。\n"
            f"居民留言：{str(df.iloc[i]['text'])[:args.max_text_chars]}\n"
            f"政府回复：{str(df.iloc[i]['reply_body'])[:args.max_reply_chars]}\n")
    adjud_map = {}
    if adjud_prompts:
        rc = generate(tok, model, adjud_prompts, args.batch_size, 28, eos_ids, "adjudicate")
        for i, raw in zip(conflict_idx, rc):
            adjud_map[i] = (parse_labels(raw), raw.replace("\n", " ")[:80])

    rows = []
    for i, r in df.iterrows():
        a_lab = la[i]; b_lab = lb[i]
        exact = set(a_lab) == set(b_lab)
        if exact:
            final = a_lab if a_lab else b_lab
            status = "A_B_AGREE"
            adj_raw = ""
        else:
            adj = adjud_map.get(i, ([], ""))
            final = adj[0]
            adj_raw = adj[1]
            status = "ADJUDICATED" if final else "UNRESOLVED"
        primary = final[0] if final else None
        rows.append({
            "pid": r["pid"], "source": r["source"], "city": r["city"], "province": r["province"],
            "platform_key": r["platform_key"], "message_date": r["message_date"], "reply_date": r["reply_date"],
            "reply_len": len(str(r["reply_body"])),
            "passA_labels": "|".join(a_lab), "passB_labels": "|".join(b_lab),
            "A_B_exact_match": bool(exact),
            "A_B_primary_match": bool(a_lab and b_lab and a_lab[0] == b_lab[0]),
            "adjudication_status": status, "adjudication_raw": adj_raw,
            "final_labels": "|".join(final), "final_primary": primary,
            "final_n_labels": len(final),
            "is_applicable": any(x in MODES for x in final),
            "rawA": str(ra[i]).replace("\n", " ")[:100], "rawB": str(rb[i]).replace("\n", " ")[:100],
            "label_source": "AI_REFERENCE_QWEN35_9B_ZERO_SHOT_BASE_NOT_HUMAN_GOLD",
        })
    out = Path(args.out_dir); out.mkdir(parents=True, exist_ok=True)
    rdf = pd.DataFrame(rows)
    rdf.to_parquet(out / "RESPONSE_MODE_BLIND_V1.parquet", index=False)
    # agreement stats among both-valid rows and all rows
    n = len(rdf)
    both_valid = rdf[(~rdf["passA_labels"].isin(SPECIAL)) & (~rdf["passB_labels"].isin(SPECIAL)) & (rdf["passA_labels"] != "") & (rdf["passB_labels"] != "")]
    exact_all = float(rdf["A_B_exact_match"].mean())
    exact_bv = float(both_valid["A_B_exact_match"].mean()) if len(both_valid) else None
    prim_bv = float(both_valid["A_B_primary_match"].mean()) if len(both_valid) else None
    # Cohen's kappa for primary label across all rows treating empty as "(none)" and specials as themselves
    primA = rdf["passA_labels"].str.split("|").str[0].fillna("")
    primB = rdf["passB_labels"].str.split("|").str[0].fillna("")
    cats = sorted(set(primA) | set(primB))
    po = float((primA == primB).mean()) if n else 0.0
    pe = sum((primA == c).mean() * (primB == c).mean() for c in cats)
    kappa = (po - pe) / (1 - pe) if pe < 1 else None
    label_freq = collections.Counter()
    for s in rdf["final_labels"]:
        for x in str(s).split("|"):
            if x:
                label_freq[x] += 1
    summary = {
        "schema": "rads-response-mode-blind-v1",
        "generated_at": time.strftime("%Y-%m-%dT%H:%M:%S%z"),
        "n": int(n), "elapsed_s": round(time.time() - t0, 2),
        "sources": rdf["source"].value_counts().to_dict(),
        "passA": {"exact_match_rate_all": exact_all, "exact_match_rate_both_valid": exact_bv,
                  "primary_match_rate_both_valid": prim_bv, "primary_cohen_kappa_all": round(kappa, 4) if kappa is not None else None},
        "conflicts": int(len(conflict_idx)),
        "adjudication_status_counts": rdf["adjudication_status"].value_counts().to_dict(),
        "final_label_counts": dict(label_freq.most_common()),
        "final_primary_counts": rdf["final_primary"].fillna("(none)").value_counts().to_dict(),
        "final_is_applicable_rate": float(rdf["is_applicable"].mean()),
        "final_n_labels_distribution": rdf["final_n_labels"].value_counts().sort_index().to_dict(),
        "multi_label_rate_among_applicable": float((rdf.loc[rdf["is_applicable"], "final_n_labels"] >= 2).mean()) if rdf["is_applicable"].any() else None,
        "prev_na_subset": {
            "n": int((rdf["source"] == "prev_not_applicable_with_reply").sum()),
            "now_applicable": int(((rdf["source"] == "prev_not_applicable_with_reply") & rdf["is_applicable"]).sum()),
            "final_labels": rdf.loc[rdf["source"] == "prev_not_applicable_with_reply", "final_labels"].fillna("").value_counts().head(15).to_dict(),
        },
        "label_source": "AI_REFERENCE_QWEN35_9B_ZERO_SHOT_BASE_NOT_HUMAN_GOLD",
        "method_notes": [
            "Blind: no previous AI labels or model predictions shown; base Qwen3.5-9B zero-shot, greedy decoding.",
            "Pass A and Pass B use independent prompts with differently worded/ordered boundary definitions; disagreements adjudicated by a third codebook-based pass.",
            "Labels are AI reference only, not human gold; multi-label permitted with order = primary first; 不适用/无法判断 kept as explicit non-applicable outcomes.",
            "This tests whether simplified boundary-explicit definitions improve consistency vs Phase 8.1 47.25% exact / 32.7% reply-only agreement.",
        ],
        "peak_alloc_gib": round(torch.cuda.max_memory_allocated() / 2**30, 3),
    }
    (out / "RESPONSE_MODE_BLIND_SUMMARY_V1.json").write_text(json.dumps(summary, ensure_ascii=False, indent=2), encoding="utf-8")
    print(json.dumps({k: summary[k] for k in ["n", "conflicts", "adjudication_status_counts", "final_is_applicable_rate"]} | {"exact_all": exact_all}, ensure_ascii=False))


if __name__ == "__main__":
    main()
