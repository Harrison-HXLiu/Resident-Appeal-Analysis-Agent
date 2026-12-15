#!/usr/bin/env python3
"""Wave 14 — AI test-retest consistency check for four-dimension attributes (1,200 rows).
Second independent pass with a paraphrased/option-reordered prompt and shuffled row order (same base Qwen3.5-9B,
no adapter, greedy). Measures AI-AI stability, NOT human agreement; attributes remain non-human-gold."""
from __future__ import annotations

import argparse
import json
import re
import time
from pathlib import Path

import pandas as pd
import torch
from sklearn.metrics import cohen_kappa_score

NATURES = ["投诉", "咨询", "建议", "求助", "表扬", "举报", "其他", "未知"]
SENTIMENTS = ["正面", "中性", "负面", "混合", "未知"]
MODES = ["政策解释", "转交处理", "调查核实", "办理说明", "承诺措施", "已采取措施", "其他", "未知", "不适用"]


def build_prompt_variant(row, max_text=650, max_reply=650):
    text = str(row.get("text") or "")[:max_text]
    reply = str(row.get("reply_body") or "").strip()[:max_reply]
    reply_txt = reply if reply else "（无政府回复正文）"
    return (
        "你是政策诉求研究标注员。请根据下列定义判断该留言的三项属性，用一行输出，不要写推理过程：\n"
        "【诉求性质】单选。可选：咨询（问政策/流程/材料/条件）、投诉（要求纠正已发生的问题或追责整改）、建议（提出改进方案/政策意见）、举报（提供违法违规线索要求查处）、求助（请求具体帮助或救助）、表扬（肯定、感谢、赞扬）、其他（有明确目的但不属于以上）、未知（信息不足）。\n"
        "【情感倾向】单选，只针对留言对具体事项/服务/政策执行的明确评价，不要因“投诉”二字直接判负面，也不推断个人政治态度：负面、中性、混合（同一事项明确同时有正反评价）、正面、未知。\n"
        "【回应方式】多选，只能依据政府回复正文，不能从居民留言猜测；可选：办理说明、政策解释、承诺措施、调查核实、已采取措施、转交处理、其他、未知；没有任何回复正文时只能写：不适用；承诺措施不等于问题已解决。\n"
        f"政府回复正文：{reply_txt}\n"
        f"居民留言：{text}\n"
        "请只输出一行：诉求性质: <取值> | 情感倾向: <取值> | 回应方式: <标签1,标签2 或 不适用>\n")


def parse_variant(raw, has_reply):
    t = str(raw or "").replace("\n", " ").strip()
    out = {"nature": None, "sentiment": None, "modes": [], "parse_ok": False}
    m1 = re.search(r"(?:诉求)?性质\s*[:：]\s*([^|｜]+)", t)
    if m1:
        v = m1.group(1).strip()
        for n in NATURES:
            if n in v:
                out["nature"] = n; break
    m2 = re.search(r"情感(?:倾向)?\s*[:：]\s*([^|｜]+)", t)
    if m2:
        v = m2.group(1).strip()
        for sx in SENTIMENTS:
            if sx in v:
                out["sentiment"] = sx; break
    m3 = re.search(r"回应方式\s*[:：]\s*(.+)$", t)
    if m3:
        v = m3.group(1).strip()
        if "不适用" in v:
            out["modes"] = ["不适用"]
        elif "未知" in v:
            out["modes"] = ["未知"]
        else:
            found = [m for m in MODES if m not in ("未知", "不适用") and m in v]
            out["modes"] = list(dict.fromkeys(found))[:4]
    if not has_reply:
        out["modes"] = ["不适用"]
    if not out["modes"]:
        out["modes"] = ["未知"] if has_reply else ["不适用"]
    out["parse_ok"] = bool(out["nature"] and out["sentiment"] and out["modes"])
    out["raw"] = t[:200]
    return out


def mode_set(s):
    if isinstance(s, (list, tuple)):
        return set(x for x in s if x)
    return set(x for x in str(s or "").split("|") if x)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--model-dir", default="/root/autodl-tmp/rads/models/Qwen3.5-9B")
    ap.add_argument("--data", default="/root/autodl-tmp/rads/datasets/phase81/attribute_candidate_sample_1200_v1.parquet")
    ap.add_argument("--pass1", default="/root/autodl-tmp/rads/outputs/phase81/ATTR_AI_full1200.parquet")
    ap.add_argument("--out-dir", default="/root/autodl-tmp/rads/outputs/phase81/attr_consistency_v1")
    ap.add_argument("--batch-size", type=int, default=16)
    ap.add_argument("--max-new-tokens", type=int, default=44)
    ap.add_argument("--seed", type=int, default=20261215)
    args = ap.parse_args()
    from transformers import AutoTokenizer, AutoModelForImageTextToText
    df = pd.read_parquet(args.data).reset_index(drop=True)
    p1 = pd.read_parquet(args.pass1)[["sample_id", "nature_ai", "sentiment_ai", "response_modes_ai", "attr_parse_ok", "sampling_group"]]
    p1 = p1.rename(columns={"nature_ai": "nature_p1", "sentiment_ai": "sentiment_p1", "response_modes_ai": "modes_p1", "attr_parse_ok": "parse_p1"})
    df = df.merge(p1, on="sample_id", how="inner", suffixes=("", "_p1"))
    # pass1 already has sampling_group; drop duplicate if any
    if "sampling_group_p1" in df.columns and "sampling_group" in df.columns:
        df = df.drop(columns=["sampling_group_p1"])
    df = df.sample(frac=1.0, random_state=args.seed).reset_index(drop=True)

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
    t0 = time.time()
    recs = []
    for start in range(0, len(df), bs):
        chunk = df.iloc[start:start + bs]
        prompts = []
        for _, row in chunk.iterrows():
            user = build_prompt_variant(row)
            try:
                p = tok.apply_chat_template([{"role": "user", "content": user}], tokenize=False, add_generation_prompt=True, enable_thinking=False)
            except TypeError:
                p = tok.apply_chat_template([{"role": "user", "content": user}], tokenize=False, add_generation_prompt=True)
            prompts.append(tok(p, add_special_tokens=False)["input_ids"])
        mlen = max(len(p) for p in prompts)
        ids = torch.tensor([[pad] * (mlen - len(p)) + p for p in prompts], dtype=torch.long, device="cuda")
        attn = torch.tensor([[0] * (mlen - len(p)) + [1] * len(p) for p in prompts], dtype=torch.long, device="cuda")
        with torch.no_grad():
            gen = model.generate(input_ids=ids, attention_mask=attn, max_new_tokens=args.max_new_tokens, do_sample=False,
                                 use_cache=True, pad_token_id=pad, eos_token_id=eos_ids)
        for j, (_, row) in enumerate(chunk.iterrows()):
            raw = tok.decode(gen[j, mlen:], skip_special_tokens=True).strip()
            has_reply = len(str(row.get("reply_body") or "").strip()) > 0
            a = parse_variant(raw, has_reply)
            recs.append({
                "sample_id": row["sample_id"], "sampling_group": row.get("sampling_group"),
                "nature_p2": a["nature"], "sentiment_p2": a["sentiment"], "modes_p2": a["modes"], "parse_p2": a["parse_ok"],
                "raw_output_p2": a["raw"],
                "nature_p1": row["nature_p1"], "sentiment_p1": row["sentiment_p1"], "modes_p1": row["modes_p1"],
            })
        if start % (bs * 10) == 0 or start + bs >= len(df):
            print(f"attr-pass2 {min(start+bs, len(df))}/{len(df)} elapsed={time.time()-t0:.1f}s", flush=True)
    p2 = pd.DataFrame(recs)

    # agreement statistics
    nat_a = p2["nature_p1"].fillna("MISSING"); nat_b = p2["nature_p2"].fillna("MISSING")
    sen_a = p2["sentiment_p1"].fillna("MISSING"); sen_b = p2["sentiment_p2"].fillna("MISSING")
    k_nat = cohen_kappa_score(nat_a, nat_b)
    k_sen = cohen_kappa_score(sen_a, sen_b)
    set_a = p2["modes_p1"].map(mode_set); set_b = p2["modes_p2"].map(lambda x: mode_set(x))
    exact = (set_a == set_b)
    jacc = [len(a & b) / len(a | b) if (a | b) else 1.0 for a, b in zip(set_a, set_b)]
    per_mode = {}
    for m in MODES:
        ba = set_a.map(lambda s: m in s); bb = set_b.map(lambda s: m in s)
        if ba.sum() + bb.sum() == 0:
            continue
        per_mode[m] = {"p1_count": int(ba.sum()), "p2_count": int(bb.sum()), "binary_agreement": float((ba == bb).mean()),
                       "binary_kappa": float(cohen_kappa_score(ba, bb)) if (ba.nunique() > 1 or bb.nunique() > 1) else None}
    by_group = {}
    for g, sub in p2.groupby("sampling_group"):
        sa = sub["modes_p1"].map(mode_set); sb = sub["modes_p2"].map(mode_set)
        by_group[str(g)] = {"n": int(len(sub)), "nature_agreement": float((sub["nature_p1"] == sub["nature_p2"]).mean()),
                            "sentiment_agreement": float((sub["sentiment_p1"] == sub["sentiment_p2"]).mean()),
                            "response_mode_exact_set": float((sa == sb).mean())}
    dis = p2[(~exact) | (p2["nature_p1"] != p2["nature_p2"]) | (p2["sentiment_p1"] != p2["sentiment_p2"])]
    summary = {
        "study": "Wave 14 — four-dimension attribute AI test-retest consistency (pass1 vs pass2) on 1,200-row candidate sample",
        "n": int(len(p2)),
        "pass2_parse_ok_rate": float(p2["parse_p2"].mean()),
        "nature": {"exact_agreement": float((nat_a == nat_b).mean()), "cohen_kappa": float(k_nat),
                   "changed_rows": int((nat_a != nat_b).sum()), "p1_distribution": nat_a.value_counts().to_dict(), "p2_distribution": nat_b.value_counts().to_dict()},
        "sentiment": {"exact_agreement": float((sen_a == sen_b).mean()), "cohen_kappa": float(k_sen),
                      "changed_rows": int((sen_a != sen_b).sum()), "p1_distribution": sen_a.value_counts().to_dict(), "p2_distribution": sen_b.value_counts().to_dict()},
        "response_mode": {"exact_set_agreement": float(exact.mean()), "mean_jaccard": float(sum(jacc) / len(jacc)),
                          "rows_changed": int((~exact).sum()), "per_label": per_mode},
        "by_sampling_group": by_group,
        "disagreement_rows_total": int(len(dis)),
        "disagreement_examples": dis[["sample_id", "sampling_group", "nature_p1", "nature_p2", "sentiment_p1", "sentiment_p2", "modes_p1", "modes_p2"]].head(20).to_dict("records"),
        "notes": [
            "AI-AI test-retest: second pass uses reordered option lists, paraphrased prompt and shuffled row order (same base Qwen3.5-9B, greedy, no SFT adapter). It measures model stability under prompt variation, NOT human agreement or accuracy.",
            "Pass1 is the Wave-3 zero-shot attribute trial (ATTR_AI_full1200); both passes are AI-assisted, non-human-gold. Response mode is forced 不适用 when reply text is empty.",
            "Disagreements identify unstable attributes for human adjudication; they do not by themselves show which pass is correct.",
        ],
        "label_source": "AI_AI_TEST_RETEST_NOT_HUMAN_AGREEMENT",
        "elapsed_s": round(time.time() - t0, 2), "peak_alloc_gib": round(torch.cuda.max_memory_allocated() / 2**30, 3),
    }
    out = Path(args.out_dir)
    out.mkdir(parents=True, exist_ok=True)
    p2.drop(columns=["modes_p2"]).to_parquet(out / "ATTR_AI_full1200_PASS2.parquet", index=False)
    (out / "ATTR_AI_CONSISTENCY_V1.json").write_text(json.dumps(summary, ensure_ascii=False, indent=2), encoding="utf-8")
    print(json.dumps({k: summary[k] for k in ["n", "pass2_parse_ok_rate", "nature", "sentiment", "response_mode", "by_sampling_group", "disagreement_rows_total", "elapsed_s", "peak_alloc_gib"]}, ensure_ascii=False)[:1600])


if __name__ == "__main__":
    main()
