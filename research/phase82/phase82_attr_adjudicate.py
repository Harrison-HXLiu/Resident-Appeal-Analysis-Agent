#!/usr/bin/env python3
"""Phase 8.2 — attribute (诉求性质 / 情感倾向) disagreement adjudication for the 1,200-row AI trial.
For rows where independent pass1 and pass2 labels disagree, a third independent codebook-based pass picks the label.
Still AI reference (NOT human gold); reports how far test-retest disagreement is boundary-related vs clear."""
from __future__ import annotations

import argparse
import json
import re
import time
from pathlib import Path

import pandas as pd
import torch

NATURE_DEFS = (
    "诉求性质（单选）定义：投诉=要求纠正已发生问题、处理不满或追责整改；咨询=询问政策规定、流程、材料、条件、标准、时效；"
    "建议=提出改进方案、政策意见或规划设计建议；求助=请求政府提供具体帮助、救助或解决现实困难；表扬=对部门、人员、政策或结果表达肯定感谢；"
    "举报=提供具体违法违规线索要求依法查处；其他=有明确目的但无法归入以上类型；未知=文本无效、截断、过短或意图无法判断。"
    "以留言主要表达目的与最希望得到的处理结果为准；多种目的时按核心诉求选唯一主值。"
)
SENT_DEFS = (
    "情感倾向（单选）定义：评价对象限定为留言针对的具体事项、公共服务、政策执行或办理过程，不推断个人政治态度或心理状态，不将投诉等同于负面。"
    "正面=对具体事项/服务/政策有明确肯定、满意、感谢或赞扬；中性=事实陈述、信息询问或客观描述，无明确正负评价；"
    "负面=对具体事项/服务/政策有明确不满、批评、抱怨、愤怒或失望；混合=对同一事项明确同时表达正面与负面评价（两类明确评价均出现）；"
    "未知=文本信息不足、截断或无法识别评价倾向。"
)
NATURE_LABELS = ["投诉", "咨询", "建议", "求助", "表扬", "举报", "其他", "未知"]
SENT_LABELS = ["正面", "中性", "负面", "混合", "未知"]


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


def parse_label(raw, labels):
    t = str(raw).replace("\n", " ").strip()
    for lab in labels:
        if lab in t:
            return lab
    return None


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--sample", default="/root/autodl-tmp/rads/datasets/phase81/attribute_candidate_sample_1200_v1.parquet")
    ap.add_argument("--pass2", default="/root/autodl-tmp/rads/datasets/phase82/report_inputs/ATTR_AI_full1200_PASS2.parquet")
    ap.add_argument("--out-dir", default="/root/autodl-tmp/rads/outputs/phase82/attr_adjudicate_v1")
    ap.add_argument("--model-dir", default="/root/autodl-tmp/rads/models/Qwen3.5-9B")
    ap.add_argument("--batch-size", type=int, default=32)
    ap.add_argument("--max-chars", type=int, default=700)
    args = ap.parse_args()
    t0 = time.time()
    smp = pd.read_parquet(args.sample)[["sample_id", "text", "reply_body"]].astype({"sample_id": str})
    p2 = pd.read_parquet(args.pass2).astype({"sample_id": str})
    df = smp.merge(p2[["sample_id", "nature_p1", "sentiment_p1", "nature_p2", "sentiment_p2"]], on="sample_id", how="inner")
    df["text"] = df["text"].fillna("").astype(str)
    nat_diff = df[df["nature_p1"].astype(str) != df["nature_p2"].astype(str)].reset_index(drop=True)
    sen_diff = df[df["sentiment_p1"].astype(str) != df["sentiment_p2"].astype(str)].reset_index(drop=True)
    print(f"rows={len(df)} nature_disagree={len(nat_diff)} sentiment_disagree={len(sen_diff)}", flush=True)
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
    nat_prompts = [f"你是居民诉求属性标注助手。{NATURE_DEFS}\n请阅读留言，判断其诉求性质。只输出一个取值（{'/'.join(NATURE_LABELS)}），不要解释。\n留言：{t[:args.max_chars]}\n" for t in nat_diff["text"]]
    sen_prompts = [f"你是居民诉求属性标注助手。{SENT_DEFS}\n请阅读留言，判断其情感倾向。只输出一个取值（{'/'.join(SENT_LABELS)}），不要解释。\n留言：{t[:args.max_chars]}\n" for t in sen_diff["text"]]
    nat_out = generate(tok, model, nat_prompts, args.batch_size, 8, eos_ids, "nature_adj") if nat_prompts else []
    sen_out = generate(tok, model, sen_prompts, args.batch_size, 8, eos_ids, "sentiment_adj") if sen_prompts else []
    def adjudicate(diff_df, raws, labels, name):
        recs = []
        for i, r in diff_df.iterrows():
            adj = parse_label(raws[i], labels)
            p1 = str(r[name + "_p1"]); p2 = str(r[name + "_p2"])
            match = "INVALID" if adj is None else ("MATCH_P1" if adj == p1 else ("MATCH_P2" if adj == p2 else "NEITHER"))
            recs.append({"sample_id": r["sample_id"], "dimension": name, "p1": p1, "p2": p2, "adjudicated": adj, "adjudication_match": match, "raw": str(raws[i])[:40]})
        return pd.DataFrame(recs)
    na = adjudicate(nat_diff, nat_out, NATURE_LABELS, "nature")
    sa = adjudicate(sen_diff, sen_out, SENT_LABELS, "sentiment")
    out = Path(args.out_dir); out.mkdir(parents=True, exist_ok=True)
    alladj = pd.concat([na, sa], ignore_index=True)
    alladj.to_parquet(out / "ATTR_ADJUDICATION_V1.parquet", index=False)
    def summ(d):
        n = len(d)
        vc = d["adjudication_match"].value_counts().to_dict() if n else {}
        return {"disagreements": int(n), "adjudication_match_counts": vc,
                "clear_split_rate": float((vc.get("MATCH_P1", 0) + vc.get("MATCH_P2", 0)) / n) if n else None,
                "adjudicated_distribution": d["adjudicated"].value_counts(dropna=False).to_dict() if n else {}}
    summary = {"schema": "rads-attr-adjudication-v1", "generated_at": time.strftime("%Y-%m-%dT%H:%M:%S%z"), "rows_total": int(len(df)),
               "nature_disagree": summ(na), "sentiment_disagree": summ(sa),
               "note": "Third independent pass over pass1-vs-pass2 disagreements only; AI reference (NOT human gold). MATCH_P1/MATCH_P2 means adjudication supports one of the two prior labels; NEITHER means both prior labels questionable; INVALID unparsed.",
               "elapsed_s": round(time.time() - t0, 1), "peak_alloc_gib": round(torch.cuda.max_memory_allocated() / 2**30, 3)}
    (out / "ATTR_ADJUDICATION_SUMMARY_V1.json").write_text(json.dumps(summary, ensure_ascii=False, indent=2), encoding="utf-8")
    print(json.dumps({"nature": summary["nature_disagree"]["disagreements"], "sentiment": summary["sentiment_disagree"]["disagreements"], "elapsed_s": summary["elapsed_s"]}, ensure_ascii=False))


if __name__ == "__main__":
    main()
