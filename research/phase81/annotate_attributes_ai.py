#!/usr/bin/env python3
"""Wave 3: Qwen3.5-9B zero-shot AI-assisted four-dimension attribute annotation on 1,200-row candidate sample.
NOT human gold. Response efficiency is deterministic from existing fields (not model-predicted).
"""
from __future__ import annotations

import argparse
import json
import re
import time
from pathlib import Path

import pandas as pd
import torch

NATURES = ["投诉", "咨询", "建议", "求助", "表扬", "举报", "其他", "未知"]
SENTIMENTS = ["正面", "中性", "负面", "混合", "未知"]
MODES = ["政策解释", "转交处理", "调查核实", "办理说明", "承诺措施", "已采取措施", "其他", "未知", "不适用"]


def build_prompt(row, max_text=650, max_reply=650):
    text = str(row.get("text") or "")[:max_text]
    reply = str(row.get("reply_body") or "").strip()[:max_reply]
    reply_txt = reply if reply else "（无政府回复正文）"
    return (
        "你是居民诉求四维属性标注助手。请阅读居民留言与政府回复，按规范判断三项属性，只输出一行，不要解释：\n"
        "格式：性质: <取值> | 情感: <取值> | 回应方式: <标签1,标签2 或 不适用>\n"
        "【诉求性质】（单选）投诉=要求纠正已发生问题/处理不满/追责整改；咨询=询问政策流程材料条件；建议=提出改进方案或政策意见；求助=请求具体帮助或救助；表扬=肯定感谢；举报=提供违法违规线索要求查处；其他=有明确目的但不属于以上；未知=信息不足。\n"
        "【情感倾向】（单选，仅针对留言中具体事项/服务/政策执行的明确评价；不得因“投诉”直接判负面；不推断个人政治态度）：正面/中性/负面/混合（同一事项同时明确正反评价）/未知。\n"
        "【回应方式】（多选，仅依据政府回复正文，不得从居民留言推断）：政策解释、转交处理、调查核实、办理说明、承诺措施、已采取措施、其他、未知；无回复正文时写“不适用”；承诺不等于已解决。\n"
        f"政府回复：{reply_txt}\n"
        f"居民留言：{text}\n"
    )


def parse_attrs(raw, has_reply):
    t = str(raw or "").replace("\n", " ").strip()
    out = {"nature": None, "sentiment": None, "modes": [], "parse_ok": False}
    m1 = re.search(r"性质\s*[:：]\s*([^|｜]+)", t)
    if m1:
        v = m1.group(1).strip()
        for n in NATURES:
            if n in v:
                out["nature"] = n; break
    m2 = re.search(r"情感\s*[:：]\s*([^|｜]+)", t)
    if m2:
        v = m2.group(1).strip()
        for s in SENTIMENTS:
            if s in v:
                out["sentiment"] = s; break
    m3 = re.search(r"回应方式\s*[:：]\s*(.+)$", t)
    if m3:
        v = m3.group(1).strip()
        if "不适用" in v:
            out["modes"] = ["不适用"]
        elif "未知" in v:
            out["modes"] = ["未知"]
        else:
            found = [m for m in MODES if m not in ("未知", "不适用") and m in v]
            # avoid 其他 matching inside nothing; direct substring fine
            out["modes"] = list(dict.fromkeys(found))[:4]
    if not has_reply:
        out["modes"] = ["不适用"]
    if not out["modes"]:
        out["modes"] = ["未知"] if has_reply else ["不适用"]
    out["parse_ok"] = bool(out["nature"] and out["sentiment"] and out["modes"])
    out["raw"] = t[:200]
    return out


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--model-dir", default="/root/autodl-tmp/rads/models/Qwen3.5-9B")
    ap.add_argument("--data", default="/root/autodl-tmp/rads/datasets/phase81/attribute_candidate_sample_1200_v1.parquet")
    ap.add_argument("--out", required=True)
    ap.add_argument("--out-pred", required=True)
    ap.add_argument("--limit", type=int, default=0)
    ap.add_argument("--offset", type=int, default=0)
    ap.add_argument("--batch-size", type=int, default=16)
    ap.add_argument("--max-new-tokens", type=int, default=40)
    args = ap.parse_args()
    from transformers import AutoTokenizer, AutoModelForImageTextToText
    df = pd.read_parquet(args.data).reset_index(drop=True)
    if args.offset:
        df = df.iloc[args.offset:].reset_index(drop=True)
    if args.limit:
        df = df.head(args.limit).reset_index(drop=True)
    tok = AutoTokenizer.from_pretrained(args.model_dir, local_files_only=True)
    if tok.pad_token_id is None:
        tok.pad_token = tok.eos_token
    tok.padding_side = "left"
    eos_ids = [tok.eos_token_id]
    im_end = tok.convert_tokens_to_ids("<|im_end|>")
    if im_end is not None and im_end not in eos_ids:
        eos_ids.append(im_end)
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
    rows = []
    for start in range(0, len(df), bs):
        chunk = df.iloc[start:start + bs]
        prompts = []
        for _, row in chunk.iterrows():
            user = build_prompt(row)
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
            reply = str(row.get("reply_body") or "").strip()
            has_reply = len(reply) > 0
            a = parse_attrs(raw, has_reply)
            rows.append({
                "sample_id": row["sample_id"], "sampling_group": row.get("sampling_group"),
                "nature_ai": a["nature"], "sentiment_ai": a["sentiment"], "response_modes_ai": "|".join(a["modes"]),
                "response_modes_list": a["modes"], "attr_parse_ok": a["parse_ok"], "raw_output": a["raw"],
                "has_reply_text": has_reply, "reply_text_len": int(row.get("reply_text_len") or 0),
                "duration_days_deterministic": row.get("duration_days"),
                "time_anomaly_future_deterministic": bool(row.get("time_anomaly_future")) if pd.notna(row.get("time_anomaly_future")) else None,
                "time_anomaly_negative_deterministic": bool(row.get("time_anomaly_negative")) if pd.notna(row.get("time_anomaly_negative")) else None,
                "reply_missing_deterministic": bool(row.get("reply_missing")) if pd.notna(row.get("reply_missing")) else None,
                "raw_platform_category": row.get("raw_category"),
            })
        if start % (bs * 10) == 0 or start + bs >= len(df):
            print(f"attr {min(start+bs, len(df))}/{len(df)} elapsed={time.time()-t0:.1f}s", flush=True)
    pred = pd.DataFrame(rows)
    outp = Path(args.out_pred); outp.parent.mkdir(parents=True, exist_ok=True)
    pred.drop(columns=["response_modes_list"]).to_parquet(outp, index=False)
    elapsed = time.time() - t0
    import collections
    summary = {
        "n": int(len(pred)), "elapsed_s": round(elapsed, 2), "samples_per_s": round(len(pred) / max(elapsed, 1e-6), 3),
        "parse_ok_rate": float(pred["attr_parse_ok"].mean()) if len(pred) else None,
        "nature_distribution": pred["nature_ai"].value_counts().to_dict(),
        "sentiment_distribution": pred["sentiment_ai"].value_counts().to_dict(),
        "response_mode_top": collections.Counter([m for lst in pred["response_modes_list"] for m in lst]).most_common(),
        "no_reply_text_rows": int((~pred["has_reply_text"]).sum()),
        "no_reply_forced_not_applicable": int(((~pred["has_reply_text"]) & (pred["response_modes_ai"] == "不适用")).sum()),
        "complaint_as_negative_crosstab": pd.crosstab(pred["nature_ai"], pred["sentiment_ai"]).to_dict() if len(pred) else {},
        "deterministic_efficiency_fields": {
            "valid_duration_rows": int(pred["duration_days_deterministic"].notna().sum()),
            "negative_duration_rows": int(pred["time_anomaly_negative_deterministic"].fillna(False).sum()),
            "future_anomaly_rows": int(pred["time_anomaly_future_deterministic"].fillna(False).sum()),
            "reply_missing_rows": int(pred["reply_missing_deterministic"].fillna(False).sum()),
        },
        "label_source": "AI_ASSISTED_QWEN35_9B_ZERO_SHOT_NOT_HUMAN_GOLD",
        "response_efficiency_source": "DETERMINISTIC_DATE_FIELDS_NOT_MODEL",
        "model_dir": args.model_dir, "batch_size": bs, "max_new_tokens": args.max_new_tokens,
        "peak_alloc_gib": round(torch.cuda.max_memory_allocated() / 2**30, 3),
        "note": "Zero-shot AI-assisted attribute pilot on 1,200-row candidate sample; not human gold. Response mode judged only from reply_body (empty reply forced 不适用). Nature/sentiment definitions follow FOUR_DIM_ATTRIBUTE_CODEBOOK_DRAFT.md; formal values await client confirmation.",
    }
    Path(args.out).parent.mkdir(parents=True, exist_ok=True)
    Path(args.out).write_text(json.dumps(summary, ensure_ascii=False, indent=2), encoding="utf-8")
    print(json.dumps(summary, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
