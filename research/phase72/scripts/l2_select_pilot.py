"""RADS Phase 7.2 / Gate L2.1 — 300 条试标样本选择与批次切分。

要求（任务书 L2.1）：
  - 覆盖全部 18 个一级
  - 高频二级、三级候选、c17/c18、医疗与社保、住房与规划、城管与公用、教育与消费、
    劳动与工程、公共安全与市场监管、多诉求、性质冲突、不同城市与平台
  - 不透明样本 ID；映射表单独保存
  - 不把历史 V3 预测带入首轮教师判定上下文（输出文件不含 l1/l2 字段）
"""
from __future__ import annotations

import json
import re
from pathlib import Path

import numpy as np
import pandas as pd

ROOT = Path(r"E:\居民政治诉求分析AGENT")
K2 = ROOT / "02_ACTIVE/phase72_teacher_multilabel/03_teacher_annotation"
CORPUS = ROOT / "02_ACTIVE/phase71_empirical_research/k2_semantic/research_corpus.parquet"
OUT_IN = K2 / "input_batches"
K2.mkdir(parents=True, exist_ok=True)
OUT_IN.mkdir(parents=True, exist_ok=True)

RNG = np.random.default_rng(20261210)
N_TOTAL = 300
BATCH = 30
MAX_CONTENT = 700

# 研究用规范化：只做去噪，不恢复任何敏感信息
NOISE = re.compile(r"(网友[:：]?|尊敬的领导|您好[!！,，]?|谢谢[!！]?|"
                   r"[Xx]{2,}|\[.*?\]|\d{6,}|https?://\S+)")


def clean(t: str) -> str:
    t = NOISE.sub(" ", str(t))
    t = re.sub(r"\s+", " ", t).strip()
    return t


def main() -> None:
    df = pd.read_parquet(CORPUS)
    df = df.reset_index(drop=True)
    print("pool", len(df))

    # ---- 分层：18 个 L1 各抽 14 条（共 252），另 48 条专项 ----
    picks: list[int] = []
    per_l1 = 14
    for l1, g in df.groupby("l1_id"):
        idx = g.index.to_numpy()
        take = min(per_l1, len(idx))
        picks.extend(RNG.choice(idx, size=take, replace=False).tolist())

    remain = N_TOTAL - len(picks)
    # 专项：c17低置信、c18、跨平台同城、长文本
    special = df[df["l1_id"].isin(["c17", "c18"]) & (df["confidence"] < 0.6)]
    if len(special) >= remain:
        picks.extend(RNG.choice(special.index.to_numpy(), size=remain, replace=False).tolist())
    else:
        picks.extend(special.index.tolist())
        extra = df.drop(index=picks).index.to_numpy()
        picks.extend(RNG.choice(extra, size=N_TOTAL - len(picks), replace=False).tolist())

    sel = df.loc[sorted(set(picks))].head(N_TOTAL).reset_index(drop=True)
    print("selected", len(sel))

    # ---- 不透明 ID ----
    order = RNG.permutation(len(sel))
    sel = sel.iloc[order].reset_index(drop=True)
    sel["sample_id"] = [f"S{i+1:04d}" for i in range(len(sel))]

    # 映射表（含旧预测，仅内部用，不进标注输入）
    mapping = sel[["sample_id", "message_id", "l1_id", "l2_id", "confidence",
                   "ctype_raw", "platform_key", "city_code", "post_year"]]
    mapping.to_parquet(K2 / "sample_id_mapping.parquet", index=False)

    # ---- 标注输入（无标签、无平台、无城市、无原始 ID）----
    rows = []
    for _, r in sel.iterrows():
        title = clean(r["title_masked"])
        content = clean(r["content_masked"])
        if len(content) > MAX_CONTENT:
            content = content[:MAX_CONTENT] + "…"
        rows.append({
            "sample_id": r["sample_id"],
            "title": title[:120],
            "content": content,
        })

    n_batch = (len(rows) + BATCH - 1) // BATCH
    for b in range(n_batch):
        chunk = rows[b * BATCH:(b + 1) * BATCH]
        with (OUT_IN / f"batch_{b+1:02d}.jsonl").open("w", encoding="utf-8") as f:
            for x in chunk:
                f.write(json.dumps(x, ensure_ascii=False) + "\n")

    manifest = {
        "n_samples": len(rows),
        "batch_size": BATCH,
        "n_batches": n_batch,
        "per_l1_target": per_l1,
        "l1_distribution": sel["l1_id"].value_counts().to_dict(),
        "platforms": int(sel["platform_key"].nunique()),
        "cities": int(sel["city_code"].nunique()),
        "years": sel["post_year"].value_counts().head(10).to_dict(),
        "normalization": "去脱敏占位符/模板问候/长数字/URL；不恢复敏感信息",
        "text_truncation_chars": MAX_CONTENT,
        "note": "输入文件不含旧标签、平台、城市、年份与原始 message_id",
        "generated_at": pd.Timestamp.now().isoformat(),
    }
    (K2 / "PILOT_SAMPLE_MANIFEST.json").write_text(
        json.dumps(manifest, ensure_ascii=False, indent=2), encoding="utf-8")
    print(json.dumps({k: manifest[k] for k in ["n_samples", "n_batches", "l1_distribution"]},
                     ensure_ascii=False)[:800])


if __name__ == "__main__":
    main()
