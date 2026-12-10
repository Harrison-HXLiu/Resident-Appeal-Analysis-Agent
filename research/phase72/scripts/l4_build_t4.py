"""RADS Phase 7.2 / Gate L4 — T4 训练样本池构建（接续 T3 已标注池）。

T2 池（2,091 条）已由主会话 MiniMax-M4 全部标注完成，合规总量 4,548 条，
距 8,300 目标仍差 3,752 条。本脚本在研究语料池（93,637）内排除全部已标注
message_id（300 试标 + 2,157 T1 + 2,091 T2）后，按相同配比重新抽样：

  30% 类别均衡 / 25% 聚类代表 / 20% 跨领域困难 / 15% 随机基础 / 10% 性质冲突与长尾

并控制单城 5%、单平台 15%、单年度 20% 的集中度上限。
"""
from __future__ import annotations

import hashlib
import json
import re
from pathlib import Path

import numpy as np
import pandas as pd

ROOT = Path(r"E:\居民政治诉求分析AGENT")
P72 = ROOT / "02_ACTIVE/phase72_teacher_multilabel"
CORPUS = ROOT / "02_ACTIVE/phase71_empirical_research/k2_semantic/research_corpus.parquet"
CLUSTER = ROOT / "02_ACTIVE/phase71_empirical_research/k7_gpu/outputs/cluster_assignments.parquet"
DONE = P72 / "04_datasets/ALL_TEACHER_MAPPING.parquet"
DONE_T2 = P72 / "04_datasets/T2_SAMPLE_MAPPING.parquet"
DONE_T3 = P72 / "04_datasets/T3_SAMPLE_MAPPING.parquet"
OUT_DIR = P72 / "03_teacher_annotation/input_batches_t4"

N_TRAIN = 2000
BATCH = 50
SEED = 20261219
RNG = np.random.default_rng(SEED)

NOISE = re.compile(r"(网友[:：]?|尊敬的领导|您好[!！,，]?|谢谢[!！]?|[Xx]{2,}|\[.*?\]|\d{6,}|https?://\S+)")
MAX_CHARS = 2000


def clean(t) -> str:
    t = NOISE.sub(" ", str(t))
    return re.sub(r"\s+", " ", t).strip()


def sig(s: str) -> str:
    return hashlib.md5(re.sub(r"\s+", "", s)[:60].encode("utf-8")).hexdigest()


def cap_share(df: pd.DataFrame, col: str, max_share: float, n: int) -> pd.DataFrame:
    cap = max(1, int(n * max_share))
    keep, counts = [], {}
    for idx, v in zip(df.index, df[col]):
        c = counts.get(v, 0)
        if c < cap:
            keep.append(idx)
            counts[v] = c + 1
    return df.loc[keep]


def main() -> None:
    OUT_DIR.mkdir(parents=True, exist_ok=True)

    done_ids = set(pd.read_parquet(DONE)["message_id"]) | set(pd.read_parquet(DONE_T2)["message_id"]) | set(pd.read_parquet(DONE_T3)["message_id"])
    corpus = pd.read_parquet(CORPUS)
    print("corpus:", len(corpus), "| already annotated:", len(done_ids))
    corpus = corpus[~corpus["message_id"].isin(done_ids)].reset_index(drop=True)
    print("pool after excluding annotated:", len(corpus))

    clus = pd.read_parquet(CLUSTER, columns=["message_id", "cluster", "centroid_dist"])
    corpus = corpus.merge(clus, on="message_id", how="left")
    corpus["text_sig"] = corpus["title_masked"].fillna("") + corpus["content_masked"].fillna("")
    corpus["sig"] = corpus["text_sig"].map(sig)
    corpus = corpus.drop_duplicates(subset=["sig"]).reset_index(drop=True)
    print("after near-dup removal:", len(corpus))

    def take(mask, n, tag):
        sub = corpus[mask]
        if len(sub) == 0:
            return corpus.head(0).assign(component=tag)
        idx = RNG.choice(len(sub), size=min(n, len(sub)), replace=False)
        return sub.iloc[idx].assign(component=tag)

    n_bal = int(N_TRAIN * 0.30)
    l2_groups = [g for _, g in corpus.groupby("l2_id")]
    per = max(1, n_bal // max(1, len(l2_groups)))
    bal = pd.concat([g.sample(n=min(per, len(g)), random_state=SEED) for g in l2_groups])
    bal = bal.head(n_bal).assign(component="CLASS_BALANCED")

    n_clu = int(N_TRAIN * 0.25)
    clu = (corpus[corpus["centroid_dist"].notna()]
           .sort_values("centroid_dist")
           .groupby(["l1_id", "cluster"]).head(3))
    clu = clu.sample(n=min(n_clu, len(clu)), random_state=SEED).assign(component="CLUSTER_REP")

    n_hard = int(N_TRAIN * 0.20)
    hard = take(corpus["confidence"] < 0.5, n_hard, "CROSS_DOMAIN_HARD")

    n_base = int(N_TRAIN * 0.15)
    base = take(pd.Series(True, index=corpus.index), n_base, "RANDOM_BASE")

    n_tail = int(N_TRAIN * 0.10)
    tail = take(corpus["l1_id"].isin(["c18", "c17"]) | corpus["ctype_raw"].isna(),
                n_tail, "TYPE_CONFLICT_LONGTAIL")

    sel = pd.concat([bal, clu, hard, base, tail], ignore_index=True)
    sel = sel.drop_duplicates(subset=["message_id"]).reset_index(drop=True)
    print("components:", sel["component"].value_counts().to_dict(), "->", len(sel))

    sel = cap_share(sel, "city_code", 0.05, N_TRAIN)
    sel = cap_share(sel, "platform_key", 0.15, N_TRAIN)
    sel = cap_share(sel, "post_year", 0.20, N_TRAIN)
    sel = sel.head(N_TRAIN).reset_index(drop=True)
    print("final T4 sample:", len(sel))

    sel["sample_id"] = [f"W{i+1:05d}" for i in range(len(sel))]
    sel[["sample_id", "message_id", "l1_id", "l2_id", "confidence", "ctype_raw",
         "platform_key", "city_code", "post_year", "component", "cluster"]].to_parquet(
        P72 / "04_datasets/T4_SAMPLE_MAPPING.parquet", index=False)

    rows = []
    for _, r in sel.iterrows():
        c = clean(r["content_masked"])
        if len(c) > MAX_CHARS:
            c = c[:MAX_CHARS] + "…"
        rows.append({"sample_id": r["sample_id"],
                     "title": clean(r["title_masked"])[:120], "content": c})

    nbatch = (len(rows) + BATCH - 1) // BATCH
    for b in range(nbatch):
        with (OUT_DIR / f"t4_batch_{b+1:02d}.jsonl").open("w", encoding="utf-8") as f:
            for x in rows[b * BATCH:(b + 1) * BATCH]:
                f.write(json.dumps(x, ensure_ascii=False) + "\n")

    man = {"n": int(len(sel)), "batches": nbatch, "batch_size": BATCH, "seed": SEED,
           "components": sel["component"].value_counts().to_dict(),
           "l2_covered": int(sel["l2_id"].nunique()),
           "city_top5_share": float(sel["city_code"].value_counts().head(5).sum() / len(sel)),
           "platform_top5_share": float(sel["platform_key"].value_counts().head(5).sum() / len(sel)),
           "excluded": "300 试标 + 2,157 T1 + 2,091 T2 + 2,677 T3 已标注 message_id、近重复文本"}
    (P72 / "04_datasets/T4_SAMPLE_MANIFEST.json").write_text(
        json.dumps(man, ensure_ascii=False, indent=2), encoding="utf-8")
    print("written", nbatch, "batches to", OUT_DIR)


if __name__ == "__main__":
    main()
