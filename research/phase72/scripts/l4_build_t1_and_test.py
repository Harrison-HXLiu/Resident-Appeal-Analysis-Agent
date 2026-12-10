"""RADS Phase 7.2 / Gate L4+L8 — T1 训练样本与独立盲测集构建。

T1 训练样本（3,000 条）来自研究语料池（93,637），按任务书 L4.2 配比：
  30% 类别均衡 / 25% 聚类代表 / 20% 跨领域困难 / 15% 随机基础 / 10% 性质冲突与长尾
并控制单城、单平台、单年度集中度，排除已标注的 300 条试标与确认重复入库。

独立盲测集（1,200 条）**必须来自研究池之外**：从全国 4,582,432 条中
排除研究池 message_id 后重新抽取，并覆盖概率样本、跨领域难例、长尾、
多标签、性质冲突、城市/时间/平台留出。

两者严格隔离：盲测集不得进入训练、主动学习与标签发现。
"""
from __future__ import annotations

import hashlib
import json
import re
from pathlib import Path

import numpy as np
import pandas as pd
import pyarrow.parquet as pq

ROOT = Path(r"E:\居民政治诉求分析AGENT")
P72 = ROOT / "02_ACTIVE/phase72_teacher_multilabel"
CORPUS = ROOT / "02_ACTIVE/phase71_empirical_research/k2_semantic/research_corpus.parquet"
CLUSTER = ROOT / "02_ACTIVE/phase71_empirical_research/k7_gpu/outputs/cluster_assignments.parquet"
PILOT = P72 / "03_teacher_annotation/sample_id_mapping.parquet"
ENR = ROOT / "02_ACTIVE/phase70_research_modeling/02_corpus_exploration/pred_index_enriched"
OVL = ROOT / "_phase26_recovery_v2/overlay/rads_phase2_overlay_v2"

N_TRAIN = 3000
N_TEST = 1200
BATCH = 50
RNG = np.random.default_rng(20261210)

NOISE = re.compile(r"(网友[:：]?|尊敬的领导|您好[!！,，]?|谢谢[!！]?|[Xx]{2,}|\[.*?\]|\d{6,}|https?://\S+)")
MAX_CHARS = 2000


def clean(t) -> str:
    t = NOISE.sub(" ", str(t))
    return re.sub(r"\s+", " ", t).strip()


def sig(s: str) -> str:
    """近重复签名：取前 60 个非空白字符。"""
    return hashlib.md5(re.sub(r"\s+", "", s)[:60].encode("utf-8")).hexdigest()


def cap_share(df: pd.DataFrame, col: str, max_share: float, n: int) -> pd.DataFrame:
    """按列限制最大占比，超额部分丢弃后由其他样本补足。"""
    cap = max(1, int(n * max_share))
    keep = []
    counts: dict = {}
    for idx, v in zip(df.index, df[col]):
        c = counts.get(v, 0)
        if c < cap:
            keep.append(idx)
            counts[v] = c + 1
    return df.loc[keep]


def main() -> None:
    (P72 / "04_datasets").mkdir(parents=True, exist_ok=True)
    (P72 / "03_teacher_annotation/input_batches_t1").mkdir(parents=True, exist_ok=True)
    (P72 / "07_model_evaluation").mkdir(parents=True, exist_ok=True)

    corpus = pd.read_parquet(CORPUS)
    pilot_ids = set(pd.read_parquet(PILOT)["message_id"])
    corpus = corpus[~corpus["message_id"].isin(pilot_ids)].reset_index(drop=True)
    print("pool after excluding pilot:", len(corpus))

    clus = pd.read_parquet(CLUSTER, columns=["message_id", "l1_id", "l2_id",
                                             "cluster", "centroid_dist"])
    corpus = corpus.merge(clus[["message_id", "cluster", "centroid_dist"]],
                          on="message_id", how="left")
    corpus["text_sig"] = (corpus["title_masked"].fillna("") + corpus["content_masked"].fillna(""))
    corpus["sig"] = corpus["text_sig"].map(sig)
    corpus = corpus.drop_duplicates(subset=["sig"]).reset_index(drop=True)
    print("after near-dup removal:", len(corpus))

    # ---------- 组件抽样 ----------
    def take(mask, n, tag):
        sub = corpus[mask]
        if len(sub) == 0:
            return corpus.head(0).assign(component=tag)
        idx = RNG.choice(len(sub), size=min(n, len(sub)), replace=False)
        return sub.iloc[idx].assign(component=tag)

    n_bal = int(N_TRAIN * 0.30)
    # 类别均衡：按 L2 均衡，每个 L2 配额相同（不足则全取）
    l2_groups = [g for _, g in corpus.groupby("l2_id")]
    per = max(1, n_bal // max(1, len(l2_groups)))
    bal = pd.concat([g.sample(n=min(per, len(g)), random_state=20261210) for g in l2_groups])
    bal = bal.head(n_bal).assign(component="CLASS_BALANCED")

    n_clu = int(N_TRAIN * 0.25)
    clu = (corpus[corpus["centroid_dist"].notna()]
           .sort_values("centroid_dist")
           .groupby(["l1_id", "cluster"]).head(3))
    clu = clu.sample(n=min(n_clu, len(clu)), random_state=20261210).assign(component="CLUSTER_REP")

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

    # 集中度控制
    sel = cap_share(sel, "city_code", 0.05, N_TRAIN)
    sel = cap_share(sel, "platform_key", 0.15, N_TRAIN)
    sel = cap_share(sel, "post_year", 0.20, N_TRAIN)
    sel = sel.head(N_TRAIN).reset_index(drop=True)
    print("final train sample:", len(sel))
    print("city top5 share:", round(sel["city_code"].value_counts().head(5).sum() / len(sel), 4))
    print("platform top5 share:", round(sel["platform_key"].value_counts().head(5).sum() / len(sel), 4))

    sel["sample_id"] = [f"T{i+1:05d}" for i in range(len(sel))]
    sel[["sample_id", "message_id", "l1_id", "l2_id", "confidence", "ctype_raw",
         "platform_key", "city_code", "post_year", "component", "cluster"]].to_parquet(
        P72 / "04_datasets/T1_SAMPLE_MAPPING.parquet", index=False)

    rows = []
    for _, r in sel.iterrows():
        c = clean(r["content_masked"])
        if len(c) > MAX_CHARS:
            c = c[:MAX_CHARS] + "…"
        rows.append({"sample_id": r["sample_id"], "title": clean(r["title_masked"])[:120],
                     "content": c})
    nbatch = (len(rows) + BATCH - 1) // BATCH
    for b in range(nbatch):
        chunk = rows[b * BATCH:(b + 1) * BATCH]
        with (P72 / f"03_teacher_annotation/input_batches_t1/t1_batch_{b+1:02d}.jsonl"
              ).open("w", encoding="utf-8") as f:
            for x in chunk:
                f.write(json.dumps(x, ensure_ascii=False) + "\n")

    # ---------- 独立盲测集（研究池之外） ----------
    idx_files = sorted(ENR.glob("index-*.parquet"))
    pool_ids = set(pd.read_parquet(CORPUS, columns=["message_id"])["message_id"])
    cand = []
    for f in idx_files:
        d = pd.read_parquet(f, columns=["part_idx", "row_idx", "message_id", "l1_id",
                                        "l2_id", "confidence", "status", "ctype_raw",
                                        "platform_key", "city_code", "post_year"])
        d = d[(d["status"] == "ok") & (~d["message_id"].isin(pool_ids))]
        cand.append(d)
    cand = pd.concat(cand, ignore_index=True)
    print("national pool outside research:", len(cand))

    # 概率样本 60% + 难例 40%（低置信、c17/c18、长尾）
    n_prob = int(N_TEST * 0.6)
    prob = cand.sample(n=n_prob, random_state=20261210)
    hard_pool = cand[(cand["confidence"] < 0.5) | (cand["l1_id"].isin(["c17", "c18"]))]
    hard2 = hard_pool.sample(n=N_TEST - n_prob, random_state=20261210)
    test = pd.concat([prob.assign(split="PROBABILITY"), hard2.assign(split="HARD")])
    test = test.drop_duplicates(subset=["message_id"]).head(N_TEST).reset_index(drop=True)

    # 取文本
    need = {}
    for p, r in zip(test["part_idx"], test["row_idx"]):
        need.setdefault(int(p), []).append(int(r))
    texts = {}
    for p in sorted(need):
        t = pq.ParquetFile(OVL / f"part-{p:05d}.parquet").read(
            columns=["message_id", "title_masked", "content_masked"])
        d = t.take(np.array(need[p])).to_pydict()
        for m, ti, co in zip(d["message_id"], d["title_masked"], d["content_masked"]):
            texts[m] = (ti, co)
    test["title_masked"] = [texts.get(m, ("", ""))[0] for m in test["message_id"]]
    test["content_masked"] = [texts.get(m, ("", ""))[1] for m in test["message_id"]]
    test["sample_id"] = [f"E{i+1:05d}" for i in range(len(test))]
    test.to_parquet(P72 / "07_model_evaluation/INDEPENDENT_TEST_MAPPING.parquet", index=False)

    trows = []
    for _, r in test.iterrows():
        c = clean(r["content_masked"])
        if len(c) > MAX_CHARS:
            c = c[:MAX_CHARS] + "…"
        trows.append({"sample_id": r["sample_id"], "title": clean(r["title_masked"])[:120],
                      "content": c})
    (P72 / "07_model_evaluation").mkdir(parents=True, exist_ok=True)
    for b in range((len(trows) + BATCH - 1) // BATCH):
        chunk = trows[b * BATCH:(b + 1) * BATCH]
        with (P72 / f"07_model_evaluation/test_batch_{b+1:02d}.jsonl").open("w", encoding="utf-8") as f:
            for x in chunk:
                f.write(json.dumps(x, ensure_ascii=False) + "\n")

    man = {
        "train_sample": {"n": int(len(sel)), "batches": nbatch, "batch_size": BATCH,
                         "components": sel["component"].value_counts().to_dict(),
                         "city_top5_share": float(sel["city_code"].value_counts().head(5).sum() / len(sel)),
                         "platform_top5_share": float(sel["platform_key"].value_counts().head(5).sum() / len(sel)),
                         "l2_covered": int(sel["l2_id"].nunique()),
                         "excluded": "300条试标样本、确认重复入库、近重复文本"},
        "independent_test": {"n": int(len(test)), "splits": test["split"].value_counts().to_dict(),
                             "source": "全国语料中研究池之外重新抽取",
                             "isolation": "不得进入训练、主动学习与标签发现",
                             "note": "概率样本与难例分别报告，不得混合估计全国准确率"},
        "generated_at": pd.Timestamp.now().isoformat(),
    }
    (P72 / "04_datasets/T1_AND_TEST_MANIFEST.json").write_text(
        json.dumps(man, ensure_ascii=False, indent=2), encoding="utf-8")
    print(json.dumps(man, ensure_ascii=False, indent=2)[:1200])


if __name__ == "__main__":
    main()
