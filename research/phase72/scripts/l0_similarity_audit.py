"""RADS Phase 7.2 / Gate L0.1 — 语义相似度的方法学复核。

负责人指出：质心相似度高只说明语义表示接近，不能直接证明分类错误/类别吸收/标签重叠。
本脚本给出四组证据，避免把"表示接近"误读为"标签重叠"：

1) 153 组一级质心余弦的分布（不是只看 Top5）
2) 类内 vs 类间相似度（以 L2 为单位，样本对）
3) 全局中心化前后质心相似度变化
4) 20k 样本的 kNN 跨一级邻居比例（按平台/城市分层的近似）

全部基于已有 93,637 条向量，不重新编码。
"""
from __future__ import annotations

import json
import time
from pathlib import Path

import numpy as np
import pandas as pd

import os

ROOT = Path(os.environ.get("RADS_ROOT", r"E:\居民政治诉求分析AGENT"))
SRC_NPY = Path(os.environ.get(
    "RADS_EMB",
    str(ROOT / "02_ACTIVE/phase71_empirical_research/k7_gpu/outputs/embeddings_fp16.npy")))
META = Path(os.environ.get(
    "RADS_META",
    str(ROOT / "02_ACTIVE/phase71_empirical_research/k7_gpu/outputs/cluster_assignments.parquet")))
OUT = Path(os.environ.get(
    "RADS_OUT", str(ROOT / "02_ACTIVE/phase72_teacher_multilabel/01_takeover")))
OUT.mkdir(parents=True, exist_ok=True)

RNG = np.random.default_rng(20261210)


def cos(a: np.ndarray, b: np.ndarray) -> float:
    return float(np.dot(a, b) / (np.linalg.norm(a) * np.linalg.norm(b) + 1e-9))


def main() -> None:
    t0 = time.time()
    X = np.load(SRC_NPY).astype(np.float32)
    meta = pd.read_parquet(META, columns=["l1_id", "l2_id", "platform_key", "city_code"])
    L1 = meta["l1_id"].fillna("").to_numpy(dtype=object)
    L2 = meta["l2_id"].fillna("").to_numpy(dtype=object)
    n = len(X)
    assert len(meta) == n, (len(meta), n)

    # 归一化
    X = X / (np.linalg.norm(X, axis=1, keepdims=True) + 1e-9)

    # ---- 1) 153 组一级质心余弦分布 ----
    l1s = sorted(set(x for x in L1 if x))
    cent = {}
    sizes = {}
    for a in l1s:
        idx = np.where(L1 == a)[0]
        sizes[a] = len(idx)
        cent[a] = X[idx].mean(axis=0)
        cent[a] /= np.linalg.norm(cent[a]) + 1e-9
    pairs = []
    for i, a in enumerate(l1s):
        for b in l1s[i + 1:]:
            pairs.append({"l1_a": a, "l1_b": b, "cosine": round(cos(cent[a], cent[b]), 4)})
    pv = np.array([p["cosine"] for p in pairs])
    dist = {
        "n_pairs": int(len(pairs)),
        "min": round(float(pv.min()), 4), "p25": round(float(np.quantile(pv, .25)), 4),
        "median": round(float(np.median(pv)), 4), "p75": round(float(np.quantile(pv, .75)), 4),
        "max": round(float(pv.max()), 4), "mean": round(float(pv.mean()), 4),
        "top10": sorted(pairs, key=lambda x: -x["cosine"])[:10],
        "bottom5": sorted(pairs, key=lambda x: x["cosine"])[:5],
    }

    # ---- 2) 类内 vs 类间（L2 为单位） ----
    # 每个 L2 抽最多 40 条，计算类内平均余弦；再抽不同 L2 的跨类对
    l2s = [x for x in set(L2) if x]
    intra = []
    picks = {}
    for b in l2s:
        idx = np.where(L2 == b)[0]
        if len(idx) < 5:
            continue
        pick = RNG.choice(idx, size=min(40, len(idx)), replace=False)
        picks[b] = pick
        S = X[pick] @ X[pick].T
        m = S[np.triu_indices(len(pick), k=1)]
        intra.append(float(m.mean()))
    inter = []
    lb = list(picks)
    for _ in range(4000):
        a, b = RNG.choice(lb, 2, replace=False)
        ia = RNG.choice(picks[a]); ib = RNG.choice(picks[b])
        inter.append(float(X[ia] @ X[ib]))
    intra = np.array(intra); inter = np.array(inter)
    sep = {
        "l2_units": int(len(intra)),
        "intra_mean": round(float(intra.mean()), 4),
        "intra_p25": round(float(np.quantile(intra, .25)), 4),
        "intra_p75": round(float(np.quantile(intra, .75)), 4),
        "inter_mean": round(float(inter.mean()), 4),
        "inter_p25": round(float(np.quantile(inter, .25)), 4),
        "inter_p75": round(float(np.quantile(inter, .75)), 4),
        "gap": round(float(intra.mean() - inter.mean()), 4),
        "separation_ratio": round(float(intra.mean() / (inter.mean() + 1e-9)), 3),
    }

    # ---- 3) 全局中心化前后 ----
    gm = X.mean(axis=0); gm /= np.linalg.norm(gm) + 1e-9
    cent_c = {}
    for a in l1s:
        idx = np.where(L1 == a)[0]
        v = X[idx].mean(axis=0) - gm
        cent_c[a] = v / (np.linalg.norm(v) + 1e-9)
    pairs_c = []
    for i, a in enumerate(l1s):
        for b in l1s[i + 1:]:
            pairs_c.append({"l1_a": a, "l1_b": b, "cosine": round(cos(cent_c[a], cent_c[b]), 4)})
    pc = np.array([p["cosine"] for p in pairs_c])
    center = {
        "before": {"mean": round(float(pv.mean()), 4), "median": round(float(np.median(pv)), 4),
                   "max": round(float(pv.max()), 4), "min": round(float(pv.min()), 4)},
        "after": {"mean": round(float(pc.mean()), 4), "median": round(float(np.median(pc)), 4),
                  "max": round(float(pc.max()), 4), "min": round(float(pc.min()), 4)},
        "top10_after": sorted(pairs_c, key=lambda x: -x["cosine"])[:10],
        "interpretation": "中心化会抬高所有余弦（各向异性），因此相似度绝对值必须在同一处理下比较",
    }

    # ---- 4) kNN 跨一级邻居比例（20k 抽样） ----
    samp = RNG.choice(n, size=min(20000, n), replace=False)
    Q = X[samp]
    Y = L1[samp]
    K = 20
    cross = np.zeros(len(samp), dtype=np.float32)
    batch = 2000
    for s in range(0, len(samp), batch):
        q = Q[s:s + batch]
        sims = q @ X.T
        for r in range(len(q)):
            sims[r, samp[s + r]] = -2.0   # 排除自己
        top = np.argpartition(-sims, K, axis=1)[:, :K]
        same = (L1[top] == Y[s:s + batch, None]).sum(axis=1)
        cross[s:s + batch] = 1.0 - same / K
    knn = {
        "sample": int(len(samp)), "k": K,
        "cross_l1_ratio_mean": round(float(cross.mean()), 4),
        "cross_l1_ratio_p25": round(float(np.quantile(cross, .25)), 4),
        "cross_l1_ratio_p75": round(float(np.quantile(cross, .75)), 4),
        "note": "跨一级邻居比例高说明向量空间里领域界限模糊，但不等同标签定义错误；"
                "必须结合教师标注判断",
    }

    rep = {
        "generated_at": pd.Timestamp.now().isoformat(),
        "n_vectors": int(n), "dim": int(X.shape[1]),
        "l1_sizes": {k: int(v) for k, v in sizes.items()},
        "centroid_pairs_153": dist,
        "intra_vs_inter_L2": sep,
        "centering_effect": center,
        "knn_cross_domain": knn,
        "method_note": "本报告只描述语义表示结构；类别是否应合并/拆分，必须由教师标注与定义审查决定",
        "elapsed_s": round(time.time() - t0, 1),
    }
    (OUT / "SIMILARITY_METHOD_AUDIT.json").write_text(
        json.dumps(rep, ensure_ascii=False, indent=2), encoding="utf-8")
    pd.DataFrame(pairs).to_csv(OUT / "L1_CENTROID_153_PAIRS.csv", index=False, encoding="utf-8-sig")
    print(json.dumps({k: rep[k] for k in ["centroid_pairs_153", "intra_vs_inter_L2",
                                          "knn_cross_domain"]}, ensure_ascii=False, indent=1)[:1800])


if __name__ == "__main__":
    main()
