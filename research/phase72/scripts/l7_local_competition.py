"""RADS Phase 7.2 / Gate L7 — 本地 CPU 模型竞争与可比学习曲线（不依赖 GPU）。

背景：GPU 线路（BGE-M3 分类头 / MacBERT-large / Qwen3-Embedding）因实验室服务器凭据
未通过受控渠道提供而阻塞。本脚本在本地用 TF-IDF 特征完成可比的模型竞争与学习曲线，
覆盖一级/二级/三级主标签、次标签多标签与七类诉求性质。

数据口径：
- 训练池 = 全部教师标注中 classification_status=OK 的样本（含 300 条试标，试标属规范开发数据，
  允许进入训练，但不得进入独立测试集）。
- 独立盲测集 07_model_evaluation/INDEPENDENT_TEST_MAPPING.parquet（1,200 条）**未标注**，
  本脚本不使用、也不预测其标签，保持教师标注与独立评价的隔离。
- 验证集 = 固定随机 20%（seed 20261210），所有训练规模在同一验证集上评估，曲线可比。
"""
from __future__ import annotations

import json
import sys
import io
import time
from collections import Counter
from pathlib import Path

import numpy as np
import pandas as pd
from sklearn.feature_extraction.text import TfidfVectorizer
from sklearn.linear_model import LogisticRegression
from sklearn.svm import LinearSVC
from sklearn.metrics import accuracy_score, f1_score, jaccard_score
from sklearn.model_selection import train_test_split
from sklearn.multiclass import OneVsRestClassifier
from sklearn.preprocessing import MultiLabelBinarizer

sys.stdout = io.TextIOWrapper(sys.stdout.buffer, encoding="utf-8")

K = Path(__file__).resolve().parents[1]
A = K / "03_teacher_annotation"
D = K / "04_datasets"
OUT = K / "06_model_training"
CORPUS = K.parents[0] / "phase71_empirical_research/k2_semantic/research_corpus.parquet"
SEED = 20261210
VAL_FRAC = 0.2
SIZES = [3000, 5000, 8000]


def load_rows() -> list[dict]:
    rows = []
    for d in ["output", "output_t1", "output_t2", "output_t3", "output_t4"]:
        for f in sorted((A / d).glob("*.jsonl")):
            for line in f.read_text(encoding="utf-8").splitlines():
                if line.strip():
                    rows.append(json.loads(line))
    return rows


def supported_macro(y, p):
    n = len(y)
    min_n = max(2, n // 20)
    s = pd.Series(y).value_counts()
    keep = set(s[s >= min_n].index)
    idx = [i for i, v in enumerate(y) if v in keep]
    if not idx:
        return 0.0, 0
    return (round(float(f1_score(np.array(y)[idx], np.array(p)[idx],
                                 average="macro", zero_division=0)), 4), len(keep))


def cls_metrics(y, p) -> dict:
    return {
        "accuracy": round(float(accuracy_score(y, p)), 4),
        "macro_f1": round(float(f1_score(y, p, average="macro", zero_division=0)), 4),
        "micro_f1": round(float(f1_score(y, p, average="micro", zero_division=0)), 4),
        "supported_macro_f1": supported_macro(y, p)[0],
        "supported_classes": supported_macro(y, p)[1],
        "train_classes": None,
        "n": int(len(y)),
    }


def fit_predict(model_name, Xtr, ytr, Xva):
    if model_name == "tfidf_lr":
        clf = LogisticRegression(max_iter=1000, C=2.0, n_jobs=-1)
    else:
        clf = LinearSVC(C=1.0)
    clf.fit(Xtr, ytr)
    return clf.predict(Xva), clf


def main() -> None:
    import argparse
    ap = argparse.ArgumentParser()
    ap.add_argument("--val-frac", type=float, default=VAL_FRAC)
    ap.add_argument("--sizes", type=int, nargs="+", default=SIZES)
    ap.add_argument("--tag", default="LOCAL_COMPETITION")
    args = ap.parse_args()
    val_frac = args.val_frac
    sizes = args.sizes
    tag = args.tag
    t0 = time.time()
    rows = [r for r in load_rows() if r["classification_status"] == "OK"]
    # 样本映射分散在各池文件中；ALL_TEACHER_MAPPING.parquet 只覆盖 T1 与试标，
    # 因此这里合并全部可用映射，避免训练集被静默截断。
    maps = [D / "ALL_TEACHER_MAPPING.parquet"] + sorted(D.glob("T*_SAMPLE_MAPPING.parquet"))
    id2msg: dict[str, str] = {}
    for mp_path in maps:
        if not mp_path.exists():
            continue
        mp = pd.read_parquet(mp_path, columns=["sample_id", "message_id"])
        for sid, mid in zip(mp["sample_id"], mp["message_id"]):
            id2msg.setdefault(sid, mid)
    print("mapping sources", [p.name for p in maps if p.exists()], "ids", len(id2msg))
    corp = pd.read_parquet(CORPUS, columns=["message_id", "title_masked", "content_masked"])
    corp["text"] = corp["title_masked"].fillna("") + " " + corp["content_masked"].fillna("")
    msg2text = dict(zip(corp["message_id"], corp["text"]))

    recs = []
    for r in rows:
        mid = id2msg.get(r["sample_id"])
        txt = msg2text.get(mid)
        if not txt:
            continue
        pt = r["primary_topic"]
        recs.append({
            "sample_id": r["sample_id"],
            "text": txt,
            "l1": pt["l1"],
            "l2": pt["l2"],
            "l3": pt["l3"],
            "sec_l2": sorted({s["l2"] for s in r["secondary_topics"] if s["l2"]}),
            "atype": r["appeal_type"],
        })
    df = pd.DataFrame(recs)
    print("usable rows", len(df), "dropped", len(rows) - len(df))

    idx = np.arange(len(df))
    tr_idx, va_idx = train_test_split(idx, test_size=val_frac, random_state=SEED, shuffle=True)
    vec = TfidfVectorizer(max_features=60000, ngram_range=(1, 2), min_df=2, sublinear_tf=True)
    Xtr_all = vec.fit_transform(df["text"].iloc[tr_idx])
    Xva = vec.transform(df["text"].iloc[va_idx])
    print("tfidf", Xtr_all.shape, "val", Xva.shape, "%.1fs" % (time.time() - t0))

    rng = np.random.RandomState(SEED)
    order = rng.permutation(len(tr_idx))

    results = {"meta": {
        "seed": SEED, "val_frac": val_frac, "usable_ok_rows": int(len(df)),
        "train_pool": int(len(tr_idx)), "val": int(len(va_idx)),
        "vectorizer": "TfidfVectorizer(max_features=60000, ngram=(1,2), min_df=2, sublinear_tf)",
        "independent_test": "PENDING (07_model_evaluation 1,200 条未标注，未参与训练与评估)",
        "gpu_models": "NOT_RUN (实验室服务器凭据未通过受控渠道提供)",
    }, "curve": [], "final": {}}

    heads = [("l1", "primary L1"), ("l2", "primary L2"), ("atype", "appeal type")]

    def run(model_name, n_sub):
        sel = order[:n_sub]
        Xtr = Xtr_all[sel]
        ydf = df.iloc[tr_idx[sel]]
        yv = df.iloc[va_idx]
        out = {"model": model_name, "train_n": int(n_sub), "heads": {}}
        preds = {}
        for col in ["l1", "l2", "atype", "l3"]:
            mtr = ydf[col].notna().values
            mva = yv[col].notna().values
            if mtr.sum() < 50 or mva.sum() == 0:
                continue
            ytr = ydf[col].values[mtr]
            if len(set(ytr)) < 2:
                continue
            p, _ = fit_predict(model_name, Xtr[mtr], ytr, Xva[mva])
            m = cls_metrics(list(yv[col].values[mva]), list(p))
            m["train_classes"] = int(len(set(ytr)))
            m["n"] = int(mva.sum())
            out["heads"][col] = m
            preds[col] = (mva, p)
        # 次标签多标签（L2 级）
        mlb = MultiLabelBinarizer()
        Ytr = mlb.fit_transform(ydf["sec_l2"].tolist())
        Yva = mlb.transform(yv["sec_l2"].tolist())
        ovr = OneVsRestClassifier(LogisticRegression(max_iter=1000, C=2.0, n_jobs=-1))
        ovr.fit(Xtr, Ytr)
        P = ovr.predict(Xva)
        out["heads"]["secondary_l2"] = {
            "micro_f1": round(float(f1_score(Yva, P, average="micro", zero_division=0)), 4),
            "macro_f1": round(float(f1_score(Yva, P, average="macro", zero_division=0)), 4),
            "jaccard": round(float(jaccard_score(Yva, P, average="samples", zero_division=0)), 4),
            "labels": int(len(mlb.classes_)),
            "n": int(len(yv)),
        }
        # 层级合法性：L1 预测与 L2 预测的父级是否一致（仅在两者都有预测的验证样本上）
        if "l1" in preds and "l2" in preds:
            (m1, p1), (m2, p2) = preds["l1"], preds["l2"]
            both = m1 & m2
            if both.sum() > 0:
                idx1 = {i: v for i, v in zip(np.flatnonzero(m1), p1)}
                idx2 = {i: v for i, v in zip(np.flatnonzero(m2), p2)}
                common = [i for i in idx1 if i in idx2]
                valid = sum(1 for i in common if idx2[i] and idx2[i].startswith(idx1[i]))
                out["hierarchy_consistency"] = round(valid / len(common), 4) if common else None
                out["hierarchy_n"] = int(len(common))
        return out

    for model_name in ["tfidf_lr", "tfidf_linearsvc"]:
        for n in sizes:
            if n > len(tr_idx):
                continue
            r = run(model_name, n)
            results["curve"].append(r)
            print(model_name, n, {k: v.get("accuracy", v.get("micro_f1")) for k, v in r["heads"].items()},
                  "hier", r.get("hierarchy_consistency"), "%.0fs" % (time.time() - t0))
        full = run(model_name, len(tr_idx))
        results["final"][model_name] = full
        print("FINAL", model_name, len(tr_idx),
              {k: v.get("accuracy", v.get("micro_f1")) for k, v in full["heads"].items()},
              "hier", full.get("hierarchy_consistency"), "%.0fs" % (time.time() - t0))

    OUT.mkdir(exist_ok=True)
    (OUT / f"{tag}_RESULTS.json").write_text(
        json.dumps(results, ensure_ascii=False, indent=2), encoding="utf-8")

    lines = ["# Phase 7.2 本地模型竞争与学习曲线（CPU，TF-IDF 特征）", "",
             f"- 训练池 {results['meta']['train_pool']} 条 / 固定验证集 {results['meta']['val']} 条（seed {SEED}）",
             "- 独立盲测集 1,200 条：PENDING（未标注，未参与训练与评估）",
             "- BGE-M3 / MacBERT-large / Qwen3-Embedding：NOT_RUN（GPU 凭据未通过受控渠道提供）", "",
             "## 学习曲线（同一验证集）", "",
             "| 模型 | 训练量 | L1 acc | L1 macro-F1 | L2 acc | L2 macro-F1 | L3 acc | 性质 acc | 次标签 micro-F1 | 层级一致率 |",
             "|---|---|---|---|---|---|---|---|---|---|"]
    for r in results["curve"]:
        h = r["heads"]
        lines.append("| {} | {} | {} | {} | {} | {} | {} | {} | {} | {} |".format(
            r["model"], r["train_n"],
            h.get("l1", {}).get("accuracy", "-"), h.get("l1", {}).get("macro_f1", "-"),
            h.get("l2", {}).get("accuracy", "-"), h.get("l2", {}).get("macro_f1", "-"),
            h.get("l3", {}).get("accuracy", "-"), h.get("atype", {}).get("accuracy", "-"),
            h.get("secondary_l2", {}).get("micro_f1", "-"),
            r.get("hierarchy_consistency", "-")))
    lines += ["", "## 全量训练（最终规模）", "",
              "| 模型 | L1 acc/macro-F1 | L2 acc/macro-F1 | L3 acc/macro-F1 | 性质 acc/macro-F1 | 次标签 micro-F1/Jaccard | 层级一致率 |",
              "|---|---|---|---|---|---|---|"]
    for mn, r in results["final"].items():
        h = r["heads"]
        def pair(c):
            return f"{h.get(c, {}).get('accuracy', '-')}/{h.get(c, {}).get('macro_f1', '-')}"
        s = h.get("secondary_l2", {})
        lines.append("| {} | {} | {} | {} | {} | {}/{} | {} |".format(
            mn, pair("l1"), pair("l2"), pair("l3"), pair("atype"),
            s.get("micro_f1", "-"), s.get("jaccard", "-"), r.get("hierarchy_consistency", "-")))
    lines += ["", "## 口径说明", "",
              "- 所有规模共用同一验证集，曲线可比；训练子集为训练池随机累积前缀。",
              "- L3 头仅在有三级标注的样本上训练与评估。",
              "- 次标签为 L2 级多标签（OneVsRest + LR）。",
              "- 本表不含独立盲测与人工金标结论；人工金标保持 PENDING_MANUAL_VALIDATION。"]
    (OUT / f"{tag}_REPORT.md").write_text("\n".join(lines) + "\n", encoding="utf-8")
    print("done %.0fs" % (time.time() - t0))


if __name__ == "__main__":
    main()
