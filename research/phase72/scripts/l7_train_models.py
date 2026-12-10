"""RADS Phase 7.2 / Gate L7 — 模型竞争训练与评价（复用已有 BGE-M3 向量）。

任务：主标签 L1/L2/L3、次标签多标签、诉求性质七类。
模型：M0 TF-IDF+LR；M1 冻结 BGE-M3 + 分类头。
评价：Accuracy / Macro-F1 / Micro-F1 / 支持类别 Macro-F1 / 层级路径准确率 /
      次标签 Micro-F1 与 Jaccard / 性质 Macro-F1 / 非法层级数 / ECE。
数据：教师标注（300 试标 + T1），按 message_id 复用已有 93,637 条 1024 维向量。
测试：独立盲测集在训练脚本外单独评估，本脚本只做 train/val。
"""
from __future__ import annotations

import argparse
import json
import time
from collections import Counter
from pathlib import Path

import numpy as np
import pandas as pd
from scipy.sparse import hstack
from sklearn.feature_extraction.text import TfidfVectorizer
from sklearn.linear_model import LogisticRegression
from sklearn.metrics import accuracy_score, f1_score, jaccard_score
from sklearn.model_selection import train_test_split
from sklearn.multiclass import OneVsRestClassifier
from sklearn.preprocessing import MultiLabelBinarizer, normalize

EMB = Path("/ssd/cty/k2/outputs/bge_m3_512")
OUT = Path("/ssd/cty/l7")
OUT.mkdir(parents=True, exist_ok=True)


def metrics(y, p) -> dict:
    return {"accuracy": round(float(accuracy_score(y, p)), 4),
            "macro_f1": round(float(f1_score(y, p, average="macro", zero_division=0)), 4),
            "micro_f1": round(float(f1_score(y, p, average="micro", zero_division=0)), 4),
            "n": int(len(y))}


def supported_macro(y, p, min_n=None) -> tuple[float, int, int]:
    n = len(y)
    if min_n is None:
        min_n = max(2, n // 20)
    s = pd.Series(y).value_counts()
    keep = set(s[s >= min_n].index)
    idx = [i for i, v in enumerate(y) if v in keep]
    if not idx:
        return 0.0, 0, min_n
    return (round(float(f1_score(np.array(y)[idx], np.array(p)[idx],
                                 average="macro", zero_division=0)), 4), len(keep), min_n)


def ece(y, prob, bins=10) -> float:
    conf = prob.max(axis=1)
    pred = prob.argmax(axis=1)
    correct = (pred == np.array(y)).astype(float)
    edges = np.linspace(0, 1, bins + 1)
    e = 0.0
    for i in range(bins):
        m = (conf >= edges[i]) & (conf < edges[i + 1])
        if m.sum() > 0:
            e += abs(correct[m].mean() - conf[m].mean()) * m.mean()
    return round(float(e), 4)


def load_annotations(paths) -> list[dict]:
    rows = []
    for p in paths:
        rows += [json.loads(x) for x in Path(p).read_text(encoding="utf-8").splitlines() if x.strip()]
    return rows


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--ann", nargs="+", required=True)
    ap.add_argument("--mapping", required=True)
    ap.add_argument("--tag", default="run")
    ap.add_argument("--seed", type=int, default=20261210)
    args = ap.parse_args()

    t0 = time.time()
    ann = load_annotations(args.ann)
    ok = [r for r in ann if r["classification_status"] == "OK"]
    print(f"annotations={len(ann)} ok={len(ok)}", flush=True)

    mp = pd.read_parquet(args.mapping)
    id2msg = dict(zip(mp["sample_id"], mp["message_id"]))
    meta = pd.read_parquet(EMB / "meta.parquet")
    msg2row = {m: i for i, m in enumerate(meta["message_id"])}
    X_all = np.load(EMB / "embeddings_fp16.npy")

    rows = []
    for r in ok:
        m = id2msg.get(r["sample_id"])
        if m is None or m not in msg2row:
            continue
        rows.append((msg2row[m], r))
    print(f"matched to embeddings: {len(rows)}", flush=True)
    idx = np.array([i for i, _ in rows])
    R = [r for _, r in rows]

    X_emb = normalize(X_all[idx].astype(np.float32))
    y1 = [r["primary_topic"]["l1"] for r in R]
    y2 = [r["primary_topic"]["l2"] or "__L1ONLY__" for r in R]
    y3 = [r["primary_topic"]["l3"] or "__NONE__" for r in R]
    ytype = [r["appeal_type"] for r in R]
    ysec = [[s["l2"] or s["l1"] for s in r["secondary_topics"]] for r in R]

    tr, va = train_test_split(np.arange(len(R)), test_size=0.2, random_state=args.seed,
                              stratify=y1 if min(Counter(y1).values()) > 1 else None)
    report = {"tag": args.tag, "n_train": int(len(tr)), "n_val": int(len(va)),
              "n_labels": len(R), "seed": args.seed}

    # ---------- M1: 冻结 BGE-M3 + 线性头 ----------
    m1 = {}
    for name, y in (("l1", y1), ("l2", y2), ("l3", y3), ("type", ytype)):
        ytr = np.array(y)[tr]
        yva = np.array(y)[va]
        if name == "l3":
            # L3 只在真实有 L3 的样本上评估，避免 __NONE__ 多数类虚高
            mtr = np.array(y3)[tr] != "__NONE__"
            mva = np.array(y3)[va] != "__NONE__"
            if mtr.sum() < 20 or mva.sum() < 5:
                print("M1 l3 skipped: insufficient labelled L3", flush=True)
                m1["l3"] = {"skipped": True, "n_train": int(mtr.sum()), "n_val": int(mva.sum()),
                             "reason": "有 L3 的样本不足，不报告以免虚高"}
                continue
            clf = LogisticRegression(max_iter=1000, C=2.0)
            clf.fit(X_emb[tr][mtr], np.array(y3)[tr][mtr])
            p = clf.predict(X_emb[va][mva])
            m = metrics(np.array(y3)[va][mva], p)
            sm, ns, thr = supported_macro(list(np.array(y3)[va][mva]), list(p))
            m["supported_macro_f1"], m["supported_classes"], m["supported_min_n"] = sm, ns, thr
            m["coverage_note"] = "仅在真实标注了 L3 的验证样本上评估"
            m1["l3"] = m
            print("M1 l3", m, flush=True)
            continue
        if len(set(ytr)) < 2:
            continue
        clf = LogisticRegression(max_iter=1000, C=2.0)
        clf.fit(X_emb[tr], ytr)
        p = clf.predict(X_emb[va])
        m = metrics(yva, p)
        sm, ns, thr = supported_macro(yva, p)
        m["supported_macro_f1"], m["supported_classes"], m["supported_min_n"] = sm, ns, thr
        try:
            m["ece"] = ece(yva, clf.predict_proba(X_emb[va]))
        except Exception:
            m["ece"] = None
        m1[name] = m
        print("M1", name, m, flush=True)

    # 层级路径准确率（L1+L2 同时正确）
    if "l1" in m1 and "l2" in m1:
        c1 = LogisticRegression(max_iter=1000, C=2.0).fit(X_emb[tr], np.array(y1)[tr])
        c2 = LogisticRegression(max_iter=1000, C=2.0).fit(X_emb[tr], np.array(y2)[tr])
        p1, p2 = c1.predict(X_emb[va]), c2.predict(X_emb[va])
        m1["path_accuracy"] = round(float(((p1 == np.array(y1)[va]) &
                                           (p2 == np.array(y2)[va])).mean()), 4)
        # 非法层级：预测的 L2 的真实父级 != 预测的 L1
        import yaml as _y
        _t = _y.safe_load(open("/ssd/cty/l7/taxonomy_v2_L1L2.yaml", encoding="utf-8"))
        _l2p = {}
        for _x in _t["labels"]:
            for _lid in _x["l2_ids"]:
                _l2p[_lid] = _x["label_id"]
        illegal = int(sum(1 for a, b in zip(p1, p2)
                          if b != "__L1ONLY__" and _l2p.get(b) != a))
        m1["illegal_hierarchy"] = illegal
        m1["illegal_hierarchy_note"] = "预测 L2 的父级与预测 L1 不一致的样本数；目标为 0"

    # 次标签多标签
    mlb = MultiLabelBinarizer()
    Y = mlb.fit_transform(ysec)
    if Y.shape[1] > 1 and Y[tr].sum() > 0:
        ovr = OneVsRestClassifier(LogisticRegression(max_iter=1000, C=2.0))
        ovr.fit(X_emb[tr], Y[tr])
        P = ovr.predict(X_emb[va])
        has = Y[va].sum(axis=1) > 0
        m1["secondary"] = {
            "n_val_with_secondary": int(has.sum()),
            "n_val_total": int(len(va)),
            "empty_pred_rate": round(float((P.sum(axis=1) == 0).mean()), 4),
            "micro_f1_all": round(float(f1_score(Y[va], P, average="micro", zero_division=0)), 4),
            "jaccard_all": round(float(jaccard_score(Y[va], P, average="samples", zero_division=0)), 4),
            "labels": int(Y.shape[1]),
        }
        if has.sum() >= 5:
            m1["secondary"].update({
                "micro_f1_on_labeled": round(float(f1_score(Y[va][has], P[has], average="micro", zero_division=0)), 4),
                "recall_on_labeled": round(float(f1_score(Y[va][has], P[has], average="micro", zero_division=0)), 4),
                "jaccard_on_labeled": round(float(jaccard_score(Y[va][has], P[has], average="samples", zero_division=0)), 4),
            })
        m1["secondary"]["note"] = "全部验证样本与仅含有次标签的样本分别报告；空预测率高说明模型倾向不输出次标签"
        print("M1 secondary", m1["secondary"], flush=True)
    report["M1_bge_m3_frozen"] = m1

    # ---------- M0: TF-IDF + LR ----------
    texts = (meta["message_id"].astype(str).values  # 占位，下面用真实文本替换
             )
    corpus = pd.read_parquet("/ssd/cty/k2/data/research_corpus.parquet",
                             columns=["message_id", "title_masked", "content_masked"])
    ctext = {m: (str(t or "") + "。" + str(c or "")) for m, t, c in
             zip(corpus["message_id"], corpus["title_masked"], corpus["content_masked"])}
    T = [ctext.get(id2msg[r["sample_id"]], "") for r in R]
    vec = TfidfVectorizer(analyzer="char", ngram_range=(2, 4), min_df=2, max_features=60000)
    Xt = vec.fit_transform([T[i] for i in tr])
    Xv = vec.transform([T[i] for i in va])
    m0 = {}
    for name, y in (("l1", y1), ("l2", y2), ("type", ytype)):
        ytr, yva = np.array(y)[tr], np.array(y)[va]
        if len(set(ytr)) < 2:
            continue
        clf = LogisticRegression(max_iter=1000, C=2.0)
        clf.fit(Xt, ytr)
        p = clf.predict(Xv)
        m = metrics(yva, p)
        sm, ns, thr = supported_macro(yva, p)
        m["supported_macro_f1"], m["supported_classes"], m["supported_min_n"] = sm, ns, thr
        m0[name] = m
        print("M0", name, m, flush=True)
    report["M0_tfidf_lr"] = m0

    report["label_distribution"] = {"l1": dict(Counter(y1)), "type": dict(Counter(ytype))}
    report["elapsed_s"] = round(time.time() - t0, 1)
    (OUT / f"MODEL_RUN_{args.tag}.json").write_text(
        json.dumps(report, ensure_ascii=False, indent=2), encoding="utf-8")
    print(json.dumps({k: report[k] for k in ("n_train", "n_val", "M1_bge_m3_frozen")},
                     ensure_ascii=False, indent=1)[:1500])


if __name__ == "__main__":
    main()
