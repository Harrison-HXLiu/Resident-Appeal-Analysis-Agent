"""RADS Phase 7.2 / Gate L7 — 可比学习曲线（固定验证集 + 随机累积训练子集）。

修正此前缺陷：T1 批次按领域排序，增量切分导致各规模验证集不可比。
本脚本先固定一份随机验证集，再在训练池上按随机顺序取累积子集，
所有规模都在同一份验证集上评估，因此曲线可比较。

用法：
  python l7_learning_curve.py --ann a.jsonl b.jsonl --mapping m.parquet --tag curve
"""
from __future__ import annotations

import argparse
import json
from collections import Counter
from pathlib import Path

import numpy as np
import pandas as pd
import yaml
from sklearn.linear_model import LogisticRegression
from sklearn.metrics import accuracy_score, f1_score
from sklearn.preprocessing import normalize

EMB = Path("/ssd/cty/k2/outputs/bge_m3_512")
OUT = Path("/ssd/cty/l7")
TAX = Path("/ssd/cty/l7/taxonomy_v2_L1L2.yaml")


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


def eval_head(Xtr, ytr, Xva, yva):
    if len(set(ytr)) < 2:
        return None
    clf = LogisticRegression(max_iter=1000, C=2.0)
    clf.fit(Xtr, ytr)
    p = clf.predict(Xva)
    sm, ns = supported_macro(list(yva), list(p))
    return {"accuracy": round(float(accuracy_score(yva, p)), 4),
            "macro_f1": round(float(f1_score(yva, p, average="macro", zero_division=0)), 4),
            "supported_macro_f1": sm, "supported_classes": ns,
            "train_classes": len(set(ytr))}


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--ann", nargs="+", required=True)
    ap.add_argument("--mapping", required=True)
    ap.add_argument("--tag", default="curve")
    ap.add_argument("--seed", type=int, default=20261210)
    ap.add_argument("--val-frac", type=float, default=0.2)
    ap.add_argument("--sizes", type=int, nargs="+",
                    default=[200, 400, 600, 800, 1000])
    args = ap.parse_args()

    ann = []
    for p in args.ann:
        ann += [json.loads(x) for x in Path(p).read_text(encoding="utf-8").splitlines() if x.strip()]
    ok = [r for r in ann if r["classification_status"] == "OK"]

    mp = pd.read_parquet(args.mapping)
    id2msg = dict(zip(mp["sample_id"], mp["message_id"]))
    meta = pd.read_parquet(EMB / "meta.parquet")
    msg2row = {m: i for i, m in enumerate(meta["message_id"])}
    X_all = np.load(EMB / "embeddings_fp16.npy")

    rows = [(msg2row[id2msg[r["sample_id"]]], r) for r in ok
            if id2msg.get(r["sample_id"]) in msg2row]
    idx = np.array([i for i, _ in rows])
    R = [r for _, r in rows]
    X = normalize(X_all[idx].astype(np.float32))
    y1 = np.array([r["primary_topic"]["l1"] for r in R])
    y2 = np.array([r["primary_topic"]["l2"] or "__L1ONLY__" for r in R])
    yt = np.array([r["appeal_type"] for r in R])

    rng = np.random.default_rng(args.seed)
    perm = rng.permutation(len(R))
    n_val = int(len(R) * args.val_frac)
    va, pool = perm[:n_val], perm[n_val:]

    tax = yaml.safe_load(TAX.read_text(encoding="utf-8"))
    l2p = {lid: x["label_id"] for x in tax["labels"] for lid in x["l2_ids"]}

    curve = []
    for n in args.sizes:
        if n > len(pool):
            continue
        tr = pool[:n]
        rec = {"n_train": int(n), "n_val": int(len(va))}
        for name, y in (("l1", y1), ("l2", y2), ("type", yt)):
            rec[name] = eval_head(X[tr], y[tr], X[va], y[va])
        c1 = LogisticRegression(max_iter=1000, C=2.0).fit(X[tr], y1[tr])
        c2 = LogisticRegression(max_iter=1000, C=2.0).fit(X[tr], y2[tr])
        p1, p2 = c1.predict(X[va]), c2.predict(X[va])
        rec["path_accuracy"] = round(float(((p1 == y1[va]) & (p2 == y2[va])).mean()), 4)
        rec["illegal_hierarchy"] = int(sum(1 for a, b in zip(p1, p2)
                                           if b != "__L1ONLY__" and l2p.get(b) != a))
        curve.append(rec)
        print(json.dumps(rec, ensure_ascii=False), flush=True)

    OUT.mkdir(parents=True, exist_ok=True)
    report = {"tag": args.tag, "seed": args.seed,
              "protocol": "固定随机验证集；训练池随机顺序累积子集；所有规模同一验证集",
              "n_labels_total": int(len(R)), "val_class_dist": dict(Counter(y1[va])),
              "curve": curve}
    (OUT / f"learning_curve_{args.tag}.json").write_text(
        json.dumps(report, ensure_ascii=False, indent=2), encoding="utf-8")
    print(f"written {OUT / f'learning_curve_{args.tag}.json'}", flush=True)


if __name__ == "__main__":
    main()
