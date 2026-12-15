#!/usr/bin/env python3
"""Error analysis of v2expand on AI-reference holdout533 (NOT human gold).
Summarises L1/L2 disagreement categories, top confusion pairs, wrong-label attractors,
missed gold classes, confidence bands and low-support classes for human-review prioritisation."""
from __future__ import annotations

import argparse
import collections
import json
from pathlib import Path

import numpy as np
import pandas as pd

ACTIVE81 = Path(__file__).resolve().parents[3]


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--pred", default=str(ACTIVE81 / "07_empirical/EVAL_v2expand_holdout533_constrained.pred.parquet"))
    ap.add_argument("--taxonomy", default=str(ACTIVE81 / "02_taxonomy/TAXONOMY_V01.json"))
    ap.add_argument("--out-dir", default=str(ACTIVE81 / "07_empirical/error_analysis_holdout533"))
    args = ap.parse_args()
    tax = json.load(open(args.taxonomy, encoding="utf-8"))
    l1_name = {x["l1_id"]: x["l1_name"] for x in tax["l1"]}
    l2_by = {x["l2_id"]: x for x in tax["l2"]}
    df = pd.read_parquet(args.pred).reset_index(drop=True)
    df = df[df["parse_ok"] & df["legal_l2"]].copy()
    n = len(df)
    l1_ok = (df["primary_l1"] == df["gold_l1"]).to_numpy()
    l2_ok = (df["primary_l2"] == df["gold_l2"]).to_numpy()
    df["l1_ok"] = l1_ok
    df["l2_ok"] = l2_ok
    cat = []
    for ok1, ok2 in zip(l1_ok, l2_ok):
        if ok2:
            cat.append("CORRECT")
        elif ok1:
            cat.append("SAME_L1_WRONG_L2")
        else:
            cat.append("WRONG_L1")
    df["error_category"] = cat
    w = df[~df["l2_ok"]]
    l2_conf = collections.Counter((g, p) for g, p in zip(w["gold_l2"], w["primary_l2"]) if g != p)
    l1_conf = collections.Counter((g, p) for g, p in zip(w["gold_l1"], w["primary_l1"]) if g != p)

    def l2row(g, p, c):
        return {"gold_l2": g, "gold_l2_name": l2_by[g]["l2_name"], "pred_l2": p, "pred_l2_name": l2_by[p]["l2_name"], "count": c,
                "same_l1": l2_by[g]["l1_id"] == l2_by[p]["l1_id"]}

    top_l2_conf = [l2row(g, p, c) for (g, p), c in l2_conf.most_common(20)]
    top_l1_conf = [{"gold_l1": g, "gold_l1_name": l1_name[g], "pred_l1": p, "pred_l1_name": l1_name[p], "count": c} for (g, p), c in l1_conf.most_common(15)]
    over_pred = [{"pred_l2": p, "pred_l2_name": l2_by[p]["l2_name"], "wrong_count": c} for p, c in collections.Counter(w["primary_l2"]).most_common(15)]
    missed_rows = [{"gold_l2": g, "gold_l2_name": l2_by[g]["l2_name"], "missed_count": c} for g, c in collections.Counter(w["gold_l2"]).most_common(15)]
    lp = df["mean_logprob"].astype(float)
    bands = [("lt_-0.10", lp < -0.10), ("-0.10_to_-0.05", (lp >= -0.10) & (lp < -0.05)), ("-0.05_to_-0.02", (lp >= -0.05) & (lp < -0.02)), ("ge_-0.02", lp >= -0.02)]
    band_stats = []
    n_err = max(1, int((~l2_ok).sum()))
    for name, m in bands:
        sub = df[m]
        band_stats.append({"band": name, "n": int(len(sub)), "share": float(len(sub) / n) if n else None,
                           "l1_accuracy": float(sub["l1_ok"].mean()) if len(sub) else None,
                           "l2_accuracy": float(sub["l2_ok"].mean()) if len(sub) else None,
                           "error_share": float((~sub["l2_ok"]).sum() / n_err) if len(sub) else None})
    sup = df["gold_l2"].value_counts()
    low_sup = sup[sup < 5].index.tolist()
    sub_low = df[df["gold_l2"].isin(low_sup)]
    l1_err = []
    for lid, g in df.groupby("gold_l1"):
        l1_err.append({"gold_l1": lid, "gold_l1_name": l1_name[lid], "support": int(len(g)),
                       "l1_accuracy": float(g["l1_ok"].mean()), "l2_accuracy": float(g["l2_ok"].mean()),
                       "l2_error_count": int((~g["l2_ok"]).sum())})
    l1_err.sort(key=lambda x: -x["l2_error_count"])
    sec = df["secondary_l2"].map(lambda x: len(x) > 0 if isinstance(x, (list, tuple, np.ndarray)) else False)
    summary = {
        "study": "v2expand error analysis on AI-reference holdout533 (NOT human gold; AI reference labels from base Qwen3.5-9B zero-shot two-stage)",
        "n": int(n),
        "overall": {"l1_accuracy": float(l1_ok.mean()), "l2_accuracy": float(l2_ok.mean()),
                    "l1_error_count": int((~l1_ok).sum()), "l2_error_count": int((~l2_ok).sum())},
        "error_categories": {k: int(v) for k, v in df["error_category"].value_counts().items()},
        "error_category_rates_among_l2_errors": {k: float(v / n_err) for k, v in df.loc[df["error_category"] != "CORRECT", "error_category"].value_counts().items()},
        "top_l2_confusions": top_l2_conf,
        "top_l1_confusions": top_l1_conf,
        "top_wrong_predicted_l2_attractors": over_pred,
        "top_missed_gold_l2": missed_rows,
        "by_confidence_band": band_stats,
        "low_support_gold_l2_lt5": {"n_classes": len(low_sup), "rows": int(len(sub_low)),
                                   "l2_accuracy": float(sub_low["l2_ok"].mean()) if len(sub_low) else None,
                                   "l2_accuracy_rest": float(df[~df["gold_l2"].isin(low_sup)]["l2_ok"].mean())},
        "by_gold_l1": l1_err,
        "secondary_prediction_note": {"rows_with_secondary": int(sec.sum()), "rate": float(sec.mean())},
        "caveats": ["Gold labels are AI reference (base Qwen3.5-9B zero-shot; non-human gold), so 'errors' are disagreements with AI reference, not established mistakes.",
                    "Holdout533 is disjoint from training/studies; small support per L2 limits per-class conclusions.",
                    "Error counts are for prioritising human review/label supplementation; they are not a taxonomy verdict."],
        "label_source": "AI_REFERENCE_DISAGREEMENT_ANALYSIS_NOT_HUMAN_GOLD",
    }
    out = Path(args.out_dir)
    out.mkdir(parents=True, exist_ok=True)
    (out / "ERROR_ANALYSIS_V2EXPAND_HOLDOUT533_V1.json").write_text(json.dumps(summary, ensure_ascii=False, indent=2), encoding="utf-8")
    df.loc[~df["l2_ok"], ["sample_id", "gold_l1", "gold_l2", "primary_l1", "primary_l2", "mean_logprob", "error_category"]].to_csv(out / "ERROR_ROWS_V2EXPAND_HOLDOUT533.csv", index=False, encoding="utf-8-sig")
    print(json.dumps({k: summary[k] for k in ["n", "overall", "error_categories", "error_category_rates_among_l2_errors", "by_confidence_band", "low_support_gold_l2_lt5"]}, ensure_ascii=False)[:1200])
    print("TOP L2:", [(r["gold_l2_name"], "->", r["pred_l2_name"], r["count"]) for r in top_l2_conf[:10]])


if __name__ == "__main__":
    main()
