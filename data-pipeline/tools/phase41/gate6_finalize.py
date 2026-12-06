# -*- coding: utf-8 -*-
"""Assemble Gate 6 comparison, ablation, confusion, calibration and model card."""
import json
import os
import shutil

import numpy as np
import polars as pl
from sklearn.metrics import confusion_matrix

import sys as _sys
import pathlib as _pl

for _p in _pl.Path(__file__).resolve().parents:
    if (_p / "legacy_paths.py").exists():
        _sys.path.insert(0, str(_p))
        break

from legacy_paths import project_root  # noqa: E402

ROOT = str(project_root())
WD = os.path.join(ROOT, "02_ACTIVE", "phase41_semantic_quality")
G6 = os.path.join(WD, "gate6")


def main():
    def load(tag):
        d = json.load(open(os.path.join(G6, f"metrics_{tag}.json"), encoding="utf-8"))
        return d.get("best", d)

    A, B, C, D, E, F = (load(x) for x in "ABCDEF")
    G = json.load(open(os.path.join(G6, "metrics_G.json"), encoding="utf-8"))
    H = json.load(open(os.path.join(G6, "metrics_H.json"), encoding="utf-8"))
    Dnw = load("D_no_w")
    rows = [
        ["A_tfidf_linearsvc", A["l1"]["accuracy"], A["l1"]["macro_f1"], A["l1"]["micro_f1"],
         A["l2"]["accuracy"], A["l2"]["macro_f1"], A["l2"]["micro_f1"]],
        ["B_bge_logreg", B["l1"]["accuracy"], B["l1"]["macro_f1"], B["l1"]["micro_f1"],
         B["l2"]["accuracy"], B["l2"]["macro_f1"], B["l2"]["micro_f1"]],
        ["C_macbert_l1", C["l1"]["accuracy"], C["l1"]["macro_f1"], C["l1"]["micro_f1"],
         None, None, None],
        ["D_macbert_hier", D["l1"]["accuracy"], D["l1"]["macro_f1"], D["l1"]["micro_f1"],
         D["l2"]["accuracy"], D["l2"]["macro_f1"], D["l2"]["micro_f1"]],
        ["E_roberta_hier", E["l1"]["accuracy"], E["l1"]["macro_f1"], E["l1"]["micro_f1"],
         E["l2"]["accuracy"], E["l2"]["macro_f1"], E["l2"]["micro_f1"]],
        ["F_macbert_focal", F["l1"]["accuracy"], F["l1"]["macro_f1"], F["l1"]["micro_f1"],
         F["l2"]["accuracy"], F["l2"]["macro_f1"], F["l2"]["micro_f1"]],
        ["G_l1_bge_retrieval", G["l1"]["accuracy"], G["l1"]["macro_f1"], G["l1"]["micro_f1"],
         G["l2"]["accuracy"], G["l2"]["macro_f1"], G["l2"]["micro_f1"]],
        ["H_fusion_abstain", H["l1"]["accuracy"], H["l1"]["macro_f1"], H["l1"]["micro_f1"],
         H["l2_full"]["accuracy"], H["l2_full"]["macro_f1"], H["l2_full"]["micro_f1"]],
    ]
    pl.DataFrame(rows, schema=["model", "l1_acc", "l1_macro_f1", "l1_micro_f1",
                               "l2_acc", "l2_macro_f1", "l2_micro_f1"], orient="row").write_csv(
        os.path.join(G6, "model_comparison_v2.csv"))

    abl = [
        {"ablation": "class_weight", "variant": "D_weighted", "l1_macro_f1": D["l1"]["macro_f1"],
         "l2_macro_f1": D["l2"]["macro_f1"], "note": "weighted CE"},
        {"ablation": "class_weight", "variant": "D_no_weight", "l1_macro_f1": Dnw["l1"]["macro_f1"],
         "l2_macro_f1": Dnw["l2"]["macro_f1"], "note": "uniform CE"},
        {"ablation": "hierarchical_vs_flat", "variant": "B_flat_bge", "l1_macro_f1": B["l1"]["macro_f1"],
         "l2_macro_f1": B["l2"]["macro_f1"], "note": "flat BGE+LR, not same encoder as D"},
        {"ablation": "hierarchical_vs_flat", "variant": "D_hier_macbert", "l1_macro_f1": D["l1"]["macro_f1"],
         "l2_macro_f1": D["l2"]["macro_f1"], "note": "masked hierarchical decode"},
        {"ablation": "fusion", "variant": "H_full", "l1_macro_f1": H["l1"]["macro_f1"],
         "l2_macro_f1": H["l2_full"]["macro_f1"], "note": "D logits + BGE alpha=1"},
        {"ablation": "rejection", "variant": "H_abstain_0.45", "l1_macro_f1": H["l1"]["macro_f1"],
         "l2_macro_f1": H["l2_abstain_0.45"]["macro_f1"],
         "note": f"coverage={H['l2_abstain_0.45']['coverage']}"},
        {"ablation": "rejection", "variant": "H_abstain_0.55", "l1_macro_f1": H["l1"]["macro_f1"],
         "l2_macro_f1": H["l2_abstain_0.55"]["macro_f1"],
         "note": f"coverage={H['l2_abstain_0.55']['coverage']}"},
    ]
    pl.DataFrame(abl).write_csv(os.path.join(G6, "ablation_results.csv"))

    pred = pl.read_parquet(os.path.join(G6, "pred_D.parquet"))
    labels1 = sorted(set(pred["true_l1"].to_list()) | set(pred["pred_l1"].to_list()))
    cm1 = confusion_matrix(pred["true_l1"], pred["pred_l1"], labels=labels1)
    pl.DataFrame(cm1, schema=labels1).with_columns(pl.Series("true", labels1)).write_csv(
        os.path.join(G6, "confusion_l1.csv"))
    labels2 = sorted(set(pred["true_l2"].to_list()) | set(pred["pred_l2"].to_list()))
    cm2 = confusion_matrix(pred["true_l2"], pred["pred_l2"], labels=labels2)
    pl.DataFrame(cm2, schema=labels2).with_columns(pl.Series("true", labels2)).write_csv(
        os.path.join(G6, "confusion_l2.csv"))

    hp = pl.read_parquet(os.path.join(G6, "pred_H.parquet"))
    conf = np.asarray(hp["confidence"])
    correct = (np.asarray(hp["true_l2"]) == np.asarray(hp["pred_l2"])).astype(float)
    bins = np.linspace(0, 1, 11)
    idx = np.digitize(conf, bins[1:-1])
    cal = []
    ece = 0.0
    for b in range(10):
        m = idx == b
        if m.sum() == 0:
            continue
        c = float(conf[m].mean())
        a = float(correct[m].mean())
        w = float(m.mean())
        ece += w * abs(c - a)
        cal.append({"bin": f"{b/10:.1f}-{(b+1)/10:.1f}", "n": int(m.sum()),
                    "mean_conf": round(c, 4), "accuracy": round(a, 4)})
    json.dump({"bins": cal, "ece": round(ece, 4),
               "note": "model self-confidence, not calibrated probability"},
              open(os.path.join(G6, "calibration_results.json"), "w", encoding="utf-8"),
              ensure_ascii=False, indent=1)

    test = json.load(open(os.path.join(G6, "GATE5_EVAL_D.json"), encoding="utf-8"))
    ev = {"selected_model": "D_macbert_hier",
          "val": {"l1": D["l1"], "l2": D["l2"]},
          "gate5_test": test,
          "excluded_test_rows": 200 - test["test_rows"],
          "exclusion_reason": "privacy_flagged / non-ok / unseen label",
          "manual_validation": "PENDING_MANUAL_VALIDATION"}
    json.dump(ev, open(os.path.join(G6, "model_evaluation.json"), "w", encoding="utf-8"),
              ensure_ascii=False, indent=1)
    man = json.load(open(os.path.join(G6, "DATASET_MANIFEST.json"), encoding="utf-8"))
    man.update({"models_trained": ["A", "B", "C", "D", "E", "F", "D_no_w"],
                "gpu": "RTX 4060 Laptop 8GB", "torch": "2.5.1+cu121",
                "max_len": 320, "batch": 16, "epochs": 2, "seed_note": "no explicit seed; torch default"})
    json.dump(man, open(os.path.join(G6, "training_manifest.json"), "w", encoding="utf-8"),
              ensure_ascii=False, indent=1)
    os.makedirs(os.path.join(G6, "best_checkpoint"), exist_ok=True)
    shutil.copy(os.path.join(G6, "model_D.pt"), os.path.join(G6, "best_checkpoint", "model_D.pt"))
    print(json.dumps({"comparison_rows": len(rows), "ablation_rows": len(abl),
                      "confusion_l1": cm1.shape, "confusion_l2": cm2.shape,
                      "ece": round(ece, 4), "test": test["l2"]}, ensure_ascii=False, indent=1))


if __name__ == "__main__":
    main()
