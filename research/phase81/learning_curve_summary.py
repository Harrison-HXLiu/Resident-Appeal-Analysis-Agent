#!/usr/bin/env python3
"""Consolidate learning-curve evidence for main SFT (540 steps, 2 epochs) and v2expand (447 steps, 1 epoch from main best)."""
from __future__ import annotations

import json
from pathlib import Path

import numpy as np
import pandas as pd

ACTIVE81 = Path(__file__).resolve().parents[3]
EV = ACTIVE81 / "00_control/remote_evidence"


def load_jsonl(path):
    rows = []
    for line in open(path, encoding="utf-8"):
        line = line.strip()
        if line:
            rows.append(json.loads(line))
    return rows


def window_stats(rows, step_key="step", loss_key="loss", window=50, total_steps=None):
    df = pd.DataFrame(rows).sort_values(step_key)
    win = []
    max_step = int(total_steps or df[step_key].max())
    start = 0
    while start < max_step:
        end = start + window
        sub = df[(df[step_key] > start) & (df[step_key] <= end)]
        if len(sub):
            win.append({"step_range": f"{start + 1}-{end}", "step_mid": (start + end) // 2, "n_steps": int(len(sub)),
                        "mean_loss": round(float(sub[loss_key].mean()), 5), "median_loss": round(float(sub[loss_key].median()), 5),
                        "mean_grad_norm": round(float(sub["grad_norm"].mean()), 4) if "grad_norm" in sub else None})
        start = end
    return df, win


def main():
    out_dir = ACTIVE81 / "18_learning_curve"
    out_dir.mkdir(parents=True, exist_ok=True)
    # main SFT
    main_rows = load_jsonl(EV / "MAIN_SFT/metrics_main2ep.jsonl")
    main_val = load_jsonl(EV / "MAIN_SFT/val_main2ep.jsonl")
    main_sum = json.load(open(EV / "MAIN_SFT/summary_main2ep.json", encoding="utf-8"))
    mdf, mwin = window_stats(main_rows, total_steps=main_sum.get("steps_completed"))
    # v2expand
    v2_rows = load_jsonl(EV / "V2EXPAND_TRAIN/metrics_v2expand1ep.jsonl")
    v2_sum = json.load(open(EV / "V2EXPAND_TRAIN/summary_v2expand1ep.json", encoding="utf-8"))
    vdf, vwin = window_stats(v2_rows, total_steps=v2_sum.get("steps_completed"))
    v2_val479 = json.load(open(EV / "EVAL_v2expand_val479_constrained.json", encoding="utf-8"))
    main_val479 = json.load(open(EV / "EVAL_main_val479_constrained_v2.json", encoding="utf-8"))

    def curve_summary(df, sumd, windows, val_points):
        g = df["grad_norm"].astype(float)
        return {
            "steps_completed": int(sumd.get("steps_completed")), "epochs_completed": sumd.get("epochs_completed"),
            "skipped_total": int(sumd.get("skipped_total", 0)), "skipped_nonfinite": int(sumd.get("skipped_nonfinite", 0)), "skipped_empty": int(sumd.get("skipped_empty", 0)),
            "initial_loss_step1": float(df["loss"].iloc[0]), "final_window_mean_loss": windows[-1]["mean_loss"] if windows else None,
            "best_window_mean_loss": min(w["mean_loss"] for w in windows) if windows else None,
            "grad_norm_mean": round(float(g.mean()), 4), "grad_norm_p95": round(float(np.percentile(g, 95)), 4), "grad_norm_max": round(float(g.max()), 4),
            "lr_max": float(df["lr"].max()), "elapsed_s": float(sumd.get("elapsed_s") or 0),
            "peak_alloc_gib": float(sumd.get("peak_alloc_gib") or 0), "peak_reserved_gib": float(sumd.get("peak_reserved_gib") or 0),
            "windows_50": windows, "in_loop_val_points": val_points,
        }

    main_val_pts = [{"step": int(v["step"]), "val_loss": float(v["val_loss"]), "val_bad_batches": int(v.get("val_bad_batches", 0))} for v in main_val]
    v2_val_pts = [{"step": "post-hoc (no in-loop val)", "val479_l1_accuracy": v2_val479.get("l1_accuracy"), "val479_l2_accuracy": v2_val479.get("l2_accuracy"),
                   "val479_l2_macro_f1": v2_val479.get("l2_macro_f1"), "val479_secondary_f1": v2_val479.get("secondary_f1")}]
    summary = {
        "study": "Learning-curve evidence for Phase 8.1 SFT runs (main 2-epoch from base; v2expand 1-epoch initialized from main best)",
        "main_sft": curve_summary(mdf, main_sum, mwin, main_val_pts),
        "v2expand": curve_summary(vdf, v2_sum, vwin, v2_val_pts),
        "main_val479_posthoc": {"l1_accuracy": main_val479.get("l1_accuracy"), "l2_accuracy": main_val479.get("l2_accuracy"), "l2_macro_f1": main_val479.get("l2_macro_f1"), "secondary_f1": main_val479.get("secondary_f1")},
        "notes": [
            "Main SFT (teacher-inherit 4,794 rows, 86 L2 support, max_len 512) shows val_loss falling 0.1681@135 -> 0.0844@270 -> 0.0704@405 -> 0.0674@540 (still slight improvement at end; 2 epochs).",
            "v2expand (7,147 rows = 4,794 teacher inherit + 2,353 AI candidate-confirmed pseudo-labels; 132 L2 support; max_len 768; initialized from main best) ran 1 epoch (447 steps) with NO in-loop validation (final_val_loss null); evaluation was done post-hoc on the same fixed teacher val479 and AI-reference holdout533: val479 L2 acc 0.8706 vs main 0.8225; holdout533 L2 0.6867 vs main 0.4465.",
            "Both runs had 0 skipped non-finite/empty steps; grad-norm bounded; peak VRAM 31.49/34.19 GiB (main) and 28.93/31.69 GiB (v2expand).",
            "Implication for label supplementation: v2expand adds 46 previously unsupported L2 classes via AI pseudo-labels and improves validation/holdout clearly, but the remaining 26 classes lack any training support and secondary F1 is weak; next supplementation should target human labels for the 26 unsupported classes, worst L1 error groups (政务服务/城市管理/教育) and secondary-label positives (see error analysis).",
        ],
    }
    (out_dir / "LEARNING_CURVE_V1.json").write_text(json.dumps(summary, ensure_ascii=False, indent=2), encoding="utf-8")
    rows = []
    for win in mwin:
        rows.append({"run": "main_sft", "step_mid": win["step_mid"], "mean_loss": win["mean_loss"], "mean_grad_norm": win["mean_grad_norm"], "kind": "train_window50"})
    for v in main_val_pts:
        rows.append({"run": "main_sft", "step_mid": v["step"], "mean_loss": v["val_loss"], "mean_grad_norm": None, "kind": "val_loss"})
    for win in vwin:
        rows.append({"run": "v2expand", "step_mid": win["step_mid"], "mean_loss": win["mean_loss"], "mean_grad_norm": win["mean_grad_norm"], "kind": "train_window50"})
    pd.DataFrame(rows).to_csv(out_dir / "LEARNING_CURVE_SERIES.csv", index=False, encoding="utf-8-sig")
    print(json.dumps({k: {kk: summary[k][kk] for kk in ["steps_completed", "initial_loss_step1", "final_window_mean_loss", "best_window_mean_loss", "grad_norm_mean", "grad_norm_max", "elapsed_s", "peak_alloc_gib"]} for k in ["main_sft", "v2expand"]}, ensure_ascii=False))
    print("main val:", [(v["step"], round(v["val_loss"], 4)) for v in main_val_pts])
    print("main windows:", [(w["step_range"], w["mean_loss"]) for w in mwin])
    print("v2 windows:", [(w["step_range"], w["mean_loss"]) for w in vwin])


if __name__ == "__main__":
    main()
