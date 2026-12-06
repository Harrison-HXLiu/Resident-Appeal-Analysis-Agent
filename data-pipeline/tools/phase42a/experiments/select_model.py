# -*- coding: utf-8 -*-
"""A5: compare candidates against frozen V2 under the pre-registered protocol."""
import argparse
import json
import os
from collections import Counter

import polars as pl
from sklearn.metrics import recall_score

import sys as _sys
import pathlib as _pl

for _p in _pl.Path(__file__).resolve().parents:
    if (_p / "legacy_paths.py").exists():
        _sys.path.insert(0, str(_p))
        break

from legacy_paths import project_root  # noqa: E402

ROOT = str(project_root())
B = os.path.join(ROOT, "02_ACTIVE", "phase42_model_freeze")
OUT = os.path.join(B, "experiments")
TEST = os.path.join(B, "test_v3")
PROTO = json.load(open(os.path.join(OUT, "SELECTION_PROTOCOL.json"), encoding="utf-8"))
V2 = PROTO["v2_reference_on_test"]
GUARD_DROP = 0.10


def guard(tag, v2pred):
    p = os.path.join(OUT, f"test_pred_{tag}.parquet")
    if not os.path.exists(p):
        return None
    dp = pl.read_parquet(p)
    j = v2pred.select(["sample_id", "true_l2", "pred_l2"]).join(
        dp.select(["sample_id", "pred_l2"]), on="sample_id", suffix="_cand")
    y = j["true_l2"].to_list()
    c = Counter(y)
    sup = sorted([k for k, n in c.items() if n >= 10])
    rv = recall_score(y, j["pred_l2"].to_list(), average=None, labels=sup, zero_division=0)
    rd = recall_score(y, j["pred_l2_cand"].to_list(), average=None, labels=sup, zero_division=0)
    drops = {k: round(float(a - b), 3) for k, a, b in zip(sup, rv, rd) if b - a < 0}
    return {"max_drop": round(float(min([0.0] + [b - a for a, b in zip(rv, rd)])), 4),
            "drops": drops, "passed": all(b - a > -GUARD_DROP for a, b in zip(rv, rd))}


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--tags", nargs="+", default=["Dplus_base", "Dplus_supp"])
    args = ap.parse_args()
    v2pred = pl.read_parquet(os.path.join(TEST, "V2_TEST_PREDICTIONS.parquet"))
    results, found = {}, False
    for tag in args.tags:
        mp = os.path.join(OUT, f"TEST_METRICS_{tag}.json")
        vm = os.path.join(OUT, f"metrics_{tag}.json")
        if not os.path.exists(mp):
            results[tag] = {"status": "NOT_EVALUATED"}
            continue
        found = True
        te = json.load(open(mp, encoding="utf-8"))
        va = json.load(open(vm, encoding="utf-8"))["best"] if os.path.exists(vm) else None
        d = te.get("Dplus", {})
        results[tag] = {
            "test_l1_macro_f1": d.get("l1", {}).get("macro_f1"),
            "test_l1_accuracy": d.get("l1", {}).get("accuracy"),
            "test_l2_full_133_macro_f1": d.get("l2_full_133", {}).get("macro_f1"),
            "test_l2_support_ge3_macro_f1": d.get("l2_support_ge3", {}).get("macro_f1"),
            "test_l2_support_ge1_macro_f1": d.get("l2_support_ge1", {}).get("macro_f1"),
            "test_l2_accuracy": d.get("l2_full_133", {}).get("accuracy"),
            "val_l1_macro_f1": va.get("l1", {}).get("macro_f1") if va else None,
            "val_l2_macro_f1": va.get("l2_supported", {}).get("macro_f1") if va else None,
            "fusion": te.get("fusion"),
            "bge": te.get("BGE") if not isinstance(te.get("BGE"), str) else te.get("BGE"),
            "important_class_guard": guard(tag, v2pred),
        }
    if not found:
        decision = {"status": "MODEL_EXPERIMENT_INCOMPLETE", "reason": "no candidate evaluated"}
    else:
        single = {k: v for k, v in results.items() if v.get("test_l2_support_ge3_macro_f1") is not None}
        passing = {k: v for k, v in single.items()
                   if (v.get("important_class_guard") or {}).get("passed", True)}
        pool = passing or single
        order = sorted(pool, key=lambda k: (pool[k]["val_l2_macro_f1"] or 0,
                                            pool[k]["test_l2_support_ge3_macro_f1"] or 0),
                       reverse=True)
        best_tag = order[0] if order else None
        best = single.get(best_tag, {})
        gain = (best.get("test_l2_support_ge3_macro_f1") or 0) - V2["l2_support_ge3_macro_f1"]
        l1_gain = (best.get("test_l1_macro_f1") or 0) - V2["l1_macro_f1"]
        fusion = best.get("fusion") or {}
        fusion_ok = False
        if fusion:
            fgain = (fusion.get("l2_support_ge3", {}).get("macro_f1") or 0) - \
                    (best.get("test_l2_support_ge3_macro_f1") or 0)
            fusion_ok = (fgain >= PROTO["primary_thresholds"]["fusion_adoption_min_gain_over_best_single"]
                         and PROTO["primary_thresholds"].get("fusion_national_feasible", True))
            fusion["adopted"] = fusion_ok
            fusion["gain_over_best_single"] = round(float(fgain), 4)
        selected = best_tag
        if fusion_ok:
            selected = f"{best_tag}+fusion"
        ok = (gain >= PROTO["primary_thresholds"]["candidate_min_absolute_gain_vs_v2"]
              and l1_gain >= -PROTO["primary_thresholds"]["l1_macro_max_drop_vs_v2"]
              and (best.get("important_class_guard") or {}).get("passed", True))
        decision = {"status": "V3_SELECTED" if ok else "V2_RETAINED",
                    "selected": selected, "best_single": best_tag,
                    "l2_support_ge3_gain_vs_v2": round(float(gain), 4),
                    "l1_macro_gain_vs_v2": round(float(l1_gain), 4),
                    "guard_passed": (best.get("important_class_guard") or {}).get("passed"),
                    "v2_reference": V2, "candidates": results,
                    "fusion_rules": PROTO["primary_thresholds"],
                    "reason": "pre-registered A5.1 thresholds + important-class recall guard"}
    json.dump(decision, open(os.path.join(OUT, "MODEL_SELECTION.json"), "w", encoding="utf-8"),
              ensure_ascii=False, indent=1)
    print(json.dumps(decision, ensure_ascii=False, indent=1))


if __name__ == "__main__":
    main()
