#!/usr/bin/env python3
"""Phase 8.2 — Five empirical studies closure: per-158-L2 conclusions table + closure summary.
Combines: v2expand training support; blind missing-26 positives (round1/round2); targeted T146/T063/T143 positives;
secondary annotations; frozen-eval AI reference counts; holdout533 error analysis; overbroad review; 145 blind re-review;
Study4 synonym merge; response-mode blind summary. All AI reference labels, not human gold."""
from __future__ import annotations

import glob
import json
import time
from pathlib import Path

import pandas as pd

P82 = Path("/root/autodl-tmp/rads")
OUT = P82 / "outputs/phase82/five_studies_closure_v1"
TAX = P82 / "datasets/phase81/taxonomy/TAXONOMY_V01.json"
V2 = P82 / "datasets/phase81/v2_expand_train_v1.parquet"


def load_annot(path):
    return pd.read_parquet(path) if Path(path).exists() else None


def positives_from_missing26(inp_path, annot_path, target_col="target_l2"):
    if not (Path(inp_path).exists() and Path(annot_path).exists()):
        return None
    inp = pd.read_parquet(inp_path, columns=["sample_id", target_col])
    an = pd.read_parquet(annot_path)
    an["sample_id"] = an["sample_id"].astype(str); inp["sample_id"] = inp["sample_id"].astype(str)
    m = inp.merge(an[["sample_id", "ai_ref_l2", "ai_ref_l1"]], on="sample_id", how="inner")
    pos = m[m["ai_ref_l2"].notna() & (m["ai_ref_l2"] == m[target_col])]
    return {"candidates": int(len(m)), "positives": int(len(pos)), "per_class_pos": pos[target_col].value_counts().to_dict()}


def main():
    OUT.mkdir(parents=True, exist_ok=True)
    tax = json.load(open(TAX, encoding="utf-8"))
    l2s = tax["l2"]
    v2 = pd.read_parquet(V2, columns=["v01_primary_l2"])
    v2c = v2["v01_primary_l2"].value_counts().to_dict()
    r1 = positives_from_missing26(P82 / "datasets/phase82/missing26_candidates_input_v1.parquet", P82 / "outputs/phase82/missing26_annot_v1/ANNOT_missing26_V1.parquet")
    r2 = positives_from_missing26(P82 / "datasets/phase82/round2_underfilled_input_v1.parquet", P82 / "outputs/phase82/round2_annot_v1/ANNOT_missing26_V1.parquet")
    tg = positives_from_missing26(P82 / "datasets/phase82/targeted_3class_input_v1.parquet", P82 / "outputs/phase82/targeted3_annot_v1/ANNOT_missing26_V1.parquet")
    sec = load_annot(P82 / "outputs/phase82/secondary_annot_v1/ANNOT_freeze_V1.parquet")
    sec_pos = sec[sec["ai_ref_l2"].notna()]["ai_ref_l2"].value_counts().to_dict() if sec is not None else {}
    fr = load_annot(P82 / "outputs/phase82/freeze_eval_v1/ANNOT_freeze_V1.parquet")
    fr_pos = fr[fr["ai_ref_l2"].notna()]["ai_ref_l2"].value_counts().to_dict() if fr is not None else {}
    err = json.load(open(P82 / "datasets/phase82/report_inputs/ERROR_ANALYSIS_V2EXPAND_HOLDOUT533_V1.json", encoding="utf-8"))
    over = json.load(open(P82 / "datasets/phase82/report_inputs/STUDY2_OVERBROAD_REVIEW_V1.json", encoding="utf-8"))
    ov_cls = {k: v.get("in_scope_rate") for k, v in over["classes"].items()}
    wrong_attract = {x["pred_l2"]: x["wrong_count"] for x in err.get("top_wrong_predicted_l2_attractors", [])}
    missed = {x.get("gold_l2"): x.get("count") for x in err.get("top_missed_gold_l2", [])}
    rows = []
    for x in l2s:
        lid = x["l2_id"]
        r1p = int(r1["per_class_pos"].get(lid, 0)) if r1 else 0
        r2p = int(r2["per_class_pos"].get(lid, 0)) if r2 else 0
        tgp = int(tg["per_class_pos"].get(lid, 0)) if tg else 0
        new_pos = r1p + r2p + tgp
        v2n = int(v2c.get(lid, 0))
        secn = int(sec_pos.get(lid, 0))
        frn = int(fr_pos.get(lid, 0))
        over_rate = ov_cls.get(lid)
        status = "TRAIN_SUPPORTED" if v2n > 0 else "MISSING_IN_V2_TRAIN"
        if new_pos > 0 and v2n == 0:
            status = "NEW_SUPPORT_GE30" if new_pos >= 30 else ("NEW_SUPPORT_10_29" if new_pos >= 10 else "NEW_SUPPORT_LT10")
        elif v2n == 0 and new_pos == 0:
            status = "NO_EVIDENCE"
        rec = []
        if over_rate is not None and over_rate < 0.9:
            rec.append(f"专项复核: overbroad in_scope={over_rate:.3f}")
            if tgp:
                rec.append(f"定向补样阳性{tgp}条")
        if wrong_attract.get(lid):
            rec.append(f"holdout533错误吸引子{wrong_attract[lid]}次")
        if missed.get(lid):
            rec.append(f"holdout533漏判{missed[lid]}次")
        if v2n == 0 and new_pos == 0:
            rec.append("证据不足, 暂判为潜在缺口, 不强行新增或合并")
        elif v2n == 0 and new_pos < 30:
            rec.append("新增阳性不足30, 保持证据不足/待补样")
        elif v2n == 0 and new_pos >= 30:
            rec.append("建议保留并纳入下一版训练扩展")
        elif frn <= 1 and v2n > 0:
            rec.append("研究样本中极低频, 关注评估稳定性")
        rows.append({"l1_id": x["l1_id"], "l1_name": x["l1_name"], "l2_id": lid, "l2_name": x["l2_name"],
                     "definition": str(x.get("definition", ""))[:160],
                     "v2_train_support": v2n, "blind_pos_round1": r1p, "blind_pos_round2": r2p, "blind_pos_targeted": tgp,
                     "blind_new_positives": new_pos, "secondary_annot_support": secn, "freeze_eval_ai_ref_count": frn,
                     "overbroad_in_scope_rate": over_rate, "holdout533_wrong_attractor": int(wrong_attract.get(lid, 0)),
                     "holdout533_gold_missed": int(missed.get(lid, 0) or 0), "conclusion_status": status,
                     "recommendation": "; ".join(rec) if rec else ("保留; 持续监测" if v2n > 0 else "")})
    df = pd.DataFrame(rows)
    df.to_csv(OUT / "L2_158_CLASS_CONCLUSIONS.csv", index=False, encoding="utf-8-sig")
    readme = None
    rere = None
    rr_path = P82 / "outputs/phase82/rereview145_v1/BLIND_REREVIEW_145_SUMMARY_V1.json"
    if Path(rr_path).exists():
        rere = json.load(open(rr_path, encoding="utf-8"))
    syn = None
    sp = P82 / "outputs/phase82/study4_synonym_merge_v1/STUDY4_SYNONYM_MERGE_SUMMARY_V1.json"
    if Path(sp).exists():
        syn = json.load(open(sp, encoding="utf-8"))
    rm = None
    rp = P82 / "outputs/phase82/response_mode_v1/RESPONSE_MODE_BLIND_SUMMARY_V1.json"
    if Path(rp).exists():
        rm = json.load(open(rp, encoding="utf-8"))
    summary = {
        "schema": "rads-phase82-five-studies-closure-v1",
        "generated_at": time.strftime("%Y-%m-%dT%H:%M:%S%z"),
        "taxonomy_counts": {"l1": len(tax["l1"]), "l2": len(l2s)},
        "v2_train": {"classes_with_support": int((df["v2_train_support"] > 0).sum()), "classes_zero_support": int((df["v2_train_support"] == 0).sum())},
        "missing26": {"round1": {k: v for k, v in (r1 or {}).items() if k != "per_class_pos"},
                      "round2": {k: v for k, v in (r2 or {}).items() if k != "per_class_pos"},
                      "targeted_3class": {k: v for k, v in (tg or {}).items() if k != "per_class_pos"},
                      "round1_positives": int(sum(r1["per_class_pos"].values())) if r1 else 0,
                      "round2_positives": int(sum(r2["per_class_pos"].values())) if r2 else 0,
                      "targeted_positives": int(sum(tg["per_class_pos"].values())) if tg else 0,
                      "round2_per_class_pos": r2["per_class_pos"] if r2 else {},
                      "targeted_per_class_pos": tg["per_class_pos"] if tg else {}},
        "conclusion_status_counts": df["conclusion_status"].value_counts().to_dict(),
        "overbroad_classes": ov_cls,
        "holdout533_error_summary": {"overall": err.get("overall"), "top_l2_confusions": err.get("top_l2_confusions", [])[:8],
                                     "top_l1_confusions": err.get("top_l1_confusions", [])[:6],
                                     "top_wrong_predicted_l2_attractors": err.get("top_wrong_predicted_l2_attractors", [])[:8]},
        "rereview145": rere,
        "study4_synonym_merge": {k: syn[k] for k in ["distinct_phrases_before", "canonical_themes_after", "reduction", "rounds", "top_merged_themes"] if k in syn} if syn else None,
        "response_mode_blind_v1": {k: rm.get(k) for k in ["n", "passA", "conflicts", "adjudication_status_counts", "final_label_counts", "final_is_applicable_rate", "multi_label_rate_among_applicable", "prev_na_subset"]} if rm else None,
        "label_source": "AI_REFERENCE (Qwen3.5-9B zero-shot blind) + v2expand SFT predictions; NOT human gold",
        "notes": ["All 158 classes have an explicit conclusion row; evidence-insufficient classes are not fabricated or merged.",
                  "Overbroad in-scope rates from 40-row/class AI review; T146/T063/T143 flagged (<0.9) and targeted with 250 blind-annotated candidates each.",
                  "145 prior L2_UNCOVERED rows re-reviewed de-anchored: see rereview145."],
    }
    (OUT / "STUDY5_CLOSURE_SUMMARY_V1.json").write_text(json.dumps(summary, ensure_ascii=False, indent=2), encoding="utf-8")
    print(json.dumps({"classes": len(df), "status": summary["conclusion_status_counts"], "new_pos": summary["missing26"]["round1_positives"] + summary["missing26"]["round2_positives"] + summary["missing26"]["targeted_positives"]}, ensure_ascii=False))


if __name__ == "__main__":
    main()
