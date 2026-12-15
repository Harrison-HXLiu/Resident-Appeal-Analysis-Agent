#!/usr/bin/env python3
"""Phase 8.2 — compare 500 QC rows: SFT v3 predictions vs independent BLIND base-Qwen re-annotation (no prediction shown),
and contrast with the earlier anchored QC review (reviewer saw prediction; SUPPORT 453/500=90.6%).
AI reference only, not human gold."""
from __future__ import annotations

import collections
import json
import time
from pathlib import Path

import pandas as pd

BASE = Path("/root/autodl-tmp/rads/outputs/phase82/national_rescan_v2_2026")


def main():
    pred = pd.read_parquet(BASE / "scan_10k_predictions_v1.parquet")
    pred["sample_id"] = pred["sample_id"].astype(str)
    blind = pd.read_parquet(BASE / "qc_blind_v1/ANNOT_freeze_V1.parquet").astype({"sample_id": str})
    qc = pd.read_parquet(BASE / "qc_500_input.parquet")
    qc["sample_id"] = qc["pid"].astype(str)
    ids = set(qc["sample_id"])
    p = pred[pred["sample_id"].isin(ids)].copy()
    b = blind[["sample_id", "ai_ref_l1", "ai_ref_l2", "ai_ref_l2_status", "secondary_l2"]].rename(columns={"secondary_l2": "blind_secondary"})
    m = p.merge(b, on="sample_id", how="inner")
    n = len(m)
    both_l2 = m[m["ai_ref_l2"].notna() & m["primary_l2"].notna()]
    l1_agree = float((m["primary_l1"] == m["ai_ref_l1"]).mean())
    l2_agree = float((both_l2["primary_l2"] == both_l2["ai_ref_l2"]).mean()) if len(both_l2) else None
    blind_none = int((m["ai_ref_l2_status"] == "NONE_L1_ONLY").sum())
    blind_invalid = int((m["ai_ref_l2_status"] == "INVALID_L2").sum())
    # secondary nonempty
    sft_sec = int(m["secondary_l2"].apply(lambda x: 0 if x is None else len(list(x))).gt(0).sum())
    blind_sec = int((m["blind_secondary"].fillna("").astype(str).str.len() > 0).sum())
    sft_sets = {r.sample_id: set(x for x in (list(r.secondary_l2) if r.secondary_l2 is not None else [])) for r in p.itertuples()}
    sec_exact = None
    # confusion of blind disagreement (SFT pred -> blind)
    conf = collections.Counter()
    for r in m.itertuples():
        if r.ai_ref_l2 is not None and r.primary_l2 != r.ai_ref_l2:
            conf[(str(r.primary_l2), str(r.ai_ref_l2))] += 1
    anchored = json.load(open(BASE / "qc_review_v1/QC_500_REVIEW_SUMMARY_V1.json", encoding="utf-8")) if (BASE / "qc_review_v1/QC_500_REVIEW_SUMMARY_V1.json").exists() else None
    summary = {
        "schema": "rads-national-rescan-qc-blind-compare-v1", "generated_at": time.strftime("%Y-%m-%dT%H:%M:%S%z"), "n": n,
        "sft_pred": {"parse_rate": float(m["parse_ok"].mean()), "legal_l2_rate": float(m["legal_l2"].mean()), "secondary_nonempty": sft_sec},
        "blind_base": {"l1_parse_rate": float(m["ai_ref_l1"].notna().mean()), "l2_matched": int(m["ai_ref_l2"].notna().sum()),
                       "l2_none": blind_none, "l2_invalid": blind_invalid, "secondary_nonempty": blind_sec},
        "blind_vs_sft": {"l1_agreement_rate": round(l1_agree, 4), "l2_agreement_rate": round(l2_agree, 4) if l2_agree is not None else None,
                         "n_both_l2": int(len(both_l2))},
        "anchored_review_reference": ({"status_counts": anchored.get("review_status_counts"), "support_rate": anchored.get("ai_reference_support_rate")} if anchored else None),
        "anchoring_gap_note": "Anchored QC (reviewer saw SFT prediction) support rate is generally higher than independent blind L2 agreement because seeing the prediction anchors the reviewer; blind agreement is the less biased AI-AI reference estimate. Both are AI reference, not human gold.",
        "top_blind_disagreements_sft_to_blind": [{"sft_l2": a, "blind_l2": b_, "count": c} for (a, b_), c in conf.most_common(12)],
    }
    (BASE / "qc_blind_v1/QC_BLIND_COMPARE_V1.json").write_text(json.dumps(summary, ensure_ascii=False, indent=2), encoding="utf-8")
    print(json.dumps({k: summary[k] for k in ["n", "sft_pred", "blind_base", "blind_vs_sft"]}, ensure_ascii=False))


if __name__ == "__main__":
    main()
