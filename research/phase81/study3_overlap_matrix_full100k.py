#!/usr/bin/env python3
"""Study 3 supplement A — full-100K model-emitted multi-issue combinations (cross-L1 and same-L1 secondary).
Uses v2expand constrained predictions (secondary labels). Model-emitted secondary issues are NOT the same as
same-matter label ambiguity; they are reported separately and never used as Top2/embedding overlap proxies."""
from __future__ import annotations

import argparse
import collections
import json
from pathlib import Path

import numpy as np
import pandas as pd


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--taxonomy", default="/root/autodl-tmp/rads/datasets/phase81/taxonomy/TAXONOMY_V01.json")
    ap.add_argument("--shards-dir", default="/root/autodl-tmp/rads/outputs/phase81/full100k_v2_shards")
    ap.add_argument("--meta", default="/root/autodl-tmp/rads/datasets/phase81/empirical_sample_100k_v1.parquet")
    ap.add_argument("--out-dir", default="/root/autodl-tmp/rads/outputs/phase81/study3_full100k_matrix")
    args = ap.parse_args()
    tax = json.load(open(args.taxonomy, encoding="utf-8"))
    l1_ids = [x["l1_id"] for x in tax["l1"]]
    l1_name = {x["l1_id"]: x["l1_name"] for x in tax["l1"]}
    l2_by = {x["l2_id"]: x for x in tax["l2"]}
    parts = []
    for i in range(10):
        pp = Path(args.shards_dir) / f"shard_{i:02d}.parquet"
        if pp.exists():
            parts.append(pd.read_parquet(pp, columns=["sample_id", "primary_l1", "primary_l2", "secondary_l2", "parse_ok", "legal_l2"]))
    pred = pd.concat(parts, ignore_index=True)
    meta = pd.read_parquet(args.meta, columns=["sample_id", "stratum", "city"])
    df = pred.merge(meta, on="sample_id", how="left")
    df = df[df["parse_ok"] & df["legal_l2"]].copy()
    n = len(df)
    sec_list = df["secondary_l2"].map(lambda x: [str(s) for s in x] if isinstance(x, (list, tuple, np.ndarray)) else [])
    df["_sec"] = sec_list
    df["_sec_n"] = sec_list.map(len)
    df["_sec_valid"] = sec_list.map(lambda xs: [s for s in xs if s in l2_by])

    cross = collections.Counter()
    within = collections.Counter()
    cross_by_stratum = collections.defaultdict(collections.Counter)
    within_by_stratum = collections.defaultdict(collections.Counter)
    n_cross_rows = n_within_rows = n_any_sec = 0
    for lid, l2id, secs, stratum in zip(df["primary_l1"], df["primary_l2"], df["_sec_valid"], df["stratum"]):
        if not secs:
            continue
        n_any_sec += 1
        has_cross = has_within = False
        for s in secs:
            sl1 = l2_by[s]["l1_id"]
            if sl1 != lid:
                key = tuple(sorted([lid, sl1]))
                cross[key] += 1
                cross_by_stratum[str(stratum)][key] += 1
                has_cross = True
            elif s != l2id:
                key = tuple(sorted([l2id, s]))
                within[key] += 1
                within_by_stratum[str(stratum)][key] += 1
                has_within = True
        n_cross_rows += int(has_cross)
        n_within_rows += int(has_within)

    out = Path(args.out_dir)
    out.mkdir(parents=True, exist_ok=True)
    mat = pd.DataFrame(0, index=l1_ids, columns=l1_ids)
    for (a, b), c in cross.items():
        mat.loc[a, b] += c
        mat.loc[b, a] += c
    mat.to_csv(out / "STUDY3_CROSS_L1_MATRIX_FULL100K.csv", encoding="utf-8-sig")
    cross_rows = []
    for (a, b), c in sorted(cross.items(), key=lambda kv: -kv[1]):
        cross_rows.append({"l1_a": a, "l1_a_name": l1_name[a], "l1_b": b, "l1_b_name": l1_name[b], "row_count": c,
                           "share_of_rows_with_secondary": c / max(1, n_any_sec), "share_of_all_valid_rows": c / n,
                           "S80K": int(cross_by_stratum["S80K_CITY_STRATIFIED"][(a, b)]), "P20K": int(cross_by_stratum["P20K_SUPPLEMENT"][(a, b)])})
    pd.DataFrame(cross_rows).to_csv(out / "STUDY3_CROSS_L1_MULTI_ISSUE_FULL100K.csv", index=False, encoding="utf-8-sig")
    within_rows = []
    for (a, b), c in sorted(within.items(), key=lambda kv: -kv[1]):
        within_rows.append({"l2_a": a, "l2_a_name": l2_by[a]["l2_name"], "l2_b": b, "l2_b_name": l2_by[b]["l2_name"],
                            "l1_id": l2_by[a]["l1_id"], "row_count": c, "share_of_rows_with_secondary": c / max(1, n_any_sec),
                            "S80K": int(within_by_stratum["S80K_CITY_STRATIFIED"][(a, b)]), "P20K": int(within_by_stratum["P20K_SUPPLEMENT"][(a, b)])})
    pd.DataFrame(within_rows, columns=["l2_a", "l2_a_name", "l2_b", "l2_b_name", "l1_id", "row_count", "share_of_rows_with_secondary", "S80K", "P20K"]).to_csv(
        out / "STUDY3_WITHIN_L1_SECONDARY_PAIRS_FULL100K.csv", index=False, encoding="utf-8-sig")
    summary = {
        "study": "Study 3 supplement A — full-100K model-emitted multi-issue combinations (cross-L1 matrix and same-L1 secondary pairs)",
        "sample": {"rows": int(n), "strata": df["stratum"].value_counts().to_dict(), "cities": int(df["city"].nunique())},
        "counts": {"rows_with_any_secondary": int(n_any_sec), "rate_any_secondary": n_any_sec / n,
                   "rows_with_cross_l1_secondary": int(n_cross_rows), "rate_cross_l1_secondary": n_cross_rows / n,
                   "rows_with_within_l1_secondary": int(n_within_rows), "rate_within_l1_secondary": n_within_rows / n,
                   "secondary_per_row_distribution": {str(k): int(v) for k, v in df["_sec_n"].value_counts().sort_index().items()}},
        "cross_l1_distinct_pairs": len(cross), "within_l1_secondary_distinct_pairs": len(within),
        "top_cross_l1": cross_rows[:15], "top_within_l1_secondary": within_rows[:15],
        "notes": [
            "Source: v2expand constrained predictions on the full empirical sample (S80K 80,000 45-city + P20K 20,000 304-city; NOT national proportions).",
            "Cross-L1 rows count each (primary L1, secondary L2's L1) pair once per row; percentages use rows with any secondary and all valid rows as denominators. The 18x18 matrix is symmetric and counts pair co-occurrences.",
            "Model-emitted secondary labels flag independent ADDITIONAL issues, not same-matter label ambiguity; they are kept strictly separate from Study 3 dedicated same-matter alternative-candidate annotations.",
            "Secondary labels are predicted only among classes the adapter learned (132/158 L2 in training); AI/teacher-assisted training labels, not human gold.",
        ],
        "label_source": "MODEL_EMITTED_SECONDARY_MULTI_ISSUE_FROM_V2EXPAND_SFT_NOT_HUMAN_GOLD",
    }
    (out / "STUDY3_FULL100K_MULTI_ISSUE_MATRIX_V1.json").write_text(json.dumps(summary, ensure_ascii=False, indent=2), encoding="utf-8")
    print(json.dumps({k: summary[k] for k in ["sample", "counts", "cross_l1_distinct_pairs", "within_l1_secondary_distinct_pairs"]}, ensure_ascii=False)[:900])
    print("TOP CROSS:", [(r["l1_a_name"], r["l1_b_name"], r["row_count"]) for r in cross_rows[:8]])
    print("TOP WITHIN:", [(r["l2_a_name"], r["l2_b_name"], r["row_count"]) for r in within_rows[:8]])


if __name__ == "__main__":
    main()
