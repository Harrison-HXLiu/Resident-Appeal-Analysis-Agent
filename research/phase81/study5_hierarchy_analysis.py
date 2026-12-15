#!/usr/bin/env python3
"""Study 5 (L1/L2 hierarchy reasonableness) preliminary analysis.
Reuses Phase 7.3 structured audit (698 rows: true_l1, candidate_l1, ambiguous, multi, reason, status) and
cross-domain secondary pairs from the 45-city prediction sample if provided. Legacy audit is model-assisted, not human gold.
"""
from __future__ import annotations

import argparse
import collections
import glob
import json
from pathlib import Path

import numpy as np
import pandas as pd

ACTIVE81 = Path(__file__).resolve().parents[3]
ACTIVE = ACTIVE81.parent


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--out-dir", default=str(ACTIVE81 / "07_empirical/study5_v1"))
    ap.add_argument("--pred", default="")
    ap.add_argument("--meta", default="")
    args = ap.parse_args()
    out = Path(args.out_dir); out.mkdir(parents=True, exist_ok=True)
    tax = json.load(open(ACTIVE81 / "02_taxonomy/TAXONOMY_V01.json", encoding="utf-8"))
    l1_name = {x["l1_id"]: x["l1_name"] for x in tax["l1"]}
    l2_by = {x["l2_id"]: x for x in tax["l2"]}
    files = sorted(glob.glob(str(ACTIVE / "phase73_topic_attribute_research/07_eval/audit/*.jsonl")))
    rows = []
    for f in files:
        for line in open(f, encoding="utf-8"):
            if line.strip():
                rows.append(json.loads(line))
    # map old cXX -> LXX (same numeric part; L01 renamed 住房及服务)
    def map_l1(x):
        x = str(x)
        if x.startswith("c") and x[1:].isdigit():
            return "L" + x[1:]
        return x
    for r in rows:
        r["true_l1_v01"] = map_l1(r.get("true_l1")); r["cand_l1_v01"] = map_l1(r.get("cand_l1"))
        valid_pair = str(r["true_l1_v01"]).startswith("L") and str(r["cand_l1_v01"]).startswith("L")
        r["has_l1_pair"] = valid_pair
        r["pair"] = (" ↔ ".join(sorted([r["true_l1_v01"], r["cand_l1_v01"]])) if valid_pair else "")
        r["ambiguous_bool"] = str(r.get("ambiguous")).lower() == "true"
        r["multi_bool"] = str(r.get("multi")).lower() == "true"
    df = pd.DataFrame(rows)
    pair_df_in = df[df["has_l1_pair"]].copy()
    pair_stats = []
    for pair, g in pair_df_in.groupby("pair"):
        a, b = pair.split(" ↔ ")
        pair_stats.append({"l1_pair": pair, "l1_a": a, "l1_a_name": l1_name.get(a, a), "l1_b": b, "l1_b_name": l1_name.get(b, b),
                           "n": len(g), "ambiguous_count": int(g["ambiguous_bool"].sum()), "ambiguous_rate": float(g["ambiguous_bool"].mean()),
                           "multi_count": int(g["multi_bool"].sum()),
                           "top_reasons": collections.Counter(g["reason"].dropna().astype(str)).most_common(3)})
    pair_df = pd.DataFrame(pair_stats).sort_values(["n", "ambiguous_count"], ascending=False) if pair_stats else pd.DataFrame(columns=["l1_pair", "n", "ambiguous_count"])
    pair_df.to_csv(out / "STUDY5_L1_BOUNDARY_PAIRS.csv", index=False, encoding="utf-8-sig")
    status_counts = df["status"].fillna("(未填/仅字段)").value_counts().to_dict()
    amb_total = int(df["ambiguous_bool"].sum()); amb_pair = int(pair_df_in["ambiguous_bool"].sum())
    summary = {
        "study": "Study 5 (hierarchy reasonableness) — preliminary reuse of Phase 7.3 698-row structured audit",
        "source": "02_ACTIVE/phase73_topic_attribute_research/07_eval/audit/*.jsonl (698 rows; model-assisted structured review, not human gold)",
        "n": int(len(df)), "status_counts": status_counts,
        "rows_with_l1_pair_fields": int(len(pair_df_in)),
        "rows_without_explicit_pair": int(len(df) - len(pair_df_in)),
        "ambiguous_true_total": amb_total, "ambiguous_rate_among_rows_with_pair": (amb_pair / len(pair_df_in)) if len(pair_df_in) else None,
        "multi_true": int(df["multi_bool"].sum()), "distinct_l1_pairs": int(pair_df_in["pair"].nunique()),
        "top_boundary_pairs": pair_df.head(15).to_dict("records"),
        "required_focus_pairs_coverage": [
            {"focus_pair": "住房及服务 ↔ 城市管理", "pair_records": pair_df[pair_df["l1_pair"] == "L01 ↔ L03"].to_dict("records")},
            {"focus_pair": "住房及服务 ↔ 公用事业", "pair_records": pair_df[pair_df["l1_pair"] == "L01 ↔ L04"].to_dict("records")},
            {"focus_pair": "城市规划建设与更新 ↔ 城市管理", "pair_records": pair_df[pair_df["l1_pair"] == "L02 ↔ L03"].to_dict("records")},
            {"focus_pair": "交通出行 ↔ 城市管理", "pair_records": pair_df[pair_df["l1_pair"] == "L03 ↔ L05"].to_dict("records")},
        ],
        "caveats": [
            "Legacy audit labels true_l1/cand_l1 use old c01..c18 IDs; mapped to L01..L18 by stable numeric lineage (L01 renamed 住房及服务).",
            "Only 142/698 rows carry explicit true_l1+cand_l1 pair fields (89 ambiguous=True, 8 multi=True); 539 rows lack explicit pair fields, so pair stats are computed on the 142-row pair subset, not all 698.",
            "Audit is model-assisted structured review (Phase 7.3), not human gold; reasons are short free-text and not fully coded.",
            "New V0.1-specific L2 boundary cases (e.g., T021/T027 merged labels, T155/T159 split) require fresh targeted review beyond this legacy audit.",
        ],
    }
    if args.pred and args.meta:
        p = pd.read_parquet(args.pred); m = pd.read_parquet(args.meta)
        d = p.merge(m, on="sample_id", how="left")
        d = d[d["legal_l2"] & d["primary_l2"].isin(l2_by)].copy()
        cross = collections.Counter()
        for r in d.itertuples(index=False):
            secs = r.secondary_l2 if isinstance(r.secondary_l2, (list, tuple, np.ndarray)) else []
            for s in secs:
                if s in l2_by and l2_by[s]["l1_id"] != r.primary_l1:
                    cross[tuple(sorted([r.primary_l1, l2_by[s]["l1_id"]]))] += 1
        cross_rows = [{"l1_a": k[0], "l1_a_name": l1_name[k[0]], "l1_b": k[1], "l1_b_name": l1_name[k[1]], "multi_issue_row_count": v} for k, v in sorted(cross.items(), key=lambda kv: -kv[1])]
        pd.DataFrame(cross_rows).to_csv(out / "STUDY5_NEW_CROSS_L1_MULTI_ISSUE.csv", index=False, encoding="utf-8-sig")
        summary["new_sample_cross_l1_multi_issue"] = {"sample_n": int(len(d)), "rows_with_cross_l1_secondary": int(sum(v for v in cross.values())), "top_pairs": cross_rows[:10]}
    (out / "STUDY5_HIERARCHY_V1.json").write_text(json.dumps(summary, ensure_ascii=False, indent=2), encoding="utf-8")
    print(json.dumps({"n": summary["n"], "rows_with_l1_pair_fields": summary["rows_with_l1_pair_fields"], "ambiguous_true_total": amb_total, "ambiguous_rate_among_rows_with_pair": summary["ambiguous_rate_among_rows_with_pair"], "multi": summary["multi_true"], "pairs": summary["distinct_l1_pairs"], "top_pairs": [(x["l1_pair"], x["n"], x["ambiguous_count"], x["ambiguous_rate"]) for x in pair_stats[:8]]}, ensure_ascii=False))


if __name__ == "__main__":
    main()
