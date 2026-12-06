# -*- coding: utf-8 -*-
"""Compare V2 and V3 national topic outputs (part-wise, memory-safe)."""
import json
import os
from collections import Counter

import numpy as np
import polars as pl

import sys as _sys
import pathlib as _pl

for _p in _pl.Path(__file__).resolve().parents:
    if (_p / "legacy_paths.py").exists():
        _sys.path.insert(0, str(_p))
        break

from legacy_paths import project_root  # noqa: E402

ROOT = str(project_root())
B = os.path.join(ROOT, "02_ACTIVE", "phase42_model_freeze")
V2 = os.path.join(ROOT, "02_ACTIVE", "phase41_semantic_quality", "gate8",
                  "national_classification_v2_candidate", "predictions")
V3 = os.path.join(B, "national", "national_topic_v3_candidate", "predictions")
OUT = os.path.join(B, "national", "national_topic_v3_candidate", "statistics")


def main():
    os.makedirs(OUT, exist_ok=True)
    n = agree1 = agree2 = 0
    l1_pairs = Counter(); l2_pairs = Counter()
    for name in sorted(os.listdir(V2)):
        if not name.endswith(".parquet"):
            continue
        p3 = os.path.join(V3, name)
        if not os.path.exists(p3):
            continue
        a = pl.read_parquet(os.path.join(V2, name),
                            columns=["message_id", "l1_id", "l2_id", "status"]) \
            .filter(pl.col("status") == "ok")
        b = pl.read_parquet(p3, columns=["message_id", "l1_id", "l2_id", "status"]) \
            .filter(pl.col("status") == "ok")
        j = a.join(b, on="message_id", suffix="_v3")
        n += j.height
        agree1 += int((j["l1_id"] == j["l1_id_v3"]).sum())
        agree2 += int((j["l2_id"] == j["l2_id_v3"]).sum())
        for x, y in zip(j["l1_id"].to_list(), j["l1_id_v3"].to_list()):
            l1_pairs[(x, y)] += 1
        for x, y in zip(j["l2_id"].to_list(), j["l2_id_v3"].to_list()):
            l2_pairs[(x, y)] += 1
    # shares by target model
    l1_v2 = Counter(); l1_v3 = Counter()
    for (a, b), v in l1_pairs.items():
        l1_v2[a] += v; l1_v3[b] += v
    keys = sorted(set(l1_v2) | set(l1_v3))
    l1 = pl.DataFrame([{"topic_l1_id": k, "v2": l1_v2.get(k, 0), "v3": l1_v3.get(k, 0)}
                       for k in keys]).with_columns(
        (pl.col("v2") / n).round(6).alias("v2_share"),
        (pl.col("v3") / n).round(6).alias("v3_share"),
        ((pl.col("v3") - pl.col("v2")) / n).round(6).alias("share_delta"))
    l2_v2 = Counter(); l2_v3 = Counter()
    for (a, b), v in l2_pairs.items():
        l2_v2[a] += v; l2_v3[b] += v
    top10_v2 = [k for k, _ in l2_v2.most_common(10)]
    top10_v3 = [k for k, _ in l2_v3.most_common(10)]
    jac = len(set(top10_v2) & set(top10_v3)) / max(1, len(set(top10_v2) | set(top10_v3)))
    union = set(k for k, _ in l2_v2.most_common(20)) | set(k for k, _ in l2_v3.most_common(20))
    mae = float(np.mean([abs(l2_v2.get(k, 0) - l2_v3.get(k, 0)) for k in union])) / n
    out = {"rows_joined_ok": n,
           "l1_agreement": round(agree1 / n, 4),
           "l2_agreement": round(agree2 / n, 4),
           "top10_l2_jaccard": round(jac, 4),
           "top10_l2_share_mae": round(mae, 6),
           "top_l1_v2": [{"topic_l1_id": k, "messages": v} for k, v in l1_v2.most_common(8)],
           "top_l1_v3": [{"topic_l1_id": k, "messages": v} for k, v in l1_v3.most_common(8)],
           "l1_share_deltas": l1.sort("share_delta", descending=True).to_dicts(),
           "note": "agreement is not accuracy; both are model candidates; share deltas are "
                   "method effects, not observed social trends"}
    json.dump(out, open(os.path.join(OUT, "V2_V3_COMPARISON.json"), "w", encoding="utf-8"),
              ensure_ascii=False, indent=1)
    l1.write_parquet(os.path.join(OUT, "v2_v3_l1_comparison.parquet"))
    print(json.dumps({k: out[k] for k in ("rows_joined_ok", "l1_agreement", "l2_agreement",
                                          "top10_l2_jaccard", "top10_l2_share_mae")},
                     ensure_ascii=False, indent=1))


if __name__ == "__main__":
    main()
