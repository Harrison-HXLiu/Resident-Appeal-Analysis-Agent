# -*- coding: utf-8 -*-
"""A7: summarize national ctype candidate (statuses, confidence tiers, crosstabs)."""
import json
import os

import polars as pl

import sys as _sys
import pathlib as _pl

for _p in _pl.Path(__file__).resolve().parents:
    if (_p / "legacy_paths.py").exists():
        _sys.path.insert(0, str(_p))
        break

from legacy_paths import project_root  # noqa: E402

ROOT = str(project_root())
WD = os.path.join(ROOT, "02_ACTIVE", "phase41_semantic_quality")
B = os.path.join(ROOT, "02_ACTIVE", "phase42_model_freeze")
OUT = os.path.join(B, "national", "national_ctype_v2_tfidf_candidate")
FACTS = os.path.join(WD, "gate7", "research_message_facts_v2.parquet")


def mapped(expr):
    s = expr.fill_null("")
    return (pl.when(s.str.contains("举报")).then(pl.lit("举报"))
            .when(s.str.contains("表扬|感谢")).then(pl.lit("表扬"))
            .when(s.str.contains("投诉")).then(pl.lit("投诉"))
            .when(s.str.contains("求助|求决")).then(pl.lit("求助"))
            .when(s.str.contains("咨询")).then(pl.lit("咨询"))
            .when(s.str.contains("建议")).then(pl.lit("建议"))
            .when(s.str.contains("其他|全部问题|留言|部门信箱")).then(pl.lit("其他"))
            .otherwise(pl.lit("unmapped")))


def main():
    ct = pl.scan_parquet(os.path.join(OUT, "predictions", "part-*.parquet"))
    status = ct.group_by("status").len().collect(engine="streaming").sort("len", descending=True)
    ok = ct.filter(pl.col("status") == "ok")
    pred = ok.group_by("predicted_type").len().collect(engine="streaming").sort("len", descending=True)
    obs = ok.with_columns(mapped(pl.col("observed_type")).alias("observed_mapped")) \
        .group_by("observed_mapped").len().collect(engine="streaming").sort("len", descending=True)
    tiers = ok.select([
        pl.len().alias("ok_rows"),
        (pl.col("ctype_confidence") >= 0.6).sum().alias("ge06"),
        (pl.col("ctype_confidence") >= 0.8).sum().alias("ge08"),
        (pl.col("ctype_confidence") >= 0.9).sum().alias("ge09"),
        (pl.col("ctype_confidence") < 0.5).sum().alias("lt05"),
        pl.col("ctype_confidence").mean().alias("mean_confidence"),
    ]).collect(engine="streaming").to_dicts()[0]
    facts = pl.scan_parquet(FACTS).select(["message_id", "topic_l1_id", "city_code_official",
                                           "quarter", "data_quality_status"])
    joined = ok.select(["message_id", "predicted_type", "ctype_confidence"]) \
        .join(facts, on="message_id", how="left")
    by_l1 = joined.group_by(["topic_l1_id", "predicted_type"]).len().collect(engine="streaming") \
        .sort(["topic_l1_id", "len"], descending=[False, True])
    by_city = joined.group_by(["city_code_official", "predicted_type"]).len() \
        .collect(engine="streaming")
    by_quarter = joined.group_by(["quarter", "predicted_type"]).len() \
        .collect(engine="streaming").sort("quarter")
    OUT2 = os.path.join(OUT, "statistics")
    os.makedirs(OUT2, exist_ok=True)
    by_l1.write_parquet(os.path.join(OUT2, "ctype_by_l1.parquet"))
    by_city.write_parquet(os.path.join(OUT2, "ctype_by_city.parquet"))
    by_quarter.write_parquet(os.path.join(OUT2, "ctype_by_quarter.parquet"))
    summary = {"status_counts": {r["status"]: r["len"] for r in status.to_dicts()},
               "predicted_distribution": {r["predicted_type"]: r["len"] for r in pred.to_dicts()},
               "observed_mapped_distribution": {r["observed_mapped"]: r["len"]
                                                for r in obs.to_dicts()},
               "confidence_tiers": {k: (round(v, 4) if isinstance(v, float) else v)
                                    for k, v in tiers.items()},
               "policy": "predicted_type is model candidate; observed_type raw preserved and only "
                         "partially mappable; unmapped is not forced into 其他"}
    json.dump(summary, open(os.path.join(OUT2, "ctype_summary.json"), "w", encoding="utf-8"),
              ensure_ascii=False, indent=1)
    print(json.dumps(summary, ensure_ascii=False, indent=1))


if __name__ == "__main__":
    main()
