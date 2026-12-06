# -*- coding: utf-8 -*-
"""A7: V3 national topic statistics (part-wise, memory-safe)."""
import json
import os
from collections import Counter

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
NAT = os.path.join(B, "national", "national_topic_v3_candidate")
OUT = os.path.join(NAT, "statistics")
TAX = os.path.join(WD, "taxonomy_v1_1", "taxonomy_v1.1.yaml")
MAP = os.path.join(B, "geo", "source_city_to_reporting.parquet")


def main():
    import yaml
    os.makedirs(OUT, exist_ok=True)
    tax = yaml.safe_load(open(TAX, encoding="utf-8"))
    l1_name = {l["label_id"].split("_")[0]: l["name"] for l in tax["labels"]}
    l2_name = {s["l2_id"]: s["l2_name"] for l in tax["labels"] for s in l["secondary"]}
    mapping = {r["source_city_code"]: r["reporting_city_id"]
               for r in pl.read_parquet(MAP).to_dicts()}
    status = Counter(); l1c = Counter(); l2c = Counter()
    q_l1 = Counter(); city_l1 = Counter(); unknown = 0
    tiers = {k: Counter() for k in ("all_ok", "conf_ge_0.6", "conf_ge_0.8")}
    total = ok = low = 0
    for name in sorted(os.listdir(os.path.join(NAT, "predictions"))):
        if not name.endswith(".parquet"):
            continue
        d = pl.read_parquet(os.path.join(NAT, "predictions", name),
                            columns=["topic_l1_id", "topic_l2_id", "l1_confidence",
                                     "status", "quarter", "city_code"])
        total += d.height
        for k, v in d.group_by("status").len().iter_rows():
            status[k] += int(v)
        d = d.filter(pl.col("status") == "ok")
        ok += d.height
        for row in d.select(["topic_l1_id", "topic_l2_id", "l1_confidence", "quarter",
                             "city_code"]).iter_rows(named=True):
            l1 = row["topic_l1_id"]; l2 = row["topic_l2_id"]; conf = row["l1_confidence"]
            q = row["quarter"]; c = row["city_code"]
            l1c[l1] += 1; l2c[(l1, l2)] += 1
            tiers["all_ok"][l1] += 1
            if conf is not None and conf >= 0.6:
                tiers["conf_ge_0.6"][l1] += 1
            if conf is not None and conf >= 0.8:
                tiers["conf_ge_0.8"][l1] += 1
            if conf is not None and conf < 0.5:
                low += 1
            q_l1[(q, l1)] += 1
            if c is None or c == "unknown":
                unknown += 1
            else:
                city_l1[(mapping.get(c, c), l1)] += 1
    l1 = pl.DataFrame([{"topic_l1_id": k, "messages": v} for k, v in l1c.items()]) \
        .with_columns((pl.col("messages") / ok).round(6).alias("share"),
                      pl.col("topic_l1_id").replace_strict(l1_name, default=None).alias("l1_name")) \
        .sort("messages", descending=True)
    l1.write_parquet(os.path.join(OUT, "national_l1.parquet"))
    l2 = pl.DataFrame([{"topic_l1_id": a, "topic_l2_id": b, "messages": v}
                       for (a, b), v in l2c.items()]) \
        .with_columns((pl.col("messages") / ok).round(6).alias("share"),
                      pl.col("topic_l2_id").replace_strict(l2_name, default=None).alias("l2_name"),
                      pl.col("topic_l1_id").replace_strict(l1_name, default=None).alias("l1_name")) \
        .sort("messages", descending=True)
    l2.write_parquet(os.path.join(OUT, "national_l2.parquet"))
    q = pl.DataFrame([{"quarter": a, "topic_l1_id": b, "messages": v}
                      for (a, b), v in q_l1.items()]).sort(["quarter", "messages"],
                                                           descending=[False, True])
    q.write_parquet(os.path.join(OUT, "quarter_l1.parquet"))
    city = pl.DataFrame([{"reporting_city_id": a, "topic_l1_id": b, "messages": v}
                         for (a, b), v in city_l1.items()])
    city.write_parquet(os.path.join(OUT, "city_l1.parquet"))
    tier_out = {}
    for name, c in tiers.items():
        t = sum(c.values())
        tier_out[name] = {"rows": t,
                          "l1": {k: {"messages": v, "share": round(v / t, 6)}
                                 for k, v in c.items()} if t else {}}
    json.dump(tier_out, open(os.path.join(OUT, "l1_by_confidence.json"), "w",
                             encoding="utf-8"), ensure_ascii=False, indent=1)
    coverage = {"rows": total, "ok": ok,
                "coverage_of_inputs": round(ok / total, 4) if total else None,
                "status_counts": dict(status), "unknown_city_rows": unknown,
                "low_confidence_rows": low,
                "low_confidence_ratio_of_ok": round(low / ok, 4) if ok else None,
                "confidence_tiers": {k: v["rows"] for k, v in tier_out.items()},
                "statistics_policy": "V3 candidate; confidence tiers; unknown kept; no forced labels"}
    json.dump(coverage, open(os.path.join(OUT, "coverage.json"), "w", encoding="utf-8"),
              ensure_ascii=False, indent=1)
    print(json.dumps(coverage, ensure_ascii=False, indent=1))


if __name__ == "__main__":
    main()
