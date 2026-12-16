#!/usr/bin/env python3
"""Phase 8.2 — build city x quarter topic aggregate tables from full-scan predictions (partial-safe).
Used later for batch city/quarter brief generation. Threshold: report city-quarters with >=30 rows."""
from __future__ import annotations

import glob
import json
import time
from collections import Counter, defaultdict
from pathlib import Path

import pandas as pd

BASE = Path("/root/autodl-tmp/rads/outputs/phase82/national_rescan_v2_2026")
PRED = BASE / "full_scan_v1"
META = Path("/root/autodl-tmp/rads/datasets/phase82/national_full_scan_v1")
OUT = BASE / "full_scan_city_quarter_v1"
TAX = Path("/root/autodl-tmp/rads/datasets/phase81/taxonomy/TAXONOMY_V01.json")
MIN_ROWS = 30


def quarter_of(md: str) -> str:
    s = str(md)
    try:
        y = int(s[:4]); m = int(s[5:7])
        return f"{y}Q{(m - 1) // 3 + 1}"
    except Exception:
        return "UNKNOWN"


def main():
    t0 = time.time()
    OUT.mkdir(parents=True, exist_ok=True)
    tax = json.load(open(TAX, encoding="utf-8"))
    l1_name = {x["l1_id"]: x["l1_name"] for x in tax["l1"]}
    l2_name = {x["l2_id"]: x["l2_name"] for x in tax["l2"]}
    files = sorted(glob.glob(str(PRED / "shard_*.pred.parquet")))
    rows_total = 0; used = 0
    tot = Counter()          # (city, quarter) -> n
    l1c = defaultdict(Counter)  # (city, quarter) -> l1 -> n
    l2c = defaultdict(Counter)  # (city, quarter) -> l2 -> n
    for pf in files:
        tag = Path(pf).name.split(".")[0].replace("shard_", "")
        mf = META / f"fullscan_shard_{tag}.parquet"
        if not mf.exists():
            continue
        try:
            d = pd.read_parquet(pf, columns=["sample_id", "primary_l1", "primary_l2"]).astype({"sample_id": str})
            m = pd.read_parquet(mf, columns=["sample_id", "city", "message_date"]).astype({"sample_id": str}).drop_duplicates("sample_id")
        except Exception as e:
            print("skip invalid shard files", pf, str(e)[:120], flush=True)
            continue
        j = d.merge(m, on="sample_id", how="left")
        rows_total += len(j); used += 1
        q = j["message_date"].astype(str).map(quarter_of)
        city = j["city"].fillna("UNKNOWN").astype(str)
        for c, qq, l1, l2 in zip(city, q, j["primary_l1"].astype(str), j["primary_l2"].astype(str)):
            k = (c, qq)
            tot[k] += 1; l1c[k][l1] += 1; l2c[k][l2] += 1
        if used % 100 == 0:
            print(f"processed {used} shards rows={rows_total} elapsed={time.time()-t0:.1f}s", flush=True)
    cq_rows = []; cq_l1 = []; cq_top = []
    eligible = 0
    for (c, qq), n in tot.items():
        if n < MIN_ROWS:
            continue
        eligible += 1
        top1 = max(l1c[(c, qq)].items(), key=lambda kv: kv[1]) if l1c[(c, qq)] else ("", 0)
        cq_rows.append({"city": c, "quarter": qq, "rows": int(n), "top_l1_id": top1[0], "top_l1_name": l1_name.get(top1[0], ""),
                        "top_l1_share_pct": round(100.0 * top1[1] / n, 2)})
        for l1, cnt in l1c[(c, qq)].most_common():
            cq_l1.append({"city": c, "quarter": qq, "rows": int(n), "l1_id": l1, "l1_name": l1_name.get(l1, ""), "count": int(cnt), "share_pct": round(100.0 * cnt / n, 3)})
        for r, (l2, cnt) in enumerate(l2c[(c, qq)].most_common(10), 1):
            cq_top.append({"city": c, "quarter": qq, "rows": int(n), "rank": r, "l2_id": l2, "l2_name": l2_name.get(l2, ""), "count": int(cnt), "share_pct": round(100.0 * cnt / n, 3)})
    pd.DataFrame(cq_rows).to_csv(OUT / "CITY_QUARTER_SUMMARY.csv", index=False, encoding="utf-8-sig")
    pd.DataFrame(cq_l1).to_csv(OUT / "CITY_QUARTER_L1.csv", index=False, encoding="utf-8-sig")
    pd.DataFrame(cq_top).to_csv(OUT / "CITY_QUARTER_TOP10_L2.csv", index=False, encoding="utf-8-sig")
    summ = {"schema": "rads-full-scan-city-quarter-v1", "generated_at": time.strftime("%Y-%m-%dT%H:%M:%S%z"),
            "status": "COMPLETE" if rows_total == 1992550 else "PARTIAL", "rows_joined": int(rows_total), "shards_used": used,
            "min_rows_threshold": MIN_ROWS, "eligible_city_quarters": int(eligible), "cities_eligible": len({r["city"] for r in cq_rows}),
            "quarters_eligible": sorted({r["quarter"] for r in cq_rows})[:40], "elapsed_s": round(time.time() - t0, 1),
            "files": ["CITY_QUARTER_SUMMARY.csv", "CITY_QUARTER_L1.csv", "CITY_QUARTER_TOP10_L2.csv"],
            "note": "Partial results must not be published as full national history; used for batch city/quarter brief preparation after full scan completes."}
    (OUT / "CITY_QUARTER_SUMMARY_V1.json").write_text(json.dumps(summ, ensure_ascii=False, indent=2), encoding="utf-8")
    print(json.dumps({k: summ[k] for k in ["status", "rows_joined", "shards_used", "eligible_city_quarters", "cities_eligible", "elapsed_s"]}, ensure_ascii=False))


if __name__ == "__main__":
    main()
