"""Build official bulletin harvest tasks from V94's already-verified src_url URLs."""
from __future__ import annotations

import argparse
from typing import Any
import hashlib
import json
from pathlib import Path
from urllib.parse import urlsplit

import pandas as pd

SRC_URL_COLS = [
    "permanent_pop_wan_src_url", "gdp_yi_src_url", "urban_income_yuan_src_url",
    "gdp_per_capita_yuan_src_url", "first_industry_share_src_url", "second_industry_share_src_url",
    "rural_income_yuan_src_url", "all_income_yuan_src_url",
]
TARGET_METRICS = [
    "registered_pop_wan", "permanent_pop_wan", "urban_income_yuan", "gdp_per_capita_yuan",
    "gdp_yi", "first_industry_value_yi", "second_industry_value_yi", "third_industry_value_yi",
    "first_industry_share", "second_industry_share", "third_industry_share",
]


def build(v94_csv: Path) -> list[dict[str, Any]]:
    v = pd.read_csv(v94_csv, dtype={"reporting_city_id": str}, encoding="utf-8-sig", low_memory=False)
    tasks: dict[tuple[str, str], dict[str, Any]] = {}
    for _, r in v.iterrows():
        cid = str(r["reporting_city_id"]).zfill(6)
        cname = str(r["city_name"])
        prov = str(r["province"])
        need = [m for m in TARGET_METRICS if m not in v.columns or pd.isna(pd.to_numeric(r.get(m), errors="coerce"))]
        # Also need industry absolute values which V94 never stored as columns
        for m in ("first_industry_value_yi", "second_industry_value_yi", "third_industry_value_yi"):
            if m not in need:
                need.append(m)
        # candidate URLs in priority order (population/gdp/income pages likely main bulletin)
        urls: list[tuple[str, str]] = []
        for col in SRC_URL_COLS:
            val = r.get(col)
            if val is None or not isinstance(val, str) or not val.startswith(("http://", "https://")):
                continue
            u = val.strip()
            if any(bad in u.lower() for bad in ("robots.txt",)):
                continue
            host = urlsplit(u).netloc.lower()
            if not host or "people.com.cn" in host:
                continue  # never touch People.cn hosts in stats harvester
            metric_hint = col.replace("_src_url", "")
            org_col = metric_hint + "_org"
            org = str(r.get(org_col)) if org_col in v.columns and pd.notna(r.get(org_col)) else None
            urls.append((u, org))

        # rank URLs by how many needed metrics that URL's column metric relates to
        seen_u = set()
        ordered_u = []
        for u, org in urls:
            if u in seen_u:
                continue
            seen_u.add(u)
            ordered_u.append((u, org))

        for u, org in ordered_u[:6]:  # up to 6 verified official URLs per city (dedup by url+city)
            key = (u, cid)
            tid = hashlib.sha1(f"{u}|{cid}".encode("utf-8")).hexdigest()[:24]
            # if url already assigned to a DIFFERENT city with same task hash? key includes city_id
            if key in tasks:
                continue
            tasks[key] = {
                "task_id": tid, "url": u, "city_id": cid, "city_name": cname, "province": prov,
                "needed_metrics": need, "source_org_hint": org,
            }
    out = list(tasks.values())
    # sort so cities with most missing registered_pop come first for quick M impact
    reg_missing_cities = set(v[pd.to_numeric(v.get("registered_pop_wan"), errors="coerce").isna()]["reporting_city_id"].astype(str).str.zfill(6))
    out.sort(key=lambda t: (0 if t["city_id"] in reg_missing_cities else 1, t["city_id"], t["url"]))
    return out


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--v94", type=Path, required=True)
    ap.add_argument("--out", type=Path, required=True)
    a = ap.parse_args()
    t = build(a.v94)
    a.out.parent.mkdir(parents=True, exist_ok=True)
    a.out.write_text(json.dumps(t, ensure_ascii=False, indent=1), encoding="utf-8")
    hosts = len({urlsplit(x["url"]).netloc.lower() for x in t})
    print(json.dumps({"tasks": len(t), "distinct_urls": len({x['url'] for x in t}), "distinct_hosts": hosts, "cities_covered": len({x['city_id'] for x in t})}, ensure_ascii=False))


if __name__ == "__main__":
    main()
