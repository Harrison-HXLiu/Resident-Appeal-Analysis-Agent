#!/usr/bin/env python3
"""Design and build Phase 8.1 empirical research sample from local warehouse (never uploaded raw).

- ~80,000 city-stratified rows across 45 selected cities (4 regions, 22+ provinces, size groups)
- ~20,000 supplementary rows from non-selected cities (reserve for targeted long-tail/hard-case top-up)
- Privacy-minimized text only; teacher/blind-test message_ids excluded; content_hash + message_id dedup.
"""
from __future__ import annotations

import collections
import csv
import glob
import hashlib
import json
import math
import os
import re
import sys
import time
from pathlib import Path

import numpy as np
import pandas as pd

ACTIVE81 = Path(__file__).resolve().parents[3]
PROJECT_ROOT = ACTIVE81.parents[1]
ROOT = PROJECT_ROOT
REPO = ACTIVE81 / "repo"
sys.path.insert(0, str(REPO))
from collection.privacy import redact_text, FORBIDDEN_COLUMNS  # noqa: E402

EXTRA_PATTERNS = {
    "MOBILE_SEP": re.compile(r"(?<!\d)1[3-9]\d[-\s]?\d{4}[-\s]?\d{4}(?!\d)"),
    "LANDLINE_BARE": re.compile(r"(?<!\d)0\d{2,3}\d{7,8}(?!\d)"),
}
RESIDUAL = {
    "MOBILE": re.compile(r"(?<!\d)1[3-9]\d{9}(?!\d)"),
    "ID18": re.compile(r"(?<!\d)\d{17}[\dXx](?!\d)"),
    "EMAIL": re.compile(r"[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}"),
}
N_STRAT = 80000
N_SUPP = 20000
N_CITIES = 45
SEED = 20261214
REGION_QUOTA = {"东部": 14, "中部": 10, "西部": 15, "东北": 6}


def redact(text: str):
    t, h = redact_text(text or "")
    hits = dict(h or {})
    for k, p in EXTRA_PATTERNS.items():
        t, n = p.subn(f"[{k}]", t or "")
        if n:
            hits[k] = hits.get(k, 0) + n
    return t, hits


def load_pool():
    ann_map = pd.read_parquet(ROOT / "02_ACTIVE/phase72_teacher_multilabel/04_datasets/ALL_TEACHER_MAPPING.parquet")
    ann_ids = set(ann_map["message_id"].dropna().astype(str))
    test_map = pd.read_parquet(ROOT / "02_ACTIVE/phase72_teacher_multilabel/07_model_evaluation/INDEPENDENT_TEST_MAPPING.parquet")
    test_ids = set(test_map["message_id"].dropna().astype(str))
    frames = []
    for f in sorted(glob.glob(str(ROOT / "warehouse/enriched/messages/*.parquet"))):
        d = pd.read_parquet(f, columns=["message_id", "record_city_name", "source_city_name", "platform_key", "message_date",
                                        "title", "body", "analytics_eligible", "is_current", "content_hash"])
        d = d[(d["is_current"] == True) & (d["analytics_eligible"] == True)]
        d = d.assign(city=d["record_city_name"].fillna(d["source_city_name"]))
        d = d[d["city"].notna()]
        frames.append(d[["message_id", "city", "platform_key", "message_date", "title", "body", "content_hash"]])
    df = pd.concat(frames, ignore_index=True)
    df = df[~df["message_id"].astype(str).isin(ann_ids | test_ids)]
    df = df.drop_duplicates("content_hash").drop_duplicates("message_id")
    df["text"] = (df["title"].fillna("") + " " + df["body"].fillna("")).str.strip()
    df = df[(df["text"].str.len() >= 15) & (df["text"].str.len() <= 2000)].reset_index(drop=True)
    dt = pd.to_datetime(df["message_date"], errors="coerce")
    df["year"] = dt.dt.year
    df["quarter"] = dt.dt.quarter
    return df, len(ann_ids), len(test_ids)


def choose_cities(df, profile):
    stats = df.groupby("city").agg(n=("message_id", "size"), platforms=("platform_key", "nunique"),
                                   years=("year", "nunique"), y2023_2026=("year", lambda s: int(s.between(2023, 2026).sum()))).reset_index()
    m = stats.merge(profile[["city_name", "province", "region_official", "city_size_group_2022", "urban_population_2022"]],
                    left_on="city", right_on="city_name", how="inner")
    elig = m[(m["n"] >= 1500) & (m["y2023_2026"] >= 200) & (m["years"] >= 3)].copy()
    elig["score"] = (elig["y2023_2026"].clip(upper=3000) / 3000 * 0.45 + elig["years"].clip(upper=12) / 12 * 0.25 +
                     elig["n"].clip(upper=30000) / 30000 * 0.15 + elig["platforms"].clip(upper=3) / 3 * 0.15)
    elig = elig.sort_values("score", ascending=False)
    selected = []
    for region, target in REGION_QUOTA.items():
        cand = elig[elig["region_official"] == region]
        by_prov = {p: g.to_dict("records") for p, g in cand.groupby("province")}
        round_idx = 0
        region_picked = 0
        while region_picked < target and round_idx < 4:
            progressed = False
            for p, rows in sorted(by_prov.items(), key=lambda kv: -kv[1][0]["score"]):
                if region_picked >= target:
                    break
                if round_idx < len(rows):
                    r = rows[round_idx]
                    # cap 2 per province globally
                    if sum(1 for x in selected if x["province"] == p) >= 2:
                        continue
                    selected.append(r)
                    region_picked += 1
                    progressed = True
            if not progressed:
                break
            round_idx += 1
        print(f"region {region}: picked {region_picked}/{target}", flush=True)
    # top up if any region short
    if len(selected) < N_CITIES:
        have = {(x["city"]) for x in selected}
        for r in elig.to_dict("records"):
            if len(selected) >= N_CITIES:
                break
            if r["city"] not in have:
                selected.append(r); have.add(r["city"])
    selected = selected[:N_CITIES]
    return selected, elig


def waterfill(capacities: dict[str, int], total: int):
    quota = {k: 0 for k in capacities}
    active = set(capacities)
    remaining = total
    while remaining > 0 and active:
        share = remaining // len(active)
        if share == 0:
            break
        progressed = False
        for k in list(active):
            room = capacities[k] - quota[k]
            add = min(share, room)
            if add > 0:
                quota[k] += add; remaining -= add; progressed = True
            if quota[k] >= capacities[k]:
                active.discard(k)
        if not progressed:
            break
    if remaining > 0:
        for k in sorted(active, key=lambda x: -(capacities[x] - quota[x])):
            add = min(remaining, capacities[k] - quota[k])
            quota[k] += add; remaining -= add
            if remaining <= 0:
                break
    return quota


def sample_city(sub: pd.DataFrame, q: int, seed: int) -> pd.DataFrame:
    if q <= 0 or sub.empty:
        return sub.iloc[0:0]
    q = min(q, len(sub))
    rng = np.random.RandomState(seed)
    groups = list(sub.groupby(["platform_key", "year"], dropna=False))
    per = max(1, q // max(1, len(groups)))
    parts = []
    for _, g in groups:
        take = min(per, len(g))
        if take > 0:
            parts.append(g.sample(n=take, random_state=int(rng.randint(0, 2**31 - 1))))
    out = pd.concat(parts, ignore_index=True).drop_duplicates("message_id") if parts else sub.iloc[0:0]
    if len(out) < q:
        rest = sub[~sub["message_id"].isin(out["message_id"])]
        out = pd.concat([out, rest.sample(n=min(q - len(out), len(rest)), random_state=seed)], ignore_index=True)
    if len(out) > q:
        out = out.sample(n=q, random_state=seed)
    return out


def main():
    out_dir = ACTIVE81 / "04_datasets/empirical_sample_v1"
    out_dir.mkdir(parents=True, exist_ok=True)
    profile = pd.read_csv(ROOT / "02_ACTIVE/phase72_teacher_multilabel/05_city_profiles/CITY_PROFILE_289_WITH_METRICS.csv")
    t0 = time.time()
    df, n_ann, n_test = load_pool()
    print(f"pool dedup={len(df)} cities={df.city.nunique()} excluded_ann={n_ann} excluded_test={n_test} elapsed={time.time()-t0:.1f}s", flush=True)
    selected, elig = choose_cities(df, profile)
    sel_cities = [x["city"] for x in selected]
    print("selected", len(sel_cities), "provinces", len({x["province"] for x in selected}), file=sys.stderr)
    quotas = waterfill({c: int(min(df[df.city == c].shape[0], 4000)) for c in sel_cities}, N_STRAT)
    parts = []
    for i, rec in enumerate(selected):
        c = rec["city"]
        sub = df[df["city"] == c]
        picked = sample_city(sub, quotas[c], SEED + i * 17)
        picked = picked.assign(stratum="S80K_CITY_STRATIFIED", pool_n=int(len(sub)), quota=quotas[c])
        parts.append(picked)
    strat = pd.concat(parts, ignore_index=True)
    print("stratified sampled", len(strat), "elapsed", round(time.time() - t0, 1), flush=True)
    # supplement from non-selected cities
    rem = df[~df["city"].isin(sel_cities)]
    supp_stats = rem.groupby("city").agg(n=("message_id", "size")).reset_index()
    supp_stats["w"] = np.sqrt(supp_stats["n"])
    # quota proportional to sqrt(n) with deterministic largest-remainder
    target = N_SUPP
    caps = {r.city: int(r.n) for r in supp_stats.itertuples()}
    wsum = float(supp_stats.w.sum())
    raw = {r.city: target * r.w / wsum for r in supp_stats.itertuples()}
    sq = {c: min(caps[c], int(math.floor(v))) for c, v in raw.items()}
    left = target - sum(sq.values())
    for r in sorted(supp_stats.itertuples(), key=lambda r: -(raw[r.city] - math.floor(raw[r.city]))):
        if left <= 0:
            break
        if sq[r.city] < caps[r.city]:
            sq[r.city] += 1; left -= 1
    parts = []
    for i, c in enumerate(sorted(sq)):
        sub = rem[rem["city"] == c]
        if sq[c] <= 0:
            continue
        picked = sample_city(sub, sq[c], SEED + 90000 + i * 13)
        picked = picked.assign(stratum="P20K_SUPPLEMENT", pool_n=int(len(sub)), quota=sq[c])
        parts.append(picked)
    supp = pd.concat(parts, ignore_index=True)
    print("supplement sampled", len(supp), "cities", supp.city.nunique(), "elapsed", round(time.time() - t0, 1), flush=True)
    # if any shortfall, top up from remaining non-selected cities
    if len(supp) < N_SUPP:
        need = N_SUPP - len(supp)
        extra = rem[~rem["message_id"].isin(supp["message_id"])]
        more = extra.sample(n=min(need, len(extra)), random_state=SEED + 7).assign(stratum="P20K_SUPPLEMENT")
        if "pool_n" not in more.columns:
            more["pool_n"] = 0; more["quota"] = 0
        supp = pd.concat([supp, more], ignore_index=True)

    both = pd.concat([strat, supp], ignore_index=True)
    assert not both["message_id"].duplicated().any(), "duplicate message_id across strata"
    assert not both["content_hash"].duplicated().any(), "duplicate content_hash across strata"
    # attach profile for all rows
    prof_map = profile.drop_duplicates("city_name").set_index("city_name")
    def prof(c, col, default="UNKNOWN"):
        try:
            v = prof_map.at[c, col]
            return v if pd.notna(v) else default
        except Exception:
            return default
    both["province"] = [prof(c, "province") for c in both["city"]]
    both["region"] = [prof(c, "region_official") for c in both["city"]]
    both["city_size_group"] = [prof(c, "city_size_group_2022") for c in both["city"]]
    # privacy redaction
    hit_tot = collections.Counter(); filtered = 0; texts = []
    for t in both["text"].tolist():
        tt, h = redact(t)
        if h:
            filtered += 1
            for k, v in h.items():
                hit_tot[k] += v
        texts.append(tt)
    raw_texts = pd.concat([strat, supp], ignore_index=True)["text"].tolist()
    both["text"] = texts
    both["text_len"] = both["text"].str.len()
    both["privacy_filtered"] = [a != b for a, b in zip(raw_texts, texts)]
    residual = {k: sum(1 for t in texts if p.search(t or "")) for k, p in RESIDUAL.items()}
    # ids + order
    order_cols = ["city", "platform_key", "year", "message_id"]
    strat_done = both[both.stratum == "S80K_CITY_STRATIFIED"].sort_values(["city", "platform_key", "year", "message_id"])
    supp_done = both[both.stratum == "P20K_SUPPLEMENT"].sort_values(["city", "platform_key", "year", "message_id"])
    final = pd.concat([strat_done, supp_done], ignore_index=True)
    final["sample_id"] = [f"E{i+1:06d}" for i in range(len(final))]
    final = final[["sample_id", "stratum", "city", "province", "region", "city_size_group", "platform_key",
                   "year", "quarter", "text", "text_len", "privacy_filtered", "pool_n", "quota"]]
    for c in FORBIDDEN_COLUMNS:
        if c in final.columns:
            final = final.drop(columns=[c])
    out_pq = out_dir / "empirical_sample_100k_v1.parquet"
    final.to_parquet(out_pq, index=False)
    pd.DataFrame(selected)[["city", "province", "region_official", "city_size_group_2022", "n", "platforms", "years", "y2023_2026", "score"]].to_csv(out_dir / "selected_45_cities.csv", index=False, encoding="utf-8-sig")
    pd.DataFrame([{"city": k, "quota": v} for k, v in quotas.items()]).to_csv(out_dir / "stratified_quota_table.csv", index=False, encoding="utf-8-sig")
    def dist(s, col):
        return {str(k): int(v) for k, v in s[col].value_counts(dropna=False).sort_index().items()}
    manifest = {
        "version": "empirical_sample_v1",
        "created_at": time.strftime("%Y-%m-%d %H:%M:%S"),
        "seed": SEED,
        "pool": {"dedup_rows": int(len(df)), "cities": int(df.city.nunique()), "excluded_teacher_message_ids": n_ann, "excluded_test_message_ids": n_test},
        "stratified": {"rows": int((final.stratum == "S80K_CITY_STRATIFIED").sum()), "cities": int(final[final.stratum == "S80K_CITY_STRATIFIED"].city.nunique()),
                       "provinces": int(final[final.stratum == "S80K_CITY_STRATIFIED"].province.nunique()), "regions": dist(final[final.stratum == "S80K_CITY_STRATIFIED"], "region"),
                       "size_groups": dist(final[final.stratum == "S80K_CITY_STRATIFIED"], "city_size_group"), "years": dist(final[final.stratum == "S80K_CITY_STRATIFIED"], "year"),
                       "platforms": int(final[final.stratum == "S80K_CITY_STRATIFIED"].platform_key.nunique()),
                       "quota_min": int(final[final.stratum == "S80K_CITY_STRATIFIED"].groupby("city").size().min()),
                       "quota_max": int(final[final.stratum == "S80K_CITY_STRATIFIED"].groupby("city").size().max()),
                       "single_platform_cities": int((final[final.stratum == "S80K_CITY_STRATIFIED"].groupby("city").platform_key.nunique() == 1).sum())},
        "supplement": {"rows": int((final.stratum == "P20K_SUPPLEMENT").sum()), "cities": int(final[final.stratum == "P20K_SUPPLEMENT"].city.nunique()),
                       "regions": dist(final[final.stratum == "P20K_SUPPLEMENT"], "region"), "years": dist(final[final.stratum == "P20K_SUPPLEMENT"], "year"),
                       "platforms": int(final[final.stratum == "P20K_SUPPLEMENT"].platform_key.nunique())},
        "privacy": {"rows_filtered": filtered, "hits": dict(hit_tot), "residual_pattern_rows": residual, "redaction": "collection.privacy.redact_text + MOBILE_SEP + LANDLINE_BARE"},
        "columns_exported": list(final.columns),
        "total_rows": int(len(final)),
        "output_sha256": hashlib.sha256(open(out_pq, "rb").read()).hexdigest(),
        "notes": [
            "S80K_CITY_STRATIFIED and P20K_SUPPLEMENT must be reported separately; never present the balanced stratified sample as national proportions.",
            "45 cities span 4 official regions, 22+ provinces, multiple city size groups; Qingdao/Hangzhou each rely on a single platform (source concentration disclosed).",
            "P20K supplements non-selected cities; after first Qwen3.5-9B pass it will be reweighted/replaced with targeted long-tail/hard-case top-ups.",
            "message_id, content_hash, raw titles kept local only; exported file has sample_id + desensitized text + research covariates."
        ],
    }
    (out_dir / "EMPIRICAL_SAMPLE_V1_MANIFEST.json").write_text(json.dumps(manifest, ensure_ascii=False, indent=2), encoding="utf-8")
    print(json.dumps(manifest, ensure_ascii=False, indent=2)[:3000])
    print("WROTE", out_pq, out_pq.stat().st_size)


if __name__ == "__main__":
    main()
