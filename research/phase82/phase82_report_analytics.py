#!/usr/bin/env python3
"""Phase 8.2 — server-side report analytics (national research report + >=10 city briefs).
Uses: 100K empirical sample + v2expand full-100K predictions; V94 289-city attributes; full-history response
efficiency audit; 1,200 attribute AI trial + consistency; optional 10K rescan predictions joined to the response
efficiency extract for topic-level reply metrics. All outputs explicitly label sample scope (not national natural shares)."""
from __future__ import annotations

import argparse
import glob
import json
import time
from pathlib import Path

import numpy as np
import pandas as pd

EMP = "/root/autodl-tmp/rads/datasets/phase81/empirical_sample_100k_v1.parquet"
PRED_GLOB = "/root/autodl-tmp/rads/outputs/phase81/full100k_v2_shards/shard_*.parquet"
TAX = "/root/autodl-tmp/rads/datasets/phase81/taxonomy/TAXONOMY_V01.json"
V94 = "/root/autodl-tmp/rads/datasets/phase82/report_inputs/CITY_PROFILE_289_WITH_METRICS_V94.csv"
RESP_DIR = "/root/autodl-tmp/rads/outputs/phase82/response_efficiency_full_v1"
ATTR_AI = "/root/autodl-tmp/rads/datasets/phase82/report_inputs/ATTR_AI_full1200.parquet"
ATTR_CONS = "/root/autodl-tmp/rads/datasets/phase82/report_inputs/ATTR_AI_CONSISTENCY_V1.json"
RESP_EFF_CHUNKS = "/root/autodl-tmp/rads/datasets/phase82/response_v1/eff_chunk_*.parquet"
OUT = "/root/autodl-tmp/rads/outputs/phase82/report_analytics_v1"
PREF_CITIES = ["深圳市", "杭州市", "成都市", "苏州市", "青岛市", "厦门市", "南宁市", "襄阳市", "大庆市", "乐山市", "十堰市", "双鸭山市", "温州市", "东营市"]
# Sample cities absent from the 289-city V94 profile with UNKNOWN source geography: official administrative-division fallback.
CITY_GEO_FALLBACK = {
    "东营市": {"province": "山东省", "region_official": "东部"},
    "温州市": {"province": "浙江省", "region_official": "东部"},
}


def share_table(df, col, name, top=None):
    vc = df[col].value_counts(dropna=False)
    t = pd.DataFrame({"name": vc.index.astype(str), "count": vc.values})
    t["share_pct"] = (100.0 * t["count"] / max(1, len(df))).round(3)
    if top:
        t = t.head(top)
    t.to_csv(Path(OUT) / f"{name}.csv", index=False)
    return t


def l1_share_matrix(df, group_col, name, min_n=100, level="primary_l1"):
    rows = []
    for g, sub in df.groupby(group_col, dropna=False):
        if len(sub) < min_n:
            continue
        vc = sub[level].value_counts(normalize=True) * 100.0
        rec = {group_col: "" if pd.isna(g) else str(g), "n": int(len(sub))}
        rec.update({str(k): round(float(v), 2) for k, v in vc.items()})
        rows.append(rec)
    out = pd.DataFrame(rows)
    if len(out):
        out.to_csv(Path(OUT) / f"{name}.csv", index=False)
    return out


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--rescan-pred", default="")
    ap.add_argument("--out", default=OUT)
    args = ap.parse_args()
    out_dir = Path(args.out); out_dir.mkdir(parents=True, exist_ok=True)
    t0 = time.time()
    tax = json.load(open(TAX, encoding="utf-8"))
    l1_name = {x["l1_id"]: x["l1_name"] for x in tax["l1"]}
    l2_by = {x["l2_id"]: x for x in tax["l2"]}
    l2_name = {x["l2_id"]: x["l2_name"] for x in tax["l2"]}

    emp = pd.read_parquet(EMP)
    preds = pd.concat([pd.read_parquet(f) for f in sorted(glob.glob(PRED_GLOB))], ignore_index=True)
    for c in ["sample_id"]:
        emp[c] = emp[c].astype(str); preds[c] = preds[c].astype(str)
    df = emp.merge(preds[["sample_id", "primary_l1", "primary_l2", "secondary_l2", "parse_ok", "legal_l2", "mean_logprob"]], on="sample_id", how="left")
    df["l1_name"] = df["primary_l1"].map(l1_name)
    df["l2_name"] = df["primary_l2"].map(l2_name)
    df["sec_n"] = df["secondary_l2"].apply(lambda x: 0 if x is None or (isinstance(x, float) and np.isnan(x)) else len(list(x)))
    df["year_i"] = pd.to_numeric(df["year"], errors="coerce")
    df["period"] = pd.cut(df["year_i"], bins=[2000, 2015, 2019, 2022, 2027], labels=["2015年及以前", "2016-2019", "2020-2022", "2023-2026"]).astype(str)
    df.to_parquet(out_dir / "labeled_100k_v2expand_v1.parquet", index=False)
    S80 = df[df["stratum"] == "S80K_CITY_STRATIFIED"]
    P20 = df[df["stratum"] == "P20K_SUPPLEMENT"]
    res = {"schema": "rads-phase82-report-analytics-v1", "generated_at": time.strftime("%Y-%m-%dT%H:%M:%S%z"),
           "scope_notes": [
               "100K empirical sample = S80K_CITY_STRATIFIED (45 cities) + P20K_SUPPLEMENT (platform supplement); it is NOT a national natural-proportion sample.",
               "Labels are v2expand_r16 constrained SFT predictions (AI model outputs), not human gold.",
               "City-level reference means use 45-city equal weight as a candidate metric, not a client-confirmed standard.",
           ]}
    # ---------- overview ----------
    l1_all = share_table(df, "primary_l1", "L1_DIST_ALL")
    share_table(S80, "primary_l1", "L1_DIST_S80K")
    share_table(P20, "primary_l1", "L1_DIST_P20K")
    l1_all["name_cn"] = l1_all["name"].map(l1_name)
    l1_all.to_csv(out_dir / "L1_DIST_ALL.csv", index=False)
    l2_all = df["primary_l2"].value_counts().reset_index()
    l2_all.columns = ["l2_id", "count"]
    l2_all["l2_name"] = l2_all["l2_id"].map(l2_name)
    l2_all["l1_id"] = l2_all["l2_id"].map(lambda x: l2_by.get(x, {}).get("l1_id"))
    l2_all["share_pct"] = (100.0 * l2_all["count"] / len(df)).round(3)
    l2_all.to_csv(out_dir / "L2_DIST_ALL.csv", index=False)
    top5_l1 = l1_all["name"].head(5).tolist()
    top5_l2 = {}
    for lid in top5_l1:
        sub = df[df["primary_l1"] == lid]
        vc = sub["primary_l2"].value_counts()
        top5_l2[lid] = [{"l2_id": k, "l2_name": l2_name.get(k), "count": int(v), "share_in_l1_pct": round(100.0 * v / len(sub), 2)} for k, v in vc.head(8).items()]
    res["overview"] = {
        "rows": int(len(df)), "strata": df["stratum"].value_counts().to_dict(), "cities": int(df["city"].nunique()),
        "provinces": int(df["province"].nunique()), "platforms": int(df["platform_key"].nunique()),
        "years": [int(df["year_i"].min()), int(df["year_i"].max())],
        "parse_ok_rate": float(df["parse_ok"].mean()), "legal_l2_rate": float(df["legal_l2"].mean()),
        "l1_active": int(df["primary_l1"].nunique()), "l2_active": int(df["primary_l2"].nunique()),
        "secondary_nonempty": int((df["sec_n"] > 0).sum()), "secondary_rate_pct": round(100.0 * float((df["sec_n"] > 0).mean()), 3),
        "secondary_mean_per_row": round(float(df["sec_n"].mean()), 4),
        "l1_distribution": [{"l1_id": r["name"], "l1_name": l1_name.get(r["name"]), "count": int(r["count"]), "share_pct": float(r["share_pct"])} for _, r in l1_all.iterrows()],
        "top20_l2": l2_all.head(20).to_dict(orient="records"),
        "top5_l1_top_l2": top5_l2,
    }
    # ---------- structure ----------
    l1_share_matrix(df, "region", "L1_BY_REGION")
    l1_share_matrix(S80, "region", "L1_BY_REGION_S80K")
    l1_share_matrix(df, "city_size_group", "L1_BY_CITY_SIZE")
    l1_share_matrix(S80, "city_size_group", "L1_BY_CITY_SIZE_S80K")
    l1_share_matrix(df, "period", "L1_BY_PERIOD")
    l1_share_matrix(df, "year_i", "L1_BY_YEAR", min_n=50)
    # top L2 per region / size
    for gcol, nm in [("region", "TOP_L2_BY_REGION"), ("city_size_group", "TOP_L2_BY_CITY_SIZE")]:
        rows = []
        for g, sub in df.groupby(gcol):
            if len(sub) < 200:
                continue
            vc = sub["primary_l2"].value_counts().head(8)
            for k, v in vc.items():
                rows.append({gcol: str(g), "l2_id": k, "l2_name": l2_name.get(k), "l1_id": l2_by.get(k, {}).get("l1_id"), "count": int(v), "share_pct": round(100.0 * v / len(sub), 2)})
        pd.DataFrame(rows).to_csv(out_dir / f"{nm}.csv", index=False)
    # V94 attributes merge
    v94 = pd.read_csv(V94, encoding="utf-8-sig")
    v94 = v94.rename(columns={"city_name": "city"})
    keep94 = [c for c in ["city", "province", "region_official", "urban_population_2022", "city_size_group_2022", "resource_city_2013", "resource_city_type_2013", "forest_city_2013", "gdp_yi", "gdp_yi_year", "gdp_per_capita_yuan", "gdp_per_capita_yuan_year", "urban_income_yuan", "urban_income_yuan_year", "permanent_pop_wan", "permanent_pop_wan_year", "urbanization_rate", "urbanization_rate_year", "second_industry_share", "per_capita_gdp", "urban_disposable_income"] if c in v94.columns]
    v94s = v94[keep94].drop_duplicates("city")
    m94 = df.merge(v94s, on="city", how="left")
    res["v94_merge"] = {"sample_rows": int(len(df)), "matched_rows": int(m94["province_y"].notna().sum()) if "province_y" in m94.columns else int(m94["gdp_yi"].notna().sum()),
                        "cities_matched": int(df["city"].isin(set(v94s["city"])).groupby(df["city"]).any().sum()), "cities_in_sample": int(df["city"].nunique())}
    for col, alt, nm in [("gdp_per_capita_yuan", "per_capita_gdp", "L1_BY_GDP_QUARTILE"), ("urban_income_yuan", "urban_disposable_income", "L1_BY_INCOME_QUARTILE")]:
        vals = pd.to_numeric(m94[col], errors="coerce") if col in m94.columns else pd.Series(dtype=float)
        if vals.notna().sum() < 1000 and alt in m94.columns:
            vals = pd.to_numeric(m94[alt], errors="coerce")
        if vals.notna().sum() > 1000:
            q = pd.qcut(vals, 4, labels=["Q1低", "Q2中低", "Q3中高", "Q4高"], duplicates="drop").astype(str)
            m94["_q"] = q.where(vals.notna(), "缺失")
            l1_share_matrix(m94, "_q", nm, min_n=100)
            rows = []
            for g, sub in m94[m94["_q"] != "缺失"].groupby("_q"):
                vc = sub["primary_l2"].value_counts().head(6)
                for k, v in vc.items():
                    rows.append({"group": str(g), "l2_id": k, "l2_name": l2_name.get(k), "count": int(v), "share_pct": round(100.0 * v / len(sub), 2)})
            pd.DataFrame(rows).to_csv(out_dir / f"TOP_L2_BY_{nm.split('_')[-2]}.csv", index=False)
    res["structure_notes"] = ["城乡对比字段不可直接获得；改用城市规模分组、区域分组、V94经济分组替代，并明确口径。",
                               "不同时期/来源差异见 L1_BY_PERIOD / L1_BY_YEAR / S80K vs P20K 分布。"]
    # ---------- response efficiency ----------
    resp_json = json.load(open(Path(RESP_DIR) / "RESPONSE_EFFICIENCY_FULL_V1.json", encoding="utf-8"))
    ac = resp_json["all_current"]; dd = resp_json["dedup"]
    city = pd.read_csv(Path(RESP_DIR) / "BY_CITY_ALL_CURRENT.csv")
    city_ok = city[city["valid_pairs"] >= 1000].copy()
    fast = city_ok.sort_values("median_days").head(5)
    slow = city_ok.sort_values("median_days", ascending=False).head(5)
    res["response_efficiency"] = {
        "metric_name": resp_json["naming"]["metric_name"],
        "naming_restriction": resp_json["naming"]["restriction"],
        "all_current": {"rows": ac["rows"], "msg_coverage_pct": ac["message_time"]["coverage_raw_pct"],
                        "reply_coverage_pct": ac["reply_time"]["coverage_raw_pct"], "no_usable_reply_pct": ac["reply_time"]["no_usable_reply_pct"],
                        "negative_rows": ac["anomalies"]["negative_duration_rows"], "future_message": ac["anomalies"]["message_future_after_cutoff"],
                        "future_reply": ac["anomalies"]["reply_future_after_cutoff"], "duration": ac["valid_duration_pairs"]["duration_summary_nonnegative"],
                        "window_reply_rates": {k: v["rate_pct"] for k, v in ac["observation_window_reply_rates"].items()}},
        "dedup": {"rows": dd["rows"], "negative_rows": dd["anomalies"]["negative_duration_rows"], "duration": dd["valid_duration_pairs"]["duration_summary_nonnegative"],
                  "window_reply_rates": {k: v["rate_pct"] for k, v in dd["observation_window_reply_rates"].items()}},
        "fastest_cities_median_days": fast[["city", "rows", "valid_pairs", "median_days", "p75_days", "p90_days", "reply_rate_30d_pct"]].round(3).to_dict(orient="records"),
        "slowest_cities_median_days": slow[["city", "rows", "valid_pairs", "median_days", "p75_days", "p90_days", "reply_rate_30d_pct"]].round(3).to_dict(orient="records"),
        "year_table_top": pd.read_csv(Path(RESP_DIR) / "BY_YEAR_DEDUP.csv").tail(6).to_dict(orient="records"),
    }
    # ---------- optional 10K rescan topic-level reply join ----------
    if args.rescan_pred and Path(args.rescan_pred).exists():
        rp = pd.read_parquet(args.rescan_pred)
        if "pid" not in rp.columns:
            rp["pid"] = rp["sample_id"].astype(str)
        if "pred_l1" not in rp.columns:
            rp["pred_l1"] = rp["primary_l1"]
            rp["pred_l2"] = rp["primary_l2"]
        eff = pd.concat([pd.read_parquet(f, columns=["pid", "city", "has_reply_body", "message_date", "reply_date", "reply_date_status", "message_date_status", "reply_datetime", "message_datetime", "message_date_status"])
                         for f in sorted(glob.glob(RESP_EFF_CHUNKS))], ignore_index=True)
        eff = eff.drop_duplicates("pid")
        rp["pid"] = rp["pid"].astype(str)
        j = rp.merge(eff, on="pid", how="left")
        j["l1_name"] = j["pred_l1"].map(l1_name)
        j["msg_dt"] = pd.to_datetime(j["message_datetime"], errors="coerce").combine_first(pd.to_datetime(j["message_date"], errors="coerce", format="mixed"))
        j["rep_dt"] = pd.to_datetime(j["reply_datetime"], errors="coerce").combine_first(pd.to_datetime(j["reply_date"], errors="coerce", format="mixed"))
        cutoff = pd.Timestamp("2026-12-14 23:59:59")
        j["ok_msg"] = j["msg_dt"].notna() & (j["msg_dt"] <= cutoff)
        j["ok_rep"] = j["rep_dt"].notna() & (j["rep_dt"] <= cutoff)
        j["dur"] = np.where(j["ok_msg"] & j["ok_rep"], (j["rep_dt"] - j["msg_dt"]).dt.total_seconds() / 86400.0, np.nan)
        rows = []
        for lid, g in j.groupby("pred_l1"):
            ok = g[g["dur"].notna() & (g["dur"] >= 0)]
            den30 = g["ok_msg"] & (g["msg_dt"] <= cutoff - pd.Timedelta(days=30))
            obs30 = den30 & g["dur"].notna() & (g["dur"] >= 0) & (g["dur"] <= 30)
            rows.append({"l1_id": lid, "l1_name": l1_name.get(lid), "n": int(len(g)), "reply_coverage_pct": round(100.0 * float(g["ok_rep"].mean()), 2),
                         "valid_pairs": int(len(ok)), "median_days": round(float(ok["dur"].median()), 3) if len(ok) else None,
                         "p75_days": round(float(ok["dur"].quantile(0.75)), 3) if len(ok) else None, "p90_days": round(float(ok["dur"].quantile(0.9)), 3) if len(ok) else None,
                         "within_7d_pct": round(100.0 * float((ok["dur"] <= 7).mean()), 2) if len(ok) else None,
                         "reply_rate_30d_pct": round(100.0 * float(obs30.sum() / max(1, den30.sum())), 2) if den30.sum() else None,
                         "reply_rate_30d_denominator": int(den30.sum())})
        tr = pd.DataFrame(rows).sort_values("n", ascending=False)
        tr.to_csv(out_dir / "TOPIC_RESPONSE_10K.csv", index=False)
        res["topic_response_10k"] = {"source": "national_rescan_v2_2026 10K sample predictions joined to response efficiency extract on pid",
                                     "rows": int(len(j)), "matched_eff": int(j["message_datetime"].notna().sum() + j["message_date"].notna().sum() > 0), "table": rows}
    # ---------- attributes ----------
    attr = pd.read_parquet(ATTR_AI)
    cons = json.load(open(ATTR_CONS, encoding="utf-8"))
    res["attributes"] = {
        "nature_distribution_p1": attr["nature_ai"].astype(str).str.split("|").str[0].value_counts().to_dict(),
        "sentiment_distribution_p1": attr["sentiment_ai"].astype(str).str.split("|").str[0].value_counts().to_dict(),
        "trials_n": int(len(attr)), "has_reply_text": int(attr["has_reply_text"].sum()) if "has_reply_text" in attr.columns else None,
        "consistency_nature": cons.get("nature", {}), "consistency_sentiment": cons.get("sentiment", {}),
        "consistency_response_mode_exact_set_agreement": cons.get("response_mode", {}).get("exact_set_agreement"),
        "note": "1,200-row AI trial; AI-AI test-retest consistency is NOT accuracy; no human gold.",
    }
    rm_sum = Path("/root/autodl-tmp/rads/outputs/phase82/response_mode_v1/RESPONSE_MODE_BLIND_SUMMARY_V1.json")
    if rm_sum.exists():
        res["response_mode_blind_v1"] = json.load(open(rm_sum, encoding="utf-8"))
    # ---------- city briefs facts (>=10 representative cities) ----------
    sample_cities = df["city"].value_counts()
    chosen = [c for c in PREF_CITIES if c in sample_cities.index][:14]
    if len(chosen) < 12:
        for c in sample_cities.index:
            if c not in chosen:
                chosen.append(c)
            if len(chosen) >= 12:
                break
    # equal-weight 45-city reference shares (S80K cities)
    s80_cities = S80["city"].value_counts()
    s80_cities = s80_cities[s80_cities >= 200].index.tolist()
    ref_l2 = {}
    for c in s80_cities:
        sub = S80[(S80["city"] == c) & (S80["primary_l2"].notna())]
        for k, v in (sub["primary_l2"].value_counts(normalize=True) * 100.0).items():
            ref_l2.setdefault(k, []).append(v)
    ref_mean = {k: float(np.mean(v)) for k, v in ref_l2.items()}
    city_resp = city.set_index("city").to_dict(orient="index")
    city_briefs = {}
    for c in chosen:
        sub_all = df[df["city"] == c]
        sub_recent = sub_all[sub_all["year_i"] >= 2023]
        sub_rec = sub_recent if len(sub_recent) >= 150 else sub_all
        vc_l2 = sub_rec["primary_l2"].value_counts()
        top10 = [{"rank": i + 1, "l2_id": k, "l2_name": l2_name.get(k), "l1_id": l2_by.get(k, {}).get("l1_id"), "l1_name": l1_name.get(l2_by.get(k, {}).get("l1_id")),
                  "count": int(v), "share_pct": round(100.0 * v / len(sub_rec), 2)} for i, (k, v) in enumerate(vc_l2.head(10).items())]
        # city features vs equal-weight 45-city reference (recent-window preferred, fallback all)
        base_l2 = sub_rec["primary_l2"].value_counts(normalize=True) * 100.0
        city_counts = sub_rec["primary_l2"].value_counts()
        diffs = []
        for k in city_counts[city_counts >= 3].index:
            if k in ref_mean and k in base_l2.index:
                diffs.append((k, float(base_l2[k] - ref_mean[k]), int(city_counts[k]), float(base_l2[k]), ref_mean[k]))
        diffs.sort(key=lambda x: -x[1])
        features_pos = [{"l2_id": k, "l2_name": l2_name.get(k), "city_share_pct": round(cs, 2), "ref45_equal_weight_pct": round(rs, 2), "diff_pp": round(d, 2), "count": cnt} for k, d, cnt, cs, rs in diffs[:2]]
        features_neg = [{"l2_id": k, "l2_name": l2_name.get(k), "city_share_pct": round(cs, 2), "ref45_equal_weight_pct": round(rs, 2), "diff_pp": round(d, 2), "count": cnt} for k, d, cnt, cs, rs in sorted(diffs, key=lambda x: x[1])[:2]]
        # latest-year change: 2025 vs 2024 L1 shares within city sample
        y25 = sub_all[sub_all["year_i"] == 2025]; y24 = sub_all[sub_all["year_i"] == 2024]
        changes = []
        if len(y25) >= 30 and len(y24) >= 30:
            s25 = y25["primary_l1"].value_counts(normalize=True) * 100.0
            s24 = y24["primary_l1"].value_counts(normalize=True) * 100.0
            keys = sorted(set(s25.index) | set(s24.index), key=lambda k: -abs(float(s25.get(k, 0) - s24.get(k, 0))))
            for k in keys[:4]:
                changes.append({"l1_id": k, "l1_name": l1_name.get(k), "share_2024_pct": round(float(s24.get(k, 0)), 2), "share_2025_pct": round(float(s25.get(k, 0)), 2),
                                "change_pp": round(float(s25.get(k, 0) - s24.get(k, 0)), 2), "n_2024": int(len(y24)), "n_2025": int(len(y25))})
        # V94 attrs (with official geography fallback only when V94 lacks the city and source geo is UNKNOWN)
        v = v94s[v94s["city"] == c]
        raw_prov = str(sub_all["province"].iloc[0]) if len(sub_all) else "UNKNOWN"
        if len(v):
            province = str(v["province"].iloc[0]) if raw_prov in ("UNKNOWN", "nan", "None", "") else raw_prov
            attrs = v.iloc[0].dropna().to_dict()
            geo_source = "v94"
        elif c in CITY_GEO_FALLBACK:
            geo_fb = CITY_GEO_FALLBACK[c]
            province = geo_fb["province"]
            attrs = {"province": geo_fb["province"], "region_official": geo_fb["region_official"]}
            geo_source = "official_fallback"
        else:
            province = "—" if raw_prov in ("UNKNOWN", "nan", "None", "") else raw_prov
            attrs = {}
            geo_source = "missing"
        r = city_resp.get(c, {})
        resp = {}
        for k in ["rows", "reply_usable_pct", "valid_pairs", "median_days", "p75_days", "p90_days", "within_7d_pct", "reply_rate_30d_pct"]:
            if k in r:
                val = r[k]
                if isinstance(val, (np.floating, float)):
                    val = None if pd.isna(val) else float(val)
                elif isinstance(val, (np.integer,)):
                    val = int(val)
                resp[k] = val
        if int(resp.get("valid_pairs", 0) or 0) == 0:
            resp["reply_time_missing"] = True
            for k in ("reply_usable_pct", "median_days", "p75_days", "p90_days", "within_7d_pct", "reply_rate_30d_pct"):
                resp[k] = None
        else:
            resp["reply_time_missing"] = False
        city_briefs[c] = {
            "city": c, "province": province, "sample_rows": int(len(sub_all)),
            "recent_window": "2023-2026" if len(sub_recent) >= 150 else "all-years", "recent_rows": int(len(sub_rec)),
            "stratum_counts": sub_all["stratum"].value_counts().to_dict(),
            "geo_source": geo_source,
            "v94_attributes": {k: (float(vv) if isinstance(vv, (np.floating, float)) and not pd.isna(vv) else (int(vv) if isinstance(vv, (np.integer,)) else str(vv))) for k, vv in attrs.items()},
            "top10_l2": top10,
            "features_over_represented": features_pos, "features_under_represented": features_neg,
            "change_2025_vs_2024_l1": changes,
            "response_full_history": resp,
        }
    res["city_briefs"] = {"cities": chosen, "reference": "45-city equal-weight mean of S80K city shares (candidate metric, not client-confirmed)", "facts": city_briefs}
    # ---------- suggestion cues (exploratory, rule-based) ----------
    cue = r"建议|增设|增加|延长|优化|完善|加强|呼吁|应当|应该|增设|希望政府|期盼"
    sm = S80[S80["text"].astype(str).str.contains(cue, regex=True, na=False)].copy()
    sg = sm.groupby("primary_l2").agg(messages=("sample_id", "size"), cities=("city", "nunique")).reset_index()
    sg["l2_name"] = sg["primary_l2"].map(l2_name)
    sg["l1_id"] = sg["primary_l2"].map(lambda x: l2_by.get(x, {}).get("l1_id"))
    sg = sg.sort_values(["cities", "messages"], ascending=False).head(15)
    sg.to_csv(out_dir / "QUESTION_SUGGESTION_TOPICS.csv", index=False)
    res["suggestion_topics"] = {"method": "rule-based suggestion-cue regex over S80K texts grouped by predicted L2 (exploratory; not semantic 归并 of distinct proposals)",
                                 "rows": sg.to_dict(orient="records"), "matched_messages": int(len(sm))}
    (out_dir / "REPORT_ANALYTICS_V1.json").write_text(json.dumps(res, ensure_ascii=False, indent=2), encoding="utf-8")
    print(json.dumps({"rows": len(df), "cities": int(df["city"].nunique()), "selected_city_briefs": chosen,
                      "l1_top3": l1_all.head(3).to_dict(orient="records"), "elapsed_s": round(time.time() - t0, 1)}, ensure_ascii=False, default=str))


if __name__ == "__main__":
    main()
