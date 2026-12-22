#!/usr/bin/env python3
"""Phase 8.2 — full-data report analytics after full v3_r16 product build.

Reads the full merged facts from the controlled build root, the clean package statistics,
V94 city attributes, and existing full-history response audit; writes FULL_REPORT_ANALYTICS_V1.json
and structure CSVs for the full-data national report and all-city briefs. No model calls.
"""
from __future__ import annotations

import argparse
import json
import time
from pathlib import Path
import sys as _sys
_dp_src = str(Path(__file__).resolve().parents[2] / "data-pipeline" / "src")
if _dp_src not in _sys.path:
    _sys.path.insert(0, _dp_src)

import numpy as np
import pandas as pd
import pyarrow.parquet as pq
import yaml

PREF_CITIES = ["深圳市", "杭州市", "成都市", "苏州市", "青岛市", "厦门市", "南宁市", "襄阳市", "大庆市", "乐山市", "十堰市", "双鸭山市", "温州市", "东营市"]
CITY_GEO_FALLBACK = {
    "东营市": {"province": "山东省", "region_official": "东部"},
    "温州市": {"province": "浙江省", "region_official": "东部"},
}


def share_table(df, col, name, out_dir, min_n=100):
    rows = []
    for g, sub in df.groupby(col, dropna=False):
        if len(sub) < min_n:
            continue
        vc = sub["primary_l1"].value_counts(normalize=True) * 100.0
        rec = {col: "" if pd.isna(g) else str(g), "n": int(len(sub))}
        rec.update({str(k): round(float(v), 2) for k, v in vc.items()})
        rows.append(rec)
    out = pd.DataFrame(rows)
    if len(out):
        out.to_csv(Path(out_dir) / f"{name}.csv", index=False)
    return out


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--facts", default="/root/autodl-tmp/rads/outputs/phase82/full_build/full_build/facts/research_facts_v3.parquet")
    ap.add_argument("--package-dir", default="/root/autodl-tmp/rads/outputs/phase82/full_build/package_full")
    ap.add_argument("--out", default="/root/autodl-tmp/rads/outputs/phase82/full_reports_v3/analytics")
    ap.add_argument("--v94", default="/root/autodl-tmp/rads/datasets/phase82/report_inputs/CITY_PROFILE_289_WITH_METRICS_V94.csv")
    ap.add_argument("--resp-dir", default="/root/autodl-tmp/rads/outputs/phase82/response_efficiency_full_v1")
    ap.add_argument("--baseline-json", default="/root/autodl-tmp/rads/outputs/phase82/report_analytics_v1/REPORT_ANALYTICS_V1.json")
    ap.add_argument("--label-export", default="/root/autodl-tmp/rads/outputs/phase82/national_rescan_v2_2026/full_scan_candidate_export_v1/candidate_labels_v3_r16.parquet")
    ap.add_argument("--build-report", default="/root/autodl-tmp/rads/outputs/phase82/full_build/REAL_CANDIDATE_FULL_BUILD_REPORT_V1.json")
    ap.add_argument("--taxonomy", default=None, help="taxonomy yaml (default: package dictionaries/taxonomy_phase82_v01.yaml)")
    ap.add_argument("--release-id", default="rads-product-8.2.0-candidate")
    ap.add_argument("--label-version", default="v3_r16")
    ap.add_argument("--scope-note", default="")
    args = ap.parse_args()
    t0 = time.time()
    out_dir = Path(args.out); out_dir.mkdir(parents=True, exist_ok=True)
    facts_path = Path(args.facts)
    if not facts_path.exists():
        raise SystemExit(f"facts missing: {facts_path}")
    pkg = Path(args.package_dir)

    tax_path = Path(args.taxonomy) if args.taxonomy else (pkg / "dictionaries" / "taxonomy_phase82_v01.yaml")
    if not tax_path.exists() and (pkg / "dictionaries" / "taxonomy_phase83_v02.yaml").exists():
        tax_path = pkg / "dictionaries" / "taxonomy_phase83_v02.yaml"
    tax = yaml.safe_load(tax_path.read_text(encoding="utf-8"))
    l1_name = {}
    l2_name = {}
    l2_to_l1 = {}
    for lab in tax.get("labels", []):
        lid = str(lab.get("label_id", "")).replace("_l1", "")
        if lid.startswith("L"):
            l1_name[lid] = lab.get("name")
        for s in lab.get("secondary", []) or []:
            l2_name[s["l2_id"]] = s["l2_name"]
            l2_to_l1[s["l2_id"]] = s.get("l1_id", lid)

    # merge report for mapping reconciliation (if available)
    build_rep = {}
    if Path(args.build_report).exists():
        try:
            build_rep = json.loads(Path(args.build_report).read_text(encoding="utf-8"))
        except Exception:
            build_rep = {}

    cols = ["statistics_eligible", "v3_status", "v3_topic_l1_id", "v3_topic_l2_id", "reporting_city_id", "reporting_city_name",
            "reporting_province", "reporting_macro_region", "quarter_effective", "post_year_effective", "v3_label_match_method"]
    df_all = pd.read_parquet(facts_path, columns=cols)
    identity_rows = int(len(df_all))
    eligible = df_all[df_all["statistics_eligible"] == True].copy()
    eligible_rows = int(len(eligible))
    matched_rows = int(eligible["v3_label_match_method"].isin(["pid", "content_hash_dedup"]).sum()) if "v3_label_match_method" in eligible else None
    if build_rep.get("merge", {}).get("matched_rows") is not None:
        matched_rows = int(build_rep["merge"]["matched_rows"])
    t = eligible[eligible["v3_status"] == "ok"].copy()
    if len(t) == 0:
        raise SystemExit("no topic_ok rows in facts")
    t["primary_l1"] = t["v3_topic_l1_id"]
    t["primary_l2"] = t["v3_topic_l2_id"]
    t["city"] = t["reporting_city_name"].fillna("").astype(str)
    t["province"] = t["reporting_province"].fillna("").astype(str)
    # NBS four regions must be derived from reporting_province, never legacy baked reporting_macro_region
    from national_agent.phase42.geo import macro_region_from_province as _mfp
    t["region"] = t["reporting_province"].map(_mfp).replace({"未知": "UNKNOWN"}).fillna("UNKNOWN").astype(str)
    t["year_i"] = pd.to_numeric(t["post_year_effective"], errors="coerce")
    t["period"] = pd.cut(t["year_i"], bins=[2000, 2015, 2019, 2022, 2027], labels=["2015年及以前", "2016-2019", "2020-2022", "2023-2026"]).astype(str)
    t = t[t["primary_l1"].notna() & t["primary_l2"].notna()].copy()
    topic_ok_rows = int(len(t))

    # distributions
    l1_vc = t["primary_l1"].value_counts()
    l1_dist = [{"l1_id": k, "l1_name": l1_name.get(k, k), "count": int(v), "share_pct": round(100.0 * v / topic_ok_rows, 3)} for k, v in l1_vc.items()]
    l2_vc = t["primary_l2"].value_counts()
    l2_rows = []
    for k, v in l2_vc.items():
        l2_rows.append({"l2_id": k, "l2_name": l2_name.get(k, k), "l1_id": l2_to_l1.get(k), "count": int(v), "share_pct": round(100.0 * v / topic_ok_rows, 3)})
    pd.DataFrame(l1_dist).rename(columns={"l1_id": "name", "l1_name": "name_cn"}).to_csv(out_dir / "L1_DIST_ALL.csv", index=False)
    pd.DataFrame(l2_rows).to_csv(out_dir / "L2_DIST_ALL.csv", index=False)
    top5_l1_top_l2 = []
    for x in l1_dist[:5]:
        sub_l1 = t[t["primary_l1"] == x["l1_id"]]
        top_sub = []
        for k, v in sub_l1["primary_l2"].value_counts().head(3).items():
            top_sub.append({"l2_id": k, "l2_name": l2_name.get(k, k), "count": int(v),
                            "share_in_l1_pct": round(100.0 * v / max(1, len(sub_l1)), 2),
                            "share_overall_pct": round(100.0 * v / max(1, topic_ok_rows), 2)})
        top5_l1_top_l2.append({"l1_id": x["l1_id"], "l1_name": x["l1_name"], "count": x["count"],
                               "share_pct": x["share_pct"], "top_l2": top_sub})

    # response efficiency (existing full history audit, independent of model labels)
    resp_json = json.loads((Path(args.resp_dir) / "RESPONSE_EFFICIENCY_FULL_V1.json").read_text(encoding="utf-8"))
    ac = resp_json["all_current"]; dd = resp_json["dedup"]
    city_resp_df = pd.read_csv(Path(args.resp_dir) / "BY_CITY_ALL_CURRENT.csv")
    city_ok = city_resp_df[city_resp_df["valid_pairs"] >= 1000].copy()
    fast = city_ok.sort_values("median_days").head(5)
    slow = city_ok.sort_values("median_days", ascending=False).head(5)
    resp_by_l1 = []
    rl1_path = pkg / "statistics" / "reply_interval_by_l1.parquet"
    if rl1_path.exists():
        rl1 = pd.read_parquet(rl1_path)
        for _, r in rl1.iterrows():
            lid = str(r["v3_topic_l1_id"])
            resp_by_l1.append({"l1_id": lid, "l1_name": l1_name.get(lid, lid), "n": int(r["n"]),
                               "median_days": round(float(r["median_days"]), 2), "mean_days": round(float(r["mean_days"]), 2)})
        resp_by_l1.sort(key=lambda x: (x["median_days"], x["mean_days"], x["l1_id"]))
    resp_payload = {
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
        "by_l1": resp_by_l1,
        "year_table_top": pd.read_csv(Path(args.resp_dir) / "BY_YEAR_DEDUP.csv").tail(6).to_dict(orient="records"),
    }
    city_resp = city_resp_df.set_index("city").to_dict(orient="index")

    # V94 attrs + city size groups + economic quartiles
    v94 = pd.read_csv(args.v94, encoding="utf-8-sig").rename(columns={"city_name": "city"})
    v94 = v94.drop_duplicates("city").set_index("city")
    def city_attr(city, col):
        try:
            v = v94.loc[city, col]
            if pd.isna(v):
                return None
            return float(v) if isinstance(v, (float, np.floating, int, np.integer)) else v
        except Exception:
            return None
    _size_map = {c: (str(city_attr(c, "city_size_group_2022")) if city_attr(c, "city_size_group_2022") not in (None, "nan") else "UNKNOWN") for c in v94.index}
    t["city_size_group"] = t["city"].map(_size_map).fillna("UNKNOWN")
    share_table(t, "region", "L1_BY_REGION", out_dir)
    share_table(t, "city_size_group", "L1_BY_CITY_SIZE", out_dir)
    share_table(t, "period", "L1_BY_PERIOD", out_dir)
    share_table(t, "year_i", "L1_BY_YEAR", out_dir, min_n=50)
    # top L2 per region / size
    for gcol, nm in [("region", "TOP_L2_BY_REGION"), ("city_size_group", "TOP_L2_BY_CITY_SIZE")]:
        rows = []
        for g, sub in t.groupby(gcol):
            if len(sub) < 200:
                continue
            for k, v in sub["primary_l2"].value_counts().head(8).items():
                rows.append({gcol: str(g), "l2_id": k, "l2_name": l2_name.get(k), "l1_id": l2_to_l1.get(k), "count": int(v), "share_pct": round(100.0 * v / len(sub), 2)})
        pd.DataFrame(rows).to_csv(out_dir / f"{nm}.csv", index=False)
    # V94 economic quartiles (city attribute assigned to rows; missing kept as 缺失)
    _gdp_map = {c: city_attr(c, "gdp_per_capita_yuan") for c in v94.index}
    _inc_map = {c: city_attr(c, "urban_income_yuan") for c in v94.index}
    t["_gdp"] = t["city"].map(_gdp_map)
    t["_inc"] = t["city"].map(_inc_map)
    for col, nm in [("_gdp", "L1_BY_GDP_QUARTILE"), ("_inc", "L1_BY_INCOME_QUARTILE")]:
        vals = pd.to_numeric(t[col], errors="coerce")
        if vals.notna().sum() > 1000:
            uniq = np.sort(vals.dropna().unique())
            if len(uniq) >= 4:
                idx = np.searchsorted(uniq, vals.fillna(uniq[0]).to_numpy(), side="left")
                qcode = np.minimum((idx * 4 // len(uniq)), 3)
                labels = np.array(["Q1低", "Q2中低", "Q3中高", "Q4高"])[qcode]
                t["_q"] = np.where(vals.notna(), labels, "缺失")
                share_table(t, "_q", nm, out_dir)

    # industry structure grouping (V94: second industry share; resource city listed separately per 2013 list)
    ind_meta = {"secondary_share_q25": None, "secondary_share_q75": None, "cities_with_industry_data": 0,
                "cities_in_v94": int(len(v94)), "note": "资源型城市按2013名单单列；其余城市按第二产业占比的样本25%/75%分位分组；缺失不推断"}
    if "second_industry_share" in v94.columns:
        sec_all = pd.to_numeric(v94["second_industry_share"], errors="coerce")
        non_res = v94[v94["resource_city_2013"].astype(str) != "YES"]
        sec_nonres = pd.to_numeric(non_res["second_industry_share"], errors="coerce").dropna()
        if len(sec_nonres) >= 20:
            q25, q75 = float(sec_nonres.quantile(0.25)), float(sec_nonres.quantile(0.75))
            ind_meta.update({"secondary_share_q25": round(q25, 2), "secondary_share_q75": round(q75, 2),
                             "cities_with_industry_data": int(sec_all.notna().sum())})
            _ind_map = {}
            for city, row in v94.iterrows():
                if str(row.get("resource_city_2013")) == "YES":
                    _ind_map[city] = "资源型城市"
                    continue
                sec = pd.to_numeric(row.get("second_industry_share"), errors="coerce")
                if pd.isna(sec):
                    _ind_map[city] = "缺失"
                elif sec >= q75:
                    _ind_map[city] = "生产制造型"
                elif sec <= q25:
                    _ind_map[city] = "服务业主导型"
                else:
                    _ind_map[city] = "综合型"
            t["_industry_group"] = t["city"].map(_ind_map).fillna("缺失")
            share_table(t, "_industry_group", "L1_BY_INDUSTRY_GROUP", out_dir)

    # city-quarter platform report coverage counts
    city_pkg = pd.read_parquet(pkg / "statistics" / "city.parquet")
    report_index_rows = 0
    ri_path = pkg / "reports" / "report_index.parquet"
    if ri_path.exists():
        report_index_rows = int(pq.ParquetFile(ri_path).metadata.num_rows)

    # 45-city stratified-sample candidate reference, computed in the same time window as the city
    # (recent 2023-2026 if the city has >=150 recent topic rows, otherwise all years) and only from
    # reference cities with >=150 topic rows in that window.
    MIN_CITY_FEATURE_ROWS = 150
    ref_cities = []
    try:
        emp = pd.read_parquet("/root/autodl-tmp/rads/datasets/phase81/empirical_sample_100k_v1.parquet", columns=["city", "stratum"])
        ref_cities = sorted(emp.loc[emp["stratum"] == "S80K_CITY_STRATIFIED", "city"].dropna().unique().tolist())
    except Exception:
        ref_cities = sorted(t["city"].unique().tolist())

    def ref_mean_for(frame):
        ref_l2 = {}
        used = 0
        for c in ref_cities:
            sub = frame[frame["city"] == c]
            if len(sub) < MIN_CITY_FEATURE_ROWS:
                continue
            used += 1
            vc = sub["primary_l2"].value_counts(normalize=True) * 100.0
            for k, v in vc.items():
                ref_l2.setdefault(k, []).append(float(v))
        return {k: float(np.mean(v)) for k, v in ref_l2.items()}, used

    # group tables for city briefs
    t_recent = t[t["year_i"] >= 2023]
    ref_mean_all, ref_n_all = ref_mean_for(t)
    ref_mean_recent, ref_n_recent = ref_mean_for(t_recent)
    by_city = {c: g for c, g in t.groupby("city")}
    # precompute city top10 + features + year change
    city_facts = {}
    all_cities = [c for c in city_pkg["reporting_city_name"].fillna("").astype(str).tolist() if c.strip() and c.strip().lower() not in ("nan", "none", "unknown", "未知")]
    extra = [c for c in t["city"].unique() if c not in set(all_cities) and str(c).strip() and str(c).strip().lower() not in ("nan", "none", "unknown", "未知")]
    for c in list(dict.fromkeys(all_cities + extra)):
        sub_all = by_city.get(c, t.iloc[0:0])
        sub_recent = sub_all[sub_all["year_i"] >= 2023] if len(sub_all) else sub_all
        use_recent = len(sub_recent) >= MIN_CITY_FEATURE_ROWS
        sub_rec = sub_recent if use_recent else sub_all
        ref_mean = ref_mean_recent if use_recent else ref_mean_all
        ref_n = ref_n_recent if use_recent else ref_n_all
        ref_window = "2023-2026" if use_recent else "all-years"
        vc_l2 = sub_rec["primary_l2"].value_counts() if len(sub_rec) else pd.Series(dtype=int)
        top10 = [{"rank": i + 1, "l2_id": k, "l2_name": l2_name.get(k, k), "l1_id": l2_to_l1.get(k),
                  "l1_name": l1_name.get(l2_to_l1.get(k), l2_to_l1.get(k)), "count": int(v),
                  "share_pct": round(100.0 * v / max(1, len(sub_rec)), 2)} for i, (k, v) in enumerate(vc_l2.head(10).items())]
        features_pos, features_neg = [], []
        feature_unavailable_reason = None
        if len(sub_rec) < MIN_CITY_FEATURE_ROWS:
            feature_unavailable_reason = f"该城市本时段主题有效记录不足{MIN_CITY_FEATURE_ROWS}条，暂不展示本市特色比较，避免小样本波动误导。"
        else:
            base_l2 = sub_rec["primary_l2"].value_counts(normalize=True) * 100.0
            diffs = []
            for k, cnt in sub_rec["primary_l2"].value_counts().items():
                if cnt >= 3 and k in ref_mean and k in base_l2.index:
                    diffs.append((k, float(base_l2[k] - ref_mean[k]), int(cnt), float(base_l2[k]), ref_mean[k]))
            pos = sorted([x for x in diffs if x[1] > 0], key=lambda x: -x[1])[:2]
            neg = sorted([x for x in diffs if x[1] < 0], key=lambda x: x[1])[:2]
            def _feat(rows):
                return [{"l2_id": k, "l2_name": l2_name.get(k, k), "city_share_pct": round(cs, 2),
                         "ref45_equal_weight_pct": round(rs, 2), "diff_pp": round(d, 2), "count": cnt,
                         "reference_window": ref_window, "reference_city_count": ref_n}
                        for k, d, cnt, cs, rs in rows]
            features_pos, features_neg = _feat(pos), _feat(neg)
        y25 = sub_all[sub_all["year_i"] == 2025]; y24 = sub_all[sub_all["year_i"] == 2024]
        changes = []
        if len(y25) >= 30 and len(y24) >= 30:
            s25 = y25["primary_l1"].value_counts(normalize=True) * 100.0
            s24 = y24["primary_l1"].value_counts(normalize=True) * 100.0
            keys = sorted(set(s25.index) | set(s24.index), key=lambda k: -abs(float(s25.get(k, 0) - s24.get(k, 0))))
            for k in keys[:4]:
                changes.append({"l1_id": k, "l1_name": l1_name.get(k, k), "share_2024_pct": round(float(s24.get(k, 0)), 2),
                                "share_2025_pct": round(float(s25.get(k, 0)), 2), "change_pp": round(float(s25.get(k, 0) - s24.get(k, 0)), 2),
                                "n_2024": int(len(y24)), "n_2025": int(len(y25))})
        # profile
        va = {}
        if c in v94.index:
            for k in ["province", "region_official", "urban_population_2022", "city_size_group_2022", "resource_city_2013",
                      "gdp_yi", "gdp_yi_year", "gdp_per_capita_yuan", "gdp_per_capita_yuan_year", "urban_income_yuan",
                      "urban_income_yuan_year", "permanent_pop_wan", "permanent_pop_wan_year", "urbanization_rate", "urbanization_rate_year"]:
                if k in v94.columns:
                    val = v94.loc[c, k]
                    if not pd.isna(val):
                        va[k] = float(val) if isinstance(val, (float, np.floating)) else (int(val) if isinstance(val, (np.integer,)) else val)
            province = str(va.get("province", "—"))
            geo_source = "v94"
        elif c in CITY_GEO_FALLBACK:
            fb = CITY_GEO_FALLBACK[c]
            va = {"province": fb["province"], "region_official": fb["region_official"]}
            province = fb["province"]
            geo_source = "official_fallback"
        else:
            province = "—"; geo_source = "missing"
        r = city_resp.get(c, {})
        resp = {}
        for k in ["rows", "reply_usable_pct", "valid_pairs", "median_days", "p75_days", "p90_days", "within_7d_pct", "reply_rate_30d_pct"]:
            if k in r:
                val = r[k]
                if isinstance(val, (float, np.floating)):
                    val = None if pd.isna(val) else float(val)
                elif isinstance(val, (int, np.integer)):
                    val = int(val)
                resp[k] = val
        if int(resp.get("valid_pairs", 0) or 0) == 0:
            resp["reply_time_missing"] = True
            for k in ("reply_usable_pct", "median_days", "p75_days", "p90_days", "within_7d_pct", "reply_rate_30d_pct"):
                resp[k] = None
        else:
            resp["reply_time_missing"] = False
        city_facts[c] = {
            "city": c, "province": province, "geo_source": geo_source,
            "sample_rows": int(len(sub_rec)), "all_topic_rows": int(len(sub_all)), "recent_window": "2023-2026" if len(sub_recent) >= 150 else "all-years",
            "recent_rows": int(len(sub_rec)), "v94_attributes": va, "top10_l2": top10,
            "features_over_represented": features_pos, "features_under_represented": features_neg,
            "feature_unavailable_reason": feature_unavailable_reason,
            "feature_reference": {"window": ref_window, "city_count": int(ref_n), "min_city_rows": MIN_CITY_FEATURE_ROWS,
                                  "method": "equal_weight_mean_of_reference_city_shares_in_same_window"},
            "change_2025_vs_2024_l1": changes, "response_full_history": resp,
        }

    baseline = {}
    if Path(args.baseline_json).exists():
        try:
            baseline = json.loads(Path(args.baseline_json).read_text(encoding="utf-8"))
        except Exception:
            baseline = {}
    # attributes from package overview if available, fallback baseline trial section
    attrs = baseline.get("attributes", {})
    resp_mode = baseline.get("response_mode_blind_v1")
    if (pkg / "statistics" / "attributes_overview.json").exists():
        pkg_attr = json.loads((pkg / "statistics" / "attributes_overview.json").read_text(encoding="utf-8"))
    else:
        pkg_attr = None

    merge = build_rep.get("merge", {}) if build_rep else {}
    scope = {
        "identity_rows": identity_rows, "statistics_eligible_rows": eligible_rows,
        "duplicate_ingestion_rows": identity_rows - eligible_rows,
        "matched_rows": matched_rows if matched_rows is not None else merge.get("matched_rows"),
        "candidate_pool_rows": merge.get("label_rows", 1992550),
        "matched_direct_rows": merge.get("matched_direct_rows"), "matched_inherited_rows": merge.get("matched_inherited_rows"),
        "unmatched_rows": merge.get("unmatched_rows"), "topic_ok_rows": topic_ok_rows,
        "active_l1": int(t["primary_l1"].nunique()), "active_l2": int(t["primary_l2"].nunique()),
        "cities": int(len(all_cities)), "quarters": int(t["quarter_effective"].dropna().nunique()),
        "report_index_rows": report_index_rows, "observed_start": str(resp_json["all_current"].get("observed_start", "")) if isinstance(resp_json.get("all_current"), dict) else "",
        "taxonomy_version": tax.get("taxonomy_version"), "label_version": args.label_version, "release_id": args.release_id,
    }
    res = {
        "schema": "rads-phase82-full-report-analytics-v1",
        "generated_at": time.strftime("%Y-%m-%dT%H:%M:%S%z"),
        "scope": scope,
        "scope_notes": [
            "Full de-identified candidate-pool rescan (1,992,550 dedup representatives) mapped to formal historical identities via PID + exact content_hash dedup inheritance (no forced matching).",
            "Topic labels are "+args.label_version+" constrained SFT predictions (AI reference, not human gold); statistics use statistics_eligible identities with v3_status=ok." + ((" " + args.scope_note) if args.scope_note else ""),
            "Response efficiency uses all 4,582,548 current formal-history records (single reply-time field; 已记录回复时间差).",
        ],
        "overview": {
            "rows": topic_ok_rows, "cities": int(len(city_facts)), "provinces": int(t.loc[t["province"] != "", "province"].nunique()),
            "years": [int(t["year_i"].min()), int(t["year_i"].max())] if t["year_i"].notna().any() else [],
            "l1_active": int(t["primary_l1"].nunique()), "l2_active": int(t["primary_l2"].nunique()),
            "l1_distribution": l1_dist,
            "top20_l2": l2_rows[:20],
            "top5_l1_top_l2": top5_l1_top_l2,
        },
        "reference": {"cities": ref_cities,
                      "note": "45-city stratified-sample equal-weight candidate reference; computed on the same time window as the target city (recent 2023-2026 or all-years) using reference cities with >=150 topic rows in that window; not client-confirmed national mean",
                      "recent_window": {"city_count": int(ref_n_recent), "min_city_rows": MIN_CITY_FEATURE_ROWS},
                      "all_years": {"city_count": int(ref_n_all), "min_city_rows": MIN_CITY_FEATURE_ROWS}},
        "industry_grouping": ind_meta,
        "response_efficiency": resp_payload,
        "attributes": attrs,
        "response_mode_blind_v1": resp_mode,
        "attributes_overview": pkg_attr,
        "city_briefs": {"cities": list(city_facts.keys()),
                        "reference": "45-city stratified-sample equal-weight candidate reference, computed in the same time window as each target city (reference cities need >=150 topic rows in that window)",
                        "facts": city_facts},
        "suggestion_topics": {"method": "not recomputed in full redacted projection (no raw text); omitted from full report", "rows": [], "matched_messages": 0},
        "elapsed_s": round(time.time() - t0, 1),
    }
    (out_dir / "FULL_REPORT_ANALYTICS_V1.json").write_text(json.dumps(res, ensure_ascii=False, indent=2, default=str), encoding="utf-8")
    print(json.dumps({"rows": topic_ok_rows, "cities": len(all_cities), "l1": len(l1_dist), "l2": len(l2_rows), "report_index": report_index_rows,
                      "scope": scope, "elapsed_s": res["elapsed_s"]}, ensure_ascii=False, default=str), flush=True)


if __name__ == "__main__":
    main()
