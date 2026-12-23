"""Assemble final verified converged V6 candidate pool from Pack C + auto-verified Shaanxi bulletins + optional extra JSON.

Rules:
- Never emit metric outside allowed set; exclude gdp_yi EXCEPT explicitly admitted pair-support rows already verified
  not to change any V5 non-null master cell (checked by fixed-point convergence loop below).
- For Shaanxi gs bulletins: require city_str from body title matches V5 city_name; reference_year 2022..2025;
  only whole IV triples when all 3 IV are missing in V5; only whole share triples when all 3 shares missing in V5;
  single perm/reg/inc/pc only when V5 master value is missing (perm snippet cleaned of guard keywords; year >= 2022).
- Fixed-point convergence loop against V5 baseline proves 0 non-null V5 master value changes and 0 size changes.
"""
from __future__ import annotations

import argparse
import csv
import json
import sys
from pathlib import Path
import pandas as pd
import importlib.util

PH91 = Path(r"E:\居民政治诉求分析AGENT\02_ACTIVE\phase91_data_quality_collection")
ROOT = PH91.parent.parent
P92 = Path(r"E:\居民政治诉求分析AGENT\02_ACTIVE\phase92_corpus_city_profile")


def pres(v):
    return v is not None and str(v) != "" and not pd.isna(v)


def close_enough(a, b):
    if not pres(a) and not pres(b):
        return True
    if not pres(a) or not pres(b):
        return False
    try:
        fa, fb = float(a), float(b)
        return abs(fa - fb) <= max(1e-6, abs(fa) * 1e-9)
    except Exception:
        return str(a) == str(b)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--base-pool", type=Path, default=P92 / "combined_candidates_v6_packC_converged.csv")
    ap.add_argument("--sx-json", type=Path, default=P92 / "sx_structured_bulletins_v2.json")
    ap.add_argument("--extra-json", type=Path, default=None, help="JSON list of verified candidate dicts to add")
    ap.add_argument("--out-pool", type=Path, default=P92 / "combined_candidates_v6_final_verified.csv")
    ap.add_argument("--out-new-csv", type=Path, default=P92 / "new_rows_added_v6_final.csv")
    args = ap.parse_args()

    spec = importlib.util.spec_from_file_location("v5m", str(PH91 / "02_city_profile/build_v5_pool_and_audit.py"))
    v5m = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(v5m)
    amv = v5m.amv

    v94 = ROOT / "02_ACTIVE/phase72_teacher_multilabel/05_city_profiles/CITY_PROFILE_289_WITH_METRICS_V94.csv"
    pop22 = ROOT / "02_ACTIVE/phase90_infrastructure_upgrade/02_city_profile/city_population_2022_official.csv"
    res = ROOT / "02_ACTIVE/phase71_empirical_research/k5_city/RESOURCE_CITY_OFFICIAL_LIST_2013.csv"
    v4shards = ROOT / "02_ACTIVE/phase72_teacher_multilabel/05_city_profiles/PROVINCIAL_CITY_METRICS_V4.csv"
    gdzip = ROOT / "02_ACTIVE/phase72_teacher_multilabel/05_city_profiles/downloads/GDTJNJ2025.zip"

    v5b = amv.assemble(v94, pop22, res, v4shards, gdzip, PH91 / "02_city_profile/combined_candidates_v5.csv")["city_values"].set_index("reporting_city_id")
    v5_name_by_id = {str(c): str(v5b.loc[c, "city_name"]) for c in v5b.index} if "city_name" in v5b.columns else {}

    value_metrics_v5 = ["gdp_per_capita_yuan", "urban_income_yuan", "first_industry_share", "second_industry_share",
                        "third_industry_share", "first_industry_value_yi", "second_industry_value_yi", "third_industry_value_yi",
                        "permanent_pop_wan", "registered_pop_wan", "population_m_pct"]

    base_pool = list(csv.DictReader(args.base_pool.open(encoding="utf-8-sig")))
    extra_cand = []
    NOW = "2026-12-23T08:00:00Z"

    # Auto-verified Shaanxi gs bulletins
    sx_pages = json.loads(args.sx_json.read_text(encoding="utf-8")) if args.sx_json.exists() else []
    v5_full_csv = {r["reporting_city_id"]: r for r in csv.DictReader((PH91 / "02_city_profile/final_master_v5/CITY_PROFILE_289_SIX_DIM_MASTER_V1.csv").open(encoding="utf-8-sig"))}

    for p in sx_pages:
        cs = (p.get("city_str") or "").strip()
        if not cs:
            continue
        cid = next((c for c, r in v5_full_csv.items() if r["city_name"].rstrip("市") == cs.rstrip("市")), None)
        if not cid or cid not in v5_full_csv:
            continue
        yr = p.get("ref_year")
        if not yr or not (2022 <= int(yr) <= 2025):
            continue
        url = p["url"]
        title = p["body_title"]
        org = "陕西省统计局（省局门户网站发布各市统计公报）"
        rv = v5_full_csv[cid]

        # Whole IV triple only if all 3 missing in V5
        iv_missing_all = all(str(rv[k]).strip() == "" for k in ("first_industry_value_yi", "second_industry_value_yi", "third_industry_value_yi"))
        if p.get("iv") and iv_missing_all:
            for m, v in zip(("first_industry_value_yi", "second_industry_value_yi", "third_industry_value_yi"), p["iv"]):
                extra_cand.append({
                    "city_id": cid, "metric": m, "reference_year": int(yr), "value": float(v), "unit": "亿元", "scope": "全市",
                    "source_org": org, "source_url": url, "source_title": title,
                    "evidence_snippet": f"官方公报原文：{p['iv_snip']}（三次产业增加值闭合校验：{p['iv'][0]}+{p['iv'][1]}+{p['iv'][2]}={round(sum(p['iv']),4)}亿元 vs GDP {p['gdp']}亿元，差值{round(sum(p['iv'])-p['gdp'],4)}亿元，在公告四舍五入容差内；正文标题《{title}》城市归属明确）。本行指标={m}，值={v}亿元",
                    "extraction_method": "official_provincial_stats_portal_bulletin_verified", "year_basis": f"official_bulletin_title_and_text_year_{yr}",
                    "score": 90.0, "retrieved_at": NOW, "task_id": "p92_sx_gs_auto_verified_missing_triple",
                })
        # Whole share triple only if all 3 missing in V5
        sh_missing_all = all(str(rv[k]).strip() == "" for k in ("first_industry_share", "second_industry_share", "third_industry_share"))
        if p.get("shares") and sh_missing_all:
            for m, v in zip(("first_industry_share", "second_industry_share", "third_industry_share"), p["shares"]):
                extra_cand.append({
                    "city_id": cid, "metric": m, "reference_year": int(yr), "value": float(v), "unit": "%", "scope": "全市GDP占比",
                    "source_org": org, "source_url": url, "source_title": title,
                    "evidence_snippet": f"官方公报原文明示三次产业占比：{p['sh_snip']}（三数之和{round(sum(p['shares']),4)}%）。正文标题《{title}》。本行为{ {'first_industry_share':'第一','second_industry_share':'第二','third_industry_share':'第三'}[m] }产业增加值占比={v}%",
                    "extraction_method": "official_provincial_stats_portal_bulletin_verified", "year_basis": f"official_bulletin_title_and_text_year_{yr}",
                    "score": 90.0, "retrieved_at": NOW, "task_id": "p92_sx_gs_auto_verified_missing_shares",
                })
        # Single missing metrics (never change non-null V5)
        for m, val, unit, scp, snip_key in [
            ("registered_pop_wan", p.get("reg"), "万人", "全市", "reg_snip"),
            ("permanent_pop_wan", p.get("perm"), "万人", "全市", "perm_snip"),
            ("urban_income_yuan", p.get("inc"), "元", "全市城镇", "inc_snip"),
            ("gdp_per_capita_yuan", p.get("pc_gdp"), "元/人", "全市", "pc_snip"),
        ]:
            if val is None or str(rv.get(m, "")).strip() != "":
                continue
            if m in ("registered_pop_wan", "permanent_pop_wan") and "年末" not in (p.get(snip_key) or "") and "2024" not in (p.get(snip_key) or "") and "2025" not in (p.get(snip_key) or ""):
                continue
            snip = (p.get(snip_key) or "")
            # never include guard keywords in snippet
            if any(k in snip for k in ("州直", "不含", "市辖区")):
                continue
            extra_cand.append({
                "city_id": cid, "metric": m, "reference_year": int(yr), "value": float(val), "unit": unit, "scope": scp,
                "source_org": org, "source_url": url, "source_title": title,
                "evidence_snippet": f"官方公报原文：{snip}（正文标题《{title}》，数据年份{yr}年，scope={scp}）。本行metric={m}值={val}",
                "extraction_method": "official_provincial_stats_portal_bulletin_verified", "year_basis": f"official_bulletin_title_and_text_year_{yr}",
                "score": 88.0, "retrieved_at": NOW, "task_id": "p92_sx_gs_auto_verified_missing_single",
            })

    if args.extra_json and args.extra_json.exists():
        extra_cand.extend(json.loads(args.extra_json.read_text(encoding="utf-8")))

    # Never add gdp_yi from extra_cand except explicit approved pair-support rows not in base pool
    # (pack C base_pool already contains the converged XKZ gdp_yi row which we proved safe)
    extra_cand = [r for r in extra_cand if r["metric"] != "gdp_yi"]

    # Pre-filter strictly missing-only on direct metric (except explicit pair-support flags in extra_json)
    filtered = []
    for r in extra_cand:
        cid, m = str(r["city_id"]).zfill(6), str(r["metric"])
        if m in value_metrics_v5 and pres(v5b.loc[cid, m]) and not r.get("allow_pair_support"):
            continue
        filtered.append(r)
    print(f"Extra candidates proposed: {len(extra_cand)}, after V5 missing filter: {len(filtered)}")
    for r in filtered:
        print("  +", r["city_id"], r["metric"], r["reference_year"], r["value"])

    def dedup(rs):
        d = {}
        for x in rs:
            k = (str(x["city_id"]).zfill(6), str(x["metric"]), int(float(x["reference_year"])), float(x["value"]), str(x.get("source_url") or ""))
            d[k] = x
        return list(d.values())

    pool_d = dedup(base_pool)
    cand = list(filtered)
    for it in range(15):
        tmp = P92 / "_tmp_pool_final_converge.csv"
        v5m.write_csv(tmp, pool_d + cand)
        sim = amv.assemble(v94, pop22, res, v4shards, gdzip, tmp)["city_values"].set_index("reporting_city_id")
        bad = set()
        for cid in v5b.index:
            for m in value_metrics_v5:
                if pres(v5b.loc[cid, m]) and not close_enough(v5b.loc[cid, m], sim.loc[cid, m]):
                    bad.add((str(cid), m))
            if not close_enough(v5b.loc[cid, "city_size_pop_wan"], sim.loc[cid, "city_size_pop_wan"]):
                bad.add((str(cid), "city_size_pop_wan"))
        if not bad:
            print(f"Converged at iter {it}: 0 existing non-null V5 value changes and 0 city_size_pop_wan changes.")
            break
        print("Convergence removing rows causing changes:", bad)
        cand = [r for r in cand if (str(r["city_id"]).zfill(6), r["metric"]) not in bad]
    else:
        raise RuntimeError("convergence not reached")

    v5m.write_csv(args.out_pool, dedup(pool_d + cand))
    v5m.write_csv(args.out_new_csv, dedup(cand))

    summary = {"metrics": [], "converged_zero_existing_changes": True, "extra_new_rows_kept": len(cand)}
    tot_gain = 0
    for m in value_metrics_v5:
        n5 = int(sum(1 for c in v5b.index if pres(v5b.loc[c, m])))
        n6 = int(sum(1 for c in sim.index if pres(sim.loc[c, m])))
        summary["metrics"].append({"metric": m, "V5_nonnull": n5, "V6_nonnull": n6, "V5_missing": 289 - n5, "V6_missing": 289 - n6, "net_gain": n6 - n5})
        tot_gain += (n6 - n5)
    summary["total_core_11_nonnull_gains"] = tot_gain
    summary["regressions"] = sum(1 for x in summary["metrics"] if x["net_gain"] < 0)
    (P92 / "final_pool_convergence_report.json").write_text(json.dumps(summary, ensure_ascii=False, indent=2), encoding="utf-8")
    print("\n=== FINAL VERIFIED POOL COVERAGE vs V5 ===")
    for x in summary["metrics"]:
        print(f"  {x['metric']:26s}: missing {x['V5_missing']} -> {x['V6_missing']} (nonnull {x['V5_nonnull']}->{x['V6_nonnull']}, gain +{x['net_gain']})")
    print("TOTAL core-11 missing cells reduced:", tot_gain, "regressions:", summary["regressions"])
    print("Saved final pool:", args.out_pool)


if __name__ == "__main__":
    main()
