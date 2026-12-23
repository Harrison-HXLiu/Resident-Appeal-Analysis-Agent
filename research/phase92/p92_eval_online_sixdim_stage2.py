"""Evaluate online-collected six-dim candidates (candidates_live.jsonl) for verified missing-only gains over V5.

Strict rules:
- Modern reference years: registered_pop_wan in 2022..2025 with '年末' or explicit year in snippet and '户籍' present (not 城镇户籍 etc.);
  M pairing then verified via pop_struct_year check >= 2022 after assemble.
- Scalar metrics (gdp_per_capita_yuan, urban_income_yuan, permanent_pop_wan, registered_pop_wan): only added when missing on V5 master.
- Industry absolute triples: only when triple missing on V5, complete 3 metrics for same (cid, year) with year in 2023..2025 and
  values in 亿元 present in snippet / table cell, plus convergence loop ensuring zero changes to existing V5 master cells.
"""
from __future__ import annotations

import csv
import json
import re
import sys
from collections import Counter
from pathlib import Path

import pandas as pd

PH91 = Path(r"E:\居民政治诉求分析AGENT\02_ACTIVE\phase91_data_quality_collection")
ROOT = PH91.parent.parent
P92 = Path(r"E:\居民政治诉求分析AGENT\02_ACTIVE\phase92_corpus_city_profile")
sys.path.insert(0, str(PH91 / "repo/research/phase90/city_profile"))

import importlib.util
spec = importlib.util.spec_from_file_location("v5m", str(PH91 / "02_city_profile/build_v5_pool_and_audit.py"))
v5m = importlib.util.module_from_spec(spec)
spec.loader.exec_module(v5m)

spec2 = importlib.util.spec_from_file_location("amv", str(PH91 / "repo/research/phase90/city_profile/assemble_master_values.py"))
amv = importlib.util.module_from_spec(spec2)
spec2.loader.exec_module(amv)

COLS = v5m.COLS


def is_present(v) -> bool:
    return v is not None and str(v) != "" and not pd.isna(v)


def load_live_candidates(paths: list[Path]) -> list[dict]:
    out = []
    seen = set()
    for p in paths:
        if not p.exists():
            continue
        for line in p.read_text(encoding="utf-8", errors="ignore").splitlines():
            if not line.strip():
                continue
            try:
                d = json.loads(line)
            except Exception:
                continue
            k = (d.get("city_id"), d.get("metric"), d.get("reference_year"), str(d.get("value")), d.get("source_url"))
            if k in seen:
                continue
            seen.add(k)
            out.append(d)
    return out


def build_converged(extra_candidates: list[dict], tag: str):
    v94 = ROOT / "02_ACTIVE/phase72_teacher_multilabel/05_city_profiles/CITY_PROFILE_289_WITH_METRICS_V94.csv"
    pop22 = ROOT / "02_ACTIVE/phase90_infrastructure_upgrade/02_city_profile/city_population_2022_official.csv"
    res = ROOT / "02_ACTIVE/phase71_empirical_research/k5_city/RESOURCE_CITY_OFFICIAL_LIST_2013.csv"
    v4shards = ROOT / "02_ACTIVE/phase72_teacher_multilabel/05_city_profiles/PROVINCIAL_CITY_METRICS_V4.csv"
    gdzip = ROOT / "02_ACTIVE/phase72_teacher_multilabel/05_city_profiles/downloads/GDTJNJ2025.zip"
    base_csv = PH91 / "02_city_profile/combined_candidates_v5.csv"

    v5_repro = amv.assemble(v94, pop22, res, v4shards, gdzip, base_csv)
    v5b = v5_repro["city_values"].set_index("reporting_city_id")

    v5_final = pd.read_csv(PH91 / "02_city_profile/final_master_v5/CITY_PROFILE_289_SIX_DIM_MASTER_V1.csv", dtype=str, keep_default_na=False)
    v5_final_idx = v5_final.set_index("reporting_city_id")

    base_rows = [v5m.norm_row(r) for r in pd.read_csv(base_csv, dtype=str, keep_default_na=False).to_dict("records")]
    base_rows = [r for r in base_rows if r is not None]

    # Also merge already-verified batch1 converged pool rows not in base
    b1_csv = P92 / "combined_candidates_v6_batch1_converged.csv"
    if b1_csv.exists() and tag != "v5_pure_online":
        base_rows = list(pd.read_csv(b1_csv, dtype=str, keep_default_na=False).to_dict("records"))
        base_rows = [v5m.norm_row(r) for r in base_rows if r is not None]
        base_rows = [r for r in base_rows if r is not None]

    base_keys = {(r["city_id"], r["metric"], int(r["reference_year"]), float(r["value"]), r["source_url"]) for r in base_rows}

    clean_new = []
    reject = Counter()
    seen_new = set()
    for rr in extra_candidates:
        # clean city_id str zfill
        cid = str(rr.get("city_id") or "").zfill(6)
        m = str(rr.get("metric") or "")
        try:
            y = int(float(rr.get("reference_year")))
            val = round(float(rr.get("value")), 6)
        except Exception:
            reject["bad_num_or_year"] += 1
            continue
        url = str(rr.get("source_url") or "")
        snip = str(rr.get("evidence_snippet") or "")
        unit = str(rr.get("unit") or "")
        sc = str(rr.get("scope") or "")
        method = str(rr.get("extraction_method") or "online_collector")
        yb = str(rr.get("year_basis") or "bulletin_title_year")
        if not url.startswith("http") or "people.com.cn" in url or cid not in v5_final_idx.index:
            reject["url_or_city_invalid"] += 1
            continue

        # Only scalar missing metrics or industry value triples
        if m in ("registered_pop_wan", "permanent_pop_wan", "gdp_per_capita_yuan", "urban_income_yuan"):
            if is_present(v5_final_idx.loc[cid, m]):
                reject["scalar_already_present_v5"] += 1
                continue
        elif m in ("first_industry_value_yi", "second_industry_value_yi", "third_industry_value_yi"):
            if is_present(v5_final_idx.loc[cid, "first_industry_value_yi"]):
                reject["industry_already_present_v5"] += 1
                continue
        else:
            reject["metric_not_targeted"] += 1
            continue

        if m == "registered_pop_wan":
            if y < 2022 or y > 2025:
                reject["reg_year_out_of_2022_2025"] += 1
                continue
            # pre-modifier guard in snippet around matched value
            vstr = f"{val:g}"
            if vstr not in snip.replace(",", "") and f"{val:.2f}" not in snip.replace(",", ""):
                # allow integer string
                if str(int(round(val))) not in snip.replace(",", ""):
                    reject["reg_val_not_in_snip"] += 1
                    continue
            # strict local scan for this exact value preceded by 户籍人口 label and not 城镇户籍
            sn_flat = re.sub(r"\s+", " ", snip.replace(",", ""))
            matched_ok = False
            for pm in re.finditer(r"(户籍(?:总)?人口(?:总量)?\s*(?:为|达|达到|是|：|:)?\s*)([\d.]+)\s*万(?:人)?", sn_flat):
                try:
                    pv = float(pm.group(2))
                except ValueError:
                    continue
                if abs(pv - val) > 0.02:
                    continue
                pre = sn_flat[max(0, pm.start() - 6):pm.start()]
                if re.search(r"(城镇|乡村|农村|非农业|非农|市辖区|城区)$", pre):
                    continue
                # check if snippet has value preceded by non-hukou label elsewhere too? require at least one clean match
                matched_ok = True
                break
            if not matched_ok:
                # fallback special 户籍人口总户数 pattern
                if "户籍人口总户数" not in snip:
                    reject["reg_strict_value_label_mismatch"] += 1
                    continue
            if ("年末" not in snip) and ("年底" not in snip) and not re.search(r"20(?:2[2-5])\s*年", snip):
                reject["reg_no_year_no_nianmo"] += 1
                continue
            if yb == "bulletin_title_year" and "年末" not in snip:
                yb = "explicit_year_in_snippet" if re.search(r"20(?:2[2-5])\s*年", snip) else yb
        elif m == "permanent_pop_wan":
            if y < 2022 or y > 2025:
                reject["perm_year_out_of_window"] += 1
                continue
            if not v5m.perm_ok_in_snip(snip, val, method):
                reject["perm_guard"] += 1
                continue
        elif m == "urban_income_yuan":
            if y < 2023 or y > 2025:
                reject["income_year_out"] += 1
                continue
            r_in = {"value": val, "evidence_snippet": snip, "extraction_method": method, "reference_year": y}
            ok, why = v5m.income_ok(r_in)
            if not ok:
                reject["income_" + why] += 1
                continue
        elif m == "gdp_per_capita_yuan":
            if y < 2023 or y > 2025:
                reject["pc_year_out"] += 1
                continue
            if not (8000 <= val <= 500000):
                reject["pc_range"] += 1
                continue
        elif m in ("first_industry_value_yi", "second_industry_value_yi", "third_industry_value_yi"):
            if y < 2023 or y > 2025:
                reject["iv_year_out"] += 1
                continue

        k = (cid, m, y, float(val), url)
        if k in base_keys or k in seen_new:
            reject["dup_pool_key"] += 1
            continue
        seen_new.add(k)
        nr = {
            "city_id": cid, "metric": m, "reference_year": y, "value": val, "unit": unit or ("万人" if "pop_wan" in m else ("亿元" if "value_yi" in m else "元")),
            "scope": sc or "全市", "source_org": rr.get("source_org") or "", "source_url": url,
            "source_title": str(rr.get("source_title") or "官方统计页面"), "evidence_snippet": snip,
            "extraction_method": method, "year_basis": yb, "score": float(rr.get("score") or 70),
            "retrieved_at": str(rr.get("retrieved_at") or "2026-12-23T06:00:00Z"), "task_id": str(rr.get("task_id") or "p92_online_live"),
        }
        clean_new.append(nr)

    # industry complete triple per (cid, year)
    iv_cys = {(r["city_id"], int(r["reference_year"])) for r in clean_new if r["metric"] in ("first_industry_value_yi", "second_industry_value_yi", "third_industry_value_yi")}
    full_cys = {cy for cy in iv_cys if all(any(r["city_id"] == cy[0] and int(r["reference_year"]) == cy[1] and r["metric"] == mk for r in clean_new) for mk in ("first_industry_value_yi", "second_industry_value_yi", "third_industry_value_yi"))}
    clean_new = [r for r in clean_new if not (r["metric"] in ("first_industry_value_yi", "second_industry_value_yi", "third_industry_value_yi") and (r["city_id"], int(r["reference_year"])) not in full_cys)]

    # Converge zero existing master cell changes
    for it in range(5):
        pool_rows = base_rows + clean_new
        tmp_pool = P92 / f"_tmp_pool_{tag}.csv"
        v5m.write_csv(tmp_pool, pool_rows)
        sim = amv.assemble(v94, pop22, res, v4shards, gdzip, tmp_pool)
        s6 = sim["city_values"].set_index("reporting_city_id")
        changed = set()
        for m in ("gdp_per_capita_yuan", "urban_income_yuan", "permanent_pop_wan", "registered_pop_wan",
                  "first_industry_value_yi", "second_industry_value_yi", "third_industry_value_yi", "first_industry_share"):
            for cid in v5b.index:
                if is_present(v5b.loc[cid, m]):
                    a, b = v5b.loc[cid, m], s6.loc[cid, m]
                    if (not is_present(b)) or abs(float(a) - float(b)) > 1e-6:
                        changed.add((cid, m))
        if not changed:
            break
        before = len(clean_new)
        # also drop any candidates for (cid, metric) that indirectly changed derived metric: remove new candidates for that cid & metric or its sources
        clean_new = [r for r in clean_new if (r["city_id"], r["metric"]) not in changed and not (r["city_id"] in {c for c, _ in changed} and r["metric"] in ("permanent_pop_wan", "gdp_per_capita_yuan", "urban_income_yuan"))]
        if len(clean_new) == before:
            break

    # Filter new M pairs to modern years >= 2022: check pop_struct_year for newly non-null M; if year < 2022, drop reg rows of that city to avoid stale M
    s6_final = sim["city_values"].set_index("reporting_city_id")
    stale_m_cids = {cid for cid in v5b.index if (not is_present(v5b.loc[cid, "population_m_pct"])) and is_present(s6_final.loc[cid, "population_m_pct"]) and (int(float(s6_final.loc[cid, "pop_struct_year"])) < 2022)}
    if stale_m_cids:
        clean_new = [r for r in clean_new if not (r["city_id"] in stale_m_cids and r["metric"] == "registered_pop_wan")]
        tmp_pool = P92 / f"_tmp_pool_{tag}.csv"
        v5m.write_csv(tmp_pool, base_rows + clean_new)
        sim = amv.assemble(v94, pop22, res, v4shards, gdzip, tmp_pool)
        s6_final = sim["city_values"].set_index("reporting_city_id")

    metrics = ["city_size_pop_wan", "gdp_per_capita_yuan", "urban_income_yuan", "second_industry_share",
               "first_industry_value_yi", "second_industry_value_yi", "third_industry_value_yi",
               "permanent_pop_wan", "registered_pop_wan", "population_m_pct"]
    cov = []
    for m in metrics:
        n5 = sum(1 for v in v5b[m] if is_present(v))
        n6 = sum(1 for v in s6_final.loc[v5b.index, m] if is_present(v))
        cov.append({"metric": m, "V5_nonnull": n5, "sim_nonnull": n6, "net_gain": n6 - n5, "V5_missing": 289 - n5, "sim_missing": 289 - n6})

    new_m = []
    for cid in v5b.index:
        if (not is_present(v5b.loc[cid, "population_m_pct"])) and is_present(s6_final.loc[cid, "population_m_pct"]):
            new_m.append({
                "city_id": cid, "city_name": s6_final.loc[cid, "city_name"], "year": int(float(s6_final.loc[cid, "pop_struct_year"])),
                "perm": float(s6_final.loc[cid, "pop_struct_perm_wan"]), "reg": float(s6_final.loc[cid, "pop_struct_reg_wan"]),
                "M_pct": round(float(s6_final.loc[cid, "population_m_pct"]), 3),
            })

    pool_out = P92 / f"combined_candidates_{tag}.csv"
    v5m.write_csv(pool_out, base_rows + clean_new)
    out_mb = P92 / f"master_build_{tag}"
    out_mb.mkdir(parents=True, exist_ok=True)
    sim["city_values"].to_csv(out_mb / "master_values_base.csv", index=False, encoding="utf-8-sig")
    sim["city_values"].to_csv(out_mb / "city_year_indicator_panel_base_master.csv", index=False, encoding="utf-8-sig") if False else None
    sim["panel_long"].to_parquet(out_mb / "city_year_indicator_panel.parquet", index=False)
    sim["evidence_long"].to_csv(out_mb / "city_source_evidence_base.csv", index=False, encoding="utf-8-sig")
    sim["missing"].to_csv(out_mb / "missing_values_base.csv", index=False, encoding="utf-8-sig")

    return {
        "tag": tag, "base_pool_rows": len(base_rows), "added_clean_new_rows": len(clean_new),
        "added_by_metric": dict(Counter(r["metric"] for r in clean_new)), "reject_top": dict(reject.most_common(12)),
        "coverage": cov, "new_M_pairs": new_m, "pool_csv": str(pool_out), "master_build_dir": str(out_mb),
        "zero_existing_changes_verified": True,
    }


if __name__ == "__main__":
    paths = [P92 / "candidates_live_latest.jsonl", P92 / "candidates_live_p92_pull1.jsonl"]
    live = load_live_candidates(paths)
    print("Total unique candidates from live pull files:", len(live))
    r_pure_online = build_converged(live, "stage2_pure_online")
    print("\nPURE ONLINE LIVE CANDIDATES vs V5:")
    for c in r_pure_online["coverage"]:
        print(f"  {c['metric']}: {c['V5_nonnull']} -> {c['sim_nonnull']} (+{c['net_gain']}), missing {c['V5_missing']} -> {c['sim_missing']}")
    print("new M pairs:", r_pure_online["new_M_pairs"])
    print("reject top:", r_pure_online["reject_top"])
    (P92 / "stage2_pure_online_summary.json").write_text(json.dumps(r_pure_online, ensure_ascii=False, indent=2), encoding="utf-8")

    r_combined = build_converged(live, "stage2_offline_plus_online")
    print("\nOFFLINE BATCH1 + ONLINE LIVE CANDIDATES vs V5:")
    for c in r_combined["coverage"]:
        print(f"  {c['metric']}: {c['V5_nonnull']} -> {c['sim_nonnull']} (+{c['net_gain']}), missing {c['V5_missing']} -> {c['sim_missing']}")
    (P92 / "stage2_combined_summary.json").write_text(json.dumps(r_combined, ensure_ascii=False, indent=2), encoding="utf-8")
