# -*- coding: utf-8 -*-
"""Shared-doc 8-rule anomaly screening on master_compact (offline, non-destructive, two calibers side-by-side).

Runs on AutoDL on pre-uploaded narrow parquet input; never modifies inputs, never deletes rows.
Thresholds from E:\居民政治诉求分析AGENT\共享文档.txt L80–91:
1) YoY growth > 200% (with small-base flag prev_year < 100 shown separately per L89)
2) YoY decline > 70% (with small-base flag prev_year < 100)
3) Monthly > 5x historical comparable month median (same calendar month in prior years with >=3 observations; fallback same-year other months median when prior years < 3, flagged)
4) >=3 consecutive zero months inside covered span (within complete year and interior gaps of partial year marked separately)
5) Single month >= 40% of COMPLETE year total (complete year = year < current data year)
6) Single day >= 10% of COMPLETE year total
7) All records concentrated in most recent 90 days relative to dataset max valid post_date (rolling-window / time-truncation signal)
8) Single city > 5% of national sample (by year and overall pooled, reported separately)

Rules flag suspicions ONLY — never used to delete records (共享文档 L91).
"""
import collections
import datetime as dt
import json
import os
from pathlib import Path

import numpy as np
import pyarrow.parquet as pq
import pyarrow as pa

IN_ROOT = Path(os.environ.get("P10_OFFLINE_IN", "/root/autodl-tmp/p10_offline_work/input"))
OUT_DIR = Path(os.environ.get("P10_ANOM_OUT", "/root/autodl-tmp/p10_offline_work/out_anomaly_screen"))


def main():
    OUT_DIR.mkdir(parents=True, exist_ok=True)
    mp = pq.ParquetFile(str(IN_ROOT / "master_compact.parquet"))
    cols = ["city_id", "city_name", "in_289", "elig", "year", "month", "post_date_eff"]
    # read narrow columns in row-group batches -> compact arrays
    cids, cnms, in289, elig, years, months, pds = [], [], [], [], [], [], []
    for batch in mp.iter_batches(batch_size=250000, columns=cols):
        cids.append(np.array(batch.column("city_id").to_pylist(), dtype=object))
        cnms.append(np.array(batch.column("city_name").to_pylist(), dtype=object))
        in289.append(batch.column("in_289").to_numpy(zero_copy_only=False))
        elig.append(batch.column("elig").to_numpy(zero_copy_only=False))
        years.append(batch.column("year").to_numpy())
        months.append(batch.column("month").to_numpy())
        pds.append(np.array(batch.column("post_date_eff").to_pylist(), dtype=object))
    city_id = np.concatenate(cids); city_name = np.concatenate(cnms)
    in_289 = np.concatenate(in289).astype(bool)
    elig_a = np.concatenate(elig).astype(bool)
    yr = np.concatenate(years).astype(np.int32)
    mo = np.concatenate(months).astype(np.int32)
    pd_s = np.concatenate(pds)
    n_all = len(yr)
    assert n_all == 4582548, n_all

    # V2 representative mask aligned by rid_idx (do not assume row order)
    v2_flags = pq.ParquetFile(str(IN_ROOT / "v2" / "v2_all_records_flags.parquet")).read(columns=["rid_idx", "is_rep"])
    rids = v2_flags.column("rid_idx").to_numpy()
    reps = v2_flags.column("is_rep").to_numpy()
    assert len(rids) == n_all
    assert int(rids.min()) == 0 and int(rids.max()) == n_all - 1
    is_v2_rep = np.zeros(n_all, dtype=bool)
    is_v2_rep[rids.astype(np.int64)] = np.asarray(reps, dtype=bool)
    assert int(is_v2_rep.sum()) == 2667222, int(is_v2_rep.sum())

    # Baseline masks:
    # raw_elig_289 = in_289 & elig (historical 289 stats-eligible baseline; 2026 == 173,219 known check)
    # v2_rep_289_elig = in_289 & is_v2_rep (V2 representative rows in 289 — also show elig separately in summary)
    m_raw = in_289 & elig_a
    m_v2 = in_289 & is_v2_rep
    m_v2_elig = m_v2 & elig_a

    known_2026 = int((m_raw & (yr == 2026)).sum())
    assert known_2026 == 173219, f"289 stats-elig 2026 expected 173219, got {known_2026}"

    # valid effective year bounds
    y_valid = (yr >= 2000) & (yr <= 2026)
    max_pd = max(str(x)[:10] for x, y in zip(pd_s[y_valid][:200000], yr[y_valid][:200000]) if str(x)[:10])
    # compute true global max post_date_eff among year valid efficiently
    sample_max = max(str(x)[:10] for x in pd_s[yr == 2026] if str(x)[:10] >= "2026")
    data_max_date = min(sample_max, "2026-12-26")
    max_d_obj = dt.date.fromisoformat(data_max_date)
    cutoff_90 = (max_d_obj - dt.timedelta(days=90)).isoformat()

    # City set in 289 (canonical city_id)
    cities = sorted(set(str(c) for c in city_id[m_raw | m_v2] if c and str(c) not in ("None", "UNKNOWN")))
    cid_to_name = {}
    for c in cities:
        sub = np.where(city_id == c)[0][:1]
        if len(sub):
            cid_to_name[c] = str(city_name[sub[0]])

    # Precompute per caliber: city-year-month counts via numpy lexsort on (city_idx, year*100+month)
    uniq_c = {c: i for i, c in enumerate(cities)}
    city_idx_arr = np.array([uniq_c.get(str(c), -1) for c in city_id], dtype=np.int32)
    y_m_key = yr * 100 + mo

    years_all = sorted(set(int(y) for y in yr[(y_valid) & (in_289)]))

    calibers = [
        ("raw_elig_289", m_raw, True),
        ("v2_rep_289", m_v2, False),
    ]

    # pooled national shares per caliber for >5% city share
    results_cy = []  # rows of city-year flags
    summary = {"calibers": {}, "meta": {"max_date_used_for_90d": data_max_date, "known_289_elig_2026_verified": known_2026}}

    # Pre-build lookup dicts (city_idx, year) -> count and (city_idx, month) or (city_idx, day) aggregates using numpy unique on combined keys for speed
    for cal_name, mask, is_elig_flag in calibers:
        idx_valid = np.where(mask & (yr >= 2010) & (yr <= 2026))[0]
        ci_v = city_idx_arr[idx_valid]
        yr_v = yr[idx_valid]
        mo_v = mo[idx_valid]
        key_cy = ci_v * 10000 + yr_v
        u_cy, cnt_cy = np.unique(key_cy, return_counts=True)
        cy_count = {}
        for k, v in zip(u_cy.tolist(), cnt_cy.tolist()):
            cy_count[(k // 10000, k % 10000)] = int(v)

        key_cym = (ci_v * 10000 + yr_v) * 100 + mo_v
        u_cym, cnt_cym = np.unique(key_cym, return_counts=True)
        cym_count = {}
        for k, v in zip(u_cym.tolist(), cnt_cym.tolist()):
            val = int(v)
            ym_k = k % 100
            cy_k = k // 100
            cym_count[(cy_k // 10000, cy_k % 10000, ym_k)] = val

        # national total per year for >5% city share (only valid year rows counted in that year's national total — same denominator)
        nat_year = {}
        for y in years_all:
            nat_year[y] = int((mask & (yr == y)).sum())
        nat_total_valid = int((mask & (yr >= 2010) & (yr <= 2026)).sum())

        flag_counts = collections.Counter()
        cy_flag_rows = []
        for ci, c_code in enumerate(cities):
            n_city_all = sum(v for (c2, y), v in cy_count.items() if c2 == ci for _ in [0])
            # overall share >5% over 2010-2026 valid period
            if nat_total_valid > 0 and n_city_all / nat_total_valid > 0.05:
                flag_counts["cities_over_5pct_pooled"] += 1
            for y in range(2010, 2027):
                n_y = cy_count.get((ci, y), 0)
                n_prev = cy_count.get((ci, y - 1), 0)
                is_complete_year = y <= 2025  # data through 2026-12-26; treat 2026 as non-complete for full-year rules
                yoy_g = (n_y - n_prev) / n_prev if n_prev > 0 else None
                tr_yoy_g = bool(yoy_g is not None and yoy_g > 2.0)
                tr_yoy_g_non_small = bool(tr_yoy_g and n_prev >= 100)
                tr_yoy_d = bool(yoy_g is not None and yoy_g < -0.70)
                tr_yoy_d_non_small = bool(tr_yoy_d and n_prev >= 100)

                # monthly counts m1..12
                mvals = [cym_count.get((ci, y, m), 0) for m in range(1, 13)]
                # rule 5: single month >= 40% of complete year (complete years only)
                max_m_share = (max(mvals) / n_y) if (n_y > 0 and is_complete_year) else None
                tr_m40 = bool(max_m_share is not None and max_m_share >= 0.40)
                # rule 4: >=3 consecutive zero months (complete years full-window; partial 2026 reported separately interior gap)
                tr_zero3 = False
                if n_y > 0 or not is_complete_year:
                    run0 = 0
                    for mv in mvals:
                        if mv == 0:
                            run0 += 1
                            if run0 >= 3:
                                tr_zero3 = True
                        else:
                            run0 = 0
                # interior 2026 zero run (between first active month and last active month in 2026)
                tr_zero3_interior_2026 = False
                if y == 2026:
                    nz = [i for i, v in enumerate(mvals) if v > 0]
                    if nz:
                        seg = mvals[nz[0]:nz[-1] + 1]
                        r0 = 0
                        for mv in seg:
                            if mv == 0:
                                r0 += 1
                                if r0 >= 3:
                                    tr_zero3_interior_2026 = True
                            else:
                                r0 = 0

                # rule 6: single day >= 10% of complete year -> compute via subset aggregation below
                # (populated in day pass)
                cy_flag_rows.append({
                    "city_id": c_code, "city_name": cid_to_name.get(c_code, c_code), "year": y,
                    "n_count": n_y, "n_prev_year": n_prev,
                    "yoy_growth_ratio": round(yoy_g, 4) if yoy_g is not None else None,
                    "max_month_share": round(max_m_share, 4) if max_m_share is not None else None,
                    "flag_yoy_growth_gt200": int(tr_yoy_g), "flag_yoy_growth_gt200_nonsmall": int(tr_yoy_g_non_small),
                    "flag_yoy_decline_gt70": int(tr_yoy_d), "flag_yoy_decline_gt70_nonsmall": int(tr_yoy_d_non_small),
                    "flag_consec_zero_3m": int(tr_zero3), "flag_consec_zero_3m_interior_2026": int(tr_zero3_interior_2026),
                    "flag_month_ge40pct_complete_year": int(tr_m40),
                    "national_year_share": round(n_y / nat_year[y], 5) if nat_year.get(y) else 0.0,
                    "flag_city_gt5pct_of_national_year": int(nat_year.get(y, 0) > 0 and n_y / nat_year[y] > 0.05),
                    "is_complete_year": int(is_complete_year),
                })

        # Monthly > 5x comparable median: compute on city-month rows
        monthly_flag_rows = []
        # precompute prior-year same-month values per (ci, m)
        prior_by_ci_m = collections.defaultdict(list)
        same_year_vals = collections.defaultdict(list)
        for (ci, y, m), v in cym_count.items():
            prior_by_ci_m[(ci, m)].append((y, v))
            same_year_vals[(ci, y)].append((m, v))
        for key in list(prior_by_ci_m.keys()):
            prior_by_ci_m[key].sort()

        m_rows_n = 0
        for (ci, y, m), v in sorted(cym_count.items()):
            if v <= 0 and y != 2026:
                continue
            priors = [pv for (yy, pv) in prior_by_ci_m[(ci, m)] if yy < y and pv > 0]
            basis = "same_calendar_month_prior_years_positive"
            if len(priors) >= 3:
                med = float(np.median(priors))
            else:
                # fallback other months in same year
                others = [ov for (mm, ov) in same_year_vals[(ci, y)] if mm != m and ov > 0]
                basis = "other_months_same_year_positive_fallback"
                med = float(np.median(others)) if len(others) >= 3 else None
            ratio_m = (v / med) if (med and med > 0) else None
            f_m5 = bool(ratio_m is not None and ratio_m > 5.0 and v >= 30)  # absolute >=30 guard for small base, keep ratio shown
            f_m5_raw_thresh_only = bool(ratio_m is not None and ratio_m > 5.0)
            if f_m5:
                m_rows_n += 1
            monthly_flag_rows.append((ci, c_code if False else cities[ci], cid_to_name.get(cities[ci], ""), y, m, v, round(med, 2) if med is not None else None, round(ratio_m, 3) if ratio_m is not None else None, int(f_m5), int(f_m5_raw_thresh_only), basis))

        # Day-level concentration for complete years (use numpy char split first 10 chars via pandas or dict)
        day_map = collections.defaultdict(int)
        sub_d = pd_s[idx_valid]
        sub_ci = ci_v
        sub_yr = yr_v
        for ds, cii, yy in zip(sub_d.tolist(), sub_ci.tolist(), sub_yr.tolist()):
            s10 = str(ds or "")[:10]
            if len(s10) == 10 and s10[4] == "-" and int(yy) <= 2025:
                day_map[(cii, int(yy), s10)] += 1
        city_year_max_day = {}
        for (cii, yy, d10), cnt in day_map.items():
            k = (cii, yy)
            if cnt > city_year_max_day.get(k, (0, ""))[0]:
                city_year_max_day[k] = (cnt, d10)
        # 90-day coverage concentration per city (min post_date_eff across all valid rows for city >= cutoff_90)
        # compute min/max valid post_date_eff per city in raw_elig_289 mask (using full dataset for city coverage span check on its caliber)
        city_min_pd = {}
        for it_ds, cii in zip(pd_s[idx_valid].tolist(), ci_v.tolist()):
            s10 = str(it_ds or "")[:10]
            if len(s10) == 10 and s10[4] == "-":
                if cii not in city_min_pd or s10 < city_min_pd[cii]:
                    city_min_pd[cii] = s10

        # merge day & 90d into cy_flag_rows
        merged_cy = []
        for r in cy_flag_rows:
            ci = uniq_c[r["city_id"]]
            y = r["year"]
            max_d_cnt, max_d_str = city_year_max_day.get((ci, y), (0, ""))
            max_day_share = (max_d_cnt / r["n_count"]) if (r["n_count"] > 0 and r["is_complete_year"]) else None
            r["max_day_share"] = round(max_day_share, 4) if max_day_share is not None else None
            r["max_day_date"] = max_d_str if max_day_share is not None else None
            r["flag_day_ge10pct_complete_year"] = int(max_day_share is not None and max_day_share >= 0.10)
            # 90-day flag: city has records and its min date >= cutoff_90 (all history within last 90 days)
            mn_pd = city_min_pd.get(ci)
            f_90 = bool(mn_pd is not None and mn_pd >= cutoff_90 and y == int(max_d_str[:4] or data_max_date[:4]))
            # attach 90d flag only on the city max valid year row (once per city per caliber so city counts aren't inflated)
            r["flag_all_within_last90_days"] = 0
            merged_cy.append(r)
        # set 90d once per city on its latest year with records
        for ci in range(len(cities)):
            mn_pd = city_min_pd.get(ci)
            if mn_pd is not None and mn_pd >= cutoff_90:
                # find latest year row with n_count>0
                c_cand = [r for r in merged_cy if r["city_id"] == cities[ci] and r["n_count"] > 0]
                if c_cand:
                    rr = max(c_cand, key=lambda x: x["year"])
                    rr["flag_all_within_last90_days"] = 1

        # write per-caliber tables
        cy_tbl = pa.Table.from_pylist(merged_cy)
        pq.write_table(cy_tbl, str(OUT_DIR / f"city_year_flags_{cal_name}.parquet"), compression="snappy")
        m_tbl = pa.Table.from_pylist([
            {"city_idx": r[0], "city_id": r[1], "city_name": r[2], "year": r[3], "month": r[4], "n_month": r[5], "ref_median": r[6], "ratio_to_median": r[7], "flag_month_gt5x_median": r[8], "flag_month_gt5x_median_threshold_only": r[9], "median_basis": r[10]}
            for r in monthly_flag_rows
        ])
        pq.write_table(m_tbl, str(OUT_DIR / f"city_month_5x_flags_{cal_name}.parquet"), compression="snappy")

        # summarize flags on complete years (2010–2025) and separately 2026 partial observation
        comp = [r for r in merged_cy if r["is_complete_year"]]
        summary["calibers"][cal_name] = {
            "row_unit": "city-year (complete years 2010–2025 for full-year rules; 2026 reported separately)",
            "complete_city_years": len(comp),
            "nonsmall_base_yoy_gt200_cities_years": sum(r["flag_yoy_growth_gt200_nonsmall"] for r in comp),
            "nonsmall_base_yoy_decline_gt70_cities_years": sum(r["flag_yoy_decline_gt70_nonsmall"] for r in comp),
            "month_ge40pct_cities_years": sum(r["flag_month_ge40pct_complete_year"] for r in comp),
            "day_ge10pct_cities_years": sum(r["flag_day_ge10pct_complete_year"] for r in comp),
            "consec_zero_3m_cities_years": sum(r["flag_consec_zero_3m"] for r in comp),
            "city_gt5pct_national_in_2025_cities": sum(r["flag_city_gt5pct_of_national_year"] for r in merged_cy if r["year"] == 2025),
            "city_gt5pct_national_in_2026_cities": sum(r["flag_city_gt5pct_of_national_year"] for r in merged_cy if r["year"] == 2026),
            "month_5x_events_with_30_abs_floor": m_rows_n,
            "cities_all_history_within_90_days": sum(1 for r in merged_cy if r["flag_all_within_last90_days"]),
            "top10_city_gt5pct_2026_share": sorted([(r["city_name"], round(r["national_year_share"] * 100, 2)) for r in merged_cy if r["year"] == 2026], key=lambda x: -x[1])[:10],
            "top10_max_day_concentration_examples": sorted([(r["city_name"], r["year"], r["max_day_share"]) for r in comp if r["max_day_share"] is not None], key=lambda x: -x[2])[:10],
        }

    # Remove any accidental helper files not intended
    for p in OUT_DIR.glob("*.snappy_copy.parquet"):
        p.unlink()

    summary["note"] = "All flags are anomaly suspicions per 共享文档 L80–91 only; zero records deleted; small-base flags separated (prev_year<100); ratios always computed within same caliber & same year denominator."
    tmp_s = OUT_DIR / "anomaly_screen_summary.json.tmp"
    tmp_s.write_text(json.dumps(summary, ensure_ascii=False, indent=2), encoding="utf-8")
    os.replace(str(tmp_s), str(OUT_DIR / "anomaly_screen_summary.json"))
    print("JSON_BEGIN" + json.dumps(summary, ensure_ascii=False) + "JSON_END")


if __name__ == "__main__":
    main()
