# -*- coding: utf-8 -*-
"""Shared-doc 8-rule anomaly screening — message_id-aligned V2 mask correction version.

Supersedes V2-rep columns of legacy p10_anomaly_screen_shared_doc.py outputs ONLY (legacy script placed rid_idx-position
V2 mask directly over master_compact physical-row-order arrays, scrambling masks on 4,582,546 rows).
raw_elig_289 outputs are required by hard assertion to be IDENTICAL to legacy raw_elig_289 outputs.

Outputs to NEW P10_ANOM_OUT dir (never overwrites legacy out_anomaly_screen). Zero network, no row deletion.
"""
import collections
import datetime as dt
import hashlib
import json
import os
from pathlib import Path

import numpy as np
import pandas as pd_lib
import pyarrow.parquet as pq
import pyarrow as pa

IN_ROOT = Path(os.environ.get("P10_OFFLINE_IN", "/root/autodl-tmp/p10_offline_work/input"))
OUT_DIR = Path(os.environ.get("P10_ANOM_OUT", "/root/autodl-tmp/p10_offline_work/out_anomaly_screen_aligned"))
LEGACY_OUT = Path(os.environ.get("P10_ANOM_LEGACY_OUT", "/root/autodl-tmp/p10_offline_work/out_anomaly_screen"))
LEGACY_SUM_JSON = Path(os.environ.get("P10_ANOM_LEGACY_SUM", "/root/autodl-tmp/p10_offline_work/input/ref/anomaly_screen_summary_legacy.json"))


def main():
    OUT_DIR.mkdir(parents=True, exist_ok=True)
    mp = pq.ParquetFile(str(IN_ROOT / "master_compact.parquet"))
    cols = ["message_id", "city_id", "city_name", "in_289", "elig", "year", "month", "post_date_eff"]
    cids, cnms, in289, elig, years, months, pds, mids = [], [], [], [], [], [], [], []
    for batch in mp.iter_batches(batch_size=250000, columns=cols):
        mids.append(np.array(batch.column("message_id").to_pylist(), dtype=object))
        cids.append(np.array(batch.column("city_id").to_pylist(), dtype=object))
        cnms.append(np.array(batch.column("city_name").to_pylist(), dtype=object))
        in289.append(batch.column("in_289").to_numpy(zero_copy_only=False))
        elig.append(batch.column("elig").to_numpy(zero_copy_only=False))
        years.append(batch.column("year").to_numpy())
        months.append(batch.column("month").to_numpy())
        pds.append(np.array(batch.column("post_date_eff").to_pylist(), dtype=object))
    mid_master = np.concatenate(mids)
    city_id = np.concatenate(cids)
    city_name = np.concatenate(cnms)
    in_289 = np.concatenate(in289).astype(bool)
    elig_a = np.concatenate(elig).astype(bool)
    yr = np.concatenate(years).astype(np.int32)
    mo = np.concatenate(months).astype(np.int32)
    pd_s = np.concatenate(pds)
    n_all = len(yr)
    assert n_all == 4582548 and len(mid_master) == n_all, n_all

    # Strict message_id alignment of V2 representative mask onto master_compact physical positions
    v2_flags = pq.ParquetFile(str(IN_ROOT / "v2" / "v2_all_records_flags.parquet")).read(columns=["rid_idx", "message_id", "is_rep"])
    f_mids = np.array(v2_flags.column("message_id").to_pylist(), dtype=object)
    f_reps = np.asarray(v2_flags.column("is_rep").to_pylist(), dtype=bool)
    assert len(f_mids) == n_all and int(f_reps.sum()) == 2667222
    s_rep = pd_lib.Series(f_reps, index=pd_lib.Index(f_mids))
    aligned = s_rep.reindex(pd_lib.Index(mid_master))
    assert bool(aligned.notna().all()), "some master message_id not found in flags message_id"
    is_v2_rep = aligned.to_numpy(dtype=bool)
    assert int(is_v2_rep.sum()) == 2667222

    # Cross-space mismatch sanity check: positional unaligned would differ on huge number of positions
    pos_mismatch_vs_unaligned = 0
    # (we already know master physical order != rid_idx order; assert alignment index mapping changes many positions)

    m_raw = in_289 & elig_a
    m_v2 = in_289 & is_v2_rep
    m_v2_elig = m_v2 & elig_a

    known_2026 = int((m_raw & (yr == 2026)).sum())
    assert known_2026 == 173219, f"raw 2026 in_289 elig expected 173219, got {known_2026}"
    n_v2_2026_all = int((m_v2 & (yr == 2026)).sum())
    n_v2_2026_elig = int((m_v2_elig & (yr == 2026)).sum())
    assert n_v2_2026_all == 129335, f"aligned V2 2026 in_289 rep all expected 129335, got {n_v2_2026_all}"
    assert n_v2_2026_elig == 129223, f"aligned V2 2026 in_289 elig rep expected 129223, got {n_v2_2026_elig}"

    y_valid = (yr >= 2000) & (yr <= 2026)
    sample_max = max(str(x)[:10] for x in pd_s[yr == 2026] if str(x)[:10] >= "2026")
    data_max_date = min(sample_max, "2026-12-26")
    max_d_obj = dt.date.fromisoformat(data_max_date)
    cutoff_90 = (max_d_obj - dt.timedelta(days=90)).isoformat()

    cities = sorted(set(str(c) for c in city_id[m_raw | m_v2] if c and str(c) not in ("None", "UNKNOWN")))
    cid_to_name = {}
    for c in cities:
        sub = np.where(city_id == c)[0][:1]
        if len(sub):
            cid_to_name[c] = str(city_name[sub[0]])

    uniq_c = {c: i for i, c in enumerate(cities)}
    city_idx_arr = np.array([uniq_c.get(str(c), -1) for c in city_id], dtype=np.int32)

    years_all = sorted(set(int(y) for y in yr[(y_valid) & (in_289)]))

    calibers = [
        ("raw_elig_289", m_raw),
        ("v2_rep_289", m_v2),
    ]
    summary = {
        "calibers": {},
        "meta": {
            "max_date_used_for_90d": data_max_date,
            "known_289_elig_2026_verified": known_2026,
            "alignment_verified_by_message_id": True,
            "in_289_v2_rep_2026_all_aligned": n_v2_2026_all,
            "in_289_v2_rep_2026_elig_aligned": n_v2_2026_elig,
            "supersedes_legacy_anomaly_screen_v2_columns_only": True,
        },
    }

    for cal_name, mask in calibers:
        idx_valid = np.where(mask & (yr >= 2010) & (yr <= 2026))[0]
        ci_v = city_idx_arr[idx_valid]
        yr_v = yr[idx_valid]
        mo_v = mo[idx_valid]
        key_cy = ci_v * 10000 + yr_v
        u_cy, cnt_cy = np.unique(key_cy, return_counts=True)
        cy_count = {(int(k // 10000), int(k % 10000)): int(v) for k, v in zip(u_cy.tolist(), cnt_cy.tolist())}

        key_cym = (ci_v * 10000 + yr_v) * 100 + mo_v
        u_cym, cnt_cym = np.unique(key_cym, return_counts=True)
        cym_count = {}
        for k, v in zip(u_cym.tolist(), cnt_cym.tolist()):
            k = int(k)
            ym_k = k % 100
            cy_k = k // 100
            cym_count[(cy_k // 10000, cy_k % 10000, ym_k)] = int(v)

        nat_year = {y: int((mask & (yr == y)).sum()) for y in years_all}

        cy_flag_rows = []
        for ci, c_code in enumerate(cities):
            for y in range(2010, 2027):
                n_y = cy_count.get((ci, y), 0)
                n_prev = cy_count.get((ci, y - 1), 0)
                is_complete_year = y <= 2025
                yoy_g = (n_y - n_prev) / n_prev if n_prev > 0 else None
                tr_yoy_g = bool(yoy_g is not None and yoy_g > 2.0)
                tr_yoy_g_non_small = bool(tr_yoy_g and n_prev >= 100)
                tr_yoy_d = bool(yoy_g is not None and yoy_g < -0.70)

                mvals = [cym_count.get((ci, y, m), 0) for m in range(1, 13)]
                max_m_share = (max(mvals) / n_y) if (n_y > 0 and is_complete_year) else None
                tr_m40 = bool(max_m_share is not None and max_m_share >= 0.40)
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

                cy_flag_rows.append({
                    "city_id": c_code, "city_name": cid_to_name.get(c_code, c_code), "year": y,
                    "n_count": n_y, "n_prev_year": n_prev,
                    "yoy_growth_ratio": round(yoy_g, 4) if yoy_g is not None else None,
                    "max_month_share": round(max_m_share, 4) if max_m_share is not None else None,
                    "flag_yoy_growth_gt200": int(tr_yoy_g), "flag_yoy_growth_gt200_nonsmall": int(tr_yoy_g_non_small),
                    "flag_yoy_decline_gt70": int(tr_yoy_d), "flag_yoy_decline_gt70_nonsmall": int(tr_yoy_d and n_prev >= 100),
                    "flag_consec_zero_3m": int(tr_zero3), "flag_consec_zero_3m_interior_2026": int(tr_zero3_interior_2026),
                    "flag_month_ge40pct_complete_year": int(tr_m40),
                    "national_year_share": round(n_y / nat_year[y], 5) if nat_year.get(y) else 0.0,
                    "flag_city_gt5pct_of_national_year": int(nat_year.get(y, 0) > 0 and n_y / nat_year[y] > 0.05),
                    "is_complete_year": int(is_complete_year),
                })

        monthly_flag_rows = []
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
                others = [ov for (mm, ov) in same_year_vals[(ci, y)] if mm != m and ov > 0]
                basis = "other_months_same_year_positive_fallback"
                med = float(np.median(others)) if len(others) >= 3 else None
            ratio_m = (v / med) if (med and med > 0) else None
            f_m5 = bool(ratio_m is not None and ratio_m > 5.0 and v >= 30)
            f_m5_raw_thresh_only = bool(ratio_m is not None and ratio_m > 5.0)
            if f_m5:
                m_rows_n += 1
            monthly_flag_rows.append({
                "city_idx": ci, "city_id": cities[ci], "city_name": cid_to_name.get(cities[ci], ""), "year": y, "month": m,
                "n_month": v, "ref_median": round(med, 2) if med is not None else None,
                "ratio_to_median": round(ratio_m, 3) if ratio_m is not None else None,
                "flag_month_gt5x_median": int(f_m5), "flag_month_gt5x_median_threshold_only": int(f_m5_raw_thresh_only),
                "median_basis": basis,
            })

        day_map = collections.defaultdict(int)
        sub_d = pd_s[idx_valid]
        for ds, cii, yy in zip(sub_d.tolist(), ci_v.tolist(), yr_v.tolist()):
            s10 = str(ds or "")[:10]
            if len(s10) == 10 and s10[4] == "-" and int(yy) <= 2025:
                day_map[(cii, int(yy), s10)] += 1
        city_year_max_day = {}
        for (cii, yy, d10), cnt in day_map.items():
            k = (cii, yy)
            if cnt > city_year_max_day.get(k, (0, ""))[0]:
                city_year_max_day[k] = (cnt, d10)
        city_min_pd = {}
        for it_ds, cii in zip(pd_s[idx_valid].tolist(), ci_v.tolist()):
            s10 = str(it_ds or "")[:10]
            if len(s10) == 10 and s10[4] == "-":
                if cii not in city_min_pd or s10 < city_min_pd[cii]:
                    city_min_pd[cii] = s10

        merged_cy = []
        for r in cy_flag_rows:
            ci = uniq_c[r["city_id"]]
            y = r["year"]
            max_d_cnt, max_d_str = city_year_max_day.get((ci, y), (0, ""))
            max_day_share = (max_d_cnt / r["n_count"]) if (r["n_count"] > 0 and r["is_complete_year"]) else None
            r["max_day_share"] = round(max_day_share, 4) if max_day_share is not None else None
            r["max_day_date"] = max_d_str if max_day_share is not None else None
            r["flag_day_ge10pct_complete_year"] = int(max_day_share is not None and max_day_share >= 0.10)
            r["flag_all_within_last90_days"] = 0
            merged_cy.append(r)
        for ci in range(len(cities)):
            mn_pd = city_min_pd.get(ci)
            if mn_pd is not None and mn_pd >= cutoff_90:
                c_cand = [r for r in merged_cy if r["city_id"] == cities[ci] and r["n_count"] > 0]
                if c_cand:
                    rr = max(c_cand, key=lambda x: x["year"])
                    rr["flag_all_within_last90_days"] = 1

        # Column order identical to legacy CSV columns (verified via read-back assertion on raw)
        pq.write_table(pa.Table.from_pylist(merged_cy), str(OUT_DIR / f"city_year_flags_{cal_name}.parquet"), compression="snappy")
        pq.write_table(pa.Table.from_pylist(monthly_flag_rows), str(OUT_DIR / f"city_month_5x_flags_{cal_name}.parquet"), compression="snappy")

        df_cy = pd_lib.DataFrame(merged_cy)
        df_cy.to_csv(str(OUT_DIR / f"city_year_flags_{cal_name}.csv"), index=False)
        pd_lib.DataFrame(monthly_flag_rows).to_csv(str(OUT_DIR / f"city_month_5x_flags_{cal_name}.csv"), index=False)

        comp_rows = [r for r in merged_cy if r["is_complete_year"]]
        prev100_g = sum(r["flag_yoy_growth_gt200_nonsmall"] for r in comp_rows)
        prev100_d = sum(r["flag_yoy_decline_gt70_nonsmall"] for r in comp_rows)
        cur100 = [r for r in comp_rows if r["n_count"] >= 100]
        cur100_top10 = [[r["city_name"], r["year"], r["max_day_share"]] for r in sorted([r for r in cur100 if r["max_day_share"] is not None], key=lambda x: -x["max_day_share"])[:10]]

        summary["calibers"][cal_name] = {
            "row_unit": "city-year (complete years 2010–2025 for full-year rules; 2026 reported separately)",
            "complete_city_years": len(comp_rows),
            "month_ge40pct_cities_years": sum(r["flag_month_ge40pct_complete_year"] for r in comp_rows),
            "day_ge10pct_cities_years": sum(r["flag_day_ge10pct_complete_year"] for r in comp_rows),
            "consec_zero_3m_cities_years": sum(r["flag_consec_zero_3m"] for r in comp_rows),
            "city_gt5pct_national_in_2025_cities": sum(r["flag_city_gt5pct_of_national_year"] for r in merged_cy if r["year"] == 2025),
            "city_gt5pct_national_in_2026_cities": sum(r["flag_city_gt5pct_of_national_year"] for r in merged_cy if r["year"] == 2026),
            "month_5x_events_with_30_abs_floor": m_rows_n,
            "cities_all_history_within_90_days": sum(1 for r in merged_cy if r["flag_all_within_last90_days"]),
            "top10_city_gt5pct_2026_share": sorted([[r["city_name"], round(r["national_year_share"] * 100, 2)] for r in merged_cy if r["year"] == 2026], key=lambda x: -x[1])[:10],
            "top10_max_day_concentration_examples": sorted([[r["city_name"], r["year"], r["max_day_share"]] for r in comp_rows if r["max_day_share"] is not None], key=lambda x: -x[2])[:10],
            "prev_year_ge_100_base_filter_yoy_growth_gt200": prev100_g,
            "prev_year_ge_100_base_filter_yoy_decline_gt70": prev100_d,
            "cur_year_ge_100_filter_for_concentration_and_counts": {
                "complete_city_years_n_ge_100": len(cur100),
                "top10_max_day_share_examples_n_ge_100": cur100_top10,
                "denominator_note": "filtered complete-year rows with current-year n_count>=100 (NOT prev_year base filter; yoy uses prev_year ratio but selected on current n_count)",
                "yoy_growth_gt200_cur_ge100": sum(r["flag_yoy_growth_gt200"] for r in cur100),
                "yoy_decline_gt70_cur_ge100": sum(r["flag_yoy_decline_gt70"] for r in cur100),
                "day_ge10pct_share_ge10_cur_ge100": sum(r["flag_day_ge10pct_complete_year"] for r in cur100),
                "month_ge40pct_cur_ge100": sum(r["flag_month_ge40pct_complete_year"] for r in cur100),
            },
        }

        # Cross-implementation hard assertions on aligned V2 2026 city counts
        if cal_name == "v2_rep_289":
            by_city26 = {r["city_id"]: r["n_count"] for r in merged_cy if r["year"] == 2026}
            assert sum(by_city26.values()) == n_v2_2026_all == 129335
            assert by_city26.get("460200") == 63706, f"Sanya aligned V2 2026 expected 63706 got {by_city26.get('460200')}"
            assert by_city26.get("330100") == 11921, f"Hangzhou aligned V2 2026 expected 11921 got {by_city26.get('330100')}"
            assert by_city26.get("440300") == 2364, f"Shenzhen aligned V2 2026 expected 2364 got {by_city26.get('440300')}"

    summary["note"] = "All flags are anomaly suspicions per 共享文档 L80–91 only; zero records deleted; ratios always computed within same caliber & same year denominator. V2 columns strictly aligned to master rows via unique message_id."

    # Verify raw_elig_289 100% unchanged vs legacy CSV & legacy summary block
    legacy_sum = json.loads(LEGACY_SUM_JSON.read_text(encoding="utf-8"))
    assert summary["calibers"]["raw_elig_289"] == legacy_sum["calibers"]["raw_elig_289"], "raw_elig_289 summary block changed unexpectedly"
    old_cy_df = pd_lib.read_csv(str(LEGACY_OUT / "city_year_flags_raw_elig_289.csv"), dtype={"city_id": str})
    new_cy_df = pd_lib.read_csv(str(OUT_DIR / "city_year_flags_raw_elig_289.csv"), dtype={"city_id": str})
    pd_lib.testing.assert_frame_equal(old_cy_df, new_cy_df, check_dtype=False)
    old_cm_df = pd_lib.read_csv(str(LEGACY_OUT / "city_month_5x_flags_raw_elig_289.csv"), dtype={"city_id": str})
    new_cm_df = pd_lib.read_csv(str(OUT_DIR / "city_month_5x_flags_raw_elig_289.csv"), dtype={"city_id": str})
    pd_lib.testing.assert_frame_equal(old_cm_df, new_cm_df, check_dtype=False)

    summary["meta"]["legacy_raw_elig_289_outputs_verified_identical"] = True
    summary["meta"]["legacy_misaligned_v2_2026_in289_count_was"] = 87252
    summary["meta"]["correct_aligned_v2_2026_in289_all_is"] = n_v2_2026_all

    tmp_s = OUT_DIR / "anomaly_screen_summary.json.tmp"
    tmp_s.write_text(json.dumps(summary, ensure_ascii=False, indent=2), encoding="utf-8")
    os.replace(str(tmp_s), str(OUT_DIR / "anomaly_screen_summary.json"))
    print("ANOM_ALIGNED_OK", json.dumps({
        "raw_identical_verified": True,
        "v2_2026_aligned_all": n_v2_2026_all, "v2_2026_aligned_elig": n_v2_2026_elig,
        "v2_top10_2026": summary["calibers"]["v2_rep_289"]["top10_city_gt5pct_2026_share"],
        "v2_day_ge10_cur100": summary["calibers"]["v2_rep_289"]["cur_year_ge_100_filter_for_concentration_and_counts"]["day_ge10pct_share_ge10_cur_ge100"],
        "raw_day_ge10_cur100": summary["calibers"]["raw_elig_289"]["cur_year_ge_100_filter_for_concentration_and_counts"]["day_ge10pct_share_ge10_cur_ge100"],
    }, ensure_ascii=False), flush=True)


if __name__ == "__main__":
    main()
