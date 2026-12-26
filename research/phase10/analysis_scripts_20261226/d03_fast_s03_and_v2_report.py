"""Fast vectorized audit of completed v2 dedupe parquets + exact s03 re-audit & national/city/month/L1 recalculation.

Pure numpy/pandas C-level ops (no multi-million-entry Python dicts); peak RSS ~2.2GB.
Reads completed dedupe_v2 parquets read-only; writes to independent directory data_ref/dedupe_v2_report/.
"""
import gc
import glob
import json
import os
import time
import numpy as np
import pandas as pd
import pyarrow.parquet as pq
import psutil

ROOT = r"E:\居民政治诉求分析AGENT"
REF = os.path.join(ROOT, r"02_ACTIVE\phase10_2026_research\data_ref")
V2_DIR = os.path.join(REF, "dedupe_v2")
OUT_DIR = os.path.join(REF, "dedupe_v2_report")
os.makedirs(OUT_DIR, exist_ok=True)

t0 = time.time()
av_gb = psutil.virtual_memory().available / (1024 ** 3)
print(f"start RAM avail GB={av_gb:.2f}", flush=True)
assert av_gb > 2.5, f"RAM guard: avail {av_gb:.2f}GB too low"

# ---- Phase A: body-hash multi-title over-merge audit using pure numpy on d01 columns ----
rid_parts, th_parts, bh_parts = [], [], []
for fp in sorted(glob.glob(os.path.join(REF, "dedupe_feat", "part_b*.parquet"))):
    t = pq.read_table(fp, columns=["rid_idx", "th", "bh40"])
    rid_parts.append(t.column("rid_idx").to_numpy())
    th_parts.append(t.column("th").to_numpy())
    bh_parts.append(t.column("bh40").to_numpy())
rids = np.concatenate(rid_parts)
N = len(rids)
assert np.array_equal(rids, np.arange(N, dtype=np.int64)), "d01 rid_idx not sequential 0..N-1"
del rids, rid_parts
ths = np.concatenate(th_parts).astype(np.int64)
bhs = np.concatenate(bh_parts).astype(np.int64)
del th_parts, bh_parts
gc.collect()

nz = bhs != 0
nz_idx = np.where(nz)[0]
b_nz = bhs[nz]
t_nz = ths[nz]
u_vals, u_counts = np.unique(b_nz, return_counts=True)  # sorted unique nonzero bh & group counts

# exact distinct th per bh via lexsort on (bh, th)
lex_ord = np.lexsort((t_nz, b_nz))
sb_l = b_nz[lex_ord]
st_l = t_nz[lex_ord]
del lex_ord, b_nz, t_nz
pair_start = np.empty(len(sb_l), dtype=bool)
pair_start[0] = True
pair_start[1:] = (sb_l[1:] != sb_l[:-1]) | (st_l[1:] != st_l[:-1])
ps_idx = np.where(pair_start)[0]
pair_bhs = sb_l[ps_idx]
del pair_start, ps_idx, sb_l, st_l
u_bh_pairs, pair_cnts_per_bh = np.unique(pair_bhs, return_counts=True)
# u_bh_pairs == u_vals (same unique bhs); assert alignment
assert np.array_equal(u_bh_pairs, u_vals)
n_th_per_u = pair_cnts_per_bh.astype(np.int64)
del pair_bhs, u_bh_pairs, pair_cnts_per_bh

idx_in_u = np.searchsorted(u_vals, bhs)
idx_in_u_clipped = np.minimum(idx_in_u, len(u_vals) - 1)
assert np.all(bhs[nz] == u_vals[idx_in_u_clipped[nz]]), "searchsorted misaligned"

row_grp_cnt = np.where(nz, u_counts[idx_in_u_clipped], 1).astype(np.int32)
row_grp_nth = np.where(nz, n_th_per_u[idx_in_u_clipped], 1).astype(np.int32)
is_multi_row_bh = nz & (row_grp_cnt > 1)
is_mt_bh = is_multi_row_bh & (row_grp_nth > 1)
bh_nonrep_per_row = np.where(is_multi_row_bh, row_grp_cnt - 1, 0).astype(np.int32)

# Distinct (bh, th) pairs inside multi-title groups -> exact overmerge rows if keeping 1 per bh
# Sum over groups of (cnt - n_th) directly from group arrays: no big array allocation!
g_rows_in_mt = int(u_counts[(u_counts > 1) & (n_th_per_u > 1)].sum())
g_titles_in_mt = int(n_th_per_u[(u_counts > 1) & (n_th_per_u > 1)].sum())
bh_stats = {
    "nonzero_bh_groups_total": int(len(u_vals)),
    "bh_groups_size_gt1": int((u_counts > 1).sum()),
    "rows_in_bh_groups_size_gt1": int(u_counts[u_counts > 1].sum()),
    "extra_rows_in_all_nonzero_bh_groups": int((u_counts[u_counts > 1] - 1).sum()),
    "bh_groups_size_gt1_with_multiple_distinct_titles": int(((u_counts > 1) & (n_th_per_u > 1)).sum()),
    "rows_in_bh_groups_with_multiple_distinct_titles": g_rows_in_mt,
    "distinct_titles_in_those_multi_title_groups": g_titles_in_mt,
    "rows_that_s03_would_remove_even_with_different_titles_within_group": g_rows_in_mt - g_titles_in_mt,
}
del u_vals, u_counts, n_th_per_u, idx_in_u, idx_in_u_clipped, row_grp_cnt, row_grp_nth, is_multi_row_bh, is_mt_bh
gc.collect()
print(f"Phase A bh audit done t={time.time()-t0:.1f}s RSS_GB={psutil.Process().memory_info().rss/1e9:.2f} RAM_avail_GB={psutil.virtual_memory().available/1e9:.2f}", flush=True)

# ---- Phase B: load v2 flags (categorical columns for RAM) ----
cols_read = ["message_id", "city_id", "scity", "post_date", "ym", "year", "l1", "l2", "ctype", "fid",
             "elig", "dup_ing", "in_289", "is_rep", "status", "rule_code", "uncertain_codes"]
df = pq.read_table(os.path.join(V2_DIR, "v2_all_records_flags.parquet"), columns=cols_read).to_pandas()
assert len(df) == N
for c in ("city_id", "scity", "ym", "l1", "l2", "ctype", "status", "rule_code", "uncertain_codes"):
    df[c] = df[c].astype("category")
df["s03_bh_nonrep"] = bh_nonrep_per_row
del bh_nonrep_per_row

mc_mids = pq.read_table(os.path.join(REF, "master_compact.parquet"), columns=["message_id"]).column("message_id").to_pylist()
gc_arr = np.load(os.path.join(REF, "gcode_by_row.npy"), mmap_mode="r")
assert len(mc_mids) == N
pos = pd.Index(np.array(mc_mids)).get_indexer(np.array(df["message_id"].values))
assert (pos >= 0).all()
df["s03_g"] = np.asarray(gc_arr[pos], dtype=np.int64)
del mc_mids, pos, gc_arr
gc.collect()
print(f"Phase B loaded df + s03_g t={time.time()-t0:.1f}s RSS_GB={psutil.Process().memory_info().rss/1e9:.2f}", flush=True)

# Exact s03 reconciliation using C-level groupby transform (no Python dicts)
s03_prev = json.load(open(os.path.join(REF, "dedupe_global_summary.json"), encoding="utf-8"))
n_distinct_g = int(df["s03_g"].nunique())
g_ncity_cnt = df.groupby("s03_g", sort=False)["city_id"].transform("nunique")
g_nyear_cnt = df.groupby("s03_g", sort=False)["year"].transform("nunique")
rows_cross_city = int((g_ncity_cnt > 1).sum())
rows_cross_year = int((g_nyear_cnt > 1).sum())
del g_ncity_cnt, g_nyear_cnt
gc.collect()

recon = {
    "total_distinct_gcode_groups_incl_unk_and_non289": (int(s03_prev["total_distinct_gcode_groups_incl_unk_and_non289"]), n_distinct_g),
    "rows_in_cross_city_groups": (int(s03_prev["rows_in_cross_city_groups"]), rows_cross_city),
    "rows_in_cross_year_groups": (int(s03_prev["rows_in_cross_year_groups"]), rows_cross_year),
}
for k, (a, b) in recon.items():
    assert a == b, f"s03 exact reconciliation failed on {k}: s03={a} vs recomputed={b}"
print("s03 EXACT RECONCILIATION PASSED:", recon, flush=True)

rep_mask = df["is_rep"].to_numpy(dtype=bool)
n_rep = int(rep_mask.sum())
n_nonrep = N - n_rep
unc_arr = df["uncertain_codes"].astype(str).to_numpy()
unc_mask = unc_arr != ""
unc_nonrep = int((unc_mask & (~rep_mask)).sum())
assert unc_nonrep == 0, f"{unc_nonrep} uncertain rows excluded!"
assert n_rep + n_nonrep == N

# fid pair analysis
tmap = pq.read_table(os.path.join(V2_DIR, "v2_duplicate_mapping.parquet"), columns=["dup_fid", "rep_fid"]).to_pandas()
fid_pairs = tmap.groupby(["dup_fid", "rep_fid"]).size().reset_index(name="rows").sort_values("rows", ascending=False)
fid_map_raw = json.load(open(os.path.join(REF, "dedupe_feat", "file_map.json"), encoding="utf-8"))
code_to_fkey = {int(v): str(k) for k, v in fid_map_raw.items()}
fid_pairs["dup_file_key"] = fid_pairs["dup_fid"].map(lambda x: code_to_fkey.get(int(x), str(x)))
fid_pairs["rep_file_key"] = fid_pairs["rep_fid"].map(lambda x: code_to_fkey.get(int(x), str(x)))
fid_pairs.head(100).to_csv(os.path.join(OUT_DIR, "v2_top_source_file_copy_pairs.csv"), index=False, encoding="utf-8-sig")
self_fid_rows = int((tmap["dup_fid"] == tmap["rep_fid"]).sum())
del tmap
gc.collect()

# City-level aggregation via pandas groupby (fast vectorized, then loop only 289 dict lookups of small tuples)
df["_u_int"] = unc_mask.astype(np.int8)
df["_nonrep_int"] = (~rep_mask).astype(np.int32)
g_city = df.groupby("city_id", observed=True).agg(
    raw_rows=("message_id", "size"),
    v2_rep_rows=("is_rep", "sum"),
    elig_rows=("elig", "sum"),
    s03_u_groups=("s03_g", "nunique"),
    s03_bh_extra_in_city=("s03_bh_nonrep", "sum"),
    v2_unc_rows=("_u_int", "sum"),
    min_pd=("post_date", "min"),
    max_pd=("post_date", "max"),
)
city_map_rows = {str(idx): row for idx, row in g_city.iterrows()}

ref289 = json.load(open(os.path.join(REF, "official_289_cities.json"), encoding="utf-8"))
city_rows = []
for r in ref289:
    cid = str(r["reporting_city_id"])
    rec = city_map_rows.get(cid)
    if rec is None:
        city_rows.append({
            "city_id": cid, "city_name": r["reporting_city_name"], "province": r["reporting_province"],
            "raw_identity_rows": 0, "elig_rows": 0, "s03_unique_g_groups_in_city": 0, "s03_inflation_ratio": None,
            "v2_highconf_rep_rows": 0, "v2_highconf_nonrep_removed": 0, "v2_highconf_removed_pct_of_raw": 0.0,
            "v2_extra_rep_rows_vs_s03_unique_groups": 0, "v2_uncertain_rows_kept": 0, "min_post_date": "", "max_post_date": "",
        })
        continue
    n_c = int(rec["raw_rows"])
    n_r = int(rec["v2_rep_rows"])
    s03_u = int(rec["s03_u_groups"])
    city_rows.append({
        "city_id": cid, "city_name": r["reporting_city_name"], "province": r["reporting_province"],
        "raw_identity_rows": n_c, "elig_rows": int(rec["elig_rows"]),
        "s03_unique_g_groups_in_city": s03_u,
        "s03_inflation_ratio": round(n_c / s03_u, 4) if s03_u else None,
        "v2_highconf_rep_rows": n_r, "v2_highconf_nonrep_removed": n_c - n_r,
        "v2_highconf_removed_pct_of_raw": round(100.0 * (n_c - n_r) / n_c, 4) if n_c else 0.0,
        "v2_extra_rep_rows_vs_s03_unique_groups": n_r - s03_u,
        "v2_uncertain_rows_kept": int(rec["v2_unc_rows"]),
        "min_post_date": str(rec["min_pd"] or ""), "max_post_date": str(rec["max_pd"] or ""),
    })
cdf = pd.DataFrame(city_rows)
# Plausibility gates on every city row
assert ((cdf["v2_highconf_nonrep_removed"] >= 0) & (cdf["v2_highconf_nonrep_removed"] <= cdf["raw_identity_rows"])).all(), "city removed rows out of [0, raw]"
assert (cdf["s03_unique_g_groups_in_city"] <= cdf["raw_identity_rows"]).all(), "s03 unique groups exceed city raw rows"
assert (cdf["v2_highconf_rep_rows"] <= cdf["raw_identity_rows"]).all(), "city v2 rep exceeds city raw"
cdf.to_csv(os.path.join(OUT_DIR, "v2_city_dedupe_comparison_289.csv"), index=False, encoding="utf-8-sig")

n289_raw_sum = int(cdf["raw_identity_rows"].sum())
n289_rep_sum = int(cdf["v2_highconf_rep_rows"].sum())
other_cid_mask = ~df["city_id"].isin(cdf["city_id"].values)
n_other_cid = int(other_cid_mask.sum())
assert n289_raw_sum + n_other_cid == N, f"289 sum {n289_raw_sum} + other {n_other_cid} != N {N}"
n_rep_other = int(df.loc[other_cid_mask, "is_rep"].sum())
print(f"city table done t={time.time()-t0:.1f}s", flush=True)

# Year / month / L1 / L2 / ctype tables
yr_grp = df.groupby("year").agg(raw_rows=("message_id", "size"), v2_rep_rows=("is_rep", "sum"), elig_raw=("elig", "sum"))
yr_grp["v2_rep_elig"] = df[rep_mask].groupby("year")["elig"].sum()
yr_grp["nonrep_removed"] = yr_grp["raw_rows"] - yr_grp["v2_rep_rows"]
yr_grp.to_csv(os.path.join(OUT_DIR, "v2_national_year_before_after.csv"), encoding="utf-8-sig")

# Unified caliber: effective statistical year column `year` (excludes invalid/future dates flagged year=-1).
# Monthly 2026 rows = exactly rows with year==2026, grouped by their ym label -> monthly sum == annual year=2026 total by construction.
m2026_mask = (df["year"].to_numpy() == 2026)
df["_m26"] = m2026_mask
m_all = df[m2026_mask].groupby("ym", observed=True).agg(raw_rows=("message_id", "size"), v2_rep_rows=("is_rep", "sum"), elig_raw=("elig", "sum"))
m_all["v2_rep_elig"] = df[rep_mask & m2026_mask].groupby("ym", observed=True)["elig"].sum()
m_all["nonrep_removed"] = m_all["raw_rows"] - m_all["v2_rep_rows"]
m_all.to_csv(os.path.join(OUT_DIR, "v2_national_month_2026_before_after.csv"), encoding="utf-8-sig")

y2026_pd = int((df["post_date"].astype(str).str[:4] == "2026").to_numpy().sum())
y2026_ym = int(yr_grp.loc[2026, "raw_rows"])
assert int(m_all["raw_rows"].sum()) == y2026_ym and int(m_all["v2_rep_rows"].sum()) == int(yr_grp.loc[2026, "v2_rep_rows"])
assert int(yr_grp["raw_rows"].sum()) == N and int(yr_grp["v2_rep_rows"].sum()) == n_rep
# Also verify all year==2026 rows carry a ym starting with '2026' (internal consistency of valid-year rows)
ym_2026_prefix_within_valid_year = int(df.loc[m2026_mask, "ym"].astype(str).str.startswith("2026").to_numpy().sum())
assert ym_2026_prefix_within_valid_year == y2026_ym, f"within year==2026, ym not matching: {ym_2026_prefix_within_valid_year} vs {y2026_ym}"

sub289e_mask = df["in_289"].to_numpy(dtype=bool) & df["elig"].to_numpy(dtype=bool)
m289e = df[sub289e_mask & m2026_mask].groupby("ym", observed=True).agg(raw_elig_289=("is_rep", "size"), v2_rep_elig_289=("is_rep", "sum"))
m289e["nonrep_removed"] = m289e["raw_elig_289"] - m289e["v2_rep_elig_289"]
m289e.to_csv(os.path.join(OUT_DIR, "v2_month_2026_in289_elig_before_after.csv"), encoding="utf-8-sig")

l1_df = df.groupby("l1", observed=True).agg(all_raw=("is_rep", "size"), all_v2_rep=("is_rep", "sum"))
l1_26 = df[m2026_mask].groupby("l1", observed=True)["is_rep"].agg(y2026_raw="size", y2026_v2_rep="sum")
l1_df = l1_df.join(l1_26).fillna(0)
l1_df["all_nonrep_removed"] = l1_df["all_raw"] - l1_df["all_v2_rep"]
l1_df["y2026_nonrep_removed"] = l1_df["y2026_raw"] - l1_df["y2026_v2_rep"]
l1_df.to_csv(os.path.join(OUT_DIR, "v2_l1_before_after.csv"), encoding="utf-8-sig")

l2_df = df.groupby("l2", observed=True).agg(all_raw=("is_rep", "size"), all_v2_rep=("is_rep", "sum"))
l2_26 = df[m2026_mask].groupby("l2", observed=True)["is_rep"].agg(y2026_raw="size", y2026_v2_rep="sum")
l2_df.join(l2_26).to_csv(os.path.join(OUT_DIR, "v2_l2_before_after.csv"), encoding="utf-8-sig")
ct_df = df.groupby("ctype", observed=True).agg(all_raw=("is_rep", "size"), all_v2_rep=("is_rep", "sum"))
ct_df.to_csv(os.path.join(OUT_DIR, "v2_ctype_before_after.csv"), encoding="utf-8-sig")

priority_names = ["杭州市", "青岛市", "宁波市", "绍兴市", "嘉兴市", "湖州市", "上饶市", "潮州市", "北京市", "上海市", "广州市", "深圳市", "天津市", "重庆市"]
prio_df = cdf[cdf["city_name"].isin(priority_names)]

# Also compute month-level 2026 monthly comparison table for ALL 289 sum (sum over 289 city rows of month) for city-sum==national assertion
# Already city-level raw/rep sums reconcile to in_289 or official 289 list; verify sum over official 289 + other == national both before & after:
assert n289_rep_sum + n_rep_other == n_rep

summary = {
    "generated_utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
    "total_identity_rows": N,
    "v2_representatives_rows": n_rep,
    "v2_nonrep_excluded_rows": n_nonrep,
    "v2_highconf_removed_pct_of_identity": round(100.0 * n_nonrep / N, 4),
    "v2_uncertain_distinct_rows_kept_100pct": int(unc_mask.sum()),
    "status_counts": {str(k): int(v) for k, v in df["status"].value_counts().items()},
    "nonrep_rule_code_breakdown": {str(k): int(v) for k, v in df.loc[~rep_mask, "rule_code"].value_counts().items()},
    "file_copy_structure_of_nonrep": {
        "nonrep_within_same_source_file": self_fid_rows,
        "nonrep_across_distinct_source_files": n_nonrep - self_fid_rows,
        "pct_cross_file": round(100.0 * (n_nonrep - self_fid_rows) / max(1, n_nonrep), 2),
    },
    "s03_exact_reconciliation": recon,
    "s03_defect_quantification": {
        **bh_stats,
        "s03_rows_in_cross_city_groups": rows_cross_city,
        "s03_rows_in_cross_year_groups": rows_cross_year,
        "s03_total_distinct_gcode_groups": n_distinct_g,
        "s03_unique_groups_per_city_sum_289": int(cdf["s03_unique_g_groups_in_city"].sum()),
        "s03_global_cross_file_extra_rows_summary_value": s03_prev.get("global_cross_file_extra_rows_all_rows"),
        "explanation": "s03 keys only on body hash bh40 globally: merges across cities and years, collapses different titles sharing template text, and treats all same-city occurrences of multi-file hashes (even within one file or different titles) as cross-file extras.",
    },
    "national_2026": {
        "caliber": "effective statistical year column year (excludes year=-1 invalid/future dates); monthly labels ym restricted to year==2026 rows so monthly sum == annual total strictly",
        "raw_rows_by_effective_year_col_2026": y2026_ym,
        "raw_rows_by_raw_post_date_prefix_2026_incl_invalid": y2026_pd,
        "difference_invalid_year_rows_with_post_date_2026": y2026_pd - y2026_ym,
        "monthly_2026_raw_sum": int(m_all["raw_rows"].sum()),
        "monthly_2026_v2_sum": int(m_all["v2_rep_rows"].sum()),
        "y2026_v2_rep_rows": int(yr_grp.loc[2026, "v2_rep_rows"]),
        "in_289_elig_2026_raw": int(m289e["raw_elig_289"].sum()),
        "in_289_elig_2026_v2_rep": int(m289e["v2_rep_elig_289"].sum()),
    },
    "official_289_list_totals": {"raw_sum": n289_raw_sum, "v2_rep_sum": n289_rep_sum},
    "non289_or_unknown_city_rows": {"raw": n_other_cid, "v2_rep": n_rep_other},
    "priority_cities": prio_df.to_dict(orient="records"),
    "output_files": sorted(os.listdir(OUT_DIR)),
    "elapsed_s": round(time.time() - t0, 1),
}
with open(os.path.join(OUT_DIR, "v2_fast_audit_summary.json"), "w", encoding="utf-8") as f:
    json.dump(summary, f, ensure_ascii=False, indent=2)
print("D03_FAST_AUDIT_DONE", json.dumps({k: summary[k] for k in ("total_identity_rows", "v2_representatives_rows", "v2_nonrep_excluded_rows", "file_copy_structure_of_nonrep", "national_2026")}, ensure_ascii=False, indent=2), flush=True)
print("PRIORITY CITIES TABLE:\n", prio_df.to_string(index=False), flush=True)
