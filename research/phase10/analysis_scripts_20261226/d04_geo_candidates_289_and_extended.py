"""Build two independent city-scope candidate datasets (289 caliber vs extended caliber) and 45-unit assignment + correction candidates.

Hard guarantees:
- Exact reproduction of s05a mapping dictionaries & rec_ad grouping (asserted row-for-row against unknown_recoverable_by_prefecture.csv).
- Disjoint exhaustive 3-partition of all 4,582,548 identity rows:
    A) OFFICIAL_289 assigned candidates (-> geo_289 dataset and geo_extended dataset)
    B) EXTENDED_NON_289_PREF assigned candidates (40 non-289 units -> geo_extended dataset only)
    C) UNASSIGNED_RESIDUAL_UNKNOWN (-> geo_unassigned_residual_records.parquet, kept, never dropped silently)
  Assert N_A + N_B + N_C == 4,582,548 and V2 is_rep sum across partitions == v2 total is_rep.
- Never modifies warehouse, master_compact, or Tencent cloud 289 city list. Extended tables live in data_ref/geo_candidates_v2/.
"""
import gc
import json
import os
import time
from collections import defaultdict

import numpy as np
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
import psutil

ROOT = r"E:\居民政治诉求分析AGENT"
WORK = os.path.join(ROOT, r"02_ACTIVE\phase10_2026_research")
REF = os.path.join(WORK, "data_ref")
TDIR = os.path.join(WORK, "outputs", "tables")
OUT_DIR = os.path.join(REF, "geo_candidates_v2")
os.makedirs(OUT_DIR, exist_ok=True)
t0 = time.time()


def log(m):
    print(f"{time.strftime('%H:%M:%S')} {m} RSS_GB={psutil.Process().memory_info().rss/1e9:.2f} avail_GB={psutil.virtual_memory().available/1e9:.2f}", flush=True)


ref289 = json.load(open(os.path.join(REF, "official_289_cities.json"), encoding="utf-8"))
CITY_IDS = [r["reporting_city_id"] for r in sorted(ref289, key=lambda r: r["reporting_city_id"])]
CITY_SET = set(CITY_IDS)
CITY_NAMES = {r["reporting_city_id"]: r["reporting_city_name"] for r in ref289}
NAME_TO_ID289 = {r["reporting_city_name"]: r["reporting_city_id"] for r in ref289}

cl = json.load(open(os.path.join(ROOT, r"02_ACTIVE\phase91_data_quality_collection\repo\configs\collection_phase9\city_lookup.json"), encoding="utf-8"))
prov_ad_to_name = {p["adcode"]: p["name"] for p in cl["provinces"]}
pref_clean = [p for p in cl["prefectures"] if not p["adcode"].startswith(("71", "81", "82", "4690", "6590")) and p["name"] not in ("济源市", "仙桃市", "潜江市", "天门市", "神农架林区")]
assert len(pref_clean) == 337
AD_TO_NAME_GEO = {p["adcode"]: p["name"] for p in pref_clean}
AD_TO_PROV = {p["adcode"]: prov_ad_to_name.get(p.get("province_adcode", ""), "") for p in pref_clean}

PREF_TO_RCID = json.load(open(os.path.join(REF, "pref_adcode_to_official_report_id.json"), encoding="utf-8"))
RCID_TO_AD = {rc: ad for ad, rc in PREF_TO_RCID.items()}
AD_TO_NAME = {ad: CITY_NAMES.get(PREF_TO_RCID.get(ad), AD_TO_NAME_GEO[ad]) for ad in AD_TO_NAME_GEO}

name2ad_full = {p["name"]: p["adcode"] for p in pref_clean}
short_cands = defaultdict(list)
for p in pref_clean:
    nm = p["name"]
    if nm.endswith("市") and len(nm) >= 3:
        short_cands[nm[:-1]].append(p["adcode"])
short2ad = {sh: v[0] for sh, v in short_cands.items() if len(set(v)) == 1 and sh != "吉林"}

pref_short_zhou = defaultdict(list)
for p in pref_clean:
    nm = p["name"]
    if "自治州" in nm:
        idx = nm.index("自治州")
        base = nm[:idx]
        cand = (base[:2] if len(base) >= 2 else base) + "州"
        pref_short_zhou[cand].append(p["adcode"])
zhou_short_map = {k: v[0] for k, v in pref_short_zhou.items() if len(v) == 1}
CITY_FULL_NAMES = sorted(list(name2ad_full.keys()), key=len, reverse=True)
DEPT_PATTERNS = [(nm, name2ad_full[nm]) for nm in CITY_FULL_NAMES] + [(z, zhou_short_map[z]) for z in sorted(zhou_short_map.keys())]


def cities_in_dept_ref(dept_s):
    if not dept_s or len(dept_s) < 2:
        return ()
    found = []
    for pat, ad in DEPT_PATTERNS:
        if pat in dept_s:
            if ad not in found:
                found.append(ad)
    return tuple(found)


gram2_index = defaultdict(list)
for pat, ad in DEPT_PATTERNS:
    gram2_index[pat[:2]].append((pat, ad))


def cities_in_dept_fast(dept_s):
    if not dept_s or len(dept_s) < 2:
        return ()
    cand_pats = set()
    for i in range(len(dept_s) - 1):
        g = dept_s[i:i + 2]
        hits = gram2_index.get(g)
        if hits:
            for item in hits:
                cand_pats.add(item)
    if not cand_pats:
        return ()
    found = []
    # sort candidates by original DEPT_PATTERNS order to preserve exact tuple order
    for pat, ad in DEPT_PATTERNS:
        if (pat, ad) in cand_pats and pat in dept_s:
            if ad not in found:
                found.append(ad)
    return tuple(found)


# Load minimal mc geo cols + v2 flags aligned by message_id
mc_cols = ["message_id", "city_id", "source_city_name", "record_city_name", "department"]
mc = pq.read_table(os.path.join(REF, "master_compact.parquet"), columns=mc_cols).to_pandas()
N = len(mc)
v2_cols = ["message_id", "city_id", "is_rep", "year", "elig", "in_289", "l1", "l2", "ctype"]
v2 = pq.read_table(os.path.join(REF, "dedupe_v2", "v2_all_records_flags.parquet"), columns=v2_cols).to_pandas()
assert len(v2) == N
pos = pd.Index(mc["message_id"].values).get_indexer(v2["message_id"].values)
assert (pos >= 0).all(), "some v2 message_id not in master_compact"
mc = mc.iloc[pos].reset_index(drop=True)
assert (mc["message_id"].values == v2["message_id"].values).all(), "mc and v2 message_id order not aligned"
mc["mc_cid"] = mc["city_id"].astype(str)
assert (mc["mc_cid"].values == v2["city_id"].astype(str).values).all(), "city_id mismatch between mc and v2"
log("loaded mc geo + v2 flags")

for c in ("source_city_name", "record_city_name", "department"):
    mc[c] = mc[c].astype(str).replace("nan", "").replace("None", "")

u_scn = mc["source_city_name"].unique().tolist()
scn_map = {v: (name2ad_full.get(v) or short2ad.get(v) or (name2ad_full.get(v + "市") if v else None) or RCID_TO_AD.get(NAME_TO_ID289.get(v))) for v in u_scn}
u_rcn = mc["record_city_name"].unique().tolist()
rcn_map = {v: (name2ad_full.get(v) or short2ad.get(v) or (name2ad_full.get(v + "市") if v else None) or RCID_TO_AD.get(NAME_TO_ID289.get(v))) for v in u_rcn}

scn_ad_s = mc["source_city_name"].map(scn_map)
rcn_ad_s = mc["record_city_name"].map(rcn_map)

# Dept mapping only for non-UNKNOWN rows (needed for geo_ev_cat) + sample equivalence check
non_unk_mask = (mc["mc_cid"] != "UNKNOWN").to_numpy()
u_dept = mc.loc[non_unk_mask, "department"].unique().tolist()
rng = np.random.default_rng(42)
sample_depts = [u_dept[i] for i in rng.choice(len(u_dept), size=min(5000, len(u_dept)), replace=False)]
for sd in sample_depts:
    assert cities_in_dept_fast(sd) == cities_in_dept_ref(sd), f"fast dept scan differs from ref on {sd[:30]}"
dept_map = {v: cities_in_dept_fast(v) for v in u_dept}
del u_dept
gc.collect()
log("department mapping done (equivalence verified on 5000 samples)")

# Exact s05a rec_ad on UNKNOWN rows
unk_mask = ~non_unk_mask
unk_rec_ad = scn_ad_s[unk_mask].where(scn_ad_s[unk_mask].notna(), rcn_ad_s[unk_mask])
unk_rec_counts = unk_rec_ad.value_counts()

u45 = pd.read_csv(os.path.join(REF, "unknown_recoverable_by_prefecture.csv"))
assert len(u45) == 45
assert int(unk_rec_ad.notna().sum()) == int(u45["n"].sum()) == 224162, f"recoverable sum mismatch: {unk_rec_ad.notna().sum()} vs {u45['n'].sum()}"
assert len(unk_rec_counts) == 45
for _, r in u45.iterrows():
    ad = int(r["rec_ad"]) if isinstance(r["rec_ad"], (int, np.integer)) or str(r["rec_ad"]).isdigit() else r["rec_ad"]
    ad_s = str(int(r["rec_ad"])) if str(r["rec_ad"]).replace(".", "").isdigit() else str(r["rec_ad"])
    # value_counts keys may be str adcodes ('330300')
    match_n = int(unk_rec_counts.get(ad_s, unk_rec_counts.get(str(r["rec_ad"]), 0)))
    assert match_n == int(r["n"]), f"45-unit n mismatch for {r['pref_name']} ({ad_s}): computed {match_n} vs csv {int(r['n'])}"
    # cross-check already_in_289 flag against official PREF_TO_RCID map
    in_289_map = ad_s in PREF_TO_RCID
    assert in_289_map == bool(r["already_in_289"]), f"already_in_289 mismatch for {ad_s}: map={in_289_map} csv={r['already_in_289']}"
log("45-unit grouping & flags EXACT MATCH with unknown_recoverable_by_prefecture.csv")

# Map UNKNOWN rec_ad -> assigned city info (only for UNKNOWN rows)
rec_ad_str = scn_ad_s.where(scn_ad_s.notna(), rcn_ad_s).astype(object)
assign_cid = v2["city_id"].astype(str).to_numpy().copy()
assign_cname = np.array([CITY_NAMES.get(c, c) for c in assign_cid], dtype=object)
assign_rule = np.full(N, "ORIGINAL_CITY_MAPPING", dtype=object)
is_geo_reassigned = np.zeros(N, dtype=bool)

# For rows whose orig city_id is in 45 non-289 units? They are UNKNOWN by definition (city_id == 'UNKNOWN')
unk_indices = np.where(unk_mask)[0]
rec_ad_unk_vals = rec_ad_unk_vals_np = rec_ad_unk_vals = rec_ad_s[unk_mask].values if False else None
# Vectorized assignment over unique rec_ad keys (only 45 keys + None):
u_rec_keys = [k for k in pd.Series(unk_rec_ad.dropna().unique()).tolist()]
for k in u_rec_keys:
    ad_s = str(k)
    sel_local = (unk_rec_ad.values == k)
    idxs = unk_indices[sel_local]
    is45 = ad_s in set(str(int(x)) if isinstance(x, float) else str(x) for x in u45["rec_ad"].tolist())
    # match exact membership by comparing against set of CSV rec_ad string forms
    csv_ad_set = {str(r["rec_ad"]) if not str(r["rec_ad"]).endswith(".0") else str(int(float(r["rec_ad"]))) for _, r in u45.iterrows()}
    if ad_s not in csv_ad_set:
        continue
    if ad_s in PREF_TO_RCID:
        tgt_cid = str(PREF_TO_RCID[ad_s])
        assert tgt_cid in CITY_SET
        assign_cid[idxs] = tgt_cid
        assign_cname[idxs] = CITY_NAMES.get(tgt_cid, tgt_cid)
        assign_rule[idxs] = "UNKNOWN_TO_289_UNIQUE_PREF_NAME_45UNIT"
    else:
        # non-289 extended prefecture: use rec_ad adcode as ext city_id and standard name
        assign_cid[idxs] = f"EXT_{ad_s}"
        assign_cname[idxs] = AD_TO_NAME_GEO.get(ad_s, ad_s)
        assign_rule[idxs] = "UNKNOWN_TO_EXT_PREF_UNIQUE_NAME_45UNIT"
    is_geo_reassigned[idxs] = True

is_in_289_assigned = np.isin(assign_cid, list(CITY_SET))
is_in_ext_assigned = is_in_289_assigned | is_geo_reassigned
part_arr = np.where(is_in_289_assigned, "OFFICIAL_289", np.where(is_in_ext_assigned, "EXTENDED_NON_289_PREF", "UNASSIGNED_RESIDUAL_UNKNOWN"))
is_rep_arr = v2["is_rep"].to_numpy(dtype=bool)

n_A = int((part_arr == "OFFICIAL_289").sum())
n_B = int((part_arr == "EXTENDED_NON_289_PREF").sum())
n_C = int((part_arr == "UNASSIGNED_RESIDUAL_UNKNOWN").sum())
assert n_A + n_B + n_C == N
assert n_B == 224046, f"expected 224,046 non-289 45-unit rows, got {n_B}"
assert n_C == 224682 - 224162, f"expected 520 unassigned residual UNKNOWN rows, got {n_C}"
rep_A = int(is_rep_arr[part_arr == "OFFICIAL_289"].sum())
rep_B = int(is_rep_arr[part_arr == "EXTENDED_NON_289_PREF"].sum())
rep_C = int(is_rep_arr[part_arr == "UNASSIGNED_RESIDUAL_UNKNOWN"].sum())
assert rep_A + rep_B + rep_C == int(is_rep_arr.sum())
log(f"3-partition conservation verified: A(289)={n_A} B(ext non289)={n_B} C(unassigned residual)={n_C}; rep A={rep_A} B={rep_B} C={rep_C}")

# Now compute geo_ev_cat (s05a exact rule) for non-UNKNOWN rows to build correction candidates + quality flags
cids_arr = mc["mc_cid"].to_numpy()
rcn_arr = rcn_ad_s.values
# dept_ads array only for non-UNKNOWN rows; build object array for full N
dept_arr = np.empty(N, dtype=object)
dept_arr[:] = None
dept_vals_nonunk = mc.loc[non_unk_mask, "department"].map(dept_map).to_numpy()
dept_arr[non_unk_mask] = dept_vals_nonunk
ad_of_rcid = np.array([RCID_TO_AD.get(c) for c in cids_arr], dtype=object)

cat_arr = np.full(N, "非289或未入身份映射", dtype=object)
other_target_ad = np.full(N, None, dtype=object)
nu_idx = np.where(non_unk_mask)[0]
for i in nu_idx:
    a_ad = ad_of_rcid[i]
    if not a_ad:
        continue
    r_ad = rcn_arr[i]
    d_ads = dept_arr[i] or ()
    d_other = [x for x in d_ads if x != a_ad]
    has_self_dept = (a_ad in d_ads)
    has_self_rc = (r_ad == a_ad)
    if r_ad is not None and not (isinstance(r_ad, float) and np.isnan(r_ad)) and r_ad != a_ad:
        if has_self_dept or (len(d_ads) > 1 and a_ad in d_ads):
            cat_arr[i] = "涉及多个城市"
        else:
            cat_arr[i] = "明确属于其他城市"
    elif len(d_other) >= 1:
        if has_self_dept or has_self_rc:
            cat_arr[i] = "涉及多个城市"
        else:
            cat_arr[i] = "明确属于其他城市"
    elif has_self_rc or has_self_dept:
        cat_arr[i] = "明确属于本市"
    else:
        cat_arr[i] = "无法判断"
    if cat_arr[i] in ("明确属于其他城市", "疑似其他城市", "涉及多个城市"):
        if r_ad is not None and not (isinstance(r_ad, float) and np.isnan(r_ad)) and r_ad != a_ad:
            other_target_ad[i] = r_ad
        else:
            d_o = [x for x in d_ads if x != a_ad]
            other_target_ad[i] = d_o[0] if d_o else None
log(f"geo_ev_cat computed t={time.time()-t0:.1f}s")

# Cross-check s05a statement: cities with confirmed-other >0 on elig base (expect 18 per s05a/s11)
elig_arr = v2["elig"].to_numpy(dtype=bool)
conf_mask = (cat_arr == "明确属于其他城市")
conf_cities_n = df_cities = len(set(cids_arr[conf_mask & elig_arr]))
log(f"cities with confirmed-other on elig base: {conf_cities_n} (s05a reported 18)")

# Common output columns builder
base_out = pd.DataFrame({
    "message_id": v2["message_id"].values,
    "orig_city_id": cids_arr,
    "assigned_city_id": assign_cid,
    "assigned_city_name": assign_cname,
    "assignment_rule": assign_rule,
    "is_geo_reassigned": is_geo_reassigned,
    "year": v2["year"].to_numpy(),
    "elig": elig_arr,
    "is_rep": is_rep_arr,
    "l1": v2["l1"].values,
    "l2": v2["l2"].values,
    "ctype": v2["ctype"].values,
    "geo_ev_cat": cat_arr,
    "suggested_correct_city_ad": other_target_ad,
    "suggested_correct_city_name": [AD_TO_NAME.get(x) if x else None for x in other_target_ad],
})

# Partition A: 289 caliber candidates
df_A = base_out[part_arr == "OFFICIAL_289"].copy()
df_A["city_scope_tier"] = "OFFICIAL_289"
df_A.to_parquet(os.path.join(OUT_DIR, "geo_289_caliber_candidates.parquet"), index=False)

# Extended dataset = A + B
ext_mask = part_arr != "UNASSIGNED_RESIDUAL_UNKNOWN"
df_ext = base_out[ext_mask].copy()
df_ext["city_scope_tier"] = np.where(df_ext["assigned_city_id"].isin(CITY_SET), "OFFICIAL_289", "EXTENDED_NON_289_PREF")
df_ext.to_parquet(os.path.join(OUT_DIR, "geo_extended_caliber_candidates.parquet"), index=False)

# Residual C (kept separate, never silently dropped)
df_C = base_out[part_arr == "UNASSIGNED_RESIDUAL_UNKNOWN"][["message_id", "orig_city_id", "year", "elig", "is_rep", "assignment_rule"]].copy()
df_C.to_parquet(os.path.join(OUT_DIR, "geo_unassigned_residual_records.parquet"), index=False)

# Correction candidates for confirmed other-city rows (all + also provide corrected-city applied variant summary)
corr_df = base_out[conf_mask].copy()
corr_df["suggested_target_reporting_city_id"] = [PREF_TO_RCID.get(str(ad), None) if ad else None for ad in corr_df["suggested_correct_city_ad"]]
corr_df["suggested_target_in_289"] = corr_df["suggested_target_reporting_city_id"].notna()
corr_df["quality_flag"] = np.where(
    corr_df["is_rep"],
    "CONFIRMED_OTHER_CITY_BY_RECORD_OR_DEPT_V2_REP",
    "CONFIRMED_OTHER_CITY_BY_RECORD_OR_DEPT_NONREP_DUP",
)
corr_df.to_parquet(os.path.join(OUT_DIR, "geo_misassigned_city_correction_candidates.parquet"), index=False)

# 45-unit benefit table
u45_out = []
for _, r in u45.iterrows():
    ad_raw = r["rec_ad"]
    ad_s = str(int(float(ad_raw))) if str(ad_raw).replace(".", "").isdigit() else str(ad_raw)
    raw_mask_u = unk_mask & (rec_ad_str.astype(object).values == ad_s if False else (rec_ad_str.where(rec_ad_str.notna(), "").values == ad_s))
    # rec_ad_str holds values like '330300' strings or adcodes; normalize compare:
    raw_mask_u = unk_mask & (scn_ad_s.where(scn_ad_s.notna(), rcn_ad_s).astype(str).values == ad_s)
    n_raw_u = int(raw_mask_u.sum())
    rep_u = int((raw_mask_u & is_rep_arr).sum())
    rep26_u = int((raw_mask_u & is_rep_arr & (v2["year"].to_numpy() == 2026)).sum())
    in289_u = ad_s in PREF_TO_RCID
    assert n_raw_u == int(r["n"]), f"benefit loop row mismatch for {ad_s}: {n_raw_u} vs {int(r['n'])}"
    tgt_id = str(PREF_TO_RCID[ad_s]) if in289_u else f"EXT_{ad_s}"
    u45_out.append({
        "rec_ad": ad_s, "pref_name": r["pref_name"], "in_official_289_verified": in289_u,
        "target_candidate_city_id": tgt_id,
        "raw_unknown_rows_assigned": n_raw_u,
        "v2_rep_rows_assigned": rep_u,
        "v2_rep_2026_rows_assigned": rep26_u,
    })
u45_ben = pd.DataFrame(u45_out)
u45_ben.to_csv(os.path.join(OUT_DIR, "geo_45_units_assignment_benefit.csv"), index=False, encoding="utf-8-sig")
assert int(u45_ben["raw_unknown_rows_assigned"].sum()) == 224162

# Extended registry of 329 candidate units (289 official + 40 non-289)
reg_rows = []
for cid in CITY_IDS:
    m_a = (assign_cid == cid)
    reg_rows.append({
        "candidate_city_key": cid, "city_name": CITY_NAMES[cid], "province": "",
        "scope_tier": "OFFICIAL_289", "in_official_289": True,
        "identity_rows": int(m_a.sum()), "v2_rep_rows": int((m_a & is_rep_arr).sum()),
        "v2_rep_2026_rows": int((m_a & is_rep_arr & (v2["year"].to_numpy() == 2026)).sum()),
        "reassigned_from_UNKNOWN_identity_rows": int((m_a & is_geo_reassigned).sum()),
    })
for _, r in u45_ben[~u45_ben["in_official_289_verified"]].iterrows():
    ad_s = r["rec_ad"]
    tgt = r["target_candidate_city_id"]
    m_b = (assign_cid == tgt)
    reg_rows.append({
        "candidate_city_key": tgt, "city_name": r["pref_name"], "province": AD_TO_PROV.get(ad_s, ""),
        "scope_tier": "EXTENDED_NON_289_PREF", "in_official_289": False,
        "identity_rows": int(m_b.sum()), "v2_rep_rows": int((m_b & is_rep_arr).sum()),
        "v2_rep_2026_rows": int((m_b & is_rep_arr & (v2["year"].to_numpy() == 2026)).sum()),
        "reassigned_from_UNKNOWN_identity_rows": int((m_b & is_geo_reassigned).sum()),
    })
reg_df = pd.DataFrame(reg_rows)
assert len(reg_df) == 329, f"expected 329 registry units, got {len(reg_df)}"
assert int(reg_df["identity_rows"].sum()) == n_A + n_B
reg_df.to_csv(os.path.join(OUT_DIR, "geo_extended_registry_329_candidates.csv"), index=False, encoding="utf-8-sig")

# Special summaries for Chaozhou and Hangzhou (original identity layer and V2 representative layer)
def city_geo_summary(cid, name):
    sub = np.where(cids_arr == cid)[0]
    sub_el = sub[elig_arr[sub]]
    conf_sub = sub[cat_arr[sub] == "明确属于其他城市"]
    conf_rep = conf_sub[is_rep_arr[conf_sub]]
    t_counts_raw = pd.Series([AD_TO_NAME.get(x, str(x)) for x in other_target_ad[conf_sub] if x]).value_counts().head(8).to_dict()
    t_counts_rep = pd.Series([AD_TO_NAME.get(x, str(x)) for x in other_target_ad[conf_rep] if x]).value_counts().head(8).to_dict()
    return {
        "city_id": cid, "city_name": name,
        "identity_raw_rows_total": int(len(sub)),
        "elig_rows": int(len(sub_el)),
        "s05a_style_confirmed_other_on_elig": int((cat_arr[sub_el] == "明确属于其他城市").sum()),
        "s05a_style_confirmed_other_pct_on_elig": round(100.0 * int((cat_arr[sub_el] == "明确属于其他城市").sum()) / max(1, len(sub_el)), 4),
        "identity_confirmed_other_rows_all": int(len(conf_sub)),
        "v2_rep_confirmed_other_rows": int(len(conf_rep)),
        "v2_rep_confirmed_other_pct_of_v2_city_rows": round(100.0 * len(conf_rep) / max(1, int(is_rep_arr[sub].sum())), 4),
        "top_target_cities_raw": {str(k): int(v) for k, v in t_counts_raw.items()},
        "top_target_cities_v2_rep": {str(k): int(v) for k, v in t_counts_rep.items()},
        "suggested_correct_target_in_289_count_v2_rep": int(sum(1 for x in other_target_ad[conf_rep] if x and str(PREF_TO_RCID.get(str(x), "")) in CITY_SET)),
    }

# Also apply correction candidate simulation on V2 rep base (assign confirmed-other V2 rep rows to suggested target city when target in 289)
corr_sim_note = {}
for cid, nm in (("445100", "潮州市"), ("330100", "杭州市"), ("350100", "福州市")):
    corr_sim_note[nm] = city_geo_summary(cid, nm)

summary = {
    "generated_utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
    "boundary_note": "两套城市口径候选数据集与修正候选均在本地独立目录生成；未修改原始仓库、未替换腾讯云289城市名单，未经甲方发布确认不切换任何线上口径。",
    "partitions_conservation": {
        "A_official_289_caliber_identity_rows": n_A,
        "A_official_289_v2_rep_rows": rep_A,
        "B_extended_only_40_non289_identity_rows": n_B,
        "B_extended_only_40_non289_v2_rep_rows": rep_B,
        "C_unassigned_residual_unknown_identity_rows_kept": n_C,
        "C_unassigned_residual_unknown_v2_rep_rows_kept": rep_C,
        "sum_A_B_C_identity_rows": n_A + n_B + n_C,
        "national_total_identity_rows": N,
        "sum_A_B_C_v2_rep_rows": rep_A + rep_B + rep_C,
        "national_v2_rep_rows": int(is_rep_arr.sum()),
        "geo_289_dataset_rows": int(len(df_A)),
        "geo_extended_dataset_rows": int(len(df_ext)),
        "geo_extended_distinct_assigned_city_units": int(df_ext["assigned_city_id"].nunique()),
        "geo_extended_v2_rep_rows": int(df_ext["is_rep"].sum()),
        "geo_extended_v2_rep_2026_rows": int((df_ext["is_rep"] & (df_ext["year"] == 2026)).sum()),
        "geo_289_v2_rep_rows": int(df_A["is_rep"].sum()),
        "geo_289_v2_rep_2026_rows": int((df_A["is_rep"] & (df_A["year"] == 2026)).sum()),
    },
    "45_units_summary": {
        "total_45_units": 45,
        "non289_units_count": int((~u45_ben["in_official_289_verified"]).sum()),
        "in289_units_count": int(u45_ben["in_official_289_verified"].sum()),
        "non289_units_raw_rows_reassigned": int(u45_ben.loc[~u45_ben["in_official_289_verified"], "raw_unknown_rows_assigned"].sum()),
        "in289_units_raw_rows_reassigned": int(u45_ben.loc[u45_ben["in_official_289_verified"], "raw_unknown_rows_assigned"].sum()),
        "in289_units_names_and_rows": u45_ben[u45_ben["in_official_289_verified"]][["pref_name", "raw_unknown_rows_assigned", "v2_rep_rows_assigned"]].to_dict(orient="records"),
        "top10_benefit_units": u45_ben.sort_values("raw_unknown_rows_assigned", ascending=False).head(10).to_dict(orient="records"),
        "sanya_recovery_detail": u45_ben[u45_ben["pref_name"] == "三亚市"].to_dict(orient="records"),
    },
    "geo_mix_correction_candidates": {
        "total_confirmed_other_rows_all": int(conf_mask.sum()),
        "total_confirmed_other_v2_rep_rows": int((conf_mask & is_rep_arr).sum()),
        "cities_with_confirmed_other_on_elig_count": conf_cities_n,
        "special_cities": corr_sim_note,
        "note_on_correction_application": "两套主候选数据集中对UNKNOWN 45单位做了高置信唯一名称归位；对289内部的确认异地记录保留原assigned_city_id并另存suggested_correct_city_ad/name候选修正列与geo_ev_cat质量标记（同时在geo_misassigned_city_correction_candidates.parquet单列全部修正候选），未经甲方确认不强改归属。",
    },
    "output_files": sorted(os.listdir(OUT_DIR)),
}
with open(os.path.join(OUT_DIR, "geo_candidates_v2_summary.json"), "w", encoding="utf-8") as f:
    json.dump(summary, f, ensure_ascii=False, indent=2)
log("GEO_D04_ALL_DONE")
print(json.dumps({"partitions": summary["partitions_conservation"], "45_units": summary["45_units_summary"], "geo_mix": {k: v for k, v in summary["geo_mix_correction_candidates"].items() if k != "special_cities"}}, ensure_ascii=False, indent=2), flush=True)
print("CHA0ZHOU_HANGZHOU:", json.dumps(corr_sim_note, ensure_ascii=False, indent=2), flush=True)
