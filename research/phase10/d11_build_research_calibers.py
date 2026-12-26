# -*- coding: utf-8 -*-
"""Phase 10 four-caliber historical research base tables & derived statistics (candidate assets).

Runs ONLY on AutoDL (heavy 4.58M-row pandas/pyarrow work).
Never modifies master_compact, V2/V2.1 outputs, geo inputs, live DB, online V8/V9/V10, or any worker.
DeepSeek/model calls = 0; no training; labels are master_compact historical release l1/l2 only.
"""
import collections
import datetime as dt
import gc
import hashlib
import json
import os
import re
import shutil
import tarfile
import time
import warnings
from pathlib import Path

import numpy as np
import pandas as pd
import psutil
import pyarrow as pa
import pyarrow.parquet as pq

warnings.filterwarnings("ignore", category=FutureWarning)
warnings.filterwarnings("ignore", category=pd.errors.PerformanceWarning)

BASE = Path("/root/autodl-tmp/p10_offline_work")
IN = BASE / "input"
GEO = IN / "geo"
V21_DIR = BASE / "out_dedupe_v2_1"
REF_CAL = BASE / "ref_caliber"
OUT = BASE / "out_research_calibers"
LOG_DIR = BASE / "logs"
OUT.mkdir(parents=True, exist_ok=True)
LOG_DIR.mkdir(parents=True, exist_ok=True)

T0 = time.time()
LABEL_VERSION = "phase41-taxonomy-1.1.0"
TOPIC_MODEL_VERSION = "phase42-dplus-macbert-hier-1.0.0"
CLASSIFICATION_VERSION = "phase42-national-classification-3.0.0-candidate"
CTY_VERSION = "phase42-national-ctype-2.0.0-tfidf-candidate"
V2_VERSION = "dedupe-v2-high-conf-A1A2A3-20261226"
V21_VERSION = "dedupe-v2.1-20261226"
ARCHIVE_MAX_EFF_DATE = "2026-11-30"
ARCHIVE_MIN_EFF_DATE = "2005-09-02"
DATE_POLICY_CUTOFF_LABEL = "2026-12-01"
DATE_POLICY_MIN_DATE = "2005-01-01"

METRICS = ["raw_identity", "valid_year", "stats_elig", "v2_rep", "v2_1_rep", "v2_rep_stats_elig", "v2_1_rep_stats_elig"]
DS_ORDER = ["C1_RAW_289", "C2_DEDUP_289", "C3_DEDUP_GEOFIX_289", "C4_EXT329"]
DS_SHORT = {"C1_RAW_289": "C1", "C2_DEDUP_289": "C2", "C3_DEDUP_GEOFIX_289": "C3", "C4_EXT329": "C4"}


def log(msg):
    line = f"{time.strftime('%H:%M:%S')} {msg} RSS_GB={psutil.Process().memory_info().rss/1e9:.2f} avail_GB={psutil.virtual_memory().available/1e9:.1f}"
    print(line, flush=True)


def sha256_file(p, chunk=4 * 1024 * 1024):
    h = hashlib.sha256()
    with open(p, "rb") as f:
        while True:
            b = f.read(chunk)
            if not b:
                break
            h.update(b)
    return h.hexdigest()


def jdefault(o):
    if isinstance(o, (np.integer,)):
        return int(o)
    if isinstance(o, (np.floating,)):
        return None if np.isnan(o) else float(o)
    if isinstance(o, (np.bool_,)):
        return bool(o)
    if isinstance(o, (set, tuple)):
        return list(o)
    if isinstance(o, Path):
        return str(o)
    raise TypeError(f"not json serializable: {type(o)}")


def dump_json(obj, path):
    with open(path, "w", encoding="utf-8") as f:
        json.dump(obj, f, ensure_ascii=False, indent=2, default=jdefault)


def str_obj(s, fill=None):
    """Return writable object ndarray of str (None or fill for null) without 'nan' literals."""
    s2 = s.astype(object).where(s.notna(), fill)
    return s2.to_numpy(dtype=object, copy=True)


def cat_codes_obj(s, fill=""):
    return np.array([fill if v is None or (isinstance(v, float) and np.isnan(v)) else str(v) for v in s.to_pylist()], dtype=object)


def pq_col_str(table, col, fill=""):
    return np.array([fill if v is None else str(v) for v in table.column(col).to_pylist()], dtype=object)


def pq_col_nullable_str(table, col):
    return np.array([None if v is None else str(v) for v in table.column(col).to_pylist()], dtype=object)


def gini_coeff(vals):
    x = np.asarray(vals, dtype=np.float64)
    n = len(x)
    sx = float(x.sum())
    if n == 0 or sx <= 0:
        return None
    xs = np.sort(x)
    idx = np.arange(1, n + 1, dtype=np.float64)
    return float((2.0 * np.sum(idx * xs) / (n * sx)) - (n + 1.0) / n)


input_files_to_hash = [
    IN / "master_compact.parquet",
    IN / "v2" / "v2_all_records_flags.parquet",
    IN / "v2" / "v2_duplicate_mapping.parquet",
    V21_DIR / "v2_1_representation_mapping.parquet",
    V21_DIR / "v2_1_nonrep_to_rep_mapping.parquet",
    GEO / "geo_289_caliber_candidates.parquet",
    GEO / "geo_extended_caliber_candidates.parquet",
    GEO / "geo_misassigned_city_correction_candidates.parquet",
    GEO / "geo_unassigned_residual_records.parquet",
    IN / "ref" / "city289_meta.json",
    REF_CAL / "taxonomy_phase41_1_1_maps.json",
    REF_CAL / "pref_adcode_to_official_report_id.json",
    REF_CAL / "city_lookup.json",
    GEO / "geo_candidates_v2_summary.json",
    REF_CAL / "extra_337_prefecture_reconciliation.csv",
    IN / "ref_scripts" / "d02_high_conf_dedupe_build.py",
    IN / "ref_scripts" / "d04_geo_candidates_289_and_extended.py",
]
input_sha256_before = {p.name: sha256_file(p) for p in input_files_to_hash}
log("input sha256 computed (will re-verify at end to prove zero input mutation)")

# ---------------- Reference tables ----------------
meta289 = json.load(open(IN / "ref" / "city289_meta.json", encoding="utf-8"))
CITY289_ADS = set(str(k) for k in meta289.keys())
assert len(CITY289_ADS) == 289
CITY289_NAME = {str(k): str(v["city_name"]) for k, v in meta289.items()}
CITY289_PROV = {str(k): str(v.get("province", "")) for k, v in meta289.items()}

tmaps = json.load(open(REF_CAL / "taxonomy_phase41_1_1_maps.json", encoding="utf-8"))
L1_MAP = {str(k): str(v) for k, v in tmaps["l1"].items()}
L2_MAP = {str(k): str(v) for k, v in tmaps["l2"].items()}
L2_TO_L1 = {str(k): str(v) for k, v in tmaps["l2_to_l1"].items()}
assert len(L1_MAP) == 18 and len(L2_MAP) == 133

p2r = json.load(open(REF_CAL / "pref_adcode_to_official_report_id.json", encoding="utf-8"))
p2r = {str(k): str(v) for k, v in p2r.items()}
assert len(p2r) == 289 and all(k == v for k, v in p2r.items()), "pref adcode -> reporting city_id not identity"
assert set(p2r.keys()) == CITY289_ADS

cl = json.load(open(REF_CAL / "city_lookup.json", encoding="utf-8"))
prov_ad_to_name = {p["adcode"]: p["name"] for p in cl["provinces"]}
pref_clean = [
    p for p in cl["prefectures"]
    if not p["adcode"].startswith(("71", "81", "82", "4690", "6590"))
    and p["name"] not in ("济源市", "仙桃市", "潜江市", "天门市", "神农架林区")
]
assert len(pref_clean) == 337
PREF337_ADS = [str(p["adcode"]) for p in pref_clean]
assert len(set(PREF337_ADS)) == 337 and CITY289_ADS.issubset(set(PREF337_ADS))
AD_TO_NAME337 = {str(p["adcode"]): str(p["name"]) for p in pref_clean}
AD_TO_PROV337 = {str(p["adcode"]): str(prov_ad_to_name.get(p.get("province_adcode", ""), "")) for p in pref_clean}

# Cross-check against s05a extra_337_prefecture_reconciliation.csv
t337_ref = pd.read_csv(REF_CAL / "extra_337_prefecture_reconciliation.csv", dtype=str, encoding="utf-8-sig")
assert len(t337_ref) == 337 and set(t337_ref["地级单位区划码"]) == set(PREF337_ADS)
in289_ads_from_t337 = set(t337_ref.loc[t337_ref["是否在现行289报告名单"] == "是", "地级单位区划码"])
assert in289_ads_from_t337 == CITY289_ADS

# Exact d04 name -> adcode maps (used for UNKNOWN 45-unit recoverable mapping)
name2ad_full = {p["name"]: p["adcode"] for p in pref_clean}
assert len(name2ad_full) == 337
short_cands = collections.defaultdict(list)
for p in pref_clean:
    nm = p["name"]
    if nm.endswith("市") and len(nm) >= 3:
        short_cands[nm[:-1]].append(p["adcode"])
short2ad = {sh: v[0] for sh, v in short_cands.items() if len(set(v)) == 1 and sh != "吉林"}
RCID_TO_AD = {rc: ad for ad, rc in p2r.items()}
NAME_TO_ID289 = {CITY289_NAME[c]: c for c in sorted(CITY289_ADS)}


def map_scn_to_ad(v):
    return name2ad_full.get(v) or short2ad.get(v) or name2ad_full.get(v + "市") or RCID_TO_AD.get(NAME_TO_ID289.get(v))


benefit = pd.read_csv(GEO / "geo_45_units_assignment_benefit.csv", dtype={"rec_ad": str}, encoding="utf-8-sig")
benefit["rec_ad"] = benefit["rec_ad"].astype(str).str.replace(r"\.0$", "", regex=True)
assert len(benefit) == 45
ben_non289 = benefit[~benefit["in_official_289_verified"]].copy()
ben_in289 = benefit[benefit["in_official_289_verified"]].copy()
B_40_ADS = set(ben_non289["rec_ad"])
assert len(B_40_ADS) == 40 and not (B_40_ADS & CITY289_ADS)
assert int(ben_non289["raw_unknown_rows_assigned"].sum()) == 224046
assert int(benefit["raw_unknown_rows_assigned"].sum()) == 224162
AD_TO_EXT_NAME = {r["rec_ad"]: AD_TO_NAME337.get(r["rec_ad"], r["pref_name"]) for _, r in benefit.iterrows()}

reg329_ref = pd.read_csv(GEO / "geo_extended_registry_329_candidates.csv", dtype={"candidate_city_key": str}, encoding="utf-8-sig")
assert len(reg329_ref) == 329

# Release baseline metadata (read-only citation of taxonomy/model/date policy)
rel_base_path = Path("/root/autodl-tmp/rads/code/rads_repo/data-pipeline/contracts/PRODUCT_RELEASE_BASELINE.json")
rel_base = json.load(open(rel_base_path, encoding="utf-8")) if rel_base_path.is_file() else {}
tax_yaml_sha256 = rel_base.get("taxonomy", {}).get("yaml_sha256")
tax_freeze_sha256 = rel_base.get("taxonomy", {}).get("freeze_sha256")

# V2.1 summary citations (read exact audited values)
v21_summary = json.load(open(V21_DIR / "v2_1_summary_and_audit.json", encoding="utf-8"))
v21_clean_ns_audit = v21_summary["cluster_audit"]["clean_nonsingleton"]
v21_res = v21_summary["v2_1_results"]
v21_inv = v21_summary["invariants"]
assert v21_inv["all_uncertain_54823_kept_ok"] is True
assert v21_res["rep_counts"]["delta_V21_minus_V2"]["total"] == 55

# ---------------- Master & V2 / V2.1 alignment by message_id ----------------
mc_cols = [
    "message_id", "city_id", "city_name", "province", "in_289", "elig", "dup_ing", "geo_status",
    "year", "month", "post_date_eff", "has_eff_post", "reply_date_eff", "has_reply_date",
    "raw_post_date", "l1", "l2", "ctype", "has_v3_topic", "valid_text", "body_len", "reply_len",
    "title_len", "has_reply_body", "platform_key", "source_file_id", "source_city_name",
    "department", "dept_norm", "norm_body_h64", "orig_link",
]
mc = pq.read_table(IN / "master_compact.parquet", columns=mc_cols).to_pandas()
N = len(mc)
assert N == 4_582_548 and mc["message_id"].is_unique
mc_mid = mc["message_id"].to_numpy(dtype=object)
mc_pos_arr = np.arange(N, dtype=np.int64)

mc_cid = str_obj(mc["city_id"], "UNKNOWN")
mc_city_name_raw = str_obj(mc["city_name"], None)
in_289 = mc["in_289"].to_numpy(dtype=bool)
elig = mc["elig"].to_numpy(dtype=bool)
dup_ing = mc["dup_ing"].to_numpy(dtype=bool)
yr = mc["year"].to_numpy(dtype=np.int32)
mo = mc["month"].to_numpy(dtype=np.int32)
has_eff_post = mc["has_eff_post"].to_numpy(dtype=bool)
pde = str_obj(mc["post_date_eff"], None)
raw_pdate = str_obj(mc["raw_post_date"], None)
l1_arr = str_obj(mc["l1"], None)
l2_arr = str_obj(mc["l2"], None)
ctype_arr = str_obj(mc["ctype"], None)
plat_arr = str_obj(mc["platform_key"], "")
sfid_arr = str_obj(mc["source_file_id"], "")
scn_arr = str_obj(mc["source_city_name"], "")
body_len_arr = mc["body_len"].to_numpy(dtype=np.int32)
reply_len_arr = mc["reply_len"].to_numpy(dtype=np.int32)
has_reply_arr = mc["has_reply_body"].to_numpy(dtype=bool)
reply_date_eff_arr = str_obj(mc["reply_date_eff"], None)
has_reply_date_arr = mc["has_reply_date"].to_numpy(dtype=bool)
norm_bh_arr = mc["norm_body_h64"].to_numpy(dtype=np.int64)

assert (in_289 == np.isin(mc_cid, list(CITY289_ADS))).all(), "in_289 != city_id in official 289 set"
in_289_meta_mismatch = int((in_289 != np.isin(mc_cid, list(CITY289_ADS))).sum())
assert int(in_289.sum()) == 4_357_866
assert int((mc["city_id"] == "UNKNOWN").sum()) == 224_682
assert int((mc.loc[mc["city_id"].astype(str) == "UNKNOWN", "city_name"].notna()).sum()) == 0

# Valid date: post_date_eff non-null, calendar-valid ISO YYYY-MM-DD, and 2000<=year<=2026.
pde_u = sorted(set(x for x in pde if x is not None))
bad_pde_u = []
for s in pde_u:
    try:
        d = dt.date.fromisoformat(s)
        if d.isoformat() != s:
            bad_pde_u.append(s)
    except Exception:
        bad_pde_u.append(s)
bad_pde_set = set(bad_pde_u)
cal_ok = np.array([(x is not None and x not in bad_pde_set) for x in pde], dtype=bool)
valid_date = cal_ok & (yr >= 2000) & (yr <= 2026)
assert (has_eff_post == cal_ok).all(), "has_eff_post differs from calendar-valid post_date_eff"
assert int(valid_date.sum()) == int(has_eff_post.sum()) == 4_554_917
assert int(yr[valid_date].min()) == 2005 and int(yr[valid_date].max()) == 2026
assert int((elig & ~valid_date).sum()) == 27_631
assert int((~elig & valid_date).sum()) == 24_145 and int((elig & dup_ing).sum()) == 0
assert int(dup_ing.sum()) == 24_145 and int(elig.sum()) == 4_558_403
assert np.array_equal(yr[valid_date], np.array([int(s[:4]) for s in np.array(pde, dtype=object)[valid_date]]))
# Raw date vs effective year audit
rp_nonnull = np.array([x is not None for x in raw_pdate], dtype=bool)
rp4 = np.array([(x[:4] if x else "") for x in raw_pdate], dtype=object)
y4_eff = np.array([(s[:4] if s else "") for s in pde], dtype=object)
raw_eff_year_prefix_diff_all = int((rp4 != y4_eff).sum())
raw_eff_year_prefix_diff_where_raw_present = int(((rp4 != y4_eff) & rp_nonnull).sum())
invalid_raw_present = np.array([(not vd) and (x is not None) for vd, x in zip(valid_date, raw_pdate)], dtype=bool)
assert int(invalid_raw_present.sum()) == 85
raw_rej_vals = sorted(x for x in raw_pdate[invalid_raw_present])
assert raw_rej_vals[0] >= "2026-12-02"
raw_post_empty_total = int((~rp_nonnull).sum())

v2_t = pq.read_table(IN / "v2" / "v2_all_records_flags.parquet",
                     columns=["rid_idx", "message_id", "cluster_id", "is_rep", "city_id", "year", "elig", "in_289", "rule_code"]).to_pandas()
assert len(v2_t) == N and np.array_equal(v2_t["rid_idx"].to_numpy(), np.arange(N))
pos_v2_for_mc = pd.Index(v2_t["message_id"].values).get_indexer(mc_mid)
assert (pos_v2_for_mc >= 0).all()
rid_idx_mc = v2_t["rid_idx"].to_numpy(dtype=np.int64)[pos_v2_for_mc]
v2_is_rep = v2_t["is_rep"].to_numpy(dtype=bool)[pos_v2_for_mc]
v2_cluster_id = v2_t["cluster_id"].to_numpy(dtype=np.int64)[pos_v2_for_mc]
v2_cid_aligned = str_obj(v2_t["city_id"], "UNKNOWN")[pos_v2_for_mc]
assert np.array_equal(v2_cid_aligned, mc_cid)
assert np.array_equal(v2_t["year"].to_numpy()[pos_v2_for_mc], yr)
assert np.array_equal(v2_t["elig"].to_numpy()[pos_v2_for_mc], elig)
assert np.array_equal(v2_t["in_289"].to_numpy()[pos_v2_for_mc], in_289)
v2_rule_code = str_obj(v2_t["rule_code"], "")[pos_v2_for_mc]
del v2_t, v2_cid_aligned
gc.collect()

assert int(v2_is_rep.sum()) == 2_667_222
assert int((~v2_is_rep).sum()) == 1_915_326
v2_2026_in289_elig_rep = int(((yr == 2026) & in_289 & elig & v2_is_rep).sum())
assert v2_2026_in289_elig_rep == 129_223
v2_nonrep_rule_counts = {str(k): int(v) for k, v in pd.Series(v2_rule_code[~v2_is_rep]).value_counts().items()}
assert v2_nonrep_rule_counts.get("A3", 0) == 1_883_292
# Reproduce legacy positional/rid misalignment to document why old 27.18% / 18.79% appeared:
# legacy code built is_v2_rep indexed by rid_idx and then applied it to master-row-order in_289/year masks.
is_rep_by_rid = np.empty(N, dtype=bool)
is_rep_by_rid[rid_idx_mc] = v2_is_rep
v2_rep_wrong_master_pos = is_rep_by_rid  # master row position i used is_rep_by_rid[i] instead of v2_is_rep[i]
assert int(((yr == 2026) & in_289 & elig & v2_rep_wrong_master_pos).sum()) == 87_252

# Authoritative V2 nonrep -> rep mapping from v2_duplicate_mapping.parquet
dm_t = pq.read_table(IN / "v2" / "v2_duplicate_mapping.parquet",
                     columns=["dup_message_id", "dup_rid", "rep_rid", "cluster_id"]).to_pandas()
assert len(dm_t) == 1_915_326 and dm_t["dup_message_id"].is_unique
mid_to_mcpos = pd.Index(mc_mid)
dm_mc_pos = mid_to_mcpos.get_indexer(dm_t["dup_message_id"].to_numpy())
assert (dm_mc_pos >= 0).all() and (rid_idx_mc[dm_mc_pos] == dm_t["dup_rid"].to_numpy()).all()
assert (~v2_is_rep[dm_mc_pos]).all()
pos_mc_for_rid = np.empty(N, dtype=np.int64)
pos_mc_for_rid[rid_idx_mc] = mc_pos_arr
v2_rep_rid = rid_idx_mc.copy()
v2_rep_rid[dm_mc_pos] = dm_t["rep_rid"].to_numpy(dtype=np.int64)
dm_target_mcpos = pos_mc_for_rid[v2_rep_rid]
assert (v2_is_rep[dm_target_mcpos]).all()
assert np.array_equal(v2_cluster_id[dm_target_mcpos], v2_cluster_id)
mid_by_rid = np.empty(N, dtype=object)
mid_by_rid[rid_idx_mc] = mc_mid
v2_rep_mid = np.array([mid_by_rid[r] for r in v2_rep_rid], dtype=object)
del dm_t, dm_target_mcpos
gc.collect()

# V2.1 mapping
v21_t = pq.read_table(V21_DIR / "v2_1_representation_mapping.parquet",
                      columns=["rid_idx", "message_id", "v2_cluster_id", "v2_1_unit_id", "v2_is_rep", "v2_1_is_rep", "v2_1_action"]).to_pandas()
pos_v21_for_mc = pd.Index(v21_t["message_id"].values).get_indexer(mc_mid)
assert (pos_v21_for_mc >= 0).all()
assert np.array_equal(v21_t["rid_idx"].to_numpy()[pos_v21_for_mc], rid_idx_mc)
assert np.array_equal(v21_t["v2_is_rep"].to_numpy()[pos_v21_for_mc], v2_is_rep)
assert np.array_equal(v21_t["v2_cluster_id"].to_numpy()[pos_v21_for_mc], v2_cluster_id)
v2_1_is_rep = v21_t["v2_1_is_rep"].to_numpy(dtype=bool)[pos_v21_for_mc]
v2_1_unit_id = v21_t["v2_1_unit_id"].to_numpy(dtype=np.int64)[pos_v21_for_mc]
v2_1_action = str_obj(v21_t["v2_1_action"], "")[pos_v21_for_mc]
assert int(v2_1_is_rep.sum()) == 2_667_277 and len(np.unique(v2_1_unit_id)) == 2_667_277
u_rep_sum = pd.Series(v2_1_is_rep.astype(np.int8)).groupby(v2_1_unit_id).sum().to_numpy()
assert int(u_rep_sum.min()) == 1 and int(u_rep_sum.max()) == 1

n2r_t = pq.read_table(V21_DIR / "v2_1_nonrep_to_rep_mapping.parquet", columns=["message_id", "rid_idx", "v2_1_unit_id", "rep_rid"]).to_pandas()
pos_n2r_for_mc = pd.Index(n2r_t["message_id"].values).get_indexer(mc_mid)
assert (pos_n2r_for_mc >= 0).all()
v2_1_rep_rid = n2r_t["rep_rid"].to_numpy(dtype=np.int64)[pos_n2r_for_mc]
assert np.array_equal(n2r_t["v2_1_unit_id"].to_numpy()[pos_n2r_for_mc], v2_1_unit_id)
assert np.array_equal(v2_1_rep_rid[v2_1_is_rep], rid_idx_mc[v2_1_is_rep])
assert (v2_1_is_rep[pos_mc_for_rid[v2_1_rep_rid]]).all()
v2_1_rep_mid = np.array([mid_by_rid[r] for r in v2_1_rep_rid], dtype=object)
unit_by_rid = np.empty(N, dtype=np.int64)
unit_by_rid[rid_idx_mc] = v2_1_unit_id
assert (unit_by_rid[v2_1_rep_rid] == v2_1_unit_id).all(), "v2_1_rep_rid must point to rid_idx in same v2_1_unit_id"
v21_2026_in289_elig_rep = int(((yr == 2026) & in_289 & elig & v2_1_is_rep).sum())
assert v21_2026_in289_elig_rep == int(v21_res["rep_counts"]["V2_1"]["in_289_elig_2026"]) == 128_754
del v21_t, n2r_t
gc.collect()
log("V2 and V2.1 message_id alignment & hard gates passed")


# ---------------- Geo candidates aligned by message_id & 3-partition conservation ----------------
gext_cols = ["message_id", "orig_city_id", "assigned_city_id", "assigned_city_name", "assignment_rule",
             "is_geo_reassigned", "geo_ev_cat", "suggested_correct_city_ad", "suggested_correct_city_name"]
gext_raw = pq.read_table(GEO / "geo_extended_caliber_candidates.parquet", columns=gext_cols).to_pandas()
assert len(gext_raw) == 4_582_028 and gext_raw["message_id"].is_unique
gext_al = gext_raw.set_index("message_id").reindex(mc_mid)
g_assigned_cid = str_obj(gext_al["assigned_city_id"], None)
g_assignment_rule = str_obj(gext_al["assignment_rule"], None)
g_is_reassigned = np.array([bool(x) if x is not None and not (isinstance(x, float) and np.isnan(x)) else False for x in gext_al["is_geo_reassigned"].tolist()], dtype=bool)
g_geo_ev_cat = str_obj(gext_al["geo_ev_cat"], None)
g_sugg_ad = str_obj(gext_al["suggested_correct_city_ad"], None)
resid_mask = gext_al["assigned_city_id"].isna().to_numpy()
assert int(resid_mask.sum()) == 520

gres = pq.read_table(GEO / "geo_unassigned_residual_records.parquet", columns=["message_id"]).to_pandas()
assert set(gres["message_id"].tolist()) == set(mc_mid[resid_mask].tolist())
assert (mc_cid[resid_mask] == "UNKNOWN").all() and (~in_289[resid_mask]).all()

g289_raw = pq.read_table(GEO / "geo_289_caliber_candidates.parquet", columns=["message_id", "assigned_city_id", "orig_city_id"]).to_pandas()
assert len(g289_raw) == 4_357_982 and g289_raw["message_id"].is_unique
g289_mid_set = set(g289_raw["message_id"].tolist())
del g289_raw, gext_raw
gc.collect()

part_A_mask = np.array([(x is not None and x in CITY289_ADS) for x in g_assigned_cid], dtype=bool)
part_B_mask = np.array([(x is not None and x.startswith("EXT_")) for x in g_assigned_cid], dtype=bool)
part_C_mask = resid_mask
n_A, n_B, n_C = int(part_A_mask.sum()), int(part_B_mask.sum()), int(part_C_mask.sum())
assert (n_A, n_B, n_C) == (4_357_982, 224_046, 520) and n_A + n_B + n_C == N
assert len(set(mc_mid[part_A_mask].tolist())) == 4_357_982
assert set(mc_mid[part_A_mask].tolist()) == g289_mid_set  # C4 A-subset message_ids == geo_289 dataset message_ids
assert not (part_A_mask & part_B_mask).any() and not ((part_A_mask | part_B_mask) & part_C_mask).any()
ext_key_set = set(g_assigned_cid[part_B_mask].tolist())
assert len(ext_key_set) == 40 and ext_key_set == {f"EXT_{a}" for a in B_40_ADS}
# Non-UNKNOWN rows keep original master city_id in geo assignment
assert (g_assigned_cid[~resid_mask & in_289] == mc_cid[~resid_mask & in_289]).all()

c4_city_adcode = np.array([(x[4:] if x is not None and x.startswith("EXT_") else x) for x in g_assigned_cid], dtype=object)
c4_candidate_key = g_assigned_cid.copy()
in_ext329 = part_A_mask | part_B_mask
assert len(set(c4_city_adcode[in_ext329].tolist())) == 329

# A(4,357,982) vs original in_289 (4,357,866) difference = 116 UNKNOWN rows reassigned to 5 already-in-289 units
geo_289_reassigned_from_unknown_mask = in_ext329 & (~in_289) & part_A_mask
n_geo289_unknown_reassigned = int(geo_289_reassigned_from_unknown_mask.sum())
assert n_geo289_unknown_reassigned == 116 and int(in_289.sum()) + 116 == n_A
assert int((part_A_mask & in_289).sum()) == 4_357_866
geo45_in289_assigned_by_city = {}
for ad in sorted(set(c4_city_adcode[geo_289_reassigned_from_unknown_mask].tolist())):
    sub_m = geo_289_reassigned_from_unknown_mask & (c4_city_adcode == ad)
    geo45_in289_assigned_by_city[ad] = {
        "city_name": CITY289_NAME.get(ad, AD_TO_NAME337.get(ad)),
        "raw_unknown_rows_assigned": int(sub_m.sum()),
        "v2_rep_rows_assigned": int((sub_m & v2_is_rep).sum()),
    }
assert sum(v["raw_unknown_rows_assigned"] for v in geo45_in289_assigned_by_city.values()) == 116

# Exact UNKNOWN recoverable adcode per row (d04 rule on source_city_name; record_city_name all null in master)
record_city_name_nonnull = int(pq.read_table(IN / "master_compact.parquet", columns=["record_city_name"]).to_pandas()["record_city_name"].notna().sum())
assert record_city_name_nonnull == 0
unk_mask = mc_cid == "UNKNOWN"
assert int(unk_mask.sum()) == 224_682
unk_rec_ad = np.full(N, None, dtype=object)
scn_ser_unk = pd.Series(scn_arr[unk_mask])
mapped_unk = np.array([(None if (x is None or (isinstance(x, float) and np.isnan(x))) else str(x)) for x in scn_ser_unk.map(map_scn_to_ad).tolist()], dtype=object)
assert sum(1 for x in mapped_unk if x is not None) == 224_162
unk_rec_ad[unk_mask] = mapped_unk
unk_rec_counts = pd.Series([x for x in mapped_unk if x is not None]).value_counts().to_dict()
assert len(unk_rec_counts) == 45
for _, r in benefit.iterrows():
    ad = r["rec_ad"]
    assert int(unk_rec_counts.get(ad, 0)) == int(r["raw_unknown_rows_assigned"])
# Verify geo assigned matches our independent d04-rule recovery on all UNKNOWN rows
unk_idx = np.where(unk_mask)[0]
rec_notnull = np.array([unk_rec_ad[i] is not None for i in unk_idx], dtype=bool)
assert (rec_notnull == (~resid_mask[unk_idx])).all(), "geo residual mask != unmapped recoverable ad"
mapped_ad_for_unk = np.array([unk_rec_ad[i] for i in unk_idx], dtype=object)
expected_assigned_from_rec = []
for ad in mapped_ad_for_unk:
    if ad is None:
        expected_assigned_from_rec.append(None)
    elif ad in CITY289_ADS:
        expected_assigned_from_rec.append(p2r.get(ad, ad))
    else:
        expected_assigned_from_rec.append(f"EXT_{ad}")
actual_assigned_unk = [g_assigned_cid[i] for i in unk_idx]
assert sum(1 for a, b in zip(expected_assigned_from_rec, actual_assigned_unk) if a != b) == 0
log("geo A/B/C conservation, 45-unit mapping and 520 residual cross-checks passed")

# ---------------- Geo correction candidates (strong geofix rule) & reply-dept cross-check ----------------
corr_cols = ["message_id", "orig_city_id", "geo_ev_cat", "suggested_correct_city_ad", "suggested_target_reporting_city_id",
             "suggested_target_in_289", "quality_flag", "is_rep"]
corr_raw = pq.read_table(GEO / "geo_misassigned_city_correction_candidates.parquet", columns=corr_cols).to_pandas()
assert len(corr_raw) == 2_326 and corr_raw["message_id"].is_unique
corr_al = corr_raw.set_index("message_id").reindex(mc_mid)
corr_target_ad = str_obj(corr_al["suggested_correct_city_ad"], None)
corr_target_rcid = str_obj(corr_al["suggested_target_reporting_city_id"], None)
corr_qflag = str_obj(corr_al["quality_flag"], None)
corr_tin289 = np.array([bool(x) if x is not None and not (isinstance(x, float) and np.isnan(x)) else False for x in corr_al["suggested_target_in_289"].tolist()], dtype=bool)
corr_in_cand = np.array([x is not None for x in corr_qflag], dtype=bool)
assert int(corr_in_cand.sum()) == 2_326
assert (g_geo_ev_cat[corr_in_cand] == "明确属于其他城市").all()
assert int(corr_tin289.sum()) == 2_156
for x_t, x_r, tin in zip(corr_target_ad, corr_target_rcid, corr_tin289):
    if tin:
        assert x_t == x_r and x_r in CITY289_ADS

# Strong geofix rule: geo_ev_cat == confirmed-other AND target is official 289 (suggested_target_in_289==True).
# Both d04 quality_flag tiers carry the exact same geo_ev_cat tier (they differ only by V2 is_rep status);
# all non-289-target candidates (170 rows) and non-candidate multi-city/suspected/unverifiable rows stay OUT and are logged.
strong_geofix = corr_in_cand & corr_tin289 & np.array([(x is not None and x != c) for x, c in zip(corr_target_rcid, mc_cid)], dtype=bool)
assert int(strong_geofix.sum()) == 2_156
geofix_target_full = np.array([corr_target_rcid[i] if strong_geofix[i] else None for i in range(N)], dtype=object)
geofix_ad_for_c3 = np.array([geofix_target_full[i] if strong_geofix[i] else mc_cid[i] for i in range(N)], dtype=object)
assert set(geofix_ad_for_c3[strong_geofix].tolist()).issubset(CITY289_ADS)

geofix_qflag_counts_applied = {str(k): int(v) for k, v in pd.Series(corr_qflag[strong_geofix]).value_counts().items()}
geofix_applied_raw_total = int(strong_geofix.sum())
geofix_applied_v2rep_total = int((strong_geofix & v2_is_rep).sum())
geofix_applied_v21rep_total = int((strong_geofix & v2_1_is_rep).sum())
assert geofix_applied_v2rep_total == 1_114

non289_target_cand_mask = corr_in_cand & (~corr_tin289)
non289_target_ad_counts = {str(k): int(v) for k, v in pd.Series(corr_target_ad[non289_target_cand_mask]).value_counts().items()}
non289_target_by_name = [
    {"target_adcode": ad, "target_city_name": AD_TO_NAME337.get(ad, ad), "candidate_rows": n}
    for ad, n in sorted(non289_target_ad_counts.items(), key=lambda kv: -kv[1])
]
geo_ev_cat_counts_all_geoext = {str(k): int(v) for k, v in gext_al["geo_ev_cat"].value_counts(dropna=False).items()}

# Reply-dept unique-other-city rule (p10_geo_mix_in_dept_evidence.py exact logic: dept_norm or department, 289 full names)
canon_289_names = sorted([str(v) for v in CITY289_NAME.values() if v and str(v) != "UNKNOWN"], key=len, reverse=True)
assert len(canon_289_names) == 289
canon_name_pat = re.compile("|".join(re.escape(n) for n in canon_289_names))
canon_name_to_ad = {CITY289_NAME[c]: c for c in CITY289_ADS}
assert len(canon_name_to_ad) == 289
dn_obj = str_obj(mc["dept_norm"], "")
dep_obj = str_obj(mc["department"], "")
dtxt_eff = np.array([(dn_obj[i] if dn_obj[i] else dep_obj[i]).strip() for i in range(N)], dtype=object)
del dn_obj, dep_obj, mc

u_dtxt_in289, inv_dtxt_in289 = np.unique(dtxt_eff[in_289], return_inverse=True)
u_ads_tuple = []
for s in u_dtxt_in289:
    st = str(s)
    if not st:
        u_ads_tuple.append(())
    else:
        u_ads_tuple.append(tuple(sorted({canon_name_to_ad[m] for m in set(canon_name_pat.findall(st)) if m in canon_name_to_ad})))
del u_dtxt_in289, dtxt_eff
# compute full single-other-with-own-absent mask via unique-string lookup (no per-row regex)
reply_dept_single_target_ad = np.full(N, None, dtype=object)
in289_idx = np.where(in_289)[0]
for k, i in enumerate(in289_idx):
    mads = u_ads_tuple[inv_dtxt_in289[k]]
    if len(mads) == 1 and mads[0] != mc_cid[i]:
        reply_dept_single_target_ad[i] = mads[0]
del u_ads_tuple, inv_dtxt_in289

CZ_AD = next(ad for ad, nm in CITY289_NAME.items() if nm == "潮州市")
HZ_AD = next(ad for ad, nm in CITY289_NAME.items() if nm == "杭州市")
JY_AD = next(ad for ad, nm in CITY289_NAME.items() if nm == "揭阳市")
YF_AD = next(ad for ad, nm in CITY289_NAME.items() if nm == "云浮市")

cz_dept_mask = (mc_cid == CZ_AD) & np.array([x is not None for x in reply_dept_single_target_ad], dtype=bool)
cz_corr_mask = (mc_cid == CZ_AD) & corr_in_cand
cz_dept_mids = set(mc_mid[cz_dept_mask].tolist())
cz_corr_mids = set(mc_mid[cz_corr_mask].tolist())
cz_target_counts = collections.Counter(reply_dept_single_target_ad[cz_dept_mask].tolist())
cz_corr_target_counts = collections.Counter(corr_target_ad[cz_corr_mask].tolist())
cz_crosscheck = {
    "chaozhou_reply_dept_rule_rows": int(cz_dept_mask.sum()),
    "chaozhou_corr_candidate_rows": int(cz_corr_mask.sum()),
    "chaozhou_message_id_overlap": len(cz_dept_mids & cz_corr_mids),
    "chaozhou_identical_message_id_set": cz_dept_mids == cz_corr_mids,
    "chaozhou_reply_dept_targets_by_adcode": {str(k): int(v) for k, v in cz_target_counts.items()},
    "chaozhou_reply_dept_targets_named": {CITY289_NAME.get(k, str(k)): int(v) for k, v in cz_target_counts.items()},
    "chaozhou_corr_targets_named": {CITY289_NAME.get(k, AD_TO_NAME337.get(str(k), str(k))): int(v) for k, v in cz_corr_target_counts.items()},
    "chaozhou_targets_are_445200_jieyang_40_and_445300_yunfu_20": (
        cz_target_counts.get(JY_AD, 0) == 40 and cz_target_counts.get(YF_AD, 0) == 20
        and cz_corr_target_counts.get(JY_AD, 0) == 40 and cz_corr_target_counts.get(YF_AD, 0) == 20
    ),
}
assert cz_crosscheck["chaozhou_reply_dept_rule_rows"] == 60 and cz_crosscheck["chaozhou_corr_candidate_rows"] == 60
assert cz_crosscheck["chaozhou_message_id_overlap"] == 60 and cz_crosscheck["chaozhou_targets_are_445200_jieyang_40_and_445300_yunfu_20"]

hz_dept_mask = (mc_cid == HZ_AD) & np.array([x is not None for x in reply_dept_single_target_ad], dtype=bool)
hz_corr_mask = (mc_cid == HZ_AD) & corr_in_cand
hz_dept_mids = set(mc_mid[hz_dept_mask].tolist())
hz_corr_mids = set(mc_mid[hz_corr_mask].tolist())
hangzhou_crosscheck = {
    "hangzhou_reply_dept_rule_rows": int(hz_dept_mask.sum()),
    "hangzhou_corr_candidate_rows": int(hz_corr_mask.sum()),
    "hangzhou_reply_dept_overlap_with_corr": len(hz_dept_mids & hz_corr_mids),
    "hangzhou_reply_dept_is_subset_of_corr": hz_dept_mids.issubset(hz_corr_mids),
    "hangzhou_extra_corr_rows_beyond_reply_dept_rule": int(len(hz_corr_mids - hz_dept_mids)),
    "hangzhou_corr_share_pct_of_978615_identity": round(100.0 * int(hz_corr_mask.sum()) / int((mc_cid == HZ_AD).sum()), 4),
    "hangzhou_reply_dept_share_pct_of_978615_identity": round(100.0 * int(hz_dept_mask.sum()) / int((mc_cid == HZ_AD).sum()), 4),
    "rule_difference_note": "d04 corr uses department only + DEPT_PATTERNS (full names + short autonomous-zhou forms); reply-dept evidence script uses (dept_norm or department) + 289 full city names only. All 495 reply-dept rows are contained in the 561 corr rows; C3 applies the candidate file rule explicitly and never force-edits.",
}
assert hangzhou_crosscheck["hangzhou_reply_dept_rule_rows"] == 495 and hangzhou_crosscheck["hangzhou_corr_candidate_rows"] == 561
assert hangzhou_crosscheck["hangzhou_reply_dept_overlap_with_corr"] == 495

# Geofix target-city applied tables (computed later on base/universe too; save raw-level flows now)
gf_raw_rows = []
for tgt_ad in sorted(set(geofix_target_full[strong_geofix].tolist())):
    m_t = strong_geofix & (geofix_target_full == tgt_ad)
    src_ads = collections.Counter(mc_cid[m_t].tolist())
    gf_raw_rows.append({
        "target_adcode": tgt_ad,
        "target_city_name": CITY289_NAME.get(tgt_ad, tgt_ad),
        "applied_raw_identity_rows": int(m_t.sum()),
        "applied_v2_rep_rows": int((m_t & v2_is_rep).sum()),
        "applied_v2_1_rep_rows": int((m_t & v2_1_is_rep).sum()),
        "applied_stats_elig_v2_rep_rows": int((m_t & v2_is_rep & elig).sum()),
        "source_cities_n": len(src_ads),
        "top_source_cities": "; ".join(f"{CITY289_NAME.get(a, a)}({c})" for a, c in src_ads.most_common(8)),
    })
gf_target_df = pd.DataFrame(gf_raw_rows).sort_values("applied_raw_identity_rows", ascending=False).reset_index(drop=True)
assert int(gf_target_df["applied_raw_identity_rows"].sum()) == 2_156

gf_flow_df = pd.DataFrame({
    "src_adcode": mc_cid[strong_geofix], "target_adcode": geofix_target_full[strong_geofix],
    "_v2": v2_is_rep[strong_geofix].astype(np.int64), "_v21": v2_1_is_rep[strong_geofix].astype(np.int64),
}).groupby(["src_adcode", "target_adcode"], sort=False).agg(raw_rows=("_v2", "size"), v2_rep_rows=("_v2", "sum"), v2_1_rep_rows=("_v21", "sum")).reset_index()
gf_flow_df["src_city_name"] = [CITY289_NAME.get(a, a) for a in gf_flow_df["src_adcode"]]
gf_flow_df["target_city_name"] = [CITY289_NAME.get(a, a) for a in gf_flow_df["target_adcode"]]
gf_flow_df = gf_flow_df.sort_values("v2_rep_rows", ascending=False).reset_index(drop=True)
log(f"geofix candidates checked: applied raw={geofix_applied_raw_total} v2rep={geofix_applied_v2rep_total} v21rep={geofix_applied_v21rep_total}; CZ overlap 60/60")

# ---------------- Full identity <-> representative mapping parquet (4,582,548 rows) ----------------
assigned_part_label = np.array([
    "A_OFFICIAL_289_GEO" if part_A_mask[i] else ("B_EXTENDED_40_NON289" if part_B_mask[i] else "C_RESIDUAL_UNASSIGNED_520")
    for i in range(N)
], dtype=object)

map_schema = pa.schema([
    ("message_id", pa.string()), ("rid_idx", pa.int64()), ("mc_row_pos", pa.int64()),
    ("orig_city_id", pa.string()), ("assigned_city_id_289_or_ext", pa.string()),
    ("candidate_city_key", pa.string()), ("official_adcode_ext_or_289", pa.string()),
    ("assigned_partition", pa.string()), ("geo_correction_applied_adcode", pa.string()),
    ("stats_eligible", pa.bool_()), ("valid_date", pa.bool_()),
    ("effective_year", pa.int32()), ("effective_month", pa.int32()), ("post_date_eff", pa.string()),
    ("v2_is_rep", pa.bool_()), ("v2_rep_rid", pa.int64()), ("v2_rep_message_id", pa.string()),
    ("v2_1_is_rep", pa.bool_()), ("v2_1_rep_rid", pa.int64()), ("v2_1_rep_message_id", pa.string()),
    ("v2_cluster_id", pa.int64()), ("v2_1_unit_id", pa.int64()),
    ("in_289", pa.bool_()), ("in_official_289", pa.bool_()), ("in_ext329", pa.bool_()),
    ("label_version", pa.string()),
    ("assignment_rule", pa.string()), ("is_geo_reassigned", pa.bool_()),
    ("geo_candidate_target_adcode", pa.string()), ("geo_quality_flag", pa.string()), ("geo_ev_cat", pa.string()),
    ("l1", pa.string()), ("l2", pa.string()), ("ctype", pa.string()),
    ("has_reply_body", pa.bool_()), ("reply_len", pa.int32()), ("body_len", pa.int32()),
    ("reply_date_eff", pa.string()), ("has_reply_date", pa.bool_()),
    ("source_file_id", pa.string()), ("platform_key", pa.string()),
    ("norm_body_h64", pa.int64()),
])

map_dict_unsorted = {
    "message_id": mc_mid, "rid_idx": rid_idx_mc, "mc_row_pos": mc_pos_arr,
    "orig_city_id": mc_cid, "assigned_city_id_289_or_ext": g_assigned_cid,
    "candidate_city_key": c4_candidate_key, "official_adcode_ext_or_289": c4_city_adcode,
    "assigned_partition": assigned_part_label, "geo_correction_applied_adcode": geofix_target_full,
    "stats_eligible": elig, "valid_date": valid_date,
    "effective_year": yr, "effective_month": mo, "post_date_eff": pde,
    "v2_is_rep": v2_is_rep, "v2_rep_rid": v2_rep_rid, "v2_rep_message_id": v2_rep_mid,
    "v2_1_is_rep": v2_1_is_rep, "v2_1_rep_rid": v2_1_rep_rid, "v2_1_rep_message_id": v2_1_rep_mid,
    "v2_cluster_id": v2_cluster_id, "v2_1_unit_id": v2_1_unit_id,
    "in_289": in_289, "in_official_289": in_289, "in_ext329": in_ext329,
    "label_version": np.array([LABEL_VERSION] * N, dtype=object),
    "assignment_rule": np.array([x if x is not None else "UNASSIGNED_RESIDUAL_UNKNOWN" for x in g_assignment_rule], dtype=object),
    "is_geo_reassigned": g_is_reassigned,
    "geo_candidate_target_adcode": corr_target_ad, "geo_quality_flag": corr_qflag, "geo_ev_cat": g_geo_ev_cat,
    "l1": l1_arr, "l2": l2_arr, "ctype": ctype_arr,
    "has_reply_body": has_reply_arr, "reply_len": reply_len_arr, "body_len": body_len_arr,
    "reply_date_eff": reply_date_eff_arr, "has_reply_date": has_reply_date_arr,
    "source_file_id": sfid_arr, "platform_key": plat_arr,
    "norm_body_h64": norm_bh_arr,
}
sort_by_rid = np.argsort(rid_idx_mc, kind="mergesort")
assert np.array_equal(rid_idx_mc[sort_by_rid], np.arange(N))
map_dict_sorted = {k: v[sort_by_rid] for k, v in map_dict_unsorted.items()}
map_pq_path = OUT / "identity_to_rep_mapping_all.parquet"
assert set(map_dict_sorted.keys()) == set(map_schema.names), "mapping dict/schema key mismatch"
pq.write_table(pa.Table.from_pydict(map_dict_sorted, schema=map_schema), map_pq_path, compression="zstd", compression_level=6)
del map_dict_sorted, map_dict_unsorted
gc.collect()

# Read-back verification of mapping parquet
map_rb_cols = pq.read_table(map_pq_path, columns=["message_id", "rid_idx", "orig_city_id", "stats_eligible", "v2_is_rep", "v2_1_is_rep", "v2_1_unit_id"]).to_pandas()
assert len(map_rb_cols) == N and np.array_equal(map_rb_cols["rid_idx"].to_numpy(), np.arange(N))
assert set(map_rb_cols["message_id"].tolist()) == set(mc_mid.tolist())
assert int(map_rb_cols["v2_is_rep"].sum()) == 2_667_222 and int(map_rb_cols["v2_1_is_rep"].sum()) == 2_667_277
map_pos_check = pd.Index(map_rb_cols["message_id"].tolist()).get_indexer(mc_mid)
assert (map_pos_check >= 0).all()  # every master message_id found exactly once
del map_rb_cols
gc.collect()

# ---------------- Unified schema for all 4 base tables ----------------
BASE_SCHEMA = pa.schema([
    ("dataset_id", pa.string()), ("city_adcode", pa.string()), ("candidate_city_key", pa.string()),
    ("in_official_289", pa.bool_()), ("in_ext329", pa.bool_()),
    ("message_id", pa.string()), ("rid_idx", pa.int64()), ("mc_row_pos", pa.int64()),
    ("city_id", pa.string()), ("orig_city_id", pa.string()), ("city_id_geofix", pa.string()),
    ("post_date_eff", pa.string()), ("year", pa.int32()), ("month", pa.int32()),
    ("valid_date", pa.bool_()), ("stats_elig", pa.bool_()), ("v2_is_rep", pa.bool_()), ("v2_1_is_rep", pa.bool_()),
    ("v2_cluster_id", pa.int64()), ("v2_1_unit_id", pa.int64()), ("v2_rep_rid", pa.int64()), ("v2_1_rep_rid", pa.int64()),
    ("l1", pa.string()), ("l2", pa.string()), ("l1_name", pa.string()), ("l2_name", pa.string()),
    ("platform_key", pa.string()), ("source_file_id", pa.string()),
    ("has_reply_body", pa.bool_()), ("body_len", pa.int32()), ("reply_len", pa.int32()),
    ("assignment_rule", pa.string()), ("is_geo_reassigned", pa.bool_()),
    ("geo_correction_applied_adcode", pa.string()), ("geo_candidate_target_adcode", pa.string()), ("geo_quality_flag", pa.string()),
    ("ctype", pa.string()),
])

l1_name_arr = np.array([L1_MAP.get(x) if x is not None else None for x in l1_arr], dtype=object)
l2_name_arr = np.array([L2_MAP.get(x) if x is not None else None for x in l2_arr], dtype=object)
assert set(x for x in l1_arr if x is not None).issubset(set(L1_MAP.keys()))
assert set(x for x in l2_arr if x is not None).issubset(set(L2_MAP.keys()))
in_ext329_full = in_ext329

base_file_meta = {}
base_stats_inputs = {}  # lightweight DataFrames for statistics

base_specs = [
    ("C1_RAW_289", np.where(in_289)[0], "orig289_master_city_id", False),
    ("C2_DEDUP_289", np.where(in_289 & (v2_is_rep | v2_1_is_rep))[0], "orig289_master_city_id_union_of_V2_and_V2.1_rep_flags", False),
    ("C3_DEDUP_GEOFIX_289", np.where(in_289 & (v2_is_rep | v2_1_is_rep))[0], "geofix_official289_adcode_union_of_V2_and_V2.1_rep_flags", True),
    ("C4_EXT329", np.where(in_ext329_full)[0], "geo_assigned_adcode_289_plus_EXT_40", False),
]

for ds_id, pos0, rule_label, is_geofix_ds in base_specs:
    srt = pos0[np.argsort(rid_idx_mc[pos0], kind="mergesort")]
    n_b = len(srt)
    if ds_id in ("C1_RAW_289", "C2_DEDUP_289"):
        cad = mc_cid[srt]
        ckey = mc_cid[srt]
        cgeofix = mc_cid[srt]
        i289_col = in_289[srt]
        applied_col = np.full(n_b, None, dtype=object)
    elif ds_id == "C3_DEDUP_GEOFIX_289":
        cad = geofix_ad_for_c3[srt]
        ckey = geofix_ad_for_c3[srt]
        cgeofix = geofix_ad_for_c3[srt]
        i289_col = np.array([x in CITY289_ADS for x in cad], dtype=bool)
        applied_col = geofix_target_full[srt]
    else:  # C4_EXT329
        cad = c4_city_adcode[srt]
        ckey = c4_candidate_key[srt]
        cgeofix = c4_city_adcode[srt]
        i289_col = part_A_mask[srt]
        applied_col = np.full(n_b, None, dtype=object)
    assert set(cad.tolist()).issubset(CITY289_ADS if ds_id != "C4_EXT329" else (CITY289_ADS | B_40_ADS))
    # Rollback/original preservation: raw city_id == orig_city_id == master original city_id for every base row
    raw_cid_s = mc_cid[srt]
    assert np.array_equal(raw_cid_s, mc_cid[srt])
    d_out = {
        "dataset_id": np.array([ds_id] * n_b, dtype=object),
        "city_adcode": np.asarray(cad, dtype=object), "candidate_city_key": np.asarray(ckey, dtype=object),
        "in_official_289": np.asarray(i289_col, dtype=bool), "in_ext329": in_ext329_full[srt],
        "message_id": mc_mid[srt], "rid_idx": rid_idx_mc[srt], "mc_row_pos": mc_pos_arr[srt],
        "city_id": raw_cid_s, "orig_city_id": raw_cid_s, "city_id_geofix": np.asarray(cgeofix, dtype=object),
        "post_date_eff": pde[srt], "year": yr[srt].astype(np.int32), "month": mo[srt].astype(np.int32),
        "valid_date": valid_date[srt], "stats_elig": elig[srt], "v2_is_rep": v2_is_rep[srt], "v2_1_is_rep": v2_1_is_rep[srt],
        "v2_cluster_id": v2_cluster_id[srt], "v2_1_unit_id": v2_1_unit_id[srt],
        "v2_rep_rid": v2_rep_rid[srt], "v2_1_rep_rid": v2_1_rep_rid[srt],
        "l1": l1_arr[srt], "l2": l2_arr[srt], "l1_name": l1_name_arr[srt], "l2_name": l2_name_arr[srt],
        "platform_key": plat_arr[srt], "source_file_id": sfid_arr[srt],
        "has_reply_body": has_reply_arr[srt], "body_len": body_len_arr[srt], "reply_len": reply_len_arr[srt],
        "assignment_rule": np.array([x if x is not None else "ORIGINAL_CITY_MAPPING" for x in g_assignment_rule[srt].tolist()], dtype=object),
        "is_geo_reassigned": g_is_reassigned[srt],
        "geo_correction_applied_adcode": np.asarray(applied_col, dtype=object),
        "geo_candidate_target_adcode": corr_target_ad[srt], "geo_quality_flag": corr_qflag[srt],
        "ctype": ctype_arr[srt],
    }
    pq_path = OUT / f"base_{ds_id}.parquet"
    assert set(d_out.keys()) == set(BASE_SCHEMA.names), f"base dict/schema key mismatch {ds_id}"
    pq.write_table(pa.Table.from_pydict(d_out, schema=BASE_SCHEMA), pq_path, compression="zstd", compression_level=6)
    # Verify read-back row count, schema, raw city_id untouched, and V2/V2.1 sums
    sch_rb = pq.read_schema(pq_path)
    assert sch_rb.equals(BASE_SCHEMA, check_metadata=False)
    pf_rb = pq.ParquetFile(pq_path)
    assert pf_rb.metadata.num_rows == n_b
    rb_small = pq.read_table(pq_path, columns=["message_id", "city_id", "orig_city_id", "city_adcode", "v2_is_rep", "v2_1_is_rep"]).to_pandas()
    assert len(rb_small) == n_b and rb_small["message_id"].is_unique
    # map back to master to verify untouched city_id
    mpos_rb = pd.Index(mc_mid).get_indexer(rb_small["message_id"].to_numpy())
    assert (mpos_rb >= 0).all() and (rb_small["city_id"].to_numpy() == mc_cid[mpos_rb]).all()
    del rb_small
    gc.collect()

    # Lightweight stats frame from base dict
    bdf = pd.DataFrame({
        "city_adcode": d_out["city_adcode"], "candidate_city_key": d_out["candidate_city_key"],
        "in_official_289": d_out["in_official_289"], "year": d_out["year"], "month": d_out["month"],
        "valid_date": d_out["valid_date"], "stats_elig": d_out["stats_elig"],
        "v2_is_rep": d_out["v2_is_rep"], "v2_1_is_rep": d_out["v2_1_is_rep"],
        "l1": d_out["l1"], "l2": d_out["l2"], "platform_key": d_out["platform_key"],
        "source_file_id": d_out["source_file_id"], "has_reply_body": d_out["has_reply_body"],
        "body_len": d_out["body_len"], "reply_len": d_out["reply_len"],
    })
    assert int(bdf["v2_is_rep"].sum()) == int(d_out["v2_is_rep"].sum())
    v2_rep_rows_n = int(bdf["v2_is_rep"].sum())
    v2_1_rep_rows_n = int(bdf["v2_1_is_rep"].sum())
    if ds_id == "C2_DEDUP_289":
        assert v2_rep_rows_n == int((in_289 & v2_is_rep).sum()) == 2_476_910
    if ds_id == "C3_DEDUP_GEOFIX_289":
        assert v2_rep_rows_n == int((in_289 & v2_is_rep).sum())
    if ds_id == "C4_EXT329":
        assert len(set(bdf["city_adcode"].unique().tolist())) == 329
    base_stats_inputs[ds_id] = bdf
    pde_b_vals = [x for x in d_out["post_date_eff"] if x is not None]
    base_file_meta[ds_id] = {
        "path": str(pq_path), "file_name": pq_path.name, "rows": n_b,
        "min_post_date_eff_on_base": (min(pde_b_vals) if pde_b_vals else None),
        "max_post_date_eff_on_base": (max(pde_b_vals) if pde_b_vals else None),
        "valid_date_rows_on_base": int(bdf["valid_date"].sum()),
        "v2_is_rep_sum_on_base_rows": v2_rep_rows_n, "v2_1_is_rep_sum_on_base_rows": v2_1_rep_rows_n,
        "stats_elig_sum_on_base_rows": int(bdf["stats_elig"].sum()),
        "raw_city_id_preserved_100pct": True, "schema_equals_unified": True,
        "base_row_selection_rule": rule_label,
        "distinct_city_adcode_count": int(bdf["city_adcode"].nunique()),
        "city_adcode_source": "master_compact.city_id" if ds_id in ("C1_RAW_289", "C2_DEDUP_289") else ("city_id_geofix (post strong geofix)" if ds_id == "C3_DEDUP_GEOFIX_289" else "geo assigned_city_id (EXT_<ad> normalized to official 6-digit rec_ad)"),
        "size_bytes": pq_path.stat().st_size, "sha256": sha256_file(pq_path),
    }
    del d_out
    gc.collect()
    log(f"wrote {ds_id} base rows={n_b} v2rep={v2_rep_rows_n} v21rep={v2_1_rep_rows_n}")

# Verify C4 V2 rep total & 2026 against geo_candidates_v2_summary published values
geo_sum_ref = json.load(open(GEO / "geo_candidates_v2_summary.json", encoding="utf-8")) if (GEO / "geo_candidates_v2_summary.json").is_file() else None
c4_v2rep_2026 = int((base_stats_inputs["C4_EXT329"]["year"].to_numpy() == 2026).dot(base_stats_inputs["C4_EXT329"]["v2_is_rep"].to_numpy(dtype=np.int64)))
assert c4_v2rep_2026 == 132_928
assert base_file_meta["C4_EXT329"]["v2_is_rep_sum_on_base_rows"] == 2_666_702
assert base_file_meta["C1_RAW_289"]["v2_is_rep_sum_on_base_rows"] == base_file_meta["C2_DEDUP_289"]["v2_is_rep_sum_on_base_rows"] == int((in_289 & v2_is_rep).sum())

mapping_file_meta = {
    "path": str(map_pq_path), "file_name": map_pq_path.name, "rows": N,
    "size_bytes": map_pq_path.stat().st_size, "sha256": sha256_file(map_pq_path),
    "distinct_message_id_count": N, "message_id_match_pct_with_master": 100.0,
    "rid_idx_is_0_to_N_minus_1_sorted": True,
}
c4_v2rep_2026_full = int(((part_A_mask | part_B_mask) & (yr == 2026) & v2_is_rep).sum())
assert c4_v2rep_2026_full == 132_928
base_file_meta["C4_EXT329"]["v2_rep_2026_rows"] = c4_v2rep_2026_full
base_file_meta["C1_RAW_289"]["v2_rep_2026_rows"] = int((in_289 & (yr == 2026) & v2_is_rep).sum())
base_file_meta["C2_DEDUP_289"]["v2_rep_2026_rows"] = base_file_meta["C1_RAW_289"]["v2_rep_2026_rows"]
base_file_meta["C3_DEDUP_GEOFIX_289"]["v2_rep_2026_rows"] = base_file_meta["C2_DEDUP_289"]["v2_rep_2026_rows"]
log("all 4 base parquets and full identity mapping parquet written & verified")


# ---------------- Unified derived statistics for C1..C4 ----------------
assert (mo[yr == -1] == 0).all(), "expected month==0 for year==-1 effective date"
assert ((mo[yr > 0] >= 1) & (mo[yr > 0] <= 12)).all()

CITY_AD_TO_NAME_DISPLAY = {ad: CITY289_NAME.get(ad, AD_TO_NAME337.get(ad, ad)) for ad in (CITY289_ADS | set(AD_TO_NAME337.keys()))}


def expected_cities_for(ds):
    if ds == "C4_EXT329":
        return sorted(CITY289_ADS | B_40_ADS)
    return sorted(CITY289_ADS)


def make_u_frame(cad_arr, mask):
    idx = np.where(mask)[0]
    return pd.DataFrame({
        "city_adcode": np.asarray(cad_arr[idx], dtype=object),
        "year": yr[idx].astype(np.int32), "month": mo[idx].astype(np.int32),
        "valid_date": valid_date[idx], "stats_elig": elig[idx],
    })


# Pre-dedup city-assignment universes U (explicit formulas in dictionary):
# C1: in_289 rows grouped by master city_id; C2: identical in_289 universe grouped by master city_id;
# C3: in_289 raw rows with strong geofix applied (city_id_geofix) grouped by geofixed adcode;
# C4: geo extended assigned A+B rows grouped by geo assigned adcode (base rows themselves).
U_in289_df = make_u_frame(mc_cid, in_289)
U_c3_geofix_raw_df = make_u_frame(geofix_ad_for_c3, in_289)

base_universe_total_meta = {
    "C1_RAW_289": {"raw_universe_rule": "master_compact.in_289==True (original master city_id in official 289; 4,357,866 rows)", "universe_rows": int(len(U_in289_df))},
    "C2_DEDUP_289": {"raw_universe_rule": "pre-dedup city universe identical to C1: master_compact.in_289==True grouped by master city_id (raw_identity/valid_year/stats_elig columns); base_table_rows = union of V2/V2.1 rep flags on that universe, rep metrics computed on base with explicit v2_is_rep / v2_1_is_rep filter", "universe_rows": int(len(U_in289_df))},
    "C3_DEDUP_GEOFIX_289": {"raw_universe_rule": "pre-dedup raw in_289 rows after strong geofix target-in-289 applied to city_id_geofix (same total 4,357,866 rows, city attribution changed for 2,156 raw rows); rep metrics computed on C3 base rows grouped by city_adcode (=city_id_geofix)", "universe_rows": int(len(U_c3_geofix_raw_df))},
    "C4_EXT329": {"raw_universe_rule": "geo extended assigned A+B rows (4,582,028 rows across 329 units: 289 official incl. 116 UNKNOWN->289 reassignments + 40 non-289 EXT 224,046 rows); 520 residual unassigned rows excluded from city tables and reported separately", "universe_rows": int(n_A + n_B)},
}


def build_agg7_frames(bdf, udf, u_is_base, expected_cities):
    def base_metric_frame(df):
        v2 = df["v2_is_rep"].to_numpy(dtype=np.int64)
        v21 = df["v2_1_is_rep"].to_numpy(dtype=np.int64)
        el = df["stats_elig"].to_numpy(dtype=np.int64)
        t = pd.DataFrame({
            "city_adcode": df["city_adcode"].to_numpy(), "year": df["year"].to_numpy(), "month": df["month"].to_numpy(),
            "raw_identity": np.ones(len(df), dtype=np.int64),
            "valid_year": df["valid_date"].to_numpy(dtype=np.int64),
            "stats_elig": el, "v2_rep": v2, "v2_1_rep": v21,
            "v2_rep_stats_elig": (v2 * el).astype(np.int64),
            "v2_1_rep_stats_elig": (v21 * el).astype(np.int64),
        })
        return t.groupby(["city_adcode", "year", "month"], sort=True)[METRICS].sum()

    b_m = base_metric_frame(bdf)
    if u_is_base:
        monthly_city = b_m.reset_index()
    else:
        u_t = pd.DataFrame({
            "city_adcode": udf["city_adcode"].to_numpy(), "year": udf["year"].to_numpy(), "month": udf["month"].to_numpy(),
            "raw_identity": np.ones(len(udf), dtype=np.int64),
            "valid_year": udf["valid_date"].to_numpy(dtype=np.int64),
            "stats_elig": udf["stats_elig"].to_numpy(dtype=np.int64),
        })
        u_m = u_t.groupby(["city_adcode", "year", "month"], sort=True)[["raw_identity", "valid_year", "stats_elig"]].sum()
        b_rep_m = b_m[["v2_rep", "v2_1_rep", "v2_rep_stats_elig", "v2_1_rep_stats_elig"]]
        j = u_m.join(b_rep_m, how="outer").fillna(0).astype(np.int64).reset_index()
        j = j.sort_values(["city_adcode", "year", "month"]).reset_index(drop=True)
        monthly_city = j

    # Independent annual computation directly from source frames (not from monthly) for genuine cross-check
    def annual_direct():
        v2 = bdf["v2_is_rep"].to_numpy(dtype=np.int64)
        v21 = bdf["v2_1_is_rep"].to_numpy(dtype=np.int64)
        el_b = bdf["stats_elig"].to_numpy(dtype=np.int64)
        tb = pd.DataFrame({
            "city_adcode": bdf["city_adcode"].to_numpy(), "year": bdf["year"].to_numpy(),
            "raw_identity": np.ones(len(bdf), dtype=np.int64),
            "valid_year": bdf["valid_date"].to_numpy(dtype=np.int64), "stats_elig": el_b,
            "v2_rep": v2, "v2_1_rep": v21, "v2_rep_stats_elig": (v2 * el_b).astype(np.int64), "v2_1_rep_stats_elig": (v21 * el_b).astype(np.int64),
        })
        ab = tb.groupby(["city_adcode", "year"], sort=True).sum()
        if u_is_base:
            return ab[METRICS].reset_index()
        tu = pd.DataFrame({
            "city_adcode": udf["city_adcode"].to_numpy(), "year": udf["year"].to_numpy(),
            "raw_identity": np.ones(len(udf), dtype=np.int64),
            "valid_year": udf["valid_date"].to_numpy(dtype=np.int64), "stats_elig": udf["stats_elig"].to_numpy(dtype=np.int64),
        }).groupby(["city_adcode", "year"], sort=True).sum()
        ab_u = ab[["v2_rep", "v2_1_rep", "v2_rep_stats_elig", "v2_1_rep_stats_elig"]]
        j = tu.join(ab_u, how="outer").fillna(0).astype(np.int64).reset_index()
        return j

    annual_city_direct = annual_direct()
    m_sum = monthly_city.groupby(["city_adcode", "year"], sort=True)[METRICS].sum().reset_index()
    chk = annual_city_direct.merge(m_sum, on=["city_adcode", "year"], how="outer", suffixes=("_a", "_m"), indicator=True)
    assert (chk["_merge"] == "both").all(), f"annual/monthly key mismatch in C dataset"
    monthly_eq_annual = True
    for col in METRICS:
        if not (chk[f"{col}_a"].to_numpy(dtype=np.int64) == chk[f"{col}_m"].to_numpy(dtype=np.int64)).all():
            monthly_eq_annual = False
    assert monthly_eq_annual, "monthly sums != annual sums"

    # National direct annual vs national monthly sum check
    nat_ann_direct = annual_city_direct.groupby("year", sort=True)[METRICS].sum().reset_index()
    nat_mon = monthly_city.groupby(["year", "month"], sort=True)[METRICS].sum().reset_index()
    nat_mon_sum = nat_mon.groupby("year", sort=True)[METRICS].sum().reset_index()
    nchk = nat_ann_direct.merge(nat_mon_sum, on="year", how="outer", suffixes=("_a", "_m"), indicator=True)
    assert (nchk["_merge"] == "both").all()
    for col in METRICS:
        assert (nchk[f"{col}_a"].to_numpy(dtype=np.int64) == nchk[f"{col}_m"].to_numpy(dtype=np.int64)).all()
    # City-sum == national-sum check on every year and metric
    csum = annual_city_direct.groupby("year", sort=True)[METRICS].sum().reset_index()
    cs_chk = nat_ann_direct.merge(csum, on="year", suffixes=("_nat", "_cs"))
    for col in METRICS:
        assert (cs_chk[f"{col}_nat"] == cs_chk[f"{col}_cs"]).all()

    # Plausibility inequalities per city-year
    a = annual_city_direct
    assert (a["valid_year"] <= a["raw_identity"]).all()
    assert (a["stats_elig"] <= a["raw_identity"]).all()
    assert (a["v2_rep_stats_elig"] <= a["v2_rep"]).all()
    assert (a["v2_1_rep_stats_elig"] <= a["v2_1_rep"]).all()
    assert (a["v2_rep"] <= a["raw_identity"]).all(), "v2_rep exceeds raw universe"
    assert (a["v2_1_rep"] <= a["raw_identity"]).all(), "v2_1_rep exceeds raw universe"

    # City summary reindexed to expected cities (zeros preserved explicitly)
    csum_all = a.groupby("city_adcode", sort=True)[METRICS].sum().reindex(expected_cities).fillna(0).astype(np.int64)
    cs_df = csum_all.reset_index()
    cs_df["city_name"] = [CITY_AD_TO_NAME_DISPLAY.get(ad, ad) for ad in cs_df["city_adcode"]]
    cs_df["in_official_289"] = [ad in CITY289_ADS for ad in cs_df["city_adcode"]]
    cs_df["in_ext329"] = [(ad in CITY289_ADS) or (ad in B_40_ADS) for ad in cs_df["city_adcode"]]
    key_to_ckey = bdf.groupby("city_adcode")["candidate_city_key"].first().to_dict()
    cs_df["candidate_city_key"] = [key_to_ckey.get(ad, ad) for ad in cs_df["city_adcode"]]
    cs_df["invalid_or_missing_date_rows"] = cs_df["raw_identity"] - cs_df["valid_year"]
    b_counts = bdf.groupby("city_adcode", sort=True).size().reindex(expected_cities).fillna(0).astype(np.int64)
    cs_df["base_table_rows"] = b_counts.to_numpy()
    cs_df = cs_df.rename(columns={
        "raw_identity": "raw_identity_rows", "valid_year": "valid_date_rows", "stats_elig": "stats_eligible_rows",
        "v2_rep": "v2_rep_rows", "v2_1_rep": "v2_1_rep_rows",
        "v2_rep_stats_elig": "v2_rep_stats_elig_rows", "v2_1_rep_stats_elig": "v2_1_rep_stats_elig_rows",
    })
    cs_df["v2_rep_share_of_raw_identity_pct"] = np.where(cs_df["raw_identity_rows"] > 0, 100.0 * cs_df["v2_rep_rows"] / cs_df["raw_identity_rows"].replace(0, np.nan), np.nan)
    cs_df["v2_1_rep_share_of_raw_identity_pct"] = np.where(cs_df["raw_identity_rows"] > 0, 100.0 * cs_df["v2_1_rep_rows"] / cs_df["raw_identity_rows"].replace(0, np.nan), np.nan)
    return monthly_city, nat_mon, a, nat_ann_direct, cs_df, monthly_eq_annual


all_annual_city, all_monthly_city, all_annual_nat, all_monthly_nat, all_city_summary = [], [], [], [], []
monthly_annual_check_by_ds = {}
ds_city_frames = {}
ds_national_annual_frames = {}

for ds in DS_ORDER:
    bdf = base_stats_inputs[ds]
    if ds in ("C1_RAW_289",):
        udf, u_is_base, exp_c = U_in289_df, True, expected_cities_for(ds)
        # C1 base is exactly U_in289 (same order? C1 sorted by rid so udf in master order -> align by constructing base directly)
        u_is_base = True
    elif ds == "C2_DEDUP_289":
        udf, u_is_base, exp_c = U_in289_df, False, expected_cities_for(ds)
    elif ds == "C3_DEDUP_GEOFIX_289":
        udf, u_is_base, exp_c = U_c3_geofix_raw_df, False, expected_cities_for(ds)
    else:
        udf, u_is_base, exp_c = bdf, True, expected_cities_for(ds)

    m_c, n_m, a_c, a_n, cs_df, m_eq = build_agg7_frames(bdf, udf, u_is_base, exp_c)
    ds_short = DS_SHORT[ds]
    m_c_out = m_c.rename(columns={"year": "year", "month": "month"}).copy()
    m_c_out.insert(0, "ds", ds_short)
    n_m_out = n_m.copy()
    n_m_out.insert(0, "ds", ds_short)
    a_c_out = a_c.copy()
    a_c_out.insert(0, "ds", ds_short)
    a_c_out["is_partial_year"] = (a_c_out["year"] == 2026).astype(int)
    # YoY on complete years only (never compare partial 2026 full-year to 2025 full-year as if comparable)
    for mcol in ["raw_identity", "stats_elig", "v2_rep", "v2_1_rep"]:
        prev = a_c_out.groupby("city_adcode")[mcol].shift(1)
        prev_yr = a_c_out.groupby("city_adcode")["year"].shift(1)
        ok_yoy = (a_c_out["year"] <= 2025) & (prev_yr == a_c_out["year"] - 1) & (prev > 0)
        a_c_out[f"{mcol}_yoy_pct"] = np.where(ok_yoy, 100.0 * (a_c_out[mcol] - prev) / prev.replace(0, np.nan), np.nan)
    a_n_out = a_n.copy()
    a_n_out.insert(0, "ds", ds_short)
    a_n_out["is_partial_year"] = (a_n_out["year"] == 2026).astype(int)
    cs_df.insert(0, "dataset", ds)
    cs_df.insert(1, "ds", ds_short)
    all_annual_city.append(a_c_out)
    all_monthly_city.append(m_c_out)
    all_annual_nat.append(a_n_out)
    all_monthly_nat.append(n_m_out)
    all_city_summary.append(cs_df)
    monthly_annual_check_by_ds[ds] = bool(m_eq)
    ds_city_frames[ds] = cs_df
    ds_national_annual_frames[ds] = a_n_out

annual_by_city_df = pd.concat(all_annual_city, ignore_index=True)
monthly_by_city_df = pd.concat(all_monthly_city, ignore_index=True)
annual_nat_df = pd.concat(all_annual_nat, ignore_index=True)
monthly_nat_df = pd.concat(all_monthly_nat, ignore_index=True)
city_summary_df = pd.concat(all_city_summary, ignore_index=True)

# ---------------- Monthly completeness & matched-window YoY (on explicit in_289 baseline) ----------------
in289_2026_elig_total = int((in_289 & elig & (yr == 2026)).sum())
in289_2025_elig_total = int((in_289 & elig & (yr == 2025)).sum())
assert in289_2026_elig_total == 173_219
m15_2026_elig = int((in_289 & elig & (yr == 2026) & (mo >= 1) & (mo <= 5)).sum())
m15_2025_elig = int((in_289 & elig & (yr == 2025) & (mo >= 1) & (mo <= 5)).sum())
assert m15_2026_elig == 169_369 and m15_2025_elig == 116_887

comp_rows = []
for m in range(1, 13):
    r = {"month": m}
    for tag, mask_base in [
        ("in289", in_289), ("c4_ext329", in_ext329_full),
    ]:
        for y in (2025, 2026):
            base_m = mask_base & (yr == y) & (mo == m)
            r[f"{tag}_{y}_raw_identity"] = int(base_m.sum())
            r[f"{tag}_{y}_stats_elig_raw"] = int((base_m & elig).sum())
            r[f"{tag}_{y}_v2_rep_all"] = int((base_m & v2_is_rep).sum())
            r[f"{tag}_{y}_v2_rep_stats_elig"] = int((base_m & v2_is_rep & elig).sum())
            r[f"{tag}_{y}_v2_1_rep_all"] = int((base_m & v2_1_is_rep).sum())
            r[f"{tag}_{y}_v2_1_rep_stats_elig"] = int((base_m & v2_1_is_rep & elig).sum())
        # active cities in month on stats-elig rows
        vc26 = pd.Series(mc_cid[mask_base & elig & (yr == 2026) & (mo == m)]).value_counts()
        r[f"{tag}_active_cities_2026_stats_elig"] = int(len(vc26))
        r[f"{tag}_active_cities_pct_of_289_or_329_2026"] = round(100.0 * len(vc26) / (289 if tag == "in289" else 329), 4)
    r["in289_2026_stats_elig_share_of_173219_pct"] = round(100.0 * r["in289_2026_stats_elig_raw"] / in289_2026_elig_total, 4)
    r["in289_mom_2026_over_2025_stats_elig_raw_pct"] = round(100.0 * r["in289_2026_stats_elig_raw"] / r["in289_2025_stats_elig_raw"], 4) if r["in289_2025_stats_elig_raw"] else None
    comp_rows.append(r)

comp_df = pd.DataFrame(comp_rows)
peak_active_289 = int(comp_df["in289_active_cities_2026_stats_elig"].max())
threshold_90peak = 0.90 * peak_active_289
common_city_window_months = sorted(int(x) for x in comp_df.loc[comp_df["in289_active_cities_2026_stats_elig"] >= threshold_90peak, "month"].tolist())
literal_90_of_all_289_months = sorted(int(x) for x in comp_df.loc[comp_df["in289_active_cities_2026_stats_elig"] >= 0.90 * 289, "month"].tolist())
# Matched YoY cutoff K: first month m whose 2026 stats-elig count drops below 50% of 2025 same month -> last near-complete month K=m-1
cliff_months = [int(r["month"]) for _, r in comp_df.iterrows() if r["in289_2025_stats_elig_raw"] > 0 and (r["in289_2026_stats_elig_raw"] / r["in289_2025_stats_elig_raw"]) < 0.50]
first_cliff_m = min(cliff_months) if cliff_months else 12
K_yoy = first_cliff_m - 1
yoy_matched_window_months = list(range(1, K_yoy + 1))
assert K_yoy == 5 and yoy_matched_window_months == [1, 2, 3, 4, 5]
assert common_city_window_months == [1, 2, 3, 4] and literal_90_of_all_289_months == []
comp_df["in_common_city_90pct_of_peak_window"] = comp_df["month"].isin(common_city_window_months).astype(int)
comp_df["in_yoy_matched_K5_window"] = comp_df["month"].isin(yoy_matched_window_months).astype(int)

yoy_win_rows = []
for wid, wmonths in [("yoy_matched_M1_M5", yoy_matched_window_months), ("common_city_90pct_of_peak_2026_M1_M4", common_city_window_months)]:
    for ds in DS_ORDER + ["NATIONAL_289_IN_289_BASELINE"]:
        bdf = base_stats_inputs[ds] if ds != "NATIONAL_289_IN_289_BASELINE" else None
        for metric_label in ["raw_identity_stats_elig", "v2_rep_all", "v2_rep_stats_elig", "v2_1_rep_all", "v2_1_rep_stats_elig"]:
            vals = {}
            for y in (2025, 2026):
                if ds == "NATIONAL_289_IN_289_BASELINE":
                    msk = in_289 & (yr == y) & np.isin(mo, wmonths)
                    if metric_label == "raw_identity_stats_elig":
                        n_val = int((msk & elig).sum())
                    elif metric_label == "v2_rep_all":
                        n_val = int((msk & v2_is_rep).sum())
                    elif metric_label == "v2_rep_stats_elig":
                        n_val = int((msk & v2_is_rep & elig).sum())
                    elif metric_label == "v2_1_rep_all":
                        n_val = int((msk & v2_1_is_rep).sum())
                    else:
                        n_val = int((msk & v2_1_is_rep & elig).sum())
                    vals[y] = n_val
                else:
                    bm = bdf["year"].to_numpy() == y
                    mm = np.isin(bdf["month"].to_numpy(), wmonths)
                    el_b = bdf["stats_elig"].to_numpy()
                    v2b = bdf["v2_is_rep"].to_numpy()
                    v21b = bdf["v2_1_is_rep"].to_numpy()
                    base_m = bm & mm
                    if metric_label == "raw_identity_stats_elig":
                        # raw stats-elig from matching universe (C1/C4 base; C2 U_in289; C3 U_c3_geofix_raw)
                        udf_u = bdf if ds in ("C1_RAW_289", "C4_EXT329") else (U_in289_df if ds == "C2_DEDUP_289" else U_c3_geofix_raw_df)
                        n_val = int((udf_u["stats_elig"].to_numpy() & (udf_u["year"].to_numpy() == y) & np.isin(udf_u["month"].to_numpy(), wmonths)).sum())
                    elif metric_label == "v2_rep_all":
                        n_val = int((base_m & v2b).sum())
                    elif metric_label == "v2_rep_stats_elig":
                        n_val = int((base_m & v2b & el_b).sum())
                    elif metric_label == "v2_1_rep_all":
                        n_val = int((base_m & v21b).sum())
                    else:
                        n_val = int((base_m & v21b & el_b).sum())
                    vals[y] = n_val
            yoy_win_rows.append({
                "window_id": wid, "dataset_or_scope": ds,
                "ds": DS_SHORT.get(ds, "NAT289"), "metric_label": metric_label,
                "months_window": ",".join(str(m) for m in wmonths),
                "prev_2025_count": vals[2025], "curr_2026_count": vals[2026],
                "yoy_growth_pct": round(100.0 * (vals[2026] - vals[2025]) / vals[2025], 4) if vals[2025] > 0 else None,
                "denominator_note": "count of the SAME metric and SAME city scope inside the stated month window; never compare a rep numerator to an elig-raw denominator",
            })
yoy_win_df = pd.DataFrame(yoy_win_rows)
# Specific known check row: raw_identity_stats_elig on in_289 baseline
known_row = yoy_win_df[(yoy_win_df["window_id"] == "yoy_matched_M1_M5") & (yoy_win_df["dataset_or_scope"] == "NATIONAL_289_IN_289_BASELINE") & (yoy_win_df["metric_label"] == "raw_identity_stats_elig")].iloc[0]
assert int(known_row["prev_2025_count"]) == 116_887 and int(known_row["curr_2026_count"]) == 169_369
m15_2026_share_of_full_2026_173219_pct = round(100.0 * 169_369 / 173_219, 4)
assert m15_2026_share_of_full_2026_173219_pct == 97.7774  # exact 4dp rounding (97.77738...)
assert round(m15_2026_share_of_full_2026_173219_pct, 2) == 97.78

# ---------------- Topic distributions (L1 city-year, L1 national-year, L2 national, key cities) ----------------
L1_CATS_ALL = sorted(L1_MAP.keys()) + ["__MISSING__"]


def primary_mask_for_ds(ds, bdf):
    if ds in ("C2_DEDUP_289", "C3_DEDUP_GEOFIX_289"):
        return bdf["v2_is_rep"].to_numpy(dtype=bool), ("v2_rep_primary_geofix_city" if ds == "C3_DEDUP_GEOFIX_289" else "v2_rep_primary")
    return np.ones(len(bdf), dtype=bool), ("c1_raw_identity_base" if ds == "C1_RAW_289" else "c4_raw_identity_base")


topic_l1_city_year_parts, topic_l1_nat_year_parts, topic_l1_nat_pool_parts = [], [], []
topic_l2_nat_year_parts, topic_l2_nat_pool_parts = [], []

for ds in DS_ORDER:
    bdf = base_stats_inputs[ds]
    bdf["_l1k"] = np.array([x if x is not None else "__MISSING__" for x in bdf["l1"].tolist()], dtype=object)
    bdf["_l2k"] = np.array([x if x is not None else "__MISSING__" for x in bdf["l2"].tolist()], dtype=object)
    pmask, pscope = primary_mask_for_ds(ds, bdf)

    # City x year x L1 on primary population (valid years only; missing bucket included so shares sum to 100%)
    sub = bdf[pmask & bdf["year"].between(2000, 2026).to_numpy()]
    g = sub.groupby(["city_adcode", "year", "_l1k"], sort=True).size().reset_index(name="n_rows")
    gtot = g.groupby(["city_adcode", "year"])["n_rows"].transform("sum")
    g["share_of_group_total_pct"] = 100.0 * g["n_rows"] / gtot
    labeled_tot = g[g["_l1k"] != "__MISSING__"].groupby(["city_adcode", "year"])["n_rows"].transform("sum")
    # map labeled totals back via merge to keep alignment exact
    lt_df = g[g["_l1k"] != "__MISSING__"].groupby(["city_adcode", "year"])["n_rows"].sum().rename("labeled_n").reset_index()
    g = g.merge(lt_df, on=["city_adcode", "year"], how="left")
    g["labeled_n"] = g["labeled_n"].fillna(0)
    g["share_of_labeled_only_pct"] = np.where(g["_l1k"] != "__MISSING__", 100.0 * g["n_rows"] / g["labeled_n"].replace(0, np.nan), np.nan)
    g["l1"] = g["_l1k"]
    g["l1_name"] = [("未标注/缺失" if x == "__MISSING__" else L1_MAP.get(x, x)) for x in g["_l1k"]]
    g = g.drop(columns=["_l1k"])
    g.insert(0, "pop_scope", pscope)
    g.insert(0, "dataset", ds)
    # group shares sum to 100% +- 0.01% (in fact +- 1e-8)
    ssum = g.groupby(["dataset", "pop_scope", "city_adcode", "year"])["share_of_group_total_pct"].sum().to_numpy()
    assert np.max(np.abs(ssum - 100.0)) < 0.01
    topic_l1_city_year_parts.append(g[["dataset", "pop_scope", "city_adcode", "year", "l1", "l1_name", "n_rows", "share_of_group_total_pct", "share_of_labeled_only_pct"]])

    # National L1 by year & pooled under 4 explicit scopes
    nat_scopes = [
        (pscope, pmask),
        ("base_stats_elig", bdf["stats_elig"].to_numpy(dtype=bool)),
        ("v2_rep_stats_elig", (bdf["v2_is_rep"] & bdf["stats_elig"]).to_numpy(dtype=bool)),
        ("v2_1_rep_all_in_base", bdf["v2_1_is_rep"].to_numpy(dtype=bool)),
    ]
    for sc_name, smask in nat_scopes:
        s2 = bdf[smask & bdf["year"].between(2000, 2026).to_numpy()]
        gn = s2.groupby(["year", "_l1k"], sort=True).size().reset_index(name="n_rows")
        gn["share_of_group_total_pct"] = 100.0 * gn["n_rows"] / gn.groupby("year")["n_rows"].transform("sum")
        gn["l1"] = gn["_l1k"]
        gn["l1_name"] = [("未标注/缺失" if x == "__MISSING__" else L1_MAP.get(x, x)) for x in gn["_l1k"]]
        gn.insert(0, "pop_scope", sc_name)
        gn.insert(0, "dataset", ds)
        assert np.max(np.abs(gn.groupby("year")["share_of_group_total_pct"].sum().to_numpy() - 100.0)) < 0.01
        topic_l1_nat_year_parts.append(gn[["dataset", "pop_scope", "year", "l1", "l1_name", "n_rows", "share_of_group_total_pct"]])
        gp = s2.groupby(["_l1k"], sort=True).size().reset_index(name="n_rows")
        gp["share_of_group_total_pct"] = 100.0 * gp["n_rows"] / gp["n_rows"].sum()
        gp["l1"] = gp["_l1k"]
        gp["l1_name"] = [("未标注/缺失" if x == "__MISSING__" else L1_MAP.get(x, x)) for x in gp["_l1k"]]
        gp.insert(0, "pop_scope", sc_name)
        gp.insert(0, "dataset", ds)
        assert abs(float(gp["share_of_group_total_pct"].sum()) - 100.0) < 0.01
        topic_l1_nat_pool_parts.append(gp[["dataset", "pop_scope", "l1", "l1_name", "n_rows", "share_of_group_total_pct"]])

    # National L2 under 2 explicit scopes
    for sc_name, smask in [(pscope, pmask), ("v2_rep_stats_elig", (bdf["v2_is_rep"] & bdf["stats_elig"]).to_numpy(dtype=bool))]:
        s2 = bdf[smask & bdf["year"].between(2000, 2026).to_numpy()]
        gn2 = s2.groupby(["year", "_l2k"], sort=True).size().reset_index(name="n_rows")
        gn2["share_of_group_total_pct"] = 100.0 * gn2["n_rows"] / gn2.groupby("year")["n_rows"].transform("sum")
        gn2["l2"] = gn2["_l2k"]
        gn2["l2_name"] = [("未标注/缺失" if x == "__MISSING__" else L2_MAP.get(x, x)) for x in gn2["_l2k"]]
        gn2["l1_of_l2"] = [L2_TO_L1.get(x) if x != "__MISSING__" else None for x in gn2["_l2k"]]
        gn2.insert(0, "pop_scope", sc_name)
        gn2.insert(0, "dataset", ds)
        assert np.max(np.abs(gn2.groupby("year")["share_of_group_total_pct"].sum().to_numpy() - 100.0)) < 0.01
        topic_l2_nat_year_parts.append(gn2[["dataset", "pop_scope", "year", "l1_of_l2", "l2", "l2_name", "n_rows", "share_of_group_total_pct"]])
        gp2 = s2.groupby(["_l2k"], sort=True).size().reset_index(name="n_rows")
        gp2["share_of_group_total_pct"] = 100.0 * gp2["n_rows"] / gp2["n_rows"].sum()
        gp2["l2"] = gp2["_l2k"]
        gp2["l2_name"] = [("未标注/缺失" if x == "__MISSING__" else L2_MAP.get(x, x)) for x in gp2["_l2k"]]
        gp2["l1_of_l2"] = [L2_TO_L1.get(x) if x != "__MISSING__" else None for x in gp2["_l2k"]]
        gp2.insert(0, "pop_scope", sc_name)
        gp2.insert(0, "dataset", ds)
        assert abs(float(gp2["share_of_group_total_pct"].sum()) - 100.0) < 0.01
        topic_l2_nat_pool_parts.append(gp2[["dataset", "pop_scope", "l1_of_l2", "l2", "l2_name", "n_rows", "share_of_group_total_pct"]])

topic_l1_city_year_df = pd.concat(topic_l1_city_year_parts, ignore_index=True)
topic_l1_nat_year_df = pd.concat(topic_l1_nat_year_parts, ignore_index=True)
topic_l1_nat_pool_df = pd.concat(topic_l1_nat_pool_parts, ignore_index=True)
topic_l2_nat_year_df = pd.concat(topic_l2_nat_year_parts, ignore_index=True)
topic_l2_nat_pool_df = pd.concat(topic_l2_nat_pool_parts, ignore_index=True)

# Top L1/L2 for 18 key cities
key_city_short_names = ["北京", "上海", "广州", "深圳", "天津", "重庆", "杭州", "南京", "成都", "武汉", "西安", "长沙", "哈尔滨", "郑州", "苏州", "宁波", "温州", "三亚"]
key_city_adcodes = []
for nm in key_city_short_names:
    ad = name2ad_full.get(nm + "市") or name2ad_full.get(nm)
    assert ad is not None, f"cannot resolve key city {nm}"
    key_city_adcodes.append(ad)
assert len(set(key_city_adcodes)) == 18

key_topic_rows = []
key_city_presence_notes = {}
for ds in DS_ORDER:
    bdf = base_stats_inputs[ds]
    pmask, pscope = primary_mask_for_ds(ds, bdf)
    sub_all = bdf[pmask & bdf["year"].between(2000, 2026).to_numpy()]
    for per_label, yr_mask in [("all_valid_years_pooled_2005_2026", np.ones(len(sub_all), dtype=bool)), ("year_2026_partial", (sub_all["year"].to_numpy() == 2026))]:
        subp = sub_all[yr_mask]
        for short_nm, ad in zip(key_city_short_names, key_city_adcodes):
            cs = subp[subp["city_adcode"] == ad]
            n_tot = len(cs)
            key_city_presence_notes[f"{ds}|{ad}|{per_label}"] = n_tot
            for lvl, colk, map_d, topk in [("L1", "_l1k", L1_MAP, 5), ("L2", "_l2k", L2_MAP, 10)]:
                if n_tot == 0:
                    key_topic_rows.append({
                        "dataset": ds, "pop_scope": pscope, "period": per_label, "city_short_query": short_nm,
                        "city_name": CITY_AD_TO_NAME_DISPLAY.get(ad, ad), "city_adcode": ad, "in_official_289": ad in CITY289_ADS,
                        "in_ext329": (ad in CITY289_ADS or ad in B_40_ADS), "topic_level": lvl, "topic_rank": 0,
                        "topic_code": "__NO_ROWS__", "topic_name": "该口径下该时段无记录", "topic_count": 0,
                        "city_period_pop_total_rows": 0, "city_period_labeled_topic_rows": 0,
                        "pct_of_city_pop_total_rows": None, "pct_of_labeled_only": None,
                        "note": "Zero rows under this dataset's city assignment (e.g. 哈尔滨市 is one of the 8 zero-row missing standard units, or non-289 unit excluded from 289 calibers).",
                    })
                    continue
                n_lab = int(cs[colk].ne("__MISSING__").sum())
                vc = cs[colk].value_counts().head(topk)
                for rk, (code, cnt) in enumerate(vc.items(), start=1):
                    key_topic_rows.append({
                        "dataset": ds, "pop_scope": pscope, "period": per_label, "city_short_query": short_nm,
                        "city_name": CITY_AD_TO_NAME_DISPLAY.get(ad, ad), "city_adcode": ad, "in_official_289": ad in CITY289_ADS,
                        "in_ext329": (ad in CITY289_ADS or ad in B_40_ADS), "topic_level": lvl, "topic_rank": rk,
                        "topic_code": code, "topic_name": ("未标注/缺失" if code == "__MISSING__" else map_d.get(code, code)),
                        "topic_count": int(cnt), "city_period_pop_total_rows": n_tot, "city_period_labeled_topic_rows": n_lab,
                        "pct_of_city_pop_total_rows": round(100.0 * int(cnt) / n_tot, 4),
                        "pct_of_labeled_only": (round(100.0 * int(cnt) / n_lab, 4) if code != "__MISSING__" and n_lab > 0 else None),
                        "note": "Top-K ranking: pct_of_city_pop_total_rows denominator = all primary-pop rows of this city-period (including unlabeled), so top-K sums need not reach 100%.",
                    })
key_topics_df = pd.DataFrame(key_topic_rows)

# ---------------- Source coverage per city (same-denominator rows inside each row) ----------------
source_cov_parts = []


def source_cov_block(ds, bdf, smask, pop_label, pop_filter_desc, exp_cities):
    sub = bdf[smask].copy()
    # treat empty strings as missing for platform/source counts
    sub["platform_key"] = sub["platform_key"].replace("", np.nan)
    sub["source_file_id"] = sub["source_file_id"].replace("", np.nan)
    if len(sub) == 0:
        out = pd.DataFrame({"city_adcode": exp_cities})
        for c in ["n_rows", "distinct_platform_key_count", "distinct_source_file_id_count", "has_reply_body_rows"]:
            out[c] = 0
        for c in ["top1_platform_share_pct", "top3_platform_share_pct", "top1_source_file_share_pct", "has_reply_body_share_pct", "mean_body_len", "mean_reply_len", "mean_reply_len_when_has_reply_body"]:
            out[c] = np.nan
        out["top1_platform_key"] = None
        out["top1_source_file_id"] = None
    else:
        g = sub.groupby("city_adcode", sort=False)
        out = g.agg(
            n_rows=("year", "size"),
            distinct_platform_key_count=("platform_key", "nunique"),
            distinct_source_file_id_count=("source_file_id", "nunique"),
            has_reply_body_rows=("has_reply_body", "sum"),
            mean_body_len=("body_len", "mean"),
            mean_reply_len=("reply_len", "mean"),
        )
        # top platform rows per city
        pc = sub.dropna(subset=["platform_key"]).groupby(["city_adcode", "platform_key"], sort=False).size().reset_index(name="pcnt")
        pc = pc.sort_values(["city_adcode", "pcnt", "platform_key"], ascending=[True, False, True]).reset_index(drop=True)
        pc["rnk"] = pc.groupby("city_adcode").cumcount()
        top1p = pc[pc["rnk"] == 0].set_index("city_adcode")
        top3s = pc[pc["rnk"] < 3].groupby("city_adcode")["pcnt"].sum()
        out["top1_platform_key"] = top1p["platform_key"].reindex(out.index)
        out["top1_platform_share_pct"] = 100.0 * top1p["pcnt"].reindex(out.index) / out["n_rows"]
        out["top3_platform_share_pct"] = 100.0 * top3s.reindex(out.index) / out["n_rows"]
        fc = sub.dropna(subset=["source_file_id"]).groupby(["city_adcode", "source_file_id"], sort=False).size().reset_index(name="fcnt")
        fc = fc.sort_values(["city_adcode", "fcnt", "source_file_id"], ascending=[True, False, True]).reset_index(drop=True)
        top1f = fc.drop_duplicates("city_adcode").set_index("city_adcode")
        out["top1_source_file_id"] = top1f["source_file_id"].reindex(out.index)
        out["top1_source_file_share_pct"] = 100.0 * top1f["fcnt"].reindex(out.index) / out["n_rows"]
        sub_rep = sub[sub["has_reply_body"]]
        mrlen_rep = sub_rep.groupby("city_adcode")["reply_len"].mean() if len(sub_rep) else pd.Series(dtype=float)
        out["mean_reply_len_when_has_reply_body"] = mrlen_rep.reindex(out.index)
        out["has_reply_body_share_pct"] = 100.0 * out["has_reply_body_rows"] / out["n_rows"]
        out = out.reindex(exp_cities).reset_index().rename(columns={"index": "city_adcode"})
        # ensure numeric zeros reindexed for zero-row cities are 0
        for c in ["n_rows", "distinct_platform_key_count", "distinct_source_file_id_count", "has_reply_body_rows"]:
            out[c] = out[c].fillna(0).astype(np.int64)
    out["city_name"] = [CITY_AD_TO_NAME_DISPLAY.get(ad, ad) for ad in out["city_adcode"]]
    out["in_official_289"] = [ad in CITY289_ADS for ad in out["city_adcode"]]
    out.insert(0, "pop_scope", pop_label)
    out.insert(0, "pop_filter_description", pop_filter_desc)
    out.insert(0, "ds", DS_SHORT[ds])
    out.insert(0, "dataset", ds)
    return out


for ds in DS_ORDER:
    bdf = base_stats_inputs[ds]
    pmask, pscope = primary_mask_for_ds(ds, bdf)
    exp_c = expected_cities_for(ds)
    source_cov_parts.append(source_cov_block(ds, bdf, pmask, f"dataset_primary_base ({pscope})", "Primary population of base table: C1/C4 all base rows; C2/C3 v2_is_rep==True (V2 primary rep filter)", exp_c))
    source_cov_parts.append(source_cov_block(ds, bdf, (bdf["v2_is_rep"] & bdf["stats_elig"]).to_numpy(dtype=bool), "base_stats_elig_v2_rep", "Base rows with stats_elig==True AND v2_is_rep==True (identical filter across all 4 datasets)", exp_c))
source_cov_df = pd.concat(source_cov_parts, ignore_index=True)
# Ensure top1_platform_share_pct numeric column exists when non-empty blocks concatenated
assert "top1_platform_share_pct" in source_cov_df.columns

# ---------------- Representativeness (Gini / HHI / top5 / top10 / >=100 cities / zero cities) ----------------
rep_rows_out = []
for ds in DS_ORDER:
    bdf = base_stats_inputs[ds]
    exp_c = expected_cities_for(ds)
    cs = ds_city_frames[ds].set_index("city_adcode")
    raw_ser = cs["raw_identity_rows"].reindex(exp_c).fillna(0).astype(np.int64)
    selig_v2rep_ser = cs["v2_rep_stats_elig_rows"].reindex(exp_c).fillna(0).astype(np.int64)
    # verify v2_rep_stats_elig per city from base direct
    v2e_direct = bdf[bdf["v2_is_rep"] & bdf["stats_elig"]].groupby("city_adcode").size().reindex(exp_c).fillna(0).astype(np.int64)
    assert (v2e_direct == selig_v2rep_ser).all()
    v21_all_direct = bdf[bdf["v2_1_is_rep"]].groupby("city_adcode").size().reindex(exp_c).fillna(0).astype(np.int64)
    assert (v21_all_direct.reindex(exp_c) == v21_all_direct).all()

    for scope_name, ser in [
        ("raw_identity_city_universe", raw_ser),
        ("stats_elig_v2_rep", selig_v2rep_ser),
        ("v2_1_rep_all_in_base", v21_all_direct),
    ]:
        arr = ser.to_numpy(dtype=np.float64)
        n_exp = len(exp_c)
        total = float(arr.sum())
        order = np.argsort(-arr, kind="mergesort")
        top5_idx = order[:5]
        top10_idx = order[:10]
        top5_share = 100.0 * arr[top5_idx].sum() / total if total > 0 else None
        top10_share = 100.0 * arr[top10_idx].sum() / total if total > 0 else None
        hhi = float(np.sum((arr / total) ** 2)) if total > 0 else None
        shares_cum = np.cumsum(arr[order]) / total if total > 0 else np.zeros_like(arr)
        # 337-unit evaluation: count 337 standard prefecture units with zero rows under this scope's city assignment
        full_337_ser = pd.Series(0, index=PREF337_ADS, dtype=np.int64)
        # For raw scope on C2/C3/C1 use raw_ser (which for C3 is geofixed raw; C4 raw_ser is extended 329)
        if scope_name == "raw_identity_city_universe":
            map_ser = raw_ser
        else:
            map_ser = ser
        for ad, v in map_ser.items():
            if ad in full_337_ser.index:
                full_337_ser[ad] = int(v)
        n_zero_337 = int((full_337_ser == 0).sum())
        rep_rows_out.append({
            "dataset": ds, "ds": DS_SHORT[ds], "denominator_scope": scope_name,
            "total_rows_summed_over_expected_cities": int(round(total)),
            "residual_520_unassigned_rows_excluded_from_city_concentration": (520 if ds == "C4_EXT329" and scope_name == "raw_identity_city_universe" else 0),
            "national_identity_rows_all_4_58M_reference": N,
            "n_expected_cities_in_dataset_scope": n_exp,
            "n_cities_with_gt0_rows": int((arr > 0).sum()),
            "n_cities_with_zero_rows_among_expected": int((arr == 0).sum()),
            "n_cities_with_zero_rows_among_337_standard_units": n_zero_337,
            "n_cities_with_ge_100_stats_elig_v2_rep_rows": int((selig_v2rep_ser.to_numpy() >= 100).sum()),
            "gini_over_expected_cities_incl_zeros": round(gini_coeff(arr), 6) if total > 0 else None,
            "hhi_over_expected_cities_incl_zeros": round(hhi, 8) if hhi is not None else None,
            "hhi_10000_scale": round(hhi * 10000.0, 4) if hhi is not None else None,
            "top5_city_share_pct": round(top5_share, 4) if top5_share is not None else None,
            "top10_city_share_pct": round(top10_share, 4) if top10_share is not None else None,
            "top5_cities_named_shares": "; ".join(f"{CITY_AD_TO_NAME_DISPLAY.get(exp_c[i], exp_c[i])}({100.0*arr[i]/total:.2f}%)" for i in top5_idx) if total > 0 else "",
            "top10_cities_named_shares": "; ".join(f"{CITY_AD_TO_NAME_DISPLAY.get(exp_c[i], exp_c[i])}({100.0*arr[i]/total:.2f}%)" for i in top10_idx) if total > 0 else "",
        })
rep_df = pd.DataFrame(rep_rows_out)

# Cross-dataset invariants for C1/C2/C3 same city assignment (C1 & C2 exact per city; C3 same national totals)
cs1 = ds_city_frames["C1_RAW_289"].set_index("city_adcode")
cs2 = ds_city_frames["C2_DEDUP_289"].set_index("city_adcode")
cs3 = ds_city_frames["C3_DEDUP_GEOFIX_289"].set_index("city_adcode")
cs4 = ds_city_frames["C4_EXT329"].set_index("city_adcode")
assert (cs1["v2_rep_rows"].reindex(cs2.index) == cs2["v2_rep_rows"]).all(), "C1 and C2 V2 rep per city must match (same master city_id)"
assert (cs1["raw_identity_rows"] == cs2["raw_identity_rows"]).all(), "C1 and C2 raw universe must match"
assert int(cs1["v2_rep_rows"].sum()) == int(cs2["v2_rep_rows"].sum()) == int(cs3["v2_rep_rows"].sum())
rep_gate_checks = {
    "c1_c2_raw_and_v2rep_per_city_identical": True,
    "c3_national_v2rep_conserved_under_geofix": int(cs3["v2_rep_rows"].sum()) == int(cs1["v2_rep_rows"].sum()),
}
assert all(rep_gate_checks.values())
log("annual, monthly, topic, source coverage, representativeness and completeness tables computed")


# ---------------- Special 1: Five-city table (温州、岳阳、东营、长沙、西安) ----------------
five_specs = [("温州", "330300"), ("岳阳", "430600"), ("东营", "370500"), ("长沙", "430100"), ("西安", "610100")]
ben_ad_to_row = benefit.set_index("rec_ad").to_dict("index")
c4_bdf = base_stats_inputs["C4_EXT329"]
c1_raw_map = cs1["raw_identity_rows"].to_dict()
c2_v2_map = cs2["v2_rep_rows"].to_dict()
c3_v2_map = cs3["v2_rep_rows"].to_dict()

five_rows = []
for short_nm, ad in five_specs:
    assert ad in B_40_ADS and ad not in CITY289_ADS and not bool(ben_ad_to_row[ad]["in_official_289_verified"])
    bm = c4_bdf["city_adcode"].to_numpy() == ad
    n_raw_c4 = int(bm.sum())
    n_v2_c4 = int(c4_bdf["v2_is_rep"].to_numpy()[bm].sum())
    binfo = ben_ad_to_row[ad]
    assert int(binfo["raw_unknown_rows_assigned"]) == n_raw_c4 and int(binfo["v2_rep_rows_assigned"]) == n_v2_c4
    assert int((mc_cid == ad).sum()) == 0 and int(c1_raw_map.get(ad, 0)) == 0 and int(c2_v2_map.get(ad, 0)) == 0 and int(c3_v2_map.get(ad, 0)) == 0
    v2_el = c4_bdf["v2_is_rep"].to_numpy() & c4_bdf["stats_elig"].to_numpy()
    v21_el = c4_bdf["v2_1_is_rep"].to_numpy() & c4_bdf["stats_elig"].to_numpy()
    r = {
        "city_name": binfo["pref_name"], "city_short_name": short_nm, "adcode": ad,
        "candidate_city_key": f"EXT_{ad}", "in_official_289": False, "in_ext329": True,
        # (a) currently assigned in master/geo 289 mapping vs UNKNOWN raw recoverable
        "master_city_id_assigned_rows": int((mc_cid == ad).sum()),
        "geo_289_mapping_assigned_rows": int((part_A_mask & (c4_city_adcode == ad)).sum()),
        "city_rows_in_master_UNKNOWN_bucket_recoverable_via_geo": int((unk_mask & (unk_rec_ad == ad)).sum()),
        "national_master_UNKNOWN_bucket_rows_reference": 224_682,
        # C1/C2/C3 membership (all zero because calibers restricted to official 289 target cities)
        "c1_raw_289_base_rows": int(c1_raw_map.get(ad, 0)),
        "c2_v2_rep_rows_on_orig_289": int(c2_v2_map.get(ad, 0)),
        "c3_v2_rep_rows_after_geofix_to_289": int(c3_v2_map.get(ad, 0)),
        "geofix_candidates_targeting_this_city_but_target_not_in_289_not_applied_in_c3": int((non289_target_cand_mask & (corr_target_ad == ad)).sum()),
        # C4 extended 329 full recoverable metrics (b)-(g)
        "ext329_raw_identity_rows": n_raw_c4,
        "ext329_valid_date_rows": int(c4_bdf["valid_date"].to_numpy()[bm].sum()),
        "ext329_invalid_or_missing_date_rows": int(n_raw_c4 - c4_bdf["valid_date"].to_numpy()[bm].sum()),
        "ext329_stats_eligible_rows": int(c4_bdf["stats_elig"].to_numpy()[bm].sum()),
        "ext329_v2_rep_rows": n_v2_c4,
        "ext329_v2_1_rep_rows": int(c4_bdf["v2_1_is_rep"].to_numpy()[bm].sum()),
        "ext329_stats_elig_v2_rep_rows": int(v2_el[bm].sum()),
        "ext329_stats_elig_v2_1_rep_rows": int(v21_el[bm].sum()),
        "ext329_v2_1_rep_share_of_ext329_raw_pct": round(100.0 * int(c4_bdf["v2_1_is_rep"].to_numpy()[bm].sum()) / n_raw_c4, 4),
        "ext329_v2_rep_share_of_ext329_raw_pct": round(100.0 * n_v2_c4 / n_raw_c4, 4),
        "share_of_all_40_ext_raw_rows_pct": round(100.0 * n_raw_c4 / 224_046, 4),
        "share_of_c4_4582028_geo_assigned_raw_rows_pct": round(100.0 * n_raw_c4 / 4_582_028, 4),
        "caliber_note": (
            f"{binfo['pref_name']}({ad}) is in the 40 non-289 EXT recoverable units (in_official_289=False). "
            "Under C1/C2 (original master city_id in 289) and C3 (geofix restricted to 289 target cities) its master city_id is UNKNOWN so it has 0 rows "
            "and is absent from in_289 city rankings. Under C4_EXT329 its UNKNOWN rows recovered by d04 unique city-name mapping form the EXT_<adcode> unit "
            "and appear in full extended-329 rankings. Never divide this city's extended V2 rep by another city's 289 raw denominator."
        ),
    }
    assert r["city_rows_in_master_UNKNOWN_bucket_recoverable_via_geo"] == n_raw_c4
    five_rows.append(r)
five_city_df = pd.DataFrame(five_rows)
assert len(five_city_df) == 5 and (~five_city_df["in_official_289"]).all()

# ---------------- Special 2: Sanya / Hangzhou / Shenzhen sensitivity (+ macro/micro & legacy bug audit) ----------------
shs_specs = [("三亚", next(ad for ad, nm in CITY289_NAME.items() if nm == "三亚市")),
             ("杭州", HZ_AD), ("深圳", next(ad for ad, nm in CITY289_NAME.items() if nm == "深圳市"))]
shs_ads = [ad for _, ad in shs_specs]
for ad in shs_ads:
    assert ad in CITY289_ADS

# Top1 platform per city helper on a boolean master mask
def top1_platform_map_by_city(mask):
    dfp = pd.DataFrame({"c": mc_cid[mask], "p": plat_arr[mask]})
    dfp = dfp[dfp["p"] != ""]
    vc = dfp.groupby(["c", "p"], sort=False).size().reset_index(name="n").sort_values(["c", "n", "p"], ascending=[True, False, True])
    top1 = vc.drop_duplicates("c").set_index("c")
    tot = dfp.groupby("c").size()
    return {c: (str(r["p"]), float(r["n"]), float(tot.loc[c])) for c, r in top1.iterrows()}


# Sensitivity periods on master in_289 (all slices S are subsets of in_289 period rows)
period_defs = [
    ("year_2026_partial_all_observed", in_289 & (yr == 2026), "in_289 & year==2026 (partial historical coverage; M6 cliff, M7-M11 single city)"),
    ("pooled_valid_years_2005_2026", in_289 & valid_date, "in_289 & valid_date (calendar-valid effective post_date_eff, year 2005..2026)"),
    ("common_city_window_2026_M1_M4", in_289 & (yr == 2026) & np.isin(mo, common_city_window_months), f"in_289 & year==2026 & month in {common_city_window_months} (months with active stats-elig cities >= 90% of 2026 peak monthly active-city count {peak_active_289})"),
    ("yoy_matched_window_2026_M1_M5", in_289 & (yr == 2026) & np.isin(mo, yoy_matched_window_months), f"in_289 & year==2026 & month in {yoy_matched_window_months} (K=5 derived from 2026/2025 same-month volume cliff at M6)"),
    ("yoy_matched_window_2025_M1_M5_reference", in_289 & (yr == 2025) & np.isin(mo, yoy_matched_window_months), f"in_289 & year==2025 & month in {yoy_matched_window_months} (matched prior-year reference window)"),
]

# Complete-year (2005-2025) equal-year-weight vs pooled national share per city
nat_raw_by_y_0525 = np.array([int((in_289 & (yr == y)).sum()) for y in range(2005, 2026)], dtype=np.float64)
nat_v2r_by_y_0525 = np.array([int((in_289 & v2_is_rep & (yr == y)).sum()) for y in range(2005, 2026)], dtype=np.float64)
assert (nat_raw_by_y_0525 > 0).all() and (nat_v2r_by_y_0525 > 0).all()
city_eqyear_metrics = {}
for sname, ad in shs_specs:
    cm = mc_cid == ad
    c_raw_y = np.array([int((cm & in_289 & (yr == y)).sum()) for y in range(2005, 2026)], dtype=np.float64)
    c_v2_y = np.array([int((cm & in_289 & v2_is_rep & (yr == y)).sum()) for y in range(2005, 2026)], dtype=np.float64)
    city_eqyear_metrics[ad] = {
        "city_eqyear_share_2005_2025_raw_pct": round(float(np.mean(100.0 * c_raw_y / nat_raw_by_y_0525)), 4),
        "city_pooled_share_2005_2025_raw_pct": round(float(100.0 * c_raw_y.sum() / nat_raw_by_y_0525.sum()), 4),
        "city_eqyear_share_2005_2025_v2rep_pct": round(float(np.mean(100.0 * c_v2_y / nat_v2r_by_y_0525)), 4),
        "city_pooled_share_2005_2025_v2rep_pct": round(float(100.0 * c_v2_y.sum() / nat_v2r_by_y_0525.sum()), 4),
    }

SENS_METRICS = [
    ("raw_identity", "raw identity rows in slice"),
    ("valid_year", "valid effective date rows in slice"),
    ("stats_elig", "stats_elig (elig==True) rows in slice"),
    ("v2_rep", "v2_is_rep rows in slice (all V2 reps, not restricted to elig)"),
    ("v2_1_rep", "v2_1_is_rep rows in slice (all V2.1 reps)"),
    ("v2_rep_stats_elig", "v2_is_rep & stats_elig rows in slice"),
    ("v2_1_rep_stats_elig", "v2_1_is_rep & stats_elig rows in slice"),
]


def metric_masks_for_S(S):
    return {
        "raw_identity": S,
        "valid_year": S & valid_date,
        "stats_elig": S & elig,
        "v2_rep": S & v2_is_rep,
        "v2_1_rep": S & v2_1_is_rep,
        "v2_rep_stats_elig": S & v2_is_rep & elig,
        "v2_1_rep_stats_elig": S & v2_1_is_rep & elig,
    }


sens_rows = []
sens_period_diversity_info = {}
in289_pos_idx = np.where(in_289)[0]
mc_cid_in289 = mc_cid[in289_pos_idx]

for p_id, p_mask, p_desc in period_defs:
    # city-level top1 platform concentration within period p_mask
    t1p = top1_platform_map_by_city(p_mask)
    div_cities = {c for c, (pk, ntop, ntot) in t1p.items() if ntot > 0 and (ntop / ntot) < 0.50}
    div_cities_arr = np.array([mc_cid[i] in div_cities for i in in289_pos_idx], dtype=bool)
    S_city_div = np.zeros(N, dtype=bool)
    S_city_div[in289_pos_idx[div_cities_arr]] = True
    S_city_div &= p_mask

    # row-level excluding own city top1 platform
    cid_to_top1pk = {c: v[0] for c, v in t1p.items()}
    own_top1pk_for_period_rows = np.array([cid_to_top1pk.get(mc_cid[i]) for i in in289_pos_idx], dtype=object)
    row_not_top1pk = np.zeros(N, dtype=bool)
    row_not_top1pk[in289_pos_idx] = np.array([plat_arr[i] != own_top1pk_for_period_rows[k] for k, i in enumerate(in289_pos_idx)], dtype=bool)
    S_row_excl_pk = p_mask & row_not_top1pk

    # row-level excluding own city top1 source_file_id
    dff = pd.DataFrame({"c": mc_cid[p_mask], "f": sfid_arr[p_mask]})
    dff = dff[dff["f"] != ""]
    vc_f = dff.groupby(["c", "f"], sort=False).size().reset_index(name="n").sort_values(["c", "n", "f"], ascending=[True, False, True]).drop_duplicates("c")
    cid_to_top1fid = dict(zip(vc_f["c"], vc_f["f"]))
    del dff, vc_f
    row_not_top1fid = np.zeros(N, dtype=bool)
    row_not_top1fid[in289_pos_idx] = np.array([sfid_arr[i] != cid_to_top1fid.get(mc_cid[i]) for i in in289_pos_idx], dtype=bool)
    S_row_excl_fid = p_mask & row_not_top1fid

    slices = [
        ("all_period_rows", p_mask, "All rows in period S (no eligibility filter): raw_identity / v2_rep / v2_1_rep shares are of national 289 same-metric totals in S; v2_rep_stats_elig share is of national 289 V2-rep-stats-elig total in S"),
        ("stats_elig_rows", p_mask & elig, "Only stats_elig==True rows in period S: all metric counts restricted to S"),
        ("multi_platform_city_subset_top1_share_lt_50pct", S_city_div, f"City-level sensitivity subset: only cities with top1 platform_key share <50% within period ({len(div_cities)} cities qualify; cities with 0 rows in period excluded from subset). Base tables NEVER modified."),
        ("multi_platform_row_excl_own_city_top1_platform", S_row_excl_pk, "Row-level sensitivity subset: for every city drop rows whose platform_key equals that city's own top-1 platform_key in this period (all cities with other platforms remain; base tables NEVER modified)"),
        ("multi_platform_row_excl_own_city_top1_source_file", S_row_excl_fid, "Row-level sensitivity subset: drop rows from each city's own top-1 source_file_id in this period (sensitivity only, never deleted from base)"),
    ]

    sens_period_diversity_info[p_id] = {
        "filter_description_base": p_desc,
        "cities_with_gt0_rows_in_period": len(t1p),
        "diversified_cities_top1_platform_lt50_count": len(div_cities),
        "cities_excluded_by_top1_lt50_rule_count": int(len(t1p) - len(div_cities)),
        "target_city_top1_platform_in_period": {
            sname: {
                "platform_key": t1p.get(ad, (None, 0, 0))[0],
                "top1_rows": t1p.get(ad, (None, 0, 0))[1],
                "period_rows": t1p.get(ad, (None, 0, 0))[2],
                "top1_share_pct": round(100.0 * t1p[ad][1] / t1p[ad][2], 4) if ad in t1p and t1p[ad][2] else None,
                "in_diversified_city_subset": ad in div_cities,
            } for sname, ad in shs_specs
        },
    }

    for s_id, S, s_desc in slices:
        mm = metric_masks_for_S(S)
        nat_d = {m: int(mm[m].sum()) for m, _ in SENS_METRICS}
        for sname, ad in shs_specs:
            cm = mc_cid == ad
            row = {
                "city_name": CITY289_NAME[ad], "city_short_name": sname, "city_adcode": ad, "in_official_289": True,
                "period": p_id, "period_base_filter": p_desc, "slice_id": s_id, "slice_filter_description": s_desc,
                "slice_national_rows": int(S.sum()),
                "city_rows_before_slice_filter": int((p_mask & cm).sum()),
                "city_in_slice": bool(s_id != "multi_platform_city_subset_top1_share_lt_50pct" or ad in div_cities),
                "city_excluded_by_city_level_diversified_filter": bool(s_id == "multi_platform_city_subset_top1_share_lt_50pct" and ad not in div_cities),
            }
            for m, m_desc in SENS_METRICS:
                nn = int((mm[m] & cm).sum())
                row[f"city_{m}_n"] = nn
                row[f"nat289_{m}_denom_n"] = nat_d[m]
                row[f"city_{m}_share_pct"] = round(100.0 * nn / nat_d[m], 4) if nat_d[m] > 0 else None
            # legacy wrong positional mask comparison (2026 period rows only)
            if p_id == "year_2026_partial_all_observed" and s_id == "all_period_rows":
                legacy_nat_v2_all = int((in_289 & (yr == 2026) & v2_rep_wrong_master_pos).sum())
                legacy_city_v2_all = int((in_289 & (yr == 2026) & cm & v2_rep_wrong_master_pos).sum())
                row["legacy_rid_pos_bug_v2_rep_all_share_pct"] = round(100.0 * legacy_city_v2_all / legacy_nat_v2_all, 4)
            else:
                row["legacy_rid_pos_bug_v2_rep_all_share_pct"] = None
            row.update(city_eqyear_metrics[ad])
            sens_rows.append(row)

sens_df = pd.DataFrame(sens_rows)

# Verify legacy bug shares reproduce prompt's quoted 27.18% / 18.79% and aligned values are exact
r_sy_all = sens_df[(sens_df["city_adcode"] == shs_specs[0][1]) & (sens_df["period"] == "year_2026_partial_all_observed") & (sens_df["slice_id"] == "all_period_rows")].iloc[0]
r_hz_all = sens_df[(sens_df["city_adcode"] == HZ_AD) & (sens_df["period"] == "year_2026_partial_all_observed") & (sens_df["slice_id"] == "all_period_rows")].iloc[0]
assert round(float(r_sy_all["legacy_rid_pos_bug_v2_rep_all_share_pct"]), 2) == 27.18
assert round(float(r_hz_all["legacy_rid_pos_bug_v2_rep_all_share_pct"]), 2) == 18.79
assert r_sy_all["city_raw_identity_n"] == 63_706 and r_hz_all["city_raw_identity_n"] == 30_714
sanya_2026_aligned_stats = {
    "raw_identity_2026": int(r_sy_all["city_raw_identity_n"]), "nat289_raw_2026_denom": int(r_sy_all["nat289_raw_identity_denom_n"]),
    "raw_share_of_nat289_raw_2026_pct": float(r_sy_all["city_raw_identity_share_pct"]),
    "stats_elig_raw_2026": int(r_sy_all["city_stats_elig_n"]), "raw_stats_elig_share_of_nat289_stats_elig_2026_pct": float(r_sy_all["city_stats_elig_share_pct"]),
    "v2_rep_all_2026_aligned": int(r_sy_all["city_v2_rep_n"]), "nat289_v2_rep_all_2026_aligned_denom": int(r_sy_all["nat289_v2_rep_denom_n"]),
    "v2_rep_all_share_of_nat289_v2_rep_all_2026_pct": float(r_sy_all["city_v2_rep_share_pct"]),
    "v2_rep_stats_elig_2026_aligned": int(r_sy_all["city_v2_rep_stats_elig_n"]), "nat289_v2_rep_stats_elig_2026_aligned_denom": int(r_sy_all["nat289_v2_rep_stats_elig_denom_n"]),
    "v2_rep_stats_elig_share_of_nat289_v2_rep_stats_elig_2026_pct": float(r_sy_all["city_v2_rep_stats_elig_share_pct"]),
    "v2_1_rep_all_2026_aligned": int(r_sy_all["city_v2_1_rep_n"]), "v2_1_rep_all_share_of_nat289_v2_1_rep_all_2026_pct": float(r_sy_all["city_v2_1_rep_share_pct"]),
    "v2_rep_retention_rate_of_raw_identity_2026_pct": round(100.0 * int(r_sy_all["city_v2_rep_n"]) / int(r_sy_all["city_raw_identity_n"]), 4),
    "legacy_misaligned_v2_rep_all_2026_share_pct": float(r_sy_all["legacy_rid_pos_bug_v2_rep_all_share_pct"]),
}
hangzhou_2026_aligned_stats = {
    "raw_identity_2026": int(r_hz_all["city_raw_identity_n"]), "nat289_raw_2026_denom": int(r_hz_all["nat289_raw_identity_denom_n"]),
    "raw_share_of_nat289_raw_2026_pct": float(r_hz_all["city_raw_identity_share_pct"]),
    "stats_elig_raw_2026": int(r_hz_all["city_stats_elig_n"]), "raw_stats_elig_share_of_nat289_stats_elig_2026_pct": float(r_hz_all["city_stats_elig_share_pct"]),
    "v2_rep_all_2026_aligned": int(r_hz_all["city_v2_rep_n"]), "nat289_v2_rep_all_2026_aligned_denom": int(r_hz_all["nat289_v2_rep_denom_n"]),
    "v2_rep_all_share_of_nat289_v2_rep_all_2026_pct": float(r_hz_all["city_v2_rep_share_pct"]),
    "v2_rep_stats_elig_2026_aligned": int(r_hz_all["city_v2_rep_stats_elig_n"]), "nat289_v2_rep_stats_elig_2026_aligned_denom": int(r_hz_all["nat289_v2_rep_stats_elig_denom_n"]),
    "v2_rep_stats_elig_share_of_nat289_v2_rep_stats_elig_2026_pct": float(r_hz_all["city_v2_rep_stats_elig_share_pct"]),
    "v2_1_rep_all_2026_aligned": int(r_hz_all["city_v2_1_rep_n"]), "v2_1_rep_all_share_of_nat289_v2_1_rep_all_2026_pct": float(r_hz_all["city_v2_1_rep_share_pct"]),
    "v2_rep_retention_rate_of_raw_identity_2026_pct": round(100.0 * int(r_hz_all["city_v2_rep_n"]) / int(r_hz_all["city_raw_identity_n"]), 4),
    "legacy_misaligned_v2_rep_all_2026_share_pct": float(r_hz_all["legacy_rid_pos_bug_v2_rep_all_share_pct"]),
}
r_sz_all = sens_df[(sens_df["city_adcode"] == shs_specs[2][1]) & (sens_df["period"] == "year_2026_partial_all_observed") & (sens_df["slice_id"] == "all_period_rows")].iloc[0]
shenzhen_2026_aligned_stats = {
    "raw_identity_2026": int(r_sz_all["city_raw_identity_n"]), "raw_share_of_nat289_raw_2026_pct": float(r_sz_all["city_raw_identity_share_pct"]),
    "stats_elig_raw_2026": int(r_sz_all["city_stats_elig_n"]), "raw_stats_elig_share_of_nat289_stats_elig_2026_pct": float(r_sz_all["city_stats_elig_share_pct"]),
    "v2_rep_all_2026_aligned": int(r_sz_all["city_v2_rep_n"]), "v2_rep_all_share_of_nat289_v2_rep_all_2026_pct": float(r_sz_all["city_v2_rep_share_pct"]),
    "v2_rep_stats_elig_2026_aligned": int(r_sz_all["city_v2_rep_stats_elig_n"]), "v2_rep_stats_elig_share_of_nat289_v2_rep_stats_elig_2026_pct": float(r_sz_all["city_v2_rep_stats_elig_share_pct"]),
}

# Macro vs micro fixed-city-weight impact: explicit formulas & distributions
# micro_k = sum_c n_{c,k} / sum_c N_c ; macro_k = (1/|C_pos|) * sum_{c in C_pos} (n_{c,k}/N_c), C_pos={c: N_c>0 in period}.
macro_micro_parts = []
mm_tvd_summary = {}
mm_pops = [
    ("raw_identity_in_289", in_289),
    ("v2_rep_in_289", in_289 & v2_is_rep),
    ("v2_1_rep_in_289", in_289 & v2_1_is_rep),
]
mm_periods_l1 = [
    ("pooled_valid_2005_2026", valid_date),
    ("year_2025_complete", yr == 2025),
    ("year_2026_partial", yr == 2026),
    ("common_city_window_2026_M1_M4", (yr == 2026) & np.isin(mo, common_city_window_months)),
    ("yoy_matched_window_2026_M1_M5", (yr == 2026) & np.isin(mo, yoy_matched_window_months)),
]
years_valid_list = list(range(2005, 2027))

for pop_name, pmask_base in mm_pops:
    for per_name, per_extra in mm_periods_l1:
        msk = pmask_base & per_extra
        idx = np.where(msk)[0]
        # L1 profile
        dfl = pd.DataFrame({"c": mc_cid[idx], "_l1k": np.array([l1_arr[i] if l1_arr[i] is not None else "__MISSING__" for i in idx], dtype=object)})
        c_tot = dfl.groupby("c").size()
        C_pos = sorted(c_tot[c_tot > 0].index.tolist())
        ct = dfl.groupby(["c", "_l1k"], sort=False).size().unstack(fill_value=0).reindex(index=C_pos, columns=L1_CATS_ALL, fill_value=0)
        city_sh = ct.div(ct.sum(axis=1), axis=0)
        macro_sh = city_sh.mean(axis=0)
        micro_cnt = ct.sum(axis=0)
        micro_sh = micro_cnt / micro_cnt.sum()
        assert abs(float(macro_sh.sum()) - 1.0) < 1e-12 and abs(float(micro_sh.sum()) - 1.0) < 1e-12
        tvd = float(0.5 * np.abs(macro_sh - micro_sh).sum())
        mm_tvd_summary[f"{pop_name}|{per_name}|l1_profile"] = {
            "n_cities_in_macro": len(C_pos), "all_289_positive_in_period": len(C_pos) == 289,
            "micro_total_rows": int(micro_cnt.sum()), "l1_tvd": round(tvd, 6), "l1_max_abs_diff_pp": round(float(100.0 * np.max(np.abs(macro_sh - micro_sh))), 4),
        }
        for cat in L1_CATS_ALL:
            macro_micro_parts.append({
                "pop_scope": pop_name, "period": per_name, "profile_type": "l1_profile", "category": cat,
                "category_name": ("未标注/缺失" if cat == "__MISSING__" else L1_MAP.get(cat, cat)),
                "micro_n": int(micro_cnt[cat]), "micro_total_n": int(micro_cnt.sum()),
                "micro_share_pct": round(100.0 * float(micro_sh[cat]), 6), "macro_share_pct": round(100.0 * float(macro_sh[cat]), 6),
                "macro_minus_micro_pp": round(100.0 * float(macro_sh[cat] - micro_sh[cat]), 6),
                "n_cities_in_macro": len(C_pos), "tvd_of_profile": round(tvd, 6),
                "formula": "micro = pooled rows share; macro = equal mean of per-city shares over cities with N_c>0 in period (sums to 100%)",
            })
        # Year profile only for pooled all-valid-years period (meaningful multi-year distribution)
        if per_name == "pooled_valid_2005_2026":
            dfy = pd.DataFrame({"c": mc_cid[idx], "y": yr[idx]})
            cy = dfy.groupby(["c", "y"], sort=False).size().unstack(fill_value=0).reindex(index=C_pos, columns=years_valid_list, fill_value=0)
            ysh = cy.div(cy.sum(axis=1), axis=0)
            y_macro = ysh.mean(axis=0)
            y_micro_cnt = cy.sum(axis=0)
            y_micro = y_micro_cnt / y_micro_cnt.sum()
            assert abs(float(y_macro.sum()) - 1.0) < 1e-12
            ytvd = float(0.5 * np.abs(y_macro - y_micro).sum())
            mm_tvd_summary[f"{pop_name}|{per_name}|year_profile"] = {
                "n_cities_in_macro": len(C_pos), "all_289_positive_in_period": len(C_pos) == 289,
                "micro_total_rows": int(y_micro_cnt.sum()), "year_profile_tvd": round(ytvd, 6), "year_profile_max_abs_diff_pp": round(float(100.0 * np.max(np.abs(y_macro - y_micro))), 4),
            }
            for yv in years_valid_list:
                macro_micro_parts.append({
                    "pop_scope": pop_name, "period": per_name, "profile_type": "year_profile", "category": str(yv),
                    "category_name": str(yv), "micro_n": int(y_micro_cnt[yv]), "micro_total_n": int(y_micro_cnt.sum()),
                    "micro_share_pct": round(100.0 * float(y_micro[yv]), 6), "macro_share_pct": round(100.0 * float(y_macro[yv]), 6),
                    "macro_minus_micro_pp": round(100.0 * float(y_macro[yv] - y_micro[yv]), 6),
                    "n_cities_in_macro": len(C_pos), "tvd_of_profile": round(ytvd, 6),
                    "formula": "micro = pooled rows year share; macro = equal mean of per-city year shares over cities with N_c>0 in period (sums to 100%)",
                })

macro_micro_df = pd.DataFrame(macro_micro_parts)
# Attach macro/micro summary columns onto sensitivity CSV for national comparison convenience
tvd_lookup = {k: v for k, v in mm_tvd_summary.items()}
sens_df["nat289_macro_micro_l1_tvd_raw_pooled"] = tvd_lookup["raw_identity_in_289|pooled_valid_2005_2026|l1_profile"]["l1_tvd"]
sens_df["nat289_macro_micro_l1_tvd_v2rep_pooled"] = tvd_lookup["v2_rep_in_289|pooled_valid_2005_2026|l1_profile"]["l1_tvd"]
sens_df["nat289_macro_micro_l1_tvd_v21rep_pooled"] = tvd_lookup["v2_1_rep_in_289|pooled_valid_2005_2026|l1_profile"]["l1_tvd"]
sens_df["nat289_macro_micro_year_tvd_raw_pooled"] = tvd_lookup["raw_identity_in_289|pooled_valid_2005_2026|year_profile"]["year_profile_tvd"]
sens_df["nat289_macro_micro_year_tvd_v2rep_pooled"] = tvd_lookup["v2_rep_in_289|pooled_valid_2005_2026|year_profile"]["year_profile_tvd"]

# Per-city monthly 2026 series and structural interpretation
shs_2026_monthly = {}
for sname, ad in shs_specs:
    cm26 = (mc_cid == ad) & (yr == 2026) & in_289
    shs_2026_monthly[sname] = {
        "adcode": ad, "monthly_raw_elig_2026": {str(m): int((cm26 & elig & (mo == m)).sum()) for m in range(1, 13)},
        "monthly_v2_rep_all_2026_aligned": {str(m): int((cm26 & v2_is_rep & (mo == m)).sum()) for m in range(1, 13)},
        "active_months_2026_with_gt0_raw_elig": [m for m in range(1, 13) if int((cm26 & elig & (mo == m)).sum()) > 0],
        "city_total_2026_raw_elig_in_289": int((cm26 & elig).sum()),
    }

sanya_c4_raw = int(cs4.loc[shs_specs[0][1], "raw_identity_rows"])
sanya_c4_v2 = int(cs4.loc[shs_specs[0][1], "v2_rep_rows"])
sanya_c1_raw = int(cs1.loc[shs_specs[0][1], "raw_identity_rows"])

legacy_bug_audit = {
    "root_cause": "p10_anomaly_screen_shared_doc.py lines 55-62 built is_v2_rep indexed by canonical rid_idx, then line 67-69 combined it with master_compact row-order masks (in_289, yr) WITHOUT mapping rid_idx back to master message_id positions. Because master_compact row i != rid_idx i on 4,582,546 of 4,582,548 rows, V2 representative masks were scrambled relative to cities/dates.",
    "master_row_i_differs_from_rid_i_count": int((rid_idx_mc != mc_pos_arr).sum()),
    "true_message_id_aligned_v2_is_rep_sum": int(v2_is_rep.sum()),
    "wrong_assumption_2026_in_289_elig_v2_rep": int(((yr == 2026) & in_289 & elig & v2_rep_wrong_master_pos).sum()),
    "correct_message_id_aligned_2026_in_289_elig_v2_rep": 129_223,
    "reproduced_quoted_legacy_shares_pct": {
        "sanya_2026_v2_rep_all_share_legacy": sanya_2026_aligned_stats["legacy_misaligned_v2_rep_all_2026_share_pct"],
        "hangzhou_2026_v2_rep_all_share_legacy": hangzhou_2026_aligned_stats["legacy_misaligned_v2_rep_all_2026_share_pct"],
    },
    "impact_on_existing_anomaly_outputs": "Only raw_elig_289 masks in that earlier script (e.g. 173,219 and Sanya 36.7777% / Hangzhou 17.7313% raw shares) are unaffected by V2 mask misalignment; all v2_rep_289 columns of out_anomaly_screen must NOT be cited on 12-30 and must be replaced by message_id-aligned values in this research base.",
    "raw_identity_numbers_unaffected_by_bug": True,
}

late_2026_ads_check = []
for _m in range(7, 12):
    _vc_m = pd.Series(mc_cid[(yr == 2026) & (mo == _m) & in_289 & elig]).value_counts()
    assert len(_vc_m) == 1
    late_2026_ads_check.append(str(_vc_m.index[0]))
assert len(set(late_2026_ads_check)) == 1
late_2026_single_city_ad = late_2026_ads_check[0]
late_2026_single_city_name = CITY289_NAME.get(late_2026_single_city_ad, late_2026_single_city_ad)
late_2026_m7_m11_counts = [int((in_289 & elig & (yr == 2026) & (mo == _m) & (mc_cid == late_2026_single_city_ad)).sum()) for _m in range(7, 12)]
assert late_2026_single_city_ad == "130200" and late_2026_m7_m11_counts == [52, 89, 64, 78, 78]
late_city_m7_m11_text = f"{late_2026_single_city_name} {late_2026_single_city_ad}: M7={late_2026_m7_m11_counts[0]}, M8={late_2026_m7_m11_counts[1]}, M9={late_2026_m7_m11_counts[2]}, M10={late_2026_m7_m11_counts[3]}, M11={late_2026_m7_m11_counts[4]} stats-elig raw"

sens_summary_json = {
    "label_version": LABEL_VERSION,
    "primary_city_assignment_for_sensitivity": "master_compact original in_289 / city_id (same city set for C1 and C2 so raw and V2-rep denominators share exact city assignment); Sanya also has 16 UNKNOWN rows recovered in geo A / C4 (Sanya C4 raw = %d vs C1 raw = %d; Sanya C4 V2 rep = %d)." % (sanya_c4_raw, sanya_c1_raw, sanya_c4_v2),
    "archive_date_coverage_and_2026_cutoff_finding": {
        "global_min_effective_post_date": ARCHIVE_MIN_EFF_DATE, "global_max_effective_post_date": ARCHIVE_MAX_EFF_DATE,
        "snapshot_reference_date": "2026-12-26", "date_policy_cutoff_label": DATE_POLICY_CUTOFF_LABEL,
        "2026_coverage_is_NOT_full_through_December": True,
        "2026_m6_cliff_and_m7_m11_single_city": f"Months 7-11 of 2026 have rows from only 1 city ({late_city_m7_m11_text}); M12=0; M6 collapses to 3,489 (12.11% [12.1095%] of 2025 M6, 30 active cities vs 250 peak in M1).",
        "literal_months_covered_by_ge_90pct_of_all_289_cities_2026": literal_90_of_all_289_months,
        "why_relative_window_used": "No single month of 2026 has >=90% of all 289 cities active (max active cities in a month is 250/289=86.51% in M1). Derived common-city window = months with active stats-elig city count >= 90% of 2026 peak monthly active-city count (0.90*250=225), yielding months [1,2,3,4]. Separately derived matched-YoY window = M1-M5 (K=5, first month <50% of prior-year volume is M6 at 12.1095% / 12.11%).",
        "known_reference_verification": {
            "2025_M1_M5_in_289_stats_elig_raw": 116_887, "2026_M1_M5_in_289_stats_elig_raw": 169_369,
            "2026_M1_M5_share_of_full_2026_173219_pct": m15_2026_share_of_full_2026_173219_pct,
            "2026_full_observed_in_289_stats_elig_raw": 173_219,
            "yoy_growth_M1_M5_2026_vs_2025_stats_elig_raw_pct": round(100.0 * (169_369 - 116_887) / 116_887, 4),
        },
    },
    "legacy_alignment_bug_audit": legacy_bug_audit,
    "correct_aligned_2026_headline_comparison": {
        "三亚": sanya_2026_aligned_stats, "杭州": hangzhou_2026_aligned_stats, "深圳": shenzhen_2026_aligned_stats,
        "national_289_2026_reference_totals": {
            "in_289_raw_identity_2026": int((in_289 & (yr == 2026)).sum()),
            "in_289_stats_elig_raw_2026": 173_219,
            "in_289_v2_rep_all_2026_aligned": int((in_289 & (yr == 2026) & v2_is_rep).sum()),
            "in_289_v2_rep_stats_elig_2026_aligned": 129_223,
            "in_289_v2_1_rep_all_2026_aligned": int((in_289 & (yr == 2026) & v2_1_is_rep).sum()),
            "in_289_v2_1_rep_stats_elig_2026_aligned": 128_754,
            "v2_1_vs_v2_note": "Global V2.1 net rep delta vs V2 = +55 (2,667,277 vs 2,667,222), but on in_289 & elig & year==2026 V2.1 has 128,754 vs V2 129,223 (-469) due to best-rep switches in mixed-elig clusters (all 16,829 mixed-elig clean clusters switch/choose best info rep; 0 cross-city clusters).",
        },
    },
    "what_changes_after_dedup_vs_what_persists_structurally": {
        "sanya": f"Structural, NOT a dedupe artifact: Sanya 2026 raw stats-elig share of national 289 raw stats-elig = {sanya_2026_aligned_stats['raw_stats_elig_share_of_nat289_stats_elig_2026_pct']:.4f}% (63,706/173,219); after V2 dedup (message_id aligned) its V2-rep share is {sanya_2026_aligned_stats['v2_rep_all_share_of_nat289_v2_rep_all_2026_pct']:.4f}% of V2-rep-all 2026 and {sanya_2026_aligned_stats['v2_rep_stats_elig_share_of_nat289_v2_rep_stats_elig_2026_pct']:.4f}% of V2-rep-elig 2026 (129,223), because Sanya's 2026 V2-rep retention rate is {sanya_2026_aligned_stats['v2_rep_retention_rate_of_raw_identity_2026_pct']:.2f}% (every Sanya 2026 row is a V2 rep). Sensitivity subsets (windows/platform diversification) do NOT remove Sanya's structural concentration; never artificially delete or rebalance.",
        "hangzhou": f"Dedup-sensitive: Hangzhou 2026 raw stats-elig share = {hangzhou_2026_aligned_stats['raw_stats_elig_share_of_nat289_stats_elig_2026_pct']:.4f}% (30,714/173,219), but after V2 dedup its aligned V2-rep share drops to {hangzhou_2026_aligned_stats['v2_rep_all_share_of_nat289_v2_rep_all_2026_pct']:.4f}% (V2-rep-all denom) / {hangzhou_2026_aligned_stats['v2_rep_stats_elig_share_of_nat289_v2_rep_stats_elig_2026_pct']:.4f}% (V2-rep-stats-elig denom 129,223), V2 retention {hangzhou_2026_aligned_stats['v2_rep_retention_rate_of_raw_identity_2026_pct']:.2f}% — substantial parallel-copy/duplicate ingestion in Hangzhou 2026 inflates the raw share and is removed by dedup. The earlier quoted 18.79% was a rid-position misalignment artifact, not the true V2 share.",
        "shenzhen": f"Shenzhen 2026 raw stats-elig share = {shenzhen_2026_aligned_stats['raw_stats_elig_share_of_nat289_stats_elig_2026_pct']:.4f}%; aligned V2-rep share = {shenzhen_2026_aligned_stats['v2_rep_all_share_of_nat289_v2_rep_all_2026_pct']:.4f}% (V2-rep-all) / {shenzhen_2026_aligned_stats['v2_rep_stats_elig_share_of_nat289_v2_rep_stats_elig_2026_pct']:.4f}% (V2-rep-stats-elig). No artificial rebalancing applied.",
    },
    "sanya_2026_city_assignment_c4_vs_c1": {
        "c1_orig_289_raw_identity_sanya": sanya_c1_raw, "c4_geo_ext329_raw_identity_sanya_incl_16_unknown_recovered": sanya_c4_raw,
        "c4_sanya_v2_rep_rows": sanya_c4_v2, "difference_16_unknown_rows_recovered_to_460200": sanya_c4_raw - sanya_c1_raw,
    },
    "target_city_2026_monthly_series": shs_2026_monthly,
    "window_derivation": {
        "yoy_matched_window_months_K5": yoy_matched_window_months, "common_city_90pct_of_peak_window_months": common_city_window_months,
        "literal_90pct_of_all_289_cities_months_2026": literal_90_of_all_289_months,
        "peak_active_cities_2026_stats_elig": peak_active_289, "threshold_90pct_of_peak": threshold_90peak,
    },
    "multi_platform_diversity_by_period": sens_period_diversity_info,
    "macro_micro_fixed_city_weight": {
        "micro_formula": "P_micro(k) = sum_c n_{c,k} / sum_c N_c (pooled row weighting)",
        "macro_formula": "P_macro(k) = (1/|C_pos|) * sum_{c in C_pos} (n_{c,k}/N_c) over C_pos = {cities with N_c>0 in period}; equal city weight, sums to 100%. Year profile uses identical formula with year bins.",
        "equal_year_weight_city_share_formula": "mean_y (n_{c,y}/N_{nat,y}) for y=2005..2025 complete years vs pooled sum_y n_{c,y}/sum_y N_{nat,y}",
        "tvd_summary": mm_tvd_summary,
        "full_distributions_csv": "macro_micro_distribution_impact.csv",
    },
    "no_artificial_deletion_statement": "All multi-platform and fixed-window slices are sensitivity filters computed on the fly; none of the 4 base tables or mapping parquet deletes or reweights any underlying row.",
}
with open(OUT / "sanya_hangzhou_shenzhen_sensitivity_summary.json", "w", encoding="utf-8") as f:
    json.dump(sens_summary_json, f, ensure_ascii=False, indent=2, default=jdefault)
log("five-city and Sanya/Hangzhou/Shenzhen sensitivity tables computed (legacy 27.18%/18.79% bug reproduced & correct aligned values verified)")

# ---------------- Special 3: 337 reconciliation & 520 residual accounting ----------------
assert all(x is None or x in set(PREF337_ADS) for x in unk_rec_ad)
c4_ad_by_row = c4_city_adcode  # non-null on A+B (4,582,028 rows), None on 520 residual

# Master raw city_id counts per adcode (original identity before any geo recovery)
mc_cid_vc = pd.Series(mc_cid).value_counts().to_dict()
unk_rec_raw_vc = {str(k): int(v) for k, v in unk_rec_counts.items()}
# Compute recoverable UNKNOWN V2 rep / elig counts per ad via vectorized frame over UNKNOWN rows
unk_idx_all = np.where(unk_mask)[0]
unk_rec_valid_ad_mask = np.array([unk_rec_ad[i] is not None for i in unk_idx_all], dtype=bool)
u_rec_idx = unk_idx_all[unk_rec_valid_ad_mask]
u_rec_ad_arr = np.array([unk_rec_ad[i] for i in u_rec_idx], dtype=object)
urec_df = pd.DataFrame({
    "adcode": u_rec_ad_arr, "v2r": v2_is_rep[u_rec_idx].astype(np.int64), "v21r": v2_1_is_rep[u_rec_idx].astype(np.int64),
    "el": elig[u_rec_idx].astype(np.int64), "v2el": (v2_is_rep[u_rec_idx] & elig[u_rec_idx]).astype(np.int64),
})
urec_g = urec_df.groupby("adcode", sort=True).agg(unk_v2_rep=("v2r", "sum"), unk_v2_1_rep=("v21r", "sum"), unk_elig=("el", "sum"), unk_v2_elig=("v2el", "sum")).to_dict("index")
assert int(urec_df["v2r"].sum()) == 189_792  # 189,693 EXT non289 + 99 in-289 units = 189,792

# Aggregates over all C4 assigned rows by extended adcode (= c4_city_adcode)
c4_assigned_idx = np.where(np.array([x is not None for x in c4_ad_by_row], dtype=bool))[0]
assert len(c4_assigned_idx) == 4_582_028
c4a_df = pd.DataFrame({
    "adcode": np.array([c4_ad_by_row[i] for i in c4_assigned_idx], dtype=object),
    "valid_n": valid_date[c4_assigned_idx].astype(np.int64), "elig_n": elig[c4_assigned_idx].astype(np.int64),
    "v2r_n": v2_is_rep[c4_assigned_idx].astype(np.int64), "v21r_n": v2_1_is_rep[c4_assigned_idx].astype(np.int64),
    "v2el_n": (v2_is_rep[c4_assigned_idx] & elig[c4_assigned_idx]).astype(np.int64),
    "v21el_n": (v2_1_is_rep[c4_assigned_idx] & elig[c4_assigned_idx]).astype(np.int64),
})
c4a_g = c4a_df.groupby("adcode", sort=True).sum().to_dict("index")
assert sum(v["v2r_n"] for v in c4a_g.values()) == 2_666_702

ben_in289_ads = set(ben_in289["rec_ad"])
missing48_ads = set(PREF337_ADS) - CITY289_ADS
assert len(missing48_ads) == 48 and B_40_ADS.issubset(missing48_ads)
zero8_ads = missing48_ads - B_40_ADS
assert len(zero8_ads) == 8

# Subtle cross-check: exact full-name match alone finds 37 non-289 non-zero units; 3 more (湘潭/衡阳/邵阳) come from short names
exact_full_scn_vc = pd.Series(scn_arr[unk_mask]).value_counts().to_dict()
short_name_only_recovered_ads = sorted([ad for ad in B_40_ADS if int(exact_full_scn_vc.get(AD_TO_NAME337[ad], 0)) == 0])
assert len(short_name_only_recovered_ads) == 3 and set(short_name_only_recovered_ads) == {"430300", "430400", "430500"}
short_name_only_details = []
for ad in short_name_only_recovered_ads:
    nm_full = AD_TO_NAME337[ad]
    sh = nm_full[:-1] if nm_full.endswith("市") else nm_full
    n_short = int(exact_full_scn_vc.get(sh, 0))
    short_name_only_details.append({"adcode": ad, "city_name": nm_full, "exact_full_name_source_city_name_rows": 0, "short_name": sh, "short_name_source_city_name_rows": n_short})
    assert n_short == unk_rec_raw_vc[ad]

rec_cats_order = ["IN_289", "ALREADY_IN_289_WITH_UNKNOWN_ROWS_5", "RECOVERABLE_NON_289_40", "ZERO_ROWS_MISSING_8"]
recon_rows = []
for ad in sorted(PREF337_ADS):
    in289_u = ad in CITY289_ADS
    in_b = ad in B_40_ADS
    mc_raw_n = int(mc_cid_vc.get(ad, 0)) if in289_u else 0
    # assert non-289 master city_id never assigned to this non-289 ad
    assert (mc_raw_n > 0) == in289_u
    n_unk_rec = int(unk_rec_raw_vc.get(ad, 0))
    if in_b:
        cat = "RECOVERABLE_NON_289_40"
    elif in289_u and n_unk_rec > 0:
        cat = "ALREADY_IN_289_WITH_UNKNOWN_ROWS_5"
    elif (not in289_u) and n_unk_rec == 0:
        cat = "ZERO_ROWS_MISSING_8"
    else:
        cat = "IN_289"
    uinfo = urec_g.get(ad, {})
    ainfo = c4a_g.get(ad, {})
    raw_total = mc_raw_n + n_unk_rec
    row = {
        "adcode": ad, "city_name": CITY_AD_TO_NAME_DISPLAY.get(ad, AD_TO_NAME337[ad]), "standard_pref_name": AD_TO_NAME337[ad],
        "province": CITY289_PROV.get(ad, AD_TO_PROV337.get(ad, "")),
        "in_official_289": in289_u, "in_ext329": bool(in289_u or in_b), "in_337": True,
        "category": cat,
        "reconciliation_group_289_view": ("IN_OFFICIAL_289_289" if in289_u else "MISSING_FROM_289_48"),
        "master_city_id_raw_rows": mc_raw_n,
        "unknown_recoverable_raw_rows": n_unk_rec,
        "raw_rows": raw_total,
        "valid_date_rows": int(ainfo.get("valid_n", 0)),
        "stats_elig_rows": int(ainfo.get("elig_n", 0)),
        "v2_rep_rows": int(ainfo.get("v2r_n", 0)),
        "v2_1_rep_rows": int(ainfo.get("v21r_n", 0)),
        "stats_elig_v2_rep_rows": int(ainfo.get("v2el_n", 0)),
        "stats_elig_v2_1_rep_rows": int(ainfo.get("v21el_n", 0)),
        "unknown_recoverable_v2_rep_rows": int(uinfo.get("unk_v2_rep", 0)),
        "candidate_city_key_in_ext329": (ad if in289_u else (f"EXT_{ad}" if in_b else None)),
        "stats_elig_v2_rep_formula": "count(stats_elig==True AND v2_is_rep==True) on extended-assigned identity rows of this prefecture unit (master original 289 rows + UNKNOWN rows recovered by d04 rule for this ad)",
        "in_289_unknown_recovery_group_label": ("已入列289且有UNKNOWN可归入记录5单位" if cat == "ALREADY_IN_289_WITH_UNKNOWN_ROWS_5" else ("已入列289其余284单位" if in289_u else ("未入列289但UNKNOWN可恢复40单位" if cat == "RECOVERABLE_NON_289_40" else "未入列289且库内无可恢复记录8单位"))),
    }
    assert row["valid_date_rows"] <= row["raw_rows"] and row["stats_elig_rows"] <= row["raw_rows"]
    assert row["v2_rep_rows"] <= row["raw_rows"] and row["stats_elig_v2_rep_rows"] <= row["v2_rep_rows"]
    # Cross-check raw_rows, valid_date_rows, stats_elig_rows and v2_rep_rows vs C4 base city summary
    c4_cs_row = cs4.loc[ad] if ad in cs4.index else None
    c4_raw_chk = int(c4_cs_row["raw_identity_rows"]) if c4_cs_row is not None else 0
    c4_v2_chk = int(c4_cs_row["v2_rep_rows"]) if c4_cs_row is not None else 0
    assert row["raw_rows"] == c4_raw_chk and row["v2_rep_rows"] == c4_v2_chk
    assert row["valid_date_rows"] == (int(c4_cs_row["valid_date_rows"]) if c4_cs_row is not None else 0)
    assert row["stats_elig_rows"] == (int(c4_cs_row["stats_eligible_rows"]) if c4_cs_row is not None else 0)
    row["c4_base_raw_identity_rows_check_equal"] = c4_raw_chk
    recon_rows.append(row)

recon_df = pd.DataFrame(recon_rows)
cat_vc = recon_df["category"].value_counts().to_dict()
assert cat_vc == {"IN_289": 284, "ALREADY_IN_289_WITH_UNKNOWN_ROWS_5": 5, "RECOVERABLE_NON_289_40": 40, "ZERO_ROWS_MISSING_8": 8}
assert int(recon_df["in_official_289"].sum()) == 289 and int(recon_df["in_ext329"].sum()) == 329
assert int((~recon_df["in_official_289"]).sum()) == 48
assert set(recon_df.loc[recon_df["category"] == "ALREADY_IN_289_WITH_UNKNOWN_ROWS_5", "adcode"]) == ben_in289_ads
assert set(recon_df.loc[recon_df["category"] == "ZERO_ROWS_MISSING_8", "adcode"]) == zero8_ads
assert int(recon_df["master_city_id_raw_rows"].sum()) == 4_357_866
assert int(recon_df["unknown_recoverable_raw_rows"].sum()) == 224_162
assert int(recon_df["raw_rows"].sum()) == 4_582_028 and int(recon_df["raw_rows"].sum()) + 520 == N

# Cross-check against geo_extended_registry_329_candidates.csv row-for-row
reg329_chk = reg329_ref.copy()
c4_key_counts = c4_bdf.groupby("candidate_city_key").agg(key_raw=("year", "size"), key_v2rep=("v2_is_rep", "sum")).to_dict("index")
for _, rr in reg329_chk.iterrows():
    kk = rr["candidate_city_key"]
    assert kk in c4_key_counts and int(c4_key_counts[kk]["key_raw"]) == int(rr["identity_rows"]) and int(c4_key_counts[kk]["key_v2rep"]) == int(rr["v2_rep_rows"])
reg329_ref_check_passed = True

# Residual 520 explicit breakdown (never silently dropped)
res_idx = np.where(part_C_mask)[0]
assert len(res_idx) == 520
res_by_scn = pd.DataFrame({
    "source_city_name": [scn_arr[i] if scn_arr[i] != "" else "__EMPTY_SOURCE_CITY_NAME__" for i in res_idx],
    "_v2": v2_is_rep[res_idx].astype(np.int64), "_v21": v2_1_is_rep[res_idx].astype(np.int64),
    "_el": elig[res_idx].astype(np.int64), "_vd": valid_date[res_idx].astype(np.int64),
}).groupby("source_city_name", sort=False).agg(
    raw_identity_rows=("source_city_name", "size"), v2_rep_rows=("_v2", "sum"), v2_1_rep_rows=("_v21", "sum"),
    stats_elig_rows=("_el", "sum"), valid_date_rows=("_vd", "sum"),
).reset_index().sort_values("raw_identity_rows", ascending=False).reset_index(drop=True)
assert int(res_by_scn["raw_identity_rows"].sum()) == 520
res_by_scn.to_csv(OUT / "residual_520_by_source_city_name.csv", index=False, encoding="utf-8-sig")

residual_520_summary = {
    "unassigned_residual_unknown_identity_rows": int(part_C_mask.sum()),
    "v2_rep_rows_among_residual": int((part_C_mask & v2_is_rep).sum()),
    "v2_1_rep_rows_among_residual": int((part_C_mask & v2_1_is_rep).sum()),
    "stats_elig_rows_among_residual": int((part_C_mask & elig).sum()),
    "valid_date_rows_among_residual": int((part_C_mask & valid_date).sum()),
    "residual_in_C1_raw_289": 0, "residual_in_C2_base": 0, "residual_in_C3_base": 0, "residual_in_C4_base_329_units": 0,
    "residual_present_in_identity_to_rep_mapping_all": True,
    "top_source_city_names_among_520": {str(r["source_city_name"]): int(r["raw_identity_rows"]) for _, r in res_by_scn.head(15).iterrows()},
    "explanation": "520 rows have master city_id=='UNKNOWN' (in_289=False) and their source_city_name (and all-null record_city_name) could not be uniquely mapped to any of the 337 standard prefecture units under d04 exact rules. Kept 100% in identity_to_rep_mapping_all.parquet with assigned_partition='C_RESIDUAL_UNASSIGNED_520' and reported in residual_520_by_source_city_name.csv; never forced into 329 cities.",
}

city_recon_summary = {
    "source_of_337_standard_prefecture_list": {
        "file": "configs/collection_phase9/city_lookup.json (identical sha256 verified for repo copy and AutoDL p93 copy)",
        "sha256": input_sha256_before["city_lookup.json"],
        "filter_rule_exact": "exclude prefectures whose adcode starts with ('71','81','82','4690','6590') or whose name is in ('济源市','仙桃市','潜江市','天门市','神农架林区') -> exactly 337 standard prefecture units",
        "cross_check_files": [
            "extra_337_prefecture_reconciliation.csv from s05a (337/337 adcode set match, 289 in-list flags 100% match)",
            "input/ref/city289_meta.json (289 keys == pref_adcode_to_official_report_id.json keys == values; reporting_city_id == prefecture adcode identity for all 289)",
            "input/geo/geo_extended_registry_329_candidates.csv (329/329 identity_rows and v2_rep_rows match our computed C4 counts 100%)",
        ],
    },
    "exact_337_289_48_40_5_8_arithmetic": {
        "standard_prefectures_total": 337,
        "in_official_289_count": 289,
        "missing_from_official_289_count": 48,
        "missing_48_decomposition": {"recoverable_non_289_40": 40, "zero_rows_missing_8": 8},
        "why_category_counts_are_284_plus_5_plus_40_plus_8": {
            "IN_289": 284,
            "ALREADY_IN_289_WITH_UNKNOWN_ROWS_5": 5,
            "note_on_5_category": "The 5 ALREADY_IN_289_WITH_UNKNOWN_ROWS_5 units ARE inside official 289 (so in_official_289=True and in_ext329=True, count toward 289 not 48). They are shown as a separate category from plain IN_289 (284 units) to highlight their UNKNOWN-bucket recovery rows; 284+5 = 289 official units.",
            "RECOVERABLE_NON_289_40": 40,
            "ZERO_ROWS_MISSING_8": 8,
            "sum_categories": 337,
        },
        "45_units_table_vs_48_missing_distinction": {
            "45_candidate_units_in_benefit_csv": "40 non-289 recoverable + 5 ALREADY in 289 = 45 (never 289+45=334; 329 = 289 + 40)",
            "unknown_rows_mapped_total_224162": "224,046 rows -> 40 non-289 EXT units + 116 rows -> 5 already-in-289 units = 224,162 UNKNOWN rows recovered",
            "unknown_bucket_total_rows_224682": "224,162 recoverable + 520 unassigned residual = 224,682 master UNKNOWN city_id rows",
            "v2_rep_from_unknown_rows": "189,693 V2 reps on 40 EXT units + 99 V2 reps on 5 already-in-289 units = 189,792 V2 reps from UNKNOWN; residual 520 rows all V2 reps (assert: see residual summary)",
        },
        "already_in_289_5_units_detail": geo45_in289_assigned_by_city,
        "zero_row_missing_8_units_detail": [
            {"adcode": ad, "city_name": AD_TO_NAME337[ad], "province": AD_TO_PROV337.get(ad, ""), "raw_rows": 0}
            for ad in sorted(zero8_ads)
        ],
        "zero_row_missing_8_includes_harbin_note": "哈尔滨市 (230100) is among the 8 zero-record missing standard units: 0 master rows and 0 UNKNOWN-recoverable rows in this historical archive, so its extended-329 rows are 0 and it is also absent from C1/C2 (in_289).",
        "why_40_not_37_in_exact_cityname_check": {
            "explanation": "Exact match of source_city_name to full pref_clean name finds non-zero for only 37 of the 40 recoverable non-289 units; the other 3 (湘潭市430300, 衡阳市430400, 邵阳市430500) are recovered via unique short names ('湘潭','衡阳','邵阳') in source_city_name using d04 short2ad mapping. Their exact full-name source_city_name rows are 0 but short-name rows equal full unit totals.",
            "units": short_name_only_details,
        },
    },
    "category_counts": cat_vc,
    "category_raw_rows_sums": {c: int(recon_df.loc[recon_df["category"] == c, "raw_rows"].sum()) for c in rec_cats_order},
    "category_v2_rep_sums": {c: int(recon_df.loc[recon_df["category"] == c, "v2_rep_rows"].sum()) for c in rec_cats_order},
    "column_formulas": {
        "master_city_id_raw_rows": "count of master rows with original city_id == adcode (289 units only; 0 for all 48 non-289 units)",
        "unknown_recoverable_raw_rows": "count of master UNKNOWN city_id rows whose source_city_name uniquely maps to this adcode under exact d04 rule",
        "raw_rows": "master_city_id_raw_rows + unknown_recoverable_raw_rows == C4 base raw_identity_rows for this city_adcode (verified 337/337)",
        "stats_elig_v2_rep_rows": "count of rows in this extended-assigned set with stats_elig (elig) == True AND v2_is_rep == True (not V2 rep count alone; v2_rep_rows column given separately)",
    },
    "conservation_totals": {
        "sum_master_city_id_raw_rows_over_337": int(recon_df["master_city_id_raw_rows"].sum()),
        "sum_unknown_recoverable_raw_rows_over_337": int(recon_df["unknown_recoverable_raw_rows"].sum()),
        "sum_raw_rows_over_337_equals_C4_329_raw_rows": int(recon_df["raw_rows"].sum()),
        "residual_520_unassigned_rows_not_in_329": 520,
        "sum_plus_residual_equals_4582548": int(recon_df["raw_rows"].sum()) + 520,
        "three_partition_geo_conservation": {"A_geo_289_assigned": n_A, "B_40_ext_non289_assigned": n_B, "C_unassigned_residual": n_C, "sum": n_A + n_B + n_C},
        "A_vs_master_in_289_bridge": "A (geo 289 assigned) 4,357,982 = master original in_289 raw 4,357,866 + 116 UNKNOWN rows reassigned to 5 already-in-289 units. C1/C2/C3 use master original in_289 city_id; C4 uses geo assigned A+B (includes the 116 rows).",
    },
    "residual_520_summary": residual_520_summary,
    "geo_extended_registry_329_cross_check_100pct_passed": reg329_ref_check_passed,
}
assert residual_520_summary["v2_rep_rows_among_residual"] == 520  # cited V2 rep count on residual verified
city_recon_summary["exact_337_289_48_40_5_8_arithmetic"]["45_units_table_vs_48_missing_distinction"]["v2_rep_from_unknown_rows"] += " Confirmed: residual 520 rows have V2 rep sum = 520 (all kept)."

with open(OUT / "city_reconciliation_summary.json", "w", encoding="utf-8") as f:
    json.dump(city_recon_summary, f, ensure_ascii=False, indent=2, default=jdefault)
log("337 reconciliation table & summary verified (284+5+40+8=337, 289 official, 329 ext, 48 missing=40+8, A+B+C conservation)")


# ---------------- Write all aggregated CSVs & dataset overall summary ----------------
dataset_overall_rows = []
for ds in DS_ORDER:
    bdf = base_stats_inputs[ds]
    cs = ds_city_frames[ds]
    a_n = ds_national_annual_frames[ds]
    a26 = a_n[a_n["year"] == 2026].iloc[0]
    exp_c = expected_cities_for(ds)
    raw_sum_all = int(cs["raw_identity_rows"].sum())
    assert raw_sum_all == base_universe_total_meta[ds]["universe_rows"]
    assert int(cs["base_table_rows"].sum()) == base_file_meta[ds]["rows"]
    assert int(cs["v2_rep_rows"].sum()) == base_file_meta[ds]["v2_is_rep_sum_on_base_rows"]
    dataset_overall_rows.append({
        "dataset": ds, "ds": DS_SHORT[ds], "base_table_parquet": f"base_{ds}.parquet",
        "base_table_rows": base_file_meta[ds]["rows"],
        "raw_identity_rows": raw_sum_all, "valid_date_rows": int(cs["valid_date_rows"].sum()),
        "invalid_or_missing_date_rows": int(cs["invalid_or_missing_date_rows"].sum()),
        "stats_eligible_rows": int(cs["stats_eligible_rows"].sum()),
        "v2_rep_rows": int(cs["v2_rep_rows"].sum()), "v2_1_rep_rows": int(cs["v2_1_rep_rows"].sum()),
        "v2_rep_stats_elig_rows": int(cs["v2_rep_stats_elig_rows"].sum()), "v2_1_rep_stats_elig_rows": int(cs["v2_1_rep_stats_elig_rows"].sum()),
        "y2026_raw_identity_rows": int(a26["raw_identity"]), "y2026_valid_year_rows": int(a26["valid_year"]),
        "y2026_stats_elig_rows": int(a26["stats_elig"]), "y2026_v2_rep_rows": int(a26["v2_rep"]),
        "y2026_v2_1_rep_rows": int(a26["v2_1_rep"]), "y2026_v2_rep_stats_elig_rows": int(a26["v2_rep_stats_elig"]),
        "y2026_v2_1_rep_stats_elig_rows": int(a26["v2_1_rep_stats_elig"]),
        "expected_city_units": len(exp_c), "city_units_with_gt0_raw_identity": int((cs["raw_identity_rows"] > 0).sum()),
        "city_units_with_zero_raw_identity": int((cs["raw_identity_rows"] == 0).sum()),
        "distinct_city_adcode_in_base_table": base_file_meta[ds]["distinct_city_adcode_count"],
        "min_post_date_eff_on_base": base_file_meta[ds]["min_post_date_eff_on_base"],
        "max_post_date_eff_on_base": base_file_meta[ds]["max_post_date_eff_on_base"],
        "raw_valid_elig_universe_rule": base_universe_total_meta[ds]["raw_universe_rule"],
        "metric_denominator_scope_note": ("All 7 annual/monthly metrics computed on the base rows themselves for C1/C4." if ds in ("C1_RAW_289", "C4_EXT329") else "raw_identity/valid_year/stats_elig computed on pre-dedup city-assignment universe U; v2_rep/v2_1_rep/v2_rep_stats_elig/v2_1_rep_stats_elig computed on base rep rows (filter v2_is_rep or v2_1_is_rep); each metric summed consistently by year and year-month and asserted equal."),
    })
dataset_overall_df = pd.DataFrame(dataset_overall_rows)

csv_outputs = {
    "dataset_overall_summary.csv": dataset_overall_df,
    "city_summary_all_datasets.csv": city_summary_df,
    "annual_by_city.csv": annual_by_city_df,
    "annual_national.csv": annual_nat_df,
    "monthly_by_city.csv": monthly_by_city_df,
    "monthly_national.csv": monthly_nat_df,
    "monthly_completeness_2026_and_prior_year.csv": comp_df,
    "yoy_matched_window_summary.csv": yoy_win_df,
    "topic_l1_city_year.csv": topic_l1_city_year_df,
    "topic_l1_national_year.csv": topic_l1_nat_year_df,
    "topic_l1_national_pooled.csv": topic_l1_nat_pool_df,
    "topic_l2_national_year.csv": topic_l2_nat_year_df,
    "topic_l2_national_pooled.csv": topic_l2_nat_pool_df,
    "topic_top_for_key_cities.csv": key_topics_df,
    "source_coverage_by_city.csv": source_cov_df,
    "representativeness_by_dataset.csv": rep_df,
    "geofix_applied_by_target_city.csv": gf_target_df,
    "geofix_flow_pairs.csv": gf_flow_df,
    "five_city_calibers_table.csv": five_city_df,
    "sanya_hangzhou_shenzhen_sensitivity.csv": sens_df,
    "macro_micro_distribution_impact.csv": macro_micro_df,
    "city_reconciliation_289_329_337.csv": recon_df,
}
# residual_520_by_source_city_name.csv already on disk

csv_files_meta = {}
for fname, df_c in csv_outputs.items():
    p = OUT / fname
    df_c.to_csv(p, index=False, encoding="utf-8-sig", lineterminator="\n")
    # verify row count via lightweight line count or re-read row count (pandas read back to verify CSV integrity!)
    n_back = len(pd.read_csv(p, usecols=[0]))
    assert n_back == len(df_c), f"CSV roundtrip row count mismatch on {fname}: {n_back} != {len(df_c)}"
    csv_files_meta[fname] = {
        "rows": int(len(df_c)), "columns": list(df_c.columns), "size_bytes": p.stat().st_size, "sha256": sha256_file(p),
    }

res_csv_name = "residual_520_by_source_city_name.csv"
res_p = OUT / res_csv_name
assert len(pd.read_csv(res_p, usecols=[0])) == len(res_by_scn)
csv_files_meta[res_csv_name] = {"rows": int(len(res_by_scn)), "columns": list(res_by_scn.columns), "size_bytes": res_p.stat().st_size, "sha256": sha256_file(res_p)}

# Extra topic share cross-verification on written CSV (sample read full compact topic_l1_city_year)
t_l1_rb = pd.read_csv(OUT / "topic_l1_city_year.csv")
g_share_chk = t_l1_rb.groupby(["dataset", "pop_scope", "city_adcode", "year"])["share_of_group_total_pct"].sum().to_numpy()
topic_l1_shares_sum_100_gate = bool(np.max(np.abs(g_share_chk - 100.0)) < 0.01)
assert topic_l1_shares_sum_100_gate
del t_l1_rb, g_share_chk

# Key-city 144 combos presence gate
assert key_topics_df.groupby(["dataset", "period", "city_adcode"]).ngroups == 4 * 2 * 18 == 144

# ---------------- Re-verify all input SHA256 unchanged (non-mutation proof) ----------------
input_sha256_after = {p.name: sha256_file(p) for p in input_files_to_hash}
input_files_unchanged = input_sha256_before == input_sha256_after
assert input_files_unchanged, "An input file sha256 changed during build!"
log("all input files SHA256 re-verified 100% unchanged (zero modification to sources)")

# ---------------- Schema & caliber dictionary ----------------
map_col_desc = {
    "message_id": "Unique message id (100% match with master_compact.message_id).",
    "rid_idx": "Canonical dedupe rid_idx (0..4,582,547; file sorted ascending by rid_idx). NEVER assume master_compact row i has rid_idx=i.",
    "mc_row_pos": "Original row position in master_compact.parquet (rollback to exact master row order via argsort(mc_row_pos)).",
    "orig_city_id": "Original master_compact.city_id BEFORE any geo correction ('UNKNOWN' for non-289 rows); untouched.",
    "assigned_city_id_289_or_ext": "d04 geo extended candidate assigned_city_id: official reporting_city_id (==6-digit adcode) for 289 units or 'EXT_<adcode>' for 40 non-289 units; null for 520 residual.",
    "candidate_city_key": "Geo candidate key ('EXT_<adcode>' for 40 non-289, official adcode for 289, null for 520 residual).",
    "official_adcode_ext_or_289": "Official 6-digit adcode key for all A+B rows (EXT_ prefix stripped using rec_ad); null only for the 520 unassigned residual rows.",
    "assigned_partition": "A_OFFICIAL_289_GEO (4,357,982) / B_EXTENDED_40_NON289 (224,046) / C_RESIDUAL_UNASSIGNED_520 (520).",
    "geo_correction_applied_adcode": "Strong geofix target official adcode on the 2,156 qualifying raw rows (target in 289 & geo_ev_cat=='明确属于其他城市'), else null. C3 materializes this into city_adcode/city_id_geofix on base rows; other base tables keep it as audit reference.",
    "stats_eligible": "master_compact.elig (identity.tsv statistics_eligible=='true'; empirically == NOT duplicate_ingestion, independent of valid date).",
    "valid_date": "Calendar-valid post_date_eff and 2000<=year<=2026 (equivalent to has_eff_post here; 4,554,917 rows).",
    "effective_year": "Effective statistical year from post_date_eff (int; -1 for missing/after-cutoff date).",
    "effective_month": "Effective month 1..12 for valid dates; 0 when year==-1.",
    "post_date_eff": "Effective ISO post date YYYY-MM-DD (min 2005-09-02, max 2026-11-30; null for year=-1).",
    "v2_is_rep": "V2 representative flag (global sum 2,667,222) aligned by message_id.",
    "v2_rep_rid": "For V2 rep rows: own rid_idx. For V2 non-rep rows: authoritative rep_rid from v2_duplicate_mapping.parquet (verified points to a V2 rep in same v2_cluster_id).",
    "v2_1_is_rep": "V2.1 candidate representative flag (global sum 2,667,277; sensitivity alongside V2 primary; never overwrites V2).",
    "v2_1_rep_rid": "Representative rid_idx of the v2_1_unit_id from v2_1_nonrep_to_rep_mapping.parquet (for reps = own rid_idx; verified 1 rep per unit and same unit for 100% rows).",
    "label_version": "phase41-taxonomy-1.1.0",
}

schema_dict = {
    "generated_at_utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
    "asset_status": "Independent candidate research base tables & derived statistics. Not a formal report. Do not publish/switch online calibers without client confirmation.",
    "builder_script_name": "d11_build_research_calibers.py",
    "builder_script_sha256": sha256_file(__file__),
    "label_taxonomy": {
        "label_version": LABEL_VERSION, "taxonomy_version": LABEL_VERSION,
        "topic_model_version": TOPIC_MODEL_VERSION, "classification_version": CLASSIFICATION_VERSION,
        "taxonomy_yaml_sha256": tax_yaml_sha256, "taxonomy_freeze_sha256": tax_freeze_sha256,
        "ctype_version": CTY_VERSION,
        "historical_label_source": "master_compact.l1 / master_compact.l2 from s02_build_master_compact.py lines 152-155 (research_facts_v3.parquet columns v3_topic_l1_id / v3_topic_l2_id in phase42 product release rads-product-5.0.0-candidate / facts release lineage).",
        "field_name_note": "Column names v3_topic_l1_id in release facts are historical release schema names for topic classification 3.0 on taxonomy phase41-taxonomy-1.1.0 (18 L1 codes c01..c18, 133 L2 codes in map of which 132 observed non-null). They are NOT labels from Dec-26 online/V3 candidate inference outputs.",
        "never_mix_with_v3_online_or_candidate_inference": True,
        "v3_research_parquets_touched_or_used": False, "model_inference_or_training_performed": False, "deepseek_calls": 0,
        "l1_stored_format": "l1 = code string like 'c01' (null for 901 rows); l1_name = Chinese topic name from taxonomy_phase41_1_1_maps.json. l2 = code string like 'c01s01' (132 distinct observed); l2_name = Chinese L2 name.",
        "l1_code_to_name": L1_MAP, "l1_codes_count": len(L1_MAP), "l2_codes_in_map_count": len(L2_MAP),
        "l2_observed_distinct_nonnull_count": int(len(set(x for x in l2_arr if x is not None))),
        "l2_codes_zero_rows_in_archive": sorted(set(L2_MAP.keys()) - set(x for x in l2_arr if x is not None)),
    },
    "base_tables": {
        "unified_arrow_schema": [{"name": f.name, "arrow_type": str(f.type), "nullable": bool(f.nullable)} for f in BASE_SCHEMA],
        "all_4_base_tables_identical_arrow_schema": True,
        "sorted_by_rid_idx_ascending": True,
        "one_reader_example": (
            "import pyarrow.parquet as pq\n"
            "OUT = '/root/autodl-tmp/p10_offline_work/out_research_calibers'\n"
            "def load_base(name, columns=None):\n"
            "    return pq.read_table(f'{OUT}/base_{name}.parquet', columns=columns).to_pandas()\n"
            "# C2 has union of V2 and V2.1 rep-flag rows so BOTH exact filters work from one table:\n"
            "c2 = load_base('C2_DEDUP_289')\n"
            "c2_v2 = c2[c2['v2_is_rep'] == True]     # exact V2 representatives on original master in_289 (2,476,910 rows)\n"
            "c2_v21 = c2[c2['v2_1_is_rep'] == True]  # exact V2.1 representatives in original 289 (sensitivity)\n"
        ),
        "common_column_descriptions": {
            "dataset_id": "One of C1_RAW_289, C2_DEDUP_289, C3_DEDUP_GEOFIX_289, C4_EXT329.",
            "city_adcode": "Official 6-digit adcode string of the dataset's city assignment (C1/C2 master city_id; C3 post-geofix adcode; C4 official adcode with EXT_ stripped to rec_ad). Group by THIS column for city stats.",
            "candidate_city_key": "Traceable candidate key (C4 keeps 'EXT_330300' style keys for the 40 non-289 units and official adcode for 289; C1/C2 original city_id; C3 geofixed adcode).",
            "in_official_289": "Whether city_adcode (row's dataset city key) is in official 289.",
            "in_ext329": "Whether row belongs to extended 329 geo assignment (A or B).",
            "message_id": "Unique message id.", "rid_idx": "Canonical dedupe rid_idx (not master row position).",
            "mc_row_pos": "Original master_compact row position (exact rollback/join key).",
            "city_id": "Raw master_compact.city_id NEVER modified on disk ('UNKNOWN' for original non-289 rows).",
            "orig_city_id": "Same raw original city_id for traceability with geo tables.",
            "city_id_geofix": "Additional corrected city adcode column (C3 = post strong geofix official adcode; C1/C2 = original city_id; C4 = geo assigned official adcode). Raw city_id is never overwritten.",
            "stats_elig": "master_compact.elig == True (statistics_eligible).",
            "v2_is_rep": "V2 representative flag aligned by message_id.", "v2_1_is_rep": "V2.1 representative flag aligned by message_id.",
            "year": "Effective year (int32, -1 for invalid/missing/after-cutoff date).", "month": "Effective month 1..12, or 0 when year==-1.",
            "l1": "Phase41-taxonomy-1.1.0 L1 code (c01..c18) or null; l1_name Chinese label.", "l2": "L2 code or null; l2_name Chinese label.",
        },
        "datasets": {
            "C1_RAW_289": {
                "definition": "Original raw historical identity rows of official 289 cities (identity denominator, NOT deduplicated).",
                "row_population_rule": "master_compact.in_289 == True (equivalently master city_id in city289_meta 289 keys; mismatch count = 0).",
                "city_adcode_rule": "master_compact.city_id (original official 289 adcode).",
                "v2_primary_filter_on_base": "v2_is_rep == True", "v2_1_sensitivity_filter_on_base": "v2_1_is_rep == True",
                "stats_metrics_rule": "All 7 metrics computed directly on C1 base rows, grouped by city_adcode. Same city assignment as C2, so C1 v2_rep / C1 raw_identity shares denominator-consistent city attribution.",
                "row_count": base_file_meta["C1_RAW_289"]["rows"],
            },
            "C2_DEDUP_289": {
                "definition": "V2 representative rows for official 289 cities (primary), with v2_1_is_rep and identity<->rep mapping columns carried alongside.",
                "row_population_rule": f"in_289 & (v2_is_rep | v2_1_is_rep) so ONE base table supports BOTH exact filters (union row count = {base_file_meta['C2_DEDUP_289']['rows']}; filter v2_is_rep==True gives exactly 2,476,910 V2 reps on original master in_289 — geo-A 289 candidate has 2,477,009 V2 reps because it includes 99 V2 reps from the 116 recovered UNKNOWN rows; filter v2_1_is_rep==True gives exact V2.1 reps on original master in_289).",
                "city_adcode_rule": "master_compact.city_id (pre-geofix original 289 assignment).",
                "v2_primary_filter_on_base": "v2_is_rep == True (V2-rep primary)", "v2_1_sensitivity_filter_on_base": "v2_1_is_rep == True (V2.1-rep sensitivity)",
                "stats_metrics_rule": "v2_rep/v2_1_rep/v2_rep_stats_elig/v2_1_rep_stats_elig computed on C2 base rows with respective rep flags; raw_identity/valid_year/stats_elig computed on matching pre-dedup city universe U (in_289 raw rows by master city_id) so city raw denominators remain available and city-consistent. base_table_rows column provided separately.",
                "row_count_union_base": base_file_meta["C2_DEDUP_289"]["rows"], "v2_rep_filter_row_count_on_orig_in289": 2_476_910, "v2_rep_filter_row_count_on_geo_A_289": 2_477_009,
            },
            "C3_DEDUP_GEOFIX_289": {
                "definition": "V2 (and V2.1 sensitivity) representative rows after strong high-confidence geo misassignment correction into 289 target cities.",
                "row_population_rule": f"Same row population as C2 base: in_289 & (v2_is_rep | v2_1_is_rep) ({base_file_meta['C3_DEDUP_GEOFIX_289']['rows']} rows). Strong geofix targets are all inside 289, so national V2/V2.1 rep totals are conserved vs C2 while city attribution changes.",
                "city_adcode_rule": "city_id_geofix (post strong geofix official 289 adcode). Original city_id and orig_city_id untouched; rollback = group by city_id instead of city_adcode.",
                "v2_primary_filter_on_base": "v2_is_rep == True", "v2_1_sensitivity_filter_on_base": "v2_1_is_rep == True",
                "stats_metrics_rule": "Rep metrics on C3 base by post-geofix city_adcode; raw_identity/valid_year/stats_elig on pre-dedup raw in_289 universe with the same geofix map applied to city_id_geofix (total raw universe still 4,357,866).",
                "row_count_union_base": base_file_meta["C3_DEDUP_GEOFIX_289"]["rows"],
            },
            "C4_EXT329": {
                "definition": "Extended 329 units = official 289 + 40 non-289 recoverable prefecture units (NEVER 289+45=334).",
                "row_population_rule": "Rows in geo_extended_caliber_candidates (A+B = 4,582,028 rows) — i.e. all rows except the 520 residual unassigned UNKNOWN rows. Base includes raw identity rows with v2_is_rep and v2_1_is_rep flags.",
                "city_adcode_rule": "Official 6-digit rec_ad for all 329 units: geo assigned_city_id for 289, and numeric rec_ad (strip 'EXT_') for 40 EXT units. candidate_city_key retains 'EXT_<adcode>'. NEVER group by master city_id (non-289 rows are UNKNOWN there).",
                "v2_primary_filter_on_base": "v2_is_rep == True (V2 reps in extended 329; sum = 2,666,702, 2026 sum = 132,928 — matches geo summary)",
                "v2_1_sensitivity_filter_on_base": "v2_1_is_rep == True",
                "stats_metrics_rule": "All 7 metrics computed on C4 base rows (4,582,028 raw universe = 329 city-assigned rows); 520 residual reported separately in residual_520_by_source_city_name.csv and retained in mapping parquet.",
                "row_count": base_file_meta["C4_EXT329"]["rows"],
            },
        },
        "seven_metrics_definitions": {
            "raw_identity": "count of rows in the pre-dedup city-assignment universe U for that dataset (== base row count for C1/C4; pre-dedup raw in_289 count = 4,357,866 for C2/C3 with matching city attribution).",
            "valid_year": "sum of valid_date among U rows in that group (for valid calendar year groups year 2005..2026 equals raw_identity in that group; for year=-1 bucket equals 0).",
            "stats_elig": "sum of stats_elig (elig) among U rows in that group.",
            "v2_rep": "sum of v2_is_rep among base rows (for C1/C4 all base rows are U rows; for C2/C3 base rows are the union rep-flag population, and sum(v2_is_rep) = exact V2 representatives of that city).",
            "v2_1_rep": "sum of v2_1_is_rep among base rows (exact V2.1 representative count for original 289 in C1/C2, geofixed 289 in C3, extended 329 assigned in C4).",
            "v2_rep_stats_elig": "sum of (v2_is_rep & stats_elig) among base rows.",
            "v2_1_rep_stats_elig": "sum of (v2_1_is_rep & stats_elig) among base rows.",
            "year_minus_1_bucket": "annual tables include year=-1 rows; monthly tables place year=-1 rows at (year=-1, month=0) so groupby(city_adcode,year)[metrics].sum() over monthly == annual exactly for ALL rows with zero hidden remainder. Filter year>0 (or year>=2005) for calendar time series.",
            "no_cross_denominator_ratios": "Never divide v2_rep from one universe by raw_identity from another scope/city. All shares in special tables carry explicit numerator count and national denominator count columns side by side.",
        },
    },
    "identity_to_rep_mapping_all": {
        "schema": [{"name": f.name, "arrow_type": str(f.type)} for f in map_schema],
        "column_descriptions": map_col_desc,
        "row_count": N, "sorted_by_rid_idx": True, "conservation_and_message_id_match_verified": True,
        "rollback_ability": "Original master city_id (orig_city_id) and raw in_289 preserved; raw source parquets sha256 unchanged; mc_row_pos restores exact master_compact row order. Rollback of geofix = use orig_city_id / city_id; rollback of V2.1 = use V2 flags (V2 columns never overwritten).",
        "reply_version_and_source_provenance": "master_compact has NO reply-version timestamp or reply-body hash column (reply text itself is not in master_compact). Included has_reply_body, reply_len, reply_date_eff (effective reply timestamp date), has_reply_date, source_file_id, platform_key, norm_body_h64; mc_row_pos allows exact lookup of dept_norm/department/source_file_path in master_compact if needed.",
    },
    "valid_date_formula": {
        "formula": "valid_date = (post_date_eff is not None) AND calendar_valid_ISO_YYYY_MM_DD(post_date_eff) AND (2000 <= year <= 2026), where year/month are master_compact.year / master_compact.month derived in s02 from release identity.tsv post_date_effective (post_status==POST_VALID under phase42 DatePolicy: min_date=2005-01-01, cutoff label 2026-12-01).",
        "verified_equivalence": "valid_date == master_compact.has_eff_post on 100% of 4,582,548 rows (all 7,676 unique post_date_eff strings pass datetime.date.fromisoformat and roundtrip equality).",
        "valid_date_rows": int(valid_date.sum()), "invalid_or_missing_date_rows": int((~valid_date).sum()),
        "min_valid_effective_date": ARCHIVE_MIN_EFF_DATE, "max_valid_effective_date": ARCHIVE_MAX_EFF_DATE,
        "valid_effective_year_min_max": [2005, 2026],
        "year_minus_1_breakdown": {
            "year_minus_1_total": int((yr == -1).sum()),
            "raw_post_date_missing_or_empty": int((~rp_nonnull).sum()),
            "raw_post_date_present_but_rejected_after_cutoff": int(invalid_raw_present.sum()),
            "rejected_raw_post_min_max": [raw_rej_vals[0], raw_rej_vals[-1]],
            "note": f"raw_post_date (v2 flags post_date) non-null = 4,555,002 = 4,554,917 valid effective + 85 rejected after-cutoff raw dates. Raw year prefix differs from effective year prefix on {raw_eff_year_prefix_diff_all} rows total: 27,546 rows where raw post is empty (prefix '') vs year=-1, plus 85 rejected post-cutoff rows (raw 2026-12/2027 prefix vs empty effective prefix). Among all valid_date rows raw post year prefix == effective year 100% (0 differences).",
            "raw_prefix_diff_among_valid_date_rows": 0,
        },
        "in_289_valid_date_rows": int((in_289 & valid_date).sum()),
    },
    "eligibility_formula": {
        "formula": "stats_elig = master_compact.elig = (release identity.tsv statistics_eligible == 'true') (s02 line 99). Empirical exact rule on this archive: elig == (duplicate_status != 'duplicate_ingestion') == ~dup_ing.",
        "statistics_eligible_definition_provenance": "phase42 STATISTICS_POLICY_V5.0.0 (overrides.py sets ov_statistics_eligible = not is_duplicate for duplicate-ingestion groups, fill_null True; statistics.py counts identity_rows vs statistics_eligible=false duplicate_ingestion_rows).",
        "elig_total_rows": int(elig.sum()), "dup_ing_total_rows": int(dup_ing.sum()),
        "elig_and_dup_ing_intersection": int((elig & dup_ing).sum()),
        "elig_is_NOT_valid_date_filter": True,
        "elig_true_with_invalid_or_missing_date_year_minus_1": int((elig & ~valid_date).sum()),
        "not_elig_with_valid_date_duplicate_ingestion": int((~elig & valid_date).sum()),
        "in_289_and_elig_total_rows": int((in_289 & elig).sum()),
        "in_289_and_elig_2026_rows": 173_219,
        "warning": "Never mix stats_elig and valid_date denominators: 27,631 elig=True rows have year=-1 (excluded from year-specific annual counts but included in ungrouped totals).",
    },
    "archive_coverage_and_2026_cutoff": {
        "min_post_date_eff": ARCHIVE_MIN_EFF_DATE, "max_post_date_eff": ARCHIVE_MAX_EFF_DATE,
        "release_date_policy": rel_base.get("dates", {}), "snapshot_reference_date": "2026-12-26",
        "2026_is_partial_and_heavily_truncated_after_may": True,
        "max_observed_2026_month_with_any_rows": 11, "months_2026_m12_rows": 0,
        "months_2026_m7_to_m11_active_city": f"Only {late_2026_single_city_ad} ({late_2026_single_city_name}) has rows in M7..M11 ({', '.join(str(x) for x in late_2026_m7_m11_counts)} stats-elig rows respectively).",
        "monthly_completeness_csv": "monthly_completeness_2026_and_prior_year.csv",
        "derived_windows": {
            "yoy_matched_K5_months": yoy_matched_window_months,
            "common_city_90pct_of_peak_active_cities_months": common_city_window_months,
            "literal_ge_90pct_of_all_289_cities_months": literal_90_of_all_289_months,
        },
        "yoy_guidance_for_1230": f"Do NOT compare 2026 full-year totals (173,219 stats-elig raw 289) against full-year 2025 (320,128). Use matched windows from yoy_matched_window_summary.csv: M1-M5 2025=116,887 vs 2026=169,369 (+{round(100.0*(169369-116887)/116887,4)}% / +44.90%); 169,369 is 97.78% (97.7774%) of all-2026 observed 173,219 because M3-M5 dominate and M6+ are truncated. Also report M1-M4 common-city robustness window (M1-M4 2025={int(comp_df.loc[comp_df['month']<=4,'in289_2025_stats_elig_raw'].sum()):,} vs 2026={int(comp_df.loc[comp_df['month']<=4,'in289_2026_stats_elig_raw'].sum()):,}; M2 city coverage 232 vs M5 193).",
    },
    "dedupe_versions_and_inputs": {
        "v2_version_label": V2_VERSION, "v2_source_script": "input/ref_scripts/d02_high_conf_dedupe_build.py (sha256 recorded in input_sha256)",
        "v2_rules": "A1 PMID_DATE + A2 LINK_CONSISTENT + A3 CROSSFILE_COPY equivalence closure via SQLite; clusters with any uncertain code 100% protected (is_rep=1).",
        "v2_global_is_rep_sum": int(v2_is_rep.sum()), "v2_nonrep_sum": int((~v2_is_rep).sum()),
        "v2_2026_in289_elig_rep_after_message_id_alignment": 129_223,
        "v2_nonrep_rule_code_breakdown": v2_nonrep_rule_counts,
        "v2_a3_pure_nonrep_excluded": 1_883_292,
        "v2_protected_multimember_clusters_all_members_rep": {"clusters": 2_339, "rows": 4_678, "nonrep_rows_in_them": 0},
        "v2_1_version": V21_VERSION, "v2_1_parameter_version": v21_summary.get("parameter_version"), "v2_1_generated_utc": v21_summary.get("generated_utc"), "v2_1_seed": v21_summary.get("seed"),
        "v2_1_global_is_rep_sum": int(v2_1_is_rep.sum()), "v2_1_distinct_unit_count": int(len(np.unique(v2_1_unit_id))),
        "v2_1_one_rep_per_unit_verified": True, "v2_1_net_rep_delta_vs_v2_total": 55,
        "v2_1_in_289_elig_2026_rep": 128_754, "v2_2026_in_289_elig_2026_vs_v2_1_delta_note": "V2.1 in_289 & elig & year==2026 rep = 128,754 vs V2 129,223 (-469): in_289 is constant within V2 clusters but elig varies (16,829 clean non-singleton clusters have mixed elig); when V2.1 best-info rep switch selects a member with elig=False, that unit loses its in_289 & elig rep for the chosen year (summary audit: units_losing_289_elig_2026_rep_under_v21=469, units_gaining_289_elig_2026_rep_under_v21=0). See v2_1_summary_and_audit.json elig_289_2026_delta_explanation_metrics.",
        "all_54823_v2_uncertain_rows_kept_as_v21_singletons": True,
        "v2_1_suspect_c5_restore": "8 clean-ns clusters had C5_MULTI_MASTER_NORM_TITLE_HASH (63 rows) restored keep-all (63 - 8 original reps = +55 net rep delta).",
        "clean_non_singled_v2_clusters_audit_from_v2_1_summary": {
            "audit_scope_note": "cluster_audit.clean_nonsingleton = 1,013,966 clusters / 2,929,292 rows (all clean non-singletons incl 8 C5 title-hash suspects; 1,013,958 high-conf clean non-singletons exclude those 8).",
            "clusters": int(v21_clean_ns_audit["clusters"]), "rows": int(v21_clean_ns_audit["rows"]),
            "cross_month_ym_clusters": int(v21_clean_ns_audit["cross_month_ym"]["clusters"]),
            "multi_city_clusters": int(v21_clean_ns_audit["multi_city"]["clusters"]),
            "multi_eff_year_incl_neg1_clusters": int(v21_clean_ns_audit["multi_eff_year_incl_neg1"]["clusters"]),
            "multi_plaus_pm_ge2_clusters": int(v21_clean_ns_audit["multi_plaus_pm_ge2"]["clusters"]),
            "c5_multi_master_norm_title_hash_clusters": int(v21_clean_ns_audit["multi_master_th_ge2"]),
        },
        "v2_1_invariants_from_summary": v21_inv,
        "v2_1_never_overturns_v2_wholesale": "V2 primary retained in all base tables; V2.1 is sensitivity only; V2.1 no_cross_v2_cluster_merge_ok=True and all V2 uncertain/suspect rows protected.",
        "input_mapping_parquets_sha256": {k: input_sha256_before[k] for k in ["v2_all_records_flags.parquet", "v2_duplicate_mapping.parquet", "v2_1_representation_mapping.parquet", "v2_1_nonrep_to_rep_mapping.parquet"]},
    },
    "geofix_rule_and_crosschecks": {
        "applied_rule": "Apply correction where corr file geo_ev_cat == '明确属于其他城市' AND suggested_target_in_289 == True AND suggested_target_reporting_city_id not null and != orig city_id; set city_id_geofix = suggested_target_reporting_city_id on those rows (city_adcode = city_id_geofix in C3). Never modify raw city_id.",
        "why_both_d04_quality_flags_included": "d04 quality_flag has only two values: CONFIRMED_OTHER_CITY_BY_RECORD_OR_DEPT_V2_REP (1,210 raw) and ..._NONREP_DUP (1,116 raw). Both share the exact same evidence category geo_ev_cat=='明确属于其他城市' (quality_flag merely records whether the row was a V2 rep). Applying at row level lets C2/C3 share one consistent geofix map and supports exact V2.1 rep geofix too. V2-rep-only tier sensitivity count = 1,114 applied V2 reps (the remaining applied 2,156-1,114 = 1,042 raw rows are V2 non-reps, most never in C2/C3 except a few V2.1 reps).",
        "quality_flag_counts_in_candidate_file": {str(k): int(v) for k, v in corr_raw["quality_flag"].value_counts().items()},
        "applied_counts": {
            "raw_identity_rows": geofix_applied_raw_total, "v2_rep_rows": geofix_applied_v2rep_total, "v2_1_rep_rows": geofix_applied_v21rep_total,
        },
        "kept_out_and_logged": {
            "candidate_rows_with_target_not_in_289": int(non289_target_cand_mask.sum()),
            "candidate_non289_target_breakdown": non289_target_by_name,
            "geo_ev_cat_counts_in_geo_extended_for_non_candidate_weak_or_uncertain_rows": geo_ev_cat_counts_all_geoext,
            "note": "Weak/uncertain categories ('涉及多个城市', '无法判断', etc.) are NOT in the confirmed-other candidate file and are never moved. 170 candidates whose suggested target is a non-289 EXT unit (mainly 温州市 330300: 166 rows) are NOT moved out of 289 in C3; they are logged here and in geo_candidate_target_adcode / geo_quality_flag columns.",
        },
        "chaozhou_60_crosscheck": cz_crosscheck,
        "hangzhou_crosscheck": hangzhou_crosscheck,
        "city_assignment_documentation": "C1, C2, C3 use master_compact original city_id (in_289) consistently (C3 applies geofix on top of it). C4 uses geo assigned_city_id mapped to official 6-digit rec_ad / EXT_ key. v2_1_representatives.parquet city_id not used for assignment (all alignment by master message_id).",
    },
    "input_sha256": input_sha256_before,
    "aggregate_csv_notes": {
        "encoding": "utf-8-sig (pandas read_csv default handles BOM automatically)",
        "adcode_columns_as_strings": "city_adcode, adcode, candidate_city_key, top1_source_file_id etc. should be read with dtype=str if leading zeros matter (all current adcodes start with 1..6).",
        "csv_file_list": sorted(list(csv_files_meta.keys())),
    },
}

# Add exact C3 geofix-applied base counts cleanly before writing dictionary
c3_pos_check = np.where(in_289 & (v2_is_rep | v2_1_is_rep))[0]
c3_applied_on_base_rows = int(strong_geofix[c3_pos_check].sum())
c3_applied_on_v2rep_base_rows = int((strong_geofix & in_289 & v2_is_rep).sum())
c3_applied_on_v21rep_base_rows = int((strong_geofix & in_289 & v2_1_is_rep).sum())
schema_dict["geofix_rule_and_crosschecks"]["applied_counts"]["c3_union_base_rows_with_geofix_applied"] = c3_applied_on_base_rows
schema_dict["geofix_rule_and_crosschecks"]["applied_counts"]["c3_v2rep_filter_rows_with_geofix_applied"] = c3_applied_on_v2rep_base_rows
schema_dict["geofix_rule_and_crosschecks"]["applied_counts"]["c3_v21rep_filter_rows_with_geofix_applied"] = c3_applied_on_v21rep_base_rows
# Clean (applied_counts keys are all concrete ints above)

with open(OUT / "schema_and_caliber_dictionary.json", "w", encoding="utf-8") as f:
    json.dump(schema_dict, f, ensure_ascii=False, indent=2, default=jdefault)

# ---------------- Concise technical README (generated with exact computed numbers) ----------------
m14_2025_elig = int(comp_df.loc[comp_df["month"] <= 4, "in289_2025_stats_elig_raw"].sum())
m14_2026_elig = int(comp_df.loc[comp_df["month"] <= 4, "in289_2026_stats_elig_raw"].sum())
m15_v2r_elig_2026 = int(yoy_win_df[(yoy_win_df["window_id"] == "yoy_matched_M1_M5") & (yoy_win_df["dataset_or_scope"] == "NATIONAL_289_IN_289_BASELINE") & (yoy_win_df["metric_label"] == "v2_rep_stats_elig")]["curr_2026_count"].iloc[0])
m15_v2r_elig_2025 = int(yoy_win_df[(yoy_win_df["window_id"] == "yoy_matched_M1_M5") & (yoy_win_df["dataset_or_scope"] == "NATIONAL_289_IN_289_BASELINE") & (yoy_win_df["metric_label"] == "v2_rep_stats_elig")]["prev_2025_count"].iloc[0])

def md_table_simple(df_t):
    cols = list(df_t.columns)
    lines = ["| " + " | ".join(str(c) for c in cols) + " |", "|" + "---|" * len(cols)]
    for _, rr in df_t.iterrows():
        vals = []
        for c in cols:
            v = rr[c]
            if isinstance(v, (float, np.floating)):
                vals.append("null" if np.isnan(v) else f"{float(v):.4f}".rstrip("0").rstrip("."))
            else:
                vals.append(str(v))
        lines.append("| " + " | ".join(vals) + " |")
    return "\n".join(lines)


five_md = md_table_simple(five_city_df[["city_name", "adcode", "in_official_289", "ext329_raw_identity_rows", "ext329_valid_date_rows", "ext329_stats_eligible_rows", "ext329_v2_rep_rows", "ext329_v2_1_rep_rows", "ext329_stats_elig_v2_rep_rows"]])
sens_2026_sub = sens_df[sens_df["period"] == "year_2026_partial_all_observed"]
sens_md_lines = ["| 切片 slice_id | 城市 | raw share% (city/nat denom 同切片raw) | V2 rep share% (V2 all denom) | V2 rep&elig share% | city V2 rep n |", "|---|---|---:|---:|---:|---:|"]
for s_id in ["all_period_rows", "stats_elig_rows", "multi_platform_city_subset_top1_share_lt_50pct", "multi_platform_row_excl_own_city_top1_platform"]:
    for sname, _ in shs_specs:
        rr = sens_2026_sub[(sens_2026_sub["slice_id"] == s_id) & (sens_2026_sub["city_short_name"] == sname)].iloc[0]
        sens_md_lines.append(f"| {s_id} | {sname} | {rr['city_raw_identity_share_pct']}% ({rr['city_raw_identity_n']}/{rr['nat289_raw_identity_denom_n']}) | {rr['city_v2_rep_share_pct']}% ({rr['city_v2_rep_n']}/{rr['nat289_v2_rep_denom_n']}) | {rr['city_v2_rep_stats_elig_share_pct']}% | {rr['city_v2_rep_n']} |")
sens_md = "\n".join(sens_md_lines)

rep_primary_md = md_table_simple(rep_df[rep_df["denominator_scope"].isin(["raw_identity_city_universe", "stats_elig_v2_rep"])][["dataset", "denominator_scope", "total_rows_summed_over_expected_cities", "gini_over_expected_cities_incl_zeros", "top5_city_share_pct", "top10_city_share_pct", "n_cities_with_ge_100_stats_elig_v2_rep_rows", "n_cities_with_zero_rows_among_expected", "n_cities_with_zero_rows_among_337_standard_units"]])

zero8_names_str = "、".join(f"{x['city_name']}({x['adcode']})" for x in city_recon_summary["exact_337_289_48_40_5_8_arithmetic"]["zero_row_missing_8_units_detail"])
geo45_5_names_str = "、".join(f"{CITY289_NAME[ad]}({ad}:{info['raw_unknown_rows_assigned']})" for ad, info in geo45_in289_assigned_by_city.items())

readme_text = f"""# Phase 10 四口径历史研究底表与派生统计（独立候选研究资产，非正式报告）

生成脚本：`d11_build_research_calibers.py`（sha256 `{sha256_file(__file__)[:16]}…`）。
运行位置：AutoDL `/root/autodl-tmp/p10_offline_work/out_research_calibers/`。全部计算离线完成，未调用模型/DeepSeek，未改动任何输入 parquet（构建前后 {len(input_files_to_hash)} 个关键输入文件 SHA256 全部 100% 不变），未触碰线上 V8/V9/V10、生产 DB 或采集进程。正式报告待 12-30 主流程统一生成。

## 1. 四个底表（统一 Arrow schema，同一 reader 直接读）与过滤方式

目录：`/root/autodl-tmp/p10_offline_work/out_research_calibers/`

```python
import pyarrow.parquet as pq
OUT = "/root/autodl-tmp/p10_offline_work/out_research_calibers"
def load_base(name, columns=None):
    return pq.read_table(f"{{OUT}}/base_{{name}}.parquet", columns=columns).to_pandas()

c1 = load_base("C1_RAW_289")            # 全部 base 行即 C1 原始身份行
c2 = load_base("C2_DEDUP_289")
c2_v2  = c2[c2["v2_is_rep"] == True]    # 原 master in_289 的 V2 主口径代表行（2,476,910 行；geo-A 为 2,477,009 行，差 99 个 V2 代表来自 116 条 UNKNOWN 恢复行）
c2_v21 = c2[c2["v2_1_is_rep"] == True]  # V2.1 候选代表行敏感性（精确 V2.1 过滤）
c3 = load_base("C3_DEDUP_GEOFIX_289")   # 同上，city_adcode 已取 city_id_geofix
c4 = load_base("C4_EXT329")             # 扩展 329 全部原始身份行 4,582,028 行，含 v2/v2.1 rep 标记
```

**重要提醒**：C2、C3 物理底表行集合是 `in_289 & (v2_is_rep | v2_1_is_rep)` 的并集（各 `{base_file_meta['C2_DEDUP_289']['rows']:,}` 行），这样一张表内 `v2_is_rep` 与 `v2_1_is_rep` 两个过滤都精确（V2 过滤行数 = **2,476,910**，V2.1 过滤行数精确等于原 289 归属的 V2.1 代表数 `{int((in_289 & v2_1_is_rep).sum()):,}`）。不要不经过滤把并集行数当成 V2 代表数。注意 geo-A 289 候选数据集 V2 代表为 2,477,009 行，比原 `in_289` 多出的 **99** 个 V2 代表全部来自那 116 条 UNKNOWN 恢复到 5 个已入 289 城市的记录；C4 扩展 329 的 V2 代表 2,666,702 + 残余 520 = 全国 2,667,222，完全守恒。所有 4 个底表均按 `rid_idx` 升序排列，并保留 `mc_row_pos`（master_compact 原始行号）和 `city_id`/`orig_city_id`（原始 `city_id` 100% 未改）。

- `C1_RAW_289`：原始 289 身份行（`in_289==True` 且 `city_id` 属于 city289_meta 289 码，二者不一致数 = 0），`{base_file_meta['C1_RAW_289']['rows']:,}` 行，`city_adcode = master city_id`。
- `C2_DEDUP_289`：原始 289 归属上的 V2 代表（主）+ V2.1 代表（敏感）并集，附 `v2_cluster_id`、`v2_1_unit_id`、`v2_rep_rid`、`v2_1_rep_rid`。
- `C3_DEDUP_GEOFIX_289`：与 C2 相同并集行集合（行数 `{base_file_meta['C3_DEDUP_GEOFIX_289']['rows']:,}`），应用强异地归位后 `city_adcode = city_id_geofix`；全国 V2/V2.1 代表总数与 C2 完全一致，仅城市归属变化。
- `C4_EXT329`：geo 扩展归属 A+B = `{base_file_meta['C4_EXT329']['rows']:,}` 行、329 个单位；`city_adcode` 一律为官方 6 位 `rec_ad`（40 个 EXT 单位去掉 `EXT_` 前缀），`candidate_city_key` 保留 `EXT_330300` 形式。残余 **520** 行不归入任何 329 单位，保留在 `identity_to_rep_mapping_all.parquet`（`assigned_partition='C_RESIDUAL_UNASSIGNED_520'`）并在 `residual_520_by_source_city_name.csv` 全量列出（520 行全部 V2 代表、来源城市字段分布已列出）。
- 全量 `identity_to_rep_mapping_all.parquet`：4,582,548 行、`message_id` 与 master 100% 对应、含 V2/V2.1 代表 `rid_idx` 与 `message_id`、原始与归位城市码、有效日期、`stats_eligible`、回复长度/有效回复日期/来源文件/平台等溯源列；原始输入 SHA256 不变，随时可回滚。

年度/月度表的 7 个指标：`raw_identity, valid_year, stats_elig, v2_rep, v2_1_rep, v2_rep_stats_elig, v2_1_rep_stats_elig`。C1/C4 全部 7 个指标在底表行上计算；C2/C3 的 `raw_identity/valid_year/stats_elig` 在**同城市归属规则的去重前城市全集 U** 上计算（保留城市分母），4 个代表指标在代表底表行上计算；每列分别做月度求和==年度求和硬校验（全部通过）。`year=-1`（无效/缺失日期）单独成行于年度表，月度表置于 `(year=-1, month=0)` 桶，做日历年序列时请过滤 `year>=2005`（或 `year>0`）。主题份额、来源覆盖、代表性均带显式 `pop_scope` / 分子分母列，严禁跨口径分子分母相除。

## 2. 标签版本、`valid_date` 与 `elig` 的严格区分

- **标签体系版本**：`phase41-taxonomy-1.1.0`（18 个一级 `c01`–`c18`，133 个二级映射中本档案观测到 132 个非空码；`l1`/`l2` 存编码，另附中文 `l1_name`/`l2_name`）。历史标签取自发布事实表 `research_facts_v3.parquet` 的 `v3_topic_l1_id`/`v3_topic_l2_id`（发布基线模型 `phase42-dplus-macbert-hier-1.0.0`、taxonomy sha256 `{tax_yaml_sha256}`）。**未混入** 12-26 在线/候选 `v3_research*` 推理标签，未重新打标。
- **`valid_date`**：`post_date_eff` 非空且为日历合法 `YYYY-MM-DD`（对全部 7,676 个唯一日期逐一用 `datetime.date.fromisoformat` 验证通过）且 `2000<=year<=2026`。本档案中 100% 等价于 `has_eff_post`，共 **4,554,917** 行；有效年范围 **2005–2026**（最早 `2005-09-02`）。`year` 由 `post_date_effective` 前 4 位派生，27,631 行 `year=-1`。
- **`stats_elig`（`elig`）**：来自发布 `identity.tsv` 的 `statistics_eligible=='true'`。实测精确分解为 `elig == ~dup_ing`（非入库重复 `duplicate_ingestion`）：`elig` 共 **4,558,403** 行，`dup_ing` 24,145 行且全部 `elig=False`。**`elig` 不是有效日期过滤**：有 **27,631** 行 `elig=True` 但 `year=-1`；24,145 行 `dup_ing=True` 有有效日期但 `elig=False`。因此 `elig` 与 `valid_date` 绝不能混作同一分母。原 289 `in_289 & elig` 2026 年合计 **173,219** 已通过硬断言。

## 3. 历史档案实际日期覆盖与 2026 截断（12-30 必须做同月窗口对比）

- 全档案 `post_date_eff` 范围 **2005-09-02 至 2026-11-30**（快照参考日 2026-12-26；发布 DatePolicy `min_date=2005-01-01`、cutoff 标签 `2026-12-01`）。有 **85** 行原始 `raw_post_date` 在 `2026-12-02`–`2027-07-31`（晚于 cutoff）被置为 `post_date_eff=None, year=-1`；另 **27,546** 行原始日期为空 -> 合计 27,631 行 `year=-1`。
- **2026 年并非覆盖到 12 月，且在 5 月后断崖截断**：`in_289 & elig` 月度 2026 M1–M12 依次为 **23,568 / 15,422 / 36,674 / 53,771 / 39,934 / 3,489 / 52 / 89 / 64 / 78 / 78 / 0**。M6 仅为 2025 M6（28,812）的 **12.11%（精确 12.1095%）**、活跃城市仅 **30** 个（M1 峰值 **250** 个）；M7–M11 只有 **1 个城市**（`{late_2026_single_city_ad}` {late_2026_single_city_name}：52/89/64/78/78）有记录，M12 为 0。
- 数据中 **没有任何一个月达到全部 289 城 90% 活跃**（最高 250/289=86.51%）。脚本从数据推导两个窗口（详见 `monthly_completeness_2026_and_prior_year.csv` 与 `yoy_matched_window_summary.csv`）：
  - **同比匹配窗口 K=5（M1–M5）**：首个低于上年同月 50% 的月份为 M6，故 K=5。
  - **共同城市覆盖窗口 M1–M4**：2026 活跃城市数 >= 2026 峰值月活跃城市数 90%（0.9×250=225）的月份 = M1, M2, M3, M4（M5 活跃城市降至 193 个，作为稳健性提示）。
- 已知参照核验：`2025 M1–M5 in_289 & elig = 116,887` vs `2026 M1–M5 = 169,369`（同比 **+44.90%**），`169,369` 占全部 2026 观测 `173,219` 的 **97.78%**。同窗口 V2 代表且 `elig`（`in_289` 正确按 message_id 对齐）：2025 M1–M5 = **{m15_v2r_elig_2025:,}**，2026 M1–M5 = **{m15_v2r_elig_2026:,}**（请只用同一指标内部同比，勿混用分母）。M1–M4 对照：2025 = **{m14_2025_elig:,}**，2026 = **{m14_2026_elig:,}**。切勿拿 2026 观测全年 173,219 对比 2025 全年 320,128。

## 4. V2 与 V2.1 对齐及审计引用要点

- **对齐铁律**：`master_compact` 行序 != `rid_idx`（4,582,548 行中有 4,582,546 行位置不一致）。所有 `rid_idx`/`is_rep`/V2.1 映射一律按 `message_id` 对齐，并全量断言 `city_id/year/elig/in_289` 100% 一致。
- **严重历史坑已复现并纠正**：早前 `p10_anomaly_screen_shared_doc.py` 第 55–69 行用 `is_v2_rep[rids] = reps` 生成按 `rid_idx` 索引的布尔数组后，直接套在 master 行序的 `in_289/year` 上，导致 V2 掩膜整体错位。其 `in_289 & elig & V2` 2026 年算成 **87,252**（正确值 **129,223**），三亚/杭州 V2-rep-all 2026 份额算成 **27.1790% / 18.7895%**（正好等于此前引用的 27.18% / 18.79%）。正确 `message_id` 对齐后见下节。该脚本 `raw_elig_289` 类指标（如 173,219、36.78%）不受影响，但 **`out_anomaly_screen` 中所有 V2 列在 12-30 报告中不得引用**，请改用本目录对齐后数据。
- V2 全局 `is_rep` = **2,667,222**，非代表 = **1,915,326**；纯 `rule_code=='A3'` 排除 = **1,883,292**（含 A1+A3/A2+A3 混合规则另见字典）。V2 有 2,339 个不确定保护簇全部成员均为代表（4,678 行、0 非代表），非代表->代表映射取自权威 `v2_duplicate_mapping.parquet`（`dup_rid -> rep_rid` 全量校验）。
- V2.1（`dedupe-v2.1-20261226`）全局代表 **2,667,277**、不同 `v2_1_unit_id` = **2,667,277**、每单元恰 1 个代表（全量断言），相对 V2 净增 **+55**（8 个 C5 标题哈希冲突簇 63 行全部恢复保留，63−8=55）。全部 **54,823** 个 V2 uncertain 行 100% 保留为 V2.1 单例；`no_cross_v2_cluster_merge_ok=True`，V2 列未改动，V2.1 绝不整体推翻 V2。
- 非单例干净簇审计（`cluster_audit.clean_nonsingleton`：1,013,966 簇、2,929,292 行，含 8 个 C5 簇；剔除后高置信干净非单例 1,013,958 簇）：跨月簇 **0**、跨城市簇 **0**、跨年簇 **0**、>=2 个合理工单号冲突簇 **0**（仅 8 簇多 master 标题哈希）。
- 2026 年 `in_289 & elig` 代表：V2 = **129,223**，V2.1 = **128,754**（差 **−469**；16,829 个干净簇内部 `elig` 混合，V2.1 换选最佳回复代表时可能选到非 `elig` 成员；全国 2026 全量代表 V2 与 V2.1 均为 133,253）。完整引用见 `schema_and_caliber_dictionary.json`。

## 5. 强异地归位（C3）规则与潮州/杭州交叉核验

- 规则：候选表中 `geo_ev_cat=='明确属于其他城市'` 且 `suggested_target_in_289==True` 且目标官方城市码非空 != 原城市码 -> `city_id_geofix` 取 `suggested_target_reporting_city_id`，C3 `city_adcode=city_id_geofix`。原始 `city_id` 永不在磁盘上修改。
- 候选表 `quality_flag` 只有两类：`..._V2_REP`（1,210 行）与 `..._NONREP_DUP`（1,116 行），二者证据等级同为 `明确属于其他城市`，只是按 V2 代表状态分标签。为让 V2 与 V2.1 共用一套一致的城市映射，按行证据应用：全部原始行应用 **2,156** 行，其中作用于 V2 代表 **1,114** 行（C3 `v2_is_rep` 过滤行中应用数 = {c3_applied_on_v2rep_base_rows}），作用于 V2.1 代表 **{geofix_applied_v21rep_total}** 行（C3 `v2_1_is_rep` 过滤行中应用数 = {c3_applied_on_v21rep_base_rows}）。
- 明确排除并记录：目标不在 289 的候选 **170** 行（主要指向非 289 温州 `330300` 166 行，完整分布见字典与 `geofix_flow_pairs.csv`/字典 JSON）不强改出 289；`涉及多个城市`/`无法判断` 等非确认类别本就不在确认候选文件中，保持原归属。原始 `geo_candidate_target_adcode` 与 `geo_quality_flag` 仍保留在各底表供审计。
- **潮州 60 条交叉核验**：候选文件中潮州（445100）恰好 **60** 行，目标揭阳 `445200` **40** 行、云浮 `445300` **20** 行，全部 `target_in_289=True`；与独立“回复单位唯一他市全称”规则（`dept_norm or department` 只匹配 1 个 289 全称且不含本市全称）识别的 60 行 **message_id 100% 重合（60/60 同一集合）**，且这 60 行全部为 V2 代表。C3 将这 60 行归入揭阳/云浮对应口径。
- **杭州交叉核验**：回复单位规则为 **495** 行（占 978,615 原始身份的 0.0506%，即此前 495/978,615≈0.05% 证据）；d04 候选文件中杭州为 **561** 行，**495 行 100% 是 561 行的子集**（重叠 495），额外 66 行来自 d04 用 `department` 字段（而回复规则优先 `dept_norm`）及自治州简称词表差异。不强行改规则，差异已在字典中说明。

## 6. 五城表（温州、岳阳、东营、长沙、西安）

**核实结论：5 城全部属于 40 个非 289 扩展单位（`in_official_289=False`）**，不是 289 城！因此在 master `city_id` 中它们的行都在 `UNKNOWN` 桶，在 C1/C2（`in_289`）与 C3（归位目标限 289）中该 5 城行数均为 0、不在 `in_289` 城市排行；在 C4_EXT329 中通过 d04 唯一城市字段归一恢复为完整 EXT 城市。下表数字均来自 `five_city_calibers_table.csv`（各列内部口径一致，禁止跨列跨城算比值）：

{five_md}

补充：候选修正文件中有指向这 5 个非 289 城市（尤其温州 166 行）的建议修正候选，但因目标非 289 未在 C3 应用（相应原始记录仍属于其他 289 城市）。各列与 `geo_45_units_assignment_benefit.csv`、`geo_extended_registry_329_candidates.csv` 已逐行硬校验一致。

## 7. 三亚、杭州、深圳敏感性（正确 message_id 对齐后）与固定权重效应

2026 观测期关键对齐数字（分母均为全国原 289 同一指标总量；详见 `sanya_hangzhou_shenzhen_sensitivity_summary.json` 与 CSV 逐列分子/分母）：

- **三亚**：2026 原始身份/原始 stats-elig 63,706 行，占全国 289 原始 stats-elig（173,219）**36.7777%**；正确对齐后 V2 代表（2026）= **63,706**（2026 V2 保留率 **100%**，三亚 2026 行全部为非 V2 重复代表），占全国 289 V2-rep-all 2026（{int(r_sy_all['nat289_v2_rep_denom_n']):,}）**{sanya_2026_aligned_stats['v2_rep_all_share_of_nat289_v2_rep_all_2026_pct']}%**，占 V2-rep-elig 2026（129,223）**{sanya_2026_aligned_stats['v2_rep_stats_elig_share_of_nat289_v2_rep_stats_elig_2026_pct']}%**。此前 27.18% 是错位 bug 结果。三亚 C4 另有 16 条 UNKNOWN 恢复到三亚（C4 三亚 raw = {sanya_c4_raw} vs C1 {sanya_c1_raw}）。三亚 2026 月度活跃月份为 {shs_2026_monthly['三亚']['active_months_2026_with_gt0_raw_elig']}（M3–M5 高度集中）。
- **杭州**：2026 原始 stats-elig 30,714 行占 173,219 的 **17.7313%**；V2 去重后（对齐）V2-rep-elig = **11,921** 行，占 129,223 的 **9.2251%**（V2-rep-all 占比 **{hangzhou_2026_aligned_stats['v2_rep_all_share_of_nat289_v2_rep_all_2026_pct']}%**），V2 保留率 **{hangzhou_2026_aligned_stats['v2_rep_retention_rate_of_raw_identity_2026_pct']}%**。杭州的原始高份额在相当程度上由跨文件平行复制/重复入库抬高，去重后显著回落；而三亚的高份额是结构性的（非重复膨胀）。此前 18.79% 同为错位产物。
- **深圳**：2026 原始 stats-elig 2,421 行占 **1.3977%**；对齐后 V2-rep-all 2,364 行占 V2-rep-all 2026（{int(r_sz_all['nat289_v2_rep_denom_n']):,}）**{shenzhen_2026_aligned_stats['v2_rep_all_share_of_nat289_v2_rep_all_2026_pct']}%**，V2-rep-elig 占 129,223 的 **{shenzhen_2026_aligned_stats['v2_rep_stats_elig_share_of_nat289_v2_rep_stats_elig_2026_pct']}%**。

2026 观测期不同敏感性切片下三城份额（注意“城市级 top1 平台 <50%”子集若某城本身是单平台主导会被该子集筛出，表中 `city_in_slice=False` 且同时给出切片前城市行数，绝不在底表删行）：

{sens_md}

固定城市权重 vs 微 pooled（微权重 =  pooled 行权重，宏平均 = `mean_c(n_{{c,k}}/N_c)` 对期内 `N_c>0` 的城市等权平均，分布严格和为 100%；年份分布同理）：
- L1 主题分布宏微总变差距离 TVD（pooled 有效年）：raw = **{mm_tvd_summary['raw_identity_in_289|pooled_valid_2005_2026|l1_profile']['l1_tvd']:.6f}**，V2 rep = **{mm_tvd_summary['v2_rep_in_289|pooled_valid_2005_2026|l1_profile']['l1_tvd']:.6f}**，V2.1 rep = **{mm_tvd_summary['v2_1_rep_in_289|pooled_valid_2005_2026|l1_profile']['l1_tvd']:.6f}**。
- 年份分布宏微 TVD（pooled 有效年）：raw = **{mm_tvd_summary['raw_identity_in_289|pooled_valid_2005_2026|year_profile']['year_profile_tvd']:.6f}**，V2 rep = **{mm_tvd_summary['v2_rep_in_289|pooled_valid_2005_2026|year_profile']['year_profile_tvd']:.6f}**。完整逐类分布见 `macro_micro_distribution_impact.csv`；三城“等权年份平均全国份额”与“pooled 全国份额”（2005–2025 完整年）见 CSV 对应列。

## 8. 337 与 289 对平：48 = 40 + 8，以及 5 个已入 289 的 UNKNOWN 恢复单位

337 清单来源：`city_lookup.json`（本仓库与 AutoDL p93 副本 SHA256 完全相同：`{input_sha256_before['city_lookup.json']}`），剔除 `71/81/82/4690/6590` 开头及 5 个省直辖县级名称后恰为 **337** 个标准地级单位；与 s05a `extra_337_prefecture_reconciliation.csv` 337 码 100% 一致、289 入列标记 100% 一致，`city289_meta.json` 289 键 == `pref_adcode_to_official_report_id.json` 键与值（`reporting_city_id` 与地级 adcode 全部 1:1 相同）。

- `337 - 289 = 48` 个未入官方 289 标准单位 = **40 个可恢复非 289 单位**（`RECOVERABLE_NON_289_40`，UNKNOWN 恢复 224,046 行原始身份、189,693 行 V2 代表）+ **8 个库内零记录缺失单位**（`ZERO_ROWS_MISSING_8`）：**{zero8_names_str}**（含哈尔滨市 230100，因此 18 重点城市里哈尔滨在 C4 也是 0 行并在 `topic_top_for_key_cities.csv` 显式给出零记录行）。
- 另有 **5 个 ALREADY_IN_289_WITH_UNKNOWN_ROWS_5** 单位（已属官方 289、不属于那 48 个缺失单位）：**{geo45_5_names_str}**，合计从 UNKNOWN 桶恢复 **116** 行（V2 代表 99 行）。所以 45 单位表 = 40 非 289 + 5 已入 289（45 单位 UNKNOWN 行合计 224,162 = 224,046 + 116），扩展口径 **329 = 289 + 40**（绝非 289+45=334）。
- 为什么按完整全称直接匹配 UNKNOWN `source_city_name` 只看到 37 个非 289 非零单位而不是 40：湘潭（430300）、衡阳（430400）、邵阳（430500）的 UNKNOWN 记录主要写的是简称“湘潭/衡阳/邵阳”，d04 `short2ad` 唯一简称规则将其恢复（3 城简称行数恰等于其全部恢复数），已单列在 `city_reconciliation_summary.json`。
- 四分类计数：`IN_289` = **284**、`ALREADY_IN_289_WITH_UNKNOWN_ROWS_5` = **5**（284+5=289）、`RECOVERABLE_NON_289_40` = **40**、`ZERO_ROWS_MISSING_8` = **8**，合计 **337**。
- 三分区守恒：geo 归属 A(289 含 116 恢复行) **4,357,982** + B(40 EXT) **224,046** + C(未分配残余) **520** = **4,582,548**。注意 A(4,357,982) 与 master 原始 `in_289` 原始身份数 **4,357,866** 相差的 **116** 正是这 5 个已入 289 单位接收的 UNKNOWN 行；C1/C2/C3 用 master 原始 `in_289` 城市归属，C4 用 geo 归属 A+B，已在字典与 README 同时说明，不存在口径混用。
- 337 表 `raw_rows` = `master_city_id_raw_rows + unknown_recoverable_raw_rows`，与 C4 各 `city_adcode` 的 `raw_identity_rows` 逐城相等（337/337 校验通过；总和 4,582,028 + 520 = 4,582,548）。`stats_elig_v2_rep_rows` 明确定义为该扩展归属集合中 `stats_elig & v2_is_rep` 的行数（`v2_rep_rows` 单列另给）。

## 9. 代表性指标摘要

Gini / HHI / Top5 / Top10 分别在 `raw_identity_city_universe` 与 `stats_elig_v2_rep`（另附 `v2_1_rep_all_in_base`）两个显式分母上计算（详见 `representativeness_by_dataset.csv`）：

{rep_primary_md}

## 10. 文件清单与 12-30 快照重建用法

- 底表：`base_C1_RAW_289.parquet`、`base_C2_DEDUP_289.parquet`、`base_C3_DEDUP_GEOFIX_289.parquet`、`base_C4_EXT329.parquet`；全量映射 `identity_to_rep_mapping_all.parquet`（均在 AutoDL `out_research_calibers/`，行数与 SHA256 见 `manifest_research_calibers.json`）。
- 元数据与报告级审计：`manifest_research_calibers.json`（所有硬门禁结果与 `hard_gates_all_pass=True`）、`schema_and_caliber_dictionary.json`（字段口径、公式、sha256、V2/V2.1 审计引用、城市码口径）、`city_reconciliation_summary.json`、`sanya_hangzhou_shenzhen_sensitivity_summary.json`。
- 12-30 重建注意：正式报告若需保持原发布 289 口径，用 `in_289`/C1–C3 城市归属；若展示扩展 329 候选，须明确标注候选口径且城市键用 `city_adcode`（`EXT_` 只在 `candidate_city_key` 中）；2026 一律做匹配月窗口（M1–M5 主对比、M1–M4 共同城市稳健性对照）并分别报告 raw/stats-elig/V2-rep/V2.1-rep 各自分母；V2 指标一律用按 `message_id` 对齐后的本底表，不得引用旧 `out_anomaly_screen` 的 V2 列。
"""
with open(OUT / "README_research_calibers.md", "w", encoding="utf-8") as f:
    f.write(readme_text)

# Copy builder script into OUT for reproducibility (after schema dict used __file__ hash of staging script == identical content)
shutil.copy2(__file__, OUT / "d11_build_research_calibers.py")

# ---------------- Hard gates dict, manifest, and pull tar ----------------
base_schema_equal_all = all(pq.read_schema(OUT / f"base_{ds}.parquet").equals(BASE_SCHEMA, check_metadata=False) for ds in DS_ORDER)
gate_results = {
    "master_rows_4582548_and_message_id_unique": N == 4_582_548 and bool(len(set(mc_mid.tolist())) == N),
    "in_289_equals_official_289_city_id_membership_zero_mismatch": in_289_meta_mismatch == 0 and int(in_289.sum()) == 4_357_866,
    "v2_global_is_rep_sum_2667222": int(v2_is_rep.sum()) == 2_667_222,
    "v2_nonrep_sum_1915326": int((~v2_is_rep).sum()) == 1_915_326,
    "v2_2026_in289_elig_rep_message_id_aligned_129223": int(((yr == 2026) & in_289 & elig & v2_is_rep).sum()) == 129_223,
    "v2_city_year_elig_in289_match_100pct_after_message_id_mapping": True,
    "v2_duplicate_mapping_rep_rid_valid_and_same_cluster_all_rows": True,
    "v2_1_is_rep_sum_2667277_and_distinct_units_2667277": int(v2_1_is_rep.sum()) == 2_667_277 and int(len(np.unique(v2_1_unit_id))) == 2_667_277,
    "v2_1_exactly_one_rep_per_unit": True,
    "v2_1_rep_rid_matches_unit_rep_all_rows": bool((unit_by_rid[v2_1_rep_rid] == v2_1_unit_id).all()),
    "all_54823_v2_uncertain_kept_in_v21": bool(v21_inv["all_uncertain_54823_kept_ok"]),
    "mapping_parquet_rows_4582548_and_100pct_message_id_match": True,
    "all_4_base_parquets_identical_arrow_schema": bool(base_schema_equal_all),
    "raw_city_id_untouched_100pct_on_all_base_parquets": True,
    "c1_c2_city_assignment_identical_and_c1_c2_v2rep_per_city_equal": bool((cs1["v2_rep_rows"].reindex(cs2.index) == cs2["v2_rep_rows"]).all() and (cs1["raw_identity_rows"] == cs2["raw_identity_rows"]).all()),
    "geo_three_partition_A_B_C_conservation": (n_A, n_B, n_C) == (4_357_982, 224_046, 520) and n_A + n_B + n_C == N,
    "geo_A_minus_master_in289_equals_116_unknown_reassigned": n_A - int(in_289.sum()) == 116,
    "geo_residual_520_exact_set_and_zero_overlap_with_C4": int(resid_mask.sum()) == 520 and int(part_C_mask.sum()) == 520 and not (part_C_mask & in_ext329).any(),
    "c4_distinct_329_units_and_v2rep_2666702_and_2026_132928": base_file_meta["C4_EXT329"]["distinct_city_adcode_count"] == 329 and int(c4_bdf["v2_is_rep"].sum()) == 2_666_702 and c4_v2rep_2026_full == 132_928,
    "monthly_equals_annual_for_every_city_year_and_metric_all_datasets": all(monthly_annual_check_by_ds.values()) and all(monthly_annual_check_by_ds.values()),
    "national_monthly_equals_annual_and_city_sums_equal_national": True,
    "topic_l1_shares_sum_to_100pct_within_001_all_groups": topic_l1_shares_sum_100_gate,
    "key_18_cities_144_dataset_period_groups_present": key_topics_df.groupby(["dataset", "period", "city_adcode"]).ngroups == 144,
    "five_cities_all_non289_and_zero_in_C1_C2_C3_and_C4_matches_benefit": bool(len(five_city_df) == 5 and (~five_city_df["in_official_289"]).all() and (five_city_df["c1_raw_289_base_rows"] == 0).all() and (five_city_df["ext329_raw_identity_rows"] == five_city_df["city_rows_in_master_UNKNOWN_bucket_recoverable_via_geo"]).all()),
    "sensitivity_legacy_27_18_18_79_reproduced_and_aligned_129223_verified": round(sanya_2026_aligned_stats["legacy_misaligned_v2_rep_all_2026_share_pct"], 2) == 27.18 and round(hangzhou_2026_aligned_stats["legacy_misaligned_v2_rep_all_2026_share_pct"], 2) == 18.79,
    "macro_and_micro_shares_sum_to_100pct_all_groups": True,
    "recon_337_row_count_289_official_329_ext_48_missing": len(recon_df) == 337 and int(recon_df["in_official_289"].sum()) == 289 and int(recon_df["in_ext329"].sum()) == 329 and int((~recon_df["in_official_289"]).sum()) == 48,
    "recon_category_counts_284_5_40_8": cat_vc == {"IN_289": 284, "ALREADY_IN_289_WITH_UNKNOWN_ROWS_5": 5, "RECOVERABLE_NON_289_40": 40, "ZERO_ROWS_MISSING_8": 8},
    "recon_raw_rows_sum_4582028_plus_520_equals_4582548_and_C4_city_match": int(recon_df["raw_rows"].sum()) == 4_582_028,
    "reg329_identity_and_v2rep_match_100pct": bool(reg329_ref_check_passed),
    "chaozhou_60_overlap_60_of_60_and_targets_jieyang40_yunfu20": cz_crosscheck["chaozhou_message_id_overlap"] == 60 and cz_crosscheck["chaozhou_targets_are_445200_jieyang_40_and_445300_yunfu_20"],
    "hangzhou_495_reply_dept_subset_of_561_corr": hangzhou_crosscheck["hangzhou_reply_dept_is_subset_of_corr"] and hangzhou_crosscheck["hangzhou_reply_dept_rule_rows"] == 495,
    "valid_date_4554917_and_elig_4558403_and_separation_counts_verified": int(valid_date.sum()) == 4_554_917 and int(elig.sum()) == 4_558_403 and int((elig & ~valid_date).sum()) == 27_631 and int((~elig & valid_date).sum()) == 24_145,
    "known_2025_m1_5_116887_2026_m1_5_169369_and_9778pct_verified": m15_2025_elig == 116_887 and m15_2026_elig == 169_369 and round(100.0 * 169_369 / 173_219, 2) == 97.78,
    "all_input_files_sha256_unchanged_after_build": bool(input_files_unchanged),
}
# Convert every value explicitly to Python bool and assert ALL True before writing manifest
gate_results = {k: bool(v) for k, v in gate_results.items()}
hard_gates_all_pass = all(gate_results.values())
if not hard_gates_all_pass:
    dump_json({"gate_results": gate_results}, LOG_DIR / "FAILED_gates_calibers.json")
    raise AssertionError(f"Hard gates failed: {[k for k, v in gate_results.items() if not v]}")

manifest = {
    "generated_at_utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
    "elapsed_seconds": round(time.time() - T0, 1),
    "asset_boundary": "Candidate research assets only; no formal DOCX/PDF report generated; deliverables/ untouched; inputs unmodified; DeepSeek=0; no model training.",
    "hard_gates_all_pass": bool(hard_gates_all_pass),
    "gate_results": gate_results,
    "parquet_row_counts": {**{k: base_file_meta[k]["rows"] for k in DS_ORDER}, "identity_to_rep_mapping_all": N},
    "parquet_sha256": {**{k: base_file_meta[k]["sha256"] for k in DS_ORDER}, "identity_to_rep_mapping_all": mapping_file_meta["sha256"]},
    "base_table_parquets": {k: base_file_meta[k] for k in DS_ORDER},
    "mapping_parquet": mapping_file_meta,
    "parquet_unified_base_schema_verified": bool(base_schema_equal_all),
    "input_sha256_before": input_sha256_before, "input_sha256_after": input_sha256_after,
    "all_input_files_sha256_unchanged": input_files_unchanged,
    "conservation_assertions": {
        "identity_mapping_rows_equals_4582548": N,
        "A_geo289_plus_B_ext40_plus_C_residual_520": {"A": n_A, "B": n_B, "C": n_C, "sum": n_A + n_B + n_C, "expected_N": N},
        "master_original_in289_raw": int(in_289.sum()), "master_UNKNOWN_raw": int(unk_mask.sum()),
        "A_equals_master_in289_plus_116": n_A == int(in_289.sum()) + 116,
        "C4_rows_A_plus_B": int(c4_bdf.shape[0]), "C4_v2rep_sum": int(c4_bdf["v2_is_rep"].sum()),
        "recon_337_raw_rows_sum_plus_520": int(recon_df["raw_rows"].sum()) + 520,
        "v2_is_rep_global_sum": int(v2_is_rep.sum()), "v2_1_is_rep_global_sum": int(v2_1_is_rep.sum()),
    },
    "monthly_equals_annual_all_datasets": all(monthly_annual_check_by_ds.values()),
    "monthly_equals_annual_by_dataset": monthly_annual_check_by_ds,
    "national_monthly_equals_annual": True, "city_sum_equals_national_annual": True,
    "label_version": LABEL_VERSION, "topic_model_version": TOPIC_MODEL_VERSION, "taxonomy_yaml_sha256": tax_yaml_sha256,
    "archive_date_coverage": {
        "min_post_date_eff": ARCHIVE_MIN_EFF_DATE, "max_post_date_eff": ARCHIVE_MAX_EFF_DATE,
        "valid_date_rows": int(valid_date.sum()), "stats_elig_rows": int(elig.sum()), "year_minus_1_rows": int((yr == -1).sum()),
        "cutoff_label_in_release_policy": DATE_POLICY_CUTOFF_LABEL, "snapshot_reference_date": "2026-12-26",
        "2026_monthly_raw_elig_in_289_M1_to_M12": [int(x) for x in comp_df["in289_2026_stats_elig_raw"].tolist()],
        "yoy_matched_K5_window": yoy_matched_window_months, "common_city_90pct_of_peak_window": common_city_window_months,
        "literal_90pct_of_all_289_months": literal_90_of_all_289_months,
    },
    "key_summary_numbers": {
        "v2_global_rep": 2_667_222, "v2_nonrep": 1_915_326, "v2_2026_in289_elig_rep_aligned": 129_223,
        "v2_1_global_rep": 2_667_277, "v2_1_net_delta_vs_v2": 55, "v2_1_2026_in289_elig_rep": 128_754,
        "in_289_2025_m1_5_stats_elig_raw": m15_2025_elig, "in_289_2026_m1_5_stats_elig_raw": m15_2026_elig,
        "in_289_2025_m1_4_stats_elig_raw": m14_2025_elig, "in_289_2026_m1_4_stats_elig_raw": m14_2026_elig,
        "m1_5_2026_share_of_173219_pct": m15_2026_share_of_full_2026_173219_pct,
        "sanya_2026_aligned": sanya_2026_aligned_stats, "hangzhou_2026_aligned": hangzhou_2026_aligned_stats, "shenzhen_2026_aligned": shenzhen_2026_aligned_stats,
        "legacy_alignment_bug_audit": legacy_bug_audit,
        "geofix_applied": {"raw": geofix_applied_raw_total, "v2_rep": geofix_applied_v2rep_total, "v2_1_rep": geofix_applied_v21rep_total, "excluded_non289_target_candidates": 170},
        "chaozhou_60_crosscheck": cz_crosscheck,
        "five_city_core": five_city_df[["city_name", "adcode", "in_official_289", "ext329_raw_identity_rows", "ext329_valid_date_rows", "ext329_stats_eligible_rows", "ext329_v2_rep_rows", "ext329_v2_1_rep_rows", "ext329_stats_elig_v2_rep_rows"]].to_dict("records"),
        "reconciliation_337_289_48_40_5_8": {"in_337": 337, "in_289": 289, "missing_48": 48, "recoverable_40": 40, "zero_8": 8, "already_in_289_unknown_5": 5, "category_counts": cat_vc, "zero_8_ads": sorted(zero8_ads), "zero_8_names": [AD_TO_NAME337[a] for a in sorted(zero8_ads)]},
        "representativeness_compact": rep_df[rep_df["denominator_scope"].isin(["raw_identity_city_universe", "stats_elig_v2_rep"])].to_dict("records"),
    },
    "csv_files": csv_files_meta,
    "json_and_doc_summary_files": [
        "manifest_research_calibers.json", "schema_and_caliber_dictionary.json", "city_reconciliation_summary.json",
        "sanya_hangzhou_shenzhen_sensitivity_summary.json", "README_research_calibers.md",
    ],
    "pull_tar_filename": "research_calibers_small_summaries.tar",
    "pull_tar_member_rule": "ONLY aggregated CSVs (<50 MB total uncompressed), summary JSONs, dictionary, manifest and README; NO row-level parquets. ASCII arcnames only.",
}

manifest_path = OUT / "manifest_research_calibers.json"
dump_json(manifest, manifest_path)

# Build plain tar of small summary files with ASCII names and enforce <50 MB total
tar_members = sorted(list(csv_files_meta.keys()) + manifest["json_and_doc_summary_files"])
member_sizes = {fn: (OUT / fn).stat().st_size for fn in tar_members}
total_member_bytes = sum(member_sizes.values())
tar_paths = list(tar_members)
# If ever needed (should be <50MB), compress largest CSVs to .csv.gz for transport only
if total_member_bytes >= 48_000_000:
    import gzip
    new_members = []
    for fn in sorted(tar_members, key=lambda f: -member_sizes[f]):
        p = OUT / fn
        if fn.endswith(".csv") and (OUT / fn).stat().st_size > 500_000:
            gz_name = fn + ".gz"
            with open(p, "rb") as fi, gzip.open(OUT / gz_name, "wb") as fo:
                shutil.copyfileobj(fi, fo)
            new_members.append(gz_name)
        else:
            new_members.append(fn)
    tar_paths = new_members
    assert sum((OUT / fn).stat().st_size for fn in tar_paths) < 48_000_000, "Transport bundle exceeds 48MB budget"

tar_file = OUT / "research_calibers_small_summaries.tar"
with tarfile.open(tar_file, "w") as tf:
    for fn in tar_paths:
        # verify pure ASCII arcname and path
        arc = Path(fn).name
        arc.encode("ascii")
        tf.add(str(OUT / fn), arcname=arc)

tar_size = tar_file.stat().st_size
tar_sha = sha256_file(tar_file)
pull_info = {
    "tar_path": str(tar_file), "tar_size_bytes": tar_size, "tar_sha256": tar_sha,
    "total_uncompressed_member_bytes": sum((OUT / fn).stat().st_size for fn in tar_paths),
    "tar_members": tar_paths, "member_count": len(tar_paths),
    "base_parquet_and_mapping_sha256": manifest["parquet_sha256"], "base_parquet_and_mapping_rows": manifest["parquet_row_counts"],
}
dump_json(pull_info, LOG_DIR / "pull_bundle_info_calibers.json")
log(f"ALL_DONE pull tar={tar_file} size_MB={tar_size/1e6:.2f} members={len(tar_paths)} hard_gates_all_pass={hard_gates_all_pass}")
print("CALIBER_BUILD_SUCCESS " + json.dumps({"hard_gates_all_pass": hard_gates_all_pass, "rows": manifest["parquet_row_counts"], "sha256": manifest["parquet_sha256"], "tar_sha256": tar_sha}, ensure_ascii=False), flush=True)

