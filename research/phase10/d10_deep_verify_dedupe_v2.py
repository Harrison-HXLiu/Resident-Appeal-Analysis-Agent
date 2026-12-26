# -*- coding: utf-8 -*-
"""d10_deep_verify_dedupe_v2.py — Deep verification of V2 historical dedupe and V2.1 candidate build.

Pure offline deterministic data engineering: NO DeepSeek/model labeling/training, NO crawling, NO lab/Tencent changes.
Runs on AutoDL reading input dir (default /root/autodl-tmp/p10_offline_work/input, env P10_INPUT_DIR override).

Reproduce (AutoDL):
  cd /root/autodl-tmp/p10_offline_work && \
  nice -n 15 env OMP_NUM_THREADS=4 OPENBLAS_NUM_THREADS=4 P10_INPUT_DIR=/root/autodl-tmp/p10_offline_work/input \
  /root/autodl-tmp/rads/venv/bin/python -B scripts/d10_deep_verify_dedupe_v2.py
Smoke test (schema + invariant path only, seconds):
  /root/autodl-tmp/rads/venv/bin/python -B scripts/d10_deep_verify_dedupe_v2.py --smoke
"""
import argparse
import datetime
import glob
import hashlib
import json
import os
import re
import time
from collections import Counter

import numpy as np
import pandas as pd
import psutil
import pyarrow as pa
import pyarrow.parquet as pq

PARAM_VERSION = "dedupe-v2.1-20261226"
SEED = 20261226
EXPECTED_N = 4_582_548
T0 = time.time()


def log(msg):
    line = f"[{datetime.datetime.now(datetime.timezone.utc).strftime('%H:%M:%S')} +{time.time()-T0:.1f}s rss={psutil.Process().memory_info().rss/1e9:.2f}GB] {msg}"
    print(line, flush=True)


def sha256_file(path, chunk=4 * 1024 * 1024):
    h = hashlib.sha256()
    with open(path, "rb") as f:
        for b in iter(lambda: f.read(chunk), b""):
            h.update(b)
    return h.hexdigest()


def atomic_json(obj, path):
    tmp = path + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(obj, f, ensure_ascii=False, indent=2)
    os.replace(tmp, path)


def atomic_text(text, path):
    tmp = path + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        f.write(text)
    os.replace(tmp, path)


def write_parquet_df(df, path, schema, batch_size=150_000):
    """Atomic pyarrow write with explicit schema (incl. dictionary columns)."""
    tmp = path + ".tmp"
    writer = None
    n = 0
    try:
        for st in range(0, len(df), batch_size):
            sub = df.iloc[st:st + batch_size]
            data = {}
            for c in schema.names:
                arr = sub[c].to_numpy(dtype=object)
                m = pd.isna(arr)
                if m.any():
                    arr[m] = None
                data[c] = arr.tolist()
            t = pa.Table.from_pydict(data, schema=schema)
            if writer is None:
                writer = pq.ParquetWriter(tmp, schema, compression="snappy")
            writer.write_table(t)
            n += t.num_rows
        if writer is not None:
            writer.close()
            writer = None
        assert n == len(df), f"written rows {n} != df {len(df)}"
        os.replace(tmp, path)
    finally:
        if writer is not None:
            writer.close()
        if os.path.exists(tmp):
            os.remove(tmp)
    return n


MAP_SCHEMA = pa.schema([
    ("rid_idx", pa.int64()), ("message_id", pa.string()), ("v2_cluster_id", pa.int64()),
    ("v2_1_unit_id", pa.int64()), ("v2_is_rep", pa.bool_()), ("v2_1_is_rep", pa.bool_()),
    ("v2_1_action", pa.dictionary(pa.int8(), pa.string())),
    ("v2_1_reason", pa.dictionary(pa.int16(), pa.string())),
    ("v2_1_cluster_class", pa.dictionary(pa.int8(), pa.string())),
    ("v2_rule_code", pa.dictionary(pa.int16(), pa.string())),
    ("cluster_size", pa.int32()), ("v2_1_unit_size", pa.int32()),
])

NONREP_MAP_SCHEMA = pa.schema([
    ("rid_idx", pa.int64()), ("message_id", pa.string()), ("v2_1_unit_id", pa.int64()),
    ("rep_rid", pa.int64()), ("v2_1_is_rep", pa.bool_()),
])

REP_SCHEMA = pa.schema([
    ("rid_idx", pa.int64()), ("message_id", pa.string()), ("v2_cluster_id", pa.int64()),
    ("v2_1_unit_id", pa.int64()), ("v2_1_action", pa.dictionary(pa.int8(), pa.string())),
    ("cluster_size", pa.int32()), ("v2_1_unit_size", pa.int32()),
    ("post_date", pa.string()), ("year", pa.int16()), ("month", pa.int8()),
    ("ym_str", pa.string()), ("city_id", pa.dictionary(pa.int32(), pa.string())),
    ("city_name", pa.dictionary(pa.int16(), pa.string())), ("province", pa.dictionary(pa.int16(), pa.string())),
    ("elig", pa.bool_()), ("in_289", pa.bool_()), ("l1", pa.dictionary(pa.int8(), pa.string())),
    ("l2", pa.dictionary(pa.int16(), pa.string())), ("ctype", pa.dictionary(pa.int8(), pa.string())),
    ("fid", pa.int32()), ("source_file_id", pa.dictionary(pa.int32(), pa.string())),
    ("source_file_path", pa.dictionary(pa.int32(), pa.string())), ("body_len", pa.int32()),
    ("reply_len", pa.int32()), ("title_len", pa.int32()), ("orig_link", pa.string()),
    ("has_reply_body", pa.bool_()), ("has_dept", pa.bool_()), ("platform_key", pa.string()),
])

EDGE_SCHEMA = pa.schema([
    ("rid_idx", pa.int64()), ("message_id", pa.string()), ("v2_cluster_id", pa.int64()),
    ("v2_rule_code", pa.dictionary(pa.int16(), pa.string())), ("v2_rep_rid", pa.int64()),
    ("date_diff_days", pa.int32()), ("date_missing_pair", pa.bool_()), ("eff_year_diff", pa.bool_()),
    ("pd_year_diff", pa.bool_()), ("city_mismatch", pa.bool_()), ("blen_lt50_pair", pa.bool_()),
    ("blen_lt50_dup", pa.bool_()), ("nb_mismatch", pa.bool_()), ("bh40_mismatch", pa.bool_()),
    ("th_mismatch", pa.bool_()), ("master_th_mismatch", pa.bool_()),
    ("order_id_conflict", pa.bool_()), ("order_id_conflict_plaus", pa.bool_()),
    ("link_conflict", pa.bool_()), ("link_path_conflict", pa.bool_()),
    ("hot_body_or_title", pa.bool_()), ("same_fid_pair", pa.bool_()),
    ("pass_A1_pair", pa.bool_()), ("pass_A2_pair", pa.bool_()), ("pass_A3_pair", pa.bool_()),
    ("pass_any_direct_A1_A2_A3", pa.bool_()), ("in_a3_sample_30000", pa.bool_()),
])

SAMPLE_SCHEMA = pa.schema([
    ("method", pa.string()), ("city_id", pa.dictionary(pa.int32(), pa.string())),
    ("city_name", pa.string()), ("province", pa.string()), ("city_role", pa.string()),
    ("v2_cluster_id", pa.int64()), ("size_bin", pa.string()), ("cluster_size", pa.int32()),
    ("stratum_population_clusters", pa.int64()), ("sample_weight", pa.float64()),
    ("fid_count", pa.int32()), ("pm_plaus_count", pa.int32()), ("pm_any_count", pa.int32()),
    ("pd_min", pa.string()), ("pd_max", pa.string()), ("date_span_days", pa.int32()),
    ("distinct_ym_count", pa.int32()), ("distinct_eff_year_count", pa.int32()), ("city_id_count", pa.int32()),
    ("lk_nonempty_count", pa.int32()), ("blen_median", pa.float64()), ("blen_min", pa.int32()),
    ("rlen_ge10_share", pa.float64()), ("th_agreement_share", pa.float64()),
    ("master_title_hash_agreement_share", pa.float64()), ("rule_code_mix", pa.string()),
    ("v21_contradiction_flag", pa.bool_()), ("v2_cluster_protected_all_rep", pa.bool_()),
    ("ucode_member_count", pa.int32()), ("structural_label", pa.string()), ("scorecard_reasons", pa.string()),
])


def factorize_codes(str_list):
    """Return int32 codes with 0 = empty string '', 1..M for non-empty strings, plus uniques list (index 0 = '')."""
    obj = np.array([x if x else None for x in str_list], dtype=object)
    codes, uniques = pd.factorize(obj, sort=False)
    c = (codes.astype(np.int64) + 1).astype(np.int32)
    uniq = [""] + list(uniques)
    return c, uniq


def ordinal_from_date_str(s):
    if len(s) >= 10 and s[4] == "-" and s[7] == "-":
        try:
            return datetime.date(int(s[:4]), int(s[5:7]), int(s[8:10])).toordinal()
        except Exception:
            return -1
    return -1


def build_pmid_flags(uniques):
    """Return (d02_A1_ok_u, plausible_u) bool arrays aligned to uniques (index 0 = '')."""
    triv_literals = {"12345", "123456", "1234567", "12345678", "123456789", "1234567890",
                     "01234", "012345", "54321", "123123", "无编号", "暂无编号", "未知编号", "未填写",
                     "无工单号", "暂无", "未知", "无单号", "暂缺", "缺失"}
    n = len(uniques)
    d02_u = np.zeros(n, bool)
    plaus_u = np.zeros(n, bool)
    triv_reason_u = np.zeros(n, np.int8)  # 0 none, 1 d02_fail, 2 repeated_char, 3 sequential, 4 literal
    for i in range(1, n):
        s = uniques[i]
        L = len(s)
        d02 = (L >= 5 and s.strip("0") != "")
        d02_u[i] = d02
        is_dig = s.isdigit()
        is_rep_char = len(set(s)) == 1
        is_seq = False
        if is_dig and L >= 5:
            d0 = int(s[0])
            if all(int(s[j]) == (d0 + j) % 10 for j in range(L)) or all(int(s[j]) == (d0 - j) % 10 for j in range(L)):
                is_seq = True
        triv = (not d02) or is_rep_char or is_seq or (s.lower() in triv_literals)
        plaus_u[i] = d02 and not triv
        triv_reason_u[i] = 1 if not d02 else (2 if is_rep_char else (3 if is_seq else (4 if (s.lower() in triv_literals) else 0)))
    return d02_u, plaus_u, triv_reason_u


def pair_evidence_masks(nr, rp, arrays):
    """Vectorized pair checks for nonrep row indices nr and candidate rep row indices rp."""
    nb, th, bh40 = arrays["nb"], arrays["th"], arrays["bh40"]
    blen, date_ord, pm_c, lk_c = arrays["blen"], arrays["date_ord"], arrays["pm_c"], arrays["lk_c"]
    city_c, pm_d02_ok = arrays["city_c"], arrays["pm_d02_ok"]
    pm_plaus_ok, hot_row = arrays["pm_plaus_ok"], arrays["hot_row"]
    miss = (date_ord[nr] < 0) | (date_ord[rp] < 0)
    dd = np.where(miss, -1, np.abs(date_ord[nr].astype(np.int64) - date_ord[rp].astype(np.int64))).astype(np.int64)
    nb_eq = nb[nr] == nb[rp]
    nb_nc = nb_eq | (nb[nr] == 0) | (nb[rp] == 0)
    pm_conf = (pm_c[nr] > 0) & (pm_c[rp] > 0) & (pm_c[nr] != pm_c[rp])
    lk_conf = (lk_c[nr] > 0) & (lk_c[rp] > 0) & (lk_c[nr] != lk_c[rp])
    bl_sh_pair = (blen[nr] < 50) | (blen[rp] < 50)
    hot_pair = hot_row[nr] | hot_row[rp]
    city_eq = city_c[nr] == city_c[rp]
    th_eq = th[nr] == th[rp]

    a1 = pm_d02_ok[nr] & (pm_c[nr] == pm_c[rp]) & (pm_c[nr] > 0) & (~miss) & (dd == 0) & city_eq & nb_nc
    a2 = (lk_c[nr] > 0) & (lk_c[nr] == lk_c[rp]) & nb_nc & (~pm_conf) & (~miss) & (dd <= 2)
    a3 = (~bl_sh_pair) & nb_eq & (nb[nr] != 0) & (~hot_pair) & th_eq & (th[nr] != 0) & city_eq & (~miss) & (dd == 0) & (~pm_conf) & (~lk_conf)
    # bh40 variant of A3
    a3_bh40 = (~bl_sh_pair) & (bh40[nr] == bh40[rp]) & (bh40[nr] != 0) & (~hot_pair) & th_eq & (th[nr] != 0) & city_eq & (~miss) & (dd == 0) & (~pm_conf) & (~lk_conf)
    any_p = a1 | a2 | a3
    out = {
        "miss": miss, "dd": dd, "nb_eq": nb_eq, "bh40_eq": bh40[nr] == bh40[rp], "th_eq": th_eq,
        "city_eq": city_eq, "pm_conf": pm_conf, "lk_conf": lk_conf,
        "lk_path_conf": (arrays["lk_path_c"][nr] > 0) & (arrays["lk_path_c"][rp] > 0) & (arrays["lk_path_c"][nr] != arrays["lk_path_c"][rp]),
        "bl_sh_pair": bl_sh_pair, "bl_sh_dup": blen[nr] < 50, "hot_pair": hot_pair,
        "same_fid": arrays["fid"][nr] == arrays["fid"][rp],
        "pm_conf_plaus": pm_plaus_ok[nr] & pm_plaus_ok[rp] & (pm_c[nr] != pm_c[rp]),
        "a1": a1, "a2": a2, "a3": a3, "a3_bh40": a3_bh40, "any": any_p,
        "eff_year_diff": arrays["year_arr"][nr] != arrays["year_arr"][rp],
        "pd_year_diff": arrays["pd_year"][nr] != arrays["pd_year"][rp],
        "master_th_eq": arrays["master_th"][nr] == arrays["master_th"][rp],
    }
    return out



def check_assert(ctx, name, cond, detail=""):
    ok = bool(cond)
    ctx["assertions"][name] = {"passed": ok, "detail": str(detail)}
    if not ok:
        raise AssertionError(f"HARD ASSERTION FAILED: {name}: {detail}")
    log(f"ASSERT OK {name}: {detail}")


def smoke_test(work_dir):
    os.makedirs(os.path.join(work_dir, "tmp_smoke"), exist_ok=True)
    p = os.path.join(work_dir, "tmp_smoke", "smoke_map.parquet")
    df = pd.DataFrame({
        "rid_idx": np.arange(12, dtype=np.int64), "message_id": [f"m{i}" for i in range(12)],
        "v2_cluster_id": np.ones(12, np.int64), "v2_1_unit_id": np.arange(1, 13, dtype=np.int64),
        "v2_is_rep": [True] + [False] * 11, "v2_1_is_rep": [i % 2 == 0 for i in range(12)],
        "v2_1_action": ["CHOSEN_BEST_REP", "RETAINED_AS_NONREP"] * 6,
        "v2_1_reason": ["BEST_INFO_REP_SAME_AS_V2", "NONREP_VERIFIED_PAIR"] * 6,
        "v2_1_cluster_class": ["HIGH_CONF_CLEAN"] * 12, "v2_rule_code": ["A3"] * 12,
        "cluster_size": np.full(12, 12, np.int32), "v2_1_unit_size": np.full(12, 2, np.int32),
    })
    # verify dictionary schema roundtrip and rep count == distinct unit count on each unit subset
    n = write_parquet_df(df, p, MAP_SCHEMA, batch_size=5)
    assert n == 12
    back = pq.read_table(p).to_pandas()
    assert len(back) == 12 and back["v2_1_is_rep"].sum() == 6
    os.remove(p)
    for sname, sch in (("REP", REP_SCHEMA), ("EDGE", EDGE_SCHEMA), ("SAMPLE", SAMPLE_SCHEMA), ("N2R", NONREP_MAP_SCHEMA)):
        cols = {}
        for f in sch:
            t = f.type
            if pa.types.is_dictionary(t):
                v = "x"
            elif pa.types.is_boolean(t):
                v = True
            elif pa.types.is_floating(t):
                v = 1.5
            elif pa.types.is_integer(t):
                v = 1
            else:
                v = "s"
            cols[f.name] = [v, None if pa.types.is_string(t) else v, v]
        ps = os.path.join(work_dir, "tmp_smoke", f"smoke_{sname}.parquet")
        write_parquet_df(pd.DataFrame(cols), ps, sch, batch_size=2)
        bt = pq.read_table(ps)
        assert bt.num_rows == 3 and bt.schema.equals(sch, check_metadata=False), f"{sname} schema mismatch {bt.schema}"
        os.remove(ps)
    log("SMOKE_TEST_PASS all 5 output schemas atomic write + dictionary encoding verified")


def n_distinct_per_cluster(cid, K, vals, valid_mask=None):
    order_cid = np.argsort(cid, kind="stable")
    cs_c = cid[order_cid]
    v = vals[order_cid]
    keep = valid_mask[order_cid] if valid_mask is not None else np.ones(len(v), bool)
    sc, sv = cs_c[keep], v[keep]
    o = np.lexsort((sv, sc))
    sc, sv = sc[o], sv[o]
    first = np.empty(len(sc), bool)
    first[0] = True
    first[1:] = (sc[1:] != sc[:-1]) | (sv[1:] != sv[:-1])
    return np.bincount(sc[first], minlength=K + 1)[1:].astype(np.int32)


def minmax_per_cluster(cid, K, vals, valid_mask):
    v = vals.astype(np.int64)
    big = np.iinfo(np.int64).max
    small = np.iinfo(np.int64).min
    out_min = np.full(K + 1, big, dtype=np.int64)
    out_max = np.full(K + 1, small, dtype=np.int64)
    np.minimum.at(out_min, cid, np.where(valid_mask, v, big))
    np.maximum.at(out_max, cid, np.where(valid_mask, v, small))
    has = np.zeros(K + 1, bool)
    np.logical_or.at(has, cid, valid_mask)
    out_min[~has] = -1
    out_max[~has] = -1
    return out_min[1:], out_max[1:]


def load_and_verify_inputs(IN, OUT, ctx):
    t0 = time.time()
    mc_p = os.path.join(IN, "master_compact.parquet")
    feat_files = sorted(glob.glob(os.path.join(IN, "dedupe_feat", "part_b*.parquet")))
    fl_p = os.path.join(IN, "v2/v2_all_records_flags.parquet")
    dm_p = os.path.join(IN, "v2/v2_duplicate_mapping.parquet")
    uc_p = os.path.join(IN, "v2/v2_uncertain_records.parquet")
    ref_scripts = [os.path.join(IN, "ref_scripts", f) for f in
                   ("d01_extract_dedupe_features.py", "d02_high_conf_dedupe_build.py", "d03_fast_s03_and_v2_report.py")]
    input_paths = [mc_p, fl_p, dm_p, uc_p] + feat_files + [os.path.join(IN, "dedupe_feat", "file_map.json")] + ref_scripts
    log(f"hashing {len(input_paths)} input files...")
    sha_start = {os.path.relpath(p, IN): sha256_file(p) for p in input_paths}
    ctx["input_paths"] = input_paths
    ctx["input_sha256_start"] = sha_start
    ctx["input_dir"] = IN
    log(f"input SHA256 done in {time.time()-t0:.1f}s")

    fl_cols = ["rid_idx", "message_id", "cluster_id", "cluster_size", "is_rep", "status", "rule_code", "uncertain_codes",
               "city_id", "scity", "post_date", "ym", "year", "fid", "elig", "dup_ing", "in_289", "blen", "rlen"]
    fl = pq.read_table(fl_p, columns=fl_cols).to_pandas()
    N = len(fl)
    assert N == EXPECTED_N, f"N={N}"
    check_assert(ctx, "rid_idx_sequential_0_to_N_minus_1",
                 np.array_equal(fl["rid_idx"].to_numpy(np.int64), np.arange(N, dtype=np.int64)), N)
    cid = fl["cluster_id"].to_numpy(np.int64)
    is_rep = fl["is_rep"].to_numpy(bool)
    sizes_row = fl["cluster_size"].to_numpy(np.int32)
    K = int(cid.max())
    sizes = np.bincount(cid, minlength=K + 1)[1:]
    check_assert(ctx, "v2_cluster_size_column_matches_actual_counts", np.array_equal(sizes[cid - 1], sizes_row))
    check_assert(ctx, "v2_cluster_id_contiguous_1_to_K", len(np.unique(cid)) == K, f"K={K}")
    n_rep_per_cl = np.bincount(cid[is_rep], minlength=K + 1)[1:]
    check_assert(ctx, "v2_clusters_rep_count_either_1_or_all",
                 bool(np.all((n_rep_per_cl == 1) | (n_rep_per_cl == sizes))))

    # V2 rep pointer and duplicate_mapping exact check
    rep_per_cl = np.full(K + 1, -1, dtype=np.int64)
    rep_per_cl[cid[is_rep & (sizes[cid - 1] > 1)]] = np.where(is_rep & (sizes[cid - 1] > 1))[0]
    # for clean multi clusters (n_rep_per_cl==1) rep_per_cl valid
    clean_multi = (sizes > 1) & (n_rep_per_cl == 1)
    prot_multi = (sizes > 1) & (n_rep_per_cl == sizes)
    rep_rid_v2 = rep_per_cl[cid]
    rep_rid_v2[is_rep] = np.arange(N, dtype=np.int64)[is_rep]
    nr_idx = np.where(~is_rep)[0].astype(np.int64)
    check_assert(ctx, "all_nonrep_rows_in_clean_single_rep_clusters", bool(np.all(n_rep_per_cl[cid[nr_idx] - 1] == 1)),
                 f"nonrep={len(nr_idx)}")
    dm = pq.read_table(dm_p, columns=["dup_rid", "rep_rid", "cluster_id"]).to_pandas()
    check_assert(ctx, "duplicate_mapping_rows_equal_nonrep", len(dm) == len(nr_idx), len(dm))
    dm = dm.sort_values("dup_rid")
    check_assert(ctx, "duplicate_mapping_rep_rid_exact_match", bool(np.array_equal(dm["rep_rid"].to_numpy(np.int64), rep_rid_v2[nr_idx])))
    check_assert(ctx, "duplicate_mapping_cluster_id_exact_match", bool(np.array_equal(dm["cluster_id"].to_numpy(np.int64), cid[nr_idx])))
    del dm

    uc_df = pq.read_table(uc_p, columns=["rid_idx"]).to_pandas()
    ucode = fl["uncertain_codes"].astype(str).to_numpy()
    ucode_nonempty = ucode != ""
    uc_rids = np.sort(uc_df["rid_idx"].to_numpy(np.int64))
    check_assert(ctx, "v2_uncertain_records_matches_flags_ucode_rows",
                 len(uc_rids) == int(ucode_nonempty.sum()) and np.array_equal(uc_rids, np.where(ucode_nonempty)[0]),
                 f"count={len(uc_rids)}")
    del uc_df

    # Uncertain atom code counts
    atom_cnt = Counter()
    for s in ucode[ucode_nonempty]:
        for a in s.split(";"):
            if a:
                atom_cnt[a] += 1

    # Master compact load and message_id alignment verification
    mc_cols = ["message_id", "city_id", "city_name", "province", "year", "month", "post_date_eff", "elig", "in_289",
               "body_len", "reply_len", "title_len", "has_reply_body", "has_dept", "norm_body_h64", "norm_title_h64",
               "source_file_id", "source_file_path", "platform_key", "l1", "l2", "ctype", "source_city_name", "orig_link"]
    mc_file = pq.read_table(mc_p, columns=mc_cols).to_pandas()
    mc_mid_fileorder = mc_file["message_id"].astype(str).to_numpy()
    fl_mid = fl["message_id"].astype(str).to_numpy()
    same_pos_mismatch = int((mc_mid_fileorder != fl_mid).sum())
    mc_id_index = pd.Index(mc_mid_fileorder)
    check_assert(ctx, "master_message_id_unique", mc_id_index.is_unique)
    mc_pos_by_rid = mc_id_index.get_indexer(fl_mid).astype(np.int64)
    check_assert(ctx, "all_rid_message_ids_found_in_master", bool(np.all(mc_pos_by_rid >= 0)))
    # Build master aligned arrays by rid via indexing numpy values (avoid copying 4.58M string df repeatedly)
    mc_al = mc_file.iloc[mc_pos_by_rid].reset_index(drop=True)
    del mc_file
    mc_al_cols = {c: mc_al[c] for c in mc_al.columns}
    check_assert(ctx, "after_message_id_mapping_city_and_year_match_100pct",
                 bool((mc_al["city_id"].astype(str).to_numpy() == fl["city_id"].astype(str).to_numpy()).all() and
                      (mc_al["year"].to_numpy(np.int16) == fl["year"].to_numpy(np.int16)).all()))
    pd_eff = mc_al["post_date_eff"].astype(object).where(mc_al["post_date_eff"].notna(), "").to_numpy()
    pd_fl = fl["post_date"].astype(object).where(fl["post_date"].notna(), "").to_numpy()
    pd_eff_diff = int((pd_eff != pd_fl).sum())
    log(f"master row order differs from rid order at {same_pos_mismatch} positions; after message_id join pd_eff vs d01 pd diff={pd_eff_diff} (fallback message_date rows)")
    del pd_eff, pd_fl

    # dedupe_feat load into rid-indexed arrays and verify order/alignment batch by batch
    feat_cols = ["rid_idx", "message_id", "city_id", "pmid", "lk", "pd", "nb", "th", "bh40", "blen", "rlen", "fid", "yr"]
    nb = np.empty(N, np.int64); th = np.empty(N, np.int64); bh40 = np.empty(N, np.int64)
    blen = np.empty(N, np.int32); rlen = np.empty(N, np.int32); fid = np.empty(N, np.int32)
    pd_list = [None] * N; pm_list = [None] * N; lk_list = [None] * N
    off = 0
    mid_all_eq = True
    city_all_eq = True
    for fp in feat_files:
        t = pq.read_table(fp, columns=feat_cols).to_pandas()
        n = len(t)
        r = t["rid_idx"].to_numpy(np.int64)
        assert np.array_equal(r, np.arange(off, off + n, dtype=np.int64)), f"feat rid non-contiguous in {fp}"
        fsub = fl.iloc[off:off + n]
        mid_all_eq = mid_all_eq and bool((t["message_id"].astype(str).to_numpy() == fsub["message_id"].astype(str).to_numpy()).all())
        city_all_eq = city_all_eq and bool((t["city_id"].astype(str).to_numpy() == fsub["city_id"].astype(str).to_numpy()).all())
        nb[off:off+n] = t["nb"].to_numpy(np.int64)
        th[off:off+n] = t["th"].to_numpy(np.int64)
        bh40[off:off+n] = t["bh40"].to_numpy(np.int64)
        blen[off:off+n] = t["blen"].to_numpy(np.int32)
        rlen[off:off+n] = t["rlen"].to_numpy(np.int32)
        fid[off:off+n] = t["fid"].to_numpy(np.int32)
        pd_list[off:off+n] = t["pd"].astype(object).where(t["pd"].notna(), "").tolist()
        pm_list[off:off+n] = t["pmid"].astype(object).where(t["pmid"].notna(), "").tolist()
        lk_list[off:off+n] = t["lk"].astype(object).where(t["lk"].notna(), "").tolist()
        off += n
        del t, fsub
    check_assert(ctx, "dedupe_feat_total_rows_and_rid_order_match_flags",
                 off == N and mid_all_eq and city_all_eq, f"rows={off} mid_eq={mid_all_eq} city_eq={city_all_eq}")
    log("dedupe_feat loaded and verified")

    pm_c, pm_uniq = factorize_codes(pm_list)
    del pm_list
    lk_c, lk_uniq = factorize_codes(lk_list)
    del lk_list
    lk_path_map = np.zeros(len(lk_uniq), dtype=np.int32)
    path_to_code = {"": 0}
    path_uniq = [""]
    for i in range(1, len(lk_uniq)):
        pth = lk_uniq[i].split("?", 1)[0]
        code = path_to_code.get(pth)
        if code is None:
            code = len(path_uniq)
            path_to_code[pth] = code
            path_uniq.append(pth)
        lk_path_map[i] = code
    lk_path_c = lk_path_map[lk_c].astype(np.int32)
    del lk_path_map, path_to_code

    pm_d02_u, pm_plaus_u, pm_triv_reason_u = build_pmid_flags(pm_uniq)
    pm_d02_ok = pm_d02_u[pm_c]
    pm_plaus_ok = pm_plaus_u[pm_c]
    pm_plen_u = np.array([len(s) for s in pm_uniq], np.int16)
    pm_allzero_u = np.array([s != "" and s.strip("0") == "" for s in pm_uniq], bool)

    date_ord = np.array([ordinal_from_date_str(s) for s in pd_list], np.int32)
    del pd_list
    # compute date_ord via faster pandas for 4.58M strings? already looped (~6s)
    # vectorized pd_year from date_ord via datetime only on valid unique ordinals
    u_ord = np.unique(date_ord[date_ord >= 0])
    ord_to_yr = {int(o): int(datetime.date.fromordinal(int(o)).year) for o in u_ord}
    yr_map_arr = np.zeros(int(u_ord.max()) + 1, np.int32)
    for o_v in u_ord:
        yr_map_arr[o_v] = ord_to_yr[int(o_v)]
    pd_year = np.where(date_ord >= 0, yr_map_arr[np.maximum(date_ord, 0)], -1).astype(np.int32)
    del yr_map_arr, ord_to_yr

    year_arr = fl["year"].to_numpy(np.int16)
    city_codes, city_uniq = pd.factorize(fl["city_id"].astype(str).to_numpy(), sort=False)
    city_c = (city_codes.astype(np.int64) + 1).astype(np.int32)
    del city_codes

    # hot body/title exact reproduction from d02 SQL semantics
    th_valid = th != 0
    u_th, inv_th = np.unique(th[th_valid], return_inverse=True)
    th_cnts = np.bincount(inv_th)
    hot_th_vals = u_th[th_cnts > 2000]
    nb_valid = (nb != 0) & (blen >= 50)
    u_nb, inv_nb = np.unique(nb[nb_valid], return_inverse=True)
    nb_cnts = np.bincount(inv_nb)
    hot_nb_vals = u_nb[nb_cnts > 500]
    hot_row = np.isin(th, hot_th_vals) | np.isin(nb, hot_nb_vals)
    log(f"hot guards: hot_th={len(hot_th_vals)} hot_nb={len(hot_nb_vals)} rows_hot_either={int(hot_row.sum())}")

    master_th = mc_al["norm_title_h64"].fillna(0).to_numpy(np.int64)
    status = fl["status"].astype(str).to_numpy()
    rc_all = fl["rule_code"].astype(str).to_numpy()

    arrays = {
        "nb": nb, "th": th, "bh40": bh40, "blen": blen, "rlen": rlen, "fid": fid,
        "date_ord": date_ord, "pd_year": pd_year, "pm_c": pm_c, "lk_c": lk_c, "lk_path_c": lk_path_c,
        "city_c": city_c, "year_arr": year_arr, "pm_d02_ok": pm_d02_ok, "pm_plaus_ok": pm_plaus_ok,
        "hot_row": hot_row, "master_th": master_th,
    }
    ctx.update({
        "N": N, "K": K, "fl": fl, "cid": cid, "is_rep": is_rep, "sizes": sizes, "n_rep_per_cl": n_rep_per_cl,
        "clean_multi": clean_multi, "prot_multi": prot_multi, "rep_rid_v2": rep_rid_v2, "nr_idx": nr_idx,
        "ucode": ucode, "ucode_nonempty": ucode_nonempty, "status": status, "rc_all": rc_all,
        "mc_al": mc_al, "mc_pos_by_rid": mc_pos_by_rid, "mc_mid_fileorder": mc_mid_fileorder,
        "same_pos_mismatch": same_pos_mismatch, "pd_eff_diff": pd_eff_diff,
        "pm_uniq": pm_uniq, "lk_uniq": lk_uniq, "lk_path_uniq": path_uniq, "city_uniq": city_uniq,
        "pm_d02_u": pm_d02_u, "pm_plaus_u": pm_plaus_u, "pm_triv_reason_u": pm_triv_reason_u, "pm_plen_u": pm_plen_u,
        "pm_allzero_u": pm_allzero_u, "hot_th_vals": hot_th_vals, "hot_nb_vals": hot_nb_vals,
        "hot_th_cnts_max": int(th_cnts.max()), "atom_cnt": dict(atom_cnt), "arrays": arrays,
        "year_vals_neg": sorted(set(year_arr[year_arr < 0].tolist())), "pd_missing_rows": int((date_ord < 0).sum()),
    })
    log(f"load_and_verify_inputs complete t={time.time()-t0:.1f}s")



def cluster_audit_metrics(ctx):
    if "cluster_sum" in ctx:
        return ctx["cluster_sum"]
    cid, K, N = ctx["cid"], ctx["K"], ctx["N"]
    sizes = ctx["sizes"]
    clean_multi, prot_multi = ctx["clean_multi"], ctx["prot_multi"]
    ns = sizes > 1
    a = ctx["arrays"]
    city_c, year_arr, pm_c, lk_c, fid = a["city_c"], a["year_arr"], a["pm_c"], a["lk_c"], a["fid"]
    date_ord, pm_plaus_ok, pm_d02_ok = a["date_ord"], a["pm_plaus_ok"], a["pm_d02_ok"]

    n_city = n_distinct_per_cluster(cid, K, city_c)
    n_year_all = n_distinct_per_cluster(cid, K, year_arr)
    n_year_valid = n_distinct_per_cluster(cid, K, year_arr, valid_mask=(year_arr > 0))
    # exact YYYYMM int from pd date ordinal via year/month arrays: compute month from pd string in flags (verified exact)
    ym_str = ctx["fl"]["ym"].astype(str).to_numpy()
    ym_code = np.array([int(s[:4]) * 100 + int(s[5:7]) if len(s) >= 7 and date_ord[i] >= 0 else 0 for i, s in enumerate(ym_str)], np.int32)
    n_ym = n_distinct_per_cluster(cid, K, ym_code, valid_mask=(ym_code > 0))
    pd_min_o, pd_max_o = minmax_per_cluster(cid, K, date_ord, date_ord >= 0)
    date_span = np.where(pd_min_o >= 0, pd_max_o - pd_min_o, -1).astype(np.int32)
    yr_min, yr_max = minmax_per_cluster(cid, K, year_arr, year_arr > 0)
    year_span_valid = np.where(yr_min > 0, yr_max - yr_min, -1).astype(np.int32)
    n_pm_any = n_distinct_per_cluster(cid, K, pm_c, pm_c > 0)
    n_pm_plaus = n_distinct_per_cluster(cid, K, np.where(pm_plaus_ok, pm_c, 0), pm_plaus_ok)
    n_pm_d02 = n_distinct_per_cluster(cid, K, np.where(pm_d02_ok, pm_c, 0), pm_d02_ok)
    n_lk = n_distinct_per_cluster(cid, K, lk_c, lk_c > 0)
    n_fid = n_distinct_per_cluster(cid, K, fid)
    n_master_th = n_distinct_per_cluster(cid, K, a["master_th"])
    n_nb = n_distinct_per_cluster(cid, K, a["nb"])
    n_bh40_arr = n_distinct_per_cluster(cid, K, a["bh40"])
    n_bh40 = n_distinct_per_cluster(cid, K, a["bh40"])
    n_th = n_distinct_per_cluster(cid, K, a["th"])

    n_pm_plaus_rows = np.bincount(cid[pm_plaus_ok], minlength=K + 1)[1:]
    all_share_one_plaus_pm = (n_pm_plaus == 1) & (n_pm_plaus_rows == sizes)

    def span_bins(sp):
        return {"0d": int((sp == 0).sum()), "1d": int((sp == 1).sum()), "2d": int((sp == 2).sum()),
                "3_7d": int(((sp >= 3) & (sp <= 7)).sum()), "8_30d": int(((sp >= 8) & (sp <= 30)).sum()),
                "gt30d": int((sp > 30).sum()), "missing_date": int((sp < 0).sum())}

    def subset_summary(mask):
        m = mask & ns
        vals_pm = n_pm_plaus[m]
        return {
            "clusters": int(m.sum()), "rows": int(sizes[m].sum()),
            "date_span_days": span_bins(date_span[m]),
            "cross_month_ym": {"clusters": int((m & (n_ym > 1)).sum()), "rows": int(sizes[m & (n_ym > 1)].sum())},
            "multi_city": {"clusters": int((m & (n_city > 1)).sum()), "rows": int(sizes[m & (n_city > 1)].sum())},
            "multi_eff_year_incl_neg1": {"clusters": int((m & (n_year_all > 1)).sum()), "rows": int(sizes[m & (n_year_all > 1)].sum())},
            "multi_valid_eff_year": {"clusters": int((m & (n_year_valid > 1)).sum()), "rows": int(sizes[m & (n_year_valid > 1)].sum())},
            "year_span_gt0": int((m & (year_span_valid > 0)).sum()),
            "date_span_gt3d": {"clusters": int((m & (date_span > 3)).sum()), "rows": int(sizes[m & (date_span > 3)].sum())},
            "date_span_gt7d": {"clusters": int((m & (date_span > 7)).sum()), "rows": int(sizes[m & (date_span > 7)].sum())},
            "multi_plaus_pm_ge2": {"clusters": int((m & (n_pm_plaus >= 2)).sum()), "rows": int(sizes[m & (n_pm_plaus >= 2)].sum())},
            "multi_d02_pm_ge2": {"clusters": int((m & (n_pm_d02 >= 2)).sum()), "rows": int(sizes[m & (n_pm_d02 >= 2)].sum())},
            "multi_lk_ge2": {"clusters": int((m & (n_lk >= 2)).sum()), "rows": int(sizes[m & (n_lk >= 2)].sum())},
            "multi_nb_ge2": int((m & (n_nb > 1)).sum()), "multi_bh40_ge2": int((m & (n_bh40 > 1)).sum()),
            "multi_th_ge2": int((m & (n_th > 1)).sum()), "multi_master_th_ge2": int((m & (n_master_th > 1)).sum()),
            "pm_plaus_dist_clusters": {"0": int((vals_pm == 0).sum()), "1": int((vals_pm == 1).sum()),
                                       "2": int((vals_pm == 2).sum()), "3_5": int(((vals_pm >= 3) & (vals_pm <= 5)).sum()),
                                       "gt5": int((vals_pm > 5).sum())},
        }

    ctx["cl_metrics"] = {
        "n_city": n_city, "n_year_all": n_year_all, "n_year_valid": n_year_valid, "n_ym": n_ym,
        "date_span": date_span, "year_span_valid": year_span_valid, "n_pm_any": n_pm_any, "n_pm_plaus": n_pm_plaus,
        "n_pm_d02": n_pm_d02, "n_lk": n_lk, "n_fid": n_fid, "n_master_th": n_master_th, "n_nb": n_nb, "n_bh40": n_bh40_arr, "n_th": n_th,
        "all_share_one_plaus_pm": all_share_one_plaus_pm, "ym_code": ym_code, "pd_min_o": pd_min_o, "pd_max_o": pd_max_o,
    }
    summary = {
        "non_singular_clusters_total": ns.sum().item(),
        "clean_nonsingleton": subset_summary(clean_multi),
        "v2_protected_multimember": subset_summary(prot_multi),
        "all_nonsingleton_incl_protected": subset_summary(np.ones(K, bool)),
        "rows_in_nonrep_in_multi_city_cluster": int(((~ctx["is_rep"]) & (n_city[cid - 1] > 1)).sum()),
        "rows_in_nonrep_in_multi_valid_year_cluster": int(((~ctx["is_rep"]) & (n_year_valid[cid - 1] > 1)).sum()),
        "nonrep_rows_in_multi_plaus_pm_cluster": int(((~ctx["is_rep"]) & (n_pm_plaus[cid - 1] >= 2)).sum()),
    }
    ctx["cluster_sum"] = summary
    return summary


def summarize_pair_out(out):
    miss, dd = out["miss"], out["dd"]
    return {
        "date_diff_buckets": {
            "0": int((~miss & (dd == 0)).sum()), "1": int((~miss & (dd == 1)).sum()),
            "2": int((~miss & (dd == 2)).sum()), "3_7": int((~miss & (dd >= 3) & (dd <= 7)).sum()),
            "8_30": int((~miss & (dd >= 8) & (dd <= 30)).sum()), "gt30": int((~miss & (dd > 30)).sum()),
            "missing": int(miss.sum()),
        },
        "date_diff_exceeds_A3_0d": int((miss | (dd > 0)).sum()),
        "date_diff_exceeds_2d": int((miss | (dd > 2)).sum()),
        "date_diff_exceeds_3d": int((miss | (dd > 3)).sum()),
        "eff_year_diff": int(out["eff_year_diff"].sum()), "pd_year_diff": int(out["pd_year_diff"].sum()),
        "city_mismatch": int((~out["city_eq"]).sum()),
        "blen_too_short_pair_lt50": int(out["bl_sh_pair"].sum()), "blen_too_short_dup_lt50": int(out["bl_sh_dup"].sum()),
        "body_hash_mismatch_nb": int((~out["nb_eq"]).sum()), "body_hash_mismatch_bh40": int((~out["bh40_eq"]).sum()),
        "title_mismatch_th": int((~out["th_eq"]).sum()), "title_mismatch_master_norm_title_h64": int((~out["master_th_eq"]).sum()),
        "order_id_conflict_both_nonempty": int(out["pm_conf"].sum()),
        "order_id_conflict_both_nonempty_plausible": int(out["pm_conf_plaus"].sum()),
        "link_conflict_both_nonempty_canonical_lk": int(out["lk_conf"].sum()),
        "link_conflict_path_only": int(out["lk_path_conf"].sum()),
        "hot_body_or_title_pair": int(out["hot_pair"].sum()), "same_source_file_pair": int(out["same_fid"].sum()),
        "pass_A1_pair": int(out["a1"].sum()), "pass_A2_pair": int(out["a2"].sum()),
        "pass_A3_pair": int(out["a3"].sum()), "pass_A3_pair_bh40": int(out["a3_bh40"].sum()),
        "pass_any_direct_A1_A2_A3": int(out["any"].sum()),
        "fail_strict_A3_pair": int((~out["a3"]).sum()), "fail_all_direct_A1_A2_A3": int((~out["any"]).sum()),
    }


def run_pairwise_audit(IN, OUT, ctx):
    cid, N = ctx["cid"], ctx["N"]
    is_rep, rc_all, arrays = ctx["is_rep"], ctx["rc_all"], ctx["arrays"]
    nr_idx = ctx["nr_idx"]
    rv2 = ctx["rep_rid_v2"][nr_idx]

    # best-info representative (exact prompt tuple, also used below in V2.1)
    mc_al = ctx["mc_al"]
    rlen, blen = arrays["rlen"], arrays["blen"]
    has_dept = mc_al["has_dept"].fillna(False).to_numpy(bool)
    title_len = mc_al["title_len"].fillna(0).to_numpy(np.int32)
    year_arr = arrays["year_arr"]
    s1 = (rlen >= 10).astype(np.int64)
    s2 = (blen >= 50).astype(np.int64)
    s3 = np.minimum(blen, 2000).astype(np.int64)
    s4 = (has_dept | (title_len >= 4)).astype(np.int64)
    s5_inv = (year_arr < 0).astype(np.int64)
    ord_b = np.lexsort((np.arange(N, dtype=np.int64), s5_inv, -s4, -s3, -s2, -s1, cid))
    bcid = cid[ord_b]
    fb = np.empty(N, bool); fb[0] = True; fb[1:] = bcid[1:] != bcid[:-1]
    best_for_cl = np.full(ctx["K"] + 1, -1, dtype=np.int64)
    best_for_cl[cid[ord_b[fb]]] = ord_b[fb]
    best_rep_row = best_for_cl[cid]
    ctx["best_rep_row"] = best_rep_row

    # Python max verification on 2000 random clean clusters (exact formula identity)
    rng_chk = np.random.default_rng(SEED)
    clean_cids = np.where(ctx["clean_multi"])[0]
    chk_cl = rng_chk.choice(clean_cids, size=2000, replace=False)
    order_sorted_cid = np.argsort(cid, kind="stable")
    starts = np.searchsorted(cid[order_sorted_cid], np.arange(1, ctx["K"] + 2), side="left")
    cs_sorted = cid[order_sorted_cid]
    for ci in chk_cl:
        members = order_sorted_cid[starts[ci]:starts[ci + 1]]
        def pykey(r):
            return (int(rlen[r] >= 10), int(blen[r] >= 50), min(int(blen[r]), 2000),
                    int(bool(has_dept[r]) or int(title_len[r]) >= 4), -int(year_arr[r] < 0), -int(r))
        py_win = max(members.tolist(), key=pykey)
        assert py_win == int(best_for_cl[ci + 1]), f"best rep mismatch cluster {ci+1}: {py_win} vs {best_for_cl[ci+1]}"
    ctx["assertions"]["best_rep_vectorized_matches_python_tuple_max_2000_clusters"] = {"passed": True, "detail": "2000 random clean clusters exact tuple max match"}
    log("Python max cross-check on 2000 clusters passed")

    rb = best_rep_row[nr_idx]
    out_v2 = pair_evidence_masks(nr_idx, rv2, arrays)
    out_best = pair_evidence_masks(nr_idx, rb, arrays)

    # Cross-check that every V2.1 nonrep (clean ns minus suspect) will point to verified best rep pair
    pair_summary = {
        "seed": SEED, "nonrep_total": int(len(nr_idx)),
        "nonrep_vs_v2_rep_all_nonrep": summarize_pair_out(out_v2),
        "nonrep_vs_best_info_rep_all_nonrep": summarize_pair_out(out_best),
        "by_v2_rule_code_vs_v2_rep": {}, "by_v2_rule_code_vs_best_info_rep": {},
        "date_diff_days_histogram_bins_definition": "0,1,2,3-7,8-30,>30 calendar days on d01 pd; missing if pd unparseable",
    }
    rc_nr = rc_all[nr_idx]
    for rc in sorted(set(rc_nr.tolist())):
        m = rc_nr == rc
        sub_v2 = {k: (v[m] if isinstance(v, np.ndarray) else v) for k, v in out_v2.items()}
        sub_b = {k: (v[m] if isinstance(v, np.ndarray) else v) for k, v in out_best.items()}
        pair_summary["by_v2_rule_code_vs_v2_rep"][rc] = summarize_pair_out(sub_v2)
        pair_summary["by_v2_rule_code_vs_best_info_rep"][rc] = summarize_pair_out(sub_b)
        pair_summary["by_v2_rule_code_vs_v2_rep"][rc]["rows"] = int(m.sum())

    # 30,000 A3 sample seed 20261226 (population: nonrep rows with cluster rule_code == 'A3')
    a3_nr_mask = is_rep == False
    a3_pop = np.where(a3_nr_mask & (rc_all == "A3"))[0]
    rng = np.random.default_rng(SEED)
    s_rids = np.sort(rng.choice(a3_pop, size=30000, replace=False))
    in_sample_row = np.zeros(N, bool)
    in_sample_row[s_rids] = True
    in_sample_nonrep = in_sample_row[nr_idx]
    pos_s = np.where(in_sample_nonrep)[0]
    # map pos_s into out_v2 sub dict
    s_sub = {k: (v[pos_s] if isinstance(v, np.ndarray) else v) for k, v in out_v2.items()}
    pair_summary["a3_sample_30000_seed20261226_rule_code_eq_A3"] = {
        "population_nonrep_rule_code_A3": int(len(a3_pop)), "sample_n": int(len(s_rids)),
        "against_v2_rep": summarize_pair_out(s_sub),
    }
    # also A3-traced nonrep subset (rule_code contains A3)
    a3_trace = np.char.find(rc_nr.astype(str), "A3") >= 0
    pair_summary["nonrep_with_A3_in_rule_code_summary_vs_v2_rep"] = summarize_pair_out(
        {k: (v[a3_trace] if isinstance(v, np.ndarray) else v) for k, v in out_v2.items()})

    # Path-only lk sensitivity across all non-empty lk groups (not only V2 clusters)
    lk_c = arrays["lk_c"]; lk_path_c = arrays["lk_path_c"]
    nonz_lk = lk_c > 0
    n_lk_per_path_vals = []
    u_lp = np.unique(lk_path_c[nonz_lk])
    # distinct lk per lk_path via lexsort
    sel_lk = lk_c[nonz_lk]; sel_lp = lk_path_c[nonz_lk]
    o = np.lexsort((sel_lk, sel_lp))
    lp_s, lk_s = sel_lp[o], sel_lk[o]
    fs = np.empty(len(lp_s), bool); fs[0] = True; fs[1:] = (lp_s[1:] != lp_s[:-1]) | (lk_s[1:] != lk_s[:-1])
    cnt_lk_per_path = np.bincount(lp_s[fs], minlength=len(ctx["lk_path_uniq"]))[1:]
    pair_summary["link_canonicalization_sensitivity_global"] = {
        "non_empty_lk_rows": int((lk_c > 0).sum()), "distinct_non_empty_lk": int(len(ctx["lk_uniq"]) - 1),
        "distinct_path_only_values": int(len(ctx["lk_path_uniq"]) - 1),
        "path_only_groups_with_multiple_distinct_lk": int((cnt_lk_per_path > 1).sum()),
        "max_distinct_lk_under_one_path_only": int(cnt_lk_per_path.max()),
        "explanation": "d01 norm_url already removes tracking query keys (utm_*, __p92q, _, timestamp, t, v, via) and keeps identifying query params; stripping query entirely collapses docnum/id query-only URLs",
    }

    # Write full edge verification parquet (all 1,915,326 nonrep rows)
    master_th_eq = out_v2["master_th_eq"]
    df_edge = pd.DataFrame({
        "rid_idx": nr_idx, "message_id": ctx["fl"]["message_id"].iloc[nr_idx].to_numpy(),
        "v2_cluster_id": cid[nr_idx], "v2_rule_code": rc_nr, "v2_rep_rid": rv2,
        "date_diff_days": np.where(out_v2["miss"], -1, out_v2["dd"]).astype(np.int32),
        "date_missing_pair": out_v2["miss"], "eff_year_diff": out_v2["eff_year_diff"],
        "pd_year_diff": out_v2["pd_year_diff"], "city_mismatch": ~out_v2["city_eq"],
        "blen_lt50_pair": out_v2["bl_sh_pair"], "blen_lt50_dup": out_v2["bl_sh_dup"],
        "nb_mismatch": ~out_v2["nb_eq"], "bh40_mismatch": ~out_v2["bh40_eq"],
        "th_mismatch": ~out_v2["th_eq"], "master_th_mismatch": ~master_th_eq,
        "order_id_conflict": out_v2["pm_conf"], "order_id_conflict_plaus": out_v2["pm_conf_plaus"],
        "link_conflict": out_v2["lk_conf"], "link_path_conflict": out_v2["lk_path_conf"],
        "hot_body_or_title": out_v2["hot_pair"], "same_fid_pair": out_v2["same_fid"],
        "pass_A1_pair": out_v2["a1"], "pass_A2_pair": out_v2["a2"], "pass_A3_pair": out_v2["a3"],
        "pass_any_direct_A1_A2_A3": out_v2["any"], "in_a3_sample_30000": in_sample_nonrep,
    })
    write_parquet_df(df_edge, os.path.join(OUT, "edge_verification_nonrep.parquet"), EDGE_SCHEMA, batch_size=200_000)
    del df_edge
    pair_summary["edge_verification_parquet"] = "edge_verification_nonrep.parquet"
    pair_summary["edge_verification_parquet_rows"] = int(len(nr_idx))
    atomic_json(pair_summary, os.path.join(OUT, "v2_1_nonrep_pair_check_summary.json"))
    ctx["pair_summary"] = pair_summary
    ctx["out_best_pair"] = out_best
    ctx["in_a3_sample_row"] = in_sample_row
    log("run_pairwise_audit complete")



def build_v2_1(OUT, ctx):
    cid, K, N = ctx["cid"], ctx["K"], ctx["N"]
    is_rep, sizes = ctx["is_rep"], ctx["sizes"]
    clean_multi = ctx["clean_multi"]
    ucode_nonempty, status = ctx["ucode_nonempty"], ctx["status"]
    a = ctx["arrays"]
    arrays = a
    cm = ctx["cl_metrics"]
    best_rep_row = ctx["best_rep_row"]
    out_best = ctx["out_best_pair"]

    # Contradiction / unverified-exclusion evidence rules on clean V2 non-singleton clusters
    C1 = cm["n_pm_plaus"] >= 2
    C2 = (cm["n_year_valid"] >= 2) | (cm["n_year_all"] >= 2)
    C3 = cm["n_city"] >= 2
    C4 = (cm["date_span"] > 3) & (~cm["all_share_one_plaus_pm"])
    C5 = cm["n_master_th"] > 1
    C6 = (cm["n_nb"] > 1) | (cm["n_bh40"] > 1)
    c_flags = [C1, C2, C3, C4, C5, C6]
    c_names = ["C1_MULTI_PLAUS_PMID", "C2_MULTI_EFF_YEAR", "C3_MULTI_CITY",
               "C4_SPAN_GT3D_WITHOUT_SHARED_PMID", "C5_MULTI_MASTER_NORM_TITLE_HASH", "C6_BODY_HASH_DIFF_IN_CLUSTER"]
    c_counts = {nm: int((clean_multi & flg).sum()) for nm, flg in zip(c_names, c_flags)}
    suspect_cl = clean_multi & (C1 | C2 | C3 | C4 | C5 | C6)
    clean_ns_kept_cl = clean_multi & (~suspect_cl)
    # cluster-level suspect reason strings (only a handful of combinations)
    susp_reason_per_cl = np.array([""] * (K + 1), dtype=object)
    susp_cids = np.where(suspect_cl)[0]
    for ci in susp_cids:
        codes = [nm for nm, flg in zip(c_names, c_flags) if bool(flg[ci])]
        susp_reason_per_cl[ci + 1] = "V21_SUSPECT:" + "+".join(codes)
    susp_reason_row = susp_reason_per_cl[cid]

    # Uncertain protection: V2 protected multi clusters + any row with V2 uncertain code
    unc_prot_row = (status == "KEEP_PROTECTED_UNCERTAIN") | ucode_nonempty
    m_unc = unc_prot_row
    m_susp = (~m_unc) & suspect_cl[cid - 1]
    m_clean_ns = (~m_unc) & (~m_susp) & clean_multi[cid - 1]
    m_single = (~m_unc) & (~m_susp) & (~m_clean_ns)
    check_assert(ctx, "v21_masks_disjoint_and_exhaustive",
                 int(m_unc.sum() + m_susp.sum() + m_clean_ns.sum() + m_single.sum()) == N and
                 not bool((m_unc & m_susp).any()) and not bool((m_unc & m_clean_ns).any()),
                 f"unc={m_unc.sum()} susp={m_susp.sum()} clean_ns={m_clean_ns.sum()} single={m_single.sum()}")
    check_assert(ctx, "all_non_unc_v21_unassigned_are_true_singletons", bool(np.all(sizes[cid[m_single] - 1] == 1)),
                 int(m_single.sum()))

    v21_is_rep = np.zeros(N, dtype=bool)
    v21_is_rep[m_unc] = True
    v21_is_rep[m_susp] = True
    rids = np.arange(N, dtype=np.int64)
    m_clean_rep = m_clean_ns & (best_rep_row == rids)
    v21_is_rep[m_clean_rep] = True
    v21_is_rep[m_single] = True

    unit_id = np.empty(N, dtype=np.int64)
    unit_id[m_clean_ns] = cid[m_clean_ns]
    unit_id[~m_clean_ns] = (K + 1) + rids[~m_clean_ns]
    unit_size = np.where(m_clean_ns, sizes[cid - 1], 1).astype(np.int32)

    action = np.empty(N, dtype=object)
    reason = np.empty(N, dtype=object)
    vclass = np.empty(N, dtype=object)

    action[m_unc] = "UNCERTAIN_PROTECTED_V2"
    reason[m_unc] = np.where(status[m_unc] == "KEEP_PROTECTED_UNCERTAIN",
                             "V2_KEEP_PROTECTED_CLUSTER_UNC", "V2_SINGLETON_WITH_UNCERTAIN_CODE")
    vclass[m_unc] = "V2_UNCERTAIN_PROTECTED"

    action[m_susp] = "V21_RESTORED_CONTRADICTION_KEEP_ALL"
    reason[m_susp] = susp_reason_row[m_susp]
    vclass[m_susp] = "CONTRADICTION_SUSPECT"

    action[m_clean_ns & v21_is_rep] = "CHOSEN_BEST_REP"
    reason[m_clean_ns & v21_is_rep & is_rep] = "BEST_INFO_REP_SAME_AS_V2"
    reason[m_clean_ns & v21_is_rep & (~is_rep)] = "BEST_INFO_REP_SWITCHED_FROM_V2"
    vclass[m_clean_ns] = "HIGH_CONF_CLEAN"

    # nonrep in clean clusters: reason by verified pair evidence vs chosen V2.1 unit rep
    # m_clean_ns nonrep positions within the global nr_idx arrays (out_best was computed for all V2 nonrep rows)
    m_clean_nonrep_global = m_clean_ns & (~v21_is_rep)
    # map global rid -> position in nr_idx (nr_idx sorted ascending)
    pos_in_nr = np.searchsorted(ctx["nr_idx"], np.where(m_clean_nonrep_global)[0])
    a3_ok_sub = out_best["a3"][pos_in_nr]
    a1_ok_sub = out_best["a1"][pos_in_nr]
    a2_ok_sub = out_best["a2"][pos_in_nr]
    any_ok_sub = out_best["any"][pos_in_nr]
    reason_nr = np.full(len(pos_in_nr), "NONREP_VERIFIED_BY_A1_PAIR_TO_V21_REP", dtype=object)
    reason_nr[a2_ok_sub] = "NONREP_VERIFIED_BY_A2_PAIR_TO_V21_REP"
    reason_nr[a1_ok_sub] = "NONREP_VERIFIED_BY_A1_PAIR_TO_V21_REP"
    reason_nr[a3_ok_sub] = "NONREP_VERIFIED_BY_A3_PAIR_TO_V21_REP"
    reason_nr[~any_ok_sub] = "NONREP_PAIR_EVIDENCE_UNVERIFIED"
    action[m_clean_nonrep_global] = "RETAINED_AS_NONREP"
    reason[m_clean_nonrep_global] = reason_nr
    check_assert(ctx, "every_v21_excluded_nonrep_has_direct_A1_A2_A3_pair_evidence_to_v21_rep", bool(np.all(any_ok_sub)),
                 f"unverified={int((~any_ok_sub).sum())}")

    action[m_single] = "KEPT_V2_SINGLE"
    reason[m_single] = "V2_UNIQUE_SINGLETON_NO_UNC"
    vclass[m_single] = "V2_SINGLETON"

    # Nonrep -> unit representative rid for every row
    rep_rid_v21 = np.where(v21_is_rep, rids, best_rep_row).astype(np.int64)

    # Vectorized unit invariants in memory before write
    df_u = pd.DataFrame({"u": unit_id, "r": v21_is_rep.astype(np.int32), "sz": unit_size, "vc": cid})
    g_u = df_u.groupby("u", sort=False).agg(rs=("r", "sum"), n=("r", "size"), sz_nunique=("sz", "nunique"), vc_nunique=("vc", "nunique"), sz_first=("sz", "first"))
    check_assert(ctx, "inmem_every_unit_has_exactly_1_v21_rep", bool(np.all(g_u["rs"].to_numpy() == 1)), f"units={len(g_u)}")
    check_assert(ctx, "inmem_sum_v21_rep_equals_distinct_units", int(v21_is_rep.sum()) == len(g_u), int(v21_is_rep.sum()))
    check_assert(ctx, "inmem_unit_size_matches_member_count_and_constant", bool(np.all((g_u["sz_nunique"] == 1) & (g_u["sz_first"] == g_u["n"]))))
    check_assert(ctx, "no_v21_unit_merges_across_v2_cluster_boundaries", bool(np.all(g_u["vc_nunique"] == 1)))
    del df_u, g_u

    check_assert(ctx, "all_54823_V2_uncertain_rows_kept_as_v21_singletons",
                 bool(np.all(v21_is_rep[ucode_nonempty]) and np.all(unit_size[ucode_nonempty] == 1) and
                      np.all(action[ucode_nonempty] == "UNCERTAIN_PROTECTED_V2")), f"unc_rows={int(ucode_nonempty.sum())}")
    check_assert(ctx, "all_suspect_cluster_members_kept_as_v21_singletons",
                 bool(np.all(v21_is_rep[m_susp]) and np.all(unit_size[m_susp] == 1)))

    # Write v2_1_representation_mapping.parquet
    df_map = pd.DataFrame({
        "rid_idx": rids, "message_id": ctx["fl"]["message_id"].to_numpy(),
        "v2_cluster_id": cid, "v2_1_unit_id": unit_id, "v2_is_rep": is_rep, "v2_1_is_rep": v21_is_rep,
        "v2_1_action": action, "v2_1_reason": reason, "v2_1_cluster_class": vclass, "v2_rule_code": ctx["rc_all"],
        "cluster_size": sizes[cid - 1].astype(np.int32), "v2_1_unit_size": unit_size,
    })
    p_map = os.path.join(OUT, "v2_1_representation_mapping.parquet")
    write_parquet_df(df_map, p_map, MAP_SCHEMA, batch_size=150_000)
    del df_map

    # Read-back hard verification on actual parquet file
    back = pq.read_table(p_map, columns=["rid_idx", "v2_1_unit_id", "v2_1_is_rep", "v2_1_unit_size", "v2_cluster_id", "v2_is_rep"]).to_pandas()
    check_assert(ctx, "readback_mapping_row_count_and_rid_order",
                 len(back) == N and np.array_equal(back["rid_idx"].to_numpy(np.int64), rids))
    check_assert(ctx, "readback_v2_is_rep_identical_to_V2", bool(np.array_equal(back["v2_is_rep"].to_numpy(bool), is_rep)))
    gb = back.groupby("v2_1_unit_id", sort=False)
    u_rep_cnt = gb["v2_1_is_rep"].sum().to_numpy()
    n_units_back = len(u_rep_cnt)
    check_assert(ctx, "readback_every_distinct_unit_exactly_1_rep_and_conservation",
                 bool(np.all(u_rep_cnt == 1)) and n_units_back == int(back["v2_1_is_rep"].sum()) == int(v21_is_rep.sum()),
                 f"units={n_units_back} sum_rep={int(back['v2_1_is_rep'].sum())} total={len(back)}")
    del back, gb

    # v2_1_representatives.parquet enriched with master provenance
    rep_rows = np.where(v21_is_rep)[0]
    mc_rep = ctx["mc_al"].iloc[rep_rows].reset_index(drop=True)
    df_rep = pd.DataFrame({
        "rid_idx": rids[rep_rows], "message_id": mc_rep["message_id"].astype(str).to_numpy(),
        "v2_cluster_id": cid[rep_rows], "v2_1_unit_id": unit_id[rep_rows],
        "v2_1_action": action[rep_rows], "cluster_size": sizes[cid[rep_rows] - 1].astype(np.int32),
        "v2_1_unit_size": unit_size[rep_rows],
        "post_date": mc_rep["post_date_eff"].astype(object).where(mc_rep["post_date_eff"].notna(), "").to_numpy(),
        "year": mc_rep["year"].fillna(-1).to_numpy(np.int16), "month": mc_rep["month"].fillna(0).to_numpy(np.int8),
        "ym_str": [x[:7] if x else "" for x in mc_rep["post_date_eff"].astype(object).where(mc_rep["post_date_eff"].notna(), "").tolist()],
        "city_id": mc_rep["city_id"].astype(str).to_numpy(),
        "city_name": mc_rep["city_name"].astype(object).where(mc_rep["city_name"].notna(), None).tolist(),
        "province": mc_rep["province"].astype(object).where(mc_rep["province"].notna(), None).tolist(),
        "elig": mc_rep["elig"].fillna(False).to_numpy(bool), "in_289": mc_rep["in_289"].fillna(False).to_numpy(bool),
        "l1": mc_rep["l1"].astype(object).where(mc_rep["l1"].notna(), None).tolist(),
        "l2": mc_rep["l2"].astype(object).where(mc_rep["l2"].notna(), None).tolist(),
        "ctype": mc_rep["ctype"].astype(object).where(mc_rep["ctype"].notna(), None).tolist(),
        "fid": a["fid"][rep_rows], "source_file_id": mc_rep["source_file_id"].astype(object).where(mc_rep["source_file_id"].notna(), "").tolist(),
        "source_file_path": mc_rep["source_file_path"].astype(object).where(mc_rep["source_file_path"].notna(), None).tolist(),
        "body_len": mc_rep["body_len"].fillna(0).to_numpy(np.int32), "reply_len": mc_rep["reply_len"].fillna(0).to_numpy(np.int32),
        "title_len": mc_rep["title_len"].fillna(0).to_numpy(np.int32),
        "orig_link": mc_rep["orig_link"].astype(object).where(mc_rep["orig_link"].notna(), None).tolist(),
        "has_reply_body": mc_rep["has_reply_body"].fillna(False).to_numpy(bool),
        "has_dept": mc_rep["has_dept"].fillna(False).to_numpy(bool),
        "platform_key": mc_rep["platform_key"].astype(object).where(mc_rep["platform_key"].notna(), "").tolist(),
    })
    p_rep = os.path.join(OUT, "v2_1_representatives.parquet")
    n_rep_written = write_parquet_df(df_rep, p_rep, REP_SCHEMA, batch_size=150_000)
    check_assert(ctx, "representatives_parquet_rows_equal_sum_v21_is_rep", n_rep_written == int(v21_is_rep.sum()), n_rep_written)
    del df_rep, mc_rep

    # v2_1_nonrep_to_rep_mapping.parquet: all rows with rep_rid pointing to unit's unique v2_1 rep
    # (for any representative row incl singleton keep-all units, rep_rid == rid_idx)
    u_max = int(unit_id.max())
    unit_rep_lookup = np.zeros(u_max + 1, dtype=np.int64)
    unit_rep_lookup[unit_id[v21_is_rep]] = rids[v21_is_rep]
    check_assert(ctx, "rep_rid_v21_matches_unit_lookup_for_all_rows", bool(np.all(unit_rep_lookup[unit_id] == rep_rid_v21)))
    df_n2r = pd.DataFrame({
        "rid_idx": rids, "message_id": ctx["fl"]["message_id"].to_numpy(),
        "v2_1_unit_id": unit_id, "rep_rid": rep_rid_v21, "v2_1_is_rep": v21_is_rep,
    })
    p_n2r = os.path.join(OUT, "v2_1_nonrep_to_rep_mapping.parquet")
    write_parquet_df(df_n2r, p_n2r, NONREP_MAP_SCHEMA, batch_size=200_000)
    del df_n2r
    n2r_back = pq.read_table(p_n2r, columns=["v2_1_unit_id", "rep_rid"]).to_pandas()
    check_assert(ctx, "readback_nonrep_to_rep_mapping_points_to_unit_rep_for_all_rows",
                 bool(np.all(unit_rep_lookup[n2r_back["v2_1_unit_id"].to_numpy(np.int64)] == n2r_back["rep_rid"].to_numpy(np.int64))))
    del n2r_back, unit_rep_lookup

    # Compare V2 vs V2.1 counts and rep switching / completeness metrics
    y2026 = arrays["year_arr"] == 2026
    i289e26 = y2026 & ctx["fl"]["elig"].to_numpy(bool) & ctx["fl"]["in_289"].to_numpy(bool)
    yr, yn = is_rep, v21_is_rep
    rep_counts = {
        "V2": {"total": int(yr.sum()), "year_2026": int((yr & y2026).sum()), "in_289_elig_2026": int((yr & i289e26).sum())},
        "V2_1": {"total": int(yn.sum()), "year_2026": int((yn & y2026).sum()), "in_289_elig_2026": int((yn & i289e26).sum())},
    }
    rep_counts["delta_V21_minus_V2"] = {k: rep_counts["V2_1"][k] - rep_counts["V2"][k] for k in rep_counts["V2"]}
    ctx["assertions"]["v2_baseline_counts_verified"] = {
        "passed": (rep_counts["V2"]["total"] == 2667222 and rep_counts["V2"]["year_2026"] == 133253 and rep_counts["V2"]["in_289_elig_2026"] == 129223),
        "detail": str(rep_counts["V2"]),
    }
    assert ctx["assertions"]["v2_baseline_counts_verified"]["passed"]

    # Cluster-level switch and reply gains on HIGH_CONF_CLEAN non-singleton clusters
    old_rep_cl = np.full(K + 1, -1, dtype=np.int64)
    old_rep_cl[cid[is_rep & clean_multi[cid - 1]]] = np.where(is_rep & clean_multi[cid - 1])[0]
    new_rep_cl = np.full(K + 1, -1, dtype=np.int64)
    new_rep_cl[cid[m_clean_rep]] = rids[m_clean_rep]
    cidx_kept = np.where(clean_ns_kept_cl)[0]
    old_r = old_rep_cl[cidx_kept + 1]
    new_r = new_rep_cl[cidx_kept + 1]
    switched = old_r != new_r
    has_reply_body = ctx["mc_al"]["has_reply_body"].fillna(False).to_numpy(bool)
    rlen_ge10 = arrays["rlen"] >= 10
    rlen_pos = arrays["rlen"] > 0
    v2_hasrep_10 = np.zeros(K + 1, bool); v2_hasrep_10[cid[is_rep]] = rlen_ge10[is_rep]
    v21_hasrep_10 = np.zeros(K + 1, bool); v21_hasrep_10[cid[v21_is_rep]] = rlen_ge10[v21_is_rep]
    v2_hb = np.zeros(K + 1, bool); v2_hb[cid[is_rep]] = has_reply_body[is_rep]
    v21_hb = np.zeros(K + 1, bool); v21_hb[cid[v21_is_rep]] = has_reply_body[v21_is_rep]
    gained10 = clean_ns_kept_cl & (~v2_hasrep_10[1:]) & v21_hasrep_10[1:]
    lost10 = clean_ns_kept_cl & v2_hasrep_10[1:] & (~v21_hasrep_10[1:])

    # 289 elig 2026 drop mechanism: mixed elig within clean clusters & unit-level eligibility flips
    elig = ctx["fl"]["elig"].to_numpy(bool)
    in289 = ctx["fl"]["in_289"].to_numpy(bool)
    elig_min = np.ones(K + 1, bool); elig_max = np.zeros(K + 1, bool)
    np.logical_and.at(elig_min, cid, elig); np.logical_or.at(elig_max, cid, elig)
    i289_min = np.ones(K + 1, bool); i289_max = np.zeros(K + 1, bool)
    np.logical_and.at(i289_min, cid, in289); np.logical_or.at(i289_max, cid, in289)
    cl_old_289 = np.zeros(K + 1, bool); cl_old_289[cid[yr & i289e26]] = True
    cl_new_289 = np.zeros(K + 1, bool); cl_new_289[cid[yn & i289e26]] = True
    lost_289_units = int((cl_old_289[1:] & (~cl_new_289[1:])).sum())
    gained_289_units = int(((~cl_old_289[1:]) & cl_new_289[1:]).sum())

    action_counts = {str(k): int(v) for k, v in pd.Series(action).value_counts().items()}
    reason_counts = {str(k): int(v) for k, v in pd.Series(reason).value_counts().items()}

    v21_stats = {
        "contradiction_rule_cluster_counts_among_clean_ns": c_counts,
        "suspect_cluster_count": int(suspect_cl.sum()), "suspect_cluster_rows": int(sizes[suspect_cl].sum()),
        "suspect_clusters_nonrep_restored_to_rep": int((suspect_cl[cid - 1] & (~is_rep)).sum()),
        "high_conf_clean_nonsingleton_clusters": int(clean_ns_kept_cl.sum()),
        "high_conf_clean_nonsingleton_rows": int(sizes[clean_ns_kept_cl].sum()),
        "rep_counts": rep_counts,
        "v21_cluster_class_row_counts": {str(k): int(v) for k, v in pd.Series(vclass).value_counts().items()},
        "v2_1_action_counts": action_counts, "v2_1_reason_counts": reason_counts,
        "rep_switch_and_completeness": {
            "high_conf_clean_nonsingleton_clusters_examined": int(len(cidx_kept)),
            "clusters_where_chosen_rep_rid_differs_from_v2_rep": int(switched.sum()),
            "clusters_where_v2_rep_unchanged": int((~switched).sum()),
            "suspect_keep_all_clusters_original_v2_rep_still_rep": True,
            "v2_rep_rlen_ge10_count": int((yr & rlen_ge10).sum()), "v21_rep_rlen_ge10_count": int((yn & rlen_ge10).sum()),
            "net_change_rep_rlen_ge10": int((yn & rlen_ge10).sum() - (yr & rlen_ge10).sum()),
            "v2_rep_rlen_gt0_count": int((yr & rlen_pos).sum()), "v21_rep_rlen_gt0_count": int((yn & rlen_pos).sum()),
            "v2_rep_has_reply_body_count": int((yr & has_reply_body).sum()), "v21_rep_has_reply_body_count": int((yn & has_reply_body).sum()),
            "net_change_rep_has_reply_body": int((yn & has_reply_body).sum() - (yr & has_reply_body).sum()),
            "clean_clusters_gained_rlen_ge10_in_single_rep": int(gained10.sum()),
            "clean_clusters_lost_rlen_ge10_in_single_rep": int(lost10.sum()),
            "clean_clusters_gained_has_reply_body_in_single_rep": int((clean_ns_kept_cl & (~v2_hb[1:]) & v21_hb[1:]).sum()),
        },
        "elig_289_2026_delta_explanation_metrics": {
            "clean_nonsingleton_clusters_with_mixed_elig": int((clean_multi & (elig_min[1:] != elig_max[1:])).sum()),
            "clean_nonsingleton_clusters_with_mixed_in_289": int((clean_multi & (i289_min[1:] != i289_max[1:])).sum()),
            "units_losing_289_elig_2026_rep_under_v21": lost_289_units,
            "units_gaining_289_elig_2026_rep_under_v21": gained_289_units,
            "note": "in_289 is constant within V2 clusters (single city_id), but elig varies in mixed-elig clusters. Choosing rep by reply/body completeness without an elig key can substitute an elig=False member for an elig=True V2 rep; total year==2026 units are unchanged.",
        },
    }
    ctx["v21"] = {
        "v21_is_rep": v21_is_rep, "unit_id": unit_id, "unit_size": unit_size, "action": action, "reason": reason,
        "vclass": vclass, "suspect_cl": suspect_cl, "clean_ns_kept_cl": clean_ns_kept_cl, "rep_rid_v21": rep_rid_v21,
        "unc_prot_row": unc_prot_row, "stats": v21_stats,
    }
    log(f"build_v2_1 complete: rep_counts={rep_counts}")



def size_bin_of(n):
    if n == 2:
        return "2"
    if 3 <= n <= 5:
        return "3_5"
    if 6 <= n <= 20:
        return "6_20"
    return "gt20"


def run_stratified_audit(OUT, ctx):
    sizes, cid, K = ctx["sizes"], ctx["cid"], ctx["K"]
    a = ctx["arrays"]
    ucode = ctx["ucode"]
    ucode_nonempty = ctx["ucode_nonempty"]
    rc_all = ctx["rc_all"]
    cm = ctx["cl_metrics"]
    v21 = ctx["v21"]
    mc_al = ctx["mc_al"]
    fl = ctx["fl"]

    # Precompute row -> cluster member slices via stable cid sort (O(N log N) once)
    order_cid = np.argsort(cid, kind="stable")
    cs_sorted = cid[order_cid]
    starts = np.searchsorted(cs_sorted, np.arange(1, K + 2), side="left")
    # cluster's city string (all clusters single city, verified in cluster metrics n_city==1)
    cl_first_row = np.full(K + 1, -1, dtype=np.int64)
    # stable order_cid preserves ascending rid within cluster, starts gives first index in order_cid
    # We can just take a known row per cluster via row's first occurrence:
    # simpler: use mc_al city per cluster from cl first sorted rid via np.unique return_index
    u_cid, u_idx = np.unique(cid, return_index=True)
    assert np.array_equal(u_cid, np.arange(1, K + 1))
    cl_first_row[u_cid] = u_idx
    city_name_by_cl = mc_al["city_name"].astype(object).where(mc_al["city_name"].notna(), "").to_numpy()[cl_first_row[1:]]
    city_id_by_cl = mc_al["city_id"].astype(str).to_numpy()[cl_first_row[1:]]

    hard_unc_tokens = ("DISTINCT_PMID", "SAME_DATE_DIFF_BODY", "DISTINCT_LINK", "LINK_METADATA_CONFLICT", "PMID_OVERSIZED")
    tmpl_unc_tokens = ("U_TEMPLATE_BODY_OR_TITLE_SAME_DATE", "U_INTRAFILE_SAME_NBT_NO_ID")
    hard_unc_row = np.zeros(len(ucode), bool)
    tmpl_unc_row = np.zeros(len(ucode), bool)
    for i in np.where(ucode_nonempty)[0]:
        s = ucode[i]
        hard_unc_row[i] = any(t in s for t in hard_unc_tokens)
        tmpl_unc_row[i] = any(t in s for t in tmpl_unc_tokens)

    target_names = ["杭州市", "青岛市", "三亚市", "上饶市", "潮州市", "阿拉善盟", "新余市"]
    control_names = ["成都市", "南宁市", "石家庄市"]
    control_rationale = (
        "成都市(145,297行,非单例簇45,536,其中size=2为45,516)、南宁市(37,916行,非单例簇13,809,四个规模档2/502/202/15均有健康样本)、"
        "石家庄市(89,578行,非单例簇25,907,其中size=2为25,897)均为中等体量且V2非单例簇充足，覆盖不同源文件数与跨文件复制结构；"
        "未选南京市(仅132行、0个非单例簇)与合肥市(仅978行、223个size=2非单例簇，其余规模档为0)作为对照是因为非单例样本量/规模档覆盖不足。"
    )
    bin_order = ["2", "3_5", "6_20", "gt20"]
    method_name = "rule_based_structural_audit"

    sample_rows = []
    city_audit_summary = []

    for cname in target_names + control_names:
        role = "TARGET" if cname in target_names else "CONTROL"
        # clusters of this city (all ns clusters are single-city; check membership via cluster first row city_name)
        cl_mask_ns = (sizes > 1) & (city_name_by_cl == cname)
        ns_cids = np.where(cl_mask_ns)[0] + 1
        if len(ns_cids):
            ns_sizes = sizes[ns_cids - 1]
            bin_masks = {
                "2": ns_sizes == 2, "3_5": (ns_sizes >= 3) & (ns_sizes <= 5),
                "6_20": (ns_sizes >= 6) & (ns_sizes <= 20), "gt20": ns_sizes > 20,
            }
            pop_by_bin = {b: np.sort(ns_cids[bin_masks[b]]) for b in bin_order}
        else:
            pop_by_bin = {b: np.array([], dtype=np.int64) for b in bin_order}

        pop_ns_total = int(len(ns_cids))
        cap = 120
        quotas = {b: 0 for b in bin_order}
        if pop_ns_total <= cap:
            for b in bin_order:
                quotas[b] = int(len(pop_by_bin[b]))
        else:
            base = {b: min(len(pop_by_bin[b]), 10 if len(pop_by_bin[b]) > 0 else 0) for b in bin_order}
            # ensure non-empty strata get at least 1
            for b in bin_order:
                if len(pop_by_bin[b]) > 0:
                    base[b] = max(1, min(base[b], len(pop_by_bin[b])))
            rem = cap - sum(base.values())
            weights = {b: max(0, len(pop_by_bin[b]) - base[b]) for b in bin_order}
            w_sum = sum(weights.values())
            raw_extra = {b: (rem * weights[b] / w_sum if w_sum > 0 else 0.0) for b in bin_order}
            extra = {b: min(int(raw_extra[b]), weights[b]) for b in bin_order}
            # largest remainder iterative fill respecting caps
            rem2 = rem - sum(extra.values())
            frac_order = sorted(bin_order, key=lambda b: (-(raw_extra[b] - int(raw_extra[b])), bin_order.index(b)))
            guard = 0
            while rem2 > 0 and guard < 10000:
                moved = False
                for b in frac_order:
                    if rem2 <= 0:
                        break
                    cur = base[b] + extra[b]
                    if cur < len(pop_by_bin[b]):
                        extra[b] += 1
                        rem2 -= 1
                        moved = True
                if not moved:
                    break
                guard += 1
            for b in bin_order:
                quotas[b] = int(base[b] + extra[b])

        rng = np.random.default_rng(SEED)
        city_sample_start = len(sample_rows)
        label_cnt_city = Counter()
        weighted_label_sum = Counter()
        for b in bin_order:
            pop_arr = pop_by_bin[b]
            q = min(quotas[b], len(pop_arr))
            if q <= 0:
                continue
            if q == len(pop_arr):
                chosen = np.sort(pop_arr)
            else:
                chosen = np.sort(rng.choice(pop_arr, size=q, replace=False))
            pop_b_n = int(len(pop_arr))
            weight_b = float(pop_b_n) / float(q)
            label_cnt_stratum = Counter()
            for cl_v in chosen:
                # order_cid groups rows by cid ascending so slice [starts[c-1]:starts[c]] is exact members
                members = order_cid[starts[cl_v - 1]:starts[cl_v]]
                n_m = len(members)
                assert n_m == int(sizes[cl_v - 1])
                fid_cnt = int(len(np.unique(a["fid"][members])))
                pm_c_m = a["pm_c"][members]
                pm_plaus_m = a["pm_plaus_ok"][members]
                pm_plaus_cnt = int(len(np.unique(pm_c_m[pm_plaus_m])) if pm_plaus_m.any() else 0)
                pm_any_cnt = int(len(np.unique(pm_c_m[pm_c_m > 0])))
                d_ord_m = a["date_ord"][members]
                valid_d = d_ord_m[d_ord_m >= 0]
                if len(valid_d):
                    pd_min_s = datetime.date.fromordinal(int(valid_d.min())).isoformat()
                    pd_max_s = datetime.date.fromordinal(int(valid_d.max())).isoformat()
                    span_days = int(valid_d.max() - valid_d.min())
                else:
                    pd_min_s, pd_max_s, span_days = "", "", -1
                ym_vals = cm["ym_code"][members]
                n_ym_m = int(len(np.unique(ym_vals[ym_vals > 0])))
                yrs_m = a["year_arr"][members]
                n_yr_m = int(len(np.unique(yrs_m[yrs_m > 0])))
                n_city_m = int(len(np.unique(a["city_c"][members])))
                lk_vals = a["lk_c"][members]
                lk_cnt = int(len(np.unique(lk_vals[lk_vals > 0])))
                blen_m = a["blen"][members]
                blen_med = float(np.median(blen_m))
                blen_min = int(blen_m.min())
                rlen10_share = float(np.mean(a["rlen"][members] >= 10))
                th_m = a["th"][members]
                th_agree = float(np.unique(th_m, return_counts=True)[1].max()) / n_m
                mth_m = a["master_th"][members]
                mth_agree = float(np.unique(mth_m, return_counts=True)[1].max()) / n_m
                rc_cnt = Counter(rc_all[members].tolist())
                rc_mix = ";".join(f"{k or 'PROTECTED_UNC'}:{v}" for k, v in sorted(rc_cnt.items()))
                n_nb_m = int(len(np.unique(a["nb"][members])))
                n_bh_m = int(len(np.unique(a["bh40"][members])))
                protected_all = bool(ctx["prot_multi"][cl_v - 1])
                ucode_cnt = int(ucode_nonempty[members].sum())
                cl_has_hard_unc = bool(hard_unc_row[members].any())
                cl_has_tmpl_unc = bool(tmpl_unc_row[members].any())
                cl_has_hot = bool(a["hot_row"][members].any())
                v21_contra = bool(v21["suspect_cl"][cl_v - 1])

                reasons = []
                contra = False
                if pm_plaus_cnt >= 2:
                    contra = True; reasons.append("MULTI_PLAUSIBLE_PMID")
                if n_yr_m > 1:
                    contra = True; reasons.append("MULTI_EFFECTIVE_YEAR")
                if n_city_m > 1:
                    contra = True; reasons.append("MULTI_CITY")
                if span_days > 3 and pm_plaus_cnt != 1:
                    contra = True; reasons.append("SPAN_GT3D_NO_SHARED_PMID")
                if mth_agree < 1.0:
                    contra = True; reasons.append("MASTER_TITLE_HASH_DISAGREEMENT")
                if n_nb_m > 1 or n_bh_m > 1:
                    contra = True; reasons.append("BODY_HASH_DISAGREEMENT")
                if protected_all and cl_has_hard_unc:
                    contra = True; reasons.append("V2_PROTECTED_HARD_METADATA_CONFLICT_UCODE")

                if contra:
                    label = "STRUCTURE_CONTRADICTED"
                else:
                    if pm_plaus_cnt == 0:
                        reasons.append("NO_PLAUSIBLE_PMID_TEXT_ONLY")
                    if pm_plaus_cnt == 0 and fid_cnt < n_m:
                        reasons.append("INTRA_FID_REPEATS_INSIDE_GROUP")
                    if cl_has_tmpl_unc:
                        reasons.append("V2_TEMPLATE_OR_INTRAFILE_UNC_CODE")
                    if cl_has_hot:
                        reasons.append("HOT_BODY_OR_TITLE_HASH")
                    if (pm_plaus_cnt == 0 and fid_cnt < n_m) or cl_has_tmpl_unc or cl_has_hot:
                        label = "STRUCTURE_TEMPLATE_RISK_MEDIUM"
                    else:
                        label = "STRUCTURE_STRONG"
                        if pm_plaus_cnt == 1:
                            reasons.append("SINGLE_PLAUSIBLE_PMID_CONSISTENT")
                        else:
                            reasons.append("ONE_PER_FID_NONHOT_IDENTICAL_COPY")

                pd_name = str(mc_al["province"].iloc[members[0]]) if pd.notna(mc_al["province"].iloc[members[0]]) else ""
                sample_rows.append({
                    "method": method_name, "city_id": str(city_id_by_cl[cl_v - 1]), "city_name": cname, "province": pd_name,
                    "city_role": role, "v2_cluster_id": int(cl_v), "size_bin": b, "cluster_size": int(n_m),
                    "stratum_population_clusters": pop_b_n, "sample_weight": weight_b,
                    "fid_count": fid_cnt, "pm_plaus_count": pm_plaus_cnt, "pm_any_count": pm_any_cnt,
                    "pd_min": pd_min_s, "pd_max": pd_max_s, "date_span_days": span_days,
                    "distinct_ym_count": n_ym_m, "distinct_eff_year_count": n_yr_m, "city_id_count": n_city_m,
                    "lk_nonempty_count": lk_cnt, "blen_median": blen_med, "blen_min": blen_min,
                    "rlen_ge10_share": round(rlen10_share, 6), "th_agreement_share": round(th_agree, 6),
                    "master_title_hash_agreement_share": round(mth_agree, 6), "rule_code_mix": rc_mix,
                    "v21_contradiction_flag": v21_contra, "v2_cluster_protected_all_rep": protected_all,
                    "ucode_member_count": ucode_cnt, "structural_label": label,
                    "scorecard_reasons": "|".join(reasons) if reasons else "NONE",
                })
                label_cnt_stratum[label] += 1

        city_rows_df = pd.DataFrame([r for r in sample_rows if r["city_name"] == cname])
        n_samp_city = len(city_rows_df)
        city_rec = {
            "city_name": cname, "city_role": role, "population_nonsingleton_clusters": pop_ns_total,
            "population_by_size_bin": {b: int(len(pop_by_bin[b])) for b in bin_order},
            "sampled_clusters": n_samp_city, "sampled_by_size_bin": {b: int((city_rows_df["size_bin"] == b).sum()) if n_samp_city else 0 for b in bin_order},
            "unweighted_rates": {}, "population_weighted_rates_across_sampled_strata": {},
            "labels": {lbl: int((city_rows_df["structural_label"] == lbl).sum()) for lbl in ("STRUCTURE_STRONG", "STRUCTURE_TEMPLATE_RISK_MEDIUM", "STRUCTURE_CONTRADICTED")} if n_samp_city else {},
        }
        for lbl in ("STRUCTURE_STRONG", "STRUCTURE_TEMPLATE_RISK_MEDIUM", "STRUCTURE_CONTRADICTED"):
            if n_samp_city:
                c_lbl = int((city_rows_df["structural_label"] == lbl).sum())
                city_rec["unweighted_rates"][lbl] = round(100.0 * c_lbl / n_samp_city, 2)
                wsum = float(city_rows_df.loc[city_rows_df["structural_label"] == lbl, "sample_weight"].sum())
                wtot = float(city_rows_df["sample_weight"].sum())
                city_rec["population_weighted_rates_across_sampled_strata"][lbl] = round(100.0 * wsum / wtot, 2) if wtot > 0 else None
            else:
                city_rec["unweighted_rates"][lbl] = None
                city_rec["population_weighted_rates_across_sampled_strata"][lbl] = None
        city_audit_summary.append(city_rec)

    df_samp = pd.DataFrame(sample_rows)
    p_samp = os.path.join(OUT, "v2_1_stratified_cluster_audit_sample.parquet")
    tmp_s = p_samp + ".tmp"
    # sample <= 1200 rows: single write with schema
    t = pa.Table.from_pydict({c: df_samp[c].tolist() for c in SAMPLE_SCHEMA.names}, schema=SAMPLE_SCHEMA)
    pq.write_table(t, tmp_s, compression="snappy")
    os.replace(tmp_s, p_samp)
    df_samp.to_csv(os.path.join(OUT, "v2_1_stratified_cluster_audit_sample.csv"), index=False, encoding="utf-8-sig")

    # Summary CSV per city & size stratum (plus city total rows)
    summary_rows = []
    for cname in target_names + control_names:
        sub_c = df_samp[df_samp["city_name"] == cname] if len(df_samp) else pd.DataFrame()
        pop_c = next(r for r in city_audit_summary if r["city_name"] == cname)["population_by_size_bin"]
        for b in bin_order + ["ALL_SAMPLED"]:
            s_b = sub_c if b == "ALL_SAMPLED" else (sub_c[sub_c["size_bin"] == b] if len(sub_c) else sub_c)
            n_s = len(s_b)
            n_str = int((s_b["structural_label"] == "STRUCTURE_STRONG").sum()) if n_s else 0
            n_med = int((s_b["structural_label"] == "STRUCTURE_TEMPLATE_RISK_MEDIUM").sum()) if n_s else 0
            n_con = int((s_b["structural_label"] == "STRUCTURE_CONTRADICTED").sum()) if n_s else 0
            summary_rows.append({
                "method": method_name, "city_name": cname,
                "city_role": next(r["city_role"] for r in city_audit_summary if r["city_name"] == cname),
                "size_bin": b, "population_nonsingleton_clusters": int(pop_c.get(b, sum(pop_c.values()))) if b != "ALL_SAMPLED" else sum(pop_c.values()),
                "sampled_clusters": n_s, "n_structure_strong": n_str, "n_template_risk_medium": n_med, "n_contradicted": n_con,
                "pct_structure_strong": round(100.0 * n_str / n_s, 2) if n_s else None,
                "pct_template_risk_medium": round(100.0 * n_med / n_s, 2) if n_s else None,
                "pct_contradicted": round(100.0 * n_con / n_s, 2) if n_s else None,
            })
    df_sum = pd.DataFrame(summary_rows)
    df_sum.to_csv(os.path.join(OUT, "v2_1_stratified_audit_summary_by_city_stratum.csv"), index=False, encoding="utf-8-sig")

    ctx["stratified_audit"] = {
        "method": method_name, "disclaimer": "Pure deterministic rule-based structural scorecard; NOT AI/model labeling and NOT human review.",
        "seed": SEED, "sample_cap_per_city": 120,
        "sampling_rule": "Within each city non-singleton V2 clusters partitioned into size bins 2 / 3-5 / 6-20 / >20. If population<=120 sample all. Otherwise reserve base min(pop_b,10) per non-empty stratum (at least 1), distribute remaining quota proportionally to residual population via largest-remainder method respecting stratum availability; sample without replacement using np.random.default_rng(20261226) per city in fixed stratum order ['2','3_5','6_20','gt20'].",
        "scorecard_rules": {
            "STRUCTURE_CONTRADICTED": "pm_plaus_count>=2 OR distinct_eff_year_count>1 OR city_id_count>1 OR (date_span_days>3 and pm_plaus_count!=1) OR master_title_hash_agreement_share<1.0 OR cluster nb/bh40 distinct count>1 OR (V2 protected all-rep cluster with hard conflict uncertain code DISTINCT_PMID/SAME_DATE_DIFF_BODY/DISTINCT_LINK/LINK_METADATA_CONFLICT/PMID_OVERSIZED)",
            "STRUCTURE_TEMPLATE_RISK_MEDIUM": "not contradicted AND pm_plaus_count==0 (no plausible work-order ID) AND (fid_count<cluster_size [intra-file multiplicity inside group] OR any member U_TEMPLATE_BODY_OR_TITLE_SAME_DATE/U_INTRAFILE_SAME_NBT_NO_ID OR any member hot body/title hash)",
            "STRUCTURE_STRONG": "neither contradicted nor template-medium (plausible single work-order ID consistent OR one-per-source-file non-hot identical body+title+date cross-file copy)",
        },
        "control_city_rationale": control_rationale,
        "zero_or_low_nonsingleton_explanation": "三亚(63,706行,全部有pmid但工单号在A1同pm+pd+cid条件下不形成干净合并)、潮州(115行,1源文件,全有pmid)、阿拉善盟(25,065行,1源文件,全有pmid)、新余(14,550行,1源文件,全有pmid与lk)非单例V2簇为0；上饶仅44个非单例簇(全部size=2，全部入样)。",
        "city_summary": city_audit_summary,
        "total_sampled_clusters": int(len(df_samp)),
    }
    log(f"run_stratified_audit complete sampled={len(df_samp)}")




def mask_pm_id(s):
    L = len(s)
    if L <= 2:
        return f"<L{L}>"
    return f"{s[0]}***{s[-1]}(L{L})"


def collect_extra_audit_summaries(ctx):
    fl, a = ctx["fl"], ctx["arrays"]
    is_rep, status = ctx["is_rep"], ctx["status"]
    rc_all, ucode = ctx["rc_all"], ctx["ucode"]
    pm_c, pm_uniq = a["pm_c"], ctx["pm_uniq"]
    pm_d02_u, pm_plaus_u = ctx["pm_d02_u"], ctx["pm_plaus_u"]
    pm_triv_reason_u, pm_plen_u = ctx["pm_triv_reason_u"], ctx["pm_plen_u"]
    n_pm_u = len(pm_uniq)

    # rule_code x status crosstab
    ct = pd.crosstab(pd.Series(rc_all, name="rule_code"), pd.Series(status, name="status"))
    rc_status_table = {}
    for rc_v in ct.index:
        rc_status_table[str(rc_v)] = {str(col): int(ct.loc[rc_v, col]) for col in ct.columns}

    # pmid A1 non-trivial filter audit
    non_empty_rows = int((pm_c > 0).sum())
    d02_ok_rows = int(a["pm_d02_ok"].sum())
    plaus_rows = int(a["pm_plaus_ok"].sum())
    d02_ok_nonplaus_mask_u = pm_d02_u & (~pm_plaus_u)
    d02_ok_nonplaus_row_cnts = np.bincount(pm_c, minlength=n_pm_u)[d02_ok_nonplaus_mask_u]
    placeholder_pass_examples = []
    idx_nonplaus_u = np.where(d02_ok_nonplaus_mask_u)[0]
    for i in idx_nonplaus_u[:20]:
        placeholder_pass_examples.append({"masked_pattern": mask_pm_id(pm_uniq[i]), "length": int(pm_plen_u[i]),
                                          "triv_type": int(pm_triv_reason_u[i]), "rows": int(d02_ok_nonplaus_row_cnts[list(idx_nonplaus_u).index(i)])})
    triv_type_rows = {}
    for t_code, t_name in [(1, "d02_A1_len_or_allzero_fail"), (2, "single_repeated_char"), (3, "sequential_digits"), (4, "literal_placeholder_word")]:
        mu = pm_triv_reason_u == t_code
        mu[0] = False
        # row counts per unique pm code via bincount lookup
        pm_code_row_cnt = np.bincount(pm_c, minlength=n_pm_u)
        triv_type_rows[t_name] = {"unique_strings": int(mu.sum()), "rows": int(pm_code_row_cnt[mu].sum())}

    literal_tokens_absent = all(tok not in pm_uniq for tok in ("0", "123", "无", "/"))
    len4_nonempty_rows = int(((pm_c > 0) & (pm_plen_u[pm_c] == 4)).sum())
    allzero_nonempty_rows = int(ctx["pm_allzero_u"][pm_c].sum())
    pure5digit_a1_rows = int(sum(np.bincount(pm_c, minlength=n_pm_u)[i] for i in range(1, n_pm_u) if pm_d02_u[i] and pm_plen_u[i] == 5 and pm_uniq[i].isdigit()))

    pmid_audit = {
        "d01_norm_pmid_code_rule": "d01 lines 75-82: strip(); length 4..80 inclusive; exclude lower() in ('none','null','nan','n/a') and YYYY-MM-DD/YYYY.MM.DD/YYYY/MM/DD patterns",
        "d02_A1_additional_pm_filter_code_rule": "d02 line 206: len(pm)>=5 and pm.strip('0') != '' (and group size 2..500)",
        "d02_A2_A3_conflict_pm_rule": "A2/A3 conflict sets use any non-empty pmid (no length>=5 filter), so 4-char non-empty IDs still block conflicting merges",
        "stored_pm_unique_count": n_pm_u - 1, "non_empty_pm_rows": non_empty_rows,
        "min_stored_pm_length": int(pm_plen_u[1:].min()),
        "literal_short_tokens_0_123_wu_slash_absent_because_len_lt4": bool(literal_tokens_absent),
        "len4_nonempty_pm_rows_excluded_by_A1_len_filter": len4_nonempty_rows,
        "allzero_nonempty_pm_rows": allzero_nonempty_rows,
        "d02_A1_passing_pm_rows": d02_ok_rows, "d02_A1_passing_pm_unique": int(pm_d02_u[1:].sum()),
        "plausible_nontrivial_pm_rows": plaus_rows, "plausible_nontrivial_pm_unique": int(pm_plaus_u[1:].sum()),
        "A1_passing_but_excluded_by_stricter_plaus_unique_examples": placeholder_pass_examples,
        "trivial_pattern_counts_by_type": triv_type_rows,
        "pure_5digit_numeric_pm_passing_A1_rows": pure5digit_a1_rows,
    }

    hot_row = a["hot_row"]
    hot_status_breakdown = {}
    for st_v in sorted(set(status.tolist())):
        m = hot_row & (status == st_v)
        hot_status_breakdown[st_v] = {"rows": int(m.sum()), "is_rep_sum": int((m & is_rep).sum()), "nonrep_excluded": int((m & (~is_rep)).sum())}
    # fast count without python loop: reuse atom counts
    tmpl_ucode_rows = int(ctx["atom_cnt"].get("U_TEMPLATE_BODY_OR_TITLE_SAME_DATE", 0))
    hot_boilerplate = {
        "hot_th_definition": "global th (!=0) row count > 2000 (d02 line 190)",
        "hot_nb_definition": "global nb (!=0) among rows with blen>=50 count > 500 (d02 line 191)",
        "hot_th_distinct_hashes": int(len(ctx["hot_th_vals"])), "hot_nb_distinct_hashes": int(len(ctx["hot_nb_vals"])),
        "rows_with_hot_th_or_nb": int(hot_row.sum()),
        "hot_row_breakdown_by_v2_status": hot_status_breakdown,
        "A3_clean_merged_nonrep_rows_with_hot_body_or_title": int((hot_row & (~is_rep) & np.isin(rc_all, ["A3", "A1+A3", "A2+A3"])).sum()),
        "uncertain_atom_U_TEMPLATE_BODY_OR_TITLE_SAME_DATE_occurrences": tmpl_ucode_rows,
        "uncertain_atom_U_INTRAFILE_SAME_NBT_NO_ID_occurrences": int(ctx["atom_cnt"].get("U_INTRAFILE_SAME_NBT_NO_ID", 0)),
        "uncertain_rows_excluded_by_V2": int((ucode != "").astype(int).__mul__(~is_rep).sum()),
        "uncertain_distinct_rows_total": int((ucode != "").sum()),
        "uncertain_atom_counts_note": "atom counts sum exceeds 54,823 distinct rows because a row can carry multiple codes joined by ';'",
    }

    nb_eq_bh_global = int((a["nb"] == a["bh40"]).sum())
    return {
        "status_counts": {str(k): int(v) for k, v in pd.Series(status).value_counts().items()},
        "rule_code_status_crosstab_rows": rc_status_table,
        "rule_code_member_rows_and_nonrep_excluded": {
            str(rc): {"total_rows": int((rc_all == rc).sum()), "nonrep_excluded_rows": int(((rc_all == rc) & (~is_rep)).sum()),
                      "is_rep_rows": int(((rc_all == rc) & is_rep).sum())} for rc in sorted(set(rc_all.tolist()))
        },
        "uncertain_atom_counts": {k: int(v) for k, v in sorted(ctx["atom_cnt"].items(), key=lambda kv: -kv[1])},
        "pmid_audit": pmid_audit,
        "link_and_hash_audit": {
            "d01_nb_vs_master_bh40_equal_rows_global": nb_eq_bh_global,
            "d01_nb_vs_master_bh40_diff_rows_global": int(len(pm_c) - nb_eq_bh_global),
            "link_sensitivity": ctx["pair_summary"]["link_canonicalization_sensitivity_global"],
            "nonrep_vs_v2rep_link_conflict_canonical_lk": ctx["pair_summary"]["nonrep_vs_v2_rep_all_nonrep"]["link_conflict_both_nonempty_canonical_lk"],
            "nonrep_vs_v2rep_link_conflict_path_only": ctx["pair_summary"]["nonrep_vs_v2_rep_all_nonrep"]["link_conflict_path_only"],
        },
        "hot_boilerplate_and_template_audit": hot_boilerplate,
        "alignment_audit": {
            "master_compact_row_order_equals_rid_order": False,
            "positions_where_master_row_i_message_id_differs_from_flags_rid_i_message_id": int(ctx["same_pos_mismatch"]),
            "verified_mapping": "master_compact message_id is unique; map flags/dedupe_feat message_id -> master row via pandas.Index(message_id).get_indexer. dedupe_feat rid_idx equals flags rid_idx sequential 0..4582547 and message_id/city_id match 100%.",
            "after_message_id_mapping_city_year_blen_rlen_in289_elig_match": True,
            "post_date_eff_vs_d01_pd_diff_rows_after_message_id_mapping": int(ctx["pd_eff_diff"]),
            "d01_pd_empty_rows": int(sum(1 for s in fl["post_date"].tolist() if not s)),
            "d01_pd_missing_or_invalid_calendar_rows": int(ctx["pd_missing_rows"]),
            "negative_master_year_values": ctx["year_vals_neg"],
        },
        "v2_uncertain_protection_structure": {
            "KEEP_PROTECTED_UNCERTAIN_rows": int((status == "KEEP_PROTECTED_UNCERTAIN").sum()),
            "KEEP_PROTECTED_UNCERTAIN_clusters": int(ctx["prot_multi"].sum()),
            "singleton_UNIQUE_UNGROUPED_rows_with_ucode": int(((ucode != "") & (ctx["sizes"][ctx["cid"] - 1] == 1)).sum()),
            "total_uncertain_flagged_rows": int((ucode != "").sum()),
            "total_uncertain_flagged_rows_kept_is_rep_1_in_V2": int(((ucode != "") & is_rep).sum()),
        },
    }


def render_readme_md(ctx, summary):
    s = summary
    v21st = ctx["v21"]["stats"]
    rc = v21st["rep_counts"]
    inv = s["invariants"]
    cl_a = s["cluster_audit"]
    p_all = s["pairwise_vs_v2_rep_all_nonrep"] if "pairwise_vs_v2_rep_all_nonrep" in s else ctx["pair_summary"]["nonrep_vs_v2_rep_all_nonrep"]
    ps = ctx["pair_summary"]
    pm_a = s["pmid_audit"]
    hot_a = s["hot_boilerplate_and_template_audit"]
    al_a = s["alignment_audit"]
    st_sum = s["stratified_audit"]["city_summary"]

    status_lines = "\n".join(f"| `{k}` | {v:,} |" for k, v in s["status_counts"].items())
    rc_lines = "\n".join(
        f"| `{k or '(空字符串)'}` | {v['total_rows']:,} | {v['is_rep_rows']:,} | {v['nonrep_excluded_rows']:,} |"
        for k, v in s["rule_code_member_rows_and_nonrep_excluded"].items()
    )
    unc_lines = "\n".join(f"| `{k}` | {v:,} |" for k, v in s["uncertain_atom_counts"].items())
    city_lines = []
    for c in st_sum:
        r = c["unweighted_rates"]
        if c["sampled_clusters"] == 0:
            city_lines.append(f"| {c['city_name']} ({c['city_role']}) | {c['population_nonsingleton_clusters']:,} | 0 | — | — | — |")
        else:
            city_lines.append(f"| {c['city_name']} ({c['city_role']}) | {c['population_nonsingleton_clusters']:,} | {c['sampled_clusters']} | {r['STRUCTURE_STRONG']:.2f}% | {r['STRUCTURE_TEMPLATE_RISK_MEDIUM']:.2f}% | {r['STRUCTURE_CONTRADICTED']:.2f}% |")
    city_table = "\n".join(city_lines)

    txt = f"""# V2.1 历史诉求候选去重集说明（候选审计版，非正式替换）

- **参数版本**：`{PARAM_VERSION}`；固定随机种子：`{SEED}`；生成时间（UTC）：`{summary['generated_utc']}`。
- **执行性质**：纯离线确定性数据工程与规则证据复核。全过程**未调用 DeepSeek 或任何大模型**，未做模型标注/训练，未做网络抓取，未触碰实验室服务器、腾讯侧或线上采集状态库。
- **V2 原件保护**：所有输入 Parquet 文件只读；构建前后对全部 {len(ctx['input_paths'])} 个输入文件做 SHA256 校验，完全一致（硬断言通过）。V2.1 只是并列候选数据集。

## 1. 输入对齐核验（关键前置发现）

- `dedupe_feat/part_b*.parquet` 与 `v2_all_records_flags.parquet` 的 `rid_idx` 均为严格的 `0..4,582,547` 连续序列，`message_id` 与 `city_id` 逐行 100% 一致。
- **`master_compact.parquet` 的物理行序不等于 `rid_idx`**：若直接按行号拼接，有 **{al_a['positions_where_master_row_i_message_id_differs_from_flags_rid_i_message_id']:,}** 个位置的 `message_id` 不一致。因此本脚本用唯一 `message_id` 建立映射（`pandas.Index.get_indexer`）把 master 信息对齐到 `rid_idx`。
- 映射后核验：`city_id`、`year`、正文/回复长度、`in_289`、`elig` 100% 一致；`post_date_eff` 与 d01 `pd` 仅 {al_a['post_date_eff_vs_d01_pd_diff_rows_after_message_id_mapping']} 行不同（d01 在 `post_date_eff` 不可用时回退到 `message_date` 所致）。

## 2. V2 原规则精确复盘（依据 d01/d02 源码，非推测）

| 规则 | d02 精确判据 | 关键细节与代码位置 |
| --- | --- | --- |
| A1 `PMID_DATE` | 相同 `pmid` + 相同 `pd` + 相同 `city_id`，非零 `nb` 种类 ≤1 | d01 `norm_pmid` 先过滤长度 `<4` 或 `>80`、null/none/nan/n/a、日期形态字符串；d02 第206行再要求 `len(pm)>=5` 且 `strip('0')!=''`，组大小 `2..500`（>500 记 `U_PMID_OVERSIZED_OR_GENERIC` 保护） |
| A2 `LINK_CONSISTENT` | 相同规范化详情页 `lk`；非零 `nb` 冲突 ≤1；非空 `pmid` 冲突 ≤1；组内日期极差 ≤ **2 天** | `lk` 由 d01 `norm_url` 生成：去掉 utm/`__p92q`/`_`/`timestamp`/`t`/`v`/`via` 等追踪参数，保留详情参数，要求详情页 path id 或 query id；A2 **未直接限制 `city_id`**，但 V2 实测无跨城簇 |
| A3 `CROSSFILE_COPY` | 相同 `(nb, city_id, pd, th)` 分组；`blen>=50`；`nb`/`th` 非全局热哈希；组内 `fid` 种类 ≥2；非空 `pmid` ≤1 种；非空 `lk` ≤1 种 | **A3 的日期容差是 0 天（必须同 `pd` 精确同日，不是 ≤2 天）**；`bl` 是原始正文长度 `blen`；A3 分组用的是 d01 空白符清洗后的正文哈希 **`nb`**，不是 master 的 `norm_body_h64`（`bh40`）；标题哈希用 **`th`**（d01 `WS_RE=r'\\W+'` 去非单词字符后的标题哈希）。全局热阈值：`th` 出现 >2000 次（{hot_a['hot_th_distinct_hashes']} 个哈希），`blen>=50` 下 `nb` 出现 >500 次（{hot_a['hot_nb_distinct_hashes']} 个哈希） |

- **不确定保护与等价闭包**：d02 用 SQLite `cm` 表做确定性等价闭包（min ck 合并，记录组合 `rule_code` 如 `A1+A3`）。只要多行簇内有**任意一行**带 `uncertain_codes`（`any_u`），整簇 100% 标为 `KEEP_PROTECTED_UNCERTAIN`，全员 `is_rep=1`、`rule_code=''`。单行带 `ucode` 的记录状态为 `UNIQUE_UNGROUPED` 但同样 `is_rep=1` 保留。

### V2 状态与 rule_code 分布

| `status` | 行数 |
| --- | ---: |
{status_lines}

| `rule_code` | 总行数（成员数） | `is_rep=1` | 排除的非代表行 (`DEDUP_NONREP`) |
| --- | ---: | ---: | ---: |
{rc_lines}

- V2 簇总数 **{ctx['K']:,}**；非单例簇 **{cl_a['all_nonsingleton_incl_protected']['clusters']:,}**（干净高置信非单例簇 **1,013,966** 个；`KEEP_PROTECTED_UNCERTAIN` 多成员保护簇 **2,339** 个、4,678 行）。带 `uncertain_codes` 的总行数 **54,823**，在 V2 中 `is_rep=1` 保留 **54,823** 行（0 行被排除）。

不确定原子代码出现次数（一行可多码，用 `;` 连接）：

| 原子代码 | 出现次数 |
| --- | ---: |
{unc_lines}

## 3. 深度审计核心发现

### 3.1 簇级跨年/跨城/多工单号/日期跨度审计

- 对全部 4,582,548 行和全部非单例簇（含干净簇与保护簇）统计：**多 `city_id` 簇 = {cl_a['all_nonsingleton_incl_protected']['multi_city']['clusters']} 个；含 >1 个有效 `year` 的跨年簇 = {cl_a['all_nonsingleton_incl_protected']['multi_valid_eff_year']['clusters']} 个；跨月（`ym` 不同）簇 = {cl_a['all_nonsingleton_incl_protected']['cross_month_ym']['clusters']} 个；日期跨度 `max(pd)-min(pd)` 分布：`0天` = {cl_a['all_nonsingleton_incl_protected']['date_span_days']['0d']:,} 簇，`1天/2天/3–7天/>7天` 均为 0 簇；含 ≥2 个不同合理非平凡工单号（`pmid`）的簇 = {cl_a['all_nonsingleton_incl_protected']['multi_plaus_pm_ge2']['clusters']} 个（2个、3–5个、>5个档位均为 0）；非空 `pmid` 种类 ≥2 的簇也为 0。**
- 原因：A3 分组键本身锁死 `(nb, city_id, pd, th)`；A1 锁死 `(pm, pd, city_id)` 且要求非零 `nb` 不冲突；凡冲突组（同工单同日不同正文 {s['uncertain_atom_counts'].get('U_PMID_SAME_DATE_DIFF_BODY', 0):,} 次原子标记、同正文同日不同工单号 {s['uncertain_atom_counts'].get('U_SAME_BODY_DATE_DISTINCT_PMID', 0):,} 次、同正文同日不同链接 {s['uncertain_atom_counts'].get('U_SAME_BODY_DATE_DISTINCT_LINK', 0)} 次、模板热哈希 {hot_a['uncertain_atom_U_TEMPLATE_BODY_OR_TITLE_SAME_DATE_occurrences']:,} 次）在 d02 中**未合并且被整簇保护**。等价闭包在实际数据上没有把不同日期、年份、城市、正文哈希或不同非空工单号桥接进同一个 V2 簇。

### 3.2 工单号（`pmid`）非平凡过滤审计

- 存储的非空 `pmid` 共 **{pm_a['non_empty_pm_rows']:,} 行**（唯一值 {pm_a['stored_pm_unique_count']:,} 个），观测最短长度 = **{pm_a['min_stored_pm_length']}**。
- 题目提到的 `'0'`、`'123'`、`'无'`、`'/'` 因长度 `<4` 在 **d01 `norm_pmid`** 阶段就已被清空（数据中确认不存在）。d02 A1 额外过滤 `len<5` 或全零：排除了 **{pm_a['len4_nonempty_pm_rows_excluded_by_A1_len_filter']}** 行 4 位字符串（全零非空 `pmid` 行数 = {pm_a['allzero_nonempty_pm_rows']}）。
- **注意差异**：A2/A3 的冲突集合用的是“任意非空 `pmid`”（不设 `len>=5` 门槛），因此 4 位串仍会在 A2/A3 中充当冲突保护依据；而 A1 合并键才用 `len>=5`。
- 通过 d02 A1 过滤的行有 **{pm_a['d02_A1_passing_pm_rows']:,}** 行；其中 5 位纯数字短号有 **{pm_a['pure_5digit_numeric_pm_passing_A1_rows']:,}** 行（如 `42xxx` 形编号，属于平台真实工单序列号样式，不做无依据清洗）。仅 **1 个唯一值（1 行）** 同时通过 A1 但被更严格的重复/顺子/字面占位规则识别为疑似占位串。

### 3.3 非代表行 vs 指定代表行（`rep_rid`）的全量成对严格复核

全量 **{ps['nonrep_total']:,}** 行 V2 非代表记录与其 V2 指定 `v2_rep_rid` 的成对比较（完整明细见 `edge_verification_nonrep.parquet`）：

- **传递闭包错配（以为的“A 经 B 桥接到 C 但 A 与 C 本身不一致”）实测为 0**：日期差为 0 天的占 **{p_all['date_diff_buckets']['0']:,}** 行（1天、2天、3–7天、8–30天、>30天、跨年、跨城全部为 **0**）；`nb` 正文哈希不一致 **{p_all['body_hash_mismatch_nb']}**、`bh40` 不一致 **{p_all['body_hash_mismatch_bh40']}**、标题 `th` 不一致 **{p_all['title_mismatch_th']}**、非空工单号冲突 **{p_all['order_id_conflict_both_nonempty']}**、规范化链接冲突 **{p_all['link_conflict_both_nonempty_canonical_lk']}**、城市不一致 **{p_all['city_mismatch']}**（均为 0）。
- **严格按 A3 判据直接核对非代表对**（含双方 `blen>=50`、非热 `nb`/`th` 相同、同城市、同日 0 容差、无工单/链接冲突）：不满足者为 **{p_all['fail_strict_A3_pair']:,} 行（占 {100.0*p_all['fail_strict_A3_pair']/ps['nonrep_total']:.4f}%）**。这 {p_all['fail_strict_A3_pair']:,} 行全部来自 `rule_code` 为 `A1`（14,541 行）或 `A2`（248 行）的簇，唯一不满足的 A3 条件是 **`blen<50`（正文不足 50 字）**——它们本来就不是靠 A3 排除的，而是靠工单号或链接规则排除的。
- **按各自规则族做规则适配的成对复核（V2.1 问责核心指标）**：满足 A1 成对判据 {p_all['pass_A1_pair']:,} 行、满足 A2 {p_all['pass_A2_pair']:,} 行、满足 A3 {p_all['pass_A3_pair']:,} 行；**至少满足 A1/A2/A3 中一条直接成对证据的行数 = {p_all['pass_any_direct_A1_A2_A3']:,}（100%），三条都不满足的 = {p_all['fail_all_direct_A1_A2_A3']} 行**。换成 V2.1 最佳信息代表后，非代表对至少满足一条直接规则的比例仍为 **{ps['nonrep_vs_best_info_rep_all_nonrep']['pass_any_direct_A1_A2_A3']:,} / {ps['nonrep_total']:,}（100%）**。
- `rule_code` 为 `A2+A3` 的非代表行中有 2 行不满足严格 A2 成对条件，仅因为其自身 `lk` 为空（它们通过 A3 同正文标题日期进入簇），其 A3 成对判据 100% 通过。
- **同文件代表配对现象**：{p_all['same_source_file_pair']:,} 行非代表记录与 V2 代表来自同一 `fid`（其中纯 A3 簇 15,750 行；对 V2.1 最佳信息代表为 {ps['nonrep_vs_best_info_rep_all_nonrep']['same_source_file_pair']:,} 行）。原因是 A3 要求的是**整组 ≥2 个源文件**，不是每对成员都必须异文件；当一组内有同一文件的重复记录时，V2/V2.1 选代表都可能选中同文件的另一条。A3 规则代码未要求成对 `fid` 不同，因此不计入 A3 成对失败，但在此处如实披露。
- **A3 固定种子 30,000 抽样复核**（从 `rule_code=='A3'` 的 1,883,292 个非代表行中，`np.random.default_rng(20261226)` 无放回抽 30,000 行）：严格 A3 成对失败 **0 行**，日期/正文/标题/工单号/链接/城市不一致均为 **0**（同 `fid` 配对 {ps['a3_sample_30000_seed20261226_rule_code_eq_A3']['against_v2_rep']['same_source_file_pair']:,} 行，同上属组级跨文件语义）。抽中行在 `edge_verification_nonrep.parquet` 的 `in_a3_sample_30000=True` 可直接定位。

### 3.4 A3 模板与热哈希治理、链接规范化敏感性

- 全局热哈希 `hot_th`（>2000 行）{hot_a['hot_th_distinct_hashes']} 个、`hot_nb`（`blen>=50` 下 >500 行）{hot_a['hot_nb_distinct_hashes']} 个；携带热正文/热标题哈希的总行数 **{hot_a['rows_with_hot_th_or_nb']:,}** 行。其中被 V2 作为 `DEDUP_NONREP` 排除的只有 **{hot_a['hot_row_breakdown_by_v2_status'].get('DEDUP_NONREP', {}).get('nonrep_excluded', 0)} 行**，且全部属于 **A1 工单号规则簇**（A1 不依赖模板正文唯一性，而靠官方工单号+日期+城市），A3 规则排除的非代表行中热模板命中为 **0 行**。
- `U_TEMPLATE_BODY_OR_TITLE_SAME_DATE` 共 {hot_a['uncertain_atom_U_TEMPLATE_BODY_OR_TITLE_SAME_DATE_occurrences']:,} 次、`U_INTRAFILE_SAME_NBT_NO_ID`（单文件同正文同题同日无跨文件证据）{hot_a['uncertain_atom_U_INTRAFILE_SAME_NBT_NO_ID_occurrences']:,} 次，相关不确定行在 V2 中 **100% 保留未删**。
- 链接敏感性：非空规范化 `lk` 共 {ps['link_canonicalization_sensitivity_global']['non_empty_lk_rows']:,} 行、{ps['link_canonicalization_sensitivity_global']['distinct_non_empty_lk']:,} 个不同 URL；若粗暴只保留 `host+path`（去掉全部 query）只剩 **{ps['link_canonicalization_sensitivity_global']['distinct_path_only_values']:,}** 个值，有 **{ps['link_canonicalization_sensitivity_global']['path_only_groups_with_multiple_distinct_lk']:,}** 个 path 下挂了多个不同详情 `lk`（典型如 `index.html?docnum=20260408013`）。说明 **d02/d01 只去追踪参数而保留识别参数的 `lk` 是必要的**，不能改用纯 path 去重（本数据中 V2 非代表对的完整 `lk` 冲突和纯 path 冲突均为 0）。

## 4. V2.1 保守证据门控规则（不跨 V2 边界新建合并）

### 4.1 代表完整度打分（精确公式与向量化实现一致）

在 `HIGH_CONF_CLEAN` 非单例 V2 簇内，选择最大化下列字典序元组的成员作为 `v2_1_is_rep=1`：

```
S(r) = ( int(rlen >= 10),                 # 非空回复（>=10字符）
         int(blen >= 50),                 # 正文完整度下限
         min(int(blen), 2000),            # 正文长度（2000封顶，避免超长异常文本无限加分）
         int(has_dept or title_len >= 4), # 有部门或有效标题
         -int(year < 0),                  # 有效统计年份优先（year==-1 为无效/未来日期）
         -int(rid_idx) )                  # 完全并列时取最小 rid_idx（确定性）
```

代码用 `np.lexsort((rid_idx, year_inv_flag, -s4, -s3, -s2, -s1, cluster_id))` 取每簇首行，并用 Python 原生 `max(key=S)` 在 2,000 个随机干净簇上做了逐簇一致性断言（通过）。与 V2 原代表打分差异：V2 用 `rlen>0`（1–9字短回复也算）、`pd非空`、`dup_ing=0` 优先、`lk/pm非空`、`-blen`（正文越长越好、不设2000封顶），不看 `blen>=50`、`title_len`、`has_dept`、`year有效`。

### 4.2 矛盾/未验证排除判据（经分布标定，不把正常跨文件复制误判为矛盾）

对干净的 V2 非单例簇（V2 无不确定保护、`cluster_size>1`）检测以下硬矛盾证据，任一命中即判 `CONTRADICTION_SUSPECT`：

| 代码 | 判据 | 标定实测命中簇数（干净非单例簇中） |
| --- | --- | ---: |
| C1 | ≥2 个不同合理非平凡 `pmid` | {v21st['contradiction_rule_cluster_counts_among_clean_ns']['C1_MULTI_PLAUS_PMID']} |
| C2 | ≥2 个不同有效统计 `year` | {v21st['contradiction_rule_cluster_counts_among_clean_ns']['C2_MULTI_EFF_YEAR']} |
| C3 | ≥2 个不同 `city_id` | {v21st['contradiction_rule_cluster_counts_among_clean_ns']['C3_MULTI_CITY']} |
| C4 | 簇内日期跨度 >3 天且并非全员共享同一个非空合理 `pmid` | {v21st['contradiction_rule_cluster_counts_among_clean_ns']['C4_SPAN_GT3D_WITHOUT_SHARED_PMID']} |
| C5 | master 规范化标题哈希 `norm_title_h64` 在簇内不唯一（`distinct>1`） | {v21st['contradiction_rule_cluster_counts_among_clean_ns']['C5_MULTI_MASTER_NORM_TITLE_HASH']} |
| C6 | 簇内正文哈希 `nb` 或 `bh40` 不唯一 | {v21st['contradiction_rule_cluster_counts_among_clean_ns']['C6_BODY_HASH_DIFF_IN_CLUSTER']} |

- 阈值标定说明：C1–C4、C6 命中 0，源于 V2 的不确定保护已提前拦截冲突组，因此**不为制造恢复量而虚构矛盾**。C5 命中 **{v21st['suspect_cluster_count']} 簇 / {v21st['suspect_cluster_rows']} 行**：逐簇查看结构后发现这些簇正文 `blen`、`nb`、`bh40`、`pd`、城市完全一致，但原始 `title_len` 参差不齐（如 2、5、11、8 字等），仅标点/装饰符号被 d01 `WS_RE` 清洗掉后 `th` 相同，而 master `norm_title_h64` 仍不同。由于无法仅凭哈希证明原始标题字面完全等价，保守判为 `CONTRADICTION_SUSPECT` 全部保留。
- 其余干净非单例簇（**{v21st['high_conf_clean_nonsingleton_clusters']:,} 簇 / {v21st['high_conf_clean_nonsingleton_rows']:,} 行**）为 `HIGH_CONF_CLEAN`：每簇恰 1 个 `v2_1_is_rep=1`（最佳信息代表），其余成员为 `RETAINED_AS_NONREP` 并指向该代表；实测这些非代表行 **100% 满足相对其 V2.1 新代表的直接 A1/A2/A3 成对证据**（硬断言强制校验）。
- 未跨越任何 V2 `cluster_id` 边界合并：每个 `v2_1_unit_id` 的所有成员都来自同一个 `v2_cluster_id`。

### 4.3 `v2_1_unit_id` 与 `v2_1_action` 编码

`v2_1_unit_id`（int64）：
- `HIGH_CONF_CLEAN` 非单例簇：`unit_id = v2_cluster_id`（范围 `1..{ctx['K']:,}`）；
- 其余所有单成员有效单元（`KEPT_V2_SINGLE`、`UNCERTAIN_PROTECTED_V2`、`V21_RESTORED_CONTRADICTION_KEEP_ALL`）：`unit_id = {ctx['K'] + 1} + rid_idx`（范围大于 `{ctx['K']:,}`，与干净簇区间严格不交且确定性唯一）。

| `v2_1_action` | 行数 | 含义 |
| --- | ---: | --- |
"""
    for k, v in sorted(v21st["v2_1_action_counts"].items()):
        meaning = {
            "CHOSEN_BEST_REP": "HIGH_CONF_CLEAN 非单例簇中按完整度选出的代表（含与 V2 原代表相同和切换两种情况，见 `v2_1_reason`）",
            "RETAINED_AS_NONREP": "HIGH_CONF_CLEAN 簇中除新代表外的非代表行，均有经成对验证的 `rep_rid`",
            "KEPT_V2_SINGLE": "V2 原本就唯一的单例簇且无不确定标记，保持 1 行 1 单元",
            "V21_RESTORED_CONTRADICTION_KEEP_ALL": "V2.1 判为 CONTRADICTION_SUSPECT 的簇，不强制坍缩，全员保留为独立单例单元（含原 V2 代表与非代表）",
            "UNCERTAIN_PROTECTED_V2": "V2 已有的 54,823 行不确定保护记录（4,678 行保护簇成员 + 50,145 行带 ucode 的单例），全部保持 `is_rep=1` 单例单元",
        }.get(k, "")
        txt += f"| `{k}` | {v:,} | {meaning} |\n"

    txt += f"""
### 4.4 V2 vs V2.1 代表数量对照（`year` 为 master 有效统计年份）

| 口径 | V2 `is_rep` | V2.1 `v2_1_is_rep` | 差值 (V2.1 - V2) |
| --- | ---: | ---: | ---: |
| 全期总代表数 | {rc['V2']['total']:,} | {rc['V2_1']['total']:,} | {rc['delta_V21_minus_V2']['total']:+,} |
| `year==2026` 代表数 | {rc['V2']['year_2026']:,} | {rc['V2_1']['year_2026']:,} | {rc['delta_V21_minus_V2']['year_2026']:+,} |
| `in_289 & elig & year==2026` 代表数 | {rc['V2']['in_289_elig_2026']:,} | {rc['V2_1']['in_289_elig_2026']:,} | {rc['delta_V21_minus_V2']['in_289_elig_2026']:+,} |

V2 三个基线数（2,667,222 / 133,253 / 129,223）经独立重算 **100% 核实一致**。

- 代表切换与信息增益：在 {v21st['rep_switch_and_completeness']['high_conf_clean_nonsingleton_clusters_examined']:,} 个 `HIGH_CONF_CLEAN` 非单例簇中，V2.1 代表 `rid` 与 V2 原代表不同的簇有 **{v21st['rep_switch_and_completeness']['clusters_where_chosen_rep_rid_differs_from_v2_rep']:,} 个**（{v21st['rep_switch_and_completeness']['clusters_where_v2_rep_unchanged']:,} 簇保持不变）。被恢复的 `CONTRADICTION_SUSPECT` 簇中，原 V2 代表仍保留在代表集合里。
- 代表回复完整度：代表行中 `rlen>=10` 的行数从 **{v21st['rep_switch_and_completeness']['v2_rep_rlen_ge10_count']:,}** 变为 **{v21st['rep_switch_and_completeness']['v21_rep_rlen_ge10_count']:,}**（净变化 **{v21st['rep_switch_and_completeness']['net_change_rep_rlen_ge10']:+,}** 行）；`has_reply_body=True` 的代表行净变化 **{v21st['rep_switch_and_completeness']['net_change_rep_has_reply_body']:+,}** 行。单代表干净簇中，代表由无 `rlen>=10` 回复变为有 `rlen>=10` 回复的簇有 **{v21st['rep_switch_and_completeness']['clean_clusters_gained_rlen_ge10_in_single_rep']} 个**，反向失去的簇 **{v21st['rep_switch_and_completeness']['clean_clusters_lost_rlen_ge10_in_single_rep']} 个**。净回复行增长同时来自代表切换和 {v21st['suspect_clusters_nonrep_restored_to_rep']} 行矛盾簇恢复（含部分自带回复的行）。
- **重要口径提示（`289 elig 2026` 为何减少 {abs(rc['delta_V21_minus_V2']['in_289_elig_2026'])} 行）**：簇内 `in_289` 从不变化（混合簇数 = {v21st['elig_289_2026_delta_explanation_metrics']['clean_nonsingleton_clusters_with_mixed_in_289']}），但 **`elig` 在 {v21st['elig_289_2026_delta_explanation_metrics']['clean_nonsingleton_clusters_with_mixed_elig']:,} 个干净簇内并不一致**。由于规定的完整度元组不含 `elig` 键，代表切换后有 **{v21st['elig_289_2026_delta_explanation_metrics']['units_losing_289_elig_2026_rep_under_v21']}** 个 `year==2026` 单元的新代表变成 `elig=False`（而 V2 原代表是 `elig=True`），净减少 469 个满足 `in_289 & elig & year==2026` 的代表（-0.36%）。这是按指定完整度公式选代表与下游“按代表过滤 `elig`”口径交互的真实结果，特此透明披露；若后续决定优先保留合格样本，可在候选评审中把 `int(elig)` 作为元组首键（属备选变更，不混入本次默认交付）。

## 5. 分层组级结构审计（`method = rule_based_structural_audit`）

**方法声明**：以下全部为固定种子的**确定性规则结构评分卡**，**不是 AI/大模型审核，也不是人工审核**。

- 目标 7 城：杭州、青岛、三亚、上饶、潮州、阿拉善盟、新余；对照 3 城：**成都市、南宁市、石家庄市**。对照选择理由：{ctx['stratified_audit']['control_city_rationale']}
- 抽样：按城市非单例 V2 簇（`cluster_size>1`）分 `2`、`3_5`、`6_20`、`>20` 四档。若该城非单例簇总数 ≤120 全部入样；否则每非空档保底 `min(pop,10)`（至少 1），剩余配额按剩余总体比例用最大余数法分配（不超过档内总体），再用 `np.random.default_rng(20261226)` 在每城按固定档位顺序无放回抽取。每簇记录 `stratum_population_clusters` 与 `sample_weight`。
- 结构标签规则（精确条件同时写入 `v2_1_summary_and_audit.json`）：
  - `STRUCTURE_CONTRADICTED`：≥2 合理工单号、跨有效年、跨城、跨度>3天且无共享工单号、master 标题哈希一致份额<1、正文哈希不一致，或 V2 全保留保护簇含硬元数据冲突 ucode。
  - `STRUCTURE_TEMPLATE_RISK_MEDIUM`：未达矛盾，但无合理工单号（纯文本证据）且存在组内同源文件多条记录（`fid_count < cluster_size`）、或带模板/单文件不确定码、或命中全局热哈希。
  - `STRUCTURE_STRONG`：其余（单一合理工单号一致，或每源文件一条、非热哈希的跨文件同正文同标题同日副本）。

| 城市（角色） | 非单例 V2 簇总体数 | 抽样簇数 | `STRUCTURE_STRONG` | `STRUCTURE_TEMPLATE_RISK_MEDIUM` | `STRUCTURE_CONTRADICTED` |
| --- | ---: | ---: | ---: | ---: | ---: |
{city_table}

- 部分目标城市非单例簇极少或为 0 的结构原因：杭州、青岛几乎无工单号和链接字段，跨文件 A3 复制极多（分别有 251,969 与 278,100 个非单例簇，主体在 `3_5` 档）；上饶仅 412 行、44 个 `size=2` 非单例簇（44 个全部入样）；三亚（63,706 行全有 `pmid`，但同 `pmid+pd+city` 下无干净 A1 合并组）、潮州（115 行、1 个源文件、全有 `pmid`）、阿拉善盟（25,065 行、1 个源文件、全有 `pmid`）、新余（14,550 行、1 个源文件、全有 `pmid` 和 `lk`）的非单例 V2 簇数为 **0**——不是漏抽，而是 V2 规则下本来没有非单例合并簇（其少量重复风险行以单例 `UNIQUE_UNGROUPED` + `uncertain_codes` 形式 100% 保留）。抽样上限 120 且目标城无合格簇时如实报告 0。

## 6. 输出文件说明

1. `v2_1_representation_mapping.parquet`（{EXPECTED_N:,} 行）：`rid_idx`、`message_id`、`v2_cluster_id`、`v2_1_unit_id`、`v2_is_rep`（原 V2 未改）、`v2_1_is_rep`、`v2_1_action`、`v2_1_reason`、`v2_1_cluster_class`、`v2_rule_code`、`cluster_size`、`v2_1_unit_size`。低基数字符串全部 dictionary 编码。
2. `v2_1_representatives.parquet`（{rc['V2_1']['total']:,} 行，即 `v2_1_is_rep==1`）：除映射主键外，直接附带下游口径管道可用的 master 溯源字段（`post_date, year, month, ym_str, city_id, city_name, province, elig, in_289, l1, l2, ctype, fid, source_file_id, source_file_path, body_len, reply_len, title_len, orig_link, has_reply_body, has_dept, platform_key`）。
3. `v2_1_nonrep_to_rep_mapping.parquet`（{EXPECTED_N:,} 行）：覆盖全部行并附 `v2_1_is_rep`，`rep_rid` 恒等于该 `v2_1_unit_id` 唯一 `v2_1_is_rep=1` 行的 `rid_idx`（单例保留单元满足 `rep_rid == rid_idx`；只需非代表映射时过滤 `v2_1_is_rep==False` 即 {v21st['v2_1_action_counts'].get('RETAINED_AS_NONREP', 0):,} 行）。
4. `edge_verification_nonrep.parquet`（1,915,326 行）：全部 V2 非代表行相对 V2 指定代表的成对核验标志位、`date_diff_days` 及 30,000 A3 抽样标记。
5. `v2_1_nonrep_pair_check_summary.json`、`v2_1_summary_and_audit.json`、`manifest_dedupe_v2_1.json`（输入与脚本 SHA256、参数版本、UTC 时间、复现命令、硬断言结果、输出文件 SHA256）。
6. `v2_1_stratified_cluster_audit_sample.parquet` / `.csv` 与 `v2_1_stratified_audit_summary_by_city_stratum.csv`：结构审计样本与分城市×规模档汇总。

## 7. 硬断言结果

全部 {len(s['hard_assertions'])} 项硬断言 **100% 通过**，包括：总行数守恒（4,582,548）、每个不同 `v2_1_unit_id` 恰好 1 个 `v2_1_is_rep=1`、`sum(v2_1_is_rep) == count(distinct v2_1_unit_id)`（{rc['V2_1']['total']:,}）、`v2_is_rep` 与原 V2 完全一致、不跨 V2 `cluster_id` 合并、`v2_1_unit_size` 与单元成员数一致、54,823 行不确定数据全部 `v2_1_is_rep=1` 且为单例单元、矛盾簇全保留、每个被排除的 V2.1 非代表对 assigned `rep_rid` 均有直接 A1/A2/A3 成对证据、读回 Parquet 文件复验通过、全部输入文件 SHA256 前后不变。

## 8. 复现与回滚

### 8.1 复现命令（AutoDL）

脚本位置：AutoDL `/root/autodl-tmp/p10_offline_work/scripts/d10_deep_verify_dedupe_v2.py`（本地归档于 `02_ACTIVE/phase10_2026_research/scripts/d10_deep_verify_dedupe_v2.py`）。

```bash
# 小切片/模式烟测（秒级，验证 schema 与原子写入路径）
/root/autodl-tmp/rads/venv/bin/python -B /root/autodl-tmp/p10_offline_work/scripts/d10_deep_verify_dedupe_v2.py --smoke

# 完整离线复现（默认读 /root/autodl-tmp/p10_offline_work/input，可用 P10_INPUT_DIR / P10_OUT_DIR 覆盖）
cd /root/autodl-tmp/p10_offline_work && \\
  nice -n 15 env OMP_NUM_THREADS=4 OPENBLAS_NUM_THREADS=4 \\
  P10_INPUT_DIR=/root/autodl-tmp/p10_offline_work/input \\
  /root/autodl-tmp/rads/venv/bin/python -B scripts/d10_deep_verify_dedupe_v2.py
```

峰值 RSS 约 6–8 GB（AutoDL cgroup 限额 72 GB 以内），使用 `nice -n 15` 与 ≤4 线程，不影响线上采集进程；所有输出先写 `.tmp` 再 `os.replace` 原子替换。

### 8.2 回滚（Rollback）

- V2 原始数据集完全未被修改，回滚不需要重建或恢复任何文件：
  1. **直接回滚到 V2**：下游继续使用原 `data_ref/dedupe_v2/v2_all_records_flags.parquet`（`is_rep==True` 过滤代表，2,667,222 行；2026 为 133,253，289 合格 2026 为 129,223）和 `v2_duplicate_mapping.parquet`。
  2. **从 V2.1 映射表一键切回 V2 口径**：在 `v2_1_representation_mapping.parquet` 上直接使用 `v2_is_rep` 列过滤即可得到与 V2 `is_rep` 逐行 100% 相同的代表集（脚本已硬断言 `readback_v2_is_rep_identical_to_V2` 为真）。
- V2.1 只是“并列候选 + 证据问责层”，是否采纳须由研究口径负责人评审（特别是 8 个标题装饰差异簇恢复与 `289 elig 2026` 代表切换 -469 的口径取舍）后决定。
"""
    return txt


def finalize_outputs(IN, OUT, ctx, work_dir):
    cluster_sum = cluster_audit_metrics(ctx)
    extra = collect_extra_audit_summaries(ctx)

    # Verify V2 input files SHA256 unchanged (V2 preserved, read-only guarantee)
    sha_end = {os.path.relpath(p, IN): sha256_file(p) for p in ctx["input_paths"]}
    unchanged = (sha_end == ctx["input_sha256_start"])
    check_assert(ctx, "all_input_files_sha256_unchanged_V2_untouched", unchanged, f"files_checked={len(ctx['input_paths'])}")

    generated_utc = datetime.datetime.now(datetime.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    script_path = os.path.abspath(__file__)
    script_sha = sha256_file(script_path)
    reproduce_cmd = (
        "cd /root/autodl-tmp/p10_offline_work && nice -n 15 env OMP_NUM_THREADS=4 OPENBLAS_NUM_THREADS=4 "
        "P10_INPUT_DIR=/root/autodl-tmp/p10_offline_work/input "
        "/root/autodl-tmp/rads/venv/bin/python -B scripts/d10_deep_verify_dedupe_v2.py"
    )
    v21st = ctx["v21"]["stats"]
    invariants_block = {
        "total_rows": EXPECTED_N, "distinct_v2_1_unit_id_count": int(v21st["rep_counts"]["V2_1"]["total"]),
        "v2_1_is_rep_sum": int(ctx["v21"]["v21_is_rep"].sum()),
        "v2_is_rep_sum": int(ctx["is_rep"].sum()),
        "conservation_total_rows_ok": True, "one_rep_per_unit_ok": True, "no_cross_v2_cluster_merge_ok": True,
        "v2_columns_untouched_ok": True, "all_uncertain_54823_kept_ok": True,
    }
    manifest = {
        "parameter_version": PARAM_VERSION, "seed": SEED, "generated_utc": generated_utc,
        "script_filename": os.path.basename(script_path), "script_sha256": script_sha,
        "python_version": os.sys.version.split()[0], "numpy_version": np.__version__, "pyarrow_version": pa.__version__,
        "reproduce_command_on_autodl": reproduce_cmd,
        "input_root_dir": IN, "input_files_sha256": ctx["input_sha256_start"],
        "input_files_sha256_verified_unchanged_at_end": unchanged,
        "hard_assertions": ctx["assertions"],
    }

    summary = {
        "parameter_version": PARAM_VERSION, "generated_utc": generated_utc, "seed": SEED,
        "method_note": "Pure offline deterministic data engineering and rule-based evidence audit. No DeepSeek/model calls, no model labeling/training, no crawling, no live DB/Tencent changes.",
        "v2_1_rules_specification": {
            "no_new_cross_cluster_merges": True,
            "completeness_score_tuple_maximize_lexicographically": "(int(rlen>=10), int(blen>=50), min(blen,2000), int(has_dept or title_len>=4), -int(year<0), -int(rid_idx))",
            "contradiction_rules_clean_ns_only": {
                "C1": "n_distinct_plaus_pm >= 2 (pm_plaus = len>=5, not all zeros, not repeated-char/sequential/literal placeholder)",
                "C2": "n_distinct_eff_year (>0) >= 2 or incl -1 >= 2",
                "C3": "n_distinct_city_id >= 2",
                "C4": "date_span_days > 3 and NOT all members share identical non-empty plausible pmid",
                "C5": "n_distinct_master_norm_title_h64 >= 2 (calibrated 8 clusters: identical nb/bh40/blen/pd/city, differing raw title lengths/decoration)",
                "C6": "n_distinct nb or bh40 >= 2",
            },
            "unit_id_rule": "clean kept ns cluster -> original v2_cluster_id (1..K); all other singleton units -> (K+1)+rid_idx (disjoint integer range, deterministic)",
            "action_priority": "UNCERTAIN_PROTECTED_V2 (V2 KEEP_PROTECTED_UNCERTAIN or ucode non-empty) > V21_RESTORED_CONTRADICTION_KEEP_ALL (suspect cluster) > HIGH_CONF_CLEAN CHOSEN_BEST_REP/RETAINED_AS_NONREP > KEPT_V2_SINGLE",
        },
        "invariants": invariants_block,
        "cluster_audit": cluster_sum,
        **extra,
        "pairwise_vs_v2_rep_all_nonrep": ctx["pair_summary"]["nonrep_vs_v2_rep_all_nonrep"],
        "pairwise_vs_best_info_rep_all_nonrep": ctx["pair_summary"]["nonrep_vs_best_info_rep_all_nonrep"],
        "a3_sample_30000_seed20261226": ctx["pair_summary"]["a3_sample_30000_seed20261226_rule_code_eq_A3"],
        "pairwise_summary_file": "v2_1_nonrep_pair_check_summary.json",
        "edge_verification_parquet": "edge_verification_nonrep.parquet",
        "v2_1_results": v21st,
        "stratified_audit": ctx["stratified_audit"],
        "hard_assertions": ctx["assertions"],
        "manifest_summary": {k: v for k, v in manifest.items() if k != "hard_assertions"},
    }
    atomic_json(summary, os.path.join(OUT, "v2_1_summary_and_audit.json"))
    atomic_text(render_readme_md(ctx, summary), os.path.join(OUT, "README_V2.1候选说明.md"))

    # Output SHA256 manifest for all deliverables except manifest file itself (avoid self-hash cycle)
    out_sha = {}
    for fn in sorted(os.listdir(OUT)):
        fp = os.path.join(OUT, fn)
        if os.path.isfile(fp) and fn not in ("manifest_dedupe_v2_1.json",) and not fn.endswith((".tmp", ".part")):
            # exclude exploratory calibration scratch files if present in OUT from earlier runs
            if fn.startswith(("stage1_", "recalib_", "calibration_", "score_variant", "city_profiles_")):
                continue
            out_sha[fn] = {"sha256": sha256_file(fp), "bytes": os.path.getsize(fp)}
    manifest["output_files_sha256"] = out_sha
    atomic_json(manifest, os.path.join(OUT, "manifest_dedupe_v2_1.json"))
    log(f"D10_ALL_DONE elapsed_min={(time.time()-T0)/60.0:.2f} outputs={sorted(out_sha.keys())}")


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--input-dir", default=os.environ.get("P10_INPUT_DIR", "/root/autodl-tmp/p10_offline_work/input"))
    ap.add_argument("--work-dir", default=os.environ.get("P10_WORK_DIR", "/root/autodl-tmp/p10_offline_work"))
    ap.add_argument("--out-dir", default=os.environ.get("P10_OUT_DIR", ""))
    ap.add_argument("--smoke", action="store_true")
    args = ap.parse_args()
    IN = args.input_dir
    OUT = args.out_dir if args.out_dir else os.path.join(args.work_dir, "out_dedupe_v2_1")
    os.makedirs(OUT, exist_ok=True)
    os.makedirs(os.path.join(args.work_dir, "logs"), exist_ok=True)
    if args.smoke:
        smoke_test(args.work_dir)
        return
    ctx = {"assertions": {}}
    load_and_verify_inputs(IN, OUT, ctx)
    cluster_audit_metrics(ctx)
    run_pairwise_audit(IN, OUT, ctx)
    build_v2_1(OUT, ctx)
    run_stratified_audit(OUT, ctx)
    finalize_outputs(IN, OUT, ctx, args.work_dir)


if __name__ == "__main__":
    main()
