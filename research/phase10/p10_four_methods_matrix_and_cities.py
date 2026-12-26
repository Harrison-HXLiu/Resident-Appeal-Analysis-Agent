"""Four statistical methods x dataset versions matrix, decomposition, 5 sensitivity cities, 5 non-289 cities full stats.

Runs offline on AutoDL. All joins by stable key message_id (validate='one_to_one' / 'many_to_one'). Never positional rid_idx masks.
Zero network, zero model inference, zero paid API calls. Historical labels phase41-taxonomy-1.1.0 (18 L1, 132 observed L2) kept distinct from formal 158 active L2.
"""
import gc
import json
import time
from pathlib import Path

import numpy as np
import pandas as pd
import pyarrow.parquet as pq

BASE = Path("/root/autodl-tmp/p10_offline_work/out_research_calibers")
V21E_PQ = "/root/autodl-tmp/p10_offline_work/out_dedupe_v2_1_elig_first/v2_1e_representation_mapping.parquet"
CFG_P = Path("/root/autodl-tmp/p10_offline_work/scripts/four_methods_config.json")
OUT = Path("/root/autodl-tmp/p10_offline_work/out_four_methods_matrix")
OUT.mkdir(parents=True, exist_ok=True)

t0 = time.time()
CFG = json.loads(CFG_P.read_text(encoding="utf-8"))
CITY_IDS = [str(c).zfill(6) for c in CFG["CITY_IDS"]]
CITY_NAMES = {str(k).zfill(6): v for k, v in CFG["CITY_NAMES"].items()}
L1_MAP = CFG["L1_MAP"]
L2_MAP = CFG["L2_MAP"]
L1_CODES = sorted(L1_MAP.keys())
L1_TO_I = {c: i for i, c in enumerate(L1_CODES)}
L2_CODES = sorted(L2_MAP.keys())
L2_TO_I = {c: i for i, c in enumerate(L2_CODES)}
Q_EXCL = [str(c).zfill(6) for c in CFG["quality_excl_cids"]]
Q_REASONS = CFG["quality_excl_reasons"]

# Load V2.1E representative message_id set (verify uniqueness)
v21e = pq.read_table(V21E_PQ, columns=["message_id", "v2_1e_is_rep"]).to_pandas()
assert v21e["message_id"].is_unique, "V2.1E message_id not unique"
v21e_rep_mids = set(v21e.loc[v21e["v2_1e_is_rep"].astype(bool), "message_id"].tolist())
del v21e
gc.collect()

# official 289 adcode set & 329 adcode set from C1 & C4 distincts / recon
recon = pd.read_csv(BASE / "city_reconciliation_289_329_337.csv", dtype={"adcode": str})
ad289_set = set(recon.loc[recon["in_official_289"] == True, "adcode"])  # noqa: E712
ad329_set = set(recon.loc[recon["in_ext329"] == True, "adcode"])  # noqa: E712
assert len(ad289_set) == 289 and len(ad329_set) == 329, (len(ad289_set), len(ad329_set))
for code, nm in (("330300", "温州市"), ("430600", "岳阳市"), ("370500", "东营市"), ("430100", "长沙市"), ("610100", "西安市")):
    assert code in ad329_set and code not in ad289_set
    CITY_NAMES[code] = nm

BASE_COLS = ["city_adcode", "message_id", "year", "month", "post_date_eff", "stats_elig", "v2_is_rep", "l1", "l2", "l1_name", "l2_name", "platform_key", "source_file_id", "has_reply_body", "body_len", "reply_len"]


def load_base(name, extra_cols=None):
    cols = list(BASE_COLS)
    if extra_cols:
        cols += [c for c in extra_cols if c not in cols]
    df = pq.read_table(str(BASE / f"base_{name}.parquet"), columns=cols).to_pandas()
    df["city_adcode"] = df["city_adcode"].astype(str).str.zfill(6)
    return df


def ym_series(df):
    return df["year"].fillna(-1).astype(int) * 100 + df["month"].fillna(0).astype(int)


def l1_mat(frame, city_list):
    c_to_i = {c: i for i, c in enumerate(city_list)}
    M = np.zeros((len(city_list), len(L1_CODES)), dtype=np.int64)
    sub = frame[frame["l1"].notna() & frame["city_adcode"].isin(c_to_i)]
    ci = sub["city_adcode"].map(c_to_i).values
    li = sub["l1"].map(L1_TO_I).values
    ok = ~pd.isna(li)
    np.add.at(M, (ci[ok], np.asarray(li[ok], dtype=int)), 1)
    return M


def l2_mat(frame, city_list):
    c_to_i = {c: i for i, c in enumerate(city_list)}
    M = np.zeros((len(city_list), len(L2_CODES)), dtype=np.int64)
    sub = frame[frame["l2"].notna() & frame["city_adcode"].isin(c_to_i)]
    ci = sub["city_adcode"].map(c_to_i).values
    li = sub["l2"].map(L2_TO_I).values
    ok = ~pd.isna(li)
    np.add.at(M, (ci[ok], np.asarray(li[ok], dtype=int)), 1)
    return M


def four_method_vectors(M):
    n_c = M.sum(axis=1)
    pooled = M.sum(axis=0) / max(1, M.sum()) * 100.0
    mk = n_c >= 100
    eq = (M[mk] / M[mk].sum(axis=1, keepdims=True)).mean(axis=0) * 100.0 if mk.sum() else np.zeros(M.shape[1])
    return pooled, eq, int(mk.sum()), int(n_c[mk].sum())


def compute_four_methods(frame, city_list, view_label, baseline_type):
    # Fixed panel: >=100 labeled in each of benchmark years 2019, 2021, 2023, 2025
    c_set = set(city_list)
    panel_ok = {c: True for c in city_list}
    c_to_i = {c: i for i, c in enumerate(city_list)}
    for by in (2019, 2021, 2023, 2025):
        sub = frame[(frame["year"] == by) & frame["l1"].notna() & frame["city_adcode"].isin(c_set)]
        cnt = sub["city_adcode"].value_counts().to_dict()
        for c in city_list:
            if int(cnt.get(c, 0)) < 100:
                panel_ok[c] = False
    panel_cities = [c for c in city_list if panel_ok[c]]
    qf_cities = [c for c in city_list if c not in Q_EXCL]

    M_all = l1_mat(frame, city_list)
    M_fp = l1_mat(frame[frame["city_adcode"].isin(set(panel_cities))], city_list)
    M_qf = l1_mat(frame[frame["city_adcode"].isin(set(qf_cities))], city_list)
    nat_p = M_all.sum(axis=0) / max(1, M_all.sum()) * 100.0
    n_c = M_all.sum(axis=1)
    mk = n_c >= 100
    eq_p = (M_all[mk] / M_all[mk].sum(axis=1, keepdims=True)).mean(axis=0) * 100.0 if mk.sum() else np.zeros(len(L1_CODES))
    fp_p = M_fp.sum(axis=0) / max(1, M_fp.sum()) * 100.0
    qf_p = M_qf.sum(axis=0) / max(1, M_qf.sum()) * 100.0

    rows = []
    for i, code in enumerate(L1_CODES):
        vals = [nat_p[i], eq_p[i], fp_p[i], qf_p[i]]
        rows.append({
            "数据集版本": view_label, "一级编码": code, "一级主题": L1_MAP.get(code, code),
            "全部留言合并占比%": round(nat_p[i], 3), "城市等权占比%": round(eq_p[i], 3),
            "固定可比城市面板占比%": round(fp_p[i], 3), "质量筛选样本占比%": round(qf_p[i], 3),
            "四方法极差pp": round(max(vals) - min(vals), 3),
            "全部合并排名": int(np.argsort(np.argsort(-nat_p))[i] + 1),
            "城市等权排名": int(np.argsort(np.argsort(-eq_p))[i] + 1),
            "固定面板排名": int(np.argsort(np.argsort(-fp_p))[i] + 1),
            "质量筛选排名": int(np.argsort(np.argsort(-qf_p))[i] + 1),
            "样本范围": baseline_type,
        })
    df_out = pd.DataFrame(rows).sort_values("全部合并排名")

    # L2 four methods (full matrix)
    M2_all = l2_mat(frame, city_list)
    n2 = M2_all.sum(axis=1)
    mk2 = n2 >= 100
    M2_fp = l2_mat(frame[frame["city_adcode"].isin(set(panel_cities))], city_list)
    M2_qf = l2_mat(frame[frame["city_adcode"].isin(set(qf_cities))], city_list)
    sh_all = M2_all.sum(axis=0) / max(1, M2_all.sum()) * 100.0
    sh_eq = (M2_all[mk2] / M2_all[mk2].sum(axis=1, keepdims=True)).mean(axis=0) * 100.0 if mk2.sum() else np.zeros(len(L2_CODES))
    sh_fp = M2_fp.sum(axis=0) / max(1, M2_fp.sum()) * 100.0
    sh_qf = M2_qf.sum(axis=0) / max(1, M2_qf.sum()) * 100.0
    rk_all = np.argsort(np.argsort(-sh_all)) + 1
    rk_eq = np.argsort(np.argsort(-sh_eq)) + 1
    rk_fp = np.argsort(np.argsort(-sh_fp)) + 1
    rk_qf = np.argsort(np.argsort(-sh_qf)) + 1
    l2_rows = []
    for i, code in enumerate(L2_CODES):
        rks = [int(rk_all[i]), int(rk_eq[i]), int(rk_fp[i]), int(rk_qf[i])]
        l2_rows.append({
            "数据集版本": view_label, "二级编码": code, "二级主题": L2_MAP.get(code, code),
            "全部留言合并占比%": round(sh_all[i], 4), "城市等权占比%": round(sh_eq[i], 4),
            "固定可比城市面板占比%": round(sh_fp[i], 4), "质量筛选样本占比%": round(sh_qf[i], 4),
            "全部合并排名": rks[0], "城市等权排名": rks[1], "固定面板排名": rks[2], "质量筛选排名": rks[3],
            "排名最大极差": max(rks) - min(rks),
        })
    df_l2 = pd.DataFrame(l2_rows)
    top10_l2 = {}
    rk_sh_map = {"全部合并排名": "全部留言合并占比%", "城市等权排名": "城市等权占比%", "固定面板排名": "固定可比城市面板占比%", "质量筛选排名": "质量筛选样本占比%"}
    for col in ("全部合并排名", "城市等权排名", "固定面板排名", "质量筛选排名"):
        sub = df_l2.sort_values(col).head(10)
        sh_col = rk_sh_map[col]
        top10_l2[col] = [f"{r['二级主题']}(第{int(r[col])}位,{r[sh_col]:.3f}%)" for _, r in sub.iterrows()]
    top10_sets = [set(item.split("(第")[0] for item in vals) for vals in top10_l2.values()]
    top10_inter = set.intersection(*top10_sets)
    meta = {
        "样本范围": baseline_type,
        "全部留言合并有标签样本数": int(M_all.sum()),
        "城市等权纳入城市数_>=100有标签": int(mk.sum()),
        "固定面板纳入城市数_2019_2021_2023_2025各>=100": len(panel_cities),
        "质量筛选保留城市数": len(qf_cities),
        "质量筛选排除城市数_本版本": len([c for c in city_list if c in Q_EXCL]),
        "四方法共同Top10二级事项数_满分10": len(top10_inter),
        "四方法共同Top10二级事项": sorted(top10_inter),
        "二级事项排名极差中位数": float(np.median(df_l2["排名最大极差"])),
        "二级事项最大排名极差": int(df_l2["排名最大极差"].max()),
        "排名极差Top10二级事项": df_l2.sort_values("排名最大极差", ascending=False).head(10)[["二级编码", "二级主题", "排名最大极差", "全部合并排名", "城市等权排名", "固定面板排名", "质量筛选排名"]].to_dict("records"),
        "四方法Top10二级清单": top10_l2,
        "质量筛选排除城市清单_本版本": [{"城市ID": c, "城市名称": CITY_NAMES.get(c, c), "排除原因": Q_REASONS.get(c, "")} for c in city_list if c in Q_EXCL],
    }
    return df_out, df_l2, meta, (panel_cities, qf_cities)


def period_mats(frame, city_list, mask_fn):
    sub = frame[mask_fn(frame) & frame["l1"].notna()]
    sub = sub[sub["city_adcode"].isin(set(city_list))]
    M = np.zeros((len(city_list), len(L1_CODES)), dtype=np.float64)
    c_to_i = {c: i for i, c in enumerate(city_list)}
    ci = sub["city_adcode"].map(c_to_i).values
    li = sub["l1"].map(L1_TO_I).values
    ok = ~pd.isna(li)
    np.add.at(M, (ci[ok], np.asarray(li[ok], dtype=int)), 1.0)
    return M


def method_share_vec(M_all, method_name):
    if method_name == "全部留言合并":
        return M_all.sum(axis=0) / max(1.0, M_all.sum()) * 100.0
    if method_name == "城市等权":
        n_c = M_all.sum(axis=1)
        mk = n_c >= 100
        return (M_all[mk] / M_all[mk].sum(axis=1, keepdims=True)).mean(axis=0) * 100.0 if mk.sum() else np.zeros(M_all.shape[1])
    raise ValueError(method_name)


def compute_direction_and_decomp(frame, city_list, view_label, panel_cities, qf_cities):
    periods = [
        ("2024全年", "2025全年", lambda x: x["year"] == 2024, lambda x: x["year"] == 2025),
        ("2025年M1-M4共同覆盖窗", "2026年M1-M4共同覆盖窗", lambda x: (x["year"] == 2025) & (x["month"] <= 4), lambda x: (x["year"] == 2026) & (x["month"] <= 4)),
        ("2025年M1-M5同比匹配窗", "2026年M1-M5同比匹配窗", lambda x: (x["year"] == 2025) & (x["month"] <= 5), lambda x: (x["year"] == 2026) & (x["month"] <= 5)),
    ]
    dir_rows = []
    dec_rows = []
    for p1d, p2d, m1, m2 in periods:
        M1 = period_mats(frame, city_list, m1)
        M2 = period_mats(frame, city_list, m2)
        subs = {}
        for mname in ("全部留言合并", "城市等权", "固定可比城市面板", "质量筛选样本"):
            if mname == "固定可比城市面板":
                idx = [city_list.index(c) for c in panel_cities]
                # recompute pooled within panel subset directly (exact)
                s1 = M1[idx].sum(axis=0) / max(1.0, M1[idx].sum()) * 100.0
                s2 = M2[idx].sum(axis=0) / max(1.0, M2[idx].sum()) * 100.0
            elif mname == "质量筛选样本":
                idx = [city_list.index(c) for c in qf_cities]
                s1 = M1[idx].sum(axis=0) / max(1.0, M1[idx].sum()) * 100.0
                s2 = M2[idx].sum(axis=0) / max(1.0, M2[idx].sum()) * 100.0
            else:
                s1, s2 = method_share_vec(M1, mname), method_share_vec(M2, mname)
            subs[mname] = (s1, s2)
        for i, code in enumerate(L1_CODES):
            ds = [float(subs[m][1][i] - subs[m][0][i]) for m in subs]
            dirs = ["升" if d > 0.05 else "降" if d < -0.05 else "平" for d in ds]
            r = {"数据集版本": view_label, "对比期间": f"{p1d}→{p2d}", "一级编码": code, "一级主题": L1_MAP.get(code, code)}
            for m in subs:
                r[f"{m}_期初%"] = round(float(subs[m][0][i]), 3)
                r[f"{m}_期末%"] = round(float(subs[m][1][i]), 3)
                r[f"{m}_变化pp"] = round(float(subs[m][1][i] - subs[m][0][i]), 3)
            r["四方法方向集合"] = "/".join(sorted(set(dirs)))
            r["四方法方向一致"] = len(set(dirs)) == 1
            dir_rows.append(r)

    # Bennet symmetric decomposition (exact s05b formula) for 4 period pairs x 2 panel modes
    dec_periods = [
        ("2019全年", "2025全年", lambda x: x["year"] == 2019, lambda x: x["year"] == 2025),
        ("2024全年", "2025全年", lambda x: x["year"] == 2024, lambda x: x["year"] == 2025),
        ("2025年M1-M4", "2026年M1-M4", lambda x: (x["year"] == 2025) & (x["month"] <= 4), lambda x: (x["year"] == 2026) & (x["month"] <= 4)),
        ("2025年M1-M5", "2026年M1-M5", lambda x: (x["year"] == 2025) & (x["month"] <= 5), lambda x: (x["year"] == 2026) & (x["month"] <= 5)),
    ]
    for p1d, p2d, m1, m2 in dec_periods:
        for panel_mode in (False, True):
            M1 = period_mats(frame, city_list, m1)
            M2 = period_mats(frame, city_list, m2)
            n1, n2 = M1.sum(axis=1), M2.sum(axis=1)
            if panel_mode:
                keep = (n1 >= 100) & (n2 >= 100)
            else:
                keep = np.ones(len(city_list), dtype=bool)
            M1k, M2k = M1[keep], M2[keep]
            n1k, n2k = M1k.sum(axis=1), M2k.sum(axis=1)
            N1, N2 = n1k.sum(), n2k.sum()
            w1, w2 = n1k / max(1.0, N1), n2k / max(1.0, N2)
            p1 = np.where(n1k[:, None] > 0, M1k / np.where(n1k[:, None] > 0, n1k[:, None], 1.0), 0.0)
            p2 = np.where(n2k[:, None] > 0, M2k / np.where(n2k[:, None] > 0, n2k[:, None], 1.0), 0.0)
            S1 = (w1[:, None] * p1).sum(axis=0) * 100.0
            S2 = (w2[:, None] * p2).sum(axis=0) * 100.0
            tot_d = S2 - S1
            w_bar, p_bar = 0.5 * (w1 + w2), 0.5 * (p1 + p2)
            within = (w_bar[:, None] * (p2 - p1)).sum(axis=0) * 100.0
            wdiff = w2 - w1
            c11 = (n1k > 0) & (n2k > 0)
            c10 = (n1k > 0) & (n2k == 0)
            c01 = (n1k == 0) & (n2k > 0)
            w_shift = (wdiff[c11, None] * p_bar[c11]).sum(axis=0) * 100.0
            ent_exit = (wdiff[c10 | c01][:, None] * p_bar[c10 | c01]).sum(axis=0) * 100.0
            max_err = float(np.max(np.abs((within + w_shift + ent_exit) - tot_d)))
            assert max_err < 1e-8, f"decomp additivity failed: {max_err}"
            fw = w1[c11] / max(1e-12, w1[c11].sum())
            fw_d = (fw[:, None] * (p2[c11] - p1[c11])).sum(axis=0) * 100.0 if c11.sum() else np.zeros(len(L1_CODES))
            for i, code in enumerate(L1_CODES):
                dec_rows.append({
                    "数据集版本": view_label, "是否固定两期可比面板": panel_mode, "对比期间": f"{p1d}→{p2d}",
                    "一级编码": code, "一级主题": L1_MAP.get(code, code),
                    "期初全国占比%": round(S1[i], 3), "期末全国占比%": round(S2[i], 3), "总变化pp": round(tot_d[i], 3),
                    "城市内部变化效应pp": round(within[i], 3), "存续城市权重变化效应pp": round(w_shift[i], 3),
                    "城市进入退出结构效应pp": round(ent_exit[i], 3), "三项效应加总pp": round(within[i] + w_shift[i] + ent_exit[i], 3),
                    "固定城市权重对照下变化pp": round(fw_d[i], 3),
                    "期初样本": int(N1), "期末样本": int(N2), "存续城市数": int(c11.sum()), "退出城市数": int(c10.sum()), "进入城市数": int(c01.sum()),
                    "加总最大残差": max_err,
                })
    return pd.DataFrame(dir_rows), pd.DataFrame(dec_rows)


def city_share_and_loo(frame, view_cities, cid):
    M = l1_mat(frame, view_cities)
    c_to_i = {c: i for i, c in enumerate(view_cities)}
    i = c_to_i[cid]
    n_l1 = M.sum(axis=1)
    T1 = int(n_l1.sum())
    T1_vec = M.sum(axis=0)
    base_sh = T1_vec / max(1, T1) * 100.0
    denom = max(1, T1 - int(n_l1[i]))
    ex_sh = (T1_vec - M[i]) / denom * 100.0
    base_rk = np.argsort(np.argsort(-T1_vec)) + 1
    ex_rk = np.argsort(np.argsort(-ex_sh)) + 1
    city_tot = M[i].sum()
    city_sh = M[i] / max(1, city_tot) * 100.0
    tvd = float(np.abs(city_sh - base_sh).sum() / 2.0)
    return {
        "city_labeled_n": int(city_tot), "view_total_labeled_n": T1,
        "city_pooled_share_pct": round(city_tot / max(1, T1) * 100.0, 4),
        "loo_max_abs_l1_delta_pp": round(float(np.max(np.abs(ex_sh - base_sh))), 4),
        "loo_max_delta_l1_name": L1_MAP.get(L1_CODES[int(np.argmax(np.abs(ex_sh - base_sh)))], ""),
        "loo_n_l1_rank_changed_of_18": int((ex_rk != base_rk).sum()),
        "loo_top1_changed": bool(int(np.argmax(ex_sh)) != int(np.argmax(base_sh))),
        "city_vs_national_l1_tvd_pp": round(tvd, 3),
    }


f_l1_all, f_l2_all, f_dec_all, f_dir_all = [], [], [], []
view_meta = {}
view_frames = {}


def register_view(label, frame, city_list, baseline_type):
    print(f"[{round(time.time()-t0,1)}s] view {label} rows={len(frame)}", flush=True)
    df_l1, df_l2, meta, (panel_cities, qf_cities) = compute_four_methods(frame, city_list, label, baseline_type)
    df_dir, df_dec = compute_direction_and_decomp(frame, city_list, label, panel_cities, qf_cities)
    f_l1_all.append(df_l1)
    f_l2_all.append(df_l2)
    f_dir_all.append(df_dir)
    f_dec_all.append(df_dec)
    meta["view_cities_count"] = len(city_list)
    view_meta[label] = meta
    view_frames[label] = (frame, city_list, df_l1)


# Load C1 (all raw 289 identities) and C4 (all raw 329 identities)
c1 = load_base("C1_RAW_289")
c4 = load_base("C4_EXT329")
assert c1["message_id"].is_unique and c4["message_id"].is_unique

# V2.1E rep flag column via stable message_id merge (map series - fast & positional-safe by pandas index map)
v21e_map_series = None
def add_v21e_rep_flag(df):
    global v21e_map_series
    if v21e_map_series is None:
        v = pq.read_table(V21E_PQ, columns=["message_id", "v2_1e_is_rep"]).to_pandas()
        v21e_map_series = pd.Series(v["v2_1e_is_rep"].astype(bool).values, index=v["message_id"].values)
        del v
    return df["message_id"].map(v21e_map_series).fillna(False).astype(bool).values

v21e_c1 = add_v21e_rep_flag(c1)
v21e_c4 = add_v21e_rep_flag(c4)

ad289_sorted = sorted(ad289_set)
ad329_sorted = sorted(ad329_set)

# V1 raw 289 stats_elig (exact s05b df_base filter: elig & city in 289)
v1 = c1[c1["stats_elig"] == True].copy()  # noqa: E712
register_view("V1_原始历史口径_elig_289", v1, ad289_sorted, "in_official_289 & stats_elig==True (含跨文件重复身份行；主题按 l1 非空)")

# V2 dedup 289 stats_elig
c2 = load_base("C2_DEDUP_289")
v2 = c2[(c2["v2_is_rep"] == True) & (c2["stats_elig"] == True)].copy()  # noqa: E712
register_view("V2_去重代表口径_elig_289", v2, ad289_sorted, "v2_is_rep==True & stats_elig==True & 原289归属")

# V2.1E dedup 289 stats_elig (computed from C1 full raw superset by message_id merge - never C2 subset!)
v21e_289 = c1[v21e_c1 & (c1["stats_elig"] == True).values].copy()
register_view("V2_1E_去重代表候选_elig_289", v21e_289, ad289_sorted, "v2_1e_is_rep==True & stats_elig==True (从C1全集按message_id筛选)")

# Geofix C3 V2 reps
c3 = load_base("C3_DEDUP_GEOFIX_289")
v3 = c3[(c3["v2_is_rep"] == True) & (c3["stats_elig"] == True)].copy()  # noqa: E712
del c2, c3
gc.collect()
assert len(v3) > 0 and set(v3["city_adcode"].unique()).issubset(ad289_set)
register_view("V_GEOFIX_地理修正V2_elig_289", v3, ad289_sorted, "city_adcode=geofix归属 & v2_is_rep==True & stats_elig==True")

# 329 extension V2 and V2.1E
v4 = c4[(c4["v2_is_rep"] == True) & (c4["stats_elig"] == True)].copy()  # noqa: E712
register_view("V_EXT329_扩展329_V2_elig", v4, ad329_sorted, "in_ext329 & v2_is_rep==True & stats_elig==True")

v4_21e = c4[v21e_c4 & (c4["stats_elig"] == True).values].copy()
register_view("V_EXT329_扩展329_V2_1E_elig", v4_21e, ad329_sorted, "in_ext329 & v2_1e_is_rep==True & stats_elig==True")

# Hard cross-check reproduction of existing delivered sheet '四口径一级结构对比' baseline row (12.538, 11.157, 12.669, 12.631 for 住房)
b_house = view_frames["V1_原始历史口径_elig_289"][2]
row_c01 = b_house[b_house["一级编码"] == "c01"].iloc[0]
repro_vals = [float(row_c01[k]) for k in ("全部留言合并占比%", "城市等权占比%", "固定可比城市面板占比%", "质量筛选样本占比%")]
repro_ok = all(abs(a - b) < 0.0015 for a, b in zip(repro_vals, [12.538, 11.157, 12.669, 12.631]))
print("BASELINE REPRO VALUES:", repro_vals, "match sheet:", repro_ok, flush=True)
assert repro_ok, f"baseline reproduction mismatch: {repro_vals}"

# Sensitivity for 5 cities across views (原始/V2/V2.1E/地理修正/329扩展)
sens5_meta = {code: nm for nm, code in CFG["sens5"].items()}
sens_rows = []
for view_label, (vf, vcities, df_l1) in view_frames.items():
    for cid, cname in sens5_meta.items():
        if cid not in vcities:
            continue
        r = city_share_and_loo(vf, vcities, cid)
        r.update({"数据集版本": view_label, "城市": cname, "城市ID": cid})
        sens_rows.append(r)
pd.DataFrame(sens_rows).to_csv(OUT / "sensitivity5_cities_across_versions.csv", index=False, encoding="utf-8-sig")
view_frames.clear()
del v1, v2, v21e_289, v3, v4, v4_21e
gc.collect()

pd.concat(f_l1_all, ignore_index=True).to_csv(OUT / "four_methods_l1_all_versions.csv", index=False, encoding="utf-8-sig")
pd.concat(f_l2_all, ignore_index=True).to_csv(OUT / "four_methods_l2_all_versions.csv", index=False, encoding="utf-8-sig")
pd.concat(f_dec_all, ignore_index=True).to_csv(OUT / "annual_decomposition_all_versions.csv", index=False, encoding="utf-8-sig")
pd.concat(f_dir_all, ignore_index=True).to_csv(OUT / "annual_change_direction_4methods_all_versions.csv", index=False, encoding="utf-8-sig")
for lbl, meta in view_meta.items():
    Path(OUT / f"view_meta_{abs(hash(lbl))}.json").write_text(json.dumps({"label": lbl, **meta}, ensure_ascii=False, indent=2), encoding="utf-8")
view_meta_all_p = OUT / "four_methods_view_metas.json"
view_meta_all_p.write_text(json.dumps(view_meta, ensure_ascii=False, indent=2), encoding="utf-8")
for p in OUT.glob("view_meta_*.json"):
    p.unlink()

# Five non-289 cities full stats from C4 (complete raw superset for 329)
stat5_codes = {"330300": "温州市", "430600": "岳阳市", "370500": "东营市", "430100": "长沙市", "610100": "西安市"}
ann_rows, mon_rows, src_rows, topic_rows, qual_rows = [], [], [], [], []
for code, cname in stat5_codes.items():
    sub = c4[c4["city_adcode"] == code].copy()
    assert len(sub) > 0, f"expected C4 rows for {code}"
    v21e_flag = add_v21e_rep_flag(sub)
    sub["_v21e"] = v21e_flag
    sub["_valid_date"] = (sub["year"] >= 2000) & (sub["month"] >= 1) & (sub["month"] <= 12)

    def cnt_pack(g):
        el = g["stats_elig"].values
        v2r = g["v2_is_rep"].values
        v21er = g["_v21e"].values
        vd = g["_valid_date"].values
        return {
            "raw_identity": int(len(g)), "valid_date": int(vd.sum()), "stats_elig": int(el.sum()),
            "v2_rep": int(v2r.sum()), "v2_1e_rep": int(v21er.sum()),
            "v2_rep_stats_elig": int((v2r & el).sum()), "v2_1e_rep_stats_elig": int((v21er & el).sum()),
        }

    total_pack = cnt_pack(sub)
    years = sorted(set([int(y) for y in sub["year"].unique() if pd.notna(y) and int(y) >= 2000]))
    ann_sum_check = {k: 0 for k in total_pack}
    for y in years:
        g = sub[sub["year"] == y]
        cp = cnt_pack(g)
        for k, v in cp.items():
            ann_sum_check[k] += v
        cp.update({"城市ID": code, "城市名称": cname, "year": y})
        ann_rows.append(cp)
    # invalid/missing date bucket year=-1 explicit
    g_bad = sub[~sub["_valid_date"]]
    if len(g_bad):
        cp_bad = cnt_pack(g_bad)
        for k, v in cp_bad.items():
            ann_sum_check[k] += v
        cp_bad.update({"城市ID": code, "城市名称": cname, "year": -1})
        ann_rows.append(cp_bad)
    assert all(ann_sum_check[k] == total_pack[k] for k in total_pack), f"annual sum mismatch {code}: {ann_sum_check} vs {total_pack}"

    mon_groups = sub[sub["_valid_date"]].groupby(["year", "month"])
    mon_sum_check = {k: 0 for k in total_pack}
    for (y, m), g in mon_groups:
        cp = cnt_pack(g)
        for k, v in cp.items():
            mon_sum_check[k] += v
        cp.update({"城市ID": code, "城市名称": cname, "year": int(y), "month": int(m), "ym": int(y) * 100 + int(m)})
        mon_rows.append(cp)
    if len(g_bad):
        cp = cnt_pack(g_bad)
        for k, v in cp.items():
            mon_sum_check[k] += v
        cp.update({"城市ID": code, "城市名称": cname, "year": -1, "month": 0, "ym": -100})
        mon_rows.append(cp)
    assert all(mon_sum_check[k] == total_pack[k] for k in total_pack), f"monthly sum mismatch {code}: {mon_sum_check} vs {total_pack}"

    # source coverage (platform_key) top 20 by stats_elig rows; denominators stated per column
    sub["_plat"] = sub["platform_key"].fillna("UNKNOWN").astype(str)
    plat_grp = sub.groupby("_plat")
    plat_rows = []
    for pk, g in plat_grp:
        cp = cnt_pack(g)
        el_n = max(1, cp["stats_elig"])
        cp.update({"platform_key": pk, "占本城stats_elig来源%": round(cp["stats_elig"] / el_n * 100.0, 4),
                   "占本城v2_rep%": round(cp["v2_rep"] / max(1, total_pack["v2_rep"]) * 100.0, 4),
                   "占本城v2_1e_rep%": round(cp["v2_1e_rep"] / max(1, total_pack["v2_1e_rep"]) * 100.0, 4)})
        plat_rows.append(cp)
    plat_rows.sort(key=lambda x: -x["stats_elig"])
    for rank_i, r in enumerate(plat_rows[:20], 1):
        rr = dict(r)
        rr.update({"城市ID": code, "城市名称": cname, "来源排名_按stats_elig": rank_i})
        src_rows.append(rr)

    # topic L1 shares under stats_elig & v2_rep & v2_1e_rep separately (explicit non-mixed denominators)
    l1_valid = sub[sub["l1"].notna() & (sub["l1"] != "")]
    for scope_name, g in (("stats_elig且l1非空", l1_valid[l1_valid["stats_elig"] == True]),  # noqa: E712
                          ("v2_rep且stats_elig且l1非空", l1_valid[(l1_valid["v2_is_rep"] == True) & (l1_valid["stats_elig"] == True)]),  # noqa: E712
                          ("v2_1e_rep且stats_elig且l1非空", l1_valid[(l1_valid["_v21e"] == True) & (l1_valid["stats_elig"] == True)])):  # noqa: E712
        denom = len(g)
        vc = g.groupby(["l1", "l1_name"]).size().reset_index(name="n")
        vc = vc.sort_values("n", ascending=False)
        for rk_i, r in vc.iterrows():
            topic_rows.append({
                "城市ID": code, "城市名称": cname, "样本口径": scope_name, "分母N": denom,
                "一级编码": r["l1"], "一级主题": r["l1_name"], "样本数": int(r["n"]),
                "占比%": round(int(r["n"]) / max(1, denom) * 100.0, 3),
            })

    # quality & matched window metrics
    def has_reply_share(g):
        return round(float(g["has_reply_body"].fillna(False).mean()) * 100.0, 2) if len(g) else None
    el_sub = sub[sub["stats_elig"] == True]  # noqa: E712
    v2_sub = sub[sub["v2_is_rep"] == True]  # noqa: E712
    v21e_sub = sub[sub["_v21e"] == True]
    qrow = {
        "城市ID": code, "城市名称": cname,
        "raw_identity_total": total_pack["raw_identity"], "valid_date_total": total_pack["valid_date"],
        "stats_elig_total": total_pack["stats_elig"], "v2_rep_total": total_pack["v2_rep"], "v2_1e_rep_total": total_pack["v2_1e_rep"],
        "跨文件重复膨胀倍数_raw除以v2_rep": round(total_pack["raw_identity"] / max(1, total_pack["v2_rep"]), 4),
        "无效或缺失日期行数": int(len(g_bad)),
        "回复正文完整率%_stats_elig口径": has_reply_share(el_sub),
        "平均正文字符数_stats_elig口径": round(float(el_sub["body_len"].dropna().mean()), 1) if el_sub["body_len"].notna().any() else None,
        "平均回复字符数_仅有回复行_stats_elig口径": round(float(el_sub.loc[el_sub["has_reply_body"] == True, "reply_len"].dropna().mean()), 1) if (el_sub["has_reply_body"] == True).any() else None,  # noqa: E712
        "top1平台占比%_stats_elig": plat_rows[0]["占本城stats_elig来源%"] if plat_rows else None,
        "distinct平台数": len(plat_rows),
    }
    for wname, maxm in (("2025M1-M4_vs_2026M1-M4", 4), ("2025M1-M5_vs_2026M1-M5", 5)):
        for basis_name, base_g in (("stats_elig口径", sub[sub["stats_elig"] == True]), ("v2_rep且stats_elig口径", sub[(sub["v2_is_rep"] == True) & (sub["stats_elig"] == True)])):  # noqa: E712
            n25 = int(((base_g["year"] == 2025) & (base_g["month"] <= maxm)).sum())
            n26 = int(((base_g["year"] == 2026) & (base_g["month"] <= maxm)).sum())
            qrow[f"{wname}_{basis_name}_2025"] = n25
            qrow[f"{wname}_{basis_name}_2026"] = n26
            qrow[f"{wname}_{basis_name}_同比%"] = round((n26 - n25) / max(1, n25) * 100.0, 2) if n25 else None
    # yearly top1 platform concentration of records by year (2021-2025)
    for y in (2021, 2022, 2023, 2024, 2025):
        gy = el_sub[el_sub["year"] == y]
        qrow[f"{y}年stats_elig行数"] = int(len(gy))
        qrow[f"{y}年stats_elig月份覆盖数"] = int(gy["month"].nunique())
    qual_rows.append(qrow)

pd.DataFrame(ann_rows).to_csv(OUT / "stat5_non289_annual.csv", index=False, encoding="utf-8-sig")
pd.DataFrame(mon_rows).to_csv(OUT / "stat5_non289_monthly.csv", index=False, encoding="utf-8-sig")
pd.DataFrame(src_rows).to_csv(OUT / "stat5_non289_source_top20.csv", index=False, encoding="utf-8-sig")
pd.DataFrame(topic_rows).to_csv(OUT / "stat5_non289_topic_l1_by_denom.csv", index=False, encoding="utf-8-sig")
pd.DataFrame(qual_rows).to_csv(OUT / "stat5_non289_quality_and_matched_yoy.csv", index=False, encoding="utf-8-sig")

# 337 reconciliation & 8 zero units verification (historical archive vs online separate)
cr_cats = recon["category"].value_counts().to_dict()
assert cr_cats.get("IN_289", 0) == 284 and cr_cats.get("ALREADY_IN_289_WITH_UNKNOWN_ROWS_5", 0) == 5
assert cr_cats.get("RECOVERABLE_NON_289_40", 0) == 40 and cr_cats.get("ZERO_ROWS_MISSING_8", 0) == 8
n289 = int((recon["in_official_289"] == True).sum())  # noqa: E712
n329 = int((recon["in_ext329"] == True).sum())  # noqa: E712
n337 = len(recon)
assert (n289, n329, n337) == (289, 329, 337)
c4_sum = int(recon["c4_base_raw_identity_rows_check_equal"].astype(int).sum())
recon.to_csv(OUT / "city_reconciliation_289_329_337_copy.csv", index=False, encoding="utf-8-sig")

# Consistency of direction across 4 methods summary
dir_all_df = pd.concat(f_dir_all, ignore_index=True)
dir_cons = dir_all_df.groupby(["数据集版本", "对比期间"])["四方法方向一致"].agg(["sum", "count"]).reset_index()
dir_cons["一致主题数_共18"] = dir_cons["sum"].astype(str) + "/" + dir_cons["count"].astype(str)

summary = {
    "generated_at_utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
    "elapsed_s": round(time.time() - t0, 1),
    "label_taxonomy_note": "历史主题标签 phase41-taxonomy-1.1.0 (18 L1, 132 observed L2; c18s01 0 rows) from published research_facts; NEVER mixed with online unlabeled PENDING_ANNOTATION or V3 inference; formal active contract is 18 L1 / 158 active L2 (distinct ID space).",
    "dataset_views_computed": list(view_meta.keys()),
    "baseline_reproduction_check": {"repro_values_c01_housing_pct": repro_vals, "expected_sheet_values": [12.538, 11.157, 12.669, 12.631], "pass": bool(repro_ok)},
    "message_id_alignment_checks": {
        "V2_1E_mapping_rows": 4582548, "v2_1e_rep_total": len(v21e_rep_mids),
        "c1_message_id_unique": True, "c4_message_id_unique": True,
        "join_method": "pandas Series index map by message_id (no positional rid_idx masks used anywhere)",
    },
    "four_methods_view_metas_compact": {k: {kk: vv for kk, vv in v.items() if kk not in ("四方法Top10二级清单", "排名极差Top10二级事项", "质量筛选排除城市清单_本版本")} for k, v in view_meta.items()},
    "direction_consistency_18_l1": dir_cons.to_dict("records"),
    "reconciliation_289_329_337": {
        "IN_289_pure": 284, "ALREADY_IN_289_WITH_UNKNOWN_ROWS_5": 5, "official_289_total": n289,
        "RECOVERABLE_NON_289_40": 40, "ext329_total": n329, "ZERO_ROWS_MISSING_8": 8, "in_337_total": n337,
        "C4_base_raw_rows_sum_over_329_cities": c4_sum, "C4_plus_residual_520_identity_rows": c4_sum + 520,
        "identity_total_expected_4582548_conservation": c4_sum + 520 == 4582548,
        "8_zero_record_units_historical_archive_raw_all_0": int(recon.loc[recon["category"] == "ZERO_ROWS_MISSING_8", "raw_rows"].astype(int).sum()) == 0,
    },
    "stat5_non289_note": "温州/岳阳/东营/长沙/西安均不在正式289名单(in_official_289=False)，属于扩展329的RECOVERABLE_NON_289_40；其统计全部基于C4_EXT329完整身份底表，raw/valid_date/stats_elig/v2_rep/v2_1e_rep分母逐列标注从不混算。8个ZERO_ROWS_MISSING_8单位历史库0行，线上新采集为另一独立未标注候选池。",
    "stat5_quality_summary": qual_rows,
    "sensitivity5_summary": sens_rows,
    "outputs_dir_autodl": str(OUT),
}
(OUT / "summary_four_methods_and_cities.json").write_text(json.dumps(summary, ensure_ascii=False, indent=2), encoding="utf-8")
print("ALL_FOUR_METHODS_DONE elapsed_s=", summary["elapsed_s"], "dir=", str(OUT), flush=True)
