#!/usr/bin/env python3
"""Phase 8.1 empirical studies 1 & 2 on the full 100K real sample (80K city-stratified + 20K supplement).
The two sampling strata are reported SEPARATELY; a combined view is descriptive only and never presented
as national proportions. Constrained-decoder coverage is a partial signal (closed set forces a legal L2).
"""
from __future__ import annotations

import argparse
import collections
import json
import math
from pathlib import Path

import numpy as np
import pandas as pd

ACTIVE81 = Path(__file__).resolve().parents[3]


def jclean(o):
    if isinstance(o, dict):
        return {str(k): jclean(v) for k, v in o.items()}
    if isinstance(o, (list, tuple)):
        return [jclean(v) for v in o]
    if isinstance(o, (np.integer,)):
        return int(o)
    if isinstance(o, (np.floating,)):
        return float(o)
    if isinstance(o, (np.bool_,)):
        return bool(o)
    return o


def entropy_bits(counts):
    tot = sum(counts)
    if tot <= 0:
        return 0.0
    return float(-sum((c / tot) * math.log2(c / tot) for c in counts if c > 0))


def run_analysis(df, tag, label, strata_note, tax, out, low_conf_threshold):
    l1s = tax["l1"]; l2s = tax["l2"]
    l1_ids = [x["l1_id"] for x in l1s]; l2_ids = [x["l2_id"] for x in l2s]
    l1_name = {x["l1_id"]: x["l1_name"] for x in l1s}
    l2_by = {x["l2_id"]: x for x in l2s}
    df = df.copy()
    n = len(df)
    df["pred_l1"] = df["primary_l1"].where(df["primary_l1"].isin(set(l1_ids)), None)
    df["pred_l2"] = df["primary_l2"].where(df["legal_l2"] & df["primary_l2"].isin(set(l2_ids)), None)
    valid = df[df["pred_l2"].notna()].copy()
    nv = len(valid)
    df["low_conf"] = df["mean_logprob"] < low_conf_threshold
    df["has_secondary"] = df["secondary_l2"].map(lambda x: len(x) > 0 if isinstance(x, (list, tuple, np.ndarray)) else False)
    df["secondary_cross_l1"] = [any(l2_by[s]["l1_id"] != l1 for s in (sec if isinstance(sec, (list, tuple, np.ndarray)) else [])) for sec, l1 in zip(df["secondary_l2"], df["pred_l1"])]
    n_cities = int(df["city"].nunique())
    n_provinces = int(df["province"].nunique())
    n_platforms = int(df["platform_key"].nunique())

    # ---------------- Study 1: coverage (partial, constrained-decoder-aware) ----------------
    per_l1_cov = []
    for lid in l1_ids:
        sub = df[df["pred_l1"] == lid]
        k = len(sub)
        per_l1_cov.append({
            "l1_id": lid, "l1_name": l1_name[lid], "n": k, "share_of_sample": k / n if n else None,
            "legal_l2_count": int(sub["pred_l2"].notna().sum()), "legal_l2_rate": float(sub["pred_l2"].notna().mean()) if k else None,
            "low_conf_count": int(sub["low_conf"].sum()), "low_conf_rate": float(sub["low_conf"].mean()) if k else None,
            "has_secondary_count": int(sub["has_secondary"].sum()), "has_secondary_rate": float(sub["has_secondary"].mean()) if k else None,
            "active_l2_classes": int(sub["pred_l2"].nunique()),
        })
    mean_lp = df["mean_logprob"].astype(float)
    bins = [("lt_-0.10", float((mean_lp < -0.10).mean())), ("-0.10_to_-0.05", float(((mean_lp >= -0.10) & (mean_lp < -0.05)).mean())),
            ("-0.05_to_-0.02", float(((mean_lp >= -0.05) & (mean_lp < -0.02)).mean())), ("ge_-0.02", float((mean_lp >= -0.02).mean()))]
    zero_l2 = [x["l2_id"] for x in l2s if x["l2_id"] not in set(valid["pred_l2"])]
    coverage = {
        "study": "Study 1 (coverage) — constrained-decoder-aware descriptive view",
        "sample": {"tag": tag, "label": label, "n": n, "cities": n_cities, "provinces": n_provinces, "platforms": n_platforms,
                   "strata_note": strata_note, "not_national_proportions": True},
        "program_failure_rows": int((~df["parse_ok"]).sum()),
        "parse_ok_rate": float(df["parse_ok"].mean()) if n else None,
        "legal_l2_rows": nv, "legal_l2_rate": float(nv / n) if n else None,
        "closed_set_constraint_warning": "Constrained grammar forces one of 158 legal L2 labels for every message (no L1-only/NONE token), so uncovered labels / boundary ambiguity / information insufficiency cannot be directly observed from this closed-set output; zeros in other classes do not prove coverage. Triage signals below require independent open-class/semantic/human review.",
        "l1_only_rows": 0, "empty_or_insufficient_rows": 0,
        "low_confidence_triage": {
            "threshold_mean_logprob": low_conf_threshold,
            "low_conf_rows": int(df["low_conf"].sum()), "low_conf_rate": float(df["low_conf"].mean()) if n else None,
            "bands": {k: v for k, v in bins},
            "mean_logprob_quantiles": {str(q): float(np.percentile(mean_lp, q)) for q in (5, 10, 25, 50, 75, 90)},
        },
        "secondary_triage": {
            "rows_with_secondary": int(df["has_secondary"].sum()), "rate": float(df["has_secondary"].mean()) if n else None,
            "rows_with_cross_l1_secondary": int(df["secondary_cross_l1"].sum()),
            "note": "Secondary output flags independent additional issues, not same-matter label ambiguity.",
        },
        "per_l1": per_l1_cov,
        "zero_support_l2_classes_in_sample": zero_l2,
        "zero_support_l2_count": len(zero_l2),
        "active_l2_count": int(valid["pred_l2"].nunique()),
        "classes_with_training_support_note": "Adapter v2expand training coverage is 132/158 L2 (26 classes untrained). Zero-support classes must be checked against model artifact coverage and cannot be interpreted as absent in the population.",
    }
    (out / f"STUDY1_COVERAGE_{tag}.json").write_text(json.dumps(jclean(coverage), ensure_ascii=False, indent=2), encoding="utf-8")

    # ---------------- Study 2: distribution & granularity ----------------
    l2_counts = valid["pred_l2"].value_counts().to_dict()
    l2_rows = []
    for lid in l1_ids:
        rows = [x for x in l2s if x["l1_id"] == lid]
        l1_total = sum(l2_counts.get(x["l2_id"], 0) for x in rows)
        for x in rows:
            c = l2_counts.get(x["l2_id"], 0)
            sub = valid.loc[valid["pred_l2"] == x["l2_id"], "mean_logprob"] if c else None
            l2_rows.append({
                "l1_id": lid, "l1_name": l1_name[lid], "l2_id": x["l2_id"], "l2_name": x["l2_name"],
                "count": c, "share_of_all_valid": c / nv, "share_within_l1": (c / l1_total) if l1_total else None,
                "rank_within_l1": None, "frequency_flag": "zero" if c == 0 else ("low_lt0.1pct" if c / nv < 0.001 else ("high_ge5pct" if c / nv >= 0.05 else "normal")),
                "mean_logprob": float(sub.mean()) if c else None,
                "low_conf_rate_within_l2": float((sub < low_conf_threshold).mean()) if c else None,
            })
    l2_df = pd.DataFrame(l2_rows)
    l2_df["rank_within_l1"] = l2_df.groupby("l1_id")["count"].rank(ascending=False, method="min").astype(int)
    l2_df = l2_df.sort_values(["count", "l1_id", "l2_id"], ascending=[False, True, True])
    l2_df.to_csv(out / f"STUDY2_L2_DISTRIBUTION_{tag}.csv", index=False, encoding="utf-8-sig")

    l1_rows = []
    for lid in l1_ids:
        sub = valid[valid["pred_l2"].apply(lambda x: l2_by[x]["l1_id"] == lid)]
        rows = [x for x in l2s if x["l1_id"] == lid]
        cnts = [l2_counts.get(x["l2_id"], 0) for x in rows]
        act = [x for x in rows if l2_counts.get(x["l2_id"], 0) > 0]
        top = max(rows, key=lambda x: l2_counts.get(x["l2_id"], 0)) if rows else None
        topc = l2_counts.get(top["l2_id"], 0) if top else 0
        ent = entropy_bits(cnts)
        l1_rows.append({
            "l1_id": lid, "l1_name": l1_name[lid], "count": len(sub), "share_of_all_valid": len(sub) / nv,
            "taxonomy_l2_count": len(rows), "active_l2_count": len(act), "zero_support_l2_count": len(rows) - len(act),
            "top_l2_id": top["l2_id"] if top else None, "top_l2_name": top["l2_name"] if top else None,
            "top_l2_count": topc, "top_l2_share_within_l1": (topc / len(sub)) if len(sub) else None,
            "entropy_bits": ent, "max_entropy_bits_log2_active": math.log2(len(act)) if len(act) > 1 else 0.0,
            "normalized_entropy": (ent / math.log2(len(act))) if len(act) > 1 else (1.0 if len(act) == 1 else 0.0),
            "low_conf_rate": float(df.loc[df["pred_l1"] == lid, "low_conf"].mean()) if (df["pred_l1"] == lid).any() else None,
        })
    l1_df = pd.DataFrame(l1_rows).sort_values("count", ascending=False)
    l1_df.to_csv(out / f"STUDY2_L1_DISTRIBUTION_{tag}.csv", index=False, encoding="utf-8-sig")

    # city level: shares are within-city shares for cities with enough rows (>=200), flagged separately
    city_rows = []
    for city, g in valid.groupby("city"):
        vc = g["pred_l2"].value_counts()
        l1c = g["pred_l1"].value_counts()
        city_rows.append({
            "city": city, "n": len(g), "province": g["province"].iloc[0], "region": g["region"].iloc[0],
            "city_size_group": g["city_size_group"].iloc[0], "platforms": int(g["platform_key"].nunique()),
            "top_l2_id": vc.index[0], "top_l2_name": l2_by[vc.index[0]]["l2_name"], "top_l2_share": float(vc.iloc[0] / len(g)),
            "active_l2_classes": int(g["pred_l2"].nunique()),
            "l2_normalized_entropy": entropy_bits(vc.tolist()) / math.log2(max(2, g["pred_l2"].nunique())),
            "top_l1_id": l1c.index[0], "top_l1_share": float(l1c.iloc[0] / len(g)),
            "reliable_city_estimate": bool(len(g) >= 200),
        })
    city_df = pd.DataFrame(city_rows).sort_values("top_l2_share", ascending=False)
    city_df.to_csv(out / f"STUDY2_CITY_SUMMARY_{tag}.csv", index=False, encoding="utf-8-sig")
    city_reliable = city_df[city_df["reliable_city_estimate"]]

    city_l1 = valid.groupby(["city", "pred_l1"]).size().unstack(fill_value=0).reindex(columns=l1_ids, fill_value=0)
    city_l1_share = city_l1.div(city_l1.sum(axis=1), axis=0)
    city_l1_share.to_csv(out / f"STUDY2_CITY_L1_SHARE_{tag}.csv", encoding="utf-8-sig")
    top_l2_overall = l2_df.head(20)["l2_id"].tolist()
    city_top = valid[valid["pred_l2"].isin(top_l2_overall)].groupby(["city", "pred_l2"]).size().unstack(fill_value=0).reindex(columns=top_l2_overall, fill_value=0)
    city_top_share = city_top.div(valid.groupby("city").size(), axis=0)
    city_top_share.to_csv(out / f"STUDY2_CITY_TOP20_L2_SHARE_{tag}.csv", encoding="utf-8-sig")

    # spatial concentration of L2 (only classes with total >= 10), within-city shares over valid rows in city
    city_valid_n = valid.groupby("city").size()
    conc = []
    min_total = 10
    for l2id, g in valid[valid["pred_l2"].isin([r["l2_id"] for r in l2_rows if l2_counts.get(r["l2_id"], 0) >= min_total])].groupby("pred_l2"):
        by_city = g.groupby("city").size()
        share_in_city = by_city / city_valid_n.reindex(by_city.index)
        conc.append({
            "l2_id": l2id, "l2_name": l2_by[l2id]["l2_name"], "l1_id": l2_by[l2id]["l1_id"], "total": len(g),
            "cities_present": int(len(by_city)), "max_city": by_city.idxmax(), "max_city_count": int(by_city.max()),
            "max_city_share_within_city": float(share_in_city.max()), "median_city_share_within_city": float(share_in_city.median()),
            "spatial_concentration_ratio_max_over_median": float(share_in_city.max() / share_in_city.median()) if share_in_city.median() > 0 else None,
        })
    conc_df = pd.DataFrame(conc).sort_values(["cities_present", "total"], ascending=[True, False]) if conc else pd.DataFrame(columns=["l2_id", "l2_name", "l1_id", "total", "cities_present"])
    conc_df.to_csv(out / f"STUDY2_SPATIAL_CONCENTRATION_{tag}.csv", index=False, encoding="utf-8-sig")

    big_flags = l2_df[(l2_df["count"] >= max(15, int(0.001 * nv))) & (l2_df["share_within_l1"] >= 0.30)].to_dict("records")
    low_flags = l2_df[(l2_df["count"] > 0) & (l2_df["count"] <= 3)].to_dict("records")
    zero_flags = l2_df[l2_df["count"] == 0][["l1_id", "l2_id", "l2_name"]].to_dict("records")
    distribution = {
        "study": "Study 2 (distribution & granularity) — descriptive view",
        "sample": {"tag": tag, "label": label, "n": n, "valid_n": nv, "cities": n_cities, "provinces": n_provinces, "platforms": n_platforms, "strata_note": strata_note,
                   "balanced_city_quota": tag == "S80K"},
        "denominators": {"share_of_all_valid": f"valid legal-L2 predictions in this stratum/sample ({label}); NOT national proportions",
                         "share_within_l1": "valid predictions in that L1 within this stratum/sample",
                         "city share": "within-city share among valid predictions in that city; city reliable only when n>=200"},
        "l1_active_classes": int((l1_df["count"] > 0).sum()), "l2_active_classes": int(len(l2_counts)), "l2_taxonomy_classes": len(l2_ids),
        "l2_zero_support_classes": int(len(zero_flags)), "l2_low_support_le3_classes": int(len(low_flags)),
        "top10_l2": l2_df.head(10)[["l2_id", "l2_name", "l1_id", "count", "share_of_all_valid", "share_within_l1", "mean_logprob"]].to_dict("records"),
        "top10_l1": l1_df.head(10)[["l1_id", "l1_name", "count", "share_of_all_valid", "active_l2_count", "top_l2_id", "top_l2_share_within_l1", "normalized_entropy"]].to_dict("records"),
        "potential_overbroad_l2_flags": {"rule": "count >= max(15, 0.1% valid) and share_within_l1 >= 0.30 (screening only, needs internal-diversity semantic review)", "classes": big_flags},
        "low_support_l2_le3": [{"l2_id": r["l2_id"], "l2_name": r["l2_name"], "count": r["count"]} for r in low_flags],
        "zero_support_l2": zero_flags,
        "city_extremes": {"n_reliable_cities": int(len(city_reliable)),
                          "highest_top_l2_share_cities": city_reliable.head(5).to_dict("records"),
                          "lowest_top_l2_share_cities": city_reliable.tail(5).to_dict("records")},
        "spatial_concentration_most_localized": conc_df.head(10).to_dict("records"),
        "caveats": [
            "Sampling strata are reported separately: S80K = 45 cities with city quotas; P20K = 304-city supplement. Neither is a national probability sample; shares are NOT national proportions.",
            "41/45 stratified cities rely on a single platform; cross-city differences may reflect platform composition, not only local issue structure.",
            "Closed-set constrained output: zero-support classes may reflect untrained labels (v2expand training covers 132/158 L2) and cannot be interpreted as truly absent in the population.",
            "No population/platform volume sampling weights; report city-level shares alongside aggregate.",
            "AI/teacher-inherit validation labels are not human gold; these are descriptive outputs of the current SFT adapter v2expand.",
        ],
    }
    (out / f"STUDY2_DISTRIBUTION_{tag}.json").write_text(json.dumps(jclean(distribution), ensure_ascii=False, indent=2), encoding="utf-8")

    md = []
    md.append(f"\n## {label}（tag={tag}）\n")
    md.append(f"- 样本：{n} 条，{n_cities} 城，{n_provinces} 省，{n_platforms} 个平台键；{strata_note}")
    md.append(f"- 解析：{int(df['parse_ok'].sum())}/{n}，合法二级 {nv}/{n}；低置信（mean_logprob<{low_conf_threshold}）{int(df['low_conf'].sum())} 条（{df['low_conf'].mean()*100:.2f}%）；带次要议题 {int(df['has_secondary'].sum())} 条（{df['has_secondary'].mean()*100:.2f}%），跨一级次要 {int(df['secondary_cross_l1'].sum())} 条。")
    md.append(f"- 覆盖：活跃 L1 {int((l1_df['count']>0).sum())}/18，活跃 L2 {len(l2_counts)}/{len(l2_ids)}；零支持 {len(zero_flags)} 个（v2expand 训练覆盖 132/158，零支持不等于真实不存在；闭集约束不能直接观测未覆盖/歧义/信息不足）。")
    md.append("\n### Top 10 二级标签\n")
    md.append("| 排名 | 一级 | 二级 | 数量 | 占全部有效 | 占所属一级 | 平均对数概率 |")
    md.append("|---:|---|---|---:|---:|---:|---:|")
    for i, r in enumerate(l2_df.head(10).to_dict("records"), 1):
        md.append(f"| {i} | {r['l1_name']} | {r['l2_id']} {r['l2_name']} | {r['count']} | {r['share_of_all_valid']*100:.2f}% | {(r['share_within_l1'] or 0)*100:.1f}% | {r['mean_logprob']:.3f} |")
    md.append("\n### 一级领域分布\n")
    md.append("| 一级 | 数量 | 占本层样本 | 活跃二级 | 最大二级占本级 | 归一化熵 |")
    md.append("|---|---:|---:|---:|---:|---:|")
    for r in l1_df.to_dict("records"):
        md.append(f"| {r['l1_id']} {r['l1_name']} | {r['count']} | {r['share_of_all_valid']*100:.2f}% | {r['active_l2_count']}/{r['taxonomy_l2_count']} | {(r['top_l2_share_within_l1'] or 0)*100:.1f}% | {r['normalized_entropy']:.3f} |")
    md.append("\n### 筛查线索\n")
    md.append(f"- 可能过宽二级（count>=max(15,0.1%有效) 且占所属一级>=30%，仅筛查）：{[(r['l2_id'], r['l2_name'], r['count'], round(r['share_within_l1']*100,1)) for r in big_flags]}")
    md.append(f"- 低频二级（1–3 条）：{len(low_flags)} 个；零支持：{len(zero_flags)} 个（需对照训练覆盖）。")
    md.append(f"- 城市样本量>=200 的城市 {len(city_reliable)} 个；首要二级占比最高：{[(r['city'], r['top_l2_id'], round(r['top_l2_share']*100,2), r['n']) for r in city_reliable.head(5).to_dict('records')]}")
    return coverage, distribution, md


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--shards-dir", required=True)
    ap.add_argument("--meta", required=True)
    ap.add_argument("--taxonomy", default=str(ACTIVE81 / "02_taxonomy/TAXONOMY_V01.json"))
    ap.add_argument("--out-dir", default=str(ACTIVE81 / "07_empirical/study12_full100k"))
    ap.add_argument("--low-conf-threshold", type=float, default=-0.05)
    ap.add_argument("--min-shards", type=int, default=1)
    args = ap.parse_args()
    out = Path(args.out_dir); out.mkdir(parents=True, exist_ok=True)
    tax = json.load(open(args.taxonomy, encoding="utf-8"))
    parts = []
    for i in range(10):
        pp = Path(args.shards_dir) / f"shard_{i:02d}.parquet"
        if pp.exists():
            d = pd.read_parquet(pp)
            d["_shard"] = i
            parts.append(d)
    if len(parts) < args.min_shards:
        raise SystemExit(f"only {len(parts)} shards found (<{args.min_shards})")
    pred = pd.concat(parts, ignore_index=True)
    meta = pd.read_parquet(args.meta)
    df = pred.merge(meta, on="sample_id", how="left", validate="one_to_one")
    assert len(df) == len(pred) and df["city"].notna().all(), "metadata merge failed"
    assert pred["sample_id"].is_unique, "duplicate sample_id across shards"
    n_shards = len(parts)
    full = n_shards == 10 and len(df) == 100000

    md = ["# 二级标签实证研究一/二：全量 10 万真实样本描述性结果（v2expand Adapter）\n",
          f"- 覆盖分片：{n_shards}/10（{len(df)} 行）；complete_100k={full}。",
          "- 模型：Qwen3.5-9B + v2expand LoRA（训练集覆盖 132/158 二级），约束解码；标签源为教师继承 + AI 候选复核伪标签，**非人工金标**。",
          "- 采样设计：8 万条为 45 城分层配额样本（S80K），2 万条为 304 城专项补样（P20K）；两层分别统计，均**不代表全国自然比例**，混合视图仅作描述用。",
          "- 闭集约束说明：语法强制每条输出合法二级标签，因此未覆盖/边界歧义/信息不足不能由闭集输出直接观测；低置信、次要议题、零支持仅作复核线索。\n"]

    summary = {"n_shards": n_shards, "rows": int(len(df)), "complete_100k": bool(full), "low_conf_threshold": args.low_conf_threshold, "strata": {}}
    strata_defs = [("S80K", "S80K_CITY_STRATIFIED", "S80K 城市分层样本（45 城配额，非全国比例）", "45 个城市按配额分层抽样（每城约 1777 条），等城权重设计，非全国概率样本。"),
                   ("P20K", "P20K_SUPPLEMENT", "P20K 专项补样（304 城，非全国比例）", "304 个城市的补充样本，用于覆盖长尾与更多城市，非概率样本。")]
    for tag, stratum_val, label, note in strata_defs:
        sub = df[df["stratum"] == stratum_val].reset_index(drop=True)
        if len(sub) == 0:
            continue
        cov, dist, md_lines = run_analysis(sub, tag, label, note, tax, out, args.low_conf_threshold)
        summary["strata"][tag] = {"n": int(len(sub)), "legal_l2_rate": cov["legal_l2_rate"], "parse_ok_rate": cov["parse_ok_rate"],
                                  "low_conf_rate": cov["low_confidence_triage"]["low_conf_rate"], "secondary_rate": cov["secondary_triage"]["rate"],
                                  "active_l2": cov["active_l2_count"], "zero_support_l2_count": cov["zero_support_l2_count"],
                                  "top_l1": dist["top10_l1"][0] if dist["top10_l1"] else None,
                                  "top_l2": dist["top10_l2"][0] if dist["top10_l2"] else None}
        md += md_lines
    if full:
        cov, dist, md_lines = run_analysis(df, "ALL100K_MIXED", "全量 10 万混合视图（80K+20K，仅描述用，不代表全国自然比例）",
                                           "80K 城市分层样本与 20K 专项补样合并；混合比例由采样设计决定，仅作描述性汇总，不代表全国自然比例。", tax, out, args.low_conf_threshold)
        summary["strata"]["ALL100K_MIXED"] = {"n": int(len(df)), "legal_l2_rate": cov["legal_l2_rate"], "parse_ok_rate": cov["parse_ok_rate"],
                                              "low_conf_rate": cov["low_confidence_triage"]["low_conf_rate"], "secondary_rate": cov["secondary_triage"]["rate"],
                                              "active_l2": cov["active_l2_count"], "zero_support_l2_count": cov["zero_support_l2_count"]}
        md += md_lines
    (out / "STUDY12_FULL100K_SUMMARY.md").write_text("\n".join(md), encoding="utf-8")
    (out / "STUDY12_FULL100K_SUMMARY.json").write_text(json.dumps(jclean(summary), ensure_ascii=False, indent=2), encoding="utf-8")
    print(json.dumps(jclean(summary), ensure_ascii=False, indent=2)[:2500])


if __name__ == "__main__":
    main()
