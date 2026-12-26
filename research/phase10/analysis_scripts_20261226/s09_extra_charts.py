import json
import os
import pandas as pd
import numpy as np
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt

matplotlib.rcParams["font.sans-serif"] = ["SimHei", "Microsoft YaHei", "DejaVu Sans"]
matplotlib.rcParams["axes.unicode_minus"] = False

WORK = r"E:\居民政治诉求分析AGENT\02_ACTIVE\phase10_2026_research"
OUT = os.path.join(WORK, "outputs")
CDIR = os.path.join(OUT, "charts")
REF = os.path.join(WORK, "data_ref")
os.makedirs(CDIR, exist_ok=True)

BLUE = "#2E5E8C"
ORANGE = "#E07B39"
GREEN = "#3B8C6E"
GRAY = "#8A97A5"
RED = "#B84040"


def save(fig, name):
    p = os.path.join(CDIR, name)
    fig.savefig(p, dpi=170, bbox_inches="tight")
    plt.close(fig)
    print("SAVED", p)


# Fig 11: 2026 canonical by bloodline and month (from latest acceptance JSON)
fs_snap = json.load(open(os.path.join(REF, "frozen_stats.json"), encoding="utf-8"))
acc = fs_snap["acc"]
CUTOFF_UTC_S9 = fs_snap["cutoff_utc"]
d26 = acc["2026_by_bloodline_detail"]
months = [f"2026-{m:02d}" for m in range(1, 13)]
series_xlsx = [d26.get("历史未标注Excel候选_含导入文件中的历史与2026留言", {}).get("by_month", {}).get(m, 0) for m in months]
series_live = [d26.get("在线自动采集新增_AutoDL实时源", {}).get("by_month", {}).get(m, 0) for m in months]
series_p92 = [d26.get("在线自动采集新增_早期p92源", {}).get("by_month", {}).get(m, 0) for m in months]
fig, ax = plt.subplots(figsize=(10, 5.2))
x = np.arange(len(months))
ax.bar(x, series_xlsx, label="历史未入库Excel候选恢复（非本轮在线新采）", color=GRAY, width=0.68)
ax.bar(x, series_live, bottom=series_xlsx, label="本轮在线自动采集实时源（真实留言日期2026）", color=BLUE, width=0.68)
b2 = [a + b for a, b in zip(series_xlsx, series_live)]
ax.bar(x, series_p92, bottom=b2, label="早期在线批次存量（p92）", color=GREEN, width=0.68)
for i in range(len(months)):
    tot = series_xlsx[i] + series_live[i] + series_p92[i]
    ax.text(i, tot + 35, str(tot), ha="center", va="bottom", fontsize=8.5)
ax.axvspan(5.5, 11.5, color="#FFF3E0", alpha=0.55, zorder=0)
ax.text(8.5, max(series_xlsx) * 0.72, "下半年（7—12月）\n历史Excel候选贡献为0\n全靠在线采集补充", ha="center", fontsize=10, color="#A0522D")
ax.set_xticks(x)
ax.set_xticklabels([m[5:] + "月" for m in months])
ax.set_ylim(0, max(series_xlsx[i] + series_live[i] + series_p92[i] for i in range(len(months))) * 1.14)
ax.set_ylabel("规范候选条数（均 PENDING_ANNOTATION，未入正式统计）")
ax.set_title("2026年规范候选的月度分布与来源血统拆解：下半年增量只能来自在线采集")
ax.legend(loc="upper center", bbox_to_anchor=(0.5, -0.12), ncol=3, fontsize=8.5, frameon=True)
save(fig, "fig11_2026_canonical_by_origin_month.png")

# Fig 12: online time series around scheduler optimizations (merge 10-min monitor history + light points)
lt_p = os.path.join(REF, "p10_light_timeseries.jsonl")
hist_p = os.path.join(REF, "p10_metrics_history.jsonl")
merged = {}
if os.path.isfile(hist_p):
    for ln in open(hist_p, encoding="utf-8"):
        if not ln.strip():
            continue
        d = json.loads(ln)
        ts = d.get("ts_utc")
        pc = d.get("priority_cities_online") or {}
        merged[ts] = {
            "ts": ts, "lbl": ts[11:16],
            "bj": (pc.get("北京市") or {}).get("online_clean_nonhist"),
            "tj": (pc.get("天津市") or {}).get("online_clean_nonhist"),
            "cq": (pc.get("重庆市") or {}).get("online_clean_nonhist"),
            "all_clean": (d.get("online_pool") or {}).get("clean_nonhist_total"),
        }
if os.path.isfile(lt_p):
    for ln in open(lt_p, encoding="utf-8"):
        if not ln.strip():
            continue
        d = json.loads(ln)
        ts = d.get("ts_utc")
        merged[ts] = {
            "ts": ts, "lbl": ts[11:16],
            "bj": d["priority_cities"]["北京市"]["clean"],
            "tj": d["priority_cities"]["天津市"]["clean"],
            "cq": d["priority_cities"]["重庆市"]["clean"],
            "all_clean": d["online"]["clean_nonhist_total"],
        }
# Sort by full ISO timestamp and truncate strictly at unified frozen cutoff (never mix 12-25/12-26 by HH:MM)
pts = [merged[k] for k in sorted(merged.keys()) if k and k <= CUTOFF_UTC_S9]
if pts:
    ded = {}
    for p in pts:
        ded[p["ts"]] = p
    pts = [ded[k] for k in sorted(ded.keys())]
    lbls_full = [(p["ts"][5:10] + " " + p["ts"][11:16]) for p in pts]
    fig, axes = plt.subplots(1, 3, figsize=(14, 4.4))
    x = np.arange(len(pts))
    lbls = lbls_full
    bj = [p["bj"] or 0 for p in pts]
    tj = [p["tj"] or 0 for p in pts]
    allc = [p["all_clean"] or 0 for p in pts]
    series3 = [
        (bj, RED, "o", "北京在线净候选累计（条）", "条数"),
        (tj, GREEN, "s", "天津在线净候选累计（条）", "条数"),
        (allc, BLUE, "^", "全在线净非历史候选合计（条）", "条数"),
    ]
    step = max(1, len(x) // 6)
    for ax, (vals, col, mk, ttl, yl) in zip(axes, series3):
        ax.plot(x, vals, marker=mk, linewidth=2.0, color=col)
        ax.set_title(ttl, fontsize=11)
        ax.set_ylabel(yl)
        lo, hi = min(vals), max(vals)
        span = max(1.0, hi - lo)
        ax.set_ylim(max(0, lo - span * 0.25), hi + span * 0.30)
        for i, v in enumerate(vals):
            if i in (0, len(vals) - 1) or (vals is bj and i >= len(vals) - 5) or (vals is bj and v != (vals[i - 1] if i > 0 else v)):
                ax.text(i, v + span * 0.04, str(v), ha="center", fontsize=8, color=col)
        ax.set_xticks(x[::step])
        ax.set_xticklabels([lbls[i] for i in range(0, len(x), step)], fontsize=7.5, rotation=20)
        ax.set_xlabel("UTC 日期+时刻（严格截断于统一冻结时点 " + CUTOFF_UTC_S9 + "）", fontsize=8)
        for t_target, mcol in [("2026-12-25T16:10", RED), ("2026-12-26T02:44", BLUE)]:
            idx_f = min(range(len(pts)), key=lambda i: abs(int(pts[i]["ts"][11:13]) * 3600 + int(pts[i]["ts"][14:16]) * 60 - (int(t_target[11:13]) * 3600 + int(t_target[14:16]) * 60) + (0 if pts[i]["ts"][:10] == t_target[:10] else 86400)))
            ax.axvline(idx_f, color=mcol, linestyle="--", alpha=0.5, linewidth=1.2)
    axes[0].text(0.97, 0.97, "红虚线：12-25 16:10UTC 首轮详情反饥饿\n蓝虚线：12-26 02:44UTC pre-2026清理与新接口上线", transform=axes[0].transAxes, fontsize=7.5, ha="right", va="top",
                 bbox=dict(boxstyle="round,pad=0.25", fc="white", ec="#DDDDDD", alpha=0.92))
    fig.suptitle("在线采集补充实测时序（按完整UTC日期时间排序、严格截断于统一冻结时点）", fontsize=12)
    save(fig, "fig12_online_collection_timeseries_scheduler_effect.png")

# Fig 13: People's Daily official monthly reply counts (from official data page link titles)
pd_months = ["2025-03", "2025-04", "2025-05", "2025-07", "2025-08", "2025-09", "2025-10", "2025-11", "2026-01", "2026-02", "2026-03", "2026-04", "2026-05", "2026-07", "2026-08", "2026-09"]
pd_vals = [3.5, 3.9, 3.3, 4.3, 4.0, 3.6, 3.0, 3.1, 3.2, 2.0, 3.0, 3.3, 6.3, 8.5, 8.5, 9.6]
fig, ax = plt.subplots(figsize=(10.5, 4.8))
cols = [BLUE if m.startswith("2025") else ORANGE for m in pd_months]
ax.bar(range(len(pd_months)), pd_vals, color=cols, width=0.65)
for i, v in enumerate(pd_vals):
    ax.text(i, v + 0.12, f"{v:.1f}", ha="center", fontsize=8)
ax.set_xticks(range(len(pd_months)))
ax.set_xticklabels([m[2:] for m in pd_months], rotation=45, ha="right", fontsize=8.5)
ax.set_ylabel("官方月度报告公布回复量（万件）")
ax.set_title("人民网“领导留言板”官方月度报告公布的回复量序列（蓝色2025年，橙色2026年；按官网已发布标题列示）")
ax.text(0.01, 0.92, "注：2026年上半年官方图解另公布“38.4万件留言得到相关部委和各地回复办理”，与月度“回复量”口径不同，分别登记。", transform=ax.transAxes, fontsize=9, color="#555555")
save(fig, "fig13_people_official_monthly_reply_series.png")

# Fig 14: Six-dim coverage and population missing reasons
s6 = json.load(open(os.path.join(OUT, "s08_sixdim_official_audit.json"), encoding="utf-8"))
fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(12, 4.8))
dims = ["区域位置", "人均GDP", "城镇居民收入", "产业结构", "城市规模", "人口结构(M)"]
cov = [289, 274, 273, 273, 247, 111]
miss = [289 - c for c in cov]
y = np.arange(len(dims))
ax1.barh(y, cov, color=BLUE, label="已有有效分组城市数")
ax1.barh(y, miss, left=cov, color="#E3B7B7", label="缺失城市数")
for i, (c, m) in enumerate(zip(cov, miss)):
    ax1.text(292, i, f"{c} / 缺{m}", va="center", fontsize=9)
ax1.set_yticks(y)
ax1.set_yticklabels(dims)
ax1.invert_yaxis()
ax1.set_xlim(0, 355)
ax1.set_xlabel("289报告城市名单中的城市数")
ax1.set_title("六维各维度覆盖城市数（生产 V8 底表）")
ax1.legend(loc="upper center", bbox_to_anchor=(0.5, -0.16), ncol=2, fontsize=8.5)

p4 = s6["population_missing_4category_exact"]
labels = [f"有常住、缺户籍记录\n({p4['A_has_perm_no_reg_record']}城)", f"常住户籍均缺\n({p4['B_both_perm_and_reg_missing']}城)", f"年份错开无法配对\n({p4['C_has_reg_year_mismatch_with_perm']}城)", f"有户籍、缺全市常住\n({p4['D_has_reg_but_no_fullscope_perm_value']}城)"]
vals = [p4["A_has_perm_no_reg_record"], p4["B_both_perm_and_reg_missing"], p4["C_has_reg_year_mismatch_with_perm"], p4["D_has_reg_but_no_fullscope_perm_value"]]
ax2.bar(range(4), vals, color=[ORANGE, GRAY, GREEN, "#8C6BB1"])
for i, v in enumerate(vals):
    ax2.text(i, v + 2, str(v), ha="center", fontsize=10, fontweight="bold")
ax2.set_xticks(range(4))
ax2.set_xticklabels(["有常住\n缺户籍", "两者皆缺", "年份错开", "有户籍缺全市常住"], fontsize=9)
ax2.set_ylabel("人口M缺失城市数（合计178城）")
ax2.set_title("人口结构 M 缺失 178 城的精确原因分解")
fig.suptitle("六维城市属性覆盖缺口与人口配对瓶颈实证", fontsize=13, y=1.03)
save(fig, "fig14_sixdim_coverage_and_pop_missing.png")

# Fig 15: V3 research topic H1 vs H2 2026 candidates
vpq = os.path.join(REF, "v3_research_frozen_dec26", "v3_topic_predictions_research_only.parquet")
if os.path.isfile(vpq):
    vdf = pd.read_parquet(vpq)
    h1 = vdf[vdf["month"] < "2026-07"]
    h2 = vdf[vdf["month"] >= "2026-07"]
    all_topics = vdf["topic_l1_name"].value_counts().index.tolist()
    s_h1 = h1["topic_l1_name"].value_counts(normalize=True).reindex(all_topics, fill_value=0) * 100
    s_h2 = h2["topic_l1_name"].value_counts(normalize=True).reindex(all_topics, fill_value=0) * 100
    fig, ax = plt.subplots(figsize=(10.5, 6.8))
    y = np.arange(len(all_topics))
    ax.barh(y - 0.2, s_h1.values, height=0.38, label=f"2026年1—6月固定release候选（n={len(h1):,}，含Excel恢复与在线）", color=GRAY)
    ax.barh(y + 0.2, s_h2.values, height=0.38, label=f"2026年7—12月固定release候选（n={len(h2):,}，全部为在线扩充）", color=BLUE)
    ax.set_yticks(y)
    ax.set_yticklabels(all_topics, fontsize=9)
    ax.invert_yaxis()
    ax.set_xlabel("一级主题占比（%）")
    ax.set_title("图 2026年候选主题结构研究性预分类：上半年（历史文件恢复）与下半年（在线增量）对比")
    ax.legend(loc="lower right", fontsize=9)
    ax.text(0.0, -0.11, "模型版本：phase42-dplus-macbert-hier-1.0.0（taxonomy phase41-taxonomy-1.1.0，18个一级/133个二级）；冻结模型推理，非人工金标，仅作研究参考，未改动PENDING_ANNOTATION。", transform=ax.transAxes, fontsize=8, color="#555555")
    save(fig, "fig15_v3_research_topic_h1_vs_h2_2026.png")

print("ALL EXTRA CHARTS DONE")
