import os
import json
import math
import numpy as np
import pandas as pd
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
from matplotlib import font_manager
import matplotlib.colors as mcolors

WORK = r"E:\居民政治诉求分析AGENT\02_ACTIVE\phase10_2026_research"
TDIR = os.path.join(WORK, "outputs", "tables")
CDIR = os.path.join(WORK, "outputs", "charts")
os.makedirs(CDIR, exist_ok=True)

plt.rcParams["font.sans-serif"] = ["Microsoft YaHei", "SimHei", "SimSun"]
plt.rcParams["axes.unicode_minus"] = False
plt.rcParams["figure.dpi"] = 150
plt.rcParams["savefig.dpi"] = 180

C_MAIN = "#1F4E78"
C_ACC = "#C0504D"
C_TEAL = "#2E8B8B"
C_GREY = "#7F7F7F"
C_GOLD = "#D79B00"


def savefig(fig, name, footnote="数据来源：RADS 项目本地正式身份库与 AutoDL 采集台账确定性统计；制图时点 2026-12-25"):
    p = os.path.join(CDIR, name)
    fig.text(0.01, 0.005, footnote, fontsize=8, color="#555555")
    fig.savefig(p, bbox_inches="tight", facecolor="white")
    plt.close(fig)
    print("saved chart", name)


ov = pd.read_csv(os.path.join(TDIR, "01_overview_289.csv"), dtype={"城市ID": str})
cy_b = pd.read_csv(os.path.join(TDIR, "02_city_year_baseline.csv"), dtype={"城市ID": str}).set_index("城市ID")
cy_r = pd.read_csv(os.path.join(TDIR, "02b_city_year_dedup_rep.csv"), dtype={"城市ID": str}).set_index("城市ID")
cm_b = pd.read_csv(os.path.join(TDIR, "03_city_month_baseline.csv"), dtype={"城市ID": str}).set_index("城市ID")
cm_r = pd.read_csv(os.path.join(TDIR, "03b_city_month_dedup_rep.csv"), dtype={"城市ID": str}).set_index("城市ID")
conc = pd.read_csv(os.path.join(TDIR, "05_concentration_by_year.csv"))
sixdim_imp = pd.read_csv(os.path.join(TDIR, "extra_sixdim_group_impact.csv"))
loo = pd.read_csv(os.path.join(TDIR, "13_city_leave_one_out_impact.csv"), dtype={"城市ID": str})

name_by_id = dict(zip(ov["城市ID"], ov["城市名称"]))

# 1a. City-Year heatmap absolute log10 over 2005-2026 (all 289 cities sorted by province & total)
years_cols = [c for c in cy_b.columns if str(c).isdigit() and int(c) >= 2005]
years_int = [int(c) for c in years_cols]
prov_by_id = dict(zip(ov["城市ID"], ov["省份"]))
order_df = ov.assign(pv=ov["省份"]).sort_values(["pv", "生产统计资格记录数_statistics_eligible"], ascending=[True, False])
ids_ord = order_df["城市ID"].tolist()
M_log = np.log10(cy_b.loc[ids_ord, years_cols].values.astype(float) + 1.0)

fig, ax = plt.subplots(figsize=(13, 34))
im = ax.imshow(M_log, aspect="auto", cmap="YlGnBu", interpolation="nearest")
ax.set_xticks(range(len(years_cols)))
ax.set_xticklabels(years_cols, fontsize=9)
ylabels = [f"{name_by_id[c]}({prov_by_id[c][:2]})" for c in ids_ord]
ax.set_yticks(range(len(ids_ord)))
ax.set_yticklabels(ylabels, fontsize=5.2)
# draw province separator lines
prev_pv = prov_by_id[ids_ord[0]]
for i, cid in enumerate(ids_ord):
    pv = prov_by_id[cid]
    if pv != prev_pv:
        ax.axhline(i - 0.5, color="#888888", lw=0.6, alpha=0.7)
        prev_pv = pv
ax.set_title("全国289个报告城市×年份留言量热力图（2005—2026，对数色阶 log10(1+留言量)）", fontsize=14, pad=12)
cb = fig.colorbar(im, ax=ax, fraction=0.018, pad=0.01)
cb.set_label("log10(1+年度留言量)")
ax.axvline(years_cols.index("2026") - 0.5, color=C_ACC, lw=1.2, ls="--")
savefig(fig, "fig01_city_year_heatmap_289_log.png", "注：2026年为非完整年度且本库主体有效留言日期止于2026年5—6月；红虚线左为完整年度，右为2026年。行内排序按省份与累计规模。跨文件去重版见补充。")

# 1b. Row-normalized yearly share heatmap 2010-2026 (detect internal bursts/gaps, dedup version for clean shape)
y16 = [c for c in years_cols if int(c) >= 2010]
M_r = cy_r.loc[ids_ord, y16].values.astype(float)
row_s = M_r.sum(axis=1, keepdims=True)
M_prop = np.where(row_s > 0, M_r / np.where(row_s > 0, row_s, 1.0), 0.0)

fig, ax = plt.subplots(figsize=(11, 32))
im = ax.imshow(M_prop * 100.0, aspect="auto", cmap="YlOrRd", vmin=0, vmax=45, interpolation="nearest")
ax.set_xticks(range(len(y16)))
ax.set_xticklabels(y16, fontsize=9)
ax.set_yticks(range(len(ids_ord)))
ax.set_yticklabels([name_by_id[c] for c in ids_ord], fontsize=5.5)
ax.set_title("各城市内部年度样本占比热力图（跨文件去重后，2010—2026，行和=100%，色阶上限45%）", fontsize=13, pad=12)
cb = fig.colorbar(im, ax=ax, fraction=0.018, pad=0.01)
cb.set_label("该年占本城累计样本比例（%）")
savefig(fig, "fig01b_city_year_heatmap_within_city_share_dedup.png", "注：突出单城内部年份分布突变（>45%以深红表示）。2026年短窗口城市（如三亚）在2026格呈深红，反映数据全部集中于单年。")

# 2. Annual total and covered cities dual axis (baseline vs dedup)
conc_b = conc[conc["统计口径"].str.startswith("基线")].sort_values("年份")
conc_d = conc[conc["统计口径"].str.startswith("跨文件")].sort_values("年份")
fig, ax1 = plt.subplots(figsize=(11, 5.6))
ax2 = ax1.twinx()
ax1.plot(conc_b["年份"], conc_b["全国有效日期样本量"] / 10000.0, marker="o", color=C_MAIN, lw=2.2, label="年度留言量-基线（万条）")
ax1.plot(conc_d["年份"], conc_d["全国有效日期样本量"] / 10000.0, marker="s", color=C_TEAL, lw=2.0, label="年度留言量-跨文件去重后（万条）")
ax2.bar(conc_b["年份"], conc_b["有数据城市数"], alpha=0.18, color=C_GOLD, label="当年有数据城市数（右轴）")
ax1.set_xlabel("年份")
ax1.set_ylabel("年度留言量（万条）", color=C_MAIN)
ax2.set_ylabel("有数据城市数（个）", color=C_GOLD)
ax1.set_title("各年度留言总量及覆盖城市数量变化（2005—2026）", fontsize=13)
ax1.axvspan(2025.6, 2026.6, color="#FFEBEE", alpha=0.6)
ax1.text(2025.7, ax1.get_ylim()[1] * 0.88, "2026非完整年\n历史采集5-6月截断", fontsize=9, color=C_ACC)
lines1, labels1 = ax1.get_legend_handles_labels()
lines2, labels2 = ax2.get_legend_handles_labels()
ax1.legend(lines1 + lines2, labels1 + labels2, loc="upper left", fontsize=9)
savefig(fig, "fig02_annual_total_and_covered_cities.png")

# 3. Top20 cities baseline vs dedup horizontal bar
top20_ids = ov.sort_values("生产统计资格记录数_statistics_eligible", ascending=False).head(20)["城市ID"].tolist()
sub_o = ov.set_index("城市ID").loc[top20_ids].iloc[::-1]
fig, ax = plt.subplots(figsize=(11, 7.5))
y_pos = np.arange(len(top20_ids))
b_vals = sub_o["生产统计资格记录数_statistics_eligible"].values / 10000.0
d_vals = sub_o["跨文件归并后唯一内容组数_候选去重"].values / 10000.0
ax.barh(y_pos + 0.19, b_vals, height=0.36, color=C_MAIN, label="基线身份库统计资格记录（万条）")
ax.barh(y_pos - 0.19, d_vals, height=0.36, color=C_TEAL, label="跨文件归并去重后（万条）")
ax.set_yticks(y_pos)
ax.set_yticklabels([name_by_id[c] for c in sub_o.index], fontsize=10)
assert sub_o.index[-1] == top20_ids[0] and abs(b_vals[-1] - max(b_vals)) < 1e-6
ax.set_xlabel("留言量（万条）")
ax.set_title("全国累计留言量排名前20城市：跨文件去重前后对比", fontsize=13)
for yi, bv, dv in zip(y_pos, b_vals, d_vals):
    ax.text(bv + 0.8, yi + 0.19, f"{bv:.1f}", va="center", fontsize=8, color=C_MAIN)
    ax.text(dv + 0.8, yi - 0.19, f"{dv:.1f}", va="center", fontsize=8, color=C_TEAL)
ax.legend(loc="lower right")
ax.set_xlim(0, max(b_vals) * 1.16)
savefig(fig, "fig03_top20_cities_baseline_vs_dedup.png", "注：青岛、杭州、宁波等城市基线量显著高于跨文件去重后量，源于同源.jsonl/.xlsx/_改表头.xlsx多格式文件重复入库。")

# 4. Concentration curve (Pareto / cumulative share by city rank) + city distribution histogram
fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(12, 5))
elig_s = np.sort(ov["生产统计资格记录数_statistics_eligible"].values)[::-1]
cum = np.cumsum(elig_s) / elig_s.sum() * 100.0
xs = np.arange(1, len(elig_s) + 1) / len(elig_s) * 100.0
ax1.plot(xs, cum, color=C_MAIN, lw=2.2, label="城市累计份额曲线（降序）")
ax1.plot([0, 100], [0, 100], color=C_GREY, ls="--", label="完全均等参考线")
ax1.fill_between(xs, 100 - cum[::-1] * 0 + (100 - np.cumsum(np.sort(elig_s)[::-1]) * 0), 0, alpha=0)  # noop
# proper Lorenz curve for Gini visual
lorenz_y = np.cumsum(np.sort(elig_s)) / elig_s.sum() * 100.0
lorenz_x = np.arange(1, len(elig_s) + 1) / len(elig_s) * 100.0
ax1.plot([0] + lorenz_x.tolist(), [0] + lorenz_y.tolist(), color=C_ACC, lw=2, label="洛伦兹曲线")
ax1.fill_between([0] + lorenz_x.tolist(), [0] + lorenz_y.tolist(), np.linspace(0, 100, len(lorenz_x) + 1), color=C_ACC, alpha=0.12, label="不均衡面积")
ax1.set_xlabel("城市累计数量占比（%）")
ax1.set_ylabel("留言量累计占比（%）")
ax1.set_title("289城累计样本分布与洛伦兹曲线")
ax1.legend(loc="upper left", fontsize=9)
ax1.grid(alpha=0.25)

ax2.hist(np.log10(ov["生产统计资格记录数_statistics_eligible"].values + 1), bins=35, color=C_MAIN, alpha=0.8, edgecolor="white")
ax2.set_xlabel("log10(1 + 城市累计留言量)")
ax2.set_ylabel("城市个数")
ax2.set_title("城市累计留言量规模分布（对数直方图）")
savefig(fig, "fig04_city_cumulative_distribution_lorenz.png")

# 5. Anomaly cities monthly curves 2023-01 to 2026-11 (2x4 = 8 cities: 三亚、杭州、青岛、成都、北京、上海、天津、重庆)
m_cols = [c for c in cm_b.columns if c.startswith("20") and "-" in c and "2023-01" <= c <= "2026-11"]
focus_cities = [("三亚市", "460200"), ("杭州市", "330100"), ("青岛市", "370200"), ("成都市", "510100"),
                ("北京市", "110000"), ("上海市", "310000"), ("天津市", "120000"), ("重庆市", "500000")]
fig, axes = plt.subplots(4, 2, figsize=(13, 13), sharex=True)
xs_m = np.arange(len(m_cols))
for ax, (cn, cid) in zip(axes.flat, focus_cities):
    vals = cm_b.loc[cid, m_cols].values.astype(float)
    ax.bar(xs_m, vals, color=C_MAIN, alpha=0.82, width=0.8)
    ax.set_title(f"{cn}（{cid}）", fontsize=11, loc="left", fontweight="bold")
    ax.grid(axis="y", alpha=0.25)
    # Yearly Jan ticks, horizontal alignment to eliminate label overlap in 8-panel grid
    tick_idx = [i for i, c in enumerate(m_cols) if str(c).endswith("-01")] or list(range(0, len(m_cols), 12))
    ax.set_xticks(tick_idx)
    ax.set_xticklabels([m_cols[i][:4] + "年" for i in tick_idx], rotation=0, ha="center", fontsize=9)
    if cn in ("三亚市", "杭州市", "青岛市"):
        # add dedup line for top inflated cities
        dv = cm_r.loc[cid, m_cols].values.astype(float)
        ax.plot(xs_m, dv, color=C_ACC, lw=1.5, label="跨文件去重后")
        ax.legend(fontsize=8, loc="upper left")
fig.suptitle("重点与异常城市逐月留言量变化（2023-01 至 2026-11，基线与去重对照）", fontsize=14)
fig.tight_layout(rect=[0, 0.035, 1, 0.975])
savefig(fig, "fig05_focus_cities_monthly_2023_2026.png")

# 6. Annual concentration trend (top1/top5/top10/top20 share + Gini second panel)
cb17 = conc_b[conc_b["年份"] >= 2017].sort_values("年份")
cd17 = conc_d[conc_d["年份"] >= 2017].sort_values("年份")
fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(12, 5))
ax1.plot(cb17["年份"], cb17["第一大城市占比%"], marker="o", lw=2, label="第一大占比（基线）", color=C_ACC)
ax1.plot(cb17["年份"], cb17["前5大城市占比%"], marker="s", lw=2, label="前5占比（基线）", color=C_MAIN)
ax1.plot(cb17["年份"], cb17["前10大城市占比%"], marker="^", lw=1.6, label="前10占比（基线）", color=C_TEAL)
ax1.plot(cb17["年份"], cb17["前20大城市占比%"], marker="d", lw=1.4, label="前20占比（基线）", color=C_GREY)
ax1.plot(cd17["年份"], cd17["第一大城市占比%"], ls="--", lw=1.6, color=C_ACC, alpha=0.7, label="第一大占比（去重）")
ax1.set_title("头部城市年度样本集中度（2017—2026）")
ax1.set_ylabel("占比（%）")
ax1.legend(fontsize=8)
ax1.grid(alpha=0.25)
ax2.plot(cb17["年份"], cb17["基尼系数_289城含零"], marker="o", lw=2, color=C_MAIN, label="基尼系数-基线（289城含零）")
ax2.plot(cd17["年份"], cd17["基尼系数_289城含零"], marker="s", lw=1.8, color=C_TEAL, label="基尼系数-跨文件去重")
ax2.set_title("城市间样本量基尼系数变化")
ax2.set_ylabel("基尼系数")
ax2.legend(fontsize=9)
ax2.grid(alpha=0.25)
fig.tight_layout()
savefig(fig, "fig06_annual_concentration_and_gini.png")

# 7. 2026 monthly national with vs without Sanya
m26_cols = [c for c in cm_b.columns if c.startswith("2026-")]
nat26_all = cm_b[m26_cols].sum(axis=0).values
sy26 = cm_b.loc["460200", m26_cols].values if "460200" in cm_b.index else np.zeros(len(m26_cols))
nat26_no_sy = nat26_all - sy26
fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(12, 5), gridspec_kw={"width_ratios": [1.35, 1]})
xs26 = np.arange(len(m26_cols))
ax1.bar(xs26 - 0.2, nat26_all, width=0.4, color=C_MAIN, label="全国289城2026月度（含三亚）")
ax1.bar(xs26 + 0.2, nat26_no_sy, width=0.4, color=C_TEAL, label="剔除三亚后月度样本")
ax1.set_xticks(xs26)
ax1.set_xticklabels([c[5:] + "月" for c in m26_cols], fontsize=8)
ax1.set_title("2026年逐月样本量：含三亚 vs 剔除三亚")
ax1.legend(fontsize=9)
ax1.grid(axis="y", alpha=0.25)

# top8 2026 cities share
top8_26 = ov.sort_values("2026年有效留言量", ascending=False).head(8)
labels8 = [name_by_id[c] for c in top8_26["城市ID"]] + ["其余城市合计"]
vals8 = top8_26["2026年有效留言量"].tolist() + [int(ov["2026年有效留言量"].sum()) - int(top8_26["2026年有效留言量"].sum())]
ax2.pie(vals8, labels=labels8, autopct="%1.1f%%", startangle=90, textprops={"fontsize": 8}, colors=plt.cm.Set3(np.linspace(0, 1, len(vals8))))
ax2.set_title("2026年样本城市份额饼图（基线）")
fig.tight_layout()
savefig(fig, "fig07_2026_monthly_with_without_sanya_and_shares.png")

# 8. Six-dim group dominance (largest city share in groups, baseline vs dedup for 6 dimensions top groups)
fig, axes = plt.subplots(3, 2, figsize=(13, 12))
dim_cn = {"city_size_group_4": "城市规模", "economic_group": "经济发展（人均GDP）", "income_group": "居民富裕（城镇收入）",
          "industry_structure_group": "产业结构", "population_structure_group": "人口结构", "region_official": "区域位置"}
col_map_back = {"城市规模": "city_size_group_4", "经济发展（人均GDP）": "economic_group", "居民富裕（城镇收入）": "income_group",
                "产业结构": "industry_structure_group", "人口结构": "population_structure_group", "区域位置": "region_official"}
dim_label_by_col = {"city_size_group_4": "城市规模", "economic_group": "人均GDP（经济发展水平）", "income_group": "城镇居民人均可支配收入",
                    "industry_structure_group": "产业结构", "population_structure_group": "人口结构", "region_official": "区域位置"}
for ax, (dcol, dtitle) in zip(axes.flat, dim_cn.items()):
    sub = sixdim_imp[(sixdim_imp["六维维度"] == dim_label_by_col[dcol]) & (sixdim_imp["统计视图"].isin(["A_基线统计资格全部样本", "B_跨文件归并去重样本"]))]
    piv = sub.pivot_table(index="分组名称", columns="统计视图", values="最大城市占比%", aggfunc="first").fillna(0)
    piv = piv.sort_values("A_基线统计资格全部样本", ascending=True)
    yp = np.arange(len(piv))
    ax.barh(yp + 0.18, piv["A_基线统计资格全部样本"], height=0.34, color=C_MAIN, label="基线最大城市占比%")
    ax.barh(yp - 0.18, piv["B_跨文件归并去重样本"], height=0.34, color=C_TEAL, label="跨文件去重最大城市占比%")
    ax.set_yticks(yp)
    ax.set_yticklabels(piv.index.tolist(), fontsize=9)
    ax.set_title(dtitle, fontsize=11)
    ax.set_xlabel("组内最大单城占组内留言比例（%）")
    ax.legend(fontsize=8, loc="lower right")
    ax.grid(axis="x", alpha=0.25)
fig.suptitle("六维各分组中最大单一城市对组内样本的主导程度（基线 vs 跨文件去重）", fontsize=14)
fig.tight_layout(rect=[0, 0.01, 1, 0.98])
savefig(fig, "fig08_sixdim_group_largest_city_dominance.png")

# 9. Leave-one-out impact top15 horizontal
loo_b = loo[loo["统计口径"].str.startswith("基线")].sort_values("剔除该城最大一级占比变化pp", ascending=False).head(15).iloc[::-1]
fig, ax = plt.subplots(figsize=(10, 6.5))
yp = np.arange(len(loo_b))
ax.barh(yp, loo_b["剔除该城最大一级占比变化pp"], color=[C_ACC if x in ("成都市", "杭州市", "青岛市") else C_MAIN for x in loo_b["城市名称"]])
ax.set_yticks(yp)
ax.set_yticklabels([f"{r['城市名称']}（最大影响:{r['受影响最大一级主题']}）" for _, r in loo_b.iterrows()], fontsize=9)
ax.set_xlabel("剔除该城市后全国一级主题占比最大变化幅度（个百分点）")
ax.set_title("单城市剔除对全国一级主题结构影响 Top15（基线留一法）")
ax.grid(axis="x", alpha=0.25)
savefig(fig, "fig09_leave_one_city_out_top15_impact.png", "注：成都样本权重仅3.35%，但因结构偏离度大对全国环境污染占比影响（1.29pp）居首，印证‘数据量异常与研究影响程度需分别评估’。")

# 10. Six priority cities 2025-2026 monthly (2x3) showing historical scarcity & where online adds
m25_cols = [c for c in cm_b.columns if c.startswith("20") and "-" in c and "2025-01" <= c <= "2026-11"]
fig, axes = plt.subplots(3, 2, figsize=(12, 9), sharex=True)
p6 = [("北京市", "110000"), ("上海市", "310000"), ("广州市", "440100"), ("深圳市", "440300"), ("天津市", "120000"), ("重庆市", "500000")]
for ax, (cn, cid) in zip(axes.flat, p6):
    vals = cm_b.loc[cid, m25_cols].values.astype(float)
    ax.bar(np.arange(len(m25_cols)), vals, color=C_MAIN, alpha=0.85)
    ax.set_title(cn, loc="left", fontsize=11, fontweight="bold")
    tidx = list(range(0, len(m25_cols), 3))
    ax.set_xticks(tidx)
    ax.set_xticklabels([m25_cols[i] for i in tidx], rotation=40, fontsize=7.5)
    ax.grid(axis="y", alpha=0.25)
fig.suptitle("六个重点城市历史库月度留言量（2025-01 至 2026-11，有效留言发生月口径）", fontsize=13)
fig.tight_layout(rect=[0, 0.01, 1, 0.97])
savefig(fig, "fig10_six_priority_cities_2025_2026_monthly.png", "注：北京/上海/天津/重庆主要为精选选登栏目而非全量12345；2026年6月后大幅回落源于历史档案采集在2026年5-6月整体截断，不代表真实诉求消失。")

# verify images non-blank via PIL
from PIL import Image
bad = []
for fn in sorted(os.listdir(CDIR)):
    if not fn.endswith(".png"):
        continue
    p = os.path.join(CDIR, fn)
    im = Image.open(p).convert("L")
    arr = np.asarray(im)
    std = float(arr.std())
    if std < 2.0:
        bad.append((fn, std))
print("CHART QA: total png =", len([x for x in os.listdir(CDIR) if x.endswith('.png')]), "low-std suspicious =", bad)
