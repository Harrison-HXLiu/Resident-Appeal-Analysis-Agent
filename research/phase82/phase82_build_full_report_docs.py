#!/usr/bin/env python3
"""Phase 8.2 — full-data national report + all-city briefs + Excel facts (v3_r16 full release).

Uses the same layout/style and corrected wording as phase82_build_report_docs.py, but all topic
statistics come from FULL_REPORT_ANALYTICS_V1.json (full merged v3_r16 product facts), never the
100k sample analytics. Outputs isolated under full_reports_v3/reports; never overwrites 12/18 archive.
"""
from __future__ import annotations

import argparse
import hashlib
import json
import sys
import time
from pathlib import Path

import numpy as np
import pandas as pd
import pyarrow.parquet as pq
from reportlab.lib.styles import ParagraphStyle
from reportlab.lib.units import cm
from reportlab.platypus import Image, Spacer

SCRIPT_DIR = Path(__file__).resolve().parent
sys.path.insert(0, str(SCRIPT_DIR))
import phase82_build_report_docs as base  # noqa: E402


def fmt_num(v, nd=2, suffix=""):
    if v is None:
        return "—"
    try:
        if pd.isna(v):
            return "—"
        return f"{float(v):.{nd}f}{suffix}"
    except Exception:
        return "—"


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--analytics-dir", default="/root/autodl-tmp/rads/outputs/phase82/full_reports_v3/analytics")
    ap.add_argument("--out", default="/root/autodl-tmp/rads/outputs/phase82/full_reports_v3/reports")
    ap.add_argument("--max-brief-cities", type=int, default=0, help="0 = all cities in analytics facts")
    args = ap.parse_args()
    AN = Path(args.analytics_dir); OUT = Path(args.out); OUT.mkdir(parents=True, exist_ok=True)
    CHARTS = OUT / "charts"; CHARTS.mkdir(parents=True, exist_ok=True)
    base.CHARTS = CHARTS
    t0 = time.time()
    j = json.loads((AN / "FULL_REPORT_ANALYTICS_V1.json").read_text(encoding="utf-8"))
    sc = j["scope"]; ov = j["overview"]; re_ = j["response_efficiency"]
    l1 = pd.read_csv(AN / "L1_DIST_ALL.csv")
    l2 = pd.read_csv(AN / "L2_DIST_ALL.csv")
    l1_name = dict(zip(l1["name"], l1["name_cn"]))
    top_l1 = ov["l1_distribution"]; top20_l2 = ov["top20_l2"]
    reg = pd.read_csv(AN / "L1_BY_REGION.csv"); reg_main = reg[reg["region"].isin(["东部", "中部", "西部", "东北"])].copy()
    sz = pd.read_csv(AN / "L1_BY_CITY_SIZE.csv"); sz_main = sz[sz["city_size_group"] != "UNKNOWN"].copy()
    order_sz = [x for x in ["超大城市", "特大城市", "Ⅰ型大城市", "Ⅱ型大城市", "中等城市", "Ⅰ型小城市", "Ⅱ型小城市"] if x in set(sz_main["city_size_group"])]
    sz_main = sz_main.set_index("city_size_group").reindex(order_sz).reset_index()
    gdpq = pd.read_csv(AN / "L1_BY_GDP_QUARTILE.csv"); incq = pd.read_csv(AN / "L1_BY_INCOME_QUARTILE.csv")
    per = pd.read_csv(AN / "L1_BY_PERIOD.csv")
    per = per[pd.notna(per["period"]) & (~per["period"].astype(str).str.strip().isin(["nan", "NaN", ""]))].copy()
    yr = pd.read_csv(AN / "L1_BY_YEAR.csv")
    top6_ids = [x["l1_id"] for x in top_l1[:6]]

    def reg_val(regname, lid):
        v = reg_main.loc[reg_main["region"] == regname, lid]
        return float(v.iloc[0]) if len(v) and pd.notna(v.iloc[0]) else 0.0

    def sz_val(g, lid):
        v = sz_main.loc[sz_main["city_size_group"] == g, lid]
        return float(v.iloc[0]) if len(v) and pd.notna(v.iloc[0]) else 0.0

    def qval(qdf, grp, lid):
        v = qdf.loc[qdf["_q"] == grp, lid]
        return float(v.iloc[0]) if len(v) and pd.notna(v.iloc[0]) else 0.0

    def per_val(p, lid):
        v = per.loc[per["period"] == p, lid]
        return float(v.iloc[0]) if len(v) and pd.notna(v.iloc[0]) else 0.0

    # charts
    f1 = base.chart_barh([f"{x['l1_name']}" for x in top_l1], [x["share_pct"] for x in top_l1], "fig1_l1_distribution.png",
                         f"图1  一级领域分布（全量主题有效记录，n={ov['rows']:,}）")
    f2 = base.chart_barh([x["l2_name"] for x in top20_l2[:15]][::-1], [x["share_pct"] for x in top20_l2[:15]][::-1], "fig2_top15_l2.png",
                         f"图2  前15个二级事项分布（全量主题有效记录，n={ov['rows']:,}）", figsize=(7.2, 5.2))
    fig, ax = base.plt.subplots(figsize=(7.4, 3.6), dpi=150)
    xs = np.arange(len(top6_ids)); w = 0.2
    for i, (_, r) in enumerate(reg_main.iterrows()):
        ax.bar(xs + (i - 1.5) * w, [float(r.get(k, 0) or 0) for k in top6_ids], width=w, label=str(r["region"]), color=["#2F2F2F", "#6E6E6E", "#9A9A9A", "#C4C4C4"][i])
    ax.set_xticks(xs); ax.set_xticklabels([l1_name.get(k, k) for k in top6_ids], fontsize=8.5)
    ax.set_ylabel("占比（%）", fontsize=8.5); ax.set_title("图3  四大区域一级领域结构对比（全量主题有效记录）", fontsize=10, loc="left")
    ax.legend(fontsize=7.5, frameon=False, ncol=4); ax.tick_params(axis="y", labelsize=8)
    for s in ["top", "right"]:
        ax.spines[s].set_visible(False)
    ax.grid(axis="y", color="#E3E3E3", linewidth=0.5); ax.set_axisbelow(True)
    fig.tight_layout(); fig.savefig(CHARTS / "fig3_region_structure.png", facecolor="white"); base.plt.close(fig)
    yr2 = yr[pd.to_numeric(yr["year_i"], errors="coerce") >= 2017].copy()
    fig, ax = base.plt.subplots(figsize=(7.4, 3.2), dpi=150)
    for k in ["L05", "L01", "L09", "L17", "L08", "L03"]:
        if k in yr2.columns:
            ax.plot(yr2["year_i"].astype(float), pd.to_numeric(yr2[k], errors="coerce"), marker="o", markersize=2.5, linewidth=1.2, label=l1_name.get(k, k))
    ax.set_title("图4  主要一级领域占比的年度变化（2017–2026，全量主题有效记录）", fontsize=10, loc="left")
    ax.set_ylabel("占比（%）", fontsize=8.5); ax.tick_params(labelsize=8)
    ax.legend(fontsize=7.2, frameon=False, ncol=3)
    for s in ["top", "right"]:
        ax.spines[s].set_visible(False)
    ax.grid(axis="y", color="#E3E3E3", linewidth=0.5); ax.set_axisbelow(True)
    fig.tight_layout(); fig.savefig(CHARTS / "fig4_year_trend.png", facecolor="white"); base.plt.close(fig)

    # ============ NATIONAL REPORT ============
    st = []
    P = base.P; tbl = base.tbl; body = base.body; small = base.small; h1 = base.h1; h2 = base.h2; cap = base.cap; bullet = base.bullet; FRAME_W = base.FRAME_W
    st.append(P("全国居民诉求研究报告", base.title_s))
    st.append(P("基于全量去重候选重扫（v3_r16）与全量正式历史回应记录（正式数据版）", base.sub_s))
    st.append(P(f"数据版本：Phase 8.2 全量数据版 v3_r16 ｜ 主题标签：18 个一级领域 / 158 个二级事项（研究版 V0.1） ｜ 报告生成：{time.strftime('%Y年%m月%d日')}", base.sub_s))
    scope_txt = (
        f"数据范围说明：本报告主题统计基于 Phase 8.2 全量数据产品。正式历史身份 {sc['identity_rows']:,} 条（去重入库排除 {sc['duplicate_ingestion_rows']:,} 条，统计有效 {sc['statistics_eligible_rows']:,} 条）；"
        f"去重候选池 {sc['candidate_pool_rows']:,} 条经 PID 与精确 content_hash 去重继承回映至 {sc['matched_rows']:,} 条正式历史身份（直连 {sc.get('matched_direct_rows')} 条、继承 {sc.get('matched_inherited_rows')} 条；未匹配 {sc.get('unmatched_rows')} 条不强行填补）；"
        f"主题有效记录（v3_status=ok 且统计有效）{ov['rows']:,} 条，覆盖 {ov['cities']:,} 个报告城市、{sc.get('quarters')} 个季度及 {ov['l1_active']} 个一级、{ov['l2_active']} 个二级事项。主题标签为 Qwen3.5-9B v3_r16 约束式推理 AI 参考结果（非人工金标），与早期 10 万条研究样本及旧版 199 万 Tokenizer 缺陷预测均不混用。"
        f"回应效率基于全部 {re_['all_current']['rows']:,} 条正式历史留言的时间字段（单一回复时间字段，指标统一命名为“已记录回复时间差”）。城市画像使用 289 城社会经济属性数据库 V94。"
    )
    st.append(P(scope_txt, small))
    st.append(P("摘要", h1))
    top5_l1 = top_l1[:5]
    top5_l2 = top20_l2[:5]
    l1_abs = "、".join(f"{x['l1_name']}（{x['share_pct']:.2f}%）" for x in top5_l1)
    l2_abs = "、".join(f"{x['l2_name']}（{x['share_pct']:.2f}%）" for x in top5_l2)
    acd = re_["all_current"]; du = acd["duration"]; wr = acd["window_reply_rates"]
    def wget(k):
        for kk in (f"reply_within_{k}d", k, f"{k}d", str(k).replace("reply_within_", "")):
            if kk in wr:
                return float(wr[kk])
        return 0.0
    st.append(P(
        f"本报告围绕居民政策诉求的领域结构、具体事项、区域与城市类型差异、时期变化、政府回应特征及四维属性展开分析。全量主题有效记录中，{l1_abs}位居一级领域前五；二级事项中，{l2_abs}较为突出。"
        f"区域与城市类型差异明显：西部地区住房及服务（{reg_val('西部', 'L01'):.2f}%）和交通出行（{reg_val('西部', 'L05'):.2f}%）占比为四大区域最高，东部地区劳动就业与收入（{reg_val('东部', 'L09'):.2f}%）和城市管理（{reg_val('东部', 'L03'):.2f}%）占比最高，东北地区公用事业（{reg_val('东北', 'L04'):.2f}%）占比最高，其住房及服务（{reg_val('东北', 'L01'):.2f}%）和劳动就业与收入（{reg_val('东北', 'L09'):.2f}%）并非最高；不同城市规模组在交通出行、城市管理、生态环境和劳动就业等领域结构差异明显。"
        f"政府回应方面，全量正式历史留言中约{acd['reply_coverage_pct']:.2f}%的记录具有可用回复时间，已记录回复时间差的中位数为{du['median_days']:.2f}天，P75为{du['p75_days']:.2f}天，P90为{du['p90_days']:.2f}天；在具备完整30天观察窗口的留言中，约{wget('30'):.2f}%已观察到回复。四维属性中，诉求性质与情感倾向按全量属性批次实际覆盖展示，回应方式仅展示真实研究样本范围，均不代表人工金标或全国完整分布。"
    ))
    # 1 overall
    st.append(P("一、居民政策诉求总体分析", h1))
    t_rows = [[i + 1, x["l1_name"], f"{x['count']:,}", base.pct2(x['share_pct'])] for i, x in enumerate(top_l1)]
    st.append(tbl(["排序", "一级领域", "记录数", "占比（%）"], t_rows, [1.6 * cm, 7.0 * cm, 3.6 * cm, 3.4 * cm]))
    st.append(P("注：占比为全量主题有效记录内占比；AI 参考标签，非人工金标。", small))
    st.append(Image(str(f1), width=FRAME_W, height=FRAME_W * (0.32 * 18 + 1.2) / 7.2))
    st.append(P("图1  一级领域总体分布", cap))
    st.append(P(f"从一级领域看，{top5_l1[0]['l1_name']}、{top5_l1[1]['l1_name']}、{top5_l1[2]['l1_name']}、{top5_l1[3]['l1_name']}、{top5_l1[4]['l1_name']}构成全量主题有效记录中最主要的五个领域，合计占{sum(x['share_pct'] for x in top5_l1):.2f}%。"))
    s15 = sum(x["share_pct"] for x in top20_l2[:15]); s20 = sum(x["share_pct"] for x in top20_l2)
    st.append(P(f"二级事项层面，{top5_l2[0]['l2_name']}、{top5_l2[1]['l2_name']}、{top5_l2[2]['l2_name']}、{top5_l2[3]['l2_name']}、{top5_l2[4]['l2_name']}位居前五，前15个二级事项合计占比{s15:.2f}%（前20个合计{s20:.2f}%），呈现“头部相对集中、长尾分布广泛”的特征。固定体系共158个二级事项，全量模型覆盖{ov['l2_active']}个二级事项；次要标签仅保留在数据层作探索性研究信息，不参与主要议题统计与排名。"))
    l2rows = [[i + 1, x["l2_name"], f"{x['count']:,}", base.pct2(x["share_pct"])] for i, x in enumerate(top20_l2[:15])]
    st.append(tbl(["排序", "二级事项", "记录数", "占比（%）"], l2rows, [1.6 * cm, 7.0 * cm, 3.6 * cm, 3.4 * cm]))
    st.append(Spacer(1, 6))
    st.append(Image(str(f2), width=FRAME_W, height=FRAME_W * 5.2 / 7.2))
    st.append(P("图2  前15个二级事项分布", cap))
    # 2 structure
    st.append(P("二、不同结构特征分析对比", h1))
    st.append(P("（一）区域结构对比", h2))
    rrows = []
    for _, r in reg_main.iterrows():
        rrows.append([r["region"], f"{int(r['n']):,}"] + [f"{float(r.get(k, 0) or 0):.2f}" for k in top6_ids])
    st.append(tbl(["区域", "记录数"] + [l1_name.get(k, k) for k in top6_ids], rrows, [2.0 * cm, 2.2 * cm] + [1.85 * cm] * 6))
    st.append(Spacer(1, 4))
    st.append(Image(str(CHARTS / "fig3_region_structure.png"), width=FRAME_W, height=FRAME_W * 3.6 / 7.4))
    st.append(P("图3  四大区域一级领域结构对比", cap))
    st.append(P(f"分区域看，四大区域在头部领域上既有共性也有差异。西部地区住房及服务（{reg_val('西部', 'L01'):.2f}%）和交通出行（{reg_val('西部', 'L05'):.2f}%）占比为四大区域最高；东部地区劳动就业与收入（{reg_val('东部', 'L09'):.2f}%）和城市管理（{reg_val('东部', 'L03'):.2f}%）占比最高；中部地区教育（{reg_val('中部', 'L06'):.2f}%）占比最高，住房及服务（{reg_val('中部', 'L01'):.2f}%）和劳动就业与收入（{reg_val('中部', 'L09'):.2f}%）也处于较高水平；东北地区公用事业（{reg_val('东北', 'L04'):.2f}%）占比显著高于其他区域，其住房及服务（{reg_val('东北', 'L01'):.2f}%）低于西部和中部，劳动就业与收入（{reg_val('东北', 'L09'):.2f}%）为四大区域中最低。"))
    st.append(P("（二）城市规模分组对比", h2))
    srows = []
    for _, r in sz_main.iterrows():
        srows.append([r["city_size_group"], f"{int(r['n']):,}"] + [f"{float(r.get(k, 0) or 0):.2f}" for k in top6_ids])
    st.append(tbl(["城市规模组", "记录数"] + [l1_name.get(k, k) for k in top6_ids], srows, [2.3 * cm, 2.0 * cm] + [1.83 * cm] * 6))
    st.append(P("注：城市规模组取自 V94 城市属性数据库的 2022 年城区人口分组；UNKNOWN 组未列入表内，完整口径见附表。", small))
    if len(sz_main) >= 4:
        st.append(P(f"城市规模组之间呈现明显结构差异。超大城市在交通出行（{sz_val('超大城市','L05'):.2f}%）、城市管理（{sz_val('超大城市','L03'):.2f}%）、生态环境（{sz_val('超大城市','L10'):.2f}%）和市场监管与消费维权（{sz_val('超大城市','L12'):.2f}%）上的占比为各规模组最高；但其政务服务占比为{sz_val('超大城市','L17'):.2f}%，低于特大城市（{sz_val('特大城市','L17'):.2f}%）、Ⅰ型大城市（{sz_val('Ⅰ型大城市','L17'):.2f}%）和中等城市（{sz_val('中等城市','L17'):.2f}%）等组，不宜概括为超大城市政务服务诉求高占比。Ⅰ型大城市劳动就业与收入占比为{sz_val('Ⅰ型大城市','L09'):.2f}%，中等城市为{sz_val('中等城市','L09'):.2f}%，均高于超大城市（{sz_val('超大城市','L09'):.2f}%）；中等城市与Ⅰ型小城市在住房及服务（{sz_val('中等城市','L01'):.2f}%、{sz_val('Ⅰ型小城市','L01'):.2f}%）和公用事业（{sz_val('中等城市','L04'):.2f}%、{sz_val('Ⅰ型小城市','L04'):.2f}%）方面高于超大城市（{sz_val('超大城市','L01'):.2f}%、{sz_val('超大城市','L04'):.2f}%）。V94 属性缺失的城市保持“缺失/未分组”，不做推断填充。"))
    st.append(P("（三）城市经济属性分组对比（V94）", h2))
    n_gdp = int(gdpq.loc[gdpq["_q"].isin(["Q1低", "Q2中低", "Q3中高", "Q4高"]), "n"].sum())
    n_gdp_miss = int(gdpq.loc[gdpq["_q"] == "缺失", "n"].sum())
    n_inc = int(incq.loc[incq["_q"].isin(["Q1低", "Q2中低", "Q3中高", "Q4高"]), "n"].sum())
    st.append(P(f"按 V94 人均 GDP 四分位分组（有效 {n_gdp:,} 条，指标缺失 {n_gdp_miss:,} 条保持缺失）：Q1低组在政务服务（{qval(gdpq,'Q1低','L17'):.2f}%）、社会保障与社会救助（{qval(gdpq,'Q1低','L08'):.2f}%）和公用事业（{qval(gdpq,'Q1低','L04'):.2f}%）上占比较高；Q2中低组劳动就业与收入（{qval(gdpq,'Q2中低','L09'):.2f}%）较高；Q3中高组交通出行（{qval(gdpq,'Q3中高','L05'):.2f}%）、城市管理（{qval(gdpq,'Q3中高','L03'):.2f}%）和生态环境（{qval(gdpq,'Q3中高','L10'):.2f}%）较突出；Q4高组住房及服务（{qval(gdpq,'Q4高','L01'):.2f}%）与市场监管和消费维权（{qval(gdpq,'Q4高','L12'):.2f}%）占比最高。"))
    st.append(P(f"按城镇居民人均可支配收入四分位分组（有效 {n_inc:,} 条）：Q1低组住房及服务（{qval(incq,'Q1低','L01'):.2f}%）、公用事业（{qval(incq,'Q1低','L04'):.2f}%）与教育（{qval(incq,'Q1低','L06'):.2f}%）占比较高；Q2中低组政务服务（{qval(incq,'Q2中低','L17'):.2f}%）最高；Q3中高组劳动就业与收入（{qval(incq,'Q3中高','L09'):.2f}%）、社会保障与社会救助（{qval(incq,'Q3中高','L08'):.2f}%）与住房及服务（{qval(incq,'Q3中高','L01'):.2f}%）突出；Q4高组交通出行（{qval(incq,'Q4高','L05'):.2f}%）、城市管理（{qval(incq,'Q4高','L03'):.2f}%）与市场监管和消费维权（{qval(incq,'Q4高','L12'):.2f}%）占比最高。经济分组差异仅反映数据内结构特征，受城市规模、平台来源与样本构成影响，不宜直接作因果解释。"))
    st.append(P("（四）时期变化", h2))
    prows = []
    for _, r in per.iterrows():
        prows.append([r["period"], f"{int(r['n']):,}"] + [f"{float(r.get(k, 0) or 0):.2f}" for k in top6_ids])
    st.append(tbl(["时期", "记录数"] + [l1_name.get(k, k) for k in top6_ids], prows, [2.4 * cm, 2.0 * cm] + [1.82 * cm] * 6))
    st.append(P(f"分时期看，2020–2022年住房及服务占比为{per_val('2020-2022','L01'):.2f}%、教育为{per_val('2020-2022','L06'):.2f}%；2023–2026年住房及服务为{per_val('2023-2026','L01'):.2f}%、教育为{per_val('2023-2026','L06'):.2f}%；交通出行（{per_val('2020-2022','L05'):.2f}%→{per_val('2023-2026','L05'):.2f}%）、政务服务（{per_val('2020-2022','L17'):.2f}%→{per_val('2023-2026','L17'):.2f}%）、城市管理（{per_val('2020-2022','L03'):.2f}%→{per_val('2023-2026','L03'):.2f}%）和社会保障与社会救助（{per_val('2020-2022','L08'):.2f}%→{per_val('2023-2026','L08'):.2f}%）占比发生变化，劳动就业与收入2023–2026年为{per_val('2023-2026','L09'):.2f}%。"))
    st.append(Spacer(1, 4))
    st.append(Image(str(CHARTS / "fig4_year_trend.png"), width=FRAME_W, height=FRAME_W * 3.2 / 7.4))
    st.append(P("图4  主要一级领域占比的年度变化（2017–2026）", cap))
    # 3 response
    st.append(P("三、政府回应与诉求办理情况", h1))
    st.append(P(f"本部分基于全部 {re_['all_current']['rows']:,} 条正式历史留言的时间字段进行确定性统计，不使用模型猜测时间。由于数据仓库每条留言仅有一个回复时间字段，无法区分首次回复与最新回复，因此统一将指标命名为“已记录回复时间差”。留言发布时间有效覆盖率{acd['msg_coverage_pct']:.2f}%，回复时间原始覆盖率{acd['reply_coverage_pct']:.2f}%，无可用回复（缺失、无效或未来日期异常）的记录占{acd['no_usable_reply_pct']:.2f}%；缺失回复时间不视为零回应。"))
    wr = acd["window_reply_rates"]
    def wrv(k):
        return wr.get(k, wr.get(k.replace("d", ""), wr.get(str(k).replace("reply_within_", ""), 0)))
    st.append(P(f"在已回复且时间有效的样本中（剔除未来日期与{acd['negative_rows']:,}条负时差异常记录），已记录回复时间差的样本量为{du['n']:,}条，中位数{du['median_days']:.2f}天，P75为{du['p75_days']:.2f}天，P90为{du['p90_days']:.2f}天，均值{du['mean_days']:.2f}天；1天以内占{du['within_1d_pct']:.2f}%，7天以内占{du['within_7d_pct']:.2f}%，30天以内占{du['within_30d_pct']:.2f}%，当日回复占{du['zero_day_pct']:.2f}%。不同精度记录已分别处理：日期级时间仅做天级比较，不推断小时级差异。"))
    st.append(P(f"针对近期留言的右删失问题，按观察窗口设置分母：在具备完整观察窗口的留言中，1天内已观察到回复的比例为{wget('1'):.2f}%，3天内为{wget('3'):.2f}%，7天内为{wget('7'):.2f}%，30天内为{wget('30'):.2f}%，90天内为{wget('90'):.2f}%。尚未观察到回复的近期留言不作为零时长处理，而是按右删失记录单列。"))
    st.append(P("分城市看，在有效时长样本不少于1,000条的城市中，已记录回复时间差中位数较短的城市包括" + "、".join(f"{x['city']}（{x['median_days']:.2f}天）" for x in re_["fastest_cities_median_days"][:3]) + "；中位数较长的城市包括" + "、".join(f"{x['city']}（{x['median_days']:.2f}天）" for x in re_["slowest_cities_median_days"][:3]) + "。城市间差异既与各地平台回复机制、办理流程有关，也受行业构成和样本结构影响，不能直接等同于实际办理质量。"))
    # 4 attributes
    st.append(P("四、四维属性研究进展", h1))
    ao = j.get("attributes_overview") or {}
    dims = ao.get("dimensions") or {}
    ats = j.get("attributes") or {}
    if dims:
        for key, label in (("nature", "诉求性质"), ("sentiment", "情感倾向"), ("response_efficiency", "政府回应效率"), ("response_mode", "政府回应方式")):
            dim = dims.get(key, {})
            scope_lab = dim.get("data_scope_label") or dim.get("scope") or ""
            st.append(P(f"{label}：{dim.get('metric_name') or dim.get('coverage') or '按实际数据范围展示'}；数据范围：{scope_lab}。"))
    else:
        st.append(P("四维属性保留诉求性质、情感倾向、政府回应效率、政府回应方式四个维度，均按实际数据范围展示，AI 参考结果非人工金标。"))
    st.append(P("情感倾向仅描述针对具体事项和公共服务的评价表达，不用于推断居民个人政治态度或心理状态；尚未完成全国推理的属性明确展示实际数据范围，不用试标比例填充全国看板；回应方式仅保留实际研究样本范围。"))
    # 5 recommendations
    st.append(P("五、对策建议", h1))
    st.append(P(f"一是聚焦头部领域与高频事项，提升治理精准度。围绕{top5_l1[0]['l1_name']}、{top5_l1[1]['l1_name']}、{top5_l1[2]['l1_name']}、{top5_l1[3]['l1_name']}、{top5_l1[4]['l1_name']}等主要领域，以及{top5_l2[0]['l2_name']}、{top5_l2[1]['l2_name']}、{top5_l2[2]['l2_name']}等高频二级事项，建立事项级责任清单与办理时限标准，减少跨部门推诿。"))
    st.append(P(f"二是实施差异化区域与城市类型策略。针对西部地区住房及服务（{reg_val('西部', 'L01'):.2f}%）和交通出行（{reg_val('西部', 'L05'):.2f}%）占比较高、东部地区劳动就业与收入（{reg_val('东部', 'L09'):.2f}%）和城市管理（{reg_val('东部', 'L03'):.2f}%）占比较高、东北地区公用事业（{reg_val('东北', 'L04'):.2f}%）较为集中的特征，分别强化住房保障与公共交通供给、就业支持与城市精细化管理、公用事业保障；针对超大城市在城市管理（{sz_val('超大城市','L03'):.2f}%）、生态环境（{sz_val('超大城市','L10'):.2f}%）和交通出行（{sz_val('超大城市','L05'):.2f}%）方面的突出诉求，优化“一网通办”和城市精细化管理；针对中小城市在住房及服务、公用事业等方面的诉求，补齐公共服务短板。"))
    st.append(P("三是提升政府回应质量与时效透明度。在保持较高回复覆盖率的基础上，重点关注已记录回复时间差较长的领域与城市，区分“已受理”“已转办”“已采取措施”等不同回应方式，避免以程序性回复替代实质办理；对近期尚未观察到回复的留言按右删失处理，完善催办和回访机制。"))
    st.append(P("四是完善数据治理与标签体系动态评估。持续监测标签覆盖率、低支持类别与次要议题识别能力；对缺失的城市属性指标保持“缺失”标注，不推断填充；所有统计与模型结果按数据版本和口径统一发布。"))
    # method
    st.append(P("方法与数据说明", h1))
    st.append(P(
        f"1. 数据范围：主题结构基于全量数据产品（正式历史身份 {sc['identity_rows']:,} 条；统计有效 {sc['statistics_eligible_rows']:,} 条；主题有效 {ov['rows']:,} 条；去重候选池 {sc['candidate_pool_rows']:,} 条；回映正式身份 {sc['matched_rows']} 条，其中 PID 直连 {sc.get('matched_direct_rows')}、content_hash 去重继承 {sc.get('matched_inherited_rows')}，未匹配 {sc.get('unmatched_rows')} 条保持 not_in_rescan_pool 不强行填补）。\n"
        f"2. 分类标签：主题统计使用 Qwen3.5-9B v3_r16 约束式推理输出（AI 参考，非人工金标）；固定体系 18 个一级领域 / 158 个二级事项；全量主题有效记录覆盖 {ov['l1_active']} 个一级、{ov['l2_active']} 个二级事项；次要议题仅保留在数据层作探索性信息，不参与主要议题统计与排名；不混入旧版 199 万 Tokenizer 缺陷预测或 10 万条阶段研究样本。\n"
        f"3. 回应效率：基于全部 {re_['all_current']['rows']:,} 条正式历史留言，确定性计算“已记录回复时间差”；观察截止按原审计口径；负时差、未来日期、无效状态分别单列；观察窗口回复率以具备完整对应观察窗口的留言为分母；缺失回复时间不视为零回应。\n"
        f"4. 城市属性：V94 数据库覆盖 289 个城市，缺失指标不填充；未纳入 V94 且来源地理字段缺失的少数城市仅按官方行政区划补全省/区域并明确标注。\n"
        f"5. 四维属性：诉求性质与情感倾向按实际批次覆盖范围展示，回应方式仅保留真实研究样本范围；详见产品属性总览与专项报告。本报告不展示居民原文，城市简报采用议题级聚合统计。"
    , bullet))
    st.append(P("附表：二级事项 Top20（完整表见随附 Excel）", h2))
    rows = [[i + 1, x["l2_name"], f"{x['count']:,}", base.pct2(x["share_pct"])] for i, x in enumerate(top20_l2)]
    st.append(tbl(["排序", "二级事项", "记录数", "占比（%）"], rows, [1.6 * cm, 7.0 * cm, 3.6 * cm, 3.4 * cm]))
    nat_pdf = OUT / "全国居民诉求研究报告_PHASE82_V3_FULL.pdf"
    base.build_pdf(nat_pdf, st)
    print("full national report built", flush=True)

    # ============ CITY BRIEFS (all cities in full analytics) ============
    title_b = ParagraphStyle("tb", parent=base.title_s, fontSize=17, leading=23, spaceAfter=5)
    sub_b = ParagraphStyle("subb", parent=base.sub_s, fontSize=9.8, leading=13.5, spaceAfter=8)
    h1_b = ParagraphStyle("h1b", parent=base.h1, fontSize=12.4, leading=17, spaceBefore=5, spaceAfter=2)
    bullet_b = ParagraphStyle("bb", parent=base.bullet, fontSize=9.6, leading=15, spaceAfter=2)
    cbj = j["city_briefs"]; facts = cbj["facts"]
    cities = cbj["cities"]
    if args.max_brief_cities and args.max_brief_cities > 0:
        cities = cities[: args.max_brief_cities]
    built = []
    for idx, city in enumerate(cities):
        f = facts[city]
        st = []
        st.append(P(f"{city}居民诉求城市简报", title_b))
        lowcov = " ｜ 低覆盖提示（主题有效记录少于800条，统计仅作方向性参考）" if f.get("all_topic_rows", f.get("sample_rows", 0)) < 800 else ""
        prov_disp = f.get("province") or "—"
        st.append(P(f"所属省份：{prov_disp} ｜ 主题有效记录：{f.get('all_topic_rows', f.get('sample_rows', 0)):,}条 ｜ 近期窗口：{f['recent_window']}（{f['recent_rows']:,}条） ｜ 数据版本：Phase 8.2 全量 v3_r16{lowcov}", sub_b))
        st.append(P("（一）城市画像", h1_b))
        va = f.get("v94_attributes", {}) or {}
        def _yr(v):
            try:
                return f"（{int(float(v))}年）" if v is not None and str(v) not in ("", "nan", "None") else ""
            except Exception:
                return ""
        def _sz(v):
            return "—（未分组）" if v in (None, "UNKNOWN", "", "nan") else str(v)
        def _res(v):
            return {"YES": "是（列入2013资源型城市名单）", "NOT_IN_2013_LIST": "否（未列入2013名单）"}.get(str(v), "—" if v is None else str(v))
        arows = [
            ["所属区域", str(va.get("region_official", "—"))],
            ["城区人口（2022，万人）", base.fmt_money(va.get("urban_population_2022"))],
            ["城市规模组（2022）", _sz(va.get("city_size_group_2022"))],
            ["地区生产总值GDP（亿元）", base.fmt_money(va.get("gdp_yi")) + _yr(va.get("gdp_yi_year"))],
            ["人均GDP（元）", base.fmt_money(va.get("gdp_per_capita_yuan")) + _yr(va.get("gdp_per_capita_yuan_year"))],
            ["城镇居民人均可支配收入（元）", base.fmt_money(va.get("urban_income_yuan")) + _yr(va.get("urban_income_yuan_year"))],
            ["常住人口（万人）", base.fmt_money(va.get("permanent_pop_wan")) + _yr(va.get("permanent_pop_wan_year"))],
            ["城镇化率（%）", (fmt_num(va.get("urbanization_rate"), 1) if fmt_num(va.get("urbanization_rate"), 1) != "—" else "—") + _yr(va.get("urbanization_rate_year"))],
            ["资源型城市（2013名单）", _res(va.get("resource_city_2013"))],
            ["主题有效记录 / 近期窗口记录", f"{f.get('all_topic_rows', 0):,}条 / {f.get('recent_rows', 0):,}条"],
        ]
        st.append(tbl(["指标", "取值"], arows, [5.2 * cm, 10.8 * cm]))
        _geo_note = "注：城市画像指标来自289城官方社会经济属性数据库V94，仅使用真实来源与统计年度，未获取的指标显示为“—”，不做推断填充。"
        if f.get("geo_source") == "official_fallback":
            _geo_note += f" {city}未纳入V94数据库且原研究样本地理字段为UNKNOWN；所属省份与区域按官方行政区划补全（{f.get('province', '—')}，{va.get('region_official', '—')}），其他经济人口指标保持缺失，不做推断填充。"
        st.append(P(_geo_note, small))
        st.append(P("（二）最关注十大问题", h1_b))
        t10 = f.get("top10_l2", [])
        if t10:
            r10 = [[x["rank"], x["l2_name"], str(x["l1_name"]), f"{x['count']:,}", f"{x['share_pct']:.2f}"] for x in t10]
            st.append(tbl(["排序", "二级事项", "所属一级领域", "记录数", "占比（%）"], r10, [1.4 * cm, 6.4 * cm, 3.6 * cm, 1.8 * cm, 2.0 * cm]))
            st.append(P(f"注：以上为该城市近期窗口（{f['recent_window']}）主题有效记录内的二级事项分布，反映数据内相对关注度；全量模型 v3_r16，AI 参考标签非人工金标。", small))
            cf = base.chart_barh([x["l2_name"] for x in t10][::-1], [x["share_pct"] for x in t10][::-1], f"brief_{city}_top10_l2.png", f"{city} 最关注十大二级事项（{f['recent_window']}，n={f['recent_rows']:,}）", figsize=(7.2, 4.0))
            st.append(Image(str(cf), width=FRAME_W, height=FRAME_W * 2.6 / 7.2))
            st.append(P(f"图   {city}最关注十大二级事项", cap))
        else:
            st.append(P("该城市暂无达到报告生成条件的主题有效记录，暂不展示十大事项。", small))
        st.append(P("（三）本市特色", h1_b))
        _feat = f.get("features_over_represented", []) + f.get("features_under_represented", [])
        if _feat:
            st.append(P("以下差异为相对参考均值（45个城市分层样本城市等权平均，仅用于样本内城市比较，不代表全国正式均值）的百分点差异：", small))
        for x in f.get("features_over_represented", []):
            st.append(P(f"{city}在“{x['l2_name']}”事项上占比高出{x['diff_pp']:.2f}个百分点（本市{x['city_share_pct']:.2f}%，参考均值{x['ref45_equal_weight_pct']:.2f}%，记录{x['count']}条）。", bullet_b))
        for x in f.get("features_under_represented", []):
            st.append(P(f"{city}在“{x['l2_name']}”事项上占比低{abs(x['diff_pp']):.2f}个百分点（本市{x['city_share_pct']:.2f}%，参考均值{x['ref45_equal_weight_pct']:.2f}%，记录{x['count']}条）。", bullet_b))
        st.append(P("注：参考均值为45个城市分层样本（S80K）覆盖城市的等权平均（基于全量主题统计），参考城市清单见全国报告数据附表；该均值仅用于样本内城市间比较，不代表全国正式均值。", small))
        st.append(P("（四）典型市民声音", h1_b))
        st.append(P("本简报不引用居民原始留言，仅以议题级聚合统计呈现居民关注重点，详见“最关注十大问题”与“本市特色”部分。"))
        st.append(P("（五）年度变化（2024–2025）", h1_b))
        ch = f.get("change_2025_vs_2024_l1", [])
        if ch:
            cr = [[x["l1_name"], f"{x['share_2024_pct']:.2f}", f"{x['share_2025_pct']:.2f}", f"{x['change_pp']:+.2f}"] for x in ch]
            st.append(tbl(["一级领域", "2024年占比（%）", "2025年占比（%）", "变动（百分点）"], cr, [5.2 * cm, 3.4 * cm, 3.4 * cm, 3.4 * cm]))
            st.append(P(f"注：按该城市主题有效记录2024年（n={ch[0]['n_2024']}）与2025年（n={ch[0]['n_2025']}）结构计算，仅列变动幅度最大的4个一级领域；样本量有限时变动仅作方向性参考。", small))
        else:
            st.append(P("该城市2024或2025年主题有效记录不足30条，暂不展示年度占比变动，避免小样本波动误导。"))
        st.append(P("（六）政府回应概况（全量正式历史数据）", h1_b))
        rp = f.get("response_full_history", {}) or {}
        if rp:
            _pm = lambda v: v is not None and pd.notna(v)
            if rp.get("reply_time_missing") or int(rp.get("valid_pairs", 0) or 0) == 0:
                rr = [["留言量", f"{int(rp.get('rows', 0)):,}条"], ["回复时间字段可用性", "缺失（无可用回复时间记录）"],
                      ["已记录回复时间差（中位数 / P75 / P90）", "—"], ["7天内已记录回复比例 / 30天观察窗口回应比例", "—"]]
                st.append(tbl(["指标", "取值"], rr, [6.0 * cm, 10.0 * cm]))
                st.append(P("注：该市正式历史留言缺少可用回复时间字段，无法计算“已记录回复时间差”及回应率；该缺失不表示零回应，也不能解读为回复率为0%。", small))
            else:
                rr = [["留言量", f"{int(rp.get('rows', 0)):,}条"],
                      ["回复时间可用率", f"{float(rp.get('reply_usable_pct')):.2f}%" if _pm(rp.get("reply_usable_pct")) else "—"],
                      ["有效时长样本", f"{int(rp.get('valid_pairs', 0)):,}条"],
                      ["已记录回复时间差中位数（天）", f"{float(rp.get('median_days')):.2f}" if _pm(rp.get("median_days")) else "—"],
                      ["P75 / P90（天）", (f"{float(rp.get('p75_days')):.2f} / {float(rp.get('p90_days')):.2f}" if _pm(rp.get("p75_days")) and _pm(rp.get("p90_days")) else "—")],
                      ["7天内已记录回复比例", f"{float(rp.get('within_7d_pct')):.2f}%" if _pm(rp.get("within_7d_pct")) else "—"],
                      ["30天观察窗口回应比例", f"{float(rp.get('reply_rate_30d_pct')):.2f}%" if _pm(rp.get("reply_rate_30d_pct")) else "—"]]
                st.append(tbl(["指标", "取值"], rr, [6.0 * cm, 10.0 * cm]))
                st.append(P("注：全量正式历史留言的单一回复时间字段仅能计算“已记录回复时间差”，不能区分首次与最新回复；具体统计分母见全国报告方法说明。", small))
        st.append(P("数据说明：本简报基于全量 Phase 8.2 数据产品（v3_r16 约束推理 AI 参考标签），与12月18日阶段研究样本版分别归档；缺失字段保持缺失，不视为零。", small))
        pdf = OUT / f"城市简报_{city}_PHASE82_V3_FULL.pdf"
        base.build_pdf(pdf, st)
        built.append({"city": city, "topic_rows": int(f.get("all_topic_rows", 0)), "recent_rows": int(f.get("recent_rows", 0)), "file": pdf.name})
        if (idx + 1) % 25 == 0:
            print(f"briefs built {idx + 1}/{len(cities)}", flush=True)

    # ============ EXCEL ============
    xlsx = OUT / "PHASE82_REPORT_FACTS_PHASE82_V3_FULL.xlsx"
    with pd.ExcelWriter(xlsx, engine="openpyxl") as xw:
        pd.DataFrame([{"note": "全量 v3_r16 数据版：主题统计来自 FULL_REPORT_ANALYTICS_V1.json（统计有效与 v3_status=ok 主题有效记录）；正式历史身份 %d，主题有效 %d，回映 %s，未匹配 %s；AI参考非人工金标。" % (sc["identity_rows"], ov["rows"], sc.get("matched_rows"), sc.get("unmatched_rows"))}]).to_excel(xw, sheet_name="00_README", index=False)
        l1.to_excel(xw, sheet_name="01_L1总体", index=False)
        l2.head(60).to_excel(xw, sheet_name="02_L2_Top60", index=False)
        reg.to_excel(xw, sheet_name="03_区域结构", index=False)
        sz.to_excel(xw, sheet_name="04_城市规模结构", index=False)
        per.to_excel(xw, sheet_name="05_时期结构", index=False)
        yr.to_excel(xw, sheet_name="06_年度结构", index=False)
        if len(gdpq): gdpq.to_excel(xw, sheet_name="15_人均GDP四分位结构", index=False)
        if len(incq): incq.to_excel(xw, sheet_name="16_收入四分位结构", index=False)
        for nm, sn in [("TOP_L2_BY_REGION.csv", "07_区域TopL2"), ("TOP_L2_BY_CITY_SIZE.csv", "08_规模TopL2")]:
            if (AN / nm).exists():
                pd.read_csv(AN / nm).to_excel(xw, sheet_name=sn, index=False)
        pd.DataFrame(built).to_excel(xw, sheet_name="10_城市简报清单", index=False)
        pd.DataFrame([sc]).to_excel(xw, sheet_name="17_数据范围与回映对账", index=False)
    manifest = {
        "schema": "rads-phase82-full-report-docs-v1",
        "generated_at": time.strftime("%Y-%m-%dT%H:%M:%S%z"),
        "analytics": str(AN / "FULL_REPORT_ANALYTICS_V1.json"),
        "national_report": nat_pdf.name, "facts_xlsx": xlsx.name,
        "city_briefs_built": len(built), "city_briefs": built,
        "scope": sc, "overview_rows": ov["rows"],
        "elapsed_s": round(time.time() - t0, 1),
    }
    (OUT / "FULL_REPORT_DOCS_MANIFEST_V1.json").write_text(json.dumps(manifest, ensure_ascii=False, indent=2, default=str), encoding="utf-8")
    print(json.dumps({"national": nat_pdf.name, "xlsx": xlsx.name, "briefs": len(built), "elapsed_s": manifest["elapsed_s"]}, ensure_ascii=False), flush=True)


if __name__ == "__main__":
    main()
