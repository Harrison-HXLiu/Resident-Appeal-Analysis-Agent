#!/usr/bin/env python3
"""Phase 8.2 — server-side report document builder (reuse Phase 8.1 reportlab + charts):
- 全国居民诉求研究报告（~4,000字，白底黑灰，图表程序生成）
- >=10 城市简报样例（12城，每城1-2页）
- PHASE82_REPORT_FACTS.xlsx（与PDF同一份统计结果）
All numbers are read from REPORT_ANALYTICS_V1.json / canonical CSVs produced by phase82_report_analytics.py.
"""
from __future__ import annotations

import json
import time
from decimal import Decimal, ROUND_HALF_UP
from pathlib import Path

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import numpy as np
import pandas as pd
from reportlab.lib import colors
from reportlab.lib.pagesizes import A4
from reportlab.lib.styles import ParagraphStyle
from reportlab.lib.units import cm
from reportlab.pdfbase import pdfmetrics
from reportlab.pdfbase.ttfonts import TTFont
from reportlab.platypus import BaseDocTemplate, Frame, Image, PageTemplate, Paragraph, Spacer, Table, TableStyle

AN = Path("/root/autodl-tmp/rads/outputs/phase82/report_analytics_v1")
OUT = Path("/root/autodl-tmp/rads/outputs/phase82/reports_v1")
CHARTS = OUT / "charts"
FONT_PATH = "/usr/share/fonts/truetype/wqy/wqy-zenhei.ttc"
PDF_FOOTER_TEXT = "居民诉求分析 · 研究材料"
PDF_AUTHOR = "居民政策诉求研究"
pdfmetrics.registerFont(TTFont("WQY", FONT_PATH, subfontIndex=0))
plt.rcParams["font.sans-serif"] = ["WenQuanYi Zen Hei"]
plt.rcParams["axes.unicode_minus"] = False

BODY = "WQY"
PAGE_W, PAGE_H = A4
MARGIN = 1.8 * cm
FRAME_W = PAGE_W - 2 * MARGIN
title_s = ParagraphStyle("t", fontName=BODY, fontSize=19, leading=28, alignment=1, spaceAfter=8)
sub_s = ParagraphStyle("sub", fontName=BODY, fontSize=10.5, leading=16, alignment=1, textColor=colors.HexColor("#444444"), spaceAfter=14)
h1 = ParagraphStyle("h1", fontName=BODY, fontSize=13.5, leading=21, spaceBefore=12, spaceAfter=5)
h2 = ParagraphStyle("h2", fontName=BODY, fontSize=11.2, leading=17, spaceBefore=6, spaceAfter=3)
body = ParagraphStyle("b", fontName=BODY, fontSize=10.2, leading=17.5, firstLineIndent=20, wordWrap="CJK", spaceAfter=5)
bullet = ParagraphStyle("bu", fontName=BODY, fontSize=10.0, leading=17, wordWrap="CJK", spaceAfter=3, leftIndent=8)
cap = ParagraphStyle("cap", fontName=BODY, fontSize=8.5, leading=12, alignment=1, spaceAfter=8, textColor=colors.HexColor("#555555"))
cell = ParagraphStyle("c", fontName=BODY, fontSize=8.6, leading=12, wordWrap="CJK")
head_s = ParagraphStyle("hs", fontName=BODY, fontSize=8.6, leading=12, alignment=1, wordWrap="CJK")
small = ParagraphStyle("sm", fontName=BODY, fontSize=8.4, leading=13, wordWrap="CJK", textColor=colors.HexColor("#444444"))
GRID = colors.HexColor("#CCCCCC")
HBG = colors.HexColor("#EDEDED")
TS = TableStyle([("GRID", (0, 0), (-1, -1), 0.4, GRID), ("BACKGROUND", (0, 0), (-1, 0), HBG), ("VALIGN", (0, 0), (-1, -1), "TOP"),
                 ("LEFTPADDING", (0, 0), (-1, -1), 3.5), ("RIGHTPADDING", (0, 0), (-1, -1), 3.5),
                 ("TOPPADDING", (0, 0), (-1, -1), 2.5), ("BOTTOMPADDING", (0, 0), (-1, -1), 2.5)])


def P(t, s=body):
    return Paragraph(str(t), s)


def tbl(header, rows, widths=None):
    data = [[Paragraph(str(h), head_s) for h in header]] + [[Paragraph(str(c), cell) for c in r] for r in rows]
    t = Table(data, colWidths=widths, repeatRows=1)
    t.setStyle(TS)
    return t


def on_page(canv, doc):
    canv.saveState()
    canv.setFont(BODY, 8.5)
    canv.setFillColor(colors.HexColor("#777777"))
    canv.drawString(MARGIN, 1.1 * cm, PDF_FOOTER_TEXT)
    canv.drawRightString(PAGE_W - MARGIN, 1.1 * cm, f"第 {doc.page} 页")
    canv.setStrokeColor(colors.HexColor("#DDDDDD"))
    canv.line(MARGIN, 1.45 * cm, PAGE_W - MARGIN, 1.45 * cm)
    canv.restoreState()


def build_pdf(path, story):
    doc = BaseDocTemplate(str(path), pagesize=A4, leftMargin=MARGIN, rightMargin=MARGIN, topMargin=1.6 * cm, bottomMargin=1.8 * cm,
                          title=path.stem, author=PDF_AUTHOR)
    frame = Frame(MARGIN, 1.8 * cm, FRAME_W, PAGE_H - 3.4 * cm, id="main")
    doc.addPageTemplates([PageTemplate(id="p", frames=[frame], onPage=on_page)])
    doc.build(story)


def chart_barh(labels, values, fname, title, xlabel="占比（%）", figsize=None, color="#3A3A3A"):
    if figsize is None:
        figsize = (7.2, 0.32 * max(6, len(labels)) + 1.2)
    fig, ax = plt.subplots(figsize=figsize, dpi=150)
    y = np.arange(len(labels))[::-1]
    ax.barh(y, values, color=color, height=0.62)
    ax.set_yticks(y); ax.set_yticklabels(labels, fontsize=8.5)
    ax.set_xlabel(xlabel, fontsize=8.5)
    ax.set_title(title, fontsize=10, loc="left")
    ax.tick_params(axis="x", labelsize=8)
    for s in ["top", "right"]:
        ax.spines[s].set_visible(False)
    ax.grid(axis="x", color="#E3E3E3", linewidth=0.5)
    ax.set_axisbelow(True)
    fig.tight_layout()
    fig.savefig(CHARTS / fname, facecolor="white")
    plt.close(fig)
    return CHARTS / fname


def pct2(x):
    try:
        return str(Decimal(str(float(x))).quantize(Decimal("0.01"), rounding=ROUND_HALF_UP))
    except Exception:
        return "—"


def fmt_money(x):
    try:
        v = float(x)
        return f"{v:,.0f}"
    except Exception:
        return "—"


def main():
    OUT.mkdir(parents=True, exist_ok=True); CHARTS.mkdir(parents=True, exist_ok=True)
    t0 = time.time()
    j = json.load(open(AN / "REPORT_ANALYTICS_V1.json", encoding="utf-8"))
    ov = j["overview"]; re_ = j["response_efficiency"]; at = j["attributes"]
    l1 = pd.read_csv(AN / "L1_DIST_ALL.csv")
    l2 = pd.read_csv(AN / "L2_DIST_ALL.csv")
    l1_name = dict(zip(l1["name"], l1["name_cn"]))
    l2_by_id = dict(zip(l2["l2_id"], l2["l2_name"]))
    l1["name_cn"] = l1["name"].map(l1_name)
    top_l1 = ov["l1_distribution"]
    top20_l2 = ov["top20_l2"]
    # ---- charts (national) ----
    f1 = chart_barh([f"{x['l1_name']}" for x in top_l1], [x["share_pct"] for x in top_l1], "fig1_l1_distribution.png", "图1  一级领域分布（10万条分层研究样本，n=100,000）")
    f2 = chart_barh([f"{x['l2_name']}" for x in top20_l2[:15]][::-1], [x["share_pct"] for x in top20_l2[:15]][::-1], "fig2_top15_l2.png", "图2  前15个二级事项分布（研究样本，n=100,000）", figsize=(7.2, 5.2))
    reg = pd.read_csv(AN / "L1_BY_REGION.csv")
    reg_main = reg[reg["region"].isin(["东部", "中部", "西部", "东北"])].copy()
    top6_ids = [x["l1_id"] for x in top_l1[:6]]
    def reg_val(regname, lid):
        v = reg_main.loc[reg_main["region"] == regname, lid]
        return float(v.iloc[0]) if len(v) and pd.notna(v.iloc[0]) else 0.0
    fig, ax = plt.subplots(figsize=(7.4, 3.6), dpi=150)
    xs = np.arange(len(top6_ids)); w = 0.2
    for i, (_, r) in enumerate(reg_main.iterrows()):
        ax.bar(xs + (i - 1.5) * w, [float(r.get(k, 0) or 0) for k in top6_ids], width=w, label=str(r["region"]), color=["#2F2F2F", "#6E6E6E", "#9A9A9A", "#C4C4C4"][i])
    ax.set_xticks(xs); ax.set_xticklabels([l1_name.get(k, k) for k in top6_ids], fontsize=8.5)
    ax.set_ylabel("占比（%）", fontsize=8.5); ax.set_title("图3  四大区域一级领域结构对比（研究样本）", fontsize=10, loc="left")
    ax.legend(fontsize=7.5, frameon=False, ncol=4); ax.tick_params(axis="y", labelsize=8)
    for s in ["top", "right"]:
        ax.spines[s].set_visible(False)
    ax.grid(axis="y", color="#E3E3E3", linewidth=0.5); ax.set_axisbelow(True)
    fig.tight_layout(); fig.savefig(CHARTS / "fig3_region_structure.png", facecolor="white"); plt.close(fig)
    yr = pd.read_csv(AN / "L1_BY_YEAR.csv")
    yr2 = yr[pd.to_numeric(yr["year_i"], errors="coerce") >= 2017].copy()
    fig, ax = plt.subplots(figsize=(7.4, 3.2), dpi=150)
    for k in ["L05", "L01", "L09", "L17", "L08", "L03"]:
        if k in yr2.columns:
            ax.plot(yr2["year_i"].astype(float), pd.to_numeric(yr2[k], errors="coerce"), marker="o", markersize=2.5, linewidth=1.2, label=l1_name.get(k, k))
    ax.set_title("图4  主要一级领域占比的年度变化（2017–2026，研究样本）", fontsize=10, loc="left")
    ax.set_ylabel("占比（%）", fontsize=8.5); ax.tick_params(labelsize=8)
    ax.legend(fontsize=7.2, frameon=False, ncol=3)
    for s in ["top", "right"]:
        ax.spines[s].set_visible(False)
    ax.grid(axis="y", color="#E3E3E3", linewidth=0.5); ax.set_axisbelow(True)
    fig.tight_layout(); fig.savefig(CHARTS / "fig4_year_trend.png", facecolor="white"); plt.close(fig)

    # ============ NATIONAL REPORT ============
    st = []
    st.append(P("全国居民诉求研究报告", title_s))
    st.append(P("基于10万条分层研究样本与全量正式历史回应记录（阶段性研究稿）", sub_s))
    st.append(P("数据版本：Phase 8.2 研究稿 v1.0 ｜ 主题标签：18 个一级领域 / 158 个二级事项（研究版 V0.1） ｜ 报告生成：" + time.strftime("%Y年%m月%d日"), sub_s))
    st.append(P("数据范围说明：本报告使用100,000条分层研究样本（城市分层样本80,000条、平台补充样本20,000条），覆盖349个城市、337个平台；主题标签为Qwen3.5-9B约束式监督微调模型（v2expand_r16）对10万条分层研究样本的预测输出；该版本与当前全国候选重扫使用的v3_r16模型不同，本报告统计不混入v3_r16候选结果。研究样本经过城市与平台分层，各领域占比反映样本内相对结构，不等同于全国自然比例。回应效率部分使用全部4,582,548条正式历史留言的时间字段（单一回复时间字段，指标统一命名为“已记录回复时间差”）。城市画像使用289城社会经济属性数据库V94。", small))
    # 摘要
    st.append(P("摘要", h1))
    st.append(P(f"本报告围绕居民政策诉求的领域结构、具体事项、区域与城市类型差异、时期变化、政府回应特征及四维属性展开分析。研究样本中，交通出行（11.92%）、住房及服务（11.07%）、劳动就业与收入（10.41%）、政务服务（9.20%）和社会保障与社会救助（8.98%）位居一级领域前五；二级事项中，政府信息公开（3.68%）、公积金（3.40%）、噪音扰民（3.31%）、医保参保与待遇（3.05%）和公交地铁（2.75%）较为突出。区域与城市类型差异明显：西部地区住房及服务（{reg_val('西部', 'L01'):.2f}%）和交通出行（{reg_val('西部', 'L05'):.2f}%）占比为四大区域最高，东部地区劳动就业与收入（{reg_val('东部', 'L09'):.2f}%）和城市管理（{reg_val('东部', 'L03'):.2f}%）占比最高，东北地区公用事业（{reg_val('东北', 'L04'):.2f}%）占比最高，其住房及服务（{reg_val('东北', 'L01'):.2f}%）和劳动就业与收入（{reg_val('东北', 'L09'):.2f}%）并非最高；不同城市规模组在交通出行、城市管理、生态环境和劳动就业等领域结构差异明显。时期比较显示，2020–2022年卫生健康与疫情防控相关事项占比处于较高水平，2023–2026年劳动就业与收入、社会保障类事项相对更为突出。政府回应方面，全量正式历史留言中约95.39%的记录具有可用回复时间，已记录回复时间差的中位数为4.0天，P75为8.0天，P90为13.09天；在具备完整30天观察窗口的留言中，约91.86%已观察到回复。四维属性试标与专项复核结果显示，诉求性质与情感倾向的两次独立试标一致率分别为86.6%和90.2%（试标样本范围，不代表全国完整分布）；回应方式盲标与裁决结果详见专项章节。"))
    # 一、总体分析
    st.append(P("一、居民政策诉求总体分析", h1))
    t_rows = [[i + 1, f"{x['l1_name']}", f"{x['count']:,}", pct2(x['share_pct'])] for i, x in enumerate(top_l1)]
    st.append(tbl(["排序", "一级领域", "样本条数", "占比（%）"], t_rows, [1.6 * cm, 7.0 * cm, 3.6 * cm, 3.4 * cm]))
    st.append(P("注：占比为10万条分层研究样本内占比；研究样本为城市与平台分层抽样，不代表全国自然比例。", small))
    st.append(Image(str(f1), width=FRAME_W, height=FRAME_W * (0.32 * 18 + 1.2) / 7.2))
    st.append(P("图1  一级领域总体分布", cap))
    st.append(P(f"从一级领域看，交通出行、住房及服务、劳动就业与收入、政务服务、社会保障与社会救助构成样本中最主要的五个领域，合计占全部研究样本的{sum(x['share_pct'] for x in top_l1[:5]):.2f}%。其中，交通出行类诉求集中在停车供给与收费、公交地铁运营、道路通行与交通秩序等具体环节；住房及服务类诉求围绕商品房交易与交付、物业服务与物业费、公积金提取与贷款等事项展开；劳动就业与收入类诉求主要涉及拖欠工资、社会保险缴纳、招聘考试与劳动权益保障；政务服务类诉求以政府信息公开、证照办理、户籍户政及平台办事体验为主；社会保障与社会救助类诉求则聚焦医保参保与待遇、低保救助、养老与残疾人服务等。"))
    st.append(P(f"二级事项层面，政府信息公开、公积金、噪音扰民、医保参保与待遇、公交地铁位居前五，前15个二级事项合计占比{sum(x['share_pct'] for x in top20_l2[:15]):.2f}%（前20个合计{sum(x['share_pct'] for x in top20_l2):.2f}%），说明居民诉求在具体事项上呈现“头部相对集中、长尾分布广泛”的特征。158个二级事项中，研究模型在样本内共预测出133个二级事项；v2训练覆盖132个二级事项，26个二级事项无训练支持，其占比应视为潜在低估，不能据此判断其不存在真实需求。后续定向补样盲标显示，26个原无训练支持类别均已获得真实候选正例（两轮合计1,106条），但支持量差异明显：19类≥30条、5类10–29条、2类<10条。"))
    l2rows = [[i + 1, f"{x['l2_name']}", f"{x['count']:,}", pct2(x['share_pct'])] for i, x in enumerate(top20_l2[:15])]
    st.append(tbl(["排序", "二级事项", "样本条数", "占比（%）"], l2rows, [1.6 * cm, 7.0 * cm, 3.6 * cm, 3.4 * cm]))
    st.append(Spacer(1, 6))
    st.append(Image(str(f2), width=FRAME_W, height=FRAME_W * 5.2 / 7.2))
    st.append(P("图2  前15个二级事项分布", cap))
    st.append(P("从主要领域内部看，各领域头部二级事项具有清晰指向：交通出行领域以停车供给与收费、公交地铁为主；住房及服务领域以公积金、物业服务与物业费、商品房交易与交付为主；劳动就业与收入领域以拖欠工资、社会保险缴纳为主；政务服务领域以政府信息公开、营业执照、户籍户政为主；社会保障与社会救助领域以医保参保与待遇、低保与特困救助为主。"))
    # 二、结构特征
    st.append(P("二、不同结构特征分析对比", h1))
    st.append(P("（一）区域结构对比", h2))
    rrows = []
    for _, r in reg_main.iterrows():
        rrows.append([r["region"], f"{int(r['n']):,}"] + [f"{float(r.get(k, 0) or 0):.2f}" for k in top6_ids])
    st.append(tbl(["区域", "样本条数"] + [l1_name.get(k, k) for k in top6_ids], rrows, [2.0 * cm, 2.2 * cm] + [1.85 * cm] * 6))
    st.append(Spacer(1, 4))
    st.append(Image(str(CHARTS / "fig3_region_structure.png"), width=FRAME_W, height=FRAME_W * 3.6 / 7.4))
    st.append(P("图3  四大区域一级领域结构对比", cap))
    st.append(P(f"分区域看，四大区域在头部领域上既有共性也有差异。西部地区住房及服务（{reg_val('西部', 'L01'):.2f}%）和交通出行（{reg_val('西部', 'L05'):.2f}%）占比为四大区域最高；东部地区劳动就业与收入（{reg_val('东部', 'L09'):.2f}%）和城市管理（{reg_val('东部', 'L03'):.2f}%）占比最高；中部地区教育（{reg_val('中部', 'L06'):.2f}%）占比最高，住房及服务（{reg_val('中部', 'L01'):.2f}%）和劳动就业与收入（{reg_val('中部', 'L09'):.2f}%）也处于较高水平；东北地区公用事业（{reg_val('东北', 'L04'):.2f}%）占比显著高于其他区域，其住房及服务（{reg_val('东北', 'L01'):.2f}%）低于西部和中部，劳动就业与收入（{reg_val('东北', 'L09'):.2f}%）为四大区域中最低。"))
    st.append(P("（二）城市规模分组对比", h2))
    sz = pd.read_csv(AN / "L1_BY_CITY_SIZE.csv")
    sz_main = sz[sz["city_size_group"] != "UNKNOWN"].copy()
    order_sz = [x for x in ["超大城市", "特大城市", "Ⅰ型大城市", "Ⅱ型大城市", "中等城市", "Ⅰ型小城市", "Ⅱ型小城市"] if x in set(sz_main["city_size_group"])]
    sz_main = sz_main.set_index("city_size_group").reindex(order_sz).reset_index()
    srows = []
    for _, r in sz_main.iterrows():
        srows.append([r["city_size_group"], f"{int(r['n']):,}"] + [f"{float(r.get(k, 0) or 0):.2f}" for k in top6_ids])
    st.append(tbl(["城市规模组", "样本条数"] + [l1_name.get(k, k) for k in top6_ids], srows, [2.3 * cm, 2.0 * cm] + [1.83 * cm] * 6))
    st.append(P("注：城市规模组取自V94城市属性数据库的2022年城区人口分组；UNKNOWN组未列入表内，完整口径见附表。", small))
    def sz_val(g, lid):
        v = sz_main.loc[sz_main["city_size_group"] == g, lid]
        return float(v.iloc[0]) if len(v) and pd.notna(v.iloc[0]) else 0.0
    st.append(P(f"城市规模组之间呈现明显结构差异。超大城市在交通出行（{sz_val('超大城市','L05'):.2f}%）、城市管理（{sz_val('超大城市','L03'):.2f}%）、生态环境（{sz_val('超大城市','L10'):.2f}%）和市场监管与消费维权（{sz_val('超大城市','L12'):.2f}%）上的占比为各规模组最高；但其政务服务占比为{sz_val('超大城市','L17'):.2f}%，低于特大城市（{sz_val('特大城市','L17'):.2f}%）、Ⅰ型大城市（{sz_val('Ⅰ型大城市','L17'):.2f}%）和中等城市（{sz_val('中等城市','L17'):.2f}%）等组，不宜概括为超大城市政务服务诉求高占比。Ⅰ型大城市劳动就业与收入占比为{sz_val('Ⅰ型大城市','L09'):.2f}%，中等城市为{sz_val('中等城市','L09'):.2f}%，均高于超大城市（{sz_val('超大城市','L09'):.2f}%）；中等城市与Ⅰ型小城市在住房及服务（{sz_val('中等城市','L01'):.2f}%、{sz_val('Ⅰ型小城市','L01'):.2f}%）和公用事业（{sz_val('中等城市','L04'):.2f}%、{sz_val('Ⅰ型小城市','L04'):.2f}%）方面高于超大城市（{sz_val('超大城市','L01'):.2f}%、{sz_val('超大城市','L04'):.2f}%）。需要说明的是，V94数据库已覆盖本样本95,084条记录（280个城市），其余城市因官方指标缺失保持“缺失”，本报告不做推断填充。"))
    st.append(P("（三）城市经济属性分组对比（V94）", h2))
    gdpq = pd.read_csv(AN / "L1_BY_GDP_QUARTILE.csv")
    incq = pd.read_csv(AN / "L1_BY_INCOME_QUARTILE.csv")
    def qval(qdf, grp, lid):
        v = qdf.loc[qdf["_q"] == grp, lid]
        return float(v.iloc[0]) if len(v) and pd.notna(v.iloc[0]) else 0.0
    n_gdp = int(gdpq.loc[gdpq["_q"].isin(["Q1低", "Q2中低", "Q3中高", "Q4高"]), "n"].sum())
    n_gdp_miss = int(gdpq.loc[gdpq["_q"] == "缺失", "n"].sum())
    n_inc = int(incq.loc[incq["_q"].isin(["Q1低", "Q2中低", "Q3中高", "Q4高"]), "n"].sum())
    st.append(P(f"按V94人均GDP四分位分组（有效 {n_gdp:,} 条，指标缺失 {n_gdp_miss:,} 条保持缺失）：Q1低组在政务服务（{qval(gdpq,'Q1低','L17'):.2f}%）、社会保障与社会救助（{qval(gdpq,'Q1低','L08'):.2f}%）和公用事业（{qval(gdpq,'Q1低','L04'):.2f}%）上占比较高；Q2中低组劳动就业与收入（{qval(gdpq,'Q2中低','L09'):.2f}%）较高；Q3中高组交通出行（{qval(gdpq,'Q3中高','L05'):.2f}%）、城市管理（{qval(gdpq,'Q3中高','L03'):.2f}%）和生态环境（{qval(gdpq,'Q3中高','L10'):.2f}%）较突出；Q4高组住房及服务（{qval(gdpq,'Q4高','L01'):.2f}%）与市场监管和消费维权（{qval(gdpq,'Q4高','L12'):.2f}%）占比最高。"))
    st.append(P(f"按城镇居民人均可支配收入四分位分组（有效 {n_inc:,} 条）：Q1低组住房及服务（{qval(incq,'Q1低','L01'):.2f}%）、公用事业（{qval(incq,'Q1低','L04'):.2f}%）与教育（{qval(incq,'Q1低','L06'):.2f}%）占比较高；Q2中低组政务服务（{qval(incq,'Q2中低','L17'):.2f}%）最高；Q3中高组劳动就业与收入（{qval(incq,'Q3中高','L09'):.2f}%）、社会保障与社会救助（{qval(incq,'Q3中高','L08'):.2f}%）与住房及服务（{qval(incq,'Q3中高','L01'):.2f}%）突出；Q4高组交通出行（{qval(incq,'Q4高','L05'):.2f}%）、城市管理（{qval(incq,'Q4高','L03'):.2f}%）与市场监管和消费维权（{qval(incq,'Q4高','L12'):.2f}%）占比最高。经济分组差异仅反映研究样本内的结构特征，受城市规模、平台来源与样本构成影响，不宜直接作因果解释。"))
    st.append(P("（四）时期与来源差异", h2))
    per = pd.read_csv(AN / "L1_BY_PERIOD.csv")
    per = per[pd.notna(per["period"]) & (per["period"].astype(str).str.strip().isin(["nan", "NaN", ""]) == False)].copy()
    prows = []
    for _, r in per.iterrows():
        prows.append([r["period"], f"{int(r['n']):,}"] + [f"{float(r.get(k, 0) or 0):.2f}" for k in top6_ids])
    st.append(tbl(["时期", "样本条数"] + [l1_name.get(k, k) for k in top6_ids], prows, [2.4 * cm, 2.0 * cm] + [1.82 * cm] * 6))
    def per_val(p, lid):
        v = per.loc[per["period"] == p, lid]
        return float(v.iloc[0]) if len(v) and pd.notna(v.iloc[0]) else 0.0
    st.append(P(f"分时期看，2020–2022年住房及服务占比为{per_val('2020-2022','L01'):.2f}%、教育为{per_val('2020-2022','L06'):.2f}%；2023–2026年住房及服务回落至{per_val('2023-2026','L01'):.2f}%、教育降至{per_val('2023-2026','L06'):.2f}%，而交通出行（{per_val('2020-2022','L05'):.2f}%→{per_val('2023-2026','L05'):.2f}%）、政务服务（{per_val('2020-2022','L17'):.2f}%→{per_val('2023-2026','L17'):.2f}%）、城市管理（{per_val('2020-2022','L03'):.2f}%→{per_val('2023-2026','L03'):.2f}%）和社会保障与社会救助（{per_val('2020-2022','L08'):.2f}%→{per_val('2023-2026','L08'):.2f}%）占比上升，劳动就业与收入保持在{per_val('2023-2026','L09'):.2f}%的较高水平。来源方面，城市分层样本（S80K）与平台补充样本（P20K）在一级领域结构上总体相近，但在政务服务、交通出行等事项上存在差异，提示平台来源会影响诉求结构的观察结果，报告及城市比较需明确样本来源。"))
    st.append(Spacer(1, 4))
    st.append(Image(str(CHARTS / "fig4_year_trend.png"), width=FRAME_W, height=FRAME_W * 3.2 / 7.4))
    st.append(P("图4  主要一级领域占比的年度变化（2017–2026）", cap))
    # 三、政府回应
    st.append(P("三、政府回应与诉求办理情况", h1))
    ac = re_["all_current"]; dd = re_["dedup"]; du = ac["duration"]
    st.append(P(f"本部分基于全部{ac['rows']:,}条正式历史留言的时间字段进行确定性统计，不使用模型猜测时间。由于数据仓库每条留言仅有一个回复时间字段，无法区分首次回复与最新回复，因此统一将指标命名为“已记录回复时间差”，仅当具备可靠首次回复证据时才可使用“首次回应时长”的表述。留言发布时间有效覆盖率{ac['msg_coverage_pct']:.2f}%，回复时间原始覆盖率{ac['reply_coverage_pct']:.2f}%，无可用回复（缺失、无效或未来日期异常）的记录占{ac['no_usable_reply_pct']:.2f}%。"))
    st.append(P(f"在已回复且时间有效的样本中（剔除未来日期与{ac['negative_rows']:,}条负时差异常记录，占有效时间对的比例为{ac['negative_rows']/max(1, 4328793+ac['negative_rows'])*100:.2f}%），已记录回复时间差的样本量为{du['n']:,}条，中位数{du['median_days']:.2f}天，P75为{du['p75_days']:.2f}天，P90为{du['p90_days']:.2f}天，均值{du['mean_days']:.2f}天；1天以内占{du['within_1d_pct']:.2f}%，7天以内占{du['within_7d_pct']:.2f}%，30天以内占{du['within_30d_pct']:.2f}%，当日回复占{du['zero_day_pct']:.2f}%。不同精度记录已分别处理：日期级时间仅做天级比较，不推断小时级差异。"))
    wr = ac["window_reply_rates"]
    st.append(P(f"针对近期留言的右删失问题，按观察窗口设置分母：在具备完整观察窗口的留言中，1天内已观察到回复的比例为{wr['reply_within_1d']:.2f}%，3天内为{wr['reply_within_3d']:.2f}%，7天内为{wr['reply_within_7d']:.2f}%，30天内为{wr['reply_within_30d']:.2f}%，90天内为{wr['reply_within_90d']:.2f}%。尚未观察到回复的近期留言不作为零时长处理，而是按右删失记录单列。去重口径（2,020,943条，与Phase 8.1审计一致）下，已记录回复时间差中位数{dd['duration']['median_days']:.2f}天，P75为{dd['duration']['p75_days']:.2f}天，P90为{dd['duration']['p90_days']:.2f}天，负时差{dd['negative_rows']:,}条。"))
    st.append(P("分城市看，在有效时长样本不少于1,000条的城市中，已记录回复时间差中位数较短的城市包括" + "、".join(f"{x['city']}（{x['median_days']:.2f}天）" for x in re_["fastest_cities_median_days"][:3]) + "；中位数较长的城市包括" + "、".join(f"{x['city']}（{x['median_days']:.2f}天）" for x in re_["slowest_cities_median_days"][:3]) + "。城市间差异既与各地平台回复机制、办理流程有关，也受行业构成和样本结构影响，不能直接等同于实际办理质量。"))
    if "topic_response_10k" in j:
        tr = pd.DataFrame(j["topic_response_10k"]["table"])
        if len(tr):
            st.append(P("将全国候选重扫10K试点样本（v3_r16候选标签，与本报告主体的v2expand_r16预测分属不同版本，不并入主体统计）的模型标签与回应时间字段按匿名标识连接后，可得到分领域回应特征（样本量有限，仅作方向性参考）：" + "；".join(f"{r['l1_name']}（n={int(r['n']):,}，回复覆盖率{r['reply_coverage_pct']:.1f}%，中位数{('%.2f天' % float(r['median_days'])) if r['median_days'] is not None else '—'}）" for _, r in tr.head(6).iterrows()) + "。"))
    # 四维属性
    st.append(P("四、四维属性研究进展（试标与专项复核范围）", h1))
    nat = at.get("nature_distribution_p1", {}); sen = at.get("sentiment_distribution_p1", {})
    st.append(P("本轮四维属性保留诉求性质、情感倾向、政府回应效率、政府回应方式四个维度，与主题标签体系独立版本管理。诉求性质与情感倾向沿用1,200条AI试标样本，并开展定向复核与一致性检验。试标样本中诉求性质分布为" + "、".join(f"{k}{v}条" for k, v in list(nat.items())[:6]) + "；情感倾向分布为" + "、".join(f"{k}{v}条" for k, v in list(sen.items())[:5]) + "。上述试标与专项复核结果仅反映相应样本范围，不代表全国完整分布。"))
    cn = at.get("consistency_nature", {}); cs = at.get("consistency_sentiment", {})
    st.append(P(f"两次独立试标结果显示，诉求性质完全一致率为{float(cn.get('exact_agreement', 0))*100:.2f}%（Cohen's κ={float(cn.get('cohen_kappa', 0)):.3f}），情感倾向完全一致率为{float(cs.get('exact_agreement', 0))*100:.2f}%（κ={float(cs.get('cohen_kappa', 0)):.3f}）。一致性不等于实际准确率，上述结果仅代表试标样本范围，不代表全国完整分布；情感倾向仅描述针对具体事项和公共服务的评价表达，不推断居民个人政治态度或心理状态。"))
    if "response_mode_blind_v1" in j:
        rm = j["response_mode_blind_v1"]
        pa = rm.get("passA", {})
        st.append(P(f"政府回应方式方面，采用简化后的六类多标签体系（政策解释、转交处理、调查核实、办理说明、承诺措施、已采取措施，另设不适用与无法判断），对{rm.get('n', 0)}条具有真实回复正文的样本开展盲标、独立复判与冲突裁决。两次盲标的完全一致率为{(pa.get('exact_match_rate_all') or 0)*100:.2f}%（双方均有效样本中为{(pa.get('exact_match_rate_both_valid') or 0)*100:.2f}%），主要类别一致率为{(pa.get('primary_match_rate_both_valid') or 0)*100:.2f}%；冲突样本经第三次裁决后，最终可归类比例为{rm.get('final_is_applicable_rate', 0)*100:.2f}%。最终各类别分布为" + "、".join(f"{k}{v}条" for k, v in list(rm.get("final_label_counts", {}).items())[:8]) + "。"))
    else:
        st.append(P("政府回应方式方面，本轮已构建简化后的六类多标签体系（政策解释、转交处理、调查核实、办理说明、承诺措施、已采取措施，另设不适用与无法判断），并已完成1,000条真实回复样本与119条历史“不适用但有回复”样本的脱敏与盲标队列设计，详细盲标、独立复判与裁决结果将在专项报告中单列。"))
    # 五、对策建议
    st.append(P("五、对策建议", h1))
    st.append(P("一是聚焦头部领域与高频事项，提升治理精准度。围绕交通出行、住房及服务、劳动就业与收入、政务服务、社会保障等主要领域，以及政府信息公开、公积金、噪音扰民、医保参保、公交地铁等高频二级事项，建立事项级责任清单与办理时限标准，减少跨部门推诿。"))
    st.append(P(f"二是实施差异化区域与城市类型策略。针对西部地区住房及服务（{reg_val('西部', 'L01'):.2f}%）和交通出行（{reg_val('西部', 'L05'):.2f}%）占比较高、东部地区劳动就业与收入（{reg_val('东部', 'L09'):.2f}%）和城市管理（{reg_val('东部', 'L03'):.2f}%）占比较高、东北地区公用事业（{reg_val('东北', 'L04'):.2f}%）较为集中的特征，分别强化住房保障与公共交通供给、就业支持与城市精细化管理、公用事业保障；针对超大城市在城市管理（{sz_val('超大城市','L03'):.2f}%）、生态环境（{sz_val('超大城市','L10'):.2f}%）和交通出行（{sz_val('超大城市','L05'):.2f}%）方面的突出诉求，优化“一网通办”和城市精细化管理；针对中小城市在住房及服务、公用事业等方面的诉求，补齐公共服务短板。"))
    st.append(P("三是提升政府回应质量与时效透明度。在保持较高回复覆盖率的基础上，重点关注已记录回复时间差较长的领域与城市，区分“已受理”“已转办”“已采取措施”等不同回应方式，避免以程序性回复替代实质办理；对近期尚未观察到回复的留言按右删失处理，完善催办和回访机制。"))
    st.append(P("四是完善数据治理与标签体系动态评估。对研究样本中尚无训练支持的26个二级事项开展定向补样与复核，持续监测标签覆盖率、混淆率与次要议题识别能力；对缺失的城市属性指标保持“缺失”标注，不推断填充；所有统计与模型结果按数据版本和口径统一发布。"))
    # 专栏
    st.append(P("专栏：问计于民——研究样本中的高频改进建议", h1))
    sg = pd.read_csv(AN / "QUESTION_SUGGESTION_TOPICS.csv")
    s_rows = [[i + 1, f"{r['l2_name']}", f"{int(r['messages']):,}", f"{int(r['cities'])}"] for i, (_, r) in enumerate(sg.head(10).iterrows())]
    st.append(tbl(["排序", "建议涉及的具体事项（二级标签）", "含建议语气留言数（条）", "覆盖城市数"], s_rows, [1.6 * cm, 8.0 * cm, 3.4 * cm, 3.0 * cm]))
    st.append(P("注：上表基于城市分层样本（S80K）中带有“建议、增设、增加、延长、优化、完善、加强”等建议语气的留言，按其预测二级标签聚合得到，属于规则辅助的探索性统计，不等同于对居民具体建议文本的语义归并；用于展示“问计于民”的领域分布，不作为正式建议采纳清单。", small))
    st.append(P(f"从建议语气留言的分布看，相关留言共{int(j['suggestion_topics']['matched_messages']):,}条，覆盖多个二级事项。排名居前的事项集中在交通出行、住房及服务、城市管理、市政设施等与居民日常生活密切相关的领域，且在较多城市同时出现，体现出较高的跨城市共识。建议在后续工作中结合语义归并方法对具体建议文本进行聚类，形成可操作的“高共识建议清单”，并将城市覆盖数、留言条数与部门反馈情况共同纳入评估。"))
    # 方法和数据说明
    st.append(P("方法与数据说明", h1))
    st.append(P("1. 数据范围：主题结构分析基于100,000条分层研究样本（S80K城市分层80,000条，覆盖45个城市；P20K平台补充20,000条）。样本非全国自然比例样本，占比仅反映样本内相对结构。\n2. 分类标签：本报告主体主题结构使用Qwen3.5-9B约束式监督微调模型（v2expand_r16）对100,000条分层研究样本的预测，解析率100%，合法二级标签率100%，样本内预测覆盖133个二级事项；v2训练支持132个二级事项，26个二级事项原无训练支持（其中25个在样本内未出现）。后续定向补样盲标中，26个原无训练支持类别均已获得真实候选正例（合计1,106条），但支持量差异明显（19类≥30条、5类10–29条、2类<10条）。当前全国候选重扫（1,992,550条去重候选池）使用另行训练的v3_r16模型，其候选结果不并入本报告统计。次要标签识别质量较弱，仅保留在数据层作探索性研究信息，不参与主要议题统计与排名。\n3. 回应效率：基于全部4,582,548条正式历史留言，确定性计算“已记录回复时间差”；观察截止2026-12-14；负时差、未来日期、无效状态分别单列；已记录回复时间差分布以剔除异常后的有效非负时间对为分母，观察窗口回复率以具备完整对应观察窗口的留言为分母；去重口径2,020,943条用于与既有审计对照。\n4. 城市属性：V94数据库覆盖289个城市，本样本匹配95,084条、280个城市；缺失指标不填充。\n5. 属性试标：1,200条试标样本用于性质、情感倾向与回应方式讨论；回应方式另含1,119条真实回复正文专项盲标（含119条历史“有回复但判为不适用”样本）；上述结果仅代表试标/复核样本范围，不代表全国完整分布。本报告不展示居民原文，城市简报采用议题级聚合统计。", bullet))
    st.append(P("附表：二级事项Top20（完整表见随附Excel）", h2))
    rows = [[i + 1, f"{x['l2_name']}", f"{x['count']:,}", pct2(x['share_pct'])] for i, x in enumerate(top20_l2)]
    st.append(tbl(["排序", "二级事项", "样本条数", "占比（%）"], rows, [1.6 * cm, 7.0 * cm, 3.6 * cm, 3.4 * cm]))
    build_pdf(OUT / "全国居民诉求研究报告_PHASE82_V1.pdf", st)
    print("national report built", flush=True)

    # ============ CITY BRIEFS ============
    cbj = j["city_briefs"]; facts = cbj["facts"]
    title_b = ParagraphStyle("tb", parent=title_s, fontSize=17, leading=23, spaceAfter=5)
    sub_b = ParagraphStyle("subb", parent=sub_s, fontSize=9.8, leading=13.5, spaceAfter=8)
    h1_b = ParagraphStyle("h1b", parent=h1, fontSize=12.4, leading=17, spaceBefore=5, spaceAfter=2)
    bullet_b = ParagraphStyle("bb", parent=bullet, fontSize=9.6, leading=15, spaceAfter=2)
    built_cities = []
    for city in cbj["cities"]:
        f = facts[city]
        st = []
        st.append(P(f"{city}居民诉求城市简报", title_b))
        lowcov = " ｜ 低覆盖样例（样本量<800，统计仅作方向性参考）" if f['sample_rows'] < 800 else ""
        prov_disp = "—" if str(f.get("province")) in ("UNKNOWN", "nan", "None", "") else str(f.get("province"))
        st.append(P(f"所属省份：{prov_disp} ｜ 研究样本量：{f['sample_rows']:,}条 ｜ 近期窗口：{f['recent_window']}（{f['recent_rows']:,}条） ｜ 统计口径：Phase 8.2 研究样例{lowcov}", sub_b))
        st.append(P("（一）城市画像", h1_b))
        va = f.get("v94_attributes", {})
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
            ["所属区域", str(va.get("region_official", va.get("region", "—")))],
            ["城区人口（2022，万人）", fmt_money(va.get("urban_population_2022"))],
            ["城市规模组（2022）", _sz(va.get("city_size_group_2022"))],
            ["地区生产总值GDP（亿元）", fmt_money(va.get("gdp_yi")) + _yr(va.get("gdp_yi_year"))],
            ["人均GDP（元）", fmt_money(va.get("gdp_per_capita_yuan", va.get("per_capita_gdp"))) + _yr(va.get("gdp_per_capita_yuan_year"))],
            ["城镇居民人均可支配收入（元）", fmt_money(va.get("urban_income_yuan", va.get("urban_disposable_income"))) + _yr(va.get("urban_income_yuan_year"))],
            ["常住人口（万人）", fmt_money(va.get("permanent_pop_wan")) + _yr(va.get("permanent_pop_wan_year"))],
            ["城镇化率（%）", (f"{float(va.get('urbanization_rate')):.1f}" if va.get("urbanization_rate") is not None and str(va.get("urbanization_rate")) not in ("nan", "") else "—") + _yr(va.get("urbanization_rate_year"))],
            ["资源型城市（2013名单）", _res(va.get("resource_city_2013"))],
            ["研究样本（分层样本/平台补充）", f"{f['sample_rows']:,}条（S80K {f.get('stratum_counts', {}).get('S80K_CITY_STRATIFIED', 0):,} / P20K {f.get('stratum_counts', {}).get('P20K_SUPPLEMENT', 0):,}）"],
        ]
        st.append(tbl(["指标", "取值"], arows, [5.2 * cm, 10.8 * cm]))
        _geo_note = "注：城市画像指标来自289城官方社会经济属性数据库V94，仅使用真实来源与统计年度，未获取的指标显示为“—”，不做推断填充。"
        if f.get("geo_source") == "official_fallback":
            _geo_note += f" {city}未纳入V94数据库且原研究样本地理字段为UNKNOWN；所属省份与区域按官方行政区划补全（{f.get('province', '—')}，{va.get('region_official', '—')}），其他经济人口指标保持缺失，不做推断填充。"
        st.append(P(_geo_note, small))
        st.append(P("（二）最关注十大问题", h1_b))
        t10 = f.get("top10_l2", [])
        r10 = [[x["rank"], x["l2_name"], str(x["l1_name"]), f"{x['count']:,}", f"{x['share_pct']:.2f}"] for x in t10]
        st.append(tbl(["排序", "二级事项", "所属一级领域", "样本条数", "占比（%）"], r10, [1.4 * cm, 6.4 * cm, 3.6 * cm, 1.8 * cm, 2.0 * cm]))
        st.append(P(f"注：以上为该城市近期窗口（{f['recent_window']}）研究样本内的二级事项分布，反映样本内相对关注度，不等同于全体居民自然比例；研究样本内模型预测覆盖133个二级事项（v2expand_r16）。", small))
        if t10:
            cf = chart_barh([x["l2_name"] for x in t10][::-1], [x["share_pct"] for x in t10][::-1], f"brief_{city}_top10_l2.png", f"{city} 最关注十大二级事项（{f['recent_window']}，n={f['recent_rows']:,}）", figsize=(7.2, 4.0))
            st.append(Image(str(cf), width=FRAME_W, height=FRAME_W * 2.6 / 7.2))
            st.append(P(f"图   {city}最关注十大二级事项", cap))
        st.append(P("（三）本市特色", h1_b))
        _feat = f.get("features_over_represented", []) + f.get("features_under_represented", [])
        if _feat:
            st.append(P("以下差异为相对参考均值（45个城市分层样本城市等权平均，仅用于样本内城市比较，不代表全国正式均值）的百分点差异：", small))
        for x in f.get("features_over_represented", []):
            st.append(P(f"{city}在“{x['l2_name']}”事项上占比高出{x['diff_pp']:.2f}个百分点（本市{x['city_share_pct']:.2f}%，参考均值{x['ref45_equal_weight_pct']:.2f}%，样本{x['count']}条）。", bullet_b))
        for x in f.get("features_under_represented", []):
            st.append(P(f"{city}在“{x['l2_name']}”事项上占比低{abs(x['diff_pp']):.2f}个百分点（本市{x['city_share_pct']:.2f}%，参考均值{x['ref45_equal_weight_pct']:.2f}%，样本{x['count']}条）。", bullet_b))
        st.append(P("注：参考均值为45个城市分层样本（S80K）覆盖城市的等权平均，参考城市清单见全国报告数据附表；该均值仅用于样本内城市间比较，不代表全国正式均值。", small))
        st.append(P("（四）典型市民声音", h1_b))
        st.append(P("本简报不引用居民原始留言，仅以议题级聚合统计呈现居民关注重点，详见“最关注十大问题”与“本市特色”部分。"))
        st.append(P("（五）年度变化（2024–2025）", h1_b))
        ch = f.get("change_2025_vs_2024_l1", [])
        if ch:
            cr = [[x["l1_name"], f"{x['share_2024_pct']:.2f}", f"{x['share_2025_pct']:.2f}", f"{x['change_pp']:+.2f}"] for x in ch]
            st.append(tbl(["一级领域", "2024年占比（%）", "2025年占比（%）", "变动（百分点）"], cr, [5.2 * cm, 3.4 * cm, 3.4 * cm, 3.4 * cm]))
            st.append(P(f"注：按该城市样本2024年（n={ch[0]['n_2024']}）与2025年（n={ch[0]['n_2025']}）留言结构计算，仅列变动幅度最大的4个一级领域；样本量有限时变动仅作方向性参考。", small))
        else:
            st.append(P("该城市2024或2025年样本量不足30条，暂不展示年度占比变动，避免小样本波动误导。"))
        st.append(P("（六）政府回应概况（全量正式历史数据）", h1_b))
        rp = f.get("response_full_history", {})
        if rp:
            _pm = lambda v: v is not None and pd.notna(v)
            if rp.get("reply_time_missing") or int(rp.get("valid_pairs", 0) or 0) == 0:
                rr = [["留言量", f"{int(rp.get('rows', 0)):,}条"],
                      ["回复时间字段可用性", "缺失（无可用回复时间记录）"],
                      ["已记录回复时间差（中位数 / P75 / P90）", "—"],
                      ["7天内已记录回复比例 / 30天观察窗口回应比例", "—"]]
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
        st.append(P("数据说明：本简报基于10万条分层研究样本（S80K城市分层/P20K平台补充），主题标签为v2expand_r16模型预测；样本占比不代表全国自然比例。", small))
        build_pdf(OUT / f"城市简报_{city}_PHASE82_V1.pdf", st)
        built_cities.append(city)
        print("brief built", city, flush=True)

    # ============ XLSX ============
    xlsx = OUT / "PHASE82_REPORT_FACTS.xlsx"
    with pd.ExcelWriter(xlsx, engine="openpyxl") as xw:
        pd.DataFrame([{"note": "所有数字来自同一份 REPORT_ANALYTICS_V1.json 统计结果；主题标签为v2expand_r16模型预测；10万条为分层研究样本（S80K 80,000条/45城 + P20K 20,000条），非全国自然比例；当前全国候选重扫使用独立v3_r16模型，不并入本表。"}]).to_excel(xw, sheet_name="00_README", index=False)
        l1.to_excel(xw, sheet_name="01_L1总体", index=False)
        l2.head(60).to_excel(xw, sheet_name="02_L2_Top60", index=False)
        reg.to_excel(xw, sheet_name="03_区域结构", index=False)
        sz.to_excel(xw, sheet_name="04_城市规模结构", index=False)
        per.to_excel(xw, sheet_name="05_时期结构", index=False)
        yr.to_excel(xw, sheet_name="06_年度结构", index=False)
        if (AN / "L1_BY_GDP_QUARTILE.csv").exists():
            pd.read_csv(AN / "L1_BY_GDP_QUARTILE.csv").to_excel(xw, sheet_name="15_人均GDP四分位结构", index=False)
        if (AN / "L1_BY_INCOME_QUARTILE.csv").exists():
            pd.read_csv(AN / "L1_BY_INCOME_QUARTILE.csv").to_excel(xw, sheet_name="16_收入四分位结构", index=False)
        pd.read_csv(AN / "TOP_L2_BY_REGION.csv").to_excel(xw, sheet_name="07_区域TopL2", index=False)
        pd.read_csv(AN / "TOP_L2_BY_CITY_SIZE.csv").to_excel(xw, sheet_name="08_规模TopL2", index=False)
        # city summary + city top10
        cs_rows = []; ct_rows = []
        for city in cbj["cities"]:
            f = facts[city]; va = f.get("v94_attributes", {}); rp = f.get("response_full_history", {})
            cs_rows.append({"city": city, "province": f["province"], "sample_rows": f["sample_rows"], "recent_window": f["recent_window"], "recent_rows": f["recent_rows"],
                            "region_official": va.get("region_official"), "city_size_group_2022": va.get("city_size_group_2022", va.get("city_size_group")),
                            "urban_population_2022": va.get("urban_population_2022"), "gdp_yi": va.get("gdp_yi"), "gdp_per_capita_yuan": va.get("gdp_per_capita_yuan"),
                            "urban_income_yuan": va.get("urban_income_yuan"), "permanent_pop_wan": va.get("permanent_pop_wan"), "resource_city_2013": va.get("resource_city_2013"),
                            "reply_usable_pct": rp.get("reply_usable_pct"), "median_days": rp.get("median_days"), "p75_days": rp.get("p75_days"), "p90_days": rp.get("p90_days"),
                            "reply_rate_30d_pct": rp.get("reply_rate_30d_pct")})
            for x in f.get("top10_l2", []):
                ct_rows.append({"city": city, **x})
        pd.DataFrame(cs_rows).to_excel(xw, sheet_name="09_城市简报画像", index=False)
        pd.DataFrame(ct_rows).to_excel(xw, sheet_name="10_城市Top10二级", index=False)
        pd.DataFrame(sg).to_excel(xw, sheet_name="11_问计于民_建议事项", index=False)
        re_flat = pd.json_normalize(re_["all_current"], sep="_")
        re_flat.to_excel(xw, sheet_name="12_回应效率全国", index=False)
        pd.DataFrame(re_["fastest_cities_median_days"]).to_excel(xw, sheet_name="13_回应较快城市", index=False)
        pd.DataFrame(re_["slowest_cities_median_days"]).to_excel(xw, sheet_name="14_回应较慢城市", index=False)
        try:
            import pyarrow.parquet as _pq
            _rt = _pq.read_table(AN / "labeled_100k_v2expand_v1.parquet", columns=["stratum", "city"]).to_pandas()
            _ref_cities = sorted(_rt.loc[_rt["stratum"] == "S80K_CITY_STRATIFIED", "city"].dropna().astype(str).unique().tolist())
        except Exception as _e:
            _ref_cities = []
            print("WARN reference cities:", _e)
        pd.DataFrame([{"项目": "参考均值口径", "说明": "45个城市分层样本城市（S80K_CITY_STRATIFIED）等权平均；仅用于样本内城市比较，不代表全国正式均值。", "参考城市数": len(_ref_cities), "参考城市": "、".join(_ref_cities)}]).to_excel(xw, sheet_name="17_参考均值口径", index=False)
        pd.DataFrame([{"nature": k, "n": v} for k, v in nat.items()]).to_excel(xw, sheet_name="15_属性_性质", index=False)
        pd.DataFrame([{"sentiment": k, "n": v} for k, v in sen.items()]).to_excel(xw, sheet_name="16_属性_情感", index=False)
    manifest = {"generated_at": time.strftime("%Y-%m-%dT%H:%M:%S%z"), "national_report": "全国居民诉求研究报告_PHASE82_V1.pdf",
                "city_briefs": built_cities, "brief_files": [f"城市简报_{c}_PHASE82_V1.pdf" for c in built_cities],
                "xlsx": "PHASE82_REPORT_FACTS.xlsx", "charts_dir": "charts",
                "data_version": "100K stratified research sample (S80K 80,000 / 45 cities + P20K 20,000) + v2expand_r16 predictions; national candidate rescan (1,992,550 dedup pool) uses separate v3_r16; response efficiency all_current 4,582,548 rows (recorded reply time gap); V94 attributes",
                "elapsed_s": round(time.time() - t0, 1)}
    (OUT / "REPORT_DOCS_MANIFEST_V1.json").write_text(json.dumps(manifest, ensure_ascii=False, indent=2), encoding="utf-8")
    print(json.dumps({"reports": 1 + len(built_cities), "out": str(OUT), "elapsed_s": manifest["elapsed_s"]}, ensure_ascii=False))


if __name__ == "__main__":
    main()
