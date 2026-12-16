#!/usr/bin/env python3
"""Phase 8.2 — render a PDF research report for national_rescan_v2_2026 full-pool scan from finalized/partial stats.
Always stamps the real scan status (PARTIAL_IN_PROGRESS / COMPLETE); partial outputs are internal only."""
from __future__ import annotations

import argparse
import json
import time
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

BASE = Path("/root/autodl-tmp/rads/outputs/phase82/national_rescan_v2_2026")
FONT = "/usr/share/fonts/truetype/wqy/wqy-zenhei.ttc"
pdfmetrics.registerFont(TTFont("WQY", FONT, subfontIndex=0))
plt.rcParams["font.sans-serif"] = ["WenQuanYi Zen Hei"]
plt.rcParams["axes.unicode_minus"] = False
BODY = "WQY"; PW, PH = A4; M = 1.8 * cm; FW = PW - 2 * M
ts = ParagraphStyle("t", fontName=BODY, fontSize=17.5, leading=25, alignment=1, spaceAfter=6)
ss = ParagraphStyle("s", fontName=BODY, fontSize=9.3, leading=14, alignment=1, textColor=colors.HexColor("#444444"), spaceAfter=8)
h1 = ParagraphStyle("h1", fontName=BODY, fontSize=12.5, leading=19, spaceBefore=9, spaceAfter=3)
bd = ParagraphStyle("b", fontName=BODY, fontSize=9.8, leading=16, firstLineIndent=18, wordWrap="CJK", spaceAfter=3)
sm = ParagraphStyle("sm", fontName=BODY, fontSize=8.3, leading=12.2, wordWrap="CJK", textColor=colors.HexColor("#555555"))
ce = ParagraphStyle("c", fontName=BODY, fontSize=8.1, leading=11.0, wordWrap="CJK")
hs = ParagraphStyle("hs", fontName=BODY, fontSize=8.2, leading=11.2, alignment=1, wordWrap="CJK")
cap = ParagraphStyle("cap", fontName=BODY, fontSize=8.3, leading=11.5, alignment=1, spaceAfter=5, textColor=colors.HexColor("#555555"))
GRID = colors.HexColor("#CCCCCC"); HBG = colors.HexColor("#EDEDED")
TS = TableStyle([("GRID", (0, 0), (-1, -1), 0.4, GRID), ("BACKGROUND", (0, 0), (-1, 0), HBG), ("VALIGN", (0, 0), (-1, -1), "TOP"),
                 ("LEFTPADDING", (0, 0), (-1, -1), 3), ("RIGHTPADDING", (0, 0), (-1, -1), 3), ("TOPPADDING", (0, 0), (-1, -1), 2), ("BOTTOMPADDING", (0, 0), (-1, -1), 2)])


def P(t, s=bd):
    return Paragraph(str(t), s)


def tbl(header, rows, widths=None):
    data = [[Paragraph(str(h), hs) for h in header]] + [[Paragraph(str(c), ce) for c in r] for r in rows]
    t = Table(data, colWidths=widths, repeatRows=1); t.setStyle(TS); return t


def on_page(stamp, partial):
    def _f(canv, doc):
        canv.saveState(); canv.setFont(BODY, 8.0); canv.setFillColor(colors.HexColor("#777777"))
        label = "阶段报告（部分结果，内部）" if partial else "全量重扫报告"
        canv.drawString(M, 1.1 * cm, f"全国居民诉求候选重扫{label} · 研究稿，AI 参考，非人工金标 · {stamp}")
        canv.drawRightString(PW - M, 1.1 * cm, f"第 {doc.page} 页")
        canv.setStrokeColor(colors.HexColor("#DDDDDD")); canv.line(M, 1.45 * cm, PW - M, 1.45 * cm)
        canv.restoreState()
    return _f


def chart_h(labels, values, path, title, xlabel="占比（%）", width=0.62, figw=7.3):
    fig, ax = plt.subplots(figsize=(figw, 0.33 * max(6, len(labels)) + 1.2), dpi=150)
    y = np.arange(len(labels))[::-1]
    ax.barh(y, values, color="#3A3A3A", height=width)
    ax.set_yticks(y); ax.set_yticklabels(labels, fontsize=8.2); ax.set_xlabel(xlabel, fontsize=8.2)
    ax.set_title(title, fontsize=9.5, loc="left"); ax.tick_params(axis="x", labelsize=8)
    for s in ["top", "right"]:
        ax.spines[s].set_visible(False)
    ax.grid(axis="x", color="#E3E3E3", linewidth=0.5); ax.set_axisbelow(True)
    fig.tight_layout(); fig.savefig(path, facecolor="white"); plt.close(fig)


def read_csv(path):
    return pd.read_csv(path, encoding="utf-8-sig")


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--out-dir", default=str(BASE / "full_scan_report_v1"))
    args = ap.parse_args()
    out = Path(args.out_dir); out.mkdir(parents=True, exist_ok=True)
    stats = json.load(open(BASE / "full_scan_stats_v1/FULL_SCAN_STATS_V1.json", encoding="utf-8"))
    rep = json.load(open(BASE / "FULL_SCAN_REPORT_V1.json", encoding="utf-8")) if (BASE / "FULL_SCAN_REPORT_V1.json").exists() else {}
    prog = json.load(open(BASE / "FULL_SCAN_PROGRESS_V1.json", encoding="utf-8")) if (BASE / "FULL_SCAN_PROGRESS_V1.json").exists() else {}
    l1 = read_csv(BASE / "full_scan_stats_v1/NATIONAL_L1_DISTRIBUTION.csv")
    l2 = read_csv(BASE / "full_scan_stats_v1/NATIONAL_L2_DISTRIBUTION.csv")
    complete = bool(stats.get("status") == "COMPLETE" and int(stats.get("rows", 0)) == 1992550)
    status = "COMPLETE" if complete else "PARTIAL_IN_PROGRESS"
    stamp = f"SCAN_STATUS={prog.get('status', status)} rows={prog.get('rows_done', stats.get('rows'))}/{prog.get('rows_total', 1992550)} ({prog.get('pct_done', 0)}%)"
    doc_title = "全国居民诉求候选重扫报告" if complete else "全国居民诉求候选重扫阶段报告"
    f1 = out / "fig_l1.png"; chart_h([r.l1_name for r in l1.itertuples()], [float(r.share_pct) for r in l1.itertuples()], f1, f"一级领域分布（{status}，n={int(stats.get('rows', 0)):,}）")
    top15 = l2.head(15)[::-1]
    f2 = out / "fig_top15_l2.png"; chart_h([r.l2_name for r in top15.itertuples()], [float(r.share_pct) for r in top15.itertuples()], f2, f"前15个二级事项（{status}，n={int(stats.get('rows', 0)):,}）")
    st = [P(doc_title, ts),
          P(f"national_rescan_v2_2026 ｜ 状态：{status} ｜ 标签：v3_r16 约束推理（AI 参考，非人工金标） ｜ 生成：{time.strftime('%Y-%m-%d %H:%M')}", ss)]
    if not complete:
        st.append(P("<b>重要提示：本报告为部分结果（PARTIAL_IN_PROGRESS），全量扫描仍在后台运行，不得将本报告数字作为全量最终统计对外发布。</b>", ParagraphStyle("warn", fontName=BODY, fontSize=9.6, leading=15, textColor=colors.HexColor("#9C0006"), wordWrap="CJK")))
    st.append(P("一、范围与方法", h1))
    st.append(P(f"对象为全国去重候选池 1,992,550 行（349 城；由 4,582,548 条正式历史过滤与去重得到：current 4,582,548 → 过滤后 4,526,991 → 去重池 1,992,550；stat-usable 4,558,403 = 4,582,548 − 24,145 重复入库），按 1,002 个约 2,000 行分片可续跑处理；当前已处理 {int(stats.get('rows', 0)):,} 行（{int(stats.get('shards_used', 0))}/{prog.get('n_shards_total', 1002)} 片），解析率 {stats.get('parse_rate')}、合法二级率 {stats.get('legal_l2_rate')}，活跃一级 {stats.get('active_l1')} / 二级 {stats.get('active_l2')}，次要标签非空率 {float(stats.get('secondary_nonempty_rate', 0))*100:.2f}%。分类由选定模型 v3_r16 在结构化约束下生成（主标签+最多 2 个次标签），标签为 AI 参考结果，不是人工金标；分片统计在部分状态下按来源顺序覆盖，城市/平台/季度分布可能偏向已处理分片。"))
    st.append(P("二、一级领域分布", h1))
    rows = [[i + 1, f"{r.l1_id} {r.l1_name}", f"{int(r.count):,}", f"{float(r.share_pct):.2f}"] for i, r in enumerate(l1.itertuples())]
    st.append(tbl(["排序", "一级领域", "样本条数", "占比（%）"], rows, [1.4 * cm, 6.4 * cm, 2.8 * cm, 2.4 * cm]))
    st.append(Spacer(1, 3)); st.append(Image(str(f1), width=FW, height=FW * (0.33 * max(6, len(l1)) + 1.2) / 7.3)); st.append(P("图1 一级领域分布（候选重扫当前结果）", cap))
    st.append(P("三、前15个二级事项", h1))
    rows2 = [[i + 1, f"{r.l2_id} {r.l2_name}", f"{int(r.count):,}", f"{float(r.share_pct):.2f}"] for i, r in enumerate(l2.head(15).itertuples())]
    st.append(tbl(["排序", "二级事项", "样本条数", "占比（%）"], rows2, [1.4 * cm, 6.4 * cm, 2.8 * cm, 2.4 * cm]))
    st.append(Spacer(1, 3)); st.append(Image(str(f2), width=FW, height=FW * (0.33 * 15 + 1.2) / 7.3)); st.append(P("图2 前15个二级事项（候选重扫当前结果）", cap))

    p_city = BASE / "full_scan_stats_v1/BY_CITY_L1.csv"
    p_city_l2 = BASE / "full_scan_stats_v1/BY_CITY_TOP10_L2.csv"
    if p_city.exists():
        bc = read_csv(p_city)
        city_rows = bc.groupby("city", as_index=False)["city_rows"].max().sort_values("city_rows", ascending=False)
        top_cities = city_rows.head(12)["city"].tolist()
        f3 = out / "fig_top12_cities.png"
        cr = city_rows.head(12)
        chart_h(cr["city"].tolist(), cr["city_rows"].astype(float).tolist(), f3, f"样本量前12城市（{status}）", xlabel="样本条数", width=0.6)
        top_l2 = {}
        if p_city_l2.exists():
            bl2 = read_csv(p_city_l2)
            bl2 = bl2[bl2["rank"].astype(int) == 1]
            top_l2 = {str(r.city): (str(r.l2_name), float(r.share_pct)) for r in bl2.itertuples()}
        st.append(P("四、城市覆盖概览", h1))
        rows3 = []
        for i, c in enumerate(top_cities):
            sub = bc[bc["city"] == c].sort_values("count", ascending=False)
            crow = int(sub["city_rows"].max())
            if len(sub):
                r0 = sub.iloc[0]
                l1s = f"{r0['l1_name']}（{float(r0['share_pct']):.2f}%）"
            else:
                l1s = "—"
            l2s = "—"
            if c in top_l2:
                l2s = f"{top_l2[c][0]}（{top_l2[c][1]:.2f}%）"
            rows3.append([i + 1, c, f"{crow:,}", l1s, l2s])
        st.append(tbl(["排序", "城市", "样本条数", "首位一级领域（占比）", "首位二级事项（占比）"], rows3, [1.2 * cm, 2.4 * cm, 2.1 * cm, 5.0 * cm, 5.6 * cm]))
        st.append(Spacer(1, 3)); st.append(Image(str(f3), width=FW, height=FW * (0.33 * max(6, 12) + 1.2) / 7.3)); st.append(P("图3 样本量前12城市（部分状态下列序受已完成分片来源顺序影响）", cap))

    p_q = BASE / "full_scan_stats_v1/BY_QUARTER_L1.csv"
    if p_q.exists():
        bq = read_csv(p_q)
        q = bq["quarter"].astype(str)
        bq = bq[q.str.match(r"^\d{4}Q[1-4]$")].copy()
        if len(bq):
            bq["year"] = bq["quarter"].astype(str).str[:4]
            q_rows = bq.groupby(["year", "quarter"], as_index=False)["quarter_rows"].first()
            year_rows = q_rows.groupby("year")["quarter_rows"].sum()
            top5_ids = l1.head(5)["l1_id"].tolist()
            st.append(P("五、年度结构（前5个一级领域占比）", h1))
            hdr = ["年份", "样本行数"] + [f"{r.l1_name}" for r in l1.head(5).itertuples()]
            rows4 = []
            for yr in sorted(bq["year"].unique()):
                sub = bq[bq["year"] == yr]
                tot = float(year_rows.get(yr, 0))
                vals = []
                for lid in top5_ids:
                    c = float(sub.loc[sub["primary_l1"] == lid, "count"].sum())
                    vals.append(f"{100.0 * c / tot:.1f}%" if tot > 0 else "—")
                rows4.append([yr, f"{int(tot):,}"] + vals)
            st.append(tbl(hdr, rows4, [1.5 * cm, 2.3 * cm] + [2.7 * cm] * 5))
            st.append(P("注：季度/年份来自原始留言时间字段，早期季度样本稀薄；完整季度×一级领域表见 full_scan_stats_v1/BY_QUARTER_L1.csv。", sm))

    p_pf = BASE / "full_scan_stats_v1/BY_TOP30_PLATFORM_L1.csv"
    if p_pf.exists():
        bp = read_csv(p_pf)
        pr = bp.groupby("platform_key", as_index=False)["platform_rows"].max().sort_values("platform_rows", ascending=False).head(10)
        st.append(P("六、主要来源平台（样本量前10）", h1))
        rows5 = []
        for i, r in enumerate(pr.itertuples()):
            sub = bp[bp["platform_key"] == r.platform_key].sort_values("count", ascending=False)
            l1row = sub.iloc[0] if len(sub) else None
            l1s = f"{l1row['primary_l1']}（{float(l1row['share_pct']):.2f}%）" if l1row is not None else "—"
            rows5.append([i + 1, str(r.platform_key), f"{int(r.platform_rows):,}", l1s])
        st.append(tbl(["排序", "平台键", "样本条数", "首位一级领域（占比）"], rows5, [1.2 * cm, 7.4 * cm, 2.4 * cm, 5.3 * cm]))

    st.append(P("七、质量核验与限制", h1))
    st.append(P("10K 试点（250 城/241 平台）解析/合法率 1.0/1.0、吞吐 5.52 条/s；500 条分层 QC 的锚定复核 SUPPORT 为 90.6%，但去锚定盲复核与 SFT 的 L1 一致率为 75.8%、L2 为 66.45%，提示锚定会抬高支持率，真实语义准确率仍需人工金标验证。次要议题预测率偏低（约 4%）、次要 F1 弱；全量扫描为 AI 参考候选标签，不能直接用作正式统计。", sm))
    st.append(P("补充（不依赖模型分类的全量正式历史口径）：回应效率审计覆盖 4,582,548 行，留言时间覆盖 99.40%、回复原始覆盖 95.39%、无可用回复 4.61%，有效非负样本 4,328,793，已记录回复时间差中位数 4.0 天（P75 8 / P90 13.09），90 天观察窗回应率 94.48%，城市×季度 8,653 组；回应方式盲标 1,119 条可归类率 91.96%；性质/情感属性 SFT dev 与 AI 参考一致 92.5%/92.08%（基座 81.67%/90.0%）。以上均为 AI 参考，非人工金标。", sm))
    st.append(P("八、版本与产物", h1))
    st.append(P(f"数据版本：national_rescan_v2_2026 / v3_r16 / 统计生成时间 {stats.get('generated_at')}；进度见 FULL_SCAN_PROGRESS_V1.json，分布与城市/季度/平台表见 full_scan_stats_v1/，城市×季度聚合与简报事实包见 full_scan_city_quarter_v1/，完整收尾状态以 FULL_SCAN_FINALIZED_V1.json 为准。城市属性参考 V94 289 城库（分项覆盖有限，缺失不推断）；城市季度简报仅对样本量充足组合生成，并显式标注数据不足/缺失，不使用居民原文。", sm))
    pdf_path = out / f"{doc_title}_{status}.pdf"
    doc = BaseDocTemplate(str(pdf_path), pagesize=A4, leftMargin=M, rightMargin=M, topMargin=1.5 * cm, bottomMargin=1.8 * cm, title=pdf_path.stem)
    doc.addPageTemplates([PageTemplate(id="p", frames=[Frame(M, 1.8 * cm, FW, PH - 3.3 * cm, id="m")], onPage=on_page(stamp, not complete))])
    doc.build(st)
    summ = {"schema": "rads-full-scan-pdf-report-v1", "generated_at": time.strftime("%Y-%m-%dT%H:%M:%S%z"), "status": status, "rows_in_report": int(stats.get("rows", 0)), "pdf": pdf_path.name, "note": "PARTIAL reports are internal only; regenerate after COMPLETE."}
    (out / "FULL_SCAN_PDF_REPORT_SUMMARY_V1.json").write_text(json.dumps(summ, ensure_ascii=False, indent=2), encoding="utf-8")
    print(json.dumps({"status": status, "pdf": pdf_path.name, "rows": int(stats.get("rows", 0))}, ensure_ascii=False))


if __name__ == "__main__":
    main()
