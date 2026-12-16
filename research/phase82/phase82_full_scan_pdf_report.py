#!/usr/bin/env python3
"""Phase 8.2 — render a PDF stage report for national_rescan_v2_2026 full-pool scan from finalized/partial stats.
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
ts = ParagraphStyle("t", fontName=BODY, fontSize=18, leading=26, alignment=1, spaceAfter=6)
ss = ParagraphStyle("s", fontName=BODY, fontSize=9.5, leading=14, alignment=1, textColor=colors.HexColor("#444444"), spaceAfter=8)
h1 = ParagraphStyle("h1", fontName=BODY, fontSize=12.5, leading=19, spaceBefore=9, spaceAfter=3)
bd = ParagraphStyle("b", fontName=BODY, fontSize=9.8, leading=16, firstLineIndent=18, wordWrap="CJK", spaceAfter=3)
sm = ParagraphStyle("sm", fontName=BODY, fontSize=8.3, leading=12.2, wordWrap="CJK", textColor=colors.HexColor("#555555"))
ce = ParagraphStyle("c", fontName=BODY, fontSize=8.4, leading=11.5, wordWrap="CJK")
hs = ParagraphStyle("hs", fontName=BODY, fontSize=8.4, leading=11.5, alignment=1, wordWrap="CJK")
cap = ParagraphStyle("cap", fontName=BODY, fontSize=8.3, leading=11.5, alignment=1, spaceAfter=5, textColor=colors.HexColor("#555555"))
GRID = colors.HexColor("#CCCCCC"); HBG = colors.HexColor("#EDEDED")
TS = TableStyle([("GRID", (0, 0), (-1, -1), 0.4, GRID), ("BACKGROUND", (0, 0), (-1, 0), HBG), ("VALIGN", (0, 0), (-1, -1), "TOP"),
                 ("LEFTPADDING", (0, 0), (-1, -1), 3), ("RIGHTPADDING", (0, 0), (-1, -1), 3), ("TOPPADDING", (0, 0), (-1, -1), 2), ("BOTTOMPADDING", (0, 0), (-1, -1), 2)])


def P(t, s=bd):
    return Paragraph(str(t), s)


def tbl(header, rows, widths=None):
    data = [[Paragraph(str(h), hs) for h in header]] + [[Paragraph(str(c), ce) for c in r] for r in rows]
    t = Table(data, colWidths=widths, repeatRows=1); t.setStyle(TS); return t


def on_page(stamp):
    def _f(canv, doc):
        canv.saveState(); canv.setFont(BODY, 8.2); canv.setFillColor(colors.HexColor("#777777"))
        canv.drawString(M, 1.1 * cm, f"全国居民诉求候选重扫阶段报告（研究稿，AI 参考，非人工金标）· {stamp}")
        canv.drawRightString(PW - M, 1.1 * cm, f"第 {doc.page} 页")
        canv.setStrokeColor(colors.HexColor("#DDDDDD")); canv.line(M, 1.45 * cm, PW - M, 1.45 * cm)
        canv.restoreState()
    return _f


def chart(labels, values, path, title, xlabel="占比（%）"):
    fig, ax = plt.subplots(figsize=(7.3, 0.33 * max(6, len(labels)) + 1.2), dpi=150)
    y = np.arange(len(labels))[::-1]
    ax.barh(y, values, color="#3A3A3A", height=0.62)
    ax.set_yticks(y); ax.set_yticklabels(labels, fontsize=8.2); ax.set_xlabel(xlabel, fontsize=8.2)
    ax.set_title(title, fontsize=9.5, loc="left"); ax.tick_params(axis="x", labelsize=8)
    for s in ["top", "right"]:
        ax.spines[s].set_visible(False)
    ax.grid(axis="x", color="#E3E3E3", linewidth=0.5); ax.set_axisbelow(True)
    fig.tight_layout(); fig.savefig(path, facecolor="white"); plt.close(fig)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--out-dir", default=str(BASE / "full_scan_report_v1"))
    args = ap.parse_args()
    out = Path(args.out_dir); out.mkdir(parents=True, exist_ok=True)
    stats = json.load(open(BASE / "full_scan_stats_v1/FULL_SCAN_STATS_V1.json", encoding="utf-8"))
    rep = json.load(open(BASE / "FULL_SCAN_REPORT_V1.json", encoding="utf-8")) if (BASE / "FULL_SCAN_REPORT_V1.json").exists() else {}
    prog = json.load(open(BASE / "FULL_SCAN_PROGRESS_V1.json", encoding="utf-8")) if (BASE / "FULL_SCAN_PROGRESS_V1.json").exists() else {}
    l1 = pd.read_csv(BASE / "full_scan_stats_v1/NATIONAL_L1_DISTRIBUTION.csv")
    l2 = pd.read_csv(BASE / "full_scan_stats_v1/NATIONAL_L2_DISTRIBUTION.csv")
    complete = bool(stats.get("status") == "COMPLETE" and int(stats.get("rows", 0)) == 1992550)
    status = "COMPLETE" if complete else "PARTIAL_IN_PROGRESS"
    stamp = f"SCAN_STATUS={prog.get('status', status)} rows={prog.get('rows_done', stats.get('rows'))}/{prog.get('rows_total', 1992550)} ({prog.get('pct_done', 0)}%)"
    f1 = out / "fig_l1.png"; chart([r.l1_name for r in l1.itertuples()], [float(r.share_pct) for r in l1.itertuples()], f1, f"一级领域分布（{status}，n={int(stats.get('rows', 0)):,}）")
    top15 = l2.head(15)[::-1]
    f2 = out / "fig_top15_l2.png"; chart([r.l2_name for r in top15.itertuples()], [float(r.share_pct) for r in top15.itertuples()], f2, f"前15个二级事项（{status}，n={int(stats.get('rows', 0)):,}）")
    st = [P("全国居民诉求候选重扫阶段报告", ts),
          P(f"national_rescan_v2_2026 ｜ 状态：{status} ｜ 标签：v3_r16 约束推理（AI 参考，非人工金标） ｜ 生成：{time.strftime('%Y-%m-%d %H:%M')}", ss)]
    if not complete:
        st.append(P("<b>重要提示：本报告为部分结果（PARTIAL_IN_PROGRESS），全量扫描仍在后台运行，不得将本报告数字作为全量最终统计对外发布。</b>", ParagraphStyle("warn", fontName=BODY, fontSize=9.6, leading=15, textColor=colors.HexColor("#9C0006"), wordWrap="CJK")))
    st.append(P("一、范围与方法", h1))
    st.append(P(f"对象为全国去重候选池 1,992,550 行（349 城；由 4,582,548 条正式历史过滤与去重得到），按 1,002 个约 2,000 行分片可续跑处理；当前已处理 {int(stats.get('rows', 0)):,} 行（{int(stats.get('shards_used', 0))}/{prog.get('n_shards_total', 1002)} 片），解析率 {stats.get('parse_rate')}、合法二级率 {stats.get('legal_l2_rate')}，活跃一级 {stats.get('active_l1')} / 二级 {stats.get('active_l2')}，次要标签非空率 {float(stats.get('secondary_nonempty_rate', 0))*100:.2f}%。分类由选定模型 v3_r16 在结构化约束下生成（主标签+最多 2 个次标签），标签为 AI 参考结果，不是人工金标；分片统计为部分池结果，且池按来源顺序组织，当前城市/平台覆盖可能不完整。"))
    st.append(P("二、一级领域分布", h1))
    rows = [[i + 1, f"{r.l1_id} {r.l1_name}", f"{int(r.count):,}", f"{float(r.share_pct):.2f}"] for i, r in enumerate(l1.itertuples())]
    st.append(tbl(["排序", "一级领域", "样本条数", "占比（%）"], rows, [1.4 * cm, 6.4 * cm, 2.8 * cm, 2.4 * cm]))
    st.append(Spacer(1, 3)); st.append(Image(str(f1), width=FW, height=FW * (0.33 * max(6, len(l1)) + 1.2) / 7.3)); st.append(P("图1 一级领域分布（候选重扫当前结果）", cap))
    st.append(P("三、前15个二级事项", h1))
    rows2 = [[i + 1, f"{r.l2_id} {r.l2_name}", f"{int(r.count):,}", f"{float(r.share_pct):.2f}"] for i, r in enumerate(l2.head(15).itertuples())]
    st.append(tbl(["排序", "二级事项", "样本条数", "占比（%）"], rows2, [1.4 * cm, 6.4 * cm, 2.8 * cm, 2.4 * cm]))
    st.append(Spacer(1, 3)); st.append(Image(str(f2), width=FW, height=FW * (0.33 * 15 + 1.2) / 7.3)); st.append(P("图2 前15个二级事项（候选重扫当前结果）", cap))
    st.append(P("四、质量核验与限制", h1))
    st.append(P("10K 试点（250 城/241 平台）解析/合法率 1.0/1.0、吞吐 5.52 条/s；500 条分层 QC 的锚定复核 SUPPORT 为 90.6%，但去锚定盲复核与 SFT 的 L1 一致率为 75.8%、L2 为 66.45%，提示锚定会抬高支持率，真实语义准确率仍需人工金标验证。次要议题预测率偏低（约 4%）、次要 F1 弱；全量扫描为 AI 参考候选标签，不能直接用作正式统计。", sm))
    if rep.get("stats_top"):
        st.append(P("五、版本与产物", h1))
        st.append(P(f"数据版本：national_rescan_v2_2026 / v3_r16 / 统计生成时间 {stats.get('generated_at')}；进度见 FULL_SCAN_PROGRESS_V1.json，分布表见 full_scan_stats_v1/，城市×季度聚合见 full_scan_city_quarter_v1/，最终完成状态以 FULL_SCAN_FINALIZED_V1.json 为准。", sm))
    pdf_path = out / f"全国居民诉求候选重扫阶段报告_{status}.pdf"
    doc = BaseDocTemplate(str(pdf_path), pagesize=A4, leftMargin=M, rightMargin=M, topMargin=1.5 * cm, bottomMargin=1.8 * cm, title=pdf_path.stem)
    doc.addPageTemplates([PageTemplate(id="p", frames=[Frame(M, 1.8 * cm, FW, PH - 3.3 * cm, id="m")], onPage=on_page(stamp))])
    doc.build(st)
    summ = {"schema": "rads-full-scan-pdf-report-v1", "generated_at": time.strftime("%Y-%m-%dT%H:%M:%S%z"), "status": status, "rows_in_report": int(stats.get("rows", 0)), "pdf": pdf_path.name, "note": "PARTIAL reports are internal only; regenerate after COMPLETE."}
    (out / "FULL_SCAN_PDF_REPORT_SUMMARY_V1.json").write_text(json.dumps(summ, ensure_ascii=False, indent=2), encoding="utf-8")
    print(json.dumps({"status": status, "pdf": pdf_path.name, "rows": int(stats.get("rows", 0))}, ensure_ascii=False))


if __name__ == "__main__":
    main()
