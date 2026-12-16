#!/usr/bin/env python3
"""Phase 8.2 — render demo city x quarter briefs (PDF) from CITY_QUARTER_BRIEF_FACTS_V1.jsonl.
Used to validate batch city-quarter report generation on full-scan outputs; every page is marked
RESEARCH SAMPLE / partial or full status taken from input summary. Selects top N city-quarter facts by topic_rows."""
from __future__ import annotations

import argparse
import json
import time
from pathlib import Path

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import numpy as np
from reportlab.lib import colors
from reportlab.lib.pagesizes import A4
from reportlab.lib.styles import ParagraphStyle
from reportlab.lib.units import cm
from reportlab.pdfbase import pdfmetrics
from reportlab.pdfbase.ttfonts import TTFont
from reportlab.platypus import BaseDocTemplate, Frame, Image, PageTemplate, Paragraph, Spacer, Table, TableStyle

CQ = Path("/root/autodl-tmp/rads/outputs/phase82/national_rescan_v2_2026/full_scan_city_quarter_v1")
FONT_PATH = "/usr/share/fonts/truetype/wqy/wqy-zenhei.ttc"
pdfmetrics.registerFont(TTFont("WQY", FONT_PATH, subfontIndex=0))
plt.rcParams["font.sans-serif"] = ["WenQuanYi Zen Hei"]
plt.rcParams["axes.unicode_minus"] = False
BODY = "WQY"
PAGE_W, PAGE_H = A4
MARGIN = 1.8 * cm
FRAME_W = PAGE_W - 2 * MARGIN
title_s = ParagraphStyle("t", fontName=BODY, fontSize=17, leading=25, alignment=1, spaceAfter=6)
sub_s = ParagraphStyle("sub", fontName=BODY, fontSize=9.5, leading=14, alignment=1, textColor=colors.HexColor("#444444"), spaceAfter=10)
h1 = ParagraphStyle("h1", fontName=BODY, fontSize=12, leading=18, spaceBefore=8, spaceAfter=3)
body = ParagraphStyle("b", fontName=BODY, fontSize=9.6, leading=16, firstLineIndent=18, wordWrap="CJK", spaceAfter=3)
small = ParagraphStyle("sm", fontName=BODY, fontSize=8.2, leading=12, wordWrap="CJK", textColor=colors.HexColor("#555555"))
cell = ParagraphStyle("c", fontName=BODY, fontSize=8.3, leading=11.5, wordWrap="CJK")
head_s = ParagraphStyle("hs", fontName=BODY, fontSize=8.3, leading=11.5, alignment=1, wordWrap="CJK")
cap = ParagraphStyle("cap", fontName=BODY, fontSize=8.2, leading=11.5, alignment=1, spaceAfter=5, textColor=colors.HexColor("#555555"))
GRID = colors.HexColor("#CCCCCC"); HBG = colors.HexColor("#EDEDED")
TS = TableStyle([("GRID", (0, 0), (-1, -1), 0.4, GRID), ("BACKGROUND", (0, 0), (-1, 0), HBG), ("VALIGN", (0, 0), (-1, -1), "TOP"),
                 ("LEFTPADDING", (0, 0), (-1, -1), 3), ("RIGHTPADDING", (0, 0), (-1, -1), 3),
                 ("TOPPADDING", (0, 0), (-1, -1), 2), ("BOTTOMPADDING", (0, 0), (-1, -1), 2)])


def P(t, s=body):
    return Paragraph(str(t), s)


def tbl(header, rows, widths=None):
    data = [[Paragraph(str(h), head_s) for h in header]] + [[Paragraph(str(c), cell) for c in r] for r in rows]
    t = Table(data, colWidths=widths, repeatRows=1)
    t.setStyle(TS)
    return t


def on_page(status_label):
    def _f(canv, doc):
        canv.saveState()
        canv.setFont(BODY, 8.2); canv.setFillColor(colors.HexColor("#777777"))
        canv.drawString(MARGIN, 1.1 * cm, f"居民诉求季度简报样例（研究稿，AI参考，非人工金标）· {status_label}")
        canv.drawRightString(PAGE_W - MARGIN, 1.1 * cm, f"第 {doc.page} 页")
        canv.setStrokeColor(colors.HexColor("#DDDDDD")); canv.line(MARGIN, 1.45 * cm, PAGE_W - MARGIN, 1.45 * cm)
        canv.restoreState()
    return _f


def build_pdf(path, story, status_label):
    doc = BaseDocTemplate(str(path), pagesize=A4, leftMargin=MARGIN, rightMargin=MARGIN, topMargin=1.5 * cm, bottomMargin=1.8 * cm, title=path.stem)
    frame = Frame(MARGIN, 1.8 * cm, FRAME_W, PAGE_H - 3.3 * cm, id="main")
    doc.addPageTemplates([PageTemplate(id="p", frames=[frame], onPage=on_page(status_label))])
    doc.build(story)


def chart_barh(labels, values, path, title):
    fig, ax = plt.subplots(figsize=(7.2, 4.0), dpi=150)
    y = np.arange(len(labels))[::-1]
    ax.barh(y, values, color="#3A3A3A", height=0.62)
    ax.set_yticks(y); ax.set_yticklabels(labels, fontsize=8.3)
    ax.set_xlabel("样本占比（%）", fontsize=8.3); ax.set_title(title, fontsize=9.5, loc="left")
    for s in ["top", "right"]:
        ax.spines[s].set_visible(False)
    ax.grid(axis="x", color="#E3E3E3", linewidth=0.5); ax.set_axisbelow(True)
    fig.tight_layout(); fig.savefig(path, facecolor="white"); plt.close(fig)


def fmt_attr(v):
    if v is None or (isinstance(v, float) and np.isnan(v)):
        return "—"
    return str(v)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--facts", default=str(CQ / "CITY_QUARTER_BRIEF_FACTS_V1.jsonl"))
    ap.add_argument("--out-dir", default=str(CQ / "demo_briefs_v1"))
    ap.add_argument("--top-n", type=int, default=8)
    ap.add_argument("--status-label", default="PARTIAL_OR_FULL_FROM_FACTS")
    args = ap.parse_args()
    out = Path(args.out_dir); out.mkdir(parents=True, exist_ok=True)
    recs = []
    for line in open(args.facts, encoding="utf-8"):
        line = line.strip()
        if line:
            recs.append(json.loads(line))
    recs = [r for r in recs if r.get("top10_l2")]
    prog_path = Path("/root/autodl-tmp/rads/outputs/phase82/national_rescan_v2_2026/FULL_SCAN_PROGRESS_V1.json")
    scan_status = "UNKNOWN"
    if prog_path.exists():
        pr = json.load(open(prog_path, encoding="utf-8"))
        scan_status = f"SCAN_STATUS={pr.get('status')} ({pr.get('rows_done')}/{pr.get('rows_total')} rows, {pr.get('pct_done')}%)"
    recs.sort(key=lambda r: -int(r.get("topic_rows", 0)))
    picked = recs[: args.top_n]
    built = []
    for r in picked:
        city = str(r["city"]); q = str(r["quarter"])
        safe = f"{city}_{q}".replace("/", "_").replace(" ", "_")
        va = r.get("v94_attributes", {}) or {}
        story = [P(f"{city}居民诉求季度简报样例（{q}）", title_s),
                 P(f"研究样例 ｜ 候选池全量重扫主题标签（AI 参考） ｜ 统计口径：v3_r16 约束推理 ｜ {scan_status} ｜ 生成：{time.strftime('%Y-%m-%d')}", sub_s)]
        story.append(P("（一）城市画像与数据覆盖", h1))
        rows = [["所属区域", fmt_attr(va.get("region_official"))], ["所属省份", fmt_attr(va.get("province"))],
                ["城区人口（2022，万人）", fmt_attr(va.get("urban_population_2022"))],
                ["城市规模组（2022）", fmt_attr(va.get("city_size_group_2022"))],
                ["地区生产总值 GDP（亿元）", fmt_attr(va.get("gdp_yi")) + (f"（{int(va['gdp_yi_year'])}年）" if va.get("gdp_yi_year") else "")],
                ["人均GDP（元）", fmt_attr(va.get("gdp_per_capita_yuan"))],
                ["城镇居民人均可支配收入（元）", fmt_attr(va.get("urban_income_yuan"))],
                ["常住人口（万人）", fmt_attr(va.get("permanent_pop_wan"))],
                ["本市该季度研究样本量", f"{int(r.get('topic_rows', 0)):,}条"],
                ["数据覆盖标记", str(r.get("coverage_flag", "normal"))]]
        story.append(tbl(["指标", "取值"], rows, [5.8 * cm, 10.2 * cm]))
        story.append(P("注：V94 城市属性仅使用真实来源与统计年度，缺失显示为“—”，不推断填充；季度样本为候选池全量重扫中该城市该季度已处理部分的标签统计。", small))
        story.append(P("（二）最关注十大二级事项", h1))
        t10 = r.get("top10_l2", [])[:10]
        rows2 = [[x.get("rank"), f"{x.get('l2_id')} {x.get('l2_name')}", str(x.get("count")), f"{float(x.get('share_pct', 0)):.2f}"] for x in t10]
        story.append(tbl(["排序", "二级事项", "样本条数", "占比（%）"], rows2, [1.4 * cm, 7.2 * cm, 2.6 * cm, 2.4 * cm]))
        if t10:
            chart_path = out / f"brief_{safe}_top10.png"
            chart_barh([x.get("l2_name") for x in t10][::-1], [float(x.get("share_pct", 0)) for x in t10][::-1], chart_path, f"{city} {q} 最关注十大二级事项（n={int(r.get('topic_rows', 0)):,}）")
            story.append(Spacer(1, 3))
            story.append(Image(str(chart_path), width=FRAME_W, height=FRAME_W * 4.0 / 7.2))
            story.append(P(f"图  {city} {q} 最关注十大二级事项", cap))
        story.append(P("（三）本市一级领域结构", h1))
        l1s = sorted(r.get("l1_shares", []), key=lambda x: -float(x.get("count", 0)))[:8]
        rows3 = [[f"{x.get('l1_id')} {x.get('l1_name')}", str(x.get("count")), f"{float(x.get('share_pct', 0)):.2f}"] for x in l1s]
        story.append(tbl(["一级领域", "样本条数", "占比（%）"], rows3, [8.0 * cm, 3.4 * cm, 3.0 * cm]))
        story.append(P("（四）政府回应概况（全量正式历史，已记录回复时间差）", h1))
        rp = r.get("response_recorded_reply_diff")
        if rp:
            rows4 = [["留言量", f"{int(rp.get('rows', 0)):,}条"], ["回复时间可用率", f"{float(rp.get('reply_usable_pct') or 0):.2f}%"],
                     ["有效时长样本", f"{int(rp.get('valid_pairs', 0)):,}条"],
                     ["已记录回复时间差中位数（天）", "—" if rp.get("median_days") is None else f"{float(rp.get('median_days')):.2f}"],
                     ["P75 / P90（天）", "—" if rp.get("p75_days") is None else f"{float(rp.get('p75_days')):.2f} / {float(rp.get('p90_days')):.2f}"],
                     ["7天内已记录回复比例", "—" if rp.get("within7d_pct") is None else f"{float(rp.get('within7d_pct')):.2f}%"],
                     ["30天观察窗口回应比例", "—" if rp.get("reply_rate_30d_pct") is None else f"{float(rp.get('reply_rate_30d_pct')):.2f}%"]]
            story.append(tbl(["指标", "取值"], rows4, [6.0 * cm, 8.0 * cm]))
        else:
            story.append(P("该城市该季度无可用回应统计。", small))
        story.append(P("（五）数据说明与限制", h1))
        story.append(P("本简报为基于全量候选重扫的部分/全量结果生成的季度简报样例：主题标签为 v3_r16 约束推理 AI 参考结果（非人工金标）；回应效率基于全量正式历史单一回复时间字段，指标为“已记录回复时间差”，不等同于首次回应时长；未取得居民原文展示授权，故不引用原文，采用议题级聚合；参考口径（等权/同季可比）为候选方法，需甲方确认。若主题数据为 PARTIAL，本简报不得作为正式季度报告发布。", small))
        pdf = out / f"CITY_QUARTER_BRIEF_{safe}_DEMO.pdf"
        build_pdf(pdf, story, scan_status)
        built.append({"city": city, "quarter": q, "topic_rows": int(r.get("topic_rows", 0)), "coverage_flag": r.get("coverage_flag"), "file": pdf.name})
    summary = {"schema": "rads-city-quarter-demo-briefs-v1", "generated_at": time.strftime("%Y-%m-%dT%H:%M:%S%z"),
               "facts_total": len(recs), "built": len(built), "files": built,
               "note": "Demo briefs from current fact packs; if based on PARTIAL scan results they are internal test samples only."}
    (out / "DEMO_BRIEFS_SUMMARY_V1.json").write_text(json.dumps(summary, ensure_ascii=False, indent=2), encoding="utf-8")
    print(json.dumps({"facts_total": len(recs), "built": len(built)}, ensure_ascii=False))


if __name__ == "__main__":
    main()
