"""Pure-stdlib Markdown and standalone HTML exporters (offline vector SVG charts)."""
from __future__ import annotations

import html
from typing import Any

from .svg_charts import render_svg


def _fmt_val(v: Any, unit: str = "") -> str:
    if isinstance(v, bool):
        return str(v)
    if isinstance(v, (int, float)):
        s = f"{float(v):.2f}"
        return f"{s}{unit}" if unit else s
    return "" if v is None else str(v)


def _md_cell(s: Any) -> str:
    text = "" if s is None else str(s)
    return text.replace("|", "\\|").replace("\n", " ").replace("\r", " ")


def _md_table(headers: list[str], rows: list[list[Any]], note: str) -> str:
    lines = []
    lines.append("| " + " | ".join(_md_cell(h) for h in headers) + " |")
    lines.append("| " + " | ".join("---" for _ in headers) + " |")
    for r in rows:
        cells = list(r)[: len(headers)] + [""] * max(0, len(headers) - len(r))
        lines.append("| " + " | ".join(_md_cell(c) for c in cells) + " |")
    note_text = note if note and ("分母" in note or "占比" in note or "比例" in note) else (
        (note + "；" if note else "") + "分母与占比口径同对应正文及图注说明。"
    )
    lines.append("")
    lines.append(f"> 注：{note_text}" if not note_text.startswith("注：") else f"> {note_text}")
    lines.append("")
    return "\n".join(lines)


def _series_matrix(chart: dict) -> tuple[list[str], list[str], list[list[float]]]:
    labels = [str(x) for x in chart.get("labels", [])]
    series = list(chart.get("series", []))
    col_names = [str(s.get("name", f"系列{i+1}")) for i, s in enumerate(series)]
    mat: list[list[float]] = []
    extra = chart.get("extra") or {}
    raw_mat = extra.get("matrix")
    use_extra = (
        isinstance(raw_mat, list)
        and len(raw_mat) == len(labels)
        and all(isinstance(r, list) and len(r) == len(series) for r in raw_mat)
    )
    for j in range(len(labels)):
        if use_extra:
            mat.append([float(x) for x in raw_mat[j]])
        else:
            row = []
            for s in series:
                vals = s.get("values", [])
                row.append(float(vals[j]) if j < len(vals) else 0.0)
            mat.append(row)
    return labels, col_names, mat


def _chart_markdown(chart: dict) -> str:
    kind = str(chart.get("kind", ""))
    unit = str(chart.get("unit", "%"))
    title = str(chart.get("title", "图表"))
    note = str(chart.get("note") or "")
    out: list[str] = [f"**{title}**", ""]
    labels = [str(x) for x in chart.get("labels", [])]
    series = list(chart.get("series", []))

    if kind == "stacked_barh":
        seg_headers = ["类别"] + [str(s.get("name", f"部分{i+1}")) for i, s in enumerate(series)]
        seg_rows = []
        for j, lab in enumerate(labels):
            row = [lab]
            for s in series:
                vals = s.get("values", [])
                v = vals[j] if j < len(vals) else 0.0
                row.append(_fmt_val(v, unit))
            seg_rows.append(row)
        out.append(_md_table(seg_headers, seg_rows, note))

        extra = chart.get("extra") or {}
        by_label = extra.get("items_by_label")
        if isinstance(by_label, dict) and by_label:
            item_headers = ["一级领域", "第一位事项（组内占比）", "第二位事项（组内占比）", "第三位事项（组内占比）", "其他事项占比"]
            item_rows = []
            for lab in labels:
                info = by_label.get(lab, {})
                if isinstance(info, dict):
                    top3 = info.get("top3") or []
                    other = info.get("other") or {}
                else:
                    top3 = list(info)[:3]
                    other = {}
                cells = [lab]
                for k in range(3):
                    if k < len(top3) and isinstance(top3[k], dict):
                        it = top3[k]
                        cells.append(f"{it.get('l2_name', '')}（{_fmt_val(it.get('share_in_l1_pct', 0), '%')}，{it.get('count', 0)}条）")
                    else:
                        cells.append("—")
                oth_share = other.get("share_in_l1_pct", 0) if isinstance(other, dict) else 0
                oth_cnt = other.get("count", 0) if isinstance(other, dict) else 0
                cells.append(f"{_fmt_val(oth_share, '%')}（{oth_cnt}条）")
                item_rows.append(cells)
            out.append("各组分段对应的真实二级事项名称（分母为该一级领域有效分类留言数）：")
            out.append("")
            out.append(_md_table(item_headers, item_rows, note))
    elif kind == "heatmap":
        labels2, col_names, mat = _series_matrix(chart)
        headers = ["分组（行）"] + col_names
        rows = [[labels2[j]] + [_fmt_val(v, unit) for v in mat[j]] for j in range(len(labels2))]
        hm_note = note + "；矩阵行=labels、列=series，单元格matrix[j][i]=series[i].values[j]，颜色深浅与数值均表示组内占比"
        out.append(_md_table(headers, rows, hm_note))
    else:
        xname = str(chart.get("x_label") or ("年份" if kind == "line" else "类别"))
        headers = [xname] + [str(s.get("name", f"系列{i+1}")) for i, s in enumerate(series)]
        rows = []
        for j, lab in enumerate(labels):
            row = [lab]
            for s in series:
                vals = s.get("values", [])
                v = vals[j] if j < len(vals) else 0.0
                row.append(_fmt_val(v, unit))
            rows.append(row)
        out.append(_md_table(headers, rows, note))

        extra = chart.get("extra") or {}
        cohort_series = extra.get("fixed_cohort_series")
        if kind == "line" and isinstance(cohort_series, list) and cohort_series:
            c_headers = [xname] + [str(s.get("name", "")) for s in cohort_series]
            c_rows = []
            for j, lab in enumerate(labels):
                row = [lab]
                for s in cohort_series:
                    vals = s.get("values", [])
                    v = vals[j] if j < len(vals) else 0.0
                    row.append(_fmt_val(v, unit))
                c_rows.append(row)
            cnote = "固定连续城市对照组占比（分母为对照组内同期有效分类留言数，与全样本占比分母不同，二者对照阅读）：" + note
            out.append(_md_table(c_headers, c_rows, cnote))
    return "\n".join(out)


def render_markdown(report: dict) -> str:
    """Render full report dict to Markdown with real tables for every chart/table."""
    lines: list[str] = []
    title = str(report.get("title", "全国居民政策诉求研究报告"))
    lines.append(f"# {title}")
    lines.append("")
    lines.append(
        f"- 报告期间：{report.get('period_label', report.get('period', ''))}｜"
        f"发布包版本：{report.get('release_id', '')}｜标签体系：{report.get('taxonomy_version', '')}｜"
        f"城市属性底表：{report.get('city_master_version', '')}"
    )
    lines.append(
        f"- 正文汉字数：{report.get('han_char_count', '')}｜去空白字符数：{report.get('non_space_char_count', '')}｜"
        f"事实包哈希：{report.get('factpack_sha256', '')[:16]}…｜付费API调用：{'是' if report.get('paid_api_used') else '否（确定性统计与模板生成）'}"
    )
    lines.append("")

    for block in report.get("blocks", []):
        btype = block.get("type")
        if btype == "h1":
            # Document title already emitted at top from report['title']
            continue
        elif btype == "h2":
            lines.append(f"## {block.get('text', '')}")
        elif btype == "h3":
            lines.append(f"### {block.get('text', '')}")
        elif btype == "p":
            lines.append(str(block.get("text", "")))
        elif btype == "note":
            txt = str(block.get("text", ""))
            lines.append(f"> {txt}" if txt.startswith("注：") else f"> 注：{txt}")
        elif btype == "meta":
            meta_rows = [[it.get("label", ""), it.get("value", "")] for it in block.get("items", [])]
            lines.append(_md_table(["项目", "内容"], meta_rows, "元信息说明：统计时段、版本与生成方式标识，不涉及留言占比分母。"))
        elif btype == "table":
            if block.get("title"):
                lines.append(f"**{block['title']}**")
                lines.append("")
            cols = block.get("columns", [])
            headers = [str(c.get("label", c.get("key", ""))) for c in cols]
            rows = [[r.get(c.get("key", ""), "") for c in cols] for r in block.get("rows", [])]
            lines.append(_md_table(headers, rows, str(block.get("note") or "")))
        elif btype == "chart":
            chart = block.get("chart") or {}
            lines.append(_chart_markdown(chart))
        lines.append("")
    return "\n".join(lines).strip() + "\n"


_PRINT_CSS = """
@page { size: A4; margin: 20mm 18mm 22mm 18mm; }
* { box-sizing: border-box; }
body {
  font-family: "SimSun", "Songti SC", "Noto Serif CJK SC", serif;
  color: #1f2937; background: #f3f4f6; margin: 0; padding: 24px 12px;
  font-size: 16px; line-height: 1.85;
}
.report { max-width: 1000px; margin: 0 auto; background: #ffffff; padding: 44px 52px; box-shadow: 0 2px 14px rgba(0,0,0,0.08); }
h1 { font-size: 26px; color: #1b365d; text-align: center; margin: 8px 0 18px; line-height: 1.45; letter-spacing: 1px; break-after: avoid; page-break-after: avoid; }
h2 { font-size: 21px; color: #1b365d; border-bottom: 2px solid #1b365d; padding-bottom: 6px; margin: 30px 0 14px; break-after: avoid; page-break-after: avoid; }
h3 { font-size: 18px; color: #24466e; margin: 22px 0 10px; break-after: avoid; page-break-after: avoid; }
p { margin: 10px 0; text-align: justify; text-indent: 2em; orphans: 3; widows: 3; }
.meta-table { width: 100%; border-collapse: collapse; margin: 10px 0 22px; font-size: 14px; }
.meta-table th, .meta-table td { border: 1px solid #cbd5e1; padding: 6px 10px; text-align: left; }
.meta-table th { background: #eaf0f7; color: #1b365d; width: 190px; font-weight: bold; }
.table-wrap { width: 100%; overflow-x: auto; margin: 12px 0 20px; break-inside: avoid; page-break-inside: avoid; }
.table-title { font-weight: bold; color: #1b365d; margin: 12px 0 6px; font-size: 15px; break-after: avoid; page-break-after: avoid; }
table.data { width: 100%; border-collapse: collapse; font-size: 13px; }
table.data thead { display: table-header-group; }
table.data tr { break-inside: avoid; page-break-inside: avoid; }
table.data th { background: #1b365d; color: #ffffff; border: 1px solid #1b365d; padding: 6px 8px; text-align: center; font-weight: bold; }
table.data td { border: 1px solid #cbd5e1; padding: 5px 8px; text-align: center; }
table.data tbody tr:nth-child(even) td { background: #f8fafc; }
.note { font-size: 13px; color: #4b5563; background: #f6f8fa; border-left: 4px solid #4e8da6; padding: 8px 12px; margin: 8px 0 14px; line-height: 1.65; break-inside: avoid; page-break-inside: avoid; }
figure.chart-block { margin: 16px 0 22px; padding: 12px 10px 8px; border: 1px solid #dbe3ee; border-radius: 4px; background: #ffffff; break-inside: avoid; page-break-inside: avoid; }
figcaption.chart-title { text-align: center; font-weight: bold; color: #1b365d; font-size: 16px; margin-bottom: 8px; }
.svg-wrap { width: 100%; text-align: center; }
.svg-wrap svg { max-width: 100%; height: auto; }
.chart-note { font-size: 12.5px; color: #4b5563; text-indent: 0; margin: 6px 6px 2px; text-align: left; }
.report-footer { margin-top: 30px; padding-top: 12px; border-top: 1px solid #cbd5e1; font-size: 12px; color: #6b7280; text-align: center; }
@media print {
  body { background: #ffffff; padding: 0; font-size: 12pt; }
  .report { box-shadow: none; max-width: none; padding: 0; }
  a { color: inherit; text-decoration: none; }
  h2, h3, .table-title, figcaption { page-break-after: avoid; break-after: avoid; }
  figure.chart-block, .table-wrap, .note { page-break-inside: avoid; break-inside: avoid; }
  .page-break { page-break-before: always; break-before: page; }
}
"""


def _e(s: Any) -> str:
    return html.escape("" if s is None else str(s), quote=True)


def render_html(report: dict) -> str:
    """Render complete standalone HTML document with inline vector SVG charts."""
    title = str(report.get("title", "全国居民政策诉求研究报告"))
    parts: list[str] = [
        "<!DOCTYPE html>",
        '<html lang="zh-CN">',
        "<head>",
        '<meta charset="utf-8"/>',
        '<meta name="viewport" content="width=device-width, initial-scale=1"/>',
        f"<title>{_e(title)}</title>",
        f"<style>{_PRINT_CSS}</style>",
        "</head>",
        '<body><article class="report">',
        f"<h1>{_e(title)}</h1>",
        '<div class="note">全国居民政策分析｜统计时段：'
        f"{_e(report.get('period_label', ''))}｜数据发布包：{_e(report.get('release_id', ''))}｜"
        f"标签版本：{_e(report.get('taxonomy_version', ''))}｜生成时间（事实包构建时点）：{_e(report.get('generated_at', ''))}</div>",
    ]

    for block in report.get("blocks", []):
        btype = block.get("type")
        if btype == "h1":
            # Title already rendered at top as h1
            continue
        elif btype == "h2":
            parts.append(f"<h2>{_e(block.get('text', ''))}</h2>")
        elif btype == "h3":
            parts.append(f"<h3>{_e(block.get('text', ''))}</h3>")
        elif btype == "p":
            parts.append(f"<p>{_e(block.get('text', ''))}</p>")
        elif btype == "note":
            parts.append(f'<div class="note">{_e(block.get("text", ""))}</div>')
        elif btype == "meta":
            rows_html = "".join(
                f"<tr><th>{_e(it.get('label', ''))}</th><td>{_e(it.get('value', ''))}</td></tr>"
                for it in block.get("items", [])
            )
            parts.append(f'<table class="meta-table"><tbody>{rows_html}</tbody></table>')
        elif btype == "table":
            if block.get("title"):
                parts.append(f'<div class="table-title">{_e(block["title"])}</div>')
            cols = block.get("columns", [])
            thead = "<thead><tr>" + "".join(f"<th>{_e(c.get('label', c.get('key', '')))}</th>" for c in cols) + "</tr></thead>"
            body_rows = []
            for r in block.get("rows", []):
                body_rows.append("<tr>" + "".join(f"<td>{_e(r.get(c.get('key', ''), ''))}</td>" for c in cols) + "</tr>")
            tbody = "<tbody>" + "".join(body_rows) + "</tbody>"
            parts.append(f'<div class="table-wrap"><table class="data">{thead}{tbody}</table></div>')
            if block.get("note"):
                parts.append(f'<div class="note">{_e(block["note"])}</div>')
        elif btype == "chart":
            chart = block.get("chart") or {}
            svg_str = render_svg(chart)
            parts.append('<figure class="chart-block">')
            parts.append(f'<figcaption class="chart-title">{_e(chart.get("title", ""))}</figcaption>')
            parts.append(f'<div class="svg-wrap">{svg_str}</div>')
            if chart.get("note"):
                parts.append(f'<p class="chart-note">注：{_e(chart["note"])}</p>')
            parts.append("</figure>")

    parts.append(
        '<div class="report-footer">'
        + ("研究稿 · DeepSeek 辅助写作，编辑核校 · " if report.get("paid_api_used") else
           "本报告由确定性统计程序与模板生成，未调用外部大模型API；") +
        f"事实包哈希：{_e(str(report.get('factpack_sha256', ''))[:16])}…｜正文汉字数：{_e(report.get('han_char_count', ''))}"
        "</div></article></body></html>"
    )
    return "\n".join(parts)
