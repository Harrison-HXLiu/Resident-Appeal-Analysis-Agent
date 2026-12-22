"""Pure-stdlib inline SVG builders for Phase 9 report chart blocks.

All output is standalone, valid XML (no JS, no external assets) with Chinese text,
axis gridlines, legends, <title> tooltips and colorblind-friendly palette.
"""
from __future__ import annotations

import html
import math
from typing import Any

PALETTE = [
    "#2f5b88", "#4e8da6", "#d89b3c", "#7b9e6b", "#b85c5c",
    "#7a6aa8", "#c47f4e", "#5a8f7b", "#8c6d53", "#4d6fa8",
]
FONT_FAMILY = '"SimSun","Songti SC","Noto Serif CJK SC","Microsoft YaHei",sans-serif'


def _e(s: Any) -> str:
    return html.escape("" if s is None else str(s), quote=True)


def _num(v: Any) -> float:
    try:
        f = float(v)
        return f if math.isfinite(f) else 0.0
    except (TypeError, ValueError):
        return 0.0


def _fmt(v: float, unit: str = "%") -> str:
    return f"{v:.2f}{unit}" if unit else f"{v:.2f}"


def _fmt1(v: float, unit: str = "%") -> str:
    return f"{v:.1f}{unit}" if unit else f"{v:.1f}"


def _series_color(s: dict, idx: int) -> str:
    c = s.get("color")
    if isinstance(c, str) and c.startswith("#") and len(c) in (4, 7):
        return c
    return PALETTE[idx % len(PALETTE)]


def _luminance(hex_color: str) -> float:
    h = hex_color.lstrip("#")
    if len(h) == 3:
        h = "".join(ch * 2 for ch in h)
    try:
        r, g, b = int(h[0:2], 16), int(h[2:4], 16), int(h[4:6], 16)
    except ValueError:
        return 0.5
    return (0.299 * r + 0.587 * g + 0.114 * b) / 255.0


def _wrap_label(text: str, width: int = 6, max_lines: int = 3) -> list[str]:
    s = str(text or "")
    if len(s) <= width:
        return [s]
    lines = []
    for i in range(0, len(s), width):
        lines.append(s[i : i + width])
        if len(lines) >= max_lines:
            break
    if len(s) > width * max_lines:
        lines[-1] = lines[-1][:-1] + "…"
    return lines


def _nice_max(v: float) -> float:
    if v <= 0:
        return 1.0
    raw = v * 1.12
    mag = 10 ** math.floor(math.log10(raw))
    for mult in (1, 1.2, 1.5, 2, 2.5, 3, 4, 5, 6, 8, 10):
        if raw <= mult * mag:
            return float(mult * mag)
    return float(10 * mag)


def _svg_shell(w: int, h: int, title: str, body: str) -> str:
    style = (
        "text{font-family:" + FONT_FAMILY + ";fill:#1f2937;}"
        ".title{font-size:17px;font-weight:bold;fill:#1b365d;}"
        ".axis{stroke:#6b7280;stroke-width:1;}"
        ".grid{stroke:#e5e7eb;stroke-width:1;}"
        ".lbl{font-size:12px;fill:#374151;}"
        ".tick{font-size:11px;fill:#4b5563;}"
        ".val{font-size:11px;fill:#111827;}"
        ".leg{font-size:12px;fill:#1f2937;}"
    )
    return (
        f'<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 {w} {h}" width="{w}" height="{h}" '
        f'role="img" aria-label="{_e(title)}" style="max-width:100%;height:auto;background:#ffffff;">'
        f"<title>{_e(title)}</title><style>{style}</style>{body}</svg>"
    )


def _legend_horiz(items: list[tuple[str, str]], x0: float, y0: float, max_w: float, line_h: float = 22) -> str:
    out = []
    cx, cy = x0, y0
    for name, color in items:
        est_w = min(max_w, max(90.0, len(str(name)) * 12.5 + 36))
        if cx + est_w > x0 + max_w and cx > x0:
            cx = x0
            cy += line_h
        out.append(f'<rect x="{cx:.1f}" y="{cy - 10:.1f}" width="14" height="14" fill="{color}" rx="2"/>')
        out.append(f'<text class="leg" x="{cx + 20:.1f}" y="{cy + 2:.1f}">{_e(name)}</text>')
        cx += est_w
    return "".join(out), cy + line_h


def render_barh(chart: dict) -> str:
    labels = list(chart.get("labels", []))
    series = list(chart.get("series", []))
    unit = str(chart.get("unit", "%"))
    n = max(1, len(labels))
    h = max(320, 48 * n + 140)
    w = 920
    left = 190
    right = 70
    top = 84 if len(series) <= 3 else 110
    bottom = 48
    plot_w = w - left - right
    plot_h = h - top - bottom

    all_vals = [_num(v) for s in series for v in s.get("values", [])]
    vmax = _nice_max(max(all_vals) if all_vals else 1.0)
    rows: list[str] = []
    for t in range(5):
        val = vmax * t / 4
        x = left + plot_w * t / 4
        rows.append(f'<line class="grid" x1="{x:.1f}" y1="{top}" x2="{x:.1f}" y2="{top + plot_h}"/>')
        rows.append(f'<text class="tick" x="{x:.1f}" y="{top + plot_h + 18}" text-anchor="middle">{val:.1f}{_e(unit)}</text>')
    rows.append(f'<line class="axis" x1="{left}" y1="{top}" x2="{left}" y2="{top + plot_h}"/>')

    band = plot_h / n
    n_ser = max(1, len(series))
    bar_h = min(26.0, band * 0.78 / n_ser)
    for j, lab in enumerate(labels):
        cy = top + band * (j + 0.5)
        rows.append(f'<text class="lbl" x="{left - 10}" y="{cy + 4:.1f}" text-anchor="end">{_e(lab)}</text>')
        for sidx, s in enumerate(series):
            vals = s.get("values", [])
            v = _num(vals[j]) if j < len(vals) else 0.0
            bw = max(0.0, v / vmax * plot_w)
            by = cy - (bar_h * n_ser) / 2 + sidx * bar_h
            color = _series_color(s, sidx)
            sname = s.get("name", "")
            rows.append(
                f'<rect x="{left}" y="{by:.1f}" width="{bw:.1f}" height="{max(1.0, bar_h - 2):.1f}" fill="{color}" rx="1">'
                f"<title>{_e(lab)}｜{_e(sname)}：{_fmt(v, unit)}</title></rect>"
            )
            if n_ser == 1 or bar_h >= 12:
                rows.append(f'<text class="val" x="{left + bw + 5:.1f}" y="{by + bar_h - 4:.1f}">{_e(_fmt1(v, unit))}</text>')

    leg_svg, _ = _legend_horiz([(s.get("name", f"系列{k+1}"), _series_color(s, k)) for k, s in enumerate(series)], left, 66, w - left - 30)
    return _svg_shell(w, h, str(chart.get("title", "")), leg_svg + "".join(rows))


def _stacked_tooltip_names(chart: dict, row_label: str, n_seg: int) -> list[str]:
    extra = chart.get("extra") or {}
    by_label = extra.get("items_by_label") or {}
    info = by_label.get(row_label)
    names: list[str] = []
    if isinstance(info, dict):
        top3 = info.get("top3") or info.get("items") or []
        for item in top3[:3]:
            if isinstance(item, dict):
                names.append(f"{item.get('l2_name', '')}（{item.get('count', '')}条）")
        oth = info.get("other")
        if isinstance(oth, dict):
            names.append(f"其他二级事项（{oth.get('count', '')}条）")
    elif isinstance(info, list):
        for item in info[:3]:
            if isinstance(item, dict):
                names.append(f"{item.get('l2_name', '')}（{item.get('count', '')}条）")
        names.append("其他二级事项")
    while len(names) < n_seg:
        names.append("")
    return names[:n_seg]


def render_stacked_barh(chart: dict) -> str:
    labels = list(chart.get("labels", []))
    series = list(chart.get("series", []))
    n = max(1, len(labels))
    n_ser = max(1, len(series))
    h = max(340, 48 * n + 150)
    w = 920
    left = 175
    right = 45
    top = 92
    plot_w = w - left - right
    band = (h - top - 60) / n
    bar_h = min(28.0, band * 0.68)

    sums = [sum(max(0.0, _num(s.get("values", [0])[j] if j < len(s.get("values", [])) else 0)) for s in series) for j in range(len(labels))]
    scale_max = max([100.0] + sums)
    rows: list[str] = []
    leg_items = [(s.get("name", f"部分{k+1}"), _series_color(s, k)) for k, s in enumerate(series)]
    leg_svg, _ = _legend_horiz(leg_items, left, 64, w - left - 40)
    rows.append(leg_svg)

    for j, lab in enumerate(labels):
        cy = top + band * (j + 0.5)
        rows.append(f'<text class="lbl" x="{left - 10}" y="{cy + 4:.1f}" text-anchor="end">{_e(lab)}</text>')
        acc = 0.0
        tip_names = _stacked_tooltip_names(chart, str(lab), n_ser)
        for sidx, s in enumerate(series):
            vals = s.get("values", [])
            v = max(0.0, _num(vals[j])) if j < len(vals) else 0.0
            bw = v / scale_max * plot_w
            x = left + acc / scale_max * plot_w
            color = _series_color(s, sidx)
            sname = s.get("name", "")
            tip = f"{lab}｜{sname}：{_fmt(v, '%')}"
            if tip_names[sidx]:
                tip += f"（{tip_names[sidx]}）"
            rows.append(
                f'<rect x="{x:.1f}" y="{cy - bar_h / 2:.1f}" width="{bw:.1f}" height="{bar_h:.1f}" fill="{color}" stroke="#ffffff" stroke-width="0.6">'
                f"<title>{_e(tip)}</title></rect>"
            )
            if bw >= 36:
                txt_color = "#111827" if _luminance(color) > 0.62 else "#ffffff"
                rows.append(
                    f'<text x="{x + bw / 2:.1f}" y="{cy + 4:.1f}" text-anchor="middle" '
                    f'style="font-size:11px;font-weight:bold;fill:{txt_color};">{v:.1f}</text>'
                )
            acc += v
        rows.append(f'<text class="tick" x="{left + plot_w + 6:.1f}" y="{cy + 4:.1f}">{acc:.0f}%</text>')

    axis_y = h - 28
    rows.append(f'<line class="axis" x1="{left}" y1="{top}" x2="{left}" y2="{axis_y - 12}"/>')
    for pct in (0, 25, 50, 75, 100):
        x = left + plot_w * pct / scale_max
        rows.append(f'<text class="tick" x="{x:.1f}" y="{axis_y + 2}" text-anchor="middle">{pct}%</text>')
    return _svg_shell(w, h, str(chart.get("title", "")), "".join(rows))


def render_line(chart: dict) -> str:
    labels = [str(x) for x in chart.get("labels", [])]
    series = list(chart.get("series", []))
    unit = str(chart.get("unit", "%"))
    n = max(1, len(labels))
    w = 920
    h = 430
    left, right, top = 76, 36, 96
    plot_w, plot_h = w - left - right, h - top - 82

    all_vals = [_num(v) for s in series for v in s.get("values", [])]
    if not all_vals:
        all_vals = [0.0]
    raw_min, raw_max = min(all_vals), max(all_vals)
    span = raw_max - raw_min
    y_min = max(0.0, raw_min - (span * 0.18 if span > 0 else max(1.0, raw_min * 0.15)))
    y_max = _nice_max(raw_max + (span * 0.08 if span > 0 else max(1.0, raw_max * 0.1)))
    if y_max <= y_min:
        y_max = y_min + 1.0

    body: list[str] = []
    leg_items = [(s.get("name", f"系列{k+1}"), _series_color(s, k)) for k, s in enumerate(series)]
    leg_svg, _ = _legend_horiz(leg_items, left, 64, w - left - 40)
    body.append(leg_svg)

    for t in range(5):
        val = y_min + (y_max - y_min) * t / 4
        y = top + plot_h - plot_h * t / 4
        body.append(f'<line class="grid" x1="{left}" y1="{y:.1f}" x2="{left + plot_w}" y2="{y:.1f}"/>')
        body.append(f'<text class="tick" x="{left - 8}" y="{y + 4:.1f}" text-anchor="end">{val:.1f}{_e(unit)}</text>')
    body.append(f'<line class="axis" x1="{left}" y1="{top}" x2="{left}" y2="{top + plot_h}"/>')
    body.append(f'<line class="axis" x1="{left}" y1="{top + plot_h}" x2="{left + plot_w}" y2="{top + plot_h}"/>')

    def x_at(i: int) -> float:
        if n <= 1:
            return left + plot_w / 2
        return left + plot_w * i / (n - 1)

    for i, lab in enumerate(labels):
        x = x_at(i)
        body.append(f'<text class="tick" x="{x:.1f}" y="{top + plot_h + 20}" text-anchor="middle">{_e(lab)}</text>')

    for sidx, s in enumerate(series):
        vals = s.get("values", [])
        color = _series_color(s, sidx)
        pts = []
        for i in range(len(labels)):
            v = _num(vals[i]) if i < len(vals) else 0.0
            ratio = (v - y_min) / (y_max - y_min)
            y = top + plot_h - ratio * plot_h
            pts.append((x_at(i), y, v))
        if len(pts) > 1:
            pstr = " ".join(f"{x:.1f},{y:.1f}" for x, y, _ in pts)
            body.append(
                f'<polyline points="{pstr}" fill="none" stroke="{color}" stroke-width="2.4">'
                f"<title>{_e(s.get('name', ''))}</title></polyline>"
            )
        for i, (x, y, v) in enumerate(pts):
            lab = labels[i] if i < len(labels) else str(i)
            body.append(f'<circle cx="{x:.1f}" cy="{y:.1f}" r="3.8" fill="{color}" stroke="#ffffff" stroke-width="1">'
                        f"<title>{_e(lab)}｜{_e(s.get('name', ''))}：{_fmt(v, unit)}</title></circle>")
    xlab = chart.get("x_label")
    if xlab:
        body.append(f'<text class="lbl" x="{left + plot_w / 2:.1f}" y="{h - 14}" text-anchor="middle">{_e(xlab)}</text>')
    return _svg_shell(w, h, str(chart.get("title", "")), "".join(body))


def render_grouped_bar(chart: dict) -> str:
    labels = [str(x) for x in chart.get("labels", [])]
    series = list(chart.get("series", []))
    unit = str(chart.get("unit", "%"))
    n = max(1, len(labels))
    n_ser = max(1, len(series))
    w = 920
    h = max(400, 420 + (28 if n_ser > 3 else 0))
    left, right, top = 76, 30, 96 if n_ser <= 3 else 124
    plot_w, plot_h = w - left - right, h - top - 96

    all_vals = [max(0.0, _num(v)) for s in series for v in s.get("values", [])]
    vmax = _nice_max(max(all_vals) if all_vals else 1.0)

    body: list[str] = []
    leg_items = [(s.get("name", f"系列{k+1}"), _series_color(s, k)) for k, s in enumerate(series)]
    leg_svg, _ = _legend_horiz(leg_items, left, 64, w - left - 40)
    body.append(leg_svg)

    for t in range(5):
        val = vmax * t / 4
        y = top + plot_h - plot_h * t / 4
        body.append(f'<line class="grid" x1="{left}" y1="{y:.1f}" x2="{left + plot_w}" y2="{y:.1f}"/>')
        body.append(f'<text class="tick" x="{left - 8}" y="{y + 4:.1f}" text-anchor="end">{val:.1f}{_e(unit)}</text>')
    body.append(f'<line class="axis" x1="{left}" y1="{top}" x2="{left}" y2="{top + plot_h}"/>')
    body.append(f'<line class="axis" x1="{left}" y1="{top + plot_h}" x2="{left + plot_w}" y2="{top + plot_h}"/>')

    band = plot_w / n
    group_bar_w = min(300.0, band * 0.8)
    single_w = group_bar_w / n_ser
    for j, lab in enumerate(labels):
        gx = left + band * (j + 0.5)
        for sidx, s in enumerate(series):
            vals = s.get("values", [])
            v = max(0.0, _num(vals[j])) if j < len(vals) else 0.0
            bh = (v / vmax * plot_h) if vmax else 0.0
            x = gx - group_bar_w / 2 + sidx * single_w
            y = top + plot_h - bh
            color = _series_color(s, sidx)
            body.append(
                f'<rect x="{x + 1:.1f}" y="{y:.1f}" width="{max(1.0, single_w - 2):.1f}" height="{max(0.5, bh):.1f}" fill="{color}">'
                f"<title>{_e(lab)}｜{_e(s.get('name', ''))}：{_fmt(v, unit)}</title></rect>"
            )
            body.append(f'<text class="val" x="{x + single_w / 2:.1f}" y="{y - 4:.1f}" text-anchor="middle">{v:.1f}</text>')
        lines = _wrap_label(lab, width=6 if n <= 6 else 5, max_lines=2)
        for li, line in enumerate(lines):
            body.append(f'<text class="lbl" x="{gx:.1f}" y="{top + plot_h + 18 + li * 15}" text-anchor="middle">{_e(line)}</text>')
    xlab = chart.get("x_label")
    if xlab:
        body.append(f'<text class="lbl" x="{left + plot_w / 2:.1f}" y="{h - 8}" text-anchor="middle">{_e(xlab)}</text>')
    return _svg_shell(w, h, str(chart.get("title", "")), "".join(body))


def _heat_color(ratio: float) -> str:
    # Sequential blue scale: light -> medium -> deep blue (colorblind friendly)
    t = max(0.0, min(1.0, ratio))
    stops = [(0.0, (242, 246, 250)), (0.5, (158, 196, 219)), (1.0, (38, 82, 128))]
    for (t0, c0), (t1, c1) in zip(stops, stops[1:]):
        if t <= t1:
            k = (t - t0) / (t1 - t0) if t1 > t0 else 0.0
            r = int(round(c0[0] + (c1[0] - c0[0]) * k))
            g = int(round(c0[1] + (c1[1] - c0[1]) * k))
            b = int(round(c0[2] + (c1[2] - c0[2]) * k))
            return f"#{r:02x}{g:02x}{b:02x}"
    return "#265280"


def render_heatmap(chart: dict) -> str:
    row_labels = [str(x) for x in chart.get("labels", [])]
    series = list(chart.get("series", []))
    col_labels = [str(s.get("name", f"列{i+1}")) for i, s in enumerate(series)]
    n_rows = max(1, len(row_labels))
    n_cols = max(1, len(series))
    unit = str(chart.get("unit", "%"))
    extra = chart.get("extra") or {}

    matrix: list[list[float]] = []
    for j in range(len(row_labels)):
        row = []
        for i, s in enumerate(series):
            vals = s.get("values", [])
            row.append(_num(vals[j]) if j < len(vals) else 0.0)
        matrix.append(row)

    flat = [v for row in matrix for v in row] or [0.0]
    vmin, vmax = min(flat), max(flat)
    span = (vmax - vmin) if vmax > vmin else 1.0

    left = 178
    cell_w = max(54.0, (900 - left - 24) / n_cols)
    cell_h = 36.0
    w = int(max(920, left + n_cols * cell_w + 36))
    top = 118
    plot_h = n_rows * cell_h
    h = int(top + plot_h + 108)

    body: list[str] = []
    # Column headers wrapped
    for i, cl in enumerate(col_labels):
        cx = left + (i + 0.5) * cell_w
        lines = _wrap_label(cl, width=6 if cell_w < 88 else 8, max_lines=2)
        for li, line in enumerate(lines):
            body.append(f'<text class="lbl" x="{cx:.1f}" y="{top - 30 + li * 16}" text-anchor="middle" style="font-weight:bold;">{_e(line)}</text>')

    eq_matrix = extra.get("city_equal_matrix")
    for j, rl in enumerate(row_labels):
        cy = top + (j + 0.5) * cell_h
        body.append(f'<text class="lbl" x="{left - 10}" y="{cy + 4:.1f}" text-anchor="end" style="font-weight:bold;">{_e(rl)}</text>')
        for i in range(len(col_labels)):
            v = matrix[j][i] if i < len(matrix[j]) else 0.0
            color = _heat_color((v - vmin) / span)
            x = left + i * cell_w
            y = top + j * cell_h
            tip = f"{rl} × {col_labels[i]}：{_fmt(v, unit)}"
            if isinstance(eq_matrix, list) and j < len(eq_matrix) and isinstance(eq_matrix[j], list) and i < len(eq_matrix[j]):
                tip += f"；城市等权参考：{_fmt(_num(eq_matrix[j][i]), unit)}"
            body.append(
                f'<rect x="{x + 0.8:.1f}" y="{y + 0.8:.1f}" width="{cell_w - 1.6:.1f}" height="{cell_h - 1.6:.1f}" fill="{color}" rx="1">'
                f"<title>{_e(tip)}</title></rect>"
            )
            tcolor = "#ffffff" if (v - vmin) / span > 0.58 else "#111827"
            body.append(
                f'<text x="{x + cell_w / 2:.1f}" y="{cy + 4:.1f}" text-anchor="middle" '
                f'style="font-size:11.5px;font-weight:bold;fill:{tcolor};">{v:.1f}</text>'
            )

    # Color scale legend gradient
    grad_id = "hmgrad_" + "".join(ch for ch in str(chart.get("id", "x")) if ch.isalnum())[:24]
    leg_y = top + plot_h + 34
    body.append(
        f'<defs><linearGradient id="{grad_id}" x1="0%" y1="0%" x2="100%" y2="0%">'
        '<stop offset="0%" stop-color="#f2f6fa"/><stop offset="50%" stop-color="#9ec4db"/>'
        '<stop offset="100%" stop-color="#265280"/></linearGradient></defs>'
    )
    bar_x, bar_w = left, min(360.0, w - left - 120)
    body.append(f'<rect x="{bar_x}" y="{leg_y}" width="{bar_w}" height="14" fill="url(#{grad_id})" stroke="#9ca3af" stroke-width="0.6"/>')
    body.append(f'<text class="tick" x="{bar_x}" y="{leg_y + 30}" text-anchor="start">低（最小值 {vmin:.2f}{_e(unit)}）</text>')
    body.append(f'<text class="tick" x="{bar_x + bar_w}" y="{leg_y + 30}" text-anchor="end">高（最大值 {vmax:.2f}{_e(unit)}）</text>')
    body.append(f'<text class="lbl" x="{bar_x + bar_w + 18}" y="{leg_y + 12}">组内占比（颜色越深占比越高）</text>')
    return _svg_shell(w, h, str(chart.get("title", "")), "".join(body))


def render_svg(chart: dict) -> str:
    """Render a report chart dict to a standalone valid XML SVG string."""
    kind = str(chart.get("kind", ""))
    if kind == "barh":
        return render_barh(chart)
    if kind == "stacked_barh":
        return render_stacked_barh(chart)
    if kind == "line":
        return render_line(chart)
    if kind == "grouped_bar":
        return render_grouped_bar(chart)
    if kind == "heatmap":
        return render_heatmap(chart)
    raise ValueError(f"Unsupported chart kind for SVG: {kind!r}")
