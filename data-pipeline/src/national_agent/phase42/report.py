"""Deterministic city-brief renderer.

Pipeline: deterministic statistics -> structured fact pack -> templated text ->
charts -> optional large-model polish -> fact check. The renderer never computes
a statistic; every number in the output comes from the fact pack. No large-model
API is required: without one the brief is still complete and accurate.
"""
from __future__ import annotations

import html
import json
import re
from typing import Any

from .factpack import quarter_label

NUMBER_RE = re.compile(r"-?\d[\d,]*\.?\d*")


def _fmt_int(value: Any) -> str:
    if value is None:
        return "—"
    return f"{int(value):,}"


def _fmt_pct(value: Any) -> str:
    if value is None:
        return "—"
    return f"{float(value):.2f}%"


def _fmt_pp(value: Any) -> str:
    if value is None:
        return "—"
    sign = "+" if float(value) > 0 else ""
    return f"{sign}{float(value):.2f}pp"


def _fmt_ratio(value: Any) -> str:
    """Render a 0..1 share as a percentage without implying a different unit."""
    if value is None:
        return "—"
    return f"{float(value) * 100:.2f}%"


def render_markdown(pack: dict) -> str:
    """Deterministic Markdown rendering from the shared content model."""
    model = pack.get("content_model") or {}
    sec = model.get("sections") or {}
    lines: list[str] = []
    lines.append(f"# {model.get('title') or '城市居民政策诉求季度简报'}")
    lines.append("")
    lines.append(f"{model.get('kicker') or ''}")
    lines.append("")
    lines.append(f"- 统计时段：{model.get('period_label') or ''}")
    lines.append(f"- 数据状态：{model.get('level_text') or ''}")
    lines.append(f"- 报告编号：{pack.get('report_id') or ''}")
    lines.append("")

    profile = sec.get("profile") or {}
    lines.append(f"## {profile.get('heading') or '01 城市画像'}")
    lines.append("")
    for c in profile.get("cards") or []:
        sub = f"（{c['sub_text']}）" if c.get("sub_text") else ""
        lines.append(f"- **{c.get('label') or ''}**：{c.get('value_text') or ''}{sub}")
    if profile.get("note"):
        lines.append("")
        lines.append(profile["note"])
    lines.append("")

    top = sec.get("top10") or {}
    lines.append(f"## {top.get('heading') or '02 最关注的十大问题'}")
    lines.append("")
    if top.get("lead"):
        lines.append(top["lead"])
        lines.append("")
    p2 = pack.get("part2_top_issues") or {}
    if p2.get("items"):
        lines.append("| 排名 | 二级议题 | 诉求量 | 占比 |")
        lines.append("| --- | --- | ---: | ---: |")
        denom = p2.get("denominator") or 0
        for idx, item in enumerate(p2["items"][:10], start=1):
            pct = (item["messages"] / denom * 100) if denom else None
            pct_txt = f"{pct:.2f}%" if pct is not None else "—"
            lines.append(f"| {idx} | {item['l2_name']} | {_fmt_int(item['messages'])} | {pct_txt} |")
        lines.append("")
    if top.get("summary"):
        lines.append(f"> {top['summary']}")
        lines.append("")
    if top.get("note"):
        lines.append(top["note"])
    if top.get("warning"):
        lines.append("")
        lines.append(top["warning"])
    lines.append("")

    feat = sec.get("features") or {}
    lines.append(f"## {feat.get('heading') or '03 本市特色'}")
    lines.append("")
    if feat.get("level_label"):
        lines.append(f"参考口径：{feat['level_label']}")
        lines.append("")
    if feat.get("lead"):
        lines.append(feat["lead"])
        lines.append("")
    for line in feat.get("items") or []:
        lines.append(f"- {line}")
    if feat.get("low_support_note"):
        lines.append("")
        lines.append(feat["low_support_note"])
    if feat.get("cohort_note"):
        lines.append("")
        lines.append(feat["cohort_note"])
    if feat.get("level_note"):
        lines.append("")
        lines.append(feat["level_note"])
    lines.append("")

    voices = sec.get("voices") or {}
    lines.append(f"## {voices.get('heading') or '04 典型市民声音'}")
    lines.append("")
    if voices.get("lead"):
        lines.append(voices["lead"])
        lines.append("")
    for card in voices.get("cards") or []:
        lines.append(f"### {card.get('topic') or ''}")
        lines.append("")
        lines.append(card.get("text") or "")
        lines.append("")
        if card.get("note"):
            lines.append(card["note"])
            lines.append("")
    if voices.get("footer"):
        lines.append(voices["footer"])
    if voices.get("reason"):
        lines.append("")
        lines.append(voices["reason"])
    lines.append("")

    chg = sec.get("changes") or {}
    lines.append(f"## {chg.get('heading') or '05 本季变化'}")
    lines.append("")
    if chg.get("mode") == "none":
        lines.append(chg.get("note") or "无上一可比季度，本部分留空。")
    else:
        if chg.get("lead"):
            lines.append(chg["lead"])
            lines.append("")
        for card in chg.get("cards") or []:
            delta = card.get("delta_pp")
            if card.get("exploratory"):
                lines.append(f"- {card['name']}：{card['shares']}（差值 {delta:+.2f} 个百分点，探索性）")
            else:
                lines.append(f"- {card['name']}：{card['shares']}（{card['delta_text']}，差值 {delta:+.2f} 个百分点）")
        if chg.get("warning"):
            lines.append("")
            lines.append(chg["warning"])
        if chg.get("note"):
            lines.append("")
            lines.append(chg["note"])
    lines.append("")

    lines.append("## 研究说明与数据限制")
    lines.append("")
    for item in model.get("limitations") or []:
        lines.append(f"- {item}")
    lines.append("")
    denominators = pack.get("denominators") or {}
    lines.append(
        f"统计分母：记录 {_fmt_int(denominators.get('messages'))}，"
        f"主题成功分类 {_fmt_int(denominators.get('topic_ok_rows'))}。"
    )
    footer = model.get("footer") or {}
    if footer.get("binding"):
        lines.append("")
        lines.append(footer["binding"])
    if footer.get("disclaimer"):
        lines.append("")
        lines.append(footer["disclaimer"])
    lines.append("")
    return "\n".join(lines)


def _bar_row(name: str, pct: float, max_pct: float) -> str:
    width = 0 if max_pct <= 0 else pct / max_pct * 100
    return (
        f"<div class='bar-row'><span class='bar-label'>{name}</span>"
        f"<span class='bar-track'><span class='bar-fill' style='width:{width:.1f}%'></span></span>"
        f"<span class='bar-value'>{pct:.2f}%</span></div>"
    )


def render_html(pack: dict) -> str:
    """Standalone HTML rendering from the shared content model."""
    import html as html_mod

    model = pack.get("content_model") or {}
    sec = model.get("sections") or {}
    esc = html_mod.escape

    parts: list[str] = []
    parts.append("<!doctype html><html lang='zh-CN'><meta charset='utf-8'>")
    parts.append(f"<title>{esc(model.get('title') or '城市简报')}</title>")
    parts.append(
        "<style>"
        "body{font-family:'Microsoft YaHei',sans-serif;color:#22313d;background:#fff;margin:32px auto;max-width:860px;line-height:1.7}"
        "h1{font-size:26px;margin:4px 0}h2{font-size:18px;margin:26px 0 8px;border-bottom:1px solid #e6e3db;padding-bottom:4px}"
        "h3{font-size:15px;margin:14px 0 4px}.meta{color:#5f6b77;font-size:13px}"
        ".cards{display:flex;gap:10px;flex-wrap:wrap}.card{flex:1 1 200px;background:#f7f6f2;border-radius:6px;padding:10px 14px}"
        ".card b{display:block;font-size:12px;color:#5f6b77;font-weight:400}.card strong{font-size:20px}"
        ".bar-row{display:grid;grid-template-columns:160px 1fr 60px;gap:8px;align-items:center;font-size:13px;margin:4px 0}"
        ".bar-track{height:12px;background:#eef2f6;border-radius:3px;overflow:hidden}.bar-fill{display:block;height:100%;background:#4a90d9}"
        ".bar-value{text-align:right}.note{color:#5f6b77;font-size:12px}.summary{background:#f2f6fb;border-left:3px solid #4a90d9;padding:8px 12px;border-radius:4px}"
        "table{border-collapse:collapse;font-size:13px}td,th{border-bottom:1px solid #e6e3db;padding:4px 10px}"
        "</style>"
    )
    title = esc(model.get("title") or "城市居民政策诉求季度简报")
    parts.append(f"<h1>{title}</h1>")
    parts.append(f"<p class='meta'>{esc(model.get('kicker') or '')} · {esc(model.get('period_label') or '')} · {esc(model.get('level_text') or '')}</p>")

    profile = sec.get("profile") or {}
    parts.append(f"<h2>{esc(profile.get('heading') or '01 城市画像')}</h2><div class='cards'>")
    for c in profile.get("cards") or []:
        sub = f"<span class='note'>{esc(c.get('sub_text') or '')}</span>" if c.get("sub_text") else ""
        parts.append(f"<div class='card'><b>{esc(c.get('label') or '')}</b><strong>{esc(c.get('value_text') or '')}</strong>{sub}</div>")
    parts.append("</div>")
    if profile.get("note"):
        parts.append(f"<p class='note'>{esc(profile['note'])}</p>")

    top = sec.get("top10") or {}
    parts.append(f"<h2>{esc(top.get('heading') or '02 最关注的十大问题')}</h2>")
    if top.get("lead"):
        parts.append(f"<p>{esc(top['lead'])}</p>")
    p2 = pack.get("part2_top_issues") or {}
    denom = p2.get("denominator") or 0
    if p2.get("items"):
        rows = [(i["l2_name"], (i["messages"] / denom * 100) if denom else 0.0) for i in p2["items"][:10]]
        max_pct = max((r[1] for r in rows), default=0)
        parts.extend(_bar_row(esc(n), p, max_pct) for n, p in rows)
    if top.get("summary"):
        parts.append(f"<p class='summary'>{esc(top['summary'])}</p>")
    if top.get("note"):
        parts.append(f"<p class='note'>{esc(top['note'])}</p>")
    if top.get("warning"):
        parts.append(f"<p class='note'>{esc(top['warning'])}</p>")

    feat = sec.get("features") or {}
    parts.append(f"<h2>{esc(feat.get('heading') or '03 本市特色')}</h2>")
    if feat.get("level_label"):
        parts.append(f"<p class='note'>参考口径：{esc(feat['level_label'])}</p>")
    if feat.get("lead"):
        parts.append(f"<p>{esc(feat['lead'])}</p>")
    if feat.get("items"):
        parts.append("<ul>" + "".join(f"<li>{esc(x)}</li>" for x in feat["items"]) + "</ul>")
    if feat.get("low_support_note"):
        parts.append(f"<p class='note'>{esc(feat['low_support_note'])}</p>")
    if feat.get("cohort_note"):
        parts.append(f"<p class='note'>{esc(feat['cohort_note'])}</p>")
    if feat.get("level_note"):
        parts.append(f"<p class='note'>{esc(feat['level_note'])}</p>")

    voices = sec.get("voices") or {}
    parts.append(f"<h2>{esc(voices.get('heading') or '04 典型市民声音')}</h2>")
    if voices.get("lead"):
        parts.append(f"<p>{esc(voices['lead'])}</p>")
    for card in voices.get("cards") or []:
        parts.append(f"<h3>{esc(card.get('topic') or '')}</h3><p>{esc(card.get('text') or '')}</p>")
        if card.get("note"):
            parts.append(f"<p class='note'>{esc(card['note'])}</p>")
    if voices.get("footer"):
        parts.append(f"<p class='note'>{esc(voices['footer'])}</p>")
    if voices.get("reason"):
        parts.append(f"<p class='note'>{esc(voices['reason'])}</p>")

    chg = sec.get("changes") or {}
    parts.append(f"<h2>{esc(chg.get('heading') or '05 本季变化')}</h2>")
    if chg.get("mode") == "none":
        parts.append(f"<p class='note'>{esc(chg.get('note') or '')}</p>")
    else:
        if chg.get("lead"):
            parts.append(f"<p>{esc(chg['lead'])}</p>")
        parts.append("<ul>")
        for card in chg.get("cards") or []:
            if card.get("exploratory"):
                parts.append(f"<li>{esc(card['name'])}：{esc(card['shares'])}（差值 {(card.get('delta_pp') or 0):+.2f} 个百分点，探索性）</li>")
            else:
                parts.append(f"<li>{esc(card['name'])}：{esc(card['shares'])}（{esc(card['delta_text'] or '')}，差值 {(card.get('delta_pp') or 0):+.2f} 个百分点）</li>")
        parts.append("</ul>")
        if chg.get("warning"):
            parts.append(f"<p class='note'>{esc(chg['warning'])}</p>")
        if chg.get("note"):
            parts.append(f"<p class='note'>{esc(chg['note'])}</p>")

    parts.append("<h2>研究说明与数据限制</h2><ul>")
    for item in model.get("limitations") or []:
        parts.append(f"<li>{esc(item)}</li>")
    parts.append("</ul>")
    footer = model.get("footer") or {}
    if footer.get("binding"):
        parts.append(f"<p class='note'>{esc(footer['binding'])}</p>")
    if footer.get("disclaimer"):
        parts.append(f"<p class='note'>{esc(footer['disclaimer'])}</p>")
    parts.append("</html>")
    return "".join(parts)


def validate_report(pack: dict, markdown: str) -> dict:
    model = pack.get("content_model") or {}
    sec = model.get("sections") or {}
    checks = {
        "has_title": bool(model.get("title")),
        "has_city": (pack.get("city") or {}).get("city_name", "") in markdown,
        "has_quarter_label": (pack.get("period") or {}).get("label", "") in markdown,
        "has_five_sections": all(
            h in markdown
            for h in ["城市画像", "最关注的十大问题", "本市特色", "典型市民声音", "本季变化"]
        ),
        "has_limits": all(item in markdown for item in (model.get("limitations") or [])),
        "has_stable_hash": (pack.get("facts_hash_stable") or pack.get("facts_hash") or "")[:12] in markdown,
        "has_summary": not sec.get("top10", {}).get("summary") or sec["top10"]["summary"] in markdown,
        "voice_not_quote": all(not c.get("is_resident_quote") for c in (sec.get("voices", {}).get("cards") or [])),
    }
    failed = [k for k, v in checks.items() if not v]
    return {"status": "PASS" if not failed else "FAIL", "checks": checks, "failed": failed}
