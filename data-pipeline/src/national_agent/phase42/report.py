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
    """Deterministic Markdown rendering from the shared content model.

    The section list comes from the authoritative report status, so Markdown can
    never show a section the status model says is absent, or omit one it says is
    present.
    """
    model = pack.get("content_model") or {}
    sec = model.get("sections") or {}
    order = model.get("section_order") or ["profile", "top10", "features", "voices", "changes"]
    lines: list[str] = []
    lines.append(f"# {model.get('title') or '城市居民政策诉求季度简报'}")
    lines.append("")
    lines.append(f"{model.get('kicker') or ''}")
    lines.append("")
    lines.append(f"- 统计时段：{model.get('period_label') or ''}")
    lines.append(f"- 数据状态：{model.get('level_text') or ''}")
    if model.get("mode_label"):
        lines.append(f"- 报告类型：{model['mode_label']}")
    lines.append(f"- 报告编号：{pack.get('report_id') or ''}")
    lines.append("")

    for section_id in order:
        block = sec.get(section_id) or {}
        lines.append(f"## {block.get('heading') or section_id}")
        lines.append("")
        _render_markdown_section(lines, section_id, block, pack)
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


def _render_markdown_section(lines: list[str], section_id: str, block: dict, pack: dict) -> None:
    if section_id == "profile":
        for c in block.get("cards") or []:
            sub = f"（{c['sub_text']}）" if c.get("sub_text") else ""
            lines.append(f"- **{c.get('label') or ''}**：{c.get('value_text') or ''}{sub}")
        if block.get("note"):
            lines.append("")
            lines.append(block["note"])
        return

    if section_id == "data_note":
        for line in block.get("lines") or []:
            lines.append(f"- {line}")
        counts = block.get("counts") or {}
        lines.append("")
        lines.append(
            f"本期记录 {_fmt_int(counts.get('messages'))} 条，"
            f"主题成功分类 {_fmt_int(counts.get('topic_ok_rows'))} 条。"
        )
        if block.get("note"):
            lines.append("")
            lines.append(block["note"])
        return

    if section_id == "top10":
        p2 = pack.get("part2_top_issues") or {}
        if p2.get("status") == "AVAILABLE" and p2.get("items"):
            lines.append("| 排名 | 二级议题 | 诉求量 | 占比 |")
            lines.append("| --- | --- | ---: | ---: |")
            denom = p2.get("denominator") or 0
            for idx, item in enumerate(p2["items"][:10], start=1):
                pct = (item["messages"] / denom * 100) if denom else None
                pct_txt = f"{pct:.2f}%" if pct is not None else "—"
                lines.append(f"| {idx} | {item['l2_name']} | {_fmt_int(item['messages'])} | {pct_txt} |")
            lines.append("")
        if block.get("summary"):
            lines.append(f"> {block['summary']}")
            lines.append("")
        if block.get("note"):
            lines.append(block["note"])
        if block.get("warning"):
            lines.append("")
            lines.append(block["warning"])
        return

    if section_id == "features":
        if block.get("level_label"):
            lines.append(f"参考口径：{block['level_label']}")
            lines.append("")
        if block.get("lead"):
            lines.append(block["lead"])
            lines.append("")
        for line in block.get("items") or []:
            lines.append(f"- {line}")
        if not block.get("items") and block.get("unavailable_reason"):
            lines.append(block["unavailable_reason"])
        if block.get("low_support_note"):
            lines.append("")
            lines.append(block["low_support_note"])
        if block.get("cohort_note"):
            lines.append("")
            lines.append(block["cohort_note"])
        return

    if section_id == "voices":
        if block.get("lead"):
            lines.append(block["lead"])
            lines.append("")
        for card in block.get("cards") or []:
            lines.append(f"### {card.get('topic') or ''}")
            lines.append("")
            lines.append(card.get("text") or "")
            lines.append("")
        if block.get("note"):
            lines.append(block["note"])
            lines.append("")
        if block.get("footer"):
            lines.append(block["footer"])
        if block.get("reason"):
            lines.append("")
            lines.append(block["reason"])
        return

    if section_id == "changes":
        if block.get("mode") == "none":
            lines.append(block.get("note") or "无上一可比季度，本部分留空。")
            return
        if block.get("lead"):
            lines.append(block["lead"])
            lines.append("")
        for card in block.get("cards") or []:
            if card.get("percentages_suppressed"):
                lines.append(f"- {card['name']}：{card['shares']}（探索性样本差异）")
                continue
            delta = card.get("delta_pp") or 0
            if card.get("exploratory"):
                lines.append(f"- {card['name']}：{card['shares']}（差值 {delta:+.2f} 个百分点，探索性样本差异）")
            else:
                arrow = card.get("delta_text") or ""
                lines.append(f"- {card['name']}：{card['shares']}（{arrow}，差值 {delta:+.2f} 个百分点）")
        if block.get("warning"):
            lines.append("")
            lines.append(block["warning"])
        if block.get("note"):
            lines.append("")
            lines.append(block["note"])
        return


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
    order = model.get("section_order") or ["profile", "top10", "features", "voices", "changes"]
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
    meta_line = f"{esc(model.get('kicker') or '')} · {esc(model.get('period_label') or '')} · {esc(model.get('level_text') or '')}"
    if model.get("mode_label"):
        meta_line += f" · {esc(model['mode_label'])}"
    parts.append(f"<p class='meta'>{meta_line}</p>")

    for section_id in order:
        block = sec.get(section_id) or {}
        parts.append(f"<h2>{esc(block.get('heading') or section_id)}</h2>")
        _render_html_section(parts, section_id, block, pack, esc)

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


def _render_html_section(parts: list[str], section_id: str, block: dict, pack: dict, esc) -> None:
    if section_id == "profile":
        parts.append("<div class='cards'>")
        for c in block.get("cards") or []:
            sub = f"<span class='note'>{esc(c.get('sub_text') or '')}</span>" if c.get("sub_text") else ""
            parts.append(f"<div class='card'><b>{esc(c.get('label') or '')}</b><strong>{esc(c.get('value_text') or '')}</strong>{sub}</div>")
        parts.append("</div>")
        if block.get("note"):
            parts.append(f"<p class='note'>{esc(block['note'])}</p>")
        return

    if section_id == "data_note":
        parts.append("<ul>" + "".join(f"<li>{esc(x)}</li>" for x in (block.get("lines") or [])) + "</ul>")
        counts = block.get("counts") or {}
        parts.append(
            f"<p class='note'>本期记录 {_fmt_int(counts.get('messages'))} 条，"
            f"主题成功分类 {_fmt_int(counts.get('topic_ok_rows'))} 条。</p>"
        )
        if block.get("note"):
            parts.append(f"<p class='note'>{esc(block['note'])}</p>")
        return

    if section_id == "top10":
        p2 = pack.get("part2_top_issues") or {}
        denom = p2.get("denominator") or 0
        if p2.get("status") == "AVAILABLE" and p2.get("items"):
            rows = [(i["l2_name"], (i["messages"] / denom * 100) if denom else 0.0) for i in p2["items"][:10]]
            max_pct = max((r[1] for r in rows), default=0)
            parts.extend(_bar_row(esc(n), p, max_pct) for n, p in rows)
        if block.get("summary"):
            parts.append(f"<p class='summary'>{esc(block['summary'])}</p>")
        if block.get("note"):
            parts.append(f"<p class='note'>{esc(block['note'])}</p>")
        if block.get("warning"):
            parts.append(f"<p class='note'>{esc(block['warning'])}</p>")
        return

    if section_id == "features":
        if block.get("level_label"):
            parts.append(f"<p class='note'>参考口径：{esc(block['level_label'])}</p>")
        if block.get("lead"):
            parts.append(f"<p>{esc(block['lead'])}</p>")
        if block.get("items"):
            parts.append("<ul>" + "".join(f"<li>{esc(x)}</li>" for x in block["items"]) + "</ul>")
        elif block.get("unavailable_reason"):
            parts.append(f"<p class='note'>{esc(block['unavailable_reason'])}</p>")
        if block.get("low_support_note"):
            parts.append(f"<p class='note'>{esc(block['low_support_note'])}</p>")
        if block.get("cohort_note"):
            parts.append(f"<p class='note'>{esc(block['cohort_note'])}</p>")
        return

    if section_id == "voices":
        if block.get("lead"):
            parts.append(f"<p>{esc(block['lead'])}</p>")
        for card in block.get("cards") or []:
            parts.append(f"<h3>{esc(card.get('topic') or '')}</h3><p>{esc(card.get('text') or '')}</p>")
        if block.get("note"):
            parts.append(f"<p class='note'>{esc(block['note'])}</p>")
        if block.get("footer"):
            parts.append(f"<p class='note'>{esc(block['footer'])}</p>")
        if block.get("reason"):
            parts.append(f"<p class='note'>{esc(block['reason'])}</p>")
        return

    if section_id == "changes":
        if block.get("mode") == "none":
            parts.append(f"<p class='note'>{esc(block.get('note') or '')}</p>")
            return
        if block.get("lead"):
            parts.append(f"<p>{esc(block['lead'])}</p>")
        parts.append("<ul>")
        for card in block.get("cards") or []:
            if card.get("percentages_suppressed"):
                parts.append(f"<li>{esc(card['name'])}：{esc(card['shares'])}（探索性样本差异）</li>")
                continue
            delta = card.get("delta_pp") or 0
            if card.get("exploratory"):
                parts.append(f"<li>{esc(card['name'])}：{esc(card['shares'])}（差值 {delta:+.2f} 个百分点，探索性样本差异）</li>")
            else:
                arrow = card.get("delta_text") or ""
                parts.append(f"<li>{esc(card['name'])}：{esc(card['shares'])}（{esc(arrow)}，差值 {delta:+.2f} 个百分点）</li>")
        parts.append("</ul>")
        if block.get("warning"):
            parts.append(f"<p class='note'>{esc(block['warning'])}</p>")
        if block.get("note"):
            parts.append(f"<p class='note'>{esc(block['note'])}</p>")
        return


def _numbers(text: str) -> set[str]:
    return {m.replace(",", "") for m in NUMBER_RE.findall(text)}


def validate_report(pack: dict, markdown: str, html_text: str | None = None) -> dict:
    """Structured consistency check across the shared content model and outputs.

    The previous validator only checked that eight strings appeared in the
    Markdown. It could not see a suppressed ranking, a small-sample percentage,
    a header/body status disagreement, or an HTML/Markdown divergence.
    """
    model = pack.get("content_model") or {}
    sec = model.get("sections") or {}
    status = pack.get("report_status") or {}
    order = model.get("section_order") or []
    problems: list[str] = []
    checks: dict[str, bool] = {}

    def check(name: str, ok: bool, detail: str = "") -> None:
        checks[name] = bool(ok)
        if not ok:
            problems.append(f"{name}: {detail}" if detail else name)

    check("has_title", bool(model.get("title")), "content model has no title")
    check("has_city", (pack.get("city") or {}).get("city_name", "") in markdown, "city name missing")
    check(
        "has_quarter_label",
        (pack.get("period") or {}).get("label", "") in markdown,
        "quarter label missing",
    )

    # --- section inventory must match the authoritative status model ---
    expected_headings = [
        (sec.get(sid) or {}).get("heading") or sid for sid in order
    ]
    check(
        "markdown_sections_match_status",
        all(h in markdown for h in expected_headings),
        f"missing headings {expected_headings}",
    )
    check(
        "markdown_has_no_extra_sections",
        not any(
            h in markdown
            for h in ["02 最关注的十大问题", "03 本市特色", "04 典型市民声音", "05 本季变化"]
            if h not in expected_headings
        ),
        "a section absent from the status model was rendered",
    )

    # --- every core number in the model must survive into the output ---
    # Only sections the status model actually renders are checked; a mode-D
    # report legitimately omits the analysis sections.
    rendered = set(order)
    p2 = pack.get("part2_top_issues") or {}
    if "top10" in rendered and p2.get("status") == "AVAILABLE" and p2.get("items"):
        denom = p2.get("denominator") or 0
        missing = [
            i["l2_name"]
            for i in p2["items"][:10]
            if str(int(i["messages"])) not in _numbers(markdown)
            or (denom and f"{i['messages'] / denom * 100:.2f}" not in markdown)
        ]
        check("top10_items_and_shares_present", not missing, f"missing {missing}")
        order_ok = [
            i["l2_name"] for i in p2["items"][:10]
        ] == [
            i["l2_name"] for i in sorted(p2["items"][:10], key=lambda r: (-int(r["messages"]), str(r["l2_id"])))
        ]
        check("top10_order_stable", order_ok, "top-10 order is not the deterministic sort")

    feat = sec.get("features") or {}
    if "features" in rendered:
        if feat.get("items"):
            missing = [x for x in feat["items"] if x not in markdown]
            check("feature_lines_present", not missing, f"missing {missing}")
        if feat.get("cohort_note"):
            check("cohort_note_present", feat["cohort_note"] in markdown, "cohort disclosure missing")
    check(
        "no_legacy_zero_exclusion_text",
        "该议题在部分参考城市无记录" not in markdown,
        "legacy zero-exclusion wording survived",
    )

    voices = sec.get("voices") or {}
    check(
        "voice_not_quote",
        all(not c.get("is_resident_quote") for c in (voices.get("cards") or [])),
        "a card claims to be a resident quote",
    )
    if "voices" in rendered and voices.get("cards"):
        missing = [c["text"] for c in voices["cards"] if c.get("text") and c["text"] not in markdown]
        check("voice_texts_present", not missing, f"missing {len(missing)} voice texts")

    chg = sec.get("changes") or {}
    if "changes" in rendered and chg.get("cards"):
        missing = [c["name"] for c in chg["cards"] if c["name"] not in markdown]
        check("change_cards_present", not missing, f"missing {missing}")
    if chg.get("mode") == "exploratory":
        check(
            "exploratory_not_labelled_unavailable",
            "本季变化不可用" not in markdown,
            "exploratory changes were also declared unavailable",
        )

    check(
        "has_limits",
        all(item in markdown for item in (model.get("limitations") or [])),
        "a limitation is missing from the output",
    )
    check(
        "has_stable_hash",
        (pack.get("facts_hash_stable") or pack.get("facts_hash") or "")[:12] in markdown,
        "stable hash missing",
    )
    check(
        "has_summary",
        "top10" not in rendered
        or not sec.get("top10", {}).get("summary")
        or sec["top10"]["summary"] in markdown,
        "top-10 summary missing",
    )

    denominators = pack.get("denominators") or {}
    check(
        "denominators_present",
        _fmt_int(denominators.get("messages")) in markdown
        and _fmt_int(denominators.get("topic_ok_rows")) in markdown,
        "denominators missing",
    )

    # --- small-sample invariants ---
    if pack.get("level") == "INSUFFICIENT_SAMPLE":
        check(
            "small_sample_has_no_ranking",
            not (p2.get("items") and p2.get("status") == "AVAILABLE"),
            "a ranking was produced for an insufficient sample",
        )
        check(
            "small_sample_has_no_feature_chart",
            not feat.get("items"),
            "a distinctive-issue chart was produced for an insufficient sample",
        )

    # --- HTML must carry the same section inventory ---
    if html_text is not None:
        check(
            "html_sections_match_status",
            all(h in html_text for h in expected_headings),
            f"html missing headings {expected_headings}",
        )
        if "features" in rendered and feat.get("cohort_note"):
            check("html_cohort_note_present", feat["cohort_note"] in html_text, "html cohort note missing")
        check(
            "html_no_legacy_zero_exclusion_text",
            "该议题在部分参考城市无记录" not in html_text,
            "legacy wording survived in html",
        )

    failed = [k for k, v in checks.items() if not v]
    return {
        "ok": not failed,
        "status": "PASS" if not failed else "FAIL",
        "checks": checks,
        "failed": failed,
        "problems": problems,
        "mode": status.get("mode"),
    }
