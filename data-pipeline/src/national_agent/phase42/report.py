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
    city = pack.get("city") or {}
    period = pack.get("period") or {}
    den = pack.get("denominators") or {}
    status = pack.get("data_status") or {}
    level = pack.get("level")

    lines: list[str] = []
    title_city = city.get("city_name") or pack["binding"]["city_id"]
    lines.append(
        f"# {title_city}（{pack['binding']['city_id']}）{period.get('label', '')} 城市诉求简报"
    )
    lines.append("")
    lines.append(
        f"> 数据版本 `{status.get('release_id')}` ｜ 统计口径 `{status.get('statistics_version')}` ｜ "
        f"标签体系 `{status.get('taxonomy_version')}` ｜ 模板 `{status.get('template_version')}`"
    )
    lines.append(
        f"> 报告级别 `{level}` ｜ 降级项 `{', '.join(pack.get('degradations') or []) or '无'}` ｜ "
        f"报告ID `{pack.get('report_id')}`"
    )
    sections = pack.get("sections_status") or {}
    if sections:
        lines.append(
            "> 章节状态：画像 `{profile}` ｜ 十大问题 `{top_issues}` ｜ 本市特色 `{features}` ｜ "
            "市民声音 `{cases}` ｜ 本季变化 `{changes}` ｜ 完整报告 `{full}`".format(
                **sections, full="是" if pack.get("full_report_available") else "否"
            )
        )
    acct = pack.get("identity_accounting") or {}
    if acct:
        lines.append(
            f"> 身份量 `{acct.get('identity_count'):,}` ｜ 统计可用量 "
            f"`{acct.get('statistical_record_count'):,}` ｜ 确认重复排除 "
            f"`{acct.get('confirmed_duplicate_count'):,}` ｜ 主题成功分类 "
            f"`{acct.get('topic_classified_count'):,}` ｜ 重复政策 `{acct.get('duplicate_policy_version')}`"
        )
    lines.append("")

    # 一、城市画像
    lines.append("## 一、城市画像")
    lines.append("")
    header = pack["part1_profile"]["header"] if pack.get("part1_profile") else {}
    lines.append(
        f"**城市**：{header.get('city') or '—'}　**省**：{header.get('province') or '—'}　"
        f"**区域**：{header.get('region') or '—'}"
    )
    lines.append("")
    if pack.get("part1_profile"):
        cards = pack["part1_profile"]["cards"]
        coverage = (pack.get("period") or {}).get("coverage") or {}
        lines.append("| 诉求总量 | 统计时段 | 主要回复部门 |")
        lines.append("| --- | --- | --- |")
        total = next((c for c in cards if c["key"] == "total_messages"), {})
        period_card = next((c for c in cards if c["key"] == "period"), {})
        dept_card = next((c for c in cards if c["key"] == "main_department"), {})
        dept_value = dept_card.get("value") or "—"
        dept_note = dept_card.get("category_label") or ""
        lines.append(
            f"| {_fmt_int(total.get('value'))} 条 | {period_card.get('value') or '—'}"
            f"{('（实际观测 ' + period_card['observed'] + '）') if period_card.get('observed') else ''} "
            f"| {dept_value}（{dept_note}） |"
        )
        lines.append("")
        if coverage:
            lines.append(
                "> 覆盖字段：观测天数比例 "
                f"`{coverage.get('observed_days_ratio')}`（{coverage.get('observed_days')}/"
                f"{coverage.get('quarter_days')} 天）；观测日期跨度 "
                f"`{(coverage.get('observed_date_span') or {}).get('start')}` 至 "
                f"`{(coverage.get('observed_date_span') or {}).get('end')}`；"
                f"采集覆盖率 `{coverage.get('acquisition_coverage')}`；"
                f"季度完整度 `{coverage.get('quarter_completeness')}`。"
            )
            lines.append(f"> {coverage.get('note')}")
            lines.append("")
        dept = pack["part1_profile"]["department"]
        if dept.get("status") == "AVAILABLE":
            lines.append(
                f"- 主要回复部门：**{dept['name']}**，{_fmt_int(dept['messages'])} 条，"
                f"占该城市季度带回复部门记录的 {_fmt_pct((dept.get('share') or 0) * 100)}。"
            )
            lines.append(f"- 口径：{dept['selection_note']}")
            lines.append("- 回复部门记录数（分母）：" + _fmt_int(dept["denominator"]))
            top = dept.get("top_overall") or []
            if top:
                lines.append("")
                lines.append("| 回复部门 | 条数 | 占比 | 类别 |")
                lines.append("| --- | --- | --- | --- |")
                for item in top:
                    lines.append(
                        f"| {item['name']} | {_fmt_int(item['messages'])} | "
                        f"{_fmt_pct((item.get('share') or 0) * 100)} | {item['category_label']} |"
                    )
        else:
            lines.append(f"- 主要回复部门不可用：{dept.get('reason')}")
    lines.append("")

    # 二、最关注十大问题
    lines.append("## 二、最关注十大问题")
    lines.append("")
    top = pack.get("part2_top_issues") or {}
    if top.get("items"):
        if top.get("warning"):
            lines.append(f"> 小样本提示：{top['warning']}")
            lines.append("")
        lines.append(
            f"分母：该城市该季度 V3 主题分类状态为 ok 的记录数，共 {_fmt_int(top['denominator'])} 条。"
        )
        lines.append("")
        lines.append("| 排名 | 二级议题 | 一级领域 | 条数 | 占比 | 平均置信度 | 低支持 |")
        lines.append("| --- | --- | --- | --- | --- | --- | --- |")
        for idx, item in enumerate(top["items"], start=1):
            lines.append(
                f"| {idx} | {item['l2_name']}（{item['l2_id']}） | {item['l1_name']} | "
                f"{_fmt_int(item['messages'])} | {_fmt_pct(item['share_pct'])} | "
                f"{item['mean_l2_confidence'] if item['mean_l2_confidence'] is not None else '—'} | "
                f"{'是' if item['low_support'] else '否'} |"
            )
        lines.append("")
        lines.append(f"**一句话总结**：{top['summary_sentence']}")
        lines.append("")
        lines.append(
            f"- 主题分类覆盖：{_fmt_pct((top.get('topic_coverage') or 0) * 100)}"
            f"（{_fmt_int(den.get('topic_ok_rows'))} / {_fmt_int(den.get('messages'))}）"
        )
        lines.append(f"- 低置信度（<0.5）占已分类：{_fmt_pct((top.get('low_confidence_share') or 0) * 100)}")
        dq = top.get("data_quality") or {}
        lines.append(
            f"- 数据质量：隐私标记 {_fmt_int(dq.get('privacy_flagged_rows'))} 条，"
            f"质量状态 ok {_fmt_int(dq.get('data_quality_ok_rows'))} 条。"
        )
        if len(top["items"]) < 10:
            lines.append(f"- 该城市季度实际有效二级议题仅 {top['available_issue_count']} 项，未补足 10 项。")
    else:
        lines.append("该城市季度没有可用于排名的二级议题。")
    lines.append("")

    # 三、本市特色
    lines.append("## 三、本市特色")
    lines.append("")
    feat = pack.get("part3_features") or {}
    policy = feat.get("policy") or {}
    lines.append(
        f"参考政策 `{policy.get('policy_id')}` v{policy.get('version')}："
        f"加权方式 `{policy.get('weighting')}`，季度对齐 `{policy.get('quarter_alignment')}`，"
        f"观测窗口政策 `{policy.get('observation_window_policy')}`。"
    )
    lines.append(
        f"参考城市下限：样本量 {policy.get('minimum_sample_size')}、"
        f"主题覆盖 {policy.get('minimum_topic_coverage')}、"
        f"议题支持 {policy.get('minimum_issue_support')}、"
        f"观测天数覆盖 {policy.get('minimum_day_coverage')}。"
    )
    lines.append(
        f"该口径假设状态：`{policy.get('approval_status')}`"
        "（甲方 PDF 未明确计算方式，**不得**表述为甲方已批准）。"
    )
    lines.append("")
    if feat.get("status") == "AVAILABLE":
        primary_id = feat.get("primary_statistic_id")
        lines.append(f"主统计：`{primary_id}`；A/B/C 三个统计分别返回，**不得混用**。")
        lines.append("")
        lines.append("| 二级议题 | 本市占比 | 参考均值 | 差异 | 参考城市数 | 可比性 | 低支持 |")
        lines.append("| --- | --- | --- | --- | --- | --- | --- |")
        for item in feat["items"]:
            primary = item["statistics"][primary_id]
            lines.append(
                f"| {item['l2_name']}（{item['l2_id']}） | {_fmt_ratio(primary['city_share'])} | "
                f"{_fmt_ratio(primary['reference_share'])} | {_fmt_pp(primary['delta_pp'])} | "
                f"{primary['reference_city_count']} | {primary['comparability_status']} | "
                f"{'是' if (primary.get('sample_support') or {}).get('low_support') else '否'} |"
            )
        lines.append("")
        lines.append("### 三种参考统计（分别返回）")
        lines.append("")
        lines.append("| 议题 | 统计 | 参考均值 | 差异 | 参考城市数 | 可比性 |")
        lines.append("| --- | --- | --- | --- | --- | --- |")
        for item in feat["items"]:
            for stat_id, payload in item["statistics"].items():
                lines.append(
                    f"| {item['l2_name']} | `{stat_id}` | {_fmt_ratio(payload['reference_share'])} | "
                    f"{_fmt_pp(payload['delta_pp'])} | {payload['reference_city_count']} | "
                    f"{payload['comparability_status']} |"
                )
        lines.append("")
        for stat_id, cohort in (feat.get("reference_cohorts") or {}).items():
            lines.append(
                f"**{cohort['label']}**（`{stat_id}`，角色 `{cohort['role']}`）："
                f"计划 {cohort.get('planned_city_count')} 城，实际参与 "
                f"{cohort.get('actual_city_count')} 城，参考质量状态 "
                f"`{cohort.get('reference_quality_status')}`，有效权重 "
                f"`{cohort.get('effective_weighting')}`。"
            )
            if not cohort.get("is_full_cohort"):
                lines.append(
                    "- **注意**：本结果不是完整计划集合均值，不得描述为完整五城均值。"
                )
            used = cohort.get("used") or []
            if used:
                lines.append(
                    "- 实际纳入："
                    + "、".join(
                        f"{u['city_name']}（{_fmt_int(u['topic_ok_rows'])} 条，"
                        f"观测天数比例 {u['observed_days_ratio']}，"
                        f"采集覆盖 {u['acquisition_coverage']}）"
                        for u in used
                    )
                )
            else:
                lines.append("- 实际纳入：无")
            for e in cohort.get("excluded_sample") or []:
                lines.append(f"- 排除 {e.get('city_id')}：{e.get('reason')}")
            if cohort.get("excluded_count", 0) > len(cohort.get("excluded_sample") or []):
                lines.append(
                    f"- 另有 {cohort['excluded_count'] - len(cohort.get('excluded_sample') or [])} "
                    f"个城市被排除，原因分布：{json.dumps(cohort.get('excluded_reason_counts'), ensure_ascii=False)}"
                )
            lines.append("")
        for item in feat["items"]:
            if item.get("national_pooled_share") is not None:
                lines.append(
                    f"- {item['l2_name']} 全国合并留言比例："
                    f"{_fmt_ratio(item['national_pooled_share'])}"
                    "（独立指标，**不得**冒充五城均值）"
                )
        lines.append("")
        lines.append(f"图表：{json.dumps(feat['chart'], ensure_ascii=False)}")
    else:
        lines.append(f"不生成特色议题：{feat.get('reason')}")
        for stat_id, cohort in (feat.get("reference_cohorts") or {}).items():
            for e in cohort.get("excluded") or []:
                lines.append(f"- `{stat_id}` 排除 {e.get('city_id')}：{e.get('reason')}")
    lines.append("")

    # 四、典型市民声音
    lines.append("## 四、典型市民声音")
    lines.append("")
    cases = pack.get("part4_cases") or {}
    if cases.get("status") == "AVAILABLE" and cases.get("cases"):
        if cases.get("warning"):
            lines.append(f"> {cases['warning']}")
            lines.append("")
        for idx, case in enumerate(cases["cases"], start=1):
            lines.append(f"**案例 {idx}**（{case.get('excerpt_kind')}）")
            lines.append("")
            lines.append(f"> {case['desensitized_excerpt']}")
            lines.append("")
            lines.append(f"- {case.get('summary_kind')}：{case['anonymized_summary']}")
            lines.append(f"- 议题：{case['l2_id']}　提交日期：{case.get('post_date') or '—'}")
            lines.append("")
    elif cases.get("status") == "AGGREGATE_ONLY":
        lines.append(
            "本节以**议题级聚合描述**提供真实可追溯内容。"
            "以下内容由本期真实统计归纳，**不是具体居民案例，也不是居民原话**。"
        )
        lines.append("")
        for idx, desc in enumerate(cases.get("aggregate_descriptions") or [], start=1):
            lines.append(f"**议题摘要 {idx}**（{desc['topic_name']}，`{desc['topic_id']}`）")
            lines.append("")
            lines.append(f"> {desc['text']}")
            lines.append("")
            lines.append(f"- 来源说明：{desc['source_description']}")
            lines.append("")
        lines.append(f"- {cases.get('reason_for_no_quotes')}")
        status = cases.get("case_library_status") or {}
        if status:
            lines.append(
                f"- 真实候选案例库：共 {status.get('total_candidates')} 条，"
                f"已授权展示 {status.get('display_approved')} 条，"
                f"待审 {status.get('pending_approval')} 条，不可用 {status.get('case_unavailable')} 条。"
            )
    else:
        lines.append(f"案例不可用：{cases.get('reason')}")
    lines.append("")

    # 五、本季变化
    lines.append("## 五、本季变化")
    lines.append("")
    changes = pack.get("part5_changes") or {}
    if changes.get("status") == "AVAILABLE":
        comp = changes.get("comparability") or {}
        lines.append(
            f"对比季度：{changes.get('previous_quarter_label')}。"
            f"本期已分类 {_fmt_int(comp.get('current_topic_ok_rows'))} 条，"
            f"上期 {_fmt_int(comp.get('previous_topic_ok_rows'))} 条。"
        )
        lines.append("")
        lines.append("| 二级议题 | 上期占比 | 本期占比 | 变化 | 方向 |")
        lines.append("| --- | --- | --- | --- | --- |")
        arrow = {"up": "↗ 上升", "down": "↘ 下降", "flat": "→ 持平"}
        for item in changes["items"]:
            lines.append(
                f"| {item['l2_name']}（{item['l2_id']}） | {_fmt_pct(item['previous_share_pct'])} | "
                f"{_fmt_pct(item['current_share_pct'])} | {_fmt_pp(item['diff_pp'])} | "
                f"{arrow.get(item['direction'], item['direction'])} |"
            )
        lines.append("")
        lines.append(f"可比性说明：{comp.get('note')}")
        if comp.get("coverage_warning"):
            lines.append(f"- 覆盖提示：{comp['coverage_warning']}")
    else:
        lines.append(f"本季变化不可用：{changes.get('reason')}")
    lines.append("")

    # 稳定性与质量
    lines.append("## 稳定性与质量指标")
    lines.append("")
    stab = pack.get("stability") or {}
    lines.append(
        f"- 主题分类覆盖：{_fmt_pct((stab.get('topic_classification_coverage') or 0) * 100)}"
    )
    lines.append(f"- Top10 二级议题 V2/V3 Jaccard：{stab.get('top10_jaccard_v2_v3')}")
    lines.append(
        f"- Top10 全量 vs 高置信子集 Jaccard：{stab.get('top10_jaccard_full_vs_high_confidence')}"
        f"（高置信子集 {_fmt_int(stab.get('high_confidence_rows'))} 条）"
    )
    lines.append(
        f"- 季度变化方向一致性（V2/V3）：{stab.get('quarter_change_direction_agreement_v2_v3')}"
    )
    lines.append(f"- 说明：{stab.get('note')}")
    lines.append("")

    ctype = pack.get("ctype") or {}
    lines.append("## 诉求性质（模型候选）")
    lines.append("")
    lines.append(f"分母：该城市该季度 ctype 状态为 ok 的记录数，共 {_fmt_int(ctype.get('denominator'))} 条。")
    lines.append("")
    lines.append("| 预测类别 | 条数 | 占比 | 高置信(≥0.9)条数 | 可作结论 |")
    lines.append("| --- | --- | --- | --- | --- |")
    for item in ctype.get("items") or []:
        lines.append(
            f"| {item['predicted_type']} | {_fmt_int(item['messages'])} | "
            f"{_fmt_pct(item['share_pct'])} | {_fmt_int(item['high_confidence_rows'])} | "
            f"{'是' if item['conclusive'] else '否'} |"
        )
    lines.append("")

    lines.append("## 数据说明与限制")
    lines.append("")
    for item in pack.get("limitations") or []:
        lines.append(f"- {item}")
    lines.append("")
    lines.append(
        f"事实哈希：`{pack.get('facts_hash_stable') or pack.get('facts_hash')}`。事实内容变化后该哈希改变，旧报告缓存不得复用。"
    )
    lines.append("")
    return "\n".join(lines)


def _svg_hbar(rows: list[tuple[str, float]], max_value: float, unit: str = "%") -> str:
    if not rows:
        return ""
    width = 640
    label_width = 210
    bar_area = width - label_width - 60
    row_h = 26
    height = row_h * len(rows) + 20
    scale = bar_area / max_value if max_value else 0
    parts = [
        f'<svg xmlns="http://www.w3.org/2000/svg" width="{width}" height="{height}" '
        f'viewBox="0 0 {width} {height}" role="img">'
    ]
    for i, (label, value) in enumerate(rows):
        y = 10 + i * row_h
        bar = max(value * scale, 0)
        parts.append(
            f'<text x="0" y="{y + 16}" font-size="12" fill="#222">{html.escape(label)}</text>'
        )
        parts.append(
            f'<rect x="{label_width}" y="{y + 4}" width="{bar:.1f}" height="14" fill="#2f7d32" />'
        )
        parts.append(
            f'<text x="{label_width + bar + 6:.1f}" y="{y + 16}" font-size="12" fill="#222">'
            f"{value:.2f}{unit}</text>"
        )
    parts.append("</svg>")
    return "".join(parts)


def _svg_hbar_with_reference(rows: list[tuple[str, float, float]]) -> str:
    """Horizontal bars for the city share with a dashed reference marker."""
    if not rows:
        return ""
    width = 640
    label_width = 210
    bar_area = width - label_width - 70
    row_h = 30
    height = row_h * len(rows) + 20
    max_value = max(max(city, ref) for _, city, ref in rows) or 1.0
    scale = bar_area / max_value
    parts = [
        f'<svg xmlns="http://www.w3.org/2000/svg" width="{width}" height="{height}" '
        f'viewBox="0 0 {width} {height}" role="img">'
    ]
    for i, (label, city, ref) in enumerate(rows):
        y = 10 + i * row_h
        bar = max(city * scale, 0)
        marker = max(ref * scale, 0)
        parts.append(
            f'<text x="0" y="{y + 16}" font-size="12" fill="#222">{html.escape(label)}</text>'
        )
        parts.append(
            f'<rect x="{label_width}" y="{y + 4}" width="{bar:.1f}" height="14" fill="#2f7d32" />'
        )
        parts.append(
            f'<line x1="{label_width + marker:.1f}" y1="{y}" '
            f'x2="{label_width + marker:.1f}" y2="{y + 22}" stroke="#c62828" '
            'stroke-width="2" stroke-dasharray="4 3" />'
        )
        parts.append(
            f'<text x="{label_width + bar + 6:.1f}" y="{y + 16}" font-size="12" fill="#222">'
            f"{city:.2f}% / {ref:.2f}%</text>"
        )
    parts.append("</svg>")
    return "".join(parts)


def render_html(pack: dict) -> str:
    city = pack.get("city") or {}
    period = pack.get("period") or {}
    status = pack.get("data_status") or {}
    title = f"{city.get('city_name') or pack['binding']['city_id']} {period.get('label', '')} 城市诉求简报"

    body: list[str] = []
    body.append(f"<h1>{html.escape(title)}</h1>")
    body.append(
        "<p class=\"meta\">数据版本 <code>"
        + html.escape(str(status.get("release_id")))
        + "</code> ｜ 统计口径 <code>"
        + html.escape(str(status.get("statistics_version")))
        + "</code> ｜ 报告级别 <code>"
        + html.escape(str(pack.get("level")))
        + "</code> ｜ 报告ID <code>"
        + html.escape(str(pack.get("report_id")))
        + "</code></p>"
    )

    if pack.get("part1_profile"):
        header = pack["part1_profile"]["header"]
        body.append("<h2>一、城市画像</h2>")
        body.append(
            "<p>城市：{}　省：{}　区域：{}</p>".format(
                html.escape(str(header.get("city") or "—")),
                html.escape(str(header.get("province") or "—")),
                html.escape(str(header.get("region") or "—")),
            )
        )
        body.append('<div class="cards">')
        for card in pack["part1_profile"]["cards"]:
            value = card.get("value")
            if card["key"] == "total_messages":
                value = f"{_fmt_int(value)} {card.get('unit', '')}"
            body.append(
                '<div class="card"><div class="card-label">{}</div>'
                '<div class="card-value">{}</div><div class="card-note">{}</div></div>'.format(
                    html.escape(card["label"]),
                    html.escape(str(value if value is not None else "—")),
                    html.escape(str(card.get("category_label") or card.get("observed") or "")),
                )
            )
        body.append("</div>")

    top = pack.get("part2_top_issues") or {}
    body.append("<h2>二、最关注十大问题</h2>")
    if top.get("items"):
        if top.get("warning"):
            body.append(f"<p class=\"warn\">{html.escape(top['warning'])}</p>")
        body.append(
            "<p>分母：该城市该季度主题分类 ok 记录数 {} 条。</p>".format(
                _fmt_int(top["denominator"])
            )
        )
        body.append(
            _svg_hbar(
                [(f"{i['l2_name']}", i["share_pct"] or 0.0) for i in top["items"]],
                max((i["share_pct"] or 0.0) for i in top["items"]),
            )
        )
        body.append(f"<p><strong>{html.escape(top['summary_sentence'])}</strong></p>")
    else:
        body.append("<p>该城市季度没有可用于排名的二级议题。</p>")

    feat = pack.get("part3_features") or {}
    policy = feat.get("policy") or {}
    body.append("<h2>三、本市特色</h2>")
    body.append(
        "<p class=\"meta\">参考政策 <code>{}</code> v{} ｜ 假设状态 <code>{}</code>"
        "（甲方 PDF 未明确计算方式，不得表述为甲方已批准）</p>".format(
            html.escape(str(policy.get("policy_id"))),
            html.escape(str(policy.get("version"))),
            html.escape(str(policy.get("approval_status"))),
        )
    )
    if feat.get("status") == "AVAILABLE":
        primary_id = feat.get("primary_statistic_id")
        bars = []
        for item in feat["items"]:
            primary = item["statistics"][primary_id]
            bars.append(
                (
                    item["l2_name"],
                    (primary["city_share"] or 0.0) * 100,
                    (primary["reference_share"] or 0.0) * 100,
                )
            )
        body.append(
            _svg_hbar_with_reference(bars)
        )
        body.append(
            "<table><thead><tr><th>议题</th><th>统计</th><th>本市占比</th>"
            "<th>参考均值</th><th>差异</th><th>参考城市数</th><th>可比性</th></tr></thead><tbody>"
        )
        for item in feat["items"]:
            for stat_id, payload in item["statistics"].items():
                body.append(
                    "<tr><td>{}</td><td><code>{}</code></td><td>{}</td><td>{}</td>"
                    "<td>{}</td><td>{}</td><td>{}</td></tr>".format(
                        html.escape(item["l2_name"]),
                        html.escape(stat_id),
                        _fmt_ratio(payload["city_share"]),
                        _fmt_ratio(payload["reference_share"]),
                        _fmt_pp(payload["delta_pp"]),
                        payload["reference_city_count"],
                        html.escape(str(payload["comparability_status"])),
                    )
                )
        body.append("</tbody></table>")
        for stat_id, cohort in (feat.get("reference_cohorts") or {}).items():
            used = cohort.get("used") or []
            body.append(
                "<p class=\"meta\"><code>{}</code> {}：计划 {} 城，实际 {} 城，"
                "参考质量 <code>{}</code>，有效权重 <code>{}</code>{}</p>".format(
                    html.escape(stat_id),
                    html.escape(cohort["label"]),
                    cohort.get("planned_city_count"),
                    cohort.get("actual_city_count"),
                    html.escape(str(cohort.get("reference_quality_status"))),
                    html.escape(str(cohort.get("effective_weighting"))),
                    "；排除 " + "；".join(
                        f"{e.get('city_id')}（{e.get('reason')}）"
                        for e in cohort.get("excluded_sample") or []
                    )
                    + (
                        f"；另有 {cohort['excluded_count'] - len(cohort.get('excluded_sample') or [])} 个"
                        if cohort.get("excluded_count", 0) > len(cohort.get("excluded_sample") or [])
                        else ""
                    )
                    if cohort.get("excluded_count")
                    else "",
                )
            )
    else:
        body.append(f"<p>不生成特色议题：{html.escape(str(feat.get('reason')))}</p>")

    cases = pack.get("part4_cases") or {}
    body.append("<h2>四、典型市民声音</h2>")
    if cases.get("status") == "AVAILABLE" and cases.get("cases"):
        if cases.get("warning"):
            body.append(f"<p class=\"warn\">{html.escape(cases['warning'])}</p>")
        for case in cases["cases"]:
            body.append(
                "<blockquote>{}</blockquote><p>{}</p>".format(
                    html.escape(case["desensitized_excerpt"]),
                    html.escape(case["anonymized_summary"]),
                )
            )
    elif cases.get("status") == "AGGREGATE_ONLY":
        body.append(
            "<p class=\"meta\">本节为议题级聚合描述：由本期真实统计归纳，"
            "<strong>不是具体居民案例，也不是居民原话</strong>。</p>"
        )
        for desc in cases.get("aggregate_descriptions") or []:
            body.append(
                "<blockquote>{}</blockquote><p class=\"meta\">{}</p>".format(
                    html.escape(desc["text"]), html.escape(desc["source_description"])
                )
            )
    else:
        body.append(f"<p>案例不可用：{html.escape(str(cases.get('reason')))}</p>")

    changes = pack.get("part5_changes") or {}
    body.append("<h2>五、本季变化</h2>")
    if changes.get("status") == "AVAILABLE":
        body.append('<div class="cards">')
        for item in changes["items"]:
            cls = "up" if item["direction"] == "up" else ("down" if item["direction"] == "down" else "flat")
            body.append(
                '<div class="card {}"><div class="card-label">{}</div>'
                '<div class="card-value">{} → {}</div>'
                '<div class="card-note">{}</div></div>'.format(
                    cls,
                    html.escape(item["l2_name"]),
                    _fmt_pct(item["previous_share_pct"]),
                    _fmt_pct(item["current_share_pct"]),
                    _fmt_pp(item["diff_pp"]),
                )
            )
        body.append("</div>")
    else:
        body.append(f"<p>本季变化不可用：{html.escape(str(changes.get('reason')))}</p>")

    body.append("<h2>数据说明与限制</h2><ul>")
    for item in pack.get("limitations") or []:
        body.append(f"<li>{html.escape(item)}</li>")
    body.append("</ul>")
    body.append(f"<p class=\"meta\">事实哈希 <code>{html.escape(str(pack.get('facts_hash_stable') or pack.get('facts_hash')))}</code></p>")

    style = """
    body{font-family:-apple-system,BlinkMacSystemFont,"Segoe UI","PingFang SC","Microsoft YaHei",sans-serif;
         max-width:960px;margin:24px auto;padding:0 16px;color:#222;line-height:1.6}
    h1{font-size:24px} h2{font-size:19px;margin-top:28px;border-bottom:1px solid #e3e3e3;padding-bottom:6px}
    .meta{color:#666;font-size:12px}
    .cards{display:flex;gap:12px;flex-wrap:wrap}
    .card{flex:1 1 200px;border:1px solid #e3e3e3;border-radius:8px;padding:12px}
    .card-label{font-size:12px;color:#666}
    .card-value{font-size:20px;font-weight:600;margin-top:4px}
    .card-note{font-size:12px;color:#666;margin-top:4px}
    .card.up .card-value{color:#2f7d32} .card.down .card-value{color:#c62828}
    table{border-collapse:collapse;width:100%;font-size:13px;margin-top:8px}
    th,td{border:1px solid #e3e3e3;padding:6px 8px;text-align:left}
    blockquote{border-left:3px solid #2f7d32;margin:8px 0;padding:6px 12px;background:#f7faf7}
    .warn{color:#b26a00;font-size:13px}
    code{background:#f4f4f4;padding:1px 4px;border-radius:3px}
    """
    return (
        "<!DOCTYPE html><html lang=\"zh-CN\"><head><meta charset=\"utf-8\">"
        f"<title>{html.escape(title)}</title><style>{style}</style></head><body>"
        + "".join(body)
        + "</body></html>"
    )


def validate_report(pack: dict, markdown: str) -> dict:
    """Fact-check the rendered text against the fact pack."""
    problems: list[str] = []
    den = pack.get("denominators") or {}

    if den.get("messages") is not None:
        if f"{int(den['messages']):,}" not in markdown:
            problems.append("诉求总量未出现在渲染文本中")

    top = pack.get("part2_top_issues") or {}
    for item in top.get("items") or []:
        if item["l2_name"] not in markdown:
            problems.append(f"Top10 议题缺失：{item['l2_name']}")
        if f"{int(item['messages']):,}" not in markdown:
            problems.append(f"Top10 条数缺失：{item['l2_id']}")

    feat = pack.get("part3_features") or {}
    for item in feat.get("items") or []:
        if item["l2_name"] not in markdown:
            problems.append(f"特色议题缺失：{item['l2_name']}")

    changes = pack.get("part5_changes") or {}
    for item in changes.get("items") or []:
        if item["l2_name"] not in markdown:
            problems.append(f"变化卡片议题缺失：{item['l2_name']}")

    if (pack.get("facts_hash_stable") or pack.get("facts_hash")) and (pack.get("facts_hash_stable") or pack.get("facts_hash")) not in markdown:
        problems.append("事实哈希未出现在渲染文本中")

    if pack.get("level") == "NO_DATA" and "无数据" not in markdown:
        problems.append("NO_DATA 报告未声明无数据")

    return {
        "ok": not problems,
        "problem_count": len(problems),
        "problems": problems,
        "checked": {
            "top_issues": len(top.get("items") or []),
            "features": len(feat.get("items") or []),
            "changes": len(changes.get("items") or []),
        },
    }
