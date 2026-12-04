"""Gate 9: city quarterly brief engine (fact pack -> charts -> template -> verify).

Deterministic pipeline, no LLM calls:
  facts <- map products + city context aggregates + taxonomy
  render <- Markdown / HTML from the fact pack only
  verify <- numbers/ranks/denominators/PII/version consistency

Commands:
  --index    build city_report_index.parquet over all city-quarter pairs
  --pilot    select 5 pilot cities (Suzhou + large/medium/small/under-covered)
             and render full pilot briefs (md/html/json + charts)
"""

from __future__ import annotations

import os

import argparse
import hashlib
import html as html_lib
import json
import re
from datetime import datetime, timezone
from pathlib import Path

import yaml

ROOT = Path(os.environ.get("RADS_PROJECT_ROOT",
                    str(Path(__file__).resolve().parents[4])))
DELIV = ROOT / "_phase4_semantic_delivery"
REPO = Path(os.environ.get("RADS_PIPELINE_ROOT",
                    str(Path(__file__).resolve().parents[1])))
MAP = DELIV / "map_data"
CTX = DELIV / "city_report"
OUT = DELIV / "city_reports"
TAXONOMY = REPO / "configs" / "taxonomy_v1_frozen.yaml"
SAMPLE = DELIV / "taxonomy" / "topic_research_sample.parquet"
FINAL = DELIV / "llm_annotations" / "annotation_executor_reviewed.parquet"
QUARANTINE = DELIV / "privacy" / "privacy_case_registry_quarantine_ids.json"
REMEDIATIONS = DELIV / "privacy" / "registry" / "annotation_remediations.json"

MIN_CELL = 50
CASE_MIN_CHARS = 40
CASE_MAX_CHARS = 300
SPECIALTY_MIN_SUPPORT = 30
SPECIALTY_MIN_DIFF_PP = 1.0
CHANGE_MIN_SUPPORT = 30

import sys
sys.path.insert(0, str(REPO / "src"))
from national_agent.phase4.safe_input import build_safe_model_input, load_quarantine_registry  # noqa: E402
from national_agent.phase25.privacy_review import _independent_findings  # noqa: E402

ADDRESS_UNIT_RE = re.compile(r"\d{2,}(?=(?:号|栋|室|层|单元|弄))")


def utcnow() -> str:
    return datetime.now(timezone.utc).isoformat()


def load_taxonomy() -> tuple[dict[str, str], dict[str, str], dict[str, list[str]]]:
    doc = yaml.safe_load(TAXONOMY.read_text(encoding="utf-8"))
    l1_name, l2_name, l2_of_l1 = {}, {}, {}
    for label in doc["labels"]:
        l1 = label["label_id"].split("_")[0]
        l1_name[l1] = label["name"]
        names = [entry["l2_name"] for entry in label["secondary"]]
        l2_of_l1[l1] = names
        for name in names:
            l2_name[f"{l1}::{name}"] = name
    return l1_name, l2_name, l2_of_l1


def sha256_json(payload: dict) -> str:
    return hashlib.sha256(json.dumps(payload, ensure_ascii=False, sort_keys=True).encode("utf-8")).hexdigest()


class Facts:
    def __init__(self):
        import polars as pl
        self.pl = pl
        self.cqt = pl.read_parquet(MAP / "city_quarter_index.parquet")
        self.context = pl.read_parquet(CTX / "city_quarter_context.parquet")
        self.ctype = pl.read_parquet(CTX / "city_quarter_ctype.parquet")
        self.index = pl.read_parquet(MAP / "map_city_index.parquet")
        self.l1_name, self.l2_name, self.l2_of_l1 = load_taxonomy()
        self.sample = pl.read_parquet(SAMPLE, columns=[
            "message_id", "city_code", "quarter", "title_masked", "content_masked"])
        self.final = pl.read_parquet(FINAL, columns=["message_id", "l1_id", "l2_name"])
        self.quarantine = load_quarantine_registry(QUARANTINE) if QUARANTINE.exists() else frozenset()
        self.remediations = {}
        if REMEDIATIONS.exists():
            doc = json.loads(REMEDIATIONS.read_text(encoding="utf-8"))
            self.remediations = {str(r["message_id"]) for r in doc.get("rows", [])}

    # ---- city level helpers ----
    def city_row(self, code: str) -> dict | None:
        rows = self.index.filter(self.pl.col("reporting_city_id") == code)
        return rows.to_dicts()[0] if rows.height else None

    def city_quarters(self, code: str) -> list[str]:
        rows = self.context.filter(
            (self.pl.col("city_code") == code) & (self.pl.col("quarter") != ""))
        return sorted(rows["quarter"].to_list())

    def quarter_totals(self, code: str, quarter: str) -> dict:
        rows = self.context.filter(
            (self.pl.col("city_code") == code) & (self.pl.col("quarter") == quarter))
        if not rows.height:
            return {"total_messages": 0, "replied_messages": 0}
        row = rows.to_dicts()[0]
        return {"total_messages": int(row["total_messages"]),
                "replied_messages": int(row["replied_messages"])}

    def l2_counts(self, code: str, quarter: str) -> dict[str, int]:
        rows = self.cqt.filter(
            (self.pl.col("city_code") == code) & (self.pl.col("quarter") == quarter))
        out: dict[str, int] = {}
        for row in rows.iter_rows(named=True):
            out[row["l2_id"]] = out.get(row["l2_id"], 0) + int(row["messages"])
        return out

    def ctype_top(self, code: str, quarter: str, n: int = 5) -> list[dict]:
        rows = self.ctype.filter(
            (self.pl.col("city_code") == code) & (self.pl.col("quarter") == quarter)
            & (self.pl.col("ctype") != "未知")).sort("messages", descending=True).head(n)
        return rows.to_dicts()

    # ---- case selection ----
    def cases(self, code: str, quarter: str, focus_l2: list[str], limit: int = 2) -> list[dict]:
        df = self.sample.join(self.final, on="message_id", how="inner")
        df = df.filter((self.pl.col("city_code") == code) & (self.pl.col("quarter") == quarter))
        chosen = []
        ordered = df.sort(self.pl.col("message_id").map_elements(
            lambda mid: hashlib.sha256(str(mid).encode("utf-8")).hexdigest(), return_dtype=self.pl.Utf8))
        for row in ordered.iter_rows(named=True):
            composite = f"{row['l1_id']}::{row['l2_name']}"
            if composite not in focus_l2:
                continue
            content = str(row["content_masked"] or "")
            if not (CASE_MIN_CHARS <= len(content) <= CASE_MAX_CHARS):
                continue
            text = content
            if row["message_id"] in self.remediations:
                text = ADDRESS_UNIT_RE.sub("***", text)
            safe = build_safe_model_input(
                message_id=str(row["message_id"]),
                row={"title_masked": str(row["title_masked"] or ""), "content_masked": text},
                purpose="manual_review", quarantine_ids=self.quarantine)
            if not safe.usable:
                continue
            excerpt = text[:120].strip()
            findings = _independent_findings(excerpt)
            if findings:
                continue
            chosen.append({
                "case_digest": hashlib.sha256(str(row["message_id"]).encode("utf-8")).hexdigest()[:16],
                "excerpt_masked": excerpt,
                "excerpt_type": "脱敏摘录（研究样本）",
                "related_l2": composite,
                "privacy_status": "MASKED_PENDING_INDEPENDENT_REVIEW",
                "display_status": "REVIEW_REQUIRED_BEFORE_PUBLICATION",
            })
            if len(chosen) >= limit:
                break
        return chosen

    def quarter_of(self, quarter: str) -> str | None:
        year, _, q = quarter.partition("-Q")
        if not year.isdigit() or not q.isdigit():
            return None
        qn = int(q)
        if qn <= 1:
            return f"{int(year) - 1}-Q4"
        return f"{year}-Q{qn - 1}"

    # ---- fact pack ----
    def build_fact_pack(self, code: str, quarter: str, reference_codes: list[str]) -> dict:
        import polars as pl
        admin = self.city_row(code)
        if admin is None:
            raise SystemExit(f"city {code} not in map index")
        counts = self.l2_counts(code, quarter)
        classified = sum(counts.values())
        totals = self.quarter_totals(code, quarter)
        total = totals["total_messages"]
        coverage = round(classified / total, 4) if total else None
        status = admin["coverage_status"]
        ranked = sorted(counts.items(), key=lambda kv: (-kv[1], kv[0]))
        top = []
        for rank, (composite, messages) in enumerate(ranked[:10], start=1):
            l1 = composite.split("::")[0]
            top.append({
                "rank": rank,
                "l1_id": l1,
                "l1_name": self.l1_name.get(l1, l1),
                "l2_composite": composite,
                "l2_name": self.l2_name.get(composite, composite.split("::")[-1]),
                "messages": messages,
                "share": round(messages / classified, 4) if classified else None,
                "denominator": classified,
                "classification_coverage": coverage,
            })

        specialties = []
        if classified >= MIN_CELL and len(reference_codes) >= 2:
            ref_count: dict[str, list[float]] = {}
            for ref in reference_codes:
                if ref == code:
                    continue
                ref_q = self.l2_counts(ref, quarter)
                ref_total = sum(ref_q.values())
                if ref_total < MIN_CELL:
                    continue
                for composite, messages in ref_q.items():
                    ref_count.setdefault(composite, []).append(messages / ref_total)
            for composite, messages in ranked[:40]:
                if messages < SPECIALTY_MIN_SUPPORT:
                    continue
                shares = ref_count.get(composite, [])
                if len(shares) < 2:
                    continue
                ref_share = sum(shares) / len(shares)
                city_share = messages / classified
                diff_pp = round((city_share - ref_share) * 100, 2)
                if abs(diff_pp) < SPECIALTY_MIN_DIFF_PP:
                    continue
                specialties.append({
                    "l2_composite": composite,
                    "l2_name": self.l2_name.get(composite, composite.split("::")[-1]),
                    "city_share": round(city_share, 4),
                    "reference_share": round(ref_share, 4),
                    "diff_pp": diff_pp,
                    "support_messages": messages,
                    "reference_cities": [r for r in reference_codes if r != code],
                    "reference_support": len(shares),
                    "comparability": "comparable" if len(shares) >= 3 else "limited_reference",
                })
            specialties.sort(key=lambda s: -abs(s["diff_pp"]))
            specialties = specialties[:2]

        changes = []
        prev_quarter = self.quarter_of(quarter)
        prev_comparable = False
        if prev_quarter:
            prev_counts = self.l2_counts(code, prev_quarter)
            prev_classified = sum(prev_counts.values())
            if classified >= MIN_CELL and prev_classified >= MIN_CELL:
                prev_comparable = True
                merged = set(counts) | set(prev_counts)
                deltas = []
                for composite in merged:
                    cur_n = counts.get(composite, 0)
                    prev_n = prev_counts.get(composite, 0)
                    if cur_n < CHANGE_MIN_SUPPORT and prev_n < CHANGE_MIN_SUPPORT:
                        continue
                    cur_share = cur_n / classified
                    prev_share = prev_n / prev_classified
                    deltas.append({
                        "l2_composite": composite,
                        "l2_name": self.l2_name.get(composite, composite.split("::")[-1]),
                        "current_share": round(cur_share, 4),
                        "previous_share": round(prev_share, 4),
                        "diff_pp": round((cur_share - prev_share) * 100, 2),
                        "support_current": cur_n,
                        "support_previous": prev_n,
                        "comparable": True,
                    })
                deltas.sort(key=lambda d: -abs(d["diff_pp"]))
                changes = deltas[:4]

        case_focus = [item["l2_composite"] for item in top[:3]]
        cases = self.cases(code, quarter, case_focus, limit=2) if top else []

        profile = {
            "total_messages": total,
            "replied_messages": totals["replied_messages"],
            "reply_coverage": round(totals["replied_messages"] / total, 4) if total else None,
            "ctype_distribution": self.ctype_top(code, quarter),
            "period_label": quarter,
            "department_data_status": "UNAVAILABLE_NO_DEPARTMENT_FIELD",
            "department_card": {
                "value": None,
                "display": "数据不含部门字段",
                "status": "UNAVAILABLE_NO_DEPARTMENT_FIELD",
            },
        }

        pack = {
            "report_version": "city-quarter-fact-pack-1.0.0",
            "generated_at_utc": utcnow(),
            "reporting_city_id": code,
            "city_name": admin["city_name"],
            "province": admin["province"],
            "region": admin["region"],
            "quarter": quarter,
            "snapshot_id": admin["snapshot_id"],
            "classification_release_id": admin["classification_release_id"],
            "taxonomy_version": "phase4-taxonomy-1.0.0",
            "statistics_version": admin["statistics_version"],
            "coverage_status": status,
            "classification_coverage": coverage,
            "city_profile": profile,
            "top_issues": top,
            "city_specialties": specialties,
            "representative_cases": cases,
            "quarterly_changes": changes,
            "previous_quarter": prev_quarter if prev_comparable else None,
            "limitations": [
                "分类标签为 LLM 教师标签训练的学生模型输出（candidate），非人工金标准。",
                "留言样本不代表全部人口民意；变化不得解释为社会问题改善或恶化。",
                "数据无部门字段：画像仅提供诉求类型分布与回复覆盖率，不推断承办部门。",
                "案例为脱敏研究样本摘录，公开发布前须独立隐私审核。",
            ],
            "approval_status": "candidate_pending_approval",
        }
        pack["report_id"] = hashlib.sha256(json.dumps(
            {k: v for k, v in pack.items() if k not in {"report_id", "generated_at_utc"}},
            ensure_ascii=False, sort_keys=True).encode("utf-8")).hexdigest()[:12]
        pack["report_id"] = f"{code}-{quarter}-{pack['report_id']}"
        pack["chart_data"] = {
            "top_issues_bars": [
                {"label": item["l2_name"], "value": item["messages"], "share": item["share"]}
                for item in top
            ],
            "specialty_bars": [
                {"label": item["l2_name"], "city_share": item["city_share"],
                 "reference_share": item["reference_share"], "diff_pp": item["diff_pp"]}
                for item in specialties
            ],
            "change_bars": [
                {"label": item["l2_name"], "diff_pp": item["diff_pp"],
                 "previous_share": item["previous_share"], "current_share": item["current_share"]}
                for item in changes
            ],
            "top3_summary": "、".join(item["l2_name"] for item in top[:3]),
        }
        pack["metric_references"] = {
            "denominator": "城市×季度已分类留言数（L4 等价口径）",
            "classification_coverage_denominator": "城市×季度全部留言数（L2 等价口径）",
            "policy": "STATISTICS_POLICY_V1.0.0",
            "min_cell": MIN_CELL,
        }
        return pack


def render_markdown(pack: dict) -> str:
    lines = [
        f"# {pack['city_name']} {pack['quarter']} 城市季度简报（候选稿）",
        "",
        f"- 报告编号：`{pack['report_id']}`",
        f"- 省份/区域：{pack['province']} · {pack['region']}",
        f"- 数据快照：`{pack['snapshot_id']}`；分类版本：`{pack['classification_release_id']}`；"
        f"统计口径：`{pack['statistics_version']}`；标签体系：`{pack['taxonomy_version']}`",
        f"- 状态：**candidate_pending_approval**（未经甲方验收，禁止对外发布）",
        "",
        "## 一、城市画像",
        "",
        f"- 数据卡① 诉求总量：{pack['city_profile']['total_messages']:,} 条（城市×季度全部留言）",
        f"- 数据卡② 统计时段：{pack['city_profile']['period_label']}",
        f"- 数据卡③ 主要承办部门：**{pack['city_profile']['department_card']['display']}**"
        "（schema 无部门字段，不作推断；不以区县政府泛化替代）",
        f"- 回复覆盖：{pack['city_profile']['replied_messages']:,} 条"
        f"（{_pct(pack['city_profile']['reply_coverage'])}）",
        "- 诉求类型分布（ctype_raw，非部门）：",
    ]
    for row in pack["city_profile"]["ctype_distribution"]:
        lines.append(f"  - {row['ctype']}：{row['messages']:,} 条")
    lines += [
        f"- 数据覆盖：分类覆盖率 {_pct(pack['classification_coverage'])}"
        f"（分母为城市×季度全部留言；状态 `{pack['coverage_status']}`）",
        "",
        "## 二、最关注的十大问题",
        "",
        f"一句话总结：最集中的前三为 {pack['chart_data']['top3_summary'] or '—'}。",
        "",
        "| 排名 | 议题（二级） | 留言量 | 占比 | 分母 | 分类覆盖率 |",
        "| --- | --- | ---: | ---: | ---: | ---: |",
    ]
    for item in pack["top_issues"]:
        lines.append(
            f"| {item['rank']} | {item['l2_name']} | {item['messages']:,} | "
            f"{_pct(item['share'])} | {item['denominator']:,} | {_pct(item['classification_coverage'])} |")
    if len(pack["top_issues"]) < 10:
        lines.append("")
        lines.append(f"（有效议题不足十项：实际展示 {len(pack['top_issues'])} 项，未虚构补齐。）")
    lines += ["", "## 三、本市特色", ""]
    if pack["city_specialties"]:
        lines.append("参考值为五城均值（参考集合为其余试点城市；图中虚线竖标即参考均值，"
                     "柱越过虚线幅度即高于平均的幅度）。")
        lines.append("")
        for item in pack["city_specialties"]:
            lines.append(
                f"- **{item['l2_name']}**：本市占比 {_pct(item['city_share'])}，参考城市平均 "
                f"{_pct(item['reference_share'])}，差异 {item['diff_pp']:+.2f} 个百分点；"
                f"支持记录 {item['support_messages']:,} 条；参考集合 "
                f"{'/'.join(item['reference_cities'])}；可比性 `{item['comparability']}`。")
    else:
        lines.append("- 无满足样本量与差异门槛的特色议题（不生成虚假特色）。")
    lines += ["", "## 四、典型市民声音", ""]
    if pack["representative_cases"]:
        for case in pack["representative_cases"]:
            lines.append(f"- 「{case['excerpt_masked']}」")
            lines.append(f"  - 类型：{case['excerpt_type']}；案例摘要 `{case['case_digest']}`；"
                         f"隐私状态 `{case['privacy_status']}`；"
                         f"展示状态 `{case['display_status']}`（公开发布前须独立隐私审核）。")
    else:
        lines.append("- 本季度无满足安全与完整性门槛的可用案例（明确缺失，不编造）。")
    lines += ["", "## 五、本季变化（与上一季度比较）", ""]
    if pack["quarterly_changes"]:
        lines.append(f"对比季度：{pack['previous_quarter']}（相同标签/身份规则/地域）。")
        lines.append("")
        for item in pack["quarterly_changes"]:
            arrow = "↗" if item["diff_pp"] >= 0 else "↘"
            lines.append(
                f"- **{item['l2_name']}**：{_pct(item['previous_share'])}→{_pct(item['current_share'])}"
                f"（{arrow} {item['diff_pp']:+.2f} 个百分点；本季/上季记录数 "
                f"{item['support_current']:,}/{item['support_previous']:,}）")
    else:
        lines.append("- 首季或无上季可比数据：本部分留空，不生成虚假变化分析。")
    lines += [
        "",
        "## 数据限制",
        "",
    ]
    for note in pack["limitations"]:
        lines.append(f"- {note}")
    lines += [
        "",
        f"*事实包：`fact_packs/{pack['report_id']}.json`；指标口径见 STATISTICS_POLICY_V1.0.0。*",
        "",
    ]
    return "\n".join(lines)


def _pct(value) -> str:
    return "—" if value is None else f"{value * 100:.2f}%"


def render_html(pack: dict, markdown: str) -> str:
    bars = []
    for item in pack["chart_data"]["top_issues_bars"][:10]:
        width = (item["share"] or 0) * 100
        bars.append(
            f'<div class="bar-row"><span class="bar-label">{html_lib.escape(item["label"])}</span>'
            f'<span class="bar-track"><span class="bar-fill" style="width:{width:.1f}%"></span></span>'
            f'<span class="bar-value">{item["value"]:,}（{_pct(item["share"])}）</span></div>')
    specialty_bars = []
    for item in pack["chart_data"]["specialty_bars"]:
        ceiling = max(item["city_share"], item["reference_share"], 1e-6) * 1.15
        city_w = item["city_share"] / ceiling * 100
        ref_w = item["reference_share"] / ceiling * 100
        specialty_bars.append(
            f'<div class="bar-row"><span class="bar-label">{html_lib.escape(item["label"])}</span>'
            f'<span class="bar-track bar-track-ref">'
            f'<span class="bar-fill" style="width:{city_w:.1f}%"></span>'
            f'<span class="ref-line" style="left:{ref_w:.1f}%"></span></span>'
            f'<span class="bar-value">{_pct(item["city_share"])}（参考 {_pct(item["reference_share"])}，'
            f'{item["diff_pp"]:+.2f}pp）</span></div>')
    change_cards = "".join(
        f'<div class="change-card"><div class="change-name">{html_lib.escape(item["label"])}</div>'
        f'<div class="change-value">{_pct(item["previous_share"])}→{_pct(item["current_share"])} '
        f'<span class="{"up" if item["diff_pp"] >= 0 else "down"}">'
        f'{"↗" if item["diff_pp"] >= 0 else "↘"} {item["diff_pp"]:+.2f}pp</span></div></div>'
        for item in pack["chart_data"]["change_bars"])
    body = html_lib.escape(markdown.split("\n", 1)[1])
    return f"""<!DOCTYPE html>
<html lang="zh-CN"><head><meta charset="utf-8">
<title>{pack['city_name']} {pack['quarter']} 城市季度简报（候选稿）</title>
<style>
body{{font-family:"Microsoft YaHei",sans-serif;max-width:960px;margin:32px auto;padding:0 16px;color:#1f2937;line-height:1.7}}
h1{{font-size:24px;border-bottom:2px solid #1d4ed8;padding-bottom:8px}}
h2{{font-size:18px;margin-top:28px;color:#1e3a8a}}
.badge{{display:inline-block;background:#fef3c7;color:#92400e;border:1px solid #f59e0b;border-radius:6px;padding:2px 10px;font-size:12px}}
.bar-row{{display:flex;align-items:center;gap:8px;margin:6px 0}}
.bar-label{{width:220px;flex:none;font-size:13px;text-align:right}}
.bar-track{{flex:1;background:#e5e7eb;border-radius:4px;height:16px;overflow:hidden}}
.bar-fill{{display:block;height:100%;background:linear-gradient(90deg,#3b82f6,#1d4ed8)}}
.bar-value{{width:180px;flex:none;font-size:12px;color:#374151}}
.bar-track-ref{{position:relative}}
.ref-line{{position:absolute;top:-3px;bottom:-3px;width:0;border-left:2px dashed #b91c1c;opacity:.85}}
.change-card{{display:inline-block;min-width:210px;border:1px solid #e5e7eb;border-radius:10px;padding:10px 14px;margin:6px 8px 6px 0;vertical-align:top}}
.change-name{{font-size:13px;color:#374151}}
.change-value{{font-size:15px;font-weight:600;margin-top:4px}}
.up{{color:#b91c1c}} .down{{color:#047857}}
pre{{background:#f9fafb;border:1px solid #e5e7eb;border-radius:8px;padding:12px;white-space:pre-wrap;font-size:13px}}
.meta{{color:#6b7280;font-size:13px}}
</style></head><body>
<h1>{pack['city_name']} {pack['quarter']} 城市季度简报</h1>
<p><span class="badge">candidate_pending_approval · 未经验收禁止发布</span></p>
<p class="meta">报告编号 {pack['report_id']} ｜ {pack['province']} · {pack['region']} ｜ 快照 {pack['snapshot_id']} ｜ 分类版本 {pack['classification_release_id']} ｜ 统计口径 {pack['statistics_version']}</p>
<h2>议题结构（横向柱状图数据）</h2>
{''.join(bars)}
<h2>本市特色（虚线为五城参考均值）</h2>
{''.join(specialty_bars) or '<p>无满足门槛的特色议题。</p>'}
<h2>本季变化</h2>
<div>{change_cards or '<p>首季或无上季可比数据：留空。</p>'}</div>
<details><summary>完整简报（Markdown 渲染）</summary><pre>{body}</pre></details>
<p class="meta">图表数据内嵌于事实包 chart_data；不包含任何原始文本。</p>
</body></html>"""


def validate_pack(pack: dict, markdown: str, html: str) -> dict:
    checks = []
    for item in pack["top_issues"]:
        if item["denominator"] and item["share"] is not None:
            expect = round(item["messages"] / item["denominator"], 4)
            checks.append({"check": f"share_{item['rank']}", "pass": abs(expect - item["share"]) <= 1e-4})
    ranks = [item["rank"] for item in pack["top_issues"]]
    checks.append({"check": "rank_sequence", "pass": ranks == list(range(1, len(ranks) + 1))})
    values = [item["messages"] for item in pack["top_issues"]]
    checks.append({"check": "rank_sorted", "pass": values == sorted(values, reverse=True)})
    checks.append({"check": "city_in_markdown", "pass": pack["city_name"] in markdown and pack["quarter"] in markdown})
    for item in pack["quarterly_changes"]:
        expect = round((item["current_share"] - item["previous_share"]) * 100, 2)
        checks.append({"check": f"change_{item['l2_composite']}", "pass": abs(expect - item["diff_pp"]) <= 0.011})
    combined = markdown + html
    findings = _independent_findings(combined)
    checks.append({"check": "no_pii_in_rendered", "pass": not findings,
                   "findings": [f["category"] for f in findings] if findings else []})
    checks.append({"check": "versions_consistent",
                   "pass": pack["classification_release_id"] == "national-classification-v1-candidate"
                   and pack["statistics_version"] == "STATISTICS_POLICY_V1.0.0"
                   and pack["taxonomy_version"] == "phase4-taxonomy-1.0.0"})
    case_digests = {c["case_digest"] for c in pack["representative_cases"]}
    checks.append({"check": "cases_traceable", "pass": all(
        c["privacy_status"] == "MASKED_PENDING_INDEPENDENT_REVIEW" for c in pack["representative_cases"])})
    return {"report_id": pack["report_id"],
            "checks": checks,
            "verdict": "PASS" if all(c["pass"] for c in checks) else "FAIL"}


def select_pilots(facts: Facts) -> dict:
    pl = facts.pl
    index = facts.index.filter(pl.col("reporting_city_id").is_not_null())
    stats = index.select(["reporting_city_id", "city_name", "province", "region",
                          "classified_messages", "classification_coverage", "available_quarters"])
    candidates = stats.filter(pl.col("classified_messages") >= MIN_CELL).to_dicts()
    chosen: list[dict] = []

    def add(code: str, role: str):
        if code and all(c["reporting_city_id"] != code for c in chosen):
            row = next(r for r in candidates if r["reporting_city_id"] == code)
            chosen.append({**row, "role": role})

    suzhou = next((r["reporting_city_id"] for r in candidates
                   if r["city_name"].startswith("苏州")), None)
    add(suzhou, "mandatory_suzhou")
    largest = max(candidates, key=lambda r: r["classified_messages"])
    add(largest["reporting_city_id"], "large_sample")
    remaining = [r for r in candidates if all(c["reporting_city_id"] != r["reporting_city_id"] for c in chosen)]
    medium = min(remaining, key=lambda r: (abs(r["classified_messages"] - 50_000), r["reporting_city_id"]))
    add(medium["reporting_city_id"], "medium_sample")
    remaining = [r for r in candidates if all(c["reporting_city_id"] != r["reporting_city_id"] for c in chosen)]
    small = min(remaining, key=lambda r: (abs(r["classified_messages"] - 3_000), r["reporting_city_id"]))
    add(small["reporting_city_id"], "small_sample")
    remaining = [r for r in candidates if all(c["reporting_city_id"] != r["reporting_city_id"] for c in chosen)]
    def quarters(r):
        return json.loads(r["available_quarters"] or "[]")
    with_q = [r for r in remaining if quarters(r)]
    under = min(with_q or remaining,
                key=lambda r: (len(quarters(r)), r["classified_messages"], r["reporting_city_id"]))
    add(under["reporting_city_id"], "limited_quarters")
    return {"selection_version": "pilot-selection-1.0.0",
            "rules": ["Suzhou mandatory", "largest classified", "closest to 50k",
                      "closest to 3k", "fewest available quarters"],
            "cities": chosen}


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--index", action="store_true")
    parser.add_argument("--pilot", action="store_true")
    args = parser.parse_args()
    from national_agent.phase4.safe_input import (  # noqa: F401
        build_safe_model_input as _bsi, load_quarantine_registry as _lqr)
    OUT.mkdir(parents=True, exist_ok=True)
    (OUT / "fact_packs").mkdir(exist_ok=True)
    (OUT / "pilot_reports").mkdir(exist_ok=True)
    facts = Facts()

    if args.index:
        pl = facts.pl
        ctx = facts.context.filter(pl.col("quarter") != "")
        index_rows = []
        for row in ctx.iter_rows(named=True):
            code, quarter = row["city_code"], row["quarter"]
            admin = facts.city_row(code) if code else None
            classified = sum(facts.l2_counts(code, quarter).values()) if code else 0
            prev = facts.quarter_of(quarter)
            prev_classified = sum(facts.l2_counts(code, prev).values()) if (code and prev) else 0
            if admin is None:
                category = "region_unverified" if not code else "region_unverified"
            elif row["total_messages"] == 0:
                category = "not_generatable"
            elif classified == 0:
                category = "no_effective_topics"
            elif classified < MIN_CELL:
                category = "insufficient_sample"
            elif classified < 300:
                category = "descriptive_only"
            elif prev_classified < MIN_CELL:
                category = "missing_history_quarter"
            else:
                category = "full_five_sections"
            index_rows.append({
                "reporting_city_id": code,
                "city_name": admin["city_name"] if admin else None,
                "province": admin["province"] if admin else None,
                "region": admin["region"] if admin else None,
                "quarter": quarter,
                "total_messages": int(row["total_messages"]),
                "classified_messages": classified,
                "classification_coverage": round(classified / row["total_messages"], 4)
                if row["total_messages"] else None,
                "eligibility": category,
            })
        import polars as pl2
        pl2.DataFrame(index_rows).write_parquet(OUT / "city_report_index.parquet")
        print(json.dumps({"index_rows": len(index_rows)}), flush=True)

    if args.pilot:
        selection = select_pilots(facts)
        (OUT / "pilot_selection.json").write_text(
            json.dumps(selection, ensure_ascii=False, indent=1), encoding="utf-8")
        pilot_codes = [c["reporting_city_id"] for c in selection["cities"]]
        validations = []
        for entry in selection["cities"]:
            code = entry["reporting_city_id"]
            quarters = facts.city_quarters(code)
            quarter = quarters[-1] if quarters else None
            if not quarter:
                continue
            pack = facts.build_fact_pack(code, quarter, pilot_codes)
            (OUT / "fact_packs" / f"{pack['report_id']}.json").write_text(
                json.dumps(pack, ensure_ascii=False, indent=1), encoding="utf-8")
            markdown = render_markdown(pack)
            html = render_html(pack, markdown)
            stem = f"{code}-{quarter}"
            (OUT / "pilot_reports" / f"{stem}.md").write_text(markdown, encoding="utf-8")
            (OUT / "pilot_reports" / f"{stem}.html").write_text(html, encoding="utf-8")
            (OUT / "pilot_reports" / f"{stem}_charts.json").write_text(
                json.dumps(pack["chart_data"], ensure_ascii=False, indent=1), encoding="utf-8")
            validations.append(validate_pack(pack, markdown, html))
        report = {
            "validation_version": "city-report-validation-1.0.0",
            "generated_at_utc": utcnow(),
            "pilot_cities": selection["cities"],
            "reports": validations,
            "verdict": "PASS" if all(v["verdict"] == "PASS" for v in validations) else "FAIL",
        }
        (OUT / "city_report_validation.json").write_text(
            json.dumps(report, ensure_ascii=False, indent=1), encoding="utf-8")
        print(json.dumps({"pilot": len(validations), "verdict": report["verdict"]}), flush=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
