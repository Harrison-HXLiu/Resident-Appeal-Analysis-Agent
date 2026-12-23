#!/usr/bin/env python3
"""Build Phase 9 offline pre-generated report artifacts (PDF, DOCX, XLSX) from one factpack.

Deterministic: every artifact derives from render_report(factpack, period) and the same factpack hash.
Writes per-period ARTIFACT_MANIFEST.json (compatible with phase9_api export serving) and BUILD_SUMMARY.json.
Never calls LLM APIs or external network.
"""
from __future__ import annotations

import argparse
import hashlib
import json
import math
import subprocess
import sys
import zipfile
from pathlib import Path

SCRIPT = Path(__file__).resolve()
PROJECT_ROOT = SCRIPT.parents[1]
sys.path.insert(0, str(PROJECT_ROOT / "src"))


def sha256_bytes(b: bytes) -> str:
    return hashlib.sha256(b).hexdigest()


def sha256_file(p: Path) -> str:
    h = hashlib.sha256()
    with p.open("rb") as f:
        for chunk in iter(lambda: f.read(1024 * 1024), b""):
            h.update(chunk)
    return h.hexdigest()


def fmt_val(v, unit: str = "") -> str:
    if v is None:
        return "—"
    if isinstance(v, bool):
        return "是" if v else "否"
    if isinstance(v, (int, float)):
        if isinstance(v, float) and (math.isnan(v) or math.isinf(v)):
            return "—"
        if abs(v - round(v)) < 1e-9:
            return f"{int(round(v)):,}{unit}"
        return f"{v:,.2f}{unit}"
    return str(v)


def _set_font(run, east_asia: str, size_pt: float | None = None, bold: bool | None = None, color=None):
    from docx.shared import Pt
    from docx.oxml.ns import qn

    run.font.name = east_asia
    run._element.get_or_add_rPr().rFonts.set(qn("w:eastAsia"), east_asia)
    if size_pt is not None:
        run.font.size = Pt(size_pt)
    if bold is not None:
        run.font.bold = bold
    if color is not None:
        run.font.color.rgb = color


def build_docx(report: dict, png_files: list[str], out_path: Path) -> None:
    from docx import Document
    from docx.enum.text import WD_ALIGN_PARAGRAPH
    from docx.oxml import OxmlElement
    from docx.oxml.ns import qn
    from docx.shared import Cm, Mm, Pt, RGBColor

    doc = Document()
    sec = doc.sections[0]
    sec.page_width, sec.page_height = Mm(210), Mm(297)
    sec.left_margin = sec.right_margin = Mm(16)
    sec.top_margin = sec.bottom_margin = Mm(18)

    normal = doc.styles["Normal"]
    normal.font.name = "宋体"
    normal.font.size = Pt(11)
    normal._element.get_or_add_rPr().rFonts.set(qn("w:eastAsia"), "宋体")

    def add_p(text: str, size: float = 11.0, bold: bool = False, align=None, space_after: float = 6.0, first_indent: bool = False, color=None, font: str = "宋体"):
        p = doc.add_paragraph()
        if align is not None:
            p.alignment = align
        p.paragraph_format.space_after = Pt(space_after)
        p.paragraph_format.line_spacing = 1.35
        if first_indent:
            p.paragraph_format.first_line_indent = Pt(size * 2)
        r = p.add_run(text)
        _set_font(r, font, size, bold, color)
        return p

    add_p(str(report.get("title") or "全国居民政策诉求研究报告"), size=19, bold=True, align=WD_ALIGN_PARAGRAPH.CENTER, space_after=10, font="微软雅黑")
    add_p(
        f"全国居民政策分析｜统计时段：{report.get('period_label', '')}｜数据发布包：{report.get('release_id', '')}｜"
        f"标签版本：{report.get('taxonomy_version', '')}｜事实包哈希前16位：{str(report.get('factpack_sha256', ''))[:16]}",
        size=9, space_after=10, color=RGBColor(0x55, 0x55, 0x55),
    )

    chart_idx = 0
    for block in report.get("blocks") or []:
        bt = block.get("type")
        if bt == "h1":
            # Title already rendered at top (consistent with HTML/PDF template)
            continue
        if bt == "h2":
            add_p(str(block.get("text") or ""), size=14, bold=True, space_after=6, font="微软雅黑")
        elif bt == "h3":
            add_p(str(block.get("text") or ""), size=12, bold=True, space_after=4, font="微软雅黑")
        elif bt == "p":
            add_p(str(block.get("text") or ""), size=11, space_after=6, first_indent=True)
        elif bt == "note":
            add_p(str(block.get("text") or ""), size=9, space_after=6, color=RGBColor(0x44, 0x44, 0x44))
        elif bt == "meta":
            items = block.get("items") or []
            if items:
                tbl = doc.add_table(rows=len(items), cols=2)
                tbl.style = "Table Grid"
                for i, it in enumerate(items):
                    tbl.cell(i, 0).text = str(it.get("label") or "")
                    tbl.cell(i, 1).text = fmt_val(it.get("value"))
                doc.add_paragraph()
        elif bt == "table":
            title = block.get("title")
            if title:
                add_p(str(title), size=11, bold=True, space_after=4, font="微软雅黑")
            cols = block.get("columns") or []
            rows = block.get("rows") or []
            if cols:
                tbl = doc.add_table(rows=1 + len(rows), cols=len(cols))
                tbl.style = "Table Grid"
                for j, c in enumerate(cols):
                    cell = tbl.cell(0, j)
                    cell.text = str(c.get("label") or c.get("key") or "")
                    tcPr = cell._tc.get_or_add_tcPr()
                    shd = OxmlElement("w:shd")
                    shd.set(qn("w:fill"), "DCE6F1")
                    tcPr.append(shd)
                    for para in cell.paragraphs:
                        for r in para.runs:
                            _set_font(r, "微软雅黑", 9, True)
                for i, row in enumerate(rows, 1):
                    for j, c in enumerate(cols):
                        cell = tbl.cell(i, j)
                        cell.text = fmt_val(row.get(c.get("key")))
                        for para in cell.paragraphs:
                            for r in para.runs:
                                _set_font(r, "宋体", 8.5, False)
            if block.get("note"):
                add_p(str(block["note"]), size=8.5, space_after=6, color=RGBColor(0x55, 0x55, 0x55))
        elif bt == "chart":
            chart = block.get("chart") or {}
            if chart_idx >= len(png_files):
                raise RuntimeError(f"chart PNG missing at index {chart_idx}")
            p_img = doc.add_paragraph()
            p_img.alignment = WD_ALIGN_PARAGRAPH.CENTER
            p_img.add_run().add_picture(png_files[chart_idx], width=Cm(16.8))
            cap = str(chart.get("title") or f"图{chart_idx + 1}")
            add_p(cap, size=10, bold=True, align=WD_ALIGN_PARAGRAPH.CENTER, space_after=2, font="微软雅黑")
            if chart.get("note"):
                add_p("注：" + str(chart["note"]), size=8.5, space_after=8, color=RGBColor(0x55, 0x55, 0x55))
            chart_idx += 1

    if chart_idx != len(png_files):
        raise RuntimeError(f"used {chart_idx} chart images but generated {len(png_files)}")
    props = doc.core_properties
    props.title = str(report.get("title") or "")
    props.subject = "全国居民政策诉求确定性统计研究报告"
    props.comments = f"factpack_sha256={report.get('factpack_sha256')}; paid_api_used=False"
    doc.save(str(out_path))


def _flatten_rows(rows: list, preferred_keys: list[str] | None = None) -> tuple[list[str], list[dict]]:
    clean: list[dict] = []
    keys: list[str] = []
    seen: set[str] = set()
    for r in rows or []:
        if isinstance(r, dict):
            clean.append(r)
            for k in r.keys():
                if k not in seen:
                    seen.add(k)
                    keys.append(k)
        else:
            clean.append({"value": r})
            if "value" not in seen:
                seen.add("value")
                keys.append("value")
    if preferred_keys:
        ordered = [k for k in preferred_keys if k in keys] + [k for k in keys if k not in preferred_keys]
        keys = ordered
    return keys, clean


def build_xlsx(factpack: dict, report: dict, period: str, out_path: Path) -> dict[str, int]:
    import xlsxwriter

    from national_agent.phase42.report_v9.factpack_builder import trend_for_period

    wb = xlsxwriter.Workbook(str(out_path))
    fmt_hdr = wb.add_format({"bold": True, "bg_color": "#1F4E79", "font_color": "#FFFFFF", "text_wrap": True, "valign": "top", "border": 1})
    fmt_txt = wb.add_format({"text_wrap": True, "valign": "top", "border": 1})
    fmt_num = wb.add_format({"num_format": "0.0000", "valign": "top", "border": 1})
    fmt_int = wb.add_format({"num_format": "#,##0", "valign": "top", "border": 1})

    sheet_stats: dict[str, int] = {}

    def add_sheet(name: str, rows: list[dict], cols: list[str] | None = None, preferred: list[str] | None = None):
        ws = wb.add_worksheet(name[:31])
        if cols is None:
            cols, rows = _flatten_rows(rows, preferred)
        else:
            rows = [dict(r) for r in rows]
        for j, c in enumerate(cols):
            ws.write(0, j, str(c), fmt_hdr)
            width = min(50, max(12, len(str(c)) * 1.7 + 4))
            ws.set_column(j, j, width)
        for i, row in enumerate(rows, 1):
            for j, c in enumerate(cols):
                v = row.get(c)
                if isinstance(v, (int, float)) and not isinstance(v, bool) and math.isfinite(float(v)):
                    ws.write_number(i, j, float(v), fmt_int if float(v).is_integer() and abs(v) >= 1000 else fmt_num)
                elif isinstance(v, (dict, list)):
                    ws.write_string(i, j, json.dumps(v, ensure_ascii=False), fmt_txt)
                elif v is None:
                    ws.write_string(i, j, "—", fmt_txt)
                else:
                    ws.write_string(i, j, str(v), fmt_txt)
        ws.freeze_panes(1, 0)
        if cols and rows:
            ws.autofilter(0, 0, len(rows), len(cols) - 1)
        sheet_stats[name[:31]] = len(rows)

    bp = factpack["by_period"][period]
    ov = bp["overview"]
    six = bp["six_dim_structure"]
    trend_obj = trend_for_period(factpack, period, include_l2_matrix=True, include_internal_shifts=True)

    # 1. Report blocks index
    block_rows = []
    for idx, b in enumerate(report.get("blocks") or []):
        bt = b.get("type")
        if bt in ("h1", "h2", "h3", "p", "note"):
            txt = b.get("text", "")
            meta = f"len={len(str(txt))}"
            bt_extra = ""
        elif bt == "chart":
            ch = b.get("chart") or {}
            txt = ch.get("title", "")
            meta = f"kind={ch.get('kind')}, series={len(ch.get('series') or [])}"
            bt_extra = str(ch.get("note") or "")
        elif bt == "table":
            txt = b.get("title") or "（无标题表）"
            meta = f"rows={len(b.get('rows') or [])}, cols={len(b.get('columns') or [])}"
            bt_extra = str(b.get("note") or "")
        else:
            txt = json.dumps(b.get("items") or [], ensure_ascii=False)[:200]
            meta = ""
            bt_extra = ""
        block_rows.append({"block_index": idx, "type": bt, "content_or_title": txt, "meta": meta, "note": bt_extra})
    add_sheet("报告正文块", block_rows)

    # 2. All L1
    add_sheet("全部18个一级领域", ov.get("all_l1") or [], preferred=["rank", "l1_id", "l1_name", "count", "share_pct"])

    # 3. Top10 L1 and their top3 L2
    top10_rows = []
    for l1 in ov.get("top10_l1") or []:
        for l2 in l1.get("top3_l2") or []:
            top10_rows.append({
                "l1_rank": l1.get("rank"), "l1_id": l1.get("l1_id"), "l1_name": l1.get("l1_name"),
                "l1_count": l1.get("count"), "l1_share_pct": l1.get("share_pct"),
                "l2_rank_in_l1": l2.get("rank"), "l2_id": l2.get("l2_id"), "l2_name": l2.get("l2_name"),
                "l2_count": l2.get("count"), "l2_share_in_l1_pct": l2.get("share_in_l1_pct"),
                "l2_share_overall_pct": l2.get("share_overall_pct"),
                "denominator_note": "l1_share_pct分母为本期全国有效分类留言；l2_share_in_l1_pct分母为该一级领域本期有效分类留言（一级领域内占比）",
            })
    add_sheet("十大领域Top3二级", top10_rows)

    # 4. Top3 L2 yearly change
    top3_overall = bp.get("top_l2_overall") or ov.get("top_l2_overall") or []
    top3_ids = [t.get("l2_id") for t in top3_overall if isinstance(t, dict) and t.get("l2_id")][:3]
    yt = bp.get("yearly_trends") or {}
    years = list(yt.get("years") or trend_obj.get("years") or [])
    top3_rows = []
    l2_year_matrix = trend_obj.get("l2_year_matrix") or []
    by_l2 = {r["l2_id"]: r for r in l2_year_matrix}
    for tid in top3_ids:
        item = by_l2.get(tid)
        if not item:
            continue
        for y in years:
            yd = (item.get("by_year") or {}).get(str(y)) or {}
            top3_rows.append({
                "l2_id": item["l2_id"], "l2_name": item["l2_name"], "l1_name": item["l1_name"],
                "year": str(y), "count": yd.get("count"), "share_pct": yd.get("share_pct"),
                "year_denominator_classified": (yt.get("denominator_by_year_dict") or (trend_obj.get("denominator_by_year_dict") or {})).get(str(y)),
            })
    add_sheet("Top3重点L2逐年变化", top3_rows, preferred=["l2_id", "l2_name", "l1_name", "year", "count", "share_pct", "year_denominator_classified"])

    # 5. All 158 L2 yearly matrix
    all_l2_rows = []
    denom_dict = trend_obj.get("denominator_by_year_dict") or yt.get("denominator_by_year_dict") or {}
    for item in l2_year_matrix:
        for y in years:
            yd = (item.get("by_year") or {}).get(str(y)) or {}
            all_l2_rows.append({
                "l2_id": item["l2_id"], "l2_name": item["l2_name"], "l1_id": item["l1_id"], "l1_name": item["l1_name"],
                "year": str(y), "count": yd.get("count"), "share_pct": yd.get("share_pct"),
                "year_denominator_classified": denom_dict.get(str(y)),
            })
    add_sheet("全量158个L2年度聚合", all_l2_rows, preferred=["l2_id", "l2_name", "l1_id", "l1_name", "year", "count", "share_pct", "year_denominator_classified"])

    # 6. Six-dim group summary + definitions + top L2
    grp_rows, l1_mat_rows, top_l2_rows, dim_meta_rows = [], [], [], []
    for d in six.get("dimensions") or []:
        l1_ids = d.get("l1_ids") or []
        l1_names = d.get("l1_names") or []
        dim_meta_rows.append({
            "dimension_key": d.get("key"), "dimension_label": d.get("label"),
            "definition": d.get("definition"), "formula": d.get("formula"),
            "classification_text": d.get("classification_text"),
            "cutpoints_json": json.dumps(d.get("cutpoints"), ensure_ascii=False),
            "sample_cities": d.get("sample_cities"), "missing_cities": d.get("missing_cities"),
            "missing_share_of_cities_pct": d.get("missing_share_of_cities_pct"),
            "year_distribution_json": json.dumps(d.get("year_distribution"), ensure_ascii=False),
        })
        for g in d.get("groups") or []:
            grp_rows.append({
                "dimension_key": d.get("key"), "dimension_label": d.get("label"), "group": g.get("group"),
                "cities": g.get("cities"), "topic_ok_rows": g.get("topic_ok_rows"),
                "share_of_all_classified_pct": g.get("share_of_all_classified_pct"),
            })
            pooled = g.get("l1_shares_pooled_pct") or []
            ceq = g.get("l1_shares_city_equal_pct") or []
            for i, lid in enumerate(l1_ids):
                l1_mat_rows.append({
                    "dimension_label": d.get("label"), "group": g.get("group"), "l1_id": lid,
                    "l1_name": l1_names[i] if i < len(l1_names) else lid,
                    "pooled_share_pct": pooled[i] if i < len(pooled) else None,
                    "city_equal_share_pct": ceq[i] if i < len(ceq) else None,
                })
            for t in (g.get("top_l2") or [])[:5]:
                top_l2_rows.append({"dimension_label": d.get("label"), "group": g.get("group"), **t})
    add_sheet("六维分组汇总", grp_rows)
    add_sheet("六维口径与切点", dim_meta_rows)
    add_sheet("六维L1占比明细", l1_mat_rows)
    add_sheet("六维组内头部L2", top_l2_rows)

    # 7. Resource comparison
    rc = six.get("resource_comparison") or {}
    add_sheet("资源型领域差异", rc.get("l1_difference_table") or [])
    res_side_rows = []
    for side_key, side in (("resource_group", rc.get("resource_group") or {}), ("non_resource_group", rc.get("non_resource_group") or {})):
        for it in (side.get("top_l1") or []):
            res_side_rows.append({"side": side_key, "side_label": side.get("label"), "cities": side.get("cities"), "kind": "top_l1", **it})
        for it in (side.get("focus_l2") or []):
            res_side_rows.append({"side": side_key, "side_label": side.get("label"), "cities": side.get("cities"), "kind": "focus_l2", **it})
    add_sheet("资源型头部事项", res_side_rows)

    # 8. Semantic phrases (allowlist + length + display filter enforced, never verbatim resident sentences)
    allowed_set = set(factpack.get("allowed_public_phrases") or [])
    sem_rows = []
    seen_sem = set()
    for l2id in sorted(factpack.get("semantic_by_l2", {}).keys()):
        info = factpack["semantic_by_l2"][l2id]
        if not isinstance(info, dict) or not info.get("covered"):
            continue
        cand: list[tuple[str, str, float | None]] = []
        for p in info.get("display_phrases") or []:
            cand.append((str(p), "", None))
        for ci in info.get("concrete_issues") or []:
            ph = str(ci.get("phrase") or "")
            if not ph or (allowed_set and ph not in allowed_set) or len(ph) > 16:
                continue
            kps = [str(k) for k in (ci.get("keyphrases") or []) if (not allowed_set or str(k) in allowed_set)][:3]
            share = ci.get("support_in_l2_sample_share")
            share_pct = round(float(share) * 100.0, 2) if isinstance(share, (int, float)) else None
            cand.append((ph, "、".join(kps), share_pct))
        for ph, kps, share_pct in cand:
            if len(ph) > 16 or (allowed_set and ph not in allowed_set and share_pct is not None):
                continue
            if (l2id, ph) in seen_sem:
                continue
            seen_sem.add((l2id, ph))
            sem_rows.append({
                "l1_id": info.get("l1_id"), "l1_name": info.get("l1_name"), "l2_id": l2id, "l2_name": info.get("l2_name"),
                "phrase": ph, "related_keyphrases": kps,
                "support_in_l2_sample_share_pct": share_pct,
                "sample_n": info.get("sample_n"), "sample_top_platform_share_pct": info.get("sample_top_platform_share_pct"),
                "low_silhouette_flag": info.get("low_silhouette_flag"),
                "caliber_note": "分层抽样样本内含该短语表述的留言比例（非全国发生率，不外推全量留言）；短语来自真实脱敏留言聚类抽取，非居民原句，不构成三级标签",
            })
    add_sheet("语义短语证据_非原句", sem_rows)

    # 9. Charts tidy data
    chart_rows = []
    for idx, b in enumerate(report.get("blocks") or []):
        if b.get("type") != "chart":
            continue
        ch = b.get("chart") or {}
        labels = ch.get("labels") or []
        for s in ch.get("series") or []:
            vals = s.get("values") or []
            for i, lab in enumerate(labels):
                chart_rows.append({
                    "block_index": idx, "chart_id": ch.get("id"), "chart_title": ch.get("title"), "chart_kind": ch.get("kind"),
                    "unit": ch.get("unit"), "category_label": lab, "series_name": s.get("name"),
                    "value": vals[i] if i < len(vals) else None, "note": ch.get("note"),
                })
    add_sheet("报告图表数值明细", chart_rows)

    # 10. Notes & methodology
    notes_rows = [
        {"item": "schema", "value": factpack.get("schema")},
        {"item": "factpack_sha256", "value": factpack.get("factpack_sha256")},
        {"item": "release_id", "value": factpack.get("release_id")},
        {"item": "taxonomy_version", "value": factpack.get("taxonomy_version")},
        {"item": "city_master_version", "value": factpack.get("city_master_version")},
        {"item": "city_master_sha256", "value": factpack.get("city_master_sha256")},
        {"item": "report_id", "value": report.get("report_id")},
        {"item": "han_char_count", "value": report.get("han_char_count")},
        {"item": "paid_api_used", "value": False},
        {"item": "denominator_rule", "value": six.get("denominator_rule")},
        {"item": "weighting_note", "value": six.get("weighting_note")},
        {"item": "period_selection_rule", "value": factpack.get("period_selection_rule")},
        {"item": "denominator_reconciliation", "value": json.dumps(factpack.get("denominator_reconciliation"), ensure_ascii=False)[:4000]},
        {"item": "response_completeness", "value": json.dumps(bp.get("response_completeness"), ensure_ascii=False)[:3000]},
        {"item": "coverage_warnings", "value": "\n".join(str(x) for x in (factpack.get("coverage_warnings") or []))},
        {"item": "cross_period_warnings", "value": "\n".join(str(x) for x in (factpack.get("cross_period_warnings") or []))},
        {"item": "period_coverage_warnings", "value": "\n".join(str(x) for x in (yt.get("coverage_warnings") or []))},
        {"item": "semantic_display_filter", "value": json.dumps(factpack.get("semantic_display_filter"), ensure_ascii=False)[:3000]},
    ]
    add_sheet("口径与说明", notes_rows)

    # 11. Identity vs statistics-eligible vs UNKNOWN reconciliation sheet (Chinese labels & explicit denominators)
    nc = factpack.get("national_context") or {}
    ident_rows_nc = int(nc.get("identity_rows") or nc.get("current_identity_rows") or 0)
    cur_elig_nc = int(nc.get("current_identity_rows") or 0)
    dup_rows_nc = int(nc.get("duplicate_ingestion_rows") or 0)
    unk_geo_nc = int(nc.get("unknown_geography_rows") or 0)
    nat_tok_nc = int(nc.get("topic_ok_rows") or 0)
    non_tok_nc = int(nc.get("non_topic_ok_eligible_rows") if nc.get("non_topic_ok_eligible_rows") is not None else max(0, cur_elig_nc - nat_tok_nc))
    recon_sheet_rows = [
        {"指标项": "全部当前身份记录数（含重复入库行）", "数值": ident_rows_nc, "单位": "条", "口径与分母说明": "实体身份背景总量，含重复入库行；不作议题占比分母"},
        {"指标项": "重复入库排除记录数", "数值": dup_rows_nc, "单位": "条", "口径与分母说明": "从全部当前身份记录中剔除的重复入库行；占全部当前身份记录的比例见下一行"},
        {"指标项": "重复入库占全部当前身份记录比例", "数值": float(nc.get("duplicate_share_of_identity_pct") or 0.0), "单位": "%", "口径与分母说明": "分母为全部当前身份记录数（含重复入库行）"},
        {"指标项": "统计可用记录数（符合统计纳入规则）", "数值": cur_elig_nc, "单位": "条", "口径与分母说明": "全部当前身份记录剔除重复入库后的统计基数，不是议题占比分母"},
        {"指标项": "统计可用记录占全部当前身份记录比例", "数值": float(nc.get("stats_eligible_share_of_identity_pct") or 0.0), "单位": "%", "口径与分母说明": "分母为全部当前身份记录数"},
        {"指标项": "统计可用记录中的有效分类留言数", "数值": nat_tok_nc, "单位": "条", "口径与分母说明": "全量正式分类有效记录（含未知地域归属和无有效季度归属记录）；占统计可用记录的比例见下一行"},
        {"指标项": "有效分类留言占统计可用记录比例", "数值": float(nc.get("topic_ok_share_of_current_eligible_pct") or 0.0), "单位": "%", "口径与分母说明": "分母为统计可用记录数"},
        {"指标项": "主题分类未知记录数", "数值": non_tok_nc, "单位": "条", "口径与分母说明": "统计可用但未形成有效主题分类的记录，单列保留、不摊入任一领域；占统计可用记录的比例见下一行"},
        {"指标项": "主题分类未知记录占统计可用比例", "数值": float(nc.get("non_topic_ok_share_of_current_eligible_pct") or 0.0), "单位": "%", "口径与分母说明": "分母为统计可用记录数"},
        {"指标项": "地域归属未知的统计可用记录数", "数值": unk_geo_nc, "单位": "条", "口径与分母说明": "地域归属为未知的统计可用记录，保留于全国口径但不摊入任何已知城市；占统计可用记录的比例见下一行"},
        {"指标项": "地域未知记录占统计可用比例", "数值": float(nc.get("unknown_geo_share_of_current_eligible_pct") or 0.0), "单位": "%", "口径与分母说明": "分母为统计可用记录数"},
        {"指标项": "本期全国议题统计分母（城市-季度索引有效分类留言）", "数值": int(ov.get("total_classified") or 0), "单位": "条", "口径与分母说明": "本报告全国概览、趋势与一级领域占比使用的本期分母"},
    ]
    add_sheet("身份与分母勾稽", recon_sheet_rows, cols=["指标项", "数值", "单位", "口径与分母说明"])

    wb.close()
    return sheet_stats


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--factpack", type=Path, required=True)
    ap.add_argument("--out-dir", type=Path, required=True)
    ap.add_argument("--periods", default="", help="comma-separated period list; default = all factpack available_periods")
    ap.add_argument("--node-bin", default="node")
    ap.add_argument("--chrome-exe", default="")
    args = ap.parse_args()

    from national_agent.phase42.report_v9.exporters import render_html, render_markdown
    from national_agent.phase42.report_v9.factpack_builder import factpack_sha256
    from national_agent.phase42.report_v9.renderer import render_report
    from national_agent.phase42.report_v9.validate import validate_report

    factpack = json.loads(args.factpack.read_text(encoding="utf-8"))
    fp_sha = factpack_sha256(factpack)
    periods = [p.strip() for p in args.periods.split(",") if p.strip()] or list(factpack.get("available_periods") or [])
    if not periods:
        periods = [factpack["default_period"]]

    out_root = args.out_dir.resolve()
    out_root.mkdir(parents=True, exist_ok=True)

    reports: dict[str, dict] = {}
    jobs = []
    for p in periods:
        rep = render_report(factpack, p)
        val = validate_report(rep, factpack)
        if val.get("status") != "PASS":
            raise RuntimeError(f"report validation failed for {p}: {json.dumps(val, ensure_ascii=False)[:800]}")
        reports[p] = rep
        per_dir = out_root / p
        per_dir.mkdir(parents=True, exist_ok=True)
        (per_dir / f"national_report_{p}.json").write_text(json.dumps(rep, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
        (per_dir / f"national_report_{p}.md").write_text(render_markdown(rep), encoding="utf-8")
        html_str = render_html(rep)
        (per_dir / f"national_report_{p}.html").write_text(html_str, encoding="utf-8")
        n_charts = sum(1 for b in (rep.get("blocks") or []) if b.get("type") == "chart")
        jobs.append({
            "period": p,
            "html_path": str(per_dir / f"national_report_{p}.html"),
            "pdf_path": str(per_dir / f"national_report_{p}.pdf"),
            "png_dir": str(per_dir / "chart_pngs"),
            "expected_chart_count": n_charts,
        })

    jobs_json = out_root / "_node_jobs.json"
    result_json = out_root / "_node_results.json"
    jobs_json.write_text(json.dumps(jobs, ensure_ascii=False, indent=2), encoding="utf-8")
    node_script = SCRIPT.parents[2] / "frontend" / "tools" / "phase9_export_artifacts.mjs"
    import os
    env = dict(os.environ)
    if args.chrome_exe:
        env["CHROME_EXE"] = args.chrome_exe
    proc = subprocess.run(
        [args.node_bin, str(node_script), "--jobs", str(jobs_json), "--result", str(result_json)],
        cwd=str(SCRIPT.parents[2] / "frontend"), env=env,
        capture_output=True, text=True, encoding="utf-8", errors="replace", timeout=900,
    )
    if proc.returncode != 0:
        raise RuntimeError(f"node PDF/PNG renderer failed rc={proc.returncode}: {proc.stderr[-1500:]} {proc.stdout[-500:]}")

    node_res = json.loads(result_json.read_text(encoding="utf-8"))
    res_by_p = {r["period"]: r for r in node_res["results"]}

    import fitz  # PulseWeave PyMuPDF available for QA check

    summary_periods = {}
    root_manifest_periods = {}
    for p in periods:
        per_dir = out_root / p
        rep = reports[p]
        nres = res_by_p[p]
        pdf_path = Path(nres["pdf_path"])
        docx_path = per_dir / f"national_report_{p}.docx"
        xlsx_path = per_dir / f"national_report_{p}.xlsx"

        build_docx(rep, nres["png_files"], docx_path)
        sheet_counts = build_xlsx(factpack, rep, p, xlsx_path)

        # Binary integrity QA
        doc = fitz.open(str(pdf_path))
        page_count = len(doc)
        pdf_text = "".join(doc[i].get_text("text") for i in range(min(page_count, 5)))
        full_pdf_text = "".join(pg.get_text("text") for pg in doc)
        doc.close()
        pdf_ok = page_count >= 2 and len(pdf_text) > 300 and "NaN" not in full_pdf_text and "undefined" not in full_pdf_text
        with zipfile.ZipFile(docx_path) as zf:
            assert zf.testzip() is None and "word/document.xml" in zf.namelist()
            doc_xml = zf.read("word/document.xml").decode("utf-8")
            assert "NaN" not in doc_xml and str(rep.get("title"))[:10] in doc_xml
        with zipfile.ZipFile(xlsx_path) as zf:
            assert zf.testzip() is None and "xl/workbook.xml" in zf.namelist()
        if not pdf_ok:
            raise RuntimeError(f"PDF text QA failed for {p}: pages={page_count} text_head={pdf_text[:120]!r}")

        files_section = {}
        for key, path_obj in (
            ("pdf", pdf_path), ("docx", docx_path), ("xlsx", xlsx_path),
            ("json", per_dir / f"national_report_{p}.json"),
            ("markdown", per_dir / f"national_report_{p}.md"),
            ("html", per_dir / f"national_report_{p}.html"),
        ):
            files_section[key] = {
                "path": path_obj.name, "sha256": sha256_file(path_obj), "bytes": path_obj.stat().st_size,
                "factpack_sha256": fp_sha,
            }
        per_manifest = {
            "schema": "rads-phase9-report-artifacts-manifest-v1",
            "period": p, "report_id": rep["report_id"], "template_version": rep.get("template_version"),
            "factpack_sha256": fp_sha, "city_master_version": rep.get("city_master_version"),
            "validation_status": "PASS", "pdf_pages": page_count,
            "xlsx_sheet_row_counts": sheet_counts,
            "files": files_section,
        }
        (per_dir / "ARTIFACT_MANIFEST.json").write_text(json.dumps(per_manifest, ensure_ascii=False, indent=2), encoding="utf-8")
        root_manifest_periods[p] = per_manifest
        summary_periods[p] = {
            "report_id": rep["report_id"], "han_char_count": rep["han_char_count"], "non_space_char_count": rep.get("non_space_char_count"),
            "validation_status": "PASS", "pdf_pages": page_count, "pdf_bytes": files_section["pdf"]["bytes"],
            "docx_bytes": files_section["docx"]["bytes"], "xlsx_bytes": files_section["xlsx"]["bytes"],
            "chart_png_count": nres["png_count"], "xlsx_sheets": len(sheet_counts),
        }

    (out_root / "ARTIFACT_MANIFEST.json").write_text(json.dumps({
        "schema": "rads-phase9-report-artifacts-root-manifest-v1",
        "factpack_sha256": fp_sha, "periods": root_manifest_periods,
    }, ensure_ascii=False, indent=2), encoding="utf-8")
    (out_root / "BUILD_SUMMARY.json").write_text(json.dumps({
        "factpack_sha256": fp_sha, "all_pass": True, "periods_built": len(periods),
        "generator": "build_phase9_report_exports.py + Chrome page.pdf + python-docx + xlsxwriter",
        "llm_called": False, "periods": summary_periods,
    }, ensure_ascii=False, indent=2), encoding="utf-8")
    print(json.dumps({"all_pass": True, "periods_built": len(periods), "factpack_sha256": fp_sha, "sample": summary_periods.get(periods[0])}, ensure_ascii=False, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
