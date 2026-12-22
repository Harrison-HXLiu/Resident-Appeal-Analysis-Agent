"""Deterministic report validator for Phase 9.0 national reports (pure stdlib)."""
from __future__ import annotations

import hashlib
import json
import math
import re
from typing import Any

FORBIDDEN_IN_PUBLIC_TEXT = [
    "SFT dev", "AI trial", "research_candidate", "PENDING_MANUAL", "受控内部访问",
    "研究候选系统", "技术标识", "Phase 8", "v3_r17", "v3_r16", "SAME_SOURCE",
    "甲方尚未批准", "未达甲方", "模拟数据", "模拟研究样稿",
]
ALLOWED_CHART_KINDS = {"stacked_barh", "line", "grouped_bar", "heatmap", "barh"}
REQUIRED_CORE_CHART_IDS = [
    "fig1_top_l1", "fig2_top_l2_stacked", "fig3_l1_annual_trend", "fig4_top3_l2_trend",
    "fig5_size_heatmap", "fig6_gdp_heatmap", "fig7_income_heatmap", "fig8_industry_heatmap",
]
REQUIRED_DIM_LABELS = ["城市规模", "经济发展水平", "居民富裕程度", "产业结构", "人口结构", "区域位置"]
NAN_TOKEN_RE = re.compile(r"(?<![A-Za-z])(nan|NaN|None)(?![A-Za-z])")
HAN_RE = re.compile(r"[一-鿿]")
NUM_TOKEN_RE = re.compile(r"\d+(?:\.\d+)?")


def _han_count_text(t: str) -> int:
    return len(HAN_RE.findall(t))


def _is_finite_num(v: Any) -> bool:
    return isinstance(v, (int, float)) and not isinstance(v, bool) and math.isfinite(float(v))


def _walk_strings(obj: Any):
    if isinstance(obj, str):
        yield obj
    elif isinstance(obj, dict):
        for v in obj.values():
            yield from _walk_strings(v)
    elif isinstance(obj, list):
        for v in obj:
            yield from _walk_strings(v)


def _walk_dicts(obj: Any):
    if isinstance(obj, dict):
        yield obj
        for v in obj.values():
            yield from _walk_dicts(v)
    elif isinstance(obj, list):
        for v in obj:
            yield from _walk_dicts(v)


def _canonical_factpack_sha256(factpack: dict) -> str:
    obj = {k: v for k, v in factpack.items() if k != "factpack_sha256"}
    raw = json.dumps(obj, ensure_ascii=False, sort_keys=True, separators=(",", ":")).encode("utf-8")
    return hashlib.sha256(raw).hexdigest()


def validate_report(report: dict, factpack: dict | None = None) -> dict:
    """Validate report contract, structure, counts, charts, phrases and provenance.

    Returns {status: 'PASS'|'FAIL', problems: [...], checks: {...}, stats: {...}}.
    Never raises on tampered input; records failures into problems/checks instead.
    """
    problems: list[str] = []
    checks: dict[str, bool] = {}

    def check(name: str, ok: bool, detail: str = "") -> None:
        ok_b = bool(ok)
        checks[name] = ok_b and checks.get(name, True)
        if not ok_b:
            problems.append(f"{name}: {detail}" if detail else name)

    if not isinstance(report, dict):
        return {
            "status": "FAIL",
            "problems": ["report is not a dict"],
            "checks": {"report_is_dict": False},
            "stats": {"han_char_count": 0, "non_space_char_count": 0},
        }

    blocks = report.get("blocks")
    if not isinstance(blocks, list):
        blocks = []
        check("blocks_list", False, "blocks missing or not a list")

    p_blocks = [b for b in blocks if isinstance(b, dict) and b.get("type") == "p"]
    p_texts = [str(b.get("text", "")) for b in p_blocks]
    note_texts = [str(b.get("text", "")) for b in blocks if isinstance(b, dict) and b.get("type") == "note"]
    h1_texts = [str(b.get("text", "")) for b in blocks if isinstance(b, dict) and b.get("type") == "h1"]
    h2_texts = [str(b.get("text", "")) for b in blocks if isinstance(b, dict) and b.get("type") == "h2"]
    h3_texts = [str(b.get("text", "")) for b in blocks if isinstance(b, dict) and b.get("type") == "h3"]
    table_blocks = [b for b in blocks if isinstance(b, dict) and b.get("type") == "table"]
    chart_blocks = [b for b in blocks if isinstance(b, dict) and b.get("type") == "chart"]

    # 1. Schema and top-level metadata
    try:
        check("schema", report.get("schema") == "rads-phase9-national-report-v1", str(report.get("schema")))
        check("paid_api_used_false", report.get("paid_api_used") is False, str(report.get("paid_api_used")))
        rid = str(report.get("report_id", ""))
        fps = str(report.get("factpack_sha256", ""))
        tv = str(report.get("template_version", ""))
        per = str(report.get("period", ""))
        check("report_id_hex32", bool(re.fullmatch(r"[0-9a-f]{32}", rid)), rid)
        check("factpack_sha_hex64", bool(re.fullmatch(r"[0-9a-f]{64}", fps)), fps[:20])
        expect_rid = hashlib.sha256((fps + tv + per).encode("utf-8")).hexdigest()[:32]
        check("report_id_formula", rid == expect_rid, f"{rid} != {expect_rid}")
        check("title_and_period_present", bool(report.get("title")) and bool(report.get("period_label")), "")
        dl = report.get("downloads") or {}
        check("downloads_urls", all(k in dl for k in ("markdown", "html", "pdf", "xlsx", "docx", "factpack")), str(list(dl.keys())))
    except Exception as e:  # pragma: no cover - defensive
        check("top_fields_no_exception", False, str(e))

    # 2. Character counts
    han_recomputed = sum(_han_count_text(t) for t in p_texts)
    nsp_recomputed = sum(len(re.sub(r"\s+", "", t)) for t in p_texts)
    try:
        check("han_reported_matches", report.get("han_char_count") == han_recomputed, f"reported={report.get('han_char_count')} computed={han_recomputed}")
        check("han_in_4000_5000", 4000 <= han_recomputed <= 5000, f"han={han_recomputed}")
        check("non_space_reported_matches", report.get("non_space_char_count") == nsp_recomputed, f"reported={report.get('non_space_char_count')} computed={nsp_recomputed}")
        check("p_paragraphs_unique", len(set(p_texts)) == len(p_texts) and len(p_texts) > 0, f"total={len(p_texts)} unique={len(set(p_texts))}")
        check("p_paragraphs_nonempty", all(len(t.strip()) >= 20 for t in p_texts), "some p too short/empty")
    except Exception as e:
        check("char_count_no_exception", False, str(e))

    # 3. Required sections
    try:
        h2_join = "\n".join(h2_texts)
        h3_join = "\n".join(h3_texts)
        all_h_join = h2_join + "\n" + h3_join
        check("h1_present", len(h1_texts) >= 1 and bool(h1_texts[0].strip()), str(h1_texts[:2]))
        check("h2_abstract", "摘要" in h2_texts, str(h2_texts))
        check("h2_overall_analysis", "总体分析" in h2_join, str(h2_texts))
        check("h3_annual_trend", "年度趋势" in h3_join or "年度趋势" in h2_join, "年度趋势 heading missing")
        check("h2_structure_analysis", "结构性分析" in h2_join, str(h2_texts))
        check("h2_response_boundary", "政府回应" in h2_join, str(h2_texts))
        check("h2_data_notes", "数据与统计说明" in h2_join, str(h2_texts))
        check("h3_top10_section", "十大问题" in h3_join, "")
        check("h3_synthesis", "综合小结" in h3_join, "")
        check("six_dim_section_titles", all(lbl in h3_join for lbl in REQUIRED_DIM_LABELS), str([l for l in REQUIRED_DIM_LABELS if l not in h3_join]))
        l1_num_h3 = [t for t in h3_texts if re.match(r"^\d+\..*：", t)]
        check("ten_l1_subsections", len(l1_num_h3) >= 10, f"count={len(l1_num_h3)} titles={l1_num_h3[:12]}")

        # Abstract han length target (sample draft ~250-350 han)
        in_abs = False
        abs_han = 0
        for b in blocks:
            if not isinstance(b, dict):
                continue
            if b.get("type") == "h2":
                in_abs = b.get("text") == "摘要"
            elif in_abs and b.get("type") == "p":
                abs_han += _han_count_text(str(b.get("text", "")))
        check("abstract_han_reasonable", 200 <= abs_han <= 420, f"abstract_han={abs_han}")

        # Non-causal and non-L3 & sample draft threshold disclaimers present somewhere in p/note text
        body_and_notes = "\n".join(p_texts + note_texts)
        check("non_causal_statement", "不作因果" in body_and_notes or "非因果" in body_and_notes or "不解释为因果" in body_and_notes, "")
        check("non_l3_statement", "不构成新增正式三级标签" in body_and_notes, "")
        check("semantic_sample_scope_statement", "样本中含该表述的比例" in body_and_notes, "")
    except Exception as e:
        check("headings_no_exception", False, str(e))

    # 4. Charts checks
    charts: list[dict] = []
    try:
        for cb in chart_blocks:
            c = cb.get("chart")
            if isinstance(c, dict):
                charts.append(c)
            else:
                check("chart_object_valid", False, "chart block without chart dict")
        check("chart_count_at_least_11", len(charts) >= 11, f"count={len(charts)}")
        ids = [str(c.get("id", "")) for c in charts]
        check("chart_ids_unique", len(set(ids)) == len(ids), str(ids))
        check("chart_titles_sequential", all(str(c.get("title", "")).startswith(f"图{i} ") for i, c in enumerate(charts, 1)),
              str([c.get("title") for c in charts]))
        kinds = {str(c.get("kind")) for c in charts}
        check("chart_kinds_valid", kinds <= ALLOWED_CHART_KINDS and bool(kinds), str(kinds))
        check("all_five_chart_kinds_present", {"barh", "stacked_barh", "line", "heatmap", "grouped_bar"} <= kinds, str(kinds))
        check("core_chart_ids_present", all(k in ids for k in REQUIRED_CORE_CHART_IDS), str([k for k in REQUIRED_CORE_CHART_IDS if k not in ids]))

        bad_notes = []
        bad_vals = []
        bad_stack = []
        bad_hm = []
        for c in charts:
            cid = str(c.get("id", ""))
            note = str(c.get("note") or "").strip()
            if not note or not any(w in note for w in ("分母", "占比", "比例")):
                bad_notes.append(cid)
            labels = c.get("labels")
            series = c.get("series")
            if not isinstance(labels, list) or not labels or not isinstance(series, list) or not series:
                bad_vals.append(cid + "(empty labels/series)")
                continue
            for s in series:
                vals = s.get("values") if isinstance(s, dict) else None
                if not isinstance(vals, list) or len(vals) != len(labels) or not all(_is_finite_num(v) for v in vals):
                    bad_vals.append(f"{cid}:{s.get('name') if isinstance(s, dict) else '?'}")
                    continue
                unit = str(c.get("unit", "%"))
                kind = str(c.get("kind"))
                if kind == "line" or unit == "%":
                    if any(v < -1e-6 or v > 100.0 + 1e-6 for v in vals):
                        bad_vals.append(f"{cid}:{s.get('name')}(range)")
            kind = str(c.get("kind"))
            if kind == "stacked_barh":
                for j in range(len(labels)):
                    ssum = sum(float(s["values"][j]) for s in series if isinstance(s.get("values"), list) and j < len(s["values"]))
                    if abs(ssum - 100.0) > 0.2:
                        bad_stack.append(f"{cid} row {j} sum={ssum:.4f}")
                extra = c.get("extra") or {}
                if not isinstance(extra.get("items_by_label"), dict) or len(extra.get("items_by_label", {})) != len(labels):
                    bad_vals.append(f"{cid} missing items_by_label")
            if kind == "heatmap":
                extra = c.get("extra") or {}
                mat = extra.get("matrix")
                conv_ok = extra.get("matrix_convention") == "rows=labels, cols=series, cell[j][i]=series[i].values[j]"
                shape_ok = isinstance(mat, list) and len(mat) == len(labels) and all(isinstance(r, list) and len(r) == len(series) for r in mat)
                match_ok = False
                if conv_ok and shape_ok:
                    match_ok = all(
                        abs(float(mat[j][i]) - float(series[i]["values"][j])) < 1e-6
                        for j in range(len(labels)) for i in range(len(series))
                    )
                if not (conv_ok and shape_ok and match_ok):
                    bad_hm.append(cid)
        check("chart_notes_denominator", not bad_notes, str(bad_notes))
        check("chart_values_valid", not bad_vals, str(bad_vals[:10]))
        check("stacked_barh_rows_sum_100", not bad_stack, str(bad_stack[:10]))
        check("heatmap_matrix_convention", not bad_hm, str(bad_hm))
    except Exception as e:
        check("charts_no_exception", False, str(e))

    # 5. Tables checks
    try:
        bad_tcols, bad_tnotes = [], []
        table_cell_strings: list[str] = []
        for tb in table_blocks:
            cols = tb.get("columns")
            rows = tb.get("rows")
            title_t = str(tb.get("title", ""))
            if not isinstance(cols, list) or not cols or not all(isinstance(c, dict) and c.get("key") and c.get("label") for c in cols):
                bad_tcols.append(title_t)
            if not isinstance(rows, list):
                bad_tcols.append(title_t + "(rows)")
            else:
                for r in rows:
                    if not isinstance(r, dict):
                        bad_tcols.append(title_t + "(row not dict)")
                    elif isinstance(cols, list):
                        for c in cols:
                            if c.get("key") not in r:
                                bad_tcols.append(title_t + f" missing key {c.get('key')}")
                            else:
                                table_cell_strings.append(str(r.get(c.get("key"))))
            note = str(tb.get("note") or "")
            if "分母" not in note:
                bad_tnotes.append(title_t)
        check("tables_columns_rows_valid", not bad_tcols, str(bad_tcols[:10]))
        check("tables_notes_have_denominator", not bad_tnotes and len(table_blocks) > 0, str(bad_tnotes[:10]))

        # Top10 table sum check when factpack present
        if factpack is not None and factpack.get("by_period", {}).get(report.get("period")):
            ov = factpack["by_period"][report["period"]]["overview"]
            denom_exp = ov["total_classified"]
            t10_tbl = None
            for tb in table_blocks:
                rows = tb.get("rows") or []
                if rows and isinstance(rows[0], dict) and "l1_name" in rows[0] and any(str(r.get("l1_name")) == "其他领域" for r in rows):
                    t10_tbl = tb
                    break
            if t10_tbl is not None:
                try:
                    cnt_sum = sum(int(r["count"]) for r in t10_tbl["rows"])
                    check("top10_table_rows_sum_to_denominator", cnt_sum == int(denom_exp), f"{cnt_sum} != {denom_exp}")
                except Exception as e:
                    check("top10_table_rows_sum_to_denominator", False, str(e))
            else:
                check("top10_table_present", False, "top10 table with 其他领域 not found")
    except Exception as e:
        check("tables_no_exception", False, str(e))

    # 6. Forbidden strings and NaN/None tokens
    try:
        full_serialized = json.dumps(report, ensure_ascii=False)
        hits = [s for s in FORBIDDEN_IN_PUBLIC_TEXT if s in full_serialized]
        check("forbidden_strings_absent", not hits, str(hits))

        meta_vals = []
        for b in blocks:
            if isinstance(b, dict) and b.get("type") == "meta":
                for it in b.get("items", []):
                    meta_vals.append(str(it.get("label", "")) + " " + str(it.get("value", "")))
        chart_strs: list[str] = []
        for c in charts:
            chart_strs.append(str(c.get("title", "")) + " " + str(c.get("note", "")))
            chart_strs.extend(str(x) for x in c.get("labels", []))
            for s in c.get("series", []):
                chart_strs.append(str(s.get("name", "")))
        scan_texts = p_texts + note_texts + table_cell_strings + meta_vals + chart_strs
        nan_hits = [t for t in scan_texts if NAN_TOKEN_RE.search(t)]
        check("no_nan_none_tokens", not nan_hits, str(nan_hits[:3]))
    except Exception as e:
        check("forbidden_scan_no_exception", False, str(e))

    # 7. Semantic corner-bracket phrase guard
    allowed_phrases = set((factpack or {}).get("allowed_public_phrases", []))
    blocklisted_phrases = {"石沉大海", "十全十美", "严重影响", "十分严重", "情况严重", "谢谢", "谢谢领导", "感谢领导", "问题", "投诉", "建议"}
    try:
        bracket_texts = p_texts + note_texts + table_cell_strings + h1_texts + h2_texts + h3_texts
        quotes = []
        for t in bracket_texts:
            quotes.extend(re.findall(r"「([^」]*)」", t))
        # Also verify no unclosed 「 bracket in p text
        unbalanced = [t[:40] for t in p_texts if t.count("「") != t.count("」")]
        check("brackets_balanced", not unbalanced, str(unbalanced[:3]))
        bad_q = []
        for q in quotes:
            if not (1 <= len(q) <= 14):
                bad_q.append(f"{q}(len={len(q)})")
            elif q in blocklisted_phrases:
                bad_q.append(f"{q}(blocklist)")
            elif factpack is not None and q not in allowed_phrases:
                bad_q.append(f"{q}(not in allowed_public_phrases)")
        check("semantic_quotes_verified", not bad_q, str(bad_q[:10]))
    except Exception as e:
        check("phrase_guard_no_exception", False, str(e))

    # 8. Taxonomy & factpack consistency & numeric provenance
    if factpack is not None:
        try:
            l2_table = factpack.get("l2_table") or {}
            tax_l2_ids = set((factpack.get("taxonomy") or {}).get("l2_ids") or [])
            check("l2_table_active_158", set(l2_table.keys()) == tax_l2_ids and (len(l2_table) == 158 if factpack.get("taxonomy_version") == "rads-taxonomy-v0.2-l2-confirmed" else True),
                  f"l2_table={len(l2_table)} tax_l2={len(tax_l2_ids)}")

            # L1 completeness in factpack overview (all 18 L1)
            p_per = report.get("period")
            bp = (factpack.get("by_period") or {}).get(p_per)
            check("period_in_factpack", bp is not None, f"period={p_per} not in factpack by_period")
            if bp is not None:
                ov = bp["overview"]
                l1_order = factpack.get("l1_order") or []
                check("all_18_l1_in_overview", set(l1_order) <= set((ov.get("l1_by_id") or {}).keys()) and (len(l1_order) == 18 if len(l2_table) == 158 else True),
                      f"l1_by_id count={len(ov.get('l1_by_id') or {})}")
                check("top10_l1_names_in_headings", all(r["l1_name"] in h3_join for r in ov["top10_l1"]), "top10 l1 name missing from h3")
                # Internal arithmetic in factpack overview
                arith_ok = all(
                    (r["top3_l2_count_sum"] + r["other_l2_in_l1"]["count"] == r["count"])
                    and abs(sum(x["share_in_l1_pct"] for x in r["top3_l2"]) + r["other_l2_in_l1"]["share_in_l1_pct"] - 100.0) <= 0.02
                    for r in ov["top10_l1"] if r["count"] > 0
                )
                check("factpack_l1_l2_partition_consistent", arith_ok, "")
                # Six dim pooled share rows sum ~100 and all L2 IDs valid
                six = bp["six_dim_structure"]
                pooled_sums_ok = True
                l2_ids_ok = True
                parent_ok = True
                for d in six["dimensions"]:
                    for g in d["groups"]:
                        if g["topic_ok_rows"] > 0 and abs(sum(g["l1_shares_pooled_pct"]) - 100.0) > 0.05:
                            pooled_sums_ok = False
                        for it in g.get("top_l2", []):
                            tid = it["l2_id"]
                            if tid not in l2_table:
                                l2_ids_ok = False
                            elif l2_table[tid]["l1_id"] != it.get("l1_id"):
                                parent_ok = False
                        for it in g.get("top_l2_by_major_l1", []):
                            tid = it["l2_id"]
                            if tid not in l2_table:
                                l2_ids_ok = False
                            elif l2_table[tid]["l1_id"] != it.get("major_l1_id"):
                                parent_ok = False
                check("six_dim_pooled_shares_sum_100", pooled_sums_ok, "")
                check("factpack_six_dim_l2_ids_valid", l2_ids_ok, "")
                check("factpack_six_dim_parent_l1_match", parent_ok, "")

            # Walk report dicts for any l2_id references (charts extra, tables, etc.)
            rep_l2_ok = True
            rep_parent_ok = True
            for d in _walk_dicts(report):
                if "l2_id" in d:
                    tid = str(d["l2_id"])
                    if tid not in l2_table:
                        rep_l2_ok = False
                    else:
                        if "l1_id" in d and d["l1_id"] is not None and d["l1_id"] != l2_table[tid]["l1_id"]:
                            rep_parent_ok = False
                        if "major_l1_id" in d and d["major_l1_id"] is not None and d["major_l1_id"] != l2_table[tid]["l1_id"]:
                            rep_parent_ok = False
            check("report_l2_ids_in_active_taxonomy", rep_l2_ok, "")
            check("report_l2_parent_l1_matches", rep_parent_ok, "")

            # Factpack sha & available periods
            calc_fp_sha = _canonical_factpack_sha256(factpack)
            check("factpack_sha_matches_report", report.get("factpack_sha256") == calc_fp_sha,
                  f"report={str(report.get('factpack_sha256'))[:12]} calc={calc_fp_sha[:12]}")
            check("available_periods_matches_factpack", report.get("available_periods") == list(factpack.get("available_periods", [])), "")

            # Numeric provenance: compare p-block numeric tokens with deterministic reference render of factpack
            try:
                from .renderer import render_report  # pure stdlib renderer

                ref = render_report(factpack, report.get("period"))
                ref_ps = [str(b.get("text", "")) for b in ref.get("blocks", []) if b.get("type") == "p"]
                ref_tokens = [NUM_TOKEN_RE.findall(t) for t in ref_ps]
                rep_tokens = [NUM_TOKEN_RE.findall(t) for t in p_texts]
                tokens_match = (ref_tokens == rep_tokens)
                check("numeric_provenance_reference_render", tokens_match,
                      "p-block numeric tokens differ from deterministic render of factpack")
            except Exception as e:
                check("numeric_provenance_reference_render", False, f"reference render failed: {e}")

            # All percentages cited in p blocks must be in 0..100 (sanity bound)
            pct_vals = []
            for t in p_texts:
                for m in re.findall(r"(\d+(?:\.\d+)?)%", t):
                    pct_vals.append(float(m))
            check("cited_percentages_in_0_100", all(0.0 <= v <= 100.0 for v in pct_vals), "percentage outside 0..100 in p text")
        except Exception as e:
            check("factpack_checks_no_exception", False, str(e))

    status = "PASS" if not problems else "FAIL"
    stats = {
        "han_char_count": han_recomputed,
        "non_space_char_count": nsp_recomputed,
        "reported_han_char_count": report.get("han_char_count"),
        "reported_non_space_char_count": report.get("non_space_char_count"),
        "p_block_count": len(p_blocks),
        "note_block_count": len(note_texts),
        "chart_count": len(charts),
        "table_count": len(table_blocks),
        "chart_kinds": sorted({str(c.get("kind")) for c in charts}),
        "chart_ids": [str(c.get("id")) for c in charts],
        "h2_count": len(h2_texts),
        "h3_count": len(h3_texts),
        "problems_count": len(problems),
    }
    return {
        "status": status,
        "problems": problems,
        "checks": checks,
        "stats": stats,
    }
