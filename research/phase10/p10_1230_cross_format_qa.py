# -*- coding: utf-8 -*-
"""Phase 10 formal deliverables cross-format KPI & legacy-erratum narrative lint (read-only).

Adds metric-fact correspondence checks (metric + value + denominator + period + data_version in anchored context),
structured XLSX/CSV fact cell verification, PDF page visual layout QA (blank / overflow / tofu / replacement char),
and chart build freshness verification.

Rules:
- Legacy erratum numbers (27.18% / 18.79% / 87,252 from pre-fix misaligned anomaly V2 columns) are forbidden ONLY in
  formal DOCX/PDF narrative text (NOT in raw CSV/XLSX data cells where unrelated data values may coincidentally match).
- Rehearsal watermark markers can optionally be linted (forbid_rehearsal=True on formal-day outputs).
- Numeric boundary guard so '106' does not match '10,600' or '106,000'.
"""
from __future__ import annotations

import argparse
import csv
import itertools
import json
import re
from pathlib import Path

HERE = Path(__file__).resolve().parent
import sys
if str(HERE) not in sys.path:
    sys.path.insert(0, str(HERE))

import p10_1231_delivery_acceptance_verify as VER  # noqa: E402

LEGACY_ERRATUM_TOKENS = ("27.18%", "18.79%")
LEGACY_2026_DENOM_RE = re.compile(r"(?<![\d,])87,?252(?![\d])")
REHEARSAL_TOKENS = ("隔离预演产物", "非正式外发版本")


def extract_docx_full(p: Path) -> str:
    import docx
    d = docx.Document(str(p))
    parts = [pa.text for pa in d.paragraphs]
    for t in d.tables:
        for r in t.rows:
            for c in r.cells:
                parts.append(c.text)
    return "\n".join(parts)


def extract_pdf_norm(p: Path) -> str:
    import fitz
    doc = fitz.open(str(p))
    txt = "".join(doc[i].get_text("text") for i in range(doc.page_count))
    doc.close()
    return txt


def _norm_for_num(s: str) -> str:
    return re.sub(r"\s+", "", s or "")


def token_in_narrative(token: str, text: str) -> bool:
    if token in text or _norm_for_num(token) in _norm_for_num(text):
        pat = re.escape(token).replace(r"\,", r"\s*,\s*")
        if token.startswith("87"):
            return bool(LEGACY_2026_DENOM_RE.search(text)) or bool(LEGACY_2026_DENOM_RE.search(_norm_for_num(text)))
        return True
    return False


def _looks_partial_number(v: str, ntxt: str) -> bool:
    # If variants already only appear inside larger numbers, treat as missing (conservative).
    if not v:
        return True
    pat = re.escape(v)
    for m in re.finditer(pat, ntxt):
        a = ntxt[m.start() - 1] if m.start() > 0 else ""
        b = ntxt[m.end()] if m.end() < len(ntxt) else ""
        if a.isdigit() or (a == "," and m.start() >= 4 and ntxt[m.start() - 4].isdigit()):
            continue
        if b.isdigit() or (b == "," and m.end() + 3 < len(ntxt) and ntxt[m.end() + 1].isdigit() and ntxt[m.end() + 3].isdigit()):
            continue
        return False
    return True


def build_fact_rows_from_snapshot(facts_spec: list[dict]) -> list[dict]:
    """Normalize metric fact specs {metric, value, denominator, period, data_version, anchor_regex?} for verification."""
    rows = []
    for i, spec in enumerate(facts_spec or []):
        if not isinstance(spec, dict) or not spec.get("metric"):
            raise ValueError(f"fact spec #{i} missing metric label: {spec!r}")
        r = dict(spec)
        metric = str(spec["metric"])
        r["metric"] = metric
        r["anchor_regex"] = spec.get("anchor_regex") or re.escape(_norm_for_num(metric))
        r["value_variants"] = [_norm_for_num(v) for v in VER._norm_num_variants(spec.get("value"))]
        den = spec.get("denominator")
        r["denominator_variants"] = [] if den is None or den == "" else [_norm_for_num(v) for v in VER._norm_num_variants(den)]
        rows.append(r)
    return rows


def _variants_present_in_window(variants: list[str], window: str) -> bool:
    return any(v and not _looks_partial_number(v, window) for v in variants)


def _fact_in_text(row: dict, text: str) -> bool:
    ntxt = _norm_for_num(text)
    try:
        matches = list(re.finditer(row["anchor_regex"], ntxt, flags=re.IGNORECASE))
    except re.error as e:
        raise ValueError(f"invalid anchor_regex for metric {row.get('metric')}: {e}")
    period = row.get("period")
    version = row.get("data_version")
    has_den = bool(row.get("denominator_variants"))
    has_per = period is not None and str(period) != ""
    has_ver = version is not None and str(version) != ""
    for m in matches:
        w80 = ntxt[max(0, m.start() - 80):min(len(ntxt), m.end() + 80)]
        w120 = ntxt[max(0, m.start() - 120):min(len(ntxt), m.end() + 120)]
        if not _variants_present_in_window(row["value_variants"], w80):
            continue
        if has_den and not _variants_present_in_window(row["denominator_variants"], w80):
            continue
        if has_per and _norm_for_num(str(period)) not in w120:
            continue
        if has_ver and str(version).lower() not in w120.lower():
            continue
        return True
    return False


def _extract_tabular_blob_text(path: Path, max_rows: int = 50000) -> str:
    parts = []
    if path.suffix.lower() == ".xlsx":
        import openpyxl
        wb = openpyxl.load_workbook(str(path), read_only=True, data_only=True)
        try:
            for ws in wb.worksheets:
                parts.append(ws.title)
                for row in itertools.islice(ws.iter_rows(values_only=True), max_rows):
                    vals = [str(v) for v in row if v is not None]
                    if vals:
                        parts.append(" ".join(vals))
        finally:
            wb.close()
    elif path.suffix.lower() == ".csv":
        with open(path, encoding="utf-8-sig", newline="", errors="replace") as f:
            for row in itertools.islice(csv.reader(f), max_rows):
                if row:
                    parts.append(" ".join(row))
    return "\n".join(parts)


def verify_facts_across_formats(deliverables_dir: str | Path, facts: list[dict],
                                require_in_xlsx_csv: bool = False,
                                extra_texts: dict[str, str] | None = None) -> dict:
    """Verify each fact appears with metric anchor, value, denominator, period, data_version per format.

    Per-format boolean mapping uses `present_with_metric_denominator_period_version`. A fact passes when it holds in
    at least one narrative/tabular format (and in at least one XLSX/CSV source when require_in_xlsx_csv=True).
    """
    root = Path(deliverables_dir).resolve()
    rows = build_fact_rows_from_snapshot(facts)
    texts: dict[str, str] = {}
    if extra_texts:
        for k, v in extra_texts.items():
            texts[str(k)] = str(v)
    # Narrative DOCX and PDF files present under deliverables root
    for dp in sorted(root.glob("*.docx")):
        texts[f"DOCX:{dp.stem}"] = extract_docx_full(dp)
    pdf_dir = root / "PDF版报告"
    if pdf_dir.is_dir():
        for pp in sorted(pdf_dir.glob("*.pdf")):
            texts[f"PDF:{pp.stem}"] = extract_pdf_norm(pp)
    for pp in sorted(root.glob("*.pdf")):
        texts[f"PDF:{pp.stem}"] = extract_pdf_norm(pp)

    tab_texts: dict[str, str] = {}
    for xp in sorted(root.glob("*.xlsx")):
        tab_texts[f"XLSX:{xp.name}"] = _extract_tabular_blob_text(xp)
    csv_dirs = [root, root / "数据附表_CSV"]
    seen_csv = set()
    for cd in csv_dirs:
        if cd.is_dir():
            for cp in sorted(cd.glob("*.csv")):
                if cp.resolve() not in seen_csv:
                    seen_csv.add(cp.resolve())
                    tab_texts[f"CSV:{cp.name}"] = _extract_tabular_blob_text(cp)

    per_format: dict[str, dict[str, bool]] = {}
    all_labels = list(texts.keys()) + (list(tab_texts.keys()) if require_in_xlsx_csv else [])
    for label in all_labels:
        src = texts.get(label, tab_texts.get(label, ""))
        per_format[label] = {}
        for r in rows:
            per_format[label][r["metric"]] = _fact_in_text(r, src)

    fact_results = []
    all_ok = True
    for r in rows:
        p_fmt = {label: bool(per_format[label][r["metric"]]) for label in all_labels}
        narrative_labels = list(texts.keys())
        in_narr = any(p_fmt[l] for l in narrative_labels) if narrative_labels else (any(p_fmt.values()) if not require_in_xlsx_csv else False)
        in_tab = any(_fact_in_text(r, t) for t in tab_texts.values())
        fact_ok = (in_narr or (not narrative_labels and not require_in_xlsx_csv and in_tab)) and (in_tab if require_in_xlsx_csv else True)
        if not fact_ok:
            all_ok = False
        fact_results.append({
            "metric": r["metric"], "value": r.get("value"), "denominator": r.get("denominator"),
            "period": r.get("period"), "data_version": r.get("data_version"),
            "per_format": p_fmt, "present_in_narrative": bool(in_narr), "present_in_tabular": bool(in_tab),
            "present_with_metric_denominator_period_version": bool(fact_ok),
        })
    return {
        "all_pass": bool(all_ok),
        "require_in_xlsx_csv": bool(require_in_xlsx_csv),
        "present_with_metric_denominator_period_version": per_format,
        "facts": fact_results,
    }


def _num_eq(cell_val, target_val) -> bool:
    if cell_val is None or target_val is None or cell_val == "":
        return False
    try:
        a = float(str(cell_val).replace(",", "").strip())
        b = float(str(target_val).replace(",", "").strip())
        return abs(a - b) < 1e-9
    except (TypeError, ValueError):
        return str(cell_val).strip() == str(target_val).strip()


def _find_col(header: list, substr: str | None) -> int | None:
    if not substr:
        return None
    for i, h in enumerate(header):
        if substr in str(h or ""):
            return i
    return None


def _cell_matches_text(cell_val, expected) -> bool:
    if cell_val is None or expected is None:
        return False
    s = str(cell_val).strip()
    e = str(expected).strip()
    return s == e or e.lower() in s.lower()


def verify_tabular_facts(deliverables_dir: str | Path, tabular_specs: list[dict]) -> dict:
    """Verify structured facts in root .xlsx sheets and root/数据附表_CSV .csv files (<=50,000 rows each)."""
    import openpyxl
    root = Path(deliverables_dir).resolve()
    sources: list[tuple[str, str, list[list]]] = []  # (kind_label, sheet_or_filename, rows)
    csv_dirs = [root / "数据附表_CSV", root]
    seen_csv = set()
    for cd in csv_dirs:
        if not cd.is_dir():
            continue
        for cp in sorted(cd.glob("*.csv")):
            rp = cp.resolve()
            if rp in seen_csv:
                continue
            seen_csv.add(rp)
            with open(cp, encoding="utf-8-sig", newline="") as f:
                rows = [list(r) for r in itertools.islice(csv.reader(f), 50000)]
            sources.append(("CSV", cp.name, rows))
    for xp in sorted(root.glob("*.xlsx")):
        wb = openpyxl.load_workbook(str(xp), read_only=True, data_only=True)
        try:
            for ws in wb.worksheets:
                rows = [list(r) for r in itertools.islice(ws.iter_rows(values_only=True), 50000)]
                sources.append(("XLSX", f"{xp.name}:{ws.title}", rows))
        finally:
            wb.close()

    all_results = []
    overall = True
    for spec in tabular_specs or []:
        sub = str(spec.get("sheet_or_csv_substr") or "")
        mc_sub = spec.get("metric_col_substr") or "指标"
        vc_sub = spec.get("value_col_substr") or "数值"
        dc_sub = spec.get("denominator_col_substr")
        pc_sub = spec.get("period_col_substr")
        vc_ver_sub = spec.get("data_version_col_substr")
        matched_sources = [s for s in sources if sub in s[1]] if sub else sources
        for fact in spec.get("facts") or []:
            fact_ok = False
            checked_detail = []
            for kind, sname, rows in matched_sources:
                header = None
                h_idx = 0
                for ri in range(min(len(rows), 10)):
                    if _find_col(rows[ri], mc_sub) is not None:
                        header = rows[ri]
                        h_idx = ri
                        break
                if header is None:
                    continue
                mi = _find_col(header, mc_sub)
                vi = _find_col(header, vc_sub)
                di = _find_col(header, dc_sub) if dc_sub else None
                pi = _find_col(header, pc_sub) if pc_sub else None
                veri = _find_col(header, vc_ver_sub) if vc_ver_sub else None
                if mi is None or vi is None:
                    continue
                for r in rows[h_idx + 1:]:
                    if mi >= len(r) or str(fact.get("metric")) not in str(r[mi] or ""):
                        continue
                    errs = []
                    vcell = r[vi] if vi < len(r) else None
                    if not _num_eq(vcell, fact.get("value")):
                        errs.append(f"value={vcell!r} expected {fact.get('value')!r}")
                    if fact.get("denominator") is not None and di is not None:
                        dcell = r[di] if di < len(r) else None
                        if not _num_eq(dcell, fact.get("denominator")):
                            errs.append(f"denominator={dcell!r} expected {fact.get('denominator')!r}")
                    if fact.get("period") is not None and pi is not None:
                        pcell = r[pi] if pi < len(r) else None
                        if not _cell_matches_text(pcell, fact.get("period")):
                            errs.append(f"period={pcell!r} expected {fact.get('period')!r}")
                    if fact.get("data_version") is not None and veri is not None:
                        vercell = r[veri] if veri < len(r) else None
                        if not _cell_matches_text(vercell, fact.get("data_version")):
                            errs.append(f"data_version={vercell!r} expected {fact.get('data_version')!r}")
                    checked_detail.append({"kind": kind, "source": sname, "errors": errs})
                    if not errs:
                        fact_ok = True
                        break
                if fact_ok:
                    break
            if not fact_ok:
                overall = False
            all_results.append({"metric": fact.get("metric"), "pass": fact_ok, "checked": checked_detail[:10]})
    return {"all_pass": overall, "facts": all_results}


def check_pdf_visual_layout(pdf_path: str | Path) -> dict:
    """Inspect PDF pages via fitz for blank pages, text bbox overflow, U+FFFD replacement chars, and tofu glyphs."""
    import fitz
    p = Path(pdf_path)
    doc = fitz.open(str(p))
    blank_pages = []
    overflow_pages = set()
    overflow_details = []
    total_text = ""
    try:
        for pno in range(doc.page_count):
            page = doc[pno]
            txt = page.get_text("text") or ""
            total_text += txt
            n_img = len(page.get_images())
            if len(txt.strip()) < 10 and n_img == 0:
                blank_pages.append(pno + 1)
            w, h = page.rect.width, page.rect.height
            for b in page.get_text("blocks"):
                x0, y0, x1, y1 = float(b[0]), float(b[1]), float(b[2]), float(b[3])
                if x1 > w - 3 or x0 < 2 or y1 > h - 2:
                    overflow_pages.add(pno + 1)
                    overflow_details.append({"page": pno + 1, "bbox": [round(x0, 2), round(y0, 2), round(x1, 2), round(y1, 2)],
                                             "page_size": [round(w, 2), round(h, 2)], "preview": str(b[4])[:40]})
        n_pages = doc.page_count
    finally:
        doc.close()
    repl_cnt = total_text.count("\ufffd")
    tofu_cnt = total_text.count("□")
    tofu_ratio = tofu_cnt / max(1, len(total_text))
    ok = (n_pages > 0 and not blank_pages and not overflow_pages and repl_cnt == 0 and tofu_ratio < 0.005)
    return {
        "path": str(p), "page_count": n_pages, "all_pass": bool(ok),
        "blank_pages": blank_pages, "overflow_block_count": len(overflow_details),
        "overflow_pages": sorted(overflow_pages), "overflow_blocks": overflow_details[:50],
        "replacement_char_count": repl_cnt, "tofu_count": tofu_cnt, "tofu_ratio": round(tofu_ratio, 8),
    }


def verify_charts_fresh(charts_dir: str | Path, build_started_epoch: float,
                        required_chart_files: list[str] | None = None) -> dict:
    """Verify required chart PNGs exist, are >10 KiB, and were regenerated at/after build start (-5s tolerance)."""
    cdir = Path(charts_dir)
    if required_chart_files is None:
        names = sorted(p.name for p in cdir.glob("*.png")) if cdir.is_dir() else []
    else:
        names = [Path(str(x)).name for x in required_chart_files]
    problems = []
    checked = []
    for name in names:
        fp = cdir / name
        if not fp.is_file():
            problems.append({"file": name, "reason": "missing"})
            continue
        st = fp.stat()
        fresh = st.st_mtime >= (float(build_started_epoch) - 5.0)
        big = st.st_size > 10 * 1024
        checked.append({"file": name, "size_bytes": st.st_size, "mtime": st.st_mtime, "fresh": fresh, "gt_10kb": big})
        if not fresh or not big:
            problems.append({"file": name, "reason": "stale_mtime" if not fresh else "size_le_10kb"})
    all_fresh = bool(names) and not problems
    return {
        "all_fresh": bool(all_fresh), "charts_dir": str(cdir), "build_started_epoch": float(build_started_epoch),
        "n_required": len(names), "checked": checked, "problems": problems,
    }


def lint_narrative_and_kpis(
    deliverables_dir: str | Path,
    forbid_rehearsal: bool = True,
    required_kpis: dict | None = None,
    kpi_target_stems: list[str] | None = None,
) -> dict:
    root = Path(deliverables_dir).resolve()
    narrative_docs = {}
    for stem in VER.FORMAL_REPORT_STEMS:
        dp = root / f"{stem}.docx"
        pp = root / "PDF版报告" / f"{stem}.pdf"
        assert dp.is_file() and pp.is_file(), f"missing formal pair for {stem}"
        narrative_docs[f"DOCX:{stem}"] = extract_docx_full(dp)
        narrative_docs[f"PDF:{stem}"] = extract_pdf_norm(pp)

    forbidden_hits = []
    for label, txt in narrative_docs.items():
        for tok in LEGACY_ERRATUM_TOKENS:
            if tok in txt or _norm_for_num(tok) in _norm_for_num(txt):
                forbidden_hits.append({"target": label, "token": tok})
        if LEGACY_2026_DENOM_RE.search(txt) or LEGACY_2026_DENOM_RE.search(_norm_for_num(txt)):
            forbidden_hits.append({"target": label, "token": "87,252"})
        if forbid_rehearsal:
            for rt in REHEARSAL_TOKENS:
                if rt in txt:
                    forbidden_hits.append({"target": label, "token": rt})

    kpi_result = None
    if required_kpis and kpi_target_stems:
        targets = {}
        for stem in kpi_target_stems:
            if stem.startswith("DOCX:") or stem.startswith("PDF:"):
                targets[stem] = narrative_docs[stem]
            else:
                targets[f"DOCX:{stem}"] = narrative_docs[f"DOCX:{stem}"]
                targets[f"PDF:{stem}"] = narrative_docs[f"PDF:{stem}"]
        missing = {}
        for label, content in targets.items():
            ntxt = _norm_for_num(content)
            for kname, val in required_kpis.items():
                found_any = False
                for v in VER._norm_num_variants(val):
                    if v and v in ntxt and not _looks_partial_number(v, ntxt):
                        found_any = True
                        break
                if not found_any:
                    missing.setdefault(label, []).append(f"{kname}={val}")
        kpi_result = {"kpi_count": len(required_kpis), "targets": sorted(targets.keys()), "missing": missing, "all_present": not missing}

    ok = (not forbidden_hits) and (kpi_result is None or kpi_result["all_present"])
    return {"all_pass": ok, "forbidden_hits": forbidden_hits, "kpi_consistency": kpi_result}


def main(argv: list[str]) -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--deliverables", required=True)
    ap.add_argument("--report-out", required=True, help="outside deliverables archive path for JSON report")
    ap.add_argument("--allow-rehearsal-watermark", action="store_true")
    ap.add_argument("--kpis-json", default=None)
    ap.add_argument("--kpi-stems", default="全国居民政策诉求数据质量与样本代表性评估报告,2026年度居民诉求数据补充与来源覆盖报告")
    ap.add_argument("--skip-pdf-visual", action="store_true", help="Skip PDF visual layout check (default: check all PDFs under deliverables)")
    ap.add_argument("--facts-json", default=None, help="Optional JSON list of {metric,value,denominator,period,data_version} fact specs")
    ap.add_argument("--facts-tabular-json", default=None, help="Optional JSON list of tabular fact specs for verify_tabular_facts")
    ap.add_argument("--require-facts-in-xlsx-csv", action="store_true")
    ap.add_argument("--charts-dir", default=None)
    ap.add_argument("--build-started-epoch", type=float, default=None)
    args = ap.parse_args(argv[1:])
    rout = Path(args.report_out).resolve()
    ddir = Path(args.deliverables).resolve()
    assert rout != ddir and ddir not in rout.parents
    kpis = json.loads(Path(args.kpis_json).read_text(encoding="utf-8")) if args.kpis_json else None
    stems = [s for s in args.kpi_stems.split(",") if s] if kpis else None
    res = lint_narrative_and_kpis(ddir, forbid_rehearsal=not args.allow_rehearsal_watermark, required_kpis=kpis, kpi_target_stems=stems)

    ext_ok = True
    ext = {}
    if not args.skip_pdf_visual:
        pdfs = sorted(ddir.rglob("*.pdf"))
        pdf_checks = [check_pdf_visual_layout(p) for p in pdfs]
        pdf_ok = bool(pdfs) and all(c["all_pass"] for c in pdf_checks)
        ext["pdf_visual_checks"] = {"checked_count": len(pdfs), "all_pass": pdf_ok, "files": pdf_checks}
        ext_ok = ext_ok and pdf_ok
    if args.facts_json:
        facts = json.loads(Path(args.facts_json).read_text(encoding="utf-8"))
        vf = verify_facts_across_formats(ddir, facts, require_in_xlsx_csv=args.require_facts_in_xlsx_csv)
        ext["fact_correspondence"] = vf
        ext_ok = ext_ok and bool(vf["all_pass"])
    if args.facts_tabular_json:
        tfacts = json.loads(Path(args.facts_tabular_json).read_text(encoding="utf-8"))
        vt = verify_tabular_facts(ddir, tfacts)
        ext["tabular_facts"] = vt
        ext_ok = ext_ok and bool(vt.get("all_pass"))
    if args.charts_dir and args.build_started_epoch is not None:
        vc = verify_charts_fresh(args.charts_dir, args.build_started_epoch)
        ext["charts_freshness"] = vc
        ext_ok = ext_ok and bool(vc.get("all_fresh"))

    res["extended_checks"] = ext
    res["overall_all_pass_with_extended"] = bool(res["all_pass"]) and ext_ok
    rout.parent.mkdir(parents=True, exist_ok=True)
    rout.write_text(json.dumps(res, ensure_ascii=False, indent=2), encoding="utf-8")
    print("FORMAL_TEXT_QA", json.dumps({"all_pass": res["overall_all_pass_with_extended"], "narrative_all_pass": res["all_pass"], "extended_pass": ext_ok, "forbidden_hits": res["forbidden_hits"]}, ensure_ascii=False))
    return 0 if res["overall_all_pass_with_extended"] else 1


if __name__ == "__main__":
    raise SystemExit(main(sys.argv))
