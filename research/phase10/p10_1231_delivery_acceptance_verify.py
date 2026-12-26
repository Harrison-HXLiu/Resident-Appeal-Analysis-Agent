# -*- coding: utf-8 -*-
"""Phase 10 12-30/12-31 read-only deliverables acceptance & cross-format consistency verifier.

NEVER writes, moves, or deletes anything inside the deliverables directory.
Pure verification functions; returns structured report dict and (in CLI mode) writes report JSON to an EXPLICIT
--report-out path that MUST be outside the deliverables directory (archive dir).
"""
from __future__ import annotations

import csv
import hashlib
import json
import os
import re
import sys
import zipfile
from pathlib import Path

FORMAL_REPORT_STEMS = [
    "全国居民政策诉求数据质量与样本代表性评估报告",
    "2026年度居民诉求数据补充与来源覆盖报告",
    "人民网与地方政府留言数据质量对比报告",
    "六维城市属性定义与官方统计口径说明",
    "重点城市数据质量专项复核报告",
]

FORBIDDEN_EXTS = {".log", ".tmp", ".pyc", ".py", ".bak", ".part"}


def sha256_file(p: str | Path) -> str:
    h = hashlib.sha256()
    with open(p, "rb") as f:
        for chunk in iter(lambda: f.read(4 * 1024 * 1024), b""):
            h.update(chunk)
    return h.hexdigest()


def cjk_count(s: str) -> int:
    return sum(1 for ch in s if "\u4e00" <= ch <= "\u9fff")


def check_pdf_file(p: str | Path) -> dict:
    p = Path(p)
    b = open(p, "rb").read()
    assert len(b) > 5000, f"PDF too small: {p} ({len(b)} bytes)"
    assert b[:5] == b"%PDF-", f"PDF bad magic header: {p}"
    tail = b[-8192:]
    assert b"%%EOF" in tail, f"PDF missing %%EOF near end (truncated PDF): {p}"
    pages_est = len(re.findall(rb"/Type\s*/Page\b", b))
    res = {"path": str(p), "bytes": len(b), "eof_ok": True, "header_ok": True, "page_count": None, "text_chars": None}
    try:
        import fitz
        doc = fitz.open(stream=b, filetype="pdf")
        res["page_count"] = int(doc.page_count)
        txt = "".join(doc[i].get_text("text") for i in range(doc.page_count))
        res["text_chars"] = len(txt)
        doc.close()
        assert res["page_count"] > 0, f"PDF 0 pages: {p}"
    except ImportError:
        pass
    return res


def check_docx_structure(p: str | Path) -> dict:
    import docx
    p = Path(p)
    assert zipfile.is_zipfile(p), f"DOCX not valid zip: {p}"
    with zipfile.ZipFile(p) as zf:
        assert "word/document.xml" in zf.namelist(), f"DOCX missing word/document.xml: {p}"
    d = docx.Document(str(p))
    paras = [pa for pa in d.paragraphs if pa.text.strip()]
    body_text = "\n".join(pa.text for pa in paras)
    # Chapter-level headings: top-level Chinese numerals 一、... or style Heading 1
    ch_h1 = []
    for pa in paras:
        st = str(pa.style.name or "") if pa.style is not None else ""
        if st.startswith("Heading 1") or st.startswith("标题 1") or st == "Heading 1":
            ch_h1.append(pa.text.strip())
    if not ch_h1:
        ch_h1 = [pa.text.strip() for pa in paras if re.match(r"^[一二三四五六七八九十]+、", pa.text.strip()) and len(pa.text.strip()) <= 50]
    table_text = ""
    for t in d.tables:
        for row in t.rows:
            for cell in row.cells:
                table_text += cell.text + "\n"
    return {
        "path": str(p), "paragraphs": len(paras), "tables": len(d.tables),
        "body_cjk_chars": cjk_count(body_text), "total_cjk_with_tables": cjk_count(body_text + table_text),
        "h1_headings": ch_h1, "n_h1": len(ch_h1),
        "full_text_with_tables": body_text + "\n" + table_text,
    }


def check_xlsx_sheets(p: str | Path, expected_min_sheets: int = 1) -> dict:
    import openpyxl
    p = Path(p)
    wb = openpyxl.load_workbook(str(p), read_only=True, data_only=True)
    names = wb.sheetnames
    err_cells = []
    nonempty_counts = {}
    for sn in names:
        ws = wb[sn]
        n_nonempty = 0
        for r_i, row in enumerate(ws.iter_rows(values_only=True)):
            if r_i > 50000:
                break
            for val in row:
                if val is not None and val != "":
                    n_nonempty += 1
                if isinstance(val, str) and val.strip() in ("#REF!", "#DIV/0!", "#VALUE!", "#NAME?", "#N/A"):
                    if len(err_cells) < 50:
                        err_cells.append(f"{sn}!{val}")
        nonempty_counts[sn] = n_nonempty
    wb.close()
    assert len(names) >= expected_min_sheets, f"XLSX sheet count {len(names)} < {expected_min_sheets} in {p}"
    assert not err_cells, f"XLSX formula error values in {p}: {err_cells[:10]}"
    return {"path": str(p), "sheets": names, "n_sheets": len(names), "nonempty_cells_by_sheet": nonempty_counts}


def check_formal_hygiene(deliverables_dir: str | Path) -> dict:
    root = Path(deliverables_dir)
    assert root.is_dir(), f"deliverables dir not found: {root}"
    bad = []
    all_files = []
    for dp, dns, fns in os.walk(root):
        for dn in dns:
            if dn == "核验记录JSON":
                bad.append(("forbidden_dir", str(Path(dp) / dn)))
        for fn in fns:
            full = Path(dp) / fn
            rel = full.relative_to(root).as_posix()
            ext = full.suffix.lower()
            if fn != "交付文件清单与SHA256.csv":
                all_files.append(rel)
            if ext in FORBIDDEN_EXTS or ext == ".zip":
                bad.append(("forbidden_ext", rel))
            if ext == ".json" or fn.startswith("核验") or fn.endswith(".jsonl"):
                bad.append(("technical_json_leak", rel))
    return {"n_files_excluding_manifest": len(all_files), "actual_rel_files": sorted(all_files), "violations": bad, "clean": not bad}


def verify_manifest_sha(deliverables_dir: str | Path, manifest_name: str = "交付文件清单与SHA256.csv") -> dict:
    root = Path(deliverables_dir)
    mpath = root / manifest_name
    assert mpath.is_file(), f"manifest missing: {mpath}"
    with open(mpath, encoding="utf-8-sig", newline="") as f:
        rows = list(csv.DictReader(f))
    m_rels = []
    mismatches = []
    for r in rows:
        rel = str(r.get("相对路径") or "").replace("\\", "/")
        m_rels.append(rel)
        fp = root / rel
        if not fp.is_file():
            mismatches.append((rel, "missing_file"))
            continue
        got_sha = sha256_file(fp)
        exp_sha = str(r.get("SHA256") or "").strip()
        if got_sha != exp_sha:
            mismatches.append((rel, "sha_mismatch"))
    hyg = check_formal_hygiene(root)
    actual = set(hyg["actual_rel_files"])
    mset = set(m_rels)
    assert len(m_rels) == len(mset), "duplicate relative paths in manifest"
    extra_unlisted = sorted(actual - mset)
    stale_missing = sorted(mset - actual)
    ok = (not mismatches) and (not extra_unlisted) and (not stale_missing) and hyg["clean"]
    return {
        "manifest_rows": len(m_rels), "actual_files_excluding_manifest": len(actual),
        "sha_mismatches": mismatches, "extra_unlisted_files": extra_unlisted, "stale_manifest_entries": stale_missing,
        "manifest_sha256_self": sha256_file(mpath), "hygiene_clean": hyg["clean"], "hygiene_violations": hyg["violations"],
        "manifest_gate_pass": bool(ok),
    }


def _norm_num_variants(v) -> list[str]:
    if isinstance(v, bool):
        return []
    if isinstance(v, (int, float)):
        f = float(v)
        out = []
        if f.is_integer():
            iv = int(f)
            out.extend([str(iv), f"{iv:,}"])
            if iv % 10000 == 0 and abs(iv) >= 100000:
                out.append(f"{iv // 10000}万")
        else:
            out.append(str(v))
            out.append(f"{f:,.2f}".rstrip("0").rstrip("."))
        return out
    return [str(v)] if v is not None and str(v) != "" else []


def verify_kpis_in_texts(kpis: dict, texts: dict[str, str]) -> dict:
    """Assert each named KPI value appears verbatim (or formatted integer variant) in EVERY listed target text.

    kpis: {kpi_name: value}; texts: {label: text_content} (e.g. docx body text, pdf text, xlsx sheet text).
    """
    missing = {}
    for label, content in texts.items():
        assert content and len(content.strip()) > 0, f"target text empty: {label}"
        for kname, val in kpis.items():
            variants = _norm_num_variants(val)
            if not variants:
                missing.setdefault(label, []).append(f"{kname}(empty_value)")
                continue
            if not any(v in content for v in variants):
                missing.setdefault(label, []).append(f"{kname}={val}")
    return {"kpi_count": len(kpis), "target_texts": sorted(texts.keys()), "missing": missing, "all_present": not missing}


def run_full_acceptance(deliverables_dir: str | Path, unified_kpis: dict | None = None, kpi_targets: dict[str, str] | None = None, report1_min_cjk: int = 5000, report1_max_cjk: int = 8000) -> dict:
    root = Path(deliverables_dir).resolve()
    pdf_dir = root / "PDF版报告"
    docx_checks = {}
    pdf_checks = {}
    for stem in FORMAL_REPORT_STEMS:
        dp = root / f"{stem}.docx"
        pp = pdf_dir / f"{stem}.pdf"
        assert dp.is_file(), f"missing formal DOCX: {dp}"
        assert pp.is_file(), f"missing formal PDF: {pp}"
        dc = check_docx_structure(dp)
        if stem.startswith("全国居民政策诉求"):
            assert dc["n_h1"] == 8, f"Report 1 must have exactly 8 chapters, got {dc['n_h1']}: {dc['h1_headings']}"
            cjk = dc["body_cjk_chars"]
            assert report1_min_cjk <= cjk <= report1_max_cjk, f"Report 1 body CJK {cjk} outside [{report1_min_cjk},{report1_max_cjk}]"
        docx_checks[stem] = {k: v for k, v in dc.items() if k != "full_text_with_tables"}
        pdf_checks[stem] = check_pdf_file(pp)

    xlsx_checks = []
    for xp in sorted(root.glob("*.xlsx")):
        min_s = 15 if "15张工作表" in xp.name else 1
        xlsx_checks.append(check_xlsx_sheets(xp, expected_min_sheets=min_s))

    man = verify_manifest_sha(root)
    kpi_res = None
    if unified_kpis and kpi_targets:
        kpi_res = verify_kpis_in_texts(unified_kpis, kpi_targets)
        assert kpi_res["all_present"], f"KPI cross-format missing: {kpi_res['missing']}"

    all_ok = man["manifest_gate_pass"] and len(docx_checks) == 5 and len(pdf_checks) == 5 and (kpi_res is None or kpi_res["all_present"])
    assert all_ok, f"deliverables acceptance FAILED: manifest_gate={man['manifest_gate_pass']} kpi={kpi_res}"
    return {
        "deliverables_dir": str(root), "all_acceptance_gates_pass": True,
        "docx_checks": docx_checks, "pdf_checks": pdf_checks, "xlsx_checks": xlsx_checks,
        "manifest_verification": man, "kpi_consistency": kpi_res,
    }


def main(argv: list[str]) -> int:
    if len(argv) < 3 or argv[1] != "--deliverables" or "--report-out" not in argv:
        print("Usage: python p10_1231_delivery_acceptance_verify.py --deliverables <dir> --report-out <outside_dir.json>", file=sys.stderr)
        return 2
    ddir = Path(argv[argv.index("--deliverables") + 1]).resolve()
    rout = Path(argv[argv.index("--report-out") + 1]).resolve()
    assert rout != ddir and ddir not in rout.parents, "report-out MUST be outside deliverables dir (never pollute formal deliverables)"
    res = run_full_acceptance(ddir)
    rout.parent.mkdir(parents=True, exist_ok=True)
    rout.write_text(json.dumps(res, ensure_ascii=False, indent=2), encoding="utf-8")
    print("DELIVERABLES_ACCEPTANCE_PASS", json.dumps({"manifest_rows": res["manifest_verification"]["manifest_rows"], "report_out": str(rout)}, ensure_ascii=False))
    return 0


if __name__ == "__main__":
    raise SystemExit(main(sys.argv))
