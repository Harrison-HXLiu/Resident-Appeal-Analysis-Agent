# -*- coding: utf-8 -*-
"""Tests for read-only deliverables acceptance verifier using temporary fixtures. NEVER touches real deliverables/."""
import csv
import json
import sys
import tempfile
from pathlib import Path

import pytest

HERE = Path(__file__).resolve().parent
if str(HERE) not in sys.path:
    sys.path.insert(0, str(HERE))

import p10_1231_delivery_acceptance_verify as V  # noqa: E402


def _make_valid_deliverables(tmp_root: Path, inject_bad_file: bool = False, break_sha: bool = False) -> Path:
    import docx
    import openpyxl

    root = tmp_root / "deliverables"
    (root / "PDF版报告").mkdir(parents=True)
    for stem in V.FORMAL_REPORT_STEMS:
        d = docx.Document()
        for i in range(1, 9):
            d.add_heading(f"第{i}部分 测试章节标题{i}", level=1)
            d.add_paragraph(("这是一段用于测试的居民诉求分析正文，包含真实数字样本4,582,548与2,667,222以及2026年。" * 45))
        d.save(str(root / f"{stem}.docx"))

        # Write a tiny valid PDF using fitz (installed on AutoDL venv; fallback minimal PDF bytes if fitz absent)
        pdf_p = root / "PDF版报告" / f"{stem}.pdf"
        try:
            import fitz
            doc = fitz.open()
            for pg in range(4):
                page = doc.new_page()
                for ln in range(18):
                    page.insert_text((60, 60 + ln * 24), f"PDF report page {pg} line {ln} sample data value 4582548 and rep value 2667222 quality check")
            doc.save(str(pdf_p))
            doc.close()
        except ImportError:
            pdf_p.write_bytes(b"%PDF-1.4\n1 0 obj <<>> endobj\n/Type /Page\n" + b"0" * 6000 + b"\n%%EOF\n")

        wb = openpyxl.Workbook()
        ws = wb.active
        ws.title = "总表"
        ws.append(["指标", "值"])
        ws.append(["原始行", 4582548])
        wb.save(str(root / f"{stem}附表.xlsx"))

    # Main 15-sheet workbook with exact 15 sheets
    wb15 = openpyxl.Workbook()
    wb15.remove(wb15.active)
    for i in range(15):
        ws = wb15.create_sheet(title=f"表{i+1}")
        ws.append(["列A", "列B"])
        ws.append([i, 100 + i])
    wb15.save(str(root / "全国居民政策诉求数据质量与样本代表性评估_研究附表_15张工作表.xlsx"))

    if inject_bad_file:
        (root / "核验临时.json").write_text("{}", encoding="utf-8")

    # Write manifest CSV
    mrows = []
    for p in sorted(root.rglob("*")):
        if p.is_file() and p.name != "交付文件清单与SHA256.csv":
            sha = "0" * 64 if break_sha else V.sha256_file(p)
            mrows.append({"相对路径": p.relative_to(root).as_posix(), "文件类别": "测试", "大小_字节": p.stat().st_size, "SHA256": sha})
    with open(root / "交付文件清单与SHA256.csv", "w", encoding="utf-8-sig", newline="") as f:
        w = csv.DictWriter(f, fieldnames=["相对路径", "文件类别", "大小_字节", "SHA256"])
        w.writeheader()
        w.writerows(mrows)
    return root


def test_acceptance_passes_on_clean_fixture_and_kpi_match():
    with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as td:
        root = _make_valid_deliverables(Path(td))
        before_listing = sorted(p.name for p in root.iterdir())
        res = V.run_full_acceptance(root, unified_kpis={"raw_total": 4582548}, kpi_targets={"dummy_text": "样本4,582,548与2667222"}, report1_min_cjk=1000, report1_max_cjk=20000)
        after_listing = sorted(p.name for p in root.iterdir())
        assert res["all_acceptance_gates_pass"] is True
        assert before_listing == after_listing, "verifier must NEVER add files into deliverables dir"
        # KPI check on docx real text
        dc = V.check_docx_structure(root / f"{V.FORMAL_REPORT_STEMS[0]}.docx")
        kr = V.verify_kpis_in_texts({"raw": 4582548}, {"docx0": dc["full_text_with_tables"]})
        assert kr["all_present"] is True
        kr_bad = V.verify_kpis_in_texts({"nonexistent_kpi": 987654321}, {"docx0": dc["full_text_with_tables"]})
        assert kr_bad["all_present"] is False


def test_hygiene_and_manifest_catch_technical_leak_and_sha_break():
    with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as td:
        r1 = _make_valid_deliverables(Path(td) / "a", inject_bad_file=True)
        assert V.verify_manifest_sha(r1)["manifest_gate_pass"] is False  # extra unlisted file
        r2 = _make_valid_deliverables(Path(td) / "b", break_sha=True)
        m2 = V.verify_manifest_sha(r2)
        assert m2["manifest_gate_pass"] is False and len(m2["sha_mismatches"]) > 0


def test_cli_refuses_report_out_inside_deliverables():
    with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as td:
        root = _make_valid_deliverables(Path(td))
        with pytest.raises(AssertionError):
            V.main(["prog", "--deliverables", str(root), "--report-out", str(root / "out.json")])
