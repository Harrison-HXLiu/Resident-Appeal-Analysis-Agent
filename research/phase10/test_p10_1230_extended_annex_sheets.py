# -*- coding: utf-8 -*-
"""Tests for extended 12-30 annex sheets using real summary assets and openpyxl round-trip read-back. ZERO network."""
import json
import os
import sys
import tempfile
from pathlib import Path

import pytest

HERE = Path(__file__).resolve().parent
if str(HERE) not in sys.path:
    sys.path.insert(0, str(HERE))

import p10_1230_new_annex_sheets as BASE  # noqa: E402
import p10_1230_extended_annex_sheets as EXT  # noqa: E402


def _fixture_paths(root: Path) -> dict:
    return {
        "v21_summary_json": str(root / "v2_1_summary_and_audit.json"),
        "v21e_summary_json": str(root / "v2_1e_summary.json"),
        "strat_csv": str(root / "v2_1_stratified_audit_summary_by_city_stratum.csv"),
        "v9_report_json": str(root / "sixdim_v9_hard_gate_report.json"),
        "v10_report_json": str(root / "sixdim_v10_hard_gate_report.json"),
        "v10_evidence_csv": str(root / "sixdim_v10_fill_evidence.csv"),
        "ext329_flags_csv": str(root / "ext329_city_scope_flags.csv"),
    }


def test_extended_sheets_build_and_openpyxl_roundtrip_real_assets():
    root = Path(os.environ.get("P10_ANNEX_FIXTURE_DIR", str(Path(__file__).resolve().parent / "_fixtures_ext")))
    paths = _fixture_paths(root)
    for p in paths.values():
        assert Path(p).exists(), f"missing fixture {p}"

    sheets = EXT.build_all_extended_sheets(paths)
    assert len(sheets) == 5
    # Insert synthetic small special CSV rows to test special-table converter too
    with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as td:
        fake5 = Path(td) / "five.csv"
        fake5.write_text("city_name,adcode,raw_rows,valid_year_rows\n温州,330300,94917,94000\n长沙,430100,9802,\n", encoding="utf-8")
        paths2 = dict(paths, five_city_csv=str(fake5))
        sheets6 = EXT.build_all_extended_sheets(paths2)
        assert len(sheets6) == 6
        last_rows = sheets6[-1][2]
        assert last_rows[0][2] == 94917 and last_rows[1][2] == 9802
        assert last_rows[1][3] == EXT.MISSING_TXT, "missing numeric cell must NOT become 0"

        out_xlsx = Path(td) / "ext_annex.xlsx"
        info = BASE.write_sheets_to_workbook(sheets, out_xlsx)
        assert len(info["sheets"]) == 5 and all(len(s) <= 31 for s in info["sheets"])

        import openpyxl
        wb = openpyxl.load_workbook(str(out_xlsx), read_only=True, data_only=True)
        assert len(wb.sheetnames) == 5
        # Read back dedupe sheet and check key V2/V2.1/V2.1E numbers
        ws = wb[wb.sheetnames[0]]
        rows_rb = list(ws.iter_rows(values_only=True))
        assert rows_rb[0][0] == "核验指标"
        rep_row = next(r for r in rows_rb if r[0] == "代表记录数")
        assert rep_row[1] == 2667222 and rep_row[2] == 2667277 and rep_row[3] == 2667277, rep_row
        elig26_row = next(r for r in rows_rb if r[0] == "289内且统计资格elig且2026代表数")
        assert elig26_row[1] == 129223 and elig26_row[2] == 128754 and elig26_row[3] == 129223, elig26_row

        # Six-dim sheet check
        ws_sz = wb[[s for s in wb.sheetnames if s.startswith("六维V10候选")][0]]
        rows_sz = list(ws_sz.iter_rows(values_only=True))
        all6_row = next(r for r in rows_sz if str(r[0]).startswith("六维全齐城市数"))
        assert all6_row[1] == 93 and all6_row[2] == 100 and all6_row[3] == 106, all6_row
        size_row = next(r for r in rows_sz if str(r[0]).startswith("规模缺失城市数"))
        assert size_row[1] == 42 and size_row[2] == 42 and size_row[3] == 42

        # Evidence rows = 15 + header
        ws_ev = wb[[s for s in wb.sheetnames if s.startswith("六维V10补录")][0]]
        n_ev = sum(1 for _ in ws_ev.iter_rows(values_only=True)) - 1
        assert n_ev == 15, f"expected 15 V10 in_289 evidence rows, got {n_ev}"

        # Ext329 flags = 329 rows + header
        ws_329 = wb[[s for s in wb.sheetnames if s.startswith("扩展329")][0]]
        n_329 = sum(1 for _ in ws_329.iter_rows(values_only=True)) - 1
        assert n_329 == 329, n_329
        wb.close()


def test_gate_asserts_refuse_bad_report_or_missing_numeric():
    v9 = {"hard_gates_all_zero": True, "before_v8": {"economic_missing": 16, "income_missing": 18, "industry_missing": 16, "population_m_missing": 179, "city_size_missing_frozen42": 42, "all_six_complete_cities": 93, "population_m_group_counts": {}}}
    v10_bad = {"hard_gates_all_zero": False}
    with pytest.raises(AssertionError):
        EXT.build_sixdim_v10_compare_sheet(v9, v10_bad)
    with pytest.raises(ValueError):
        EXT._num(None, "test_missing_num")
