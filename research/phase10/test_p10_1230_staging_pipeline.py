# -*- coding: utf-8 -*-
"""Offline unit tests for p10_1230_staging_pipeline pure helpers (zero real deliverables touch)."""
from pathlib import Path

import pytest

import p10_1230_staging_pipeline as SP


def test_stage_isolation_guards(tmp_path):
    work = tmp_path / "work"
    for sub in ("deliverables", "data_ref", "outputs", "scripts"):
        (work / sub).mkdir(parents=True)
    for bad in (work / "deliverables", work / "deliverables" / "sub", work / "outputs", work):
        with pytest.raises(ValueError):
            SP.assert_stage_isolation(bad, work)
    ok = SP.assert_stage_isolation(tmp_path / "outside_stage", work)
    assert ok.is_dir()
    # non-empty must refuse
    (ok / "x.txt").write_text("x", encoding="utf-8")
    with pytest.raises(ValueError):
        SP.assert_stage_isolation(ok, work)


def test_append_sheets_no_collision_and_preserves_existing(tmp_path):
    import openpyxl
    x = tmp_path / "t.xlsx"
    wb = openpyxl.Workbook()
    wb.active.title = "原表A"
    wb.active.append(["c1", "c2"])
    wb.active.append([1, 2])
    wb.save(x)
    added = SP.append_sheets_to_workbook(x, [("原表A", ["a"], [[1]]), ("新附表", ["k", "v"], [["a", 1], ["b", 2]])])
    assert len(added) == 2 and added[0] != "原表A"
    wb2 = openpyxl.load_workbook(x)
    assert "原表A" in wb2.sheetnames and "新附表" in wb2.sheetnames
    assert wb2["原表A"]["A2"].value == 1
    assert len(wb2.sheetnames) == 3


def test_staged_variants_compile_and_patch(tmp_path):
    work = Path(r"E:\居民政治诉求分析AGENT\02_ACTIVE\phase10_2026_research")
    scripts = work / "scripts"
    s15 = SP.make_staged_s15((scripts / "s15_report5_sixdim.py").read_text(encoding="utf-8"))
    s15_p = SP.patch_shadow_script(s15, tmp_path / "stg", work)
    compile(s15_p, "s15_test", "exec")
    assert "sixdim_v10_candidate" in s15_p and "city_master_v9_candidate（289城" not in s15_p

    s12 = SP.make_staged_s12((scripts / "s12_report2_2026supp.py").read_text(encoding="utf-8"), "并发测试说明段落")
    s12_p = SP.patch_shadow_script(s12, tmp_path / "stg", work)
    compile(s12_p, "s12_test", "exec")
    assert "并发测试说明段落" in s12_p and "在12.65秒限速下持续运行" not in s12_p

    s10 = (scripts / "s10_build_excel_annexes.py").read_text(encoding="utf-8")
    b0 = "# ---------------- Workbook 5: append 00 official sources sheet to Six-dim annex ----------------"
    b1 = "# ---------------- Standalone Daily Ledger Excel & CSV exports ----------------"
    s10_v10 = s10[:s10.index(b0)] + SP.build_v10_s10_block() + s10[s10.index(b1):]
    s10_p = SP.patch_shadow_script(s10_v10, tmp_path / "stg", work)
    compile(s10_p, "s10_test", "exec")
    assert "08 V10候选补录证据(独立候选未改V8)" in s10_p
