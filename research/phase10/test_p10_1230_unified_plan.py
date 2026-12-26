# -*- coding: utf-8 -*-
"""Offline tests for 12-30 unified manifest and candidate copy plan (never touches real deliverables)."""
import os
import sys
import tempfile
from pathlib import Path

import pytest

HERE = Path(__file__).resolve().parent
if str(HERE) not in sys.path:
    sys.path.insert(0, str(HERE))

import p10_1230_unified_plan as P  # noqa: E402


def test_unified_manifest_small_real_v10_files_and_refuse_overwrite_and_deliverables():
    ref = Path(os.environ.get("P10_V10_REF_DIR", r"E:\居民政治诉求分析AGENT\02_ACTIVE\phase10_2026_research\data_ref\sixdim_v10"))
    inputs = {
        "sixdim_v10_report_json": ref / "sixdim_v10_hard_gate_report.json",
        "sixdim_v10_master_csv": ref / "city_master_v10_candidate.csv",
        "ext329_master_csv": ref / "city_master_ext329_sixdim_candidate.csv",
    }
    with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as td:
        out_d = Path(td) / "new_snap"
        man = P.build_unified_input_manifest(inputs, out_d)
        assert man["assets"]["sixdim_v10_master_csv"]["num_rows"] == 289
        assert man["assets"]["sixdim_v10_master_csv"]["num_cols"] == 52
        assert man["assets"]["ext329_master_csv"]["num_rows"] == 329
        # non-empty dir refusal
        with pytest.raises(ValueError):
            P.build_unified_input_manifest(inputs, out_d)
        # inside deliverables refusal
        with pytest.raises(ValueError):
            P.build_unified_input_manifest(inputs, Path(td) / "deliverables" / "snap_x")


def test_candidate_copy_plan_and_execute_into_clean_staging_only():
    ref = Path(r"E:\居民政治诉求分析AGENT\02_ACTIVE\phase10_2026_research\data_ref")
    # Build a tiny plan from only files guaranteed small for test
    tiny_plan = [
        (str(ref / "sixdim_v10/city_master_v10_candidate.csv"), "v10.csv", "test v10 csv"),
        (str(ref / "sixdim_v10/city_master_v10_candidate.parquet"), "v10.parquet", "test v10 pq"),
        (str(ref / "sixdim_v10/sixdim_v10_fill_evidence.csv"), "v10_ev.csv", "test v10 evidence csv"),
    ]
    with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as td:
        forb = Path(td) / "deliverables"
        forb.mkdir()
        with pytest.raises(ValueError):
            P.execute_candidate_dataset_copy(tiny_plan, forb / "sub" / "cand", forb)
        # Non-empty refusal
        non_empty = Path(td) / "nonempty_cand"
        non_empty.mkdir()
        (non_empty / "x.txt").write_text("x", encoding="utf-8")
        with pytest.raises(ValueError):
            P.execute_candidate_dataset_copy(tiny_plan, non_empty, forb)

        tgt = Path(td) / "fresh_cand"
        res = P.execute_candidate_dataset_copy(tiny_plan, tgt, forb, boundary_notes=["V10规模42城缺失保持不代理填充", "V2.1E 2026 elig代表129,223与V2一致"])
        assert res["data_files_written"] == 3
        assert (tgt / "00_独立候选数据集清单.csv").is_file()
        assert (tgt / "00_独立候选数据集清单与使用边界说明.md").is_file()
        # Full plan path list generation works without executing (may reference files built on 12-30)
        full_plan = P.build_candidate_dataset_plan(ref)
        assert len(full_plan) == 17 and all(len(x) == 3 for x in full_plan)
        assert [x[1][:3] for x in full_plan] == [f"{i:02d}_" for i in range(1, 18)]
