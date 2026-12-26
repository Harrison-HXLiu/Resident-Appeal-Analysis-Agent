# -*- coding: utf-8 -*-
"""Merge the prebuilt four-methods sensitivity annex workbook into a staging deliverables directory.

Safety contract:
- Dry-run by default; writes only with explicit --execute.
- Refuses the real formal deliverables directory unless BOTH --allow-real-deliverables and matching hash locks are given.
- Merges sheets into the existing supplementary annex workbook (keeps root xlsx count = 7 and 15-core sheet names/order unchanged).
- Preserves manifest 文件类别 column verbatim; recomputes size and SHA256 and rewrites manifest atomically OUTSIDE deliverables dir.
- Rolls back target workbook and manifest bytes in memory on any failure; runs p10_1231 run_full_acceptance after merge.
"""
from __future__ import annotations

import argparse
import csv
import hashlib
import os
import sys
from copy import copy
from pathlib import Path

SUPP_ANNEX_NAME = "全国居民政策诉求数据质量与样本代表性评估_补充研究附表.xlsx"
CORE15_NAME = "全国居民政策诉求数据质量与样本代表性评估_研究附表_15张工作表.xlsx"
MANIFEST_NAME = "交付文件清单与SHA256.csv"
DEFAULT_FORMAL_PATH = Path(r"E:\居民政治诉求分析AGENT\02_ACTIVE\phase10_2026_research\deliverables")

EXPECTED_CORE15 = [
    "01 城市数据总览", "02 城市年度分布", "03 城市月度分布", "04 数据连续性",
    "05 城市样本集中度", "06 人口规模匹配", "07 数据异常清单", "08 异地数据检测",
    "09 数据重复情况", "10 内容质量", "11 诉求结构异常", "12 数据来源档案",
    "13 城市影响程度", "14 样本适用性", "15 问题复核记录",
]


def sha256_file(p: str | Path) -> str:
    h = hashlib.sha256()
    with open(p, "rb") as f:
        for chunk in iter(lambda: f.read(4 * 1024 * 1024), b""):
            h.update(chunk)
    return h.hexdigest()


def _load_module_local():
    here = Path(__file__).resolve().parent
    if str(here) not in sys.path:
        sys.path.insert(0, str(here))
    import p10_1231_delivery_acceptance_verify as acc
    return acc


def _read_manifest_rows(mpath: Path) -> list[dict]:
    with open(mpath, "r", encoding="utf-8-sig", newline="") as f:
        rows = list(csv.DictReader(f))
    for r in rows:
        assert set(r.keys()) >= {"相对路径", "文件类别", "大小_字节", "SHA256"}, f"unexpected manifest columns: {r.keys()}"
    return rows


def _atomic_write_bytes_in_parent(target: Path, data: bytes) -> None:
    tmp = target.parent.parent / f".tmp_merge_{os.getpid()}_{target.name}"
    try:
        with open(tmp, "wb") as f:
            f.write(data)
            f.flush()
            os.fsync(f.fileno())
        os.replace(tmp, target)
    finally:
        if tmp.exists():
            tmp.unlink()


def plan_merge(target_dir: str | Path, annex_path: str | Path) -> dict:
    import openpyxl
    root = Path(target_dir).resolve()
    ap = Path(annex_path).resolve()
    assert root.is_dir(), f"target_dir missing: {root}"
    supp = root / SUPP_ANNEX_NAME
    core15 = root / CORE15_NAME
    mpath = root / MANIFEST_NAME
    for p in (supp, core15, mpath):
        assert p.is_file(), f"required file missing: {p}"
    assert ap.is_file(), f"annex workbook missing: {ap}"

    acc = _load_module_local()
    man_pre = acc.verify_manifest_sha(root)
    assert man_pre["manifest_gate_pass"], "pre-merge manifest gate FAILED; refuse to merge onto dirty staging dir"

    wb_pre = openpyxl.load_workbook(str(supp), read_only=True)
    supp_names_before = list(wb_pre.sheetnames)
    wb_pre.close()

    wb_c = openpyxl.load_workbook(str(core15), read_only=True)
    core15_names = list(wb_c.sheetnames)
    wb_c.close()
    assert core15_names == EXPECTED_CORE15, f"15-core sheet names/order mismatch: {core15_names}"

    all_other_names = set()
    for xp in root.glob("*.xlsx"):
        wb_x = openpyxl.load_workbook(str(xp), read_only=True)
        all_other_names.update(wb_x.sheetnames)
        wb_x.close()

    wb_a = openpyxl.load_workbook(str(ap), data_only=False, read_only=False)
    a_names = list(wb_a.sheetnames)
    for s in a_names:
        assert 1 <= len(s) <= 31, f"sheet name length invalid: {s!r} ({len(s)})"
        ws = wb_a[s]
        for row in ws.iter_rows(values_only=True):
            for v in row:
                assert not (isinstance(v, str) and v.startswith("=")), f"formula cell found in sheet {s}; refuse cross-workbook formula merge"
    wb_a.close()

    overlap_all = sorted(set(a_names) & all_other_names)
    assert not overlap_all, f"annex sheet names collide with target workbooks: {overlap_all}"

    return {
        "target_dir": str(root),
        "annex_path": str(ap),
        "sheets_to_add": a_names,
        "supp_sheet_count_before": len(supp_names_before),
        "expected_supp_sheet_count_after": len(supp_names_before) + len(a_names),
        "core15_sha256_before": sha256_file(core15),
        "manifest_sha256_before": sha256_file(mpath),
        "supp_sha256_before": sha256_file(supp),
        "root_xlsx_count": len(list(root.glob("*.xlsx"))),
    }


def execute_merge(target_dir: str | Path, annex_path: str | Path, expected_plan: dict | None = None,
                  allow_real_deliverables: bool = False, formal_path: str | Path = DEFAULT_FORMAL_PATH) -> dict:
    import io
    import openpyxl

    root = Path(target_dir).resolve()
    fp = Path(formal_path).resolve()
    if root == fp and not allow_real_deliverables:
        raise PermissionError(f"refusing to write real formal deliverables without explicit allow_real_deliverables=True: {root}")
    assert root.name != "deliverables" or root != fp, f"unexpected real deliverables path: {root}"

    plan = plan_merge(root, annex_path)
    if expected_plan is not None:
        assert plan["supp_sha256_before"] == expected_plan["supp_sha256_before"], "target supplementary workbook changed since dry-run plan"
        assert plan["manifest_sha256_before"] == expected_plan["manifest_sha256_before"], "target manifest changed since dry-run plan"

    supp = root / SUPP_ANNEX_NAME
    core15 = root / CORE15_NAME
    mpath = root / MANIFEST_NAME
    orig_supp_bytes = supp.read_bytes()
    orig_mpath_bytes = mpath.read_bytes()
    manifest_rows = _read_manifest_rows(mpath)
    rel_set_before = sorted(r["相对路径"].replace("\\", "/") for r in manifest_rows)
    cat_map = {r["相对路径"].replace("\\", "/"): r["文件类别"] for r in manifest_rows}

    try:
        wb_src = openpyxl.load_workbook(str(Path(annex_path).resolve()), data_only=False)
        wb_dst = openpyxl.load_workbook(supp)
        for s in plan["sheets_to_add"]:
            assert s not in wb_dst.sheetnames, f"sheet already exists: {s}"
            ws_s = wb_src[s]
            ws_d = wb_dst.create_sheet(title=s)
            for col_letter, dim in ws_s.column_dimensions.items():
                if dim.width:
                    ws_d.column_dimensions[col_letter].width = dim.width
            for row in ws_s.iter_rows():
                for cell in row:
                    nc = ws_d.cell(row=cell.row, column=cell.column, value=cell.value)
                    if cell.has_style:
                        nc.font = copy(cell.font)
                        nc.fill = copy(cell.fill)
                        nc.border = copy(cell.border)
                        nc.alignment = copy(cell.alignment)
                        nc.number_format = cell.number_format
            if ws_s.freeze_panes:
                ws_d.freeze_panes = ws_s.freeze_panes
        wb_src.close()

        buf = io.BytesIO()
        wb_dst.save(buf)
        wb_dst.close()
        new_xlsx_bytes = buf.getvalue()

        _atomic_write_bytes_in_parent(supp, new_xlsx_bytes)

        assert sha256_file(core15) == plan["core15_sha256_before"], "15-core workbook sha changed unexpectedly"

        # Recompute size & sha256 for all existing manifest paths; set of files must not change
        for r in manifest_rows:
            rel = r["相对路径"].replace("\\", "/")
            full = root / rel
            assert full.is_file(), f"file listed in manifest disappeared: {rel}"
            r["相对路径"] = rel
            r["大小_字节"] = full.stat().st_size
            r["SHA256"] = sha256_file(full)
        manifest_rows.sort(key=lambda r: r["相对路径"])
        assert sorted(r["相对路径"] for r in manifest_rows) == rel_set_before, "manifest relative path set changed"
        assert all(cat_map.get(r["相对路径"]) is not None for r in manifest_rows)

        import csv as _csv
        m_buf = io.StringIO(newline="")
        w = _csv.DictWriter(m_buf, fieldnames=["相对路径", "文件类别", "大小_字节", "SHA256"])
        w.writeheader()
        w.writerows(manifest_rows)
        m_bytes = m_buf.getvalue().encode("utf-8-sig")
        _atomic_write_bytes_in_parent(mpath, m_bytes)

        acc = _load_module_local()
        acc_res = acc.run_full_acceptance(root)
        assert acc_res["all_acceptance_gates_pass"] is True

        wb_chk = openpyxl.load_workbook(str(supp), read_only=True)
        after_names = list(wb_chk.sheetnames)
        wb_chk.close()
        assert after_names[-len(plan["sheets_to_add"]):] == plan["sheets_to_add"]
        assert len(list(root.glob("*.xlsx"))) == plan["root_xlsx_count"] == 7

        return {
            "executed": True,
            "all_acceptance_gates_pass": True,
            "supp_sheet_count_before": plan["supp_sheet_count_before"],
            "supp_sheet_count_after": len(after_names),
            "merged_sheet_names": plan["sheets_to_add"],
            "core15_unchanged_sha256": sha256_file(core15),
            "supp_sha256_after": sha256_file(supp),
            "manifest_sha256_after": sha256_file(mpath),
        }
    except Exception:
        _atomic_write_bytes_in_parent(supp, orig_supp_bytes)
        _atomic_write_bytes_in_parent(mpath, orig_mpath_bytes)
        raise


def main(argv: list[str]) -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--target-dir", required=True)
    ap.add_argument("--annex", required=True)
    ap.add_argument("--execute", action="store_true")
    ap.add_argument("--allow-real-deliverables", action="store_true")
    ap.add_argument("--formal-path", default=str(DEFAULT_FORMAL_PATH))
    args = ap.parse_args(argv[1:])

    plan = plan_merge(args.target_dir, args.annex)
    if not args.execute:
        print("DRY_RUN_PLAN_OK " + __import__("json").dumps(plan, ensure_ascii=False))
        return 0
    res = execute_merge(args.target_dir, args.annex, expected_plan=plan,
                        allow_real_deliverables=args.allow_real_deliverables, formal_path=args.formal_path)
    print("MERGE_EXECUTED_OK " + __import__("json").dumps(res, ensure_ascii=False))
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv))
