# -*- coding: utf-8 -*-
"""Phase 10 12-30 unified snapshot input manifest & candidate deliverables copy PLAN (no implicit side effects).

- build_unified_input_manifest(...) hashes and validates every declared input asset, records parquet metadata row counts
  (metadata-only reads, zero row loading for large parquet), and writes manifest ONLY to a brand-new snapshot directory.
- build_candidate_dataset_plan(ref_dir) returns explicit (source_relpath, dest_relpath, description) entries for 12-30
  independent candidate datasets; V8 production and V9-only superseded files are never silently substituted for V10.
- execute_candidate_dataset_copy(plan, target_candidate_dir) refuses to write into any directory whose resolved path
  equals or contains an existing sealed 'deliverables' root (call only into a NEW candidate staging dir on 12-30).
"""
from __future__ import annotations

import csv
import hashlib
import json
import os
from pathlib import Path


def sha256_file(p: str | Path) -> str:
    h = hashlib.sha256()
    with open(p, "rb") as f:
        for chunk in iter(lambda: f.read(4 * 1024 * 1024), b""):
            h.update(chunk)
    return h.hexdigest()


def inspect_asset(p: str | Path) -> dict:
    p = Path(p)
    if not p.is_file():
        raise FileNotFoundError(str(p))
    sz = p.stat().st_size
    assert sz > 0, f"empty input asset: {p}"
    assert not p.is_symlink(), f"symlink not allowed as formal snapshot input: {p}"
    ext = p.suffix.lower()
    info = {"path": str(p.resolve()), "size_bytes": int(sz), "sha256": sha256_file(p), "ext": ext}
    if ext == ".parquet":
        import pyarrow.parquet as pq
        pf = pq.ParquetFile(str(p))
        info["num_rows"] = int(pf.metadata.num_rows)
        assert info["num_rows"] > 0, f"parquet has 0 rows: {p}"
        info["num_cols"] = len(pf.schema_arrow.names)
    elif ext == ".csv":
        with open(p, encoding="utf-8-sig", newline="") as f:
            r = csv.reader(f)
            hdr = next(r, None)
            assert hdr, f"CSV missing header: {p}"
            n = sum(1 for _ in r)
        info["num_rows"] = int(n)
        info["num_cols"] = len(hdr)
        assert info["num_cols"] > 0
    elif ext == ".json":
        obj = json.loads(p.read_text(encoding="utf-8"))
        info["json_top_type"] = type(obj).__name__
    elif ext in (".xlsx", ".docx"):
        import zipfile
        assert zipfile.is_zipfile(p), f"not valid OOXML zip: {p}"
    return info


def build_unified_input_manifest(input_paths: dict[str, str | Path], out_snapshot_dir: str | Path, extra_meta: dict | None = None) -> dict:
    """Write unified input manifest into a NEW directory (must not exist or must be empty)."""
    out_dir = Path(out_snapshot_dir)
    if out_dir.exists() and any(out_dir.iterdir()):
        raise ValueError(f"refuse to overwrite non-empty snapshot dir: {out_dir}")
    if "deliverables" in [part.lower() for part in out_dir.resolve().parts]:
        raise ValueError(f"unified snapshot working manifest must NOT be written inside deliverables: {out_dir}")
    out_dir.mkdir(parents=True, exist_ok=True)

    assets = {}
    for k, p in sorted(input_paths.items()):
        assert "/" not in k and "\\" not in k, f"manifest key must be simple identifier: {k}"
        assets[k] = inspect_asset(p)

    # Cross-asset integrity assertions when V10 / V21E keys present
    if "sixdim_v10_report_json" in assets:
        v10r = json.loads(Path(assets["sixdim_v10_report_json"]["path"]).read_text(encoding="utf-8"))
        assert v10r["hard_gates_all_zero"] is True and v10r["hard_gates"]["size_columns_cell_changes_vs_v8"] == 0
    if "sixdim_v10_master_csv" in assets:
        assert assets["sixdim_v10_master_csv"].get("num_rows") == 289 and assets["sixdim_v10_master_csv"].get("num_cols") == 52
    if "ext329_master_csv" in assets:
        assert assets["ext329_master_csv"].get("num_rows") == 329 and assets["ext329_master_csv"].get("num_cols") == 52

    import time
    man = {
        "built_at_utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
        "purpose": "Phase 10 12-30 unified single-snapshot input manifest (independent candidate; no production/Tencent/frontend changes)",
        "assets": assets,
        "extra_meta": extra_meta or {},
    }
    mp = out_dir / "unified_1230_input_manifest.json"
    mp.write_text(json.dumps(man, ensure_ascii=False, indent=2), encoding="utf-8")
    sha_p = out_dir / "unified_1230_input_manifest.sha256"
    sha_p.write_text(sha256_file(mp) + "\n", encoding="utf-8")
    return man


def build_candidate_dataset_plan(ref_dir: str | Path) -> list[tuple[str, str, str]]:
    """Return (absolute_source_path, dest_filename_in_candidate_dir, description) for 12-30 candidate data assets.

    All entries are independent research candidates; production V2 flags preserved alongside V2.1E sensitivity;
    V10 289 and ext329 supersede V9 in candidate package (V9 remains on disk untouched).
    """
    ref = Path(ref_dir)
    specs = [
        ("dedupe_v2/v2_all_records_flags.parquet", "01_去重V2_原始全集标记表_4582548行.parquet", "V2原始全集标记（守恒基线，未删原始行）"),
        ("dedupe_v2/v2_representatives.parquet", "02_去重V2_代表记录集_2667222行.parquet", "V2高置信代表记录集"),
        ("dedupe_v2/v2_duplicate_mapping.parquet", "03_去重V2_非代表重复映射表_1915326行.parquet", "V2非代表→代表映射"),
        ("dedupe_v2/v2_uncertain_records.parquet", "04_去重V2_不确定记录保留表_54823行.parquet", "不确定记录100%保留表"),
        ("geo_candidates_v2/geo_289_caliber_candidates.parquet", "13_地域_现有289口径候选数据集.parquet", "289地域候选口径"),
        ("geo_candidates_v2/geo_extended_caliber_candidates.parquet", "14_地域_扩展329单位口径候选数据集.parquet", "扩展329地域候选口径"),
        ("geo_candidates_v2/geo_45_units_assignment_benefit.csv", "15_地域_45个可映射单位归位收益明细.csv", "45=40非289+5已在289单位归位明细"),
        ("geo_candidates_v2/geo_extended_registry_329_candidates.csv", "16_地域_扩展329候选城市名单.csv", "329候选城市名单"),
        ("geo_candidates_v2/geo_unassigned_residual_records.parquet", "17_地域_未归位残余520条记录保留表.parquet", "残余未归位记录保留表"),
        ("geo_candidates_v2/geo_misassigned_city_correction_candidates.parquet", "18_地域_异地归属修正候选与质量标记表.parquet", "异地修正候选（原归属未强改）"),
        # Six-dim V11 candidate (V11 is main six-dim research candidate for 12-30; V10 retained on disk as intermediate only)
        ("sixdim_v11/city_master_v11_candidate.csv", "19_六维_V11主候选底表_289城52列接口一致.csv", "V11六维主候选底表（52列与V8一致，V8非空零改动，六维全齐116城）"),
        ("sixdim_v11/city_master_v11_candidate.parquet", "20_六维_V11主候选底表_289城52列接口一致.parquet", "V11六维主候选底表Parquet版"),
        ("sixdim_v11/v11_m_fill_evidence.csv", "21_六维_V11补录证据明细.csv", "V11人口M值同年配对补录官方证据明细"),
        ("sixdim_v11/city_master_ext329_sixdim_candidate.csv", "22_六维_扩展329六维研究候选底表.csv", "扩展329单位六维底表（官方6位adcode，规模不代理填充）"),
        ("sixdim_v10/ext329_city_scope_flags.csv", "23_六维_扩展329城市范围与口径标记.csv", "扩展329原EXT_键与官方adcode对照及覆盖标记"),
        ("sixdim_v11/v11_m_cutpoint_sensitivity_compare.csv", "24_六维_V11冻结切点与探索性切点敏感性对比.csv", "冻结切点vs探索性切点逐城M标签对比"),
        # V2.1E sensitivity mapping (compact parquet with rid_idx/message_id/unit & 3 flags)
        ("dedupe_v2_1_e_candidate/v2_1e_representation_mapping.parquet", "25_去重V2.1E_代表选择敏感性映射_不变V21单元划分.parquet", "V2.1E同单元elig优先代表映射（2026 elig恢复与V2一致的129,223）"),
    ]
    out = []
    for i, (s, d, desc) in enumerate(specs, start=1):
        clean_d = f"{i:02d}_" + d.split("_", 1)[1] if "_" in d else f"{i:02d}_{d}"
        out.append((str(ref / s), clean_d, desc))
    return out


def execute_candidate_dataset_copy(plan: list[tuple[str, str, str]], target_candidate_dir: str | Path, deliverables_root_forbidden: str | Path, boundary_notes: list[str] | None = None) -> dict:
    """Execute plan into a fresh/empty candidate staging dir OUTSIDE forbidden deliverables root (only csv/parquet/md)."""
    tgt = Path(target_candidate_dir).resolve()
    forb = Path(deliverables_root_forbidden).resolve()
    if tgt == forb or forb in tgt.parents:
        raise ValueError(f"refuse to write candidate staging into deliverables root: {tgt}")
    if tgt.exists() and any(tgt.iterdir()):
        raise ValueError(f"target candidate dir must be empty/new to avoid mixing versions: {tgt}")
    tgt.mkdir(parents=True, exist_ok=True)

    import shutil
    import pyarrow.parquet as pq
    out_rows = []
    for src_s, dst_name, desc in plan:
        src = Path(src_s)
        if not src.is_file():
            raise FileNotFoundError(str(src))
        assert dst_name.lower().endswith((".csv", ".parquet")), f"only csv/parquet allowed in candidate data dir: {dst_name}"
        dst = tgt / dst_name
        shutil.copy2(src, dst)
        sha_src = sha256_file(src)
        sha_dst = sha256_file(dst)
        assert sha_src == sha_dst, f"copy sha mismatch {dst_name}"
        if dst.suffix.lower() == ".parquet":
            info = f"{int(pq.ParquetFile(str(dst)).metadata.num_rows):,} 行"
        else:
            with open(dst, encoding="utf-8-sig", newline="") as f:
                r = csv.reader(f)
                next(r, None)
                info = f"{sum(1 for _ in r):,} 行(CSV)"
        out_rows.append({"文件名": dst_name, "规模": info, "大小_字节": dst.stat().st_size, "SHA256": sha_dst, "说明": desc})

    mcsv = tgt / "00_独立候选数据集清单.csv"
    with open(mcsv, "w", encoding="utf-8-sig", newline="") as f:
        w = csv.DictWriter(f, fieldnames=["文件名", "规模", "大小_字节", "SHA256", "说明"])
        w.writeheader()
        w.writerows(out_rows)

    md = ["# 独立候选数据集清单与使用边界说明", "", "全部为独立研究候选成果，未改动腾讯云前端/容器/生产库/线上V8底表/原始历史库；未经甲方书面发布确认不得替换线上口径。", ""]
    if boundary_notes:
        md += ["## 关键口径与核验说明", ""] + [f"- {n}" for n in boundary_notes] + [""]
    md += ["## 文件清单（SHA256 逐文件核验一致）", ""]
    for r in out_rows:
        md.append(f"- `{r['文件名']}`（{r['规模']}）：SHA256 `{r['SHA256']}` — {r['说明']}")
    (tgt / "00_独立候选数据集清单与使用边界说明.md").write_text("\n".join(md), encoding="utf-8")

    return {"dir": str(tgt), "data_files_written": len(out_rows), "manifest_csv": str(mcsv), "total_bytes": sum(r["大小_字节"] for r in out_rows)}
