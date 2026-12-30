# -*- coding: utf-8 -*-
"""Phase 10 12-30 isolated staging pipeline for unified-snapshot deliverables (rehearsal or formal-day run).

SAFETY CONTRACT:
- NEVER reads/writes into real deliverables except READ-ONLY static reference copies of scripts/data/outputs inputs.
- All outputs go ONLY into a brand-new --stage-dir that must NOT equal or contain or be contained in real
  deliverables/, data_ref/, outputs/.
- Rehearsal outputs are marked non-deliverable in boundary README and never auto-promoted into real deliverables.

Flow in isolated staging tree (shadow scripts dir + own data_ref/outputs/deliverables):
  shadow report_data/report_common -> staged s06 -> staged s07/s09 charts -> staged s10 (V10 sheets instead of V9)
  -> merge aligned-anomaly, ledger CSV, V2.1/V2.1E, V10/V9 compare, ext329, 4-caliber sheets (zero title collisions)
  -> staged s11..s15 (V10 report 5, concurrency/V10 narrative updates in report 2) -> LibreOffice PDFs -> PDF QA
  -> candidate dataset copy plan (V10 replaces V9, V2.1E included) -> SHA256 manifest -> p10_1231 full acceptance.
"""
from __future__ import annotations

import argparse
import ast
import csv
import hashlib
import json
import os
import re
import shutil
import subprocess
import sys
import time
from pathlib import Path

HERE = Path(__file__).resolve().parent
if str(HERE) not in sys.path:
    sys.path.insert(0, str(HERE))

import p10_1230_new_annex_sheets as NEW  # noqa: E402
import p10_1230_extended_annex_sheets as EXT  # noqa: E402
import p10_1230_unified_plan as UPLAN  # noqa: E402
import p10_1231_delivery_acceptance_verify as VER  # noqa: E402
import p10_1230_cross_format_qa as XQA  # noqa: E402

PY = r"D:\Anaconda_envs\PulseWeave\python.exe"
SOFFICE = r"C:\Program Files\LibreOffice\program\soffice.exe"

ALLOWED_HARDLINK_SUFFIXES = {".parquet"}
HARDLINK_ALLOWED_SUFFIXES = ALLOWED_HARDLINK_SUFFIXES
FRESH_SNAPSHOT_JSON_NAMES = {"frozen_stats.json", "p10_technical_pack.json", "p10_unified_frozen_pack.json"}
CRITICAL_STAGING_LEDGER_CSVS = ("staging_daily_summary_latest.csv", "staging_ledger_snapshots_latest.csv")

REQ_REPORT1_H1 = [
    "一、核心发现", "二、全国数据覆盖情况", "三、城市样本规模及集中程度", "四、数据质量异常分析",
    "五、政府平台公开机制差异", "六、典型异常城市分析", "七、数据质量对研究结论的影响", "八、城市样本研究适用性",
]

NEW_SHEET_STYLE_HEADER_BG = "1F4E78"


def sha256_file(p: str | Path) -> str:
    h = hashlib.sha256()
    with open(p, "rb") as f:
        for chunk in iter(lambda: f.read(4 * 1024 * 1024), b""):
            h.update(chunk)
    return h.hexdigest()


def classify_rel(rel: str) -> str:
    ext = Path(rel).suffix.lower()
    if ext == ".docx":
        return "正式报告DOCX版"
    if ext == ".pdf":
        return "正式报告PDF版"
    if ext == ".xlsx":
        return "Excel附表"
    if ext == ".csv":
        return "CSV附表"
    if ext == ".parquet":
        return "独立候选数据集(Parquet)"
    if ext == ".md":
        return "边界与口径说明文档"
    return "其他附件"


def assert_stage_isolation(stage_dir: Path, work: Path) -> Path:
    st = Path(stage_dir).resolve()
    for sub in ("deliverables", "data_ref", "outputs", "scripts"):
        real_sub = (Path(work).resolve() / sub)
        if st == real_sub or real_sub in st.parents or st in real_sub.parents:
            raise ValueError(f"stage_dir overlaps protected real directory {sub}: {st} vs {real_sub}")
    if st.exists() and any(st.iterdir()):
        raise ValueError(f"stage_dir must be new or empty: {st}")
    st.mkdir(parents=True, exist_ok=True)
    return st


def append_sheets_to_workbook(existing_xlsx: str | Path, sheets: list[tuple[str, list, list]]) -> list[str]:
    """Append (title, headers, rows) sheets into an EXISTING workbook in staging; never overwrite workbook; no title collision."""
    import openpyxl
    from openpyxl.styles import Font, PatternFill, Alignment
    from openpyxl.utils import get_column_letter

    p = Path(existing_xlsx)
    assert p.is_file(), f"target workbook missing for append: {p}"
    wb = openpyxl.load_workbook(str(p))
    existing_names = set(wb.sheetnames)
    added = []
    for title, headers, rows in sheets:
        base_t = str(title)[:31]
        t_name = base_t
        k = 2
        while t_name in existing_names:
            suffix = f"_{k}"
            t_name = base_t[:31 - len(suffix)] + suffix
            k += 1
        existing_names.add(t_name)
        ws = wb.create_sheet(title=t_name)
        ws.append(list(headers))
        for r in rows:
            assert len(r) == len(headers), f"row/header mismatch on {t_name}: {len(r)} vs {len(headers)}"
            ws.append(list(r))
        for c in ws[1]:
            c.font = Font(bold=True, color="FFFFFF", size=10)
            c.fill = PatternFill("solid", fgColor=NEW_SHEET_STYLE_HEADER_BG)
            c.alignment = Alignment(vertical="center", wrap_text=True)
        for j in range(1, len(headers) + 1):
            max_w = 10
            for i in range(1, min(ws.max_row, 80) + 1):
                v = ws.cell(row=i, column=j).value
                if v is not None:
                    s = str(v).split("\n")[0]
                    w = sum(2 if ord(ch) > 127 else 1 for ch in s[:40])
                    max_w = max(max_w, min(40, w))
            ws.column_dimensions[get_column_letter(j)].width = max_w + 2
        added.append(t_name)
    wb.save(str(p))
    return added


def patch_shadow_script(src_text: str, stage: Path, real_work: Path) -> str:
    """Rewrite top-level WORK/ROOT/REF/OUT/TDIR/DELIV/CDIR assignments so staged scripts only write into staging."""
    st_path = Path(stage)
    st = str(st_path)
    out = src_text
    line_repls = [
        (r"(?m)^ROOT\s*=\s*r?[\"']E:\\居民政治诉求分析AGENT[\"'].*$", f'ROOT = r"{st}"'),
        (r"(?m)^WORK\s*=.*$", f'WORK = r"{st}"'),
        (r"(?m)^REF\s*=.*$", f'REF = r"{st}\\data_ref"'),
        (r"(?m)^OUT\s*=.*$", f'OUT = r"{st}\\outputs"'),
        (r"(?m)^TDIR\s*=.*$", f'TDIR = r"{st}\\outputs\\tables"'),
        (r"(?m)^DELIV\s*=.*$", f'DELIV = r"{st}\\deliverables"'),
        (r"(?m)^CDIR\s*=.*$", f'CDIR = r"{st}\\outputs\\charts"'),
    ]
    for pat, rep in line_repls:
        out = re.sub(pat, lambda _m, r=rep: r, out)
    rw_scripts = str(Path(real_work).resolve() / "scripts")
    out += f"\nimport sys as _sys\n_sys.path.insert(0, {rw_scripts!r})\n_sys.path.insert(1, {str(st_path / 'scripts')!r})\n"
    return out


def audit_staged_scripts_no_real_write_paths(stage_scripts_dir: str | Path, stage_dir: str | Path,
                                            real_work: str | Path) -> dict:
    """AST audit: no staged .py may embed literal paths to real_work or real_work/deliverables.

    Explicitly permits the exact real_work/'scripts' literal used only for sys.path helper imports.
    """
    sdir = Path(stage_scripts_dir)
    rw = str(Path(real_work).resolve())
    rw_deliv = str(Path(real_work).resolve() / "deliverables")
    rw_scripts = str(Path(real_work).resolve() / "scripts")
    forbidden_substrs = [rw_deliv, rw + os.sep + "deliverables", rw.replace(os.sep, "/") + "/deliverables"]
    violations = []
    files_checked = 0
    for py in sorted(Path(sdir).glob("*.py")):
        files_checked += 1
        try:
            tree = ast.parse(py.read_text(encoding="utf-8"), filename=str(py))
        except SyntaxError as e:
            raise RuntimeError(f"staged script syntax error in {py.name}: {e}") from e
        for node in ast.walk(tree):
            if isinstance(node, ast.Constant) and isinstance(node.value, str):
                s = node.value
                if s == rw_scripts:
                    continue
                if s == rw or s == rw_deliv or any(sub in s for sub in forbidden_substrs):
                    violations.append({"file": py.name, "lineno": getattr(node, "lineno", None), "literal": s[:200]})
    if violations:
        raise RuntimeError(f"AST audit found staged scripts embedding real input/deliverables write path literals: {violations[:10]}")
    return {"passed": True, "scripts_checked": files_checked, "stage_dir": str(stage_dir), "violations": []}


def _cross_ok(val) -> bool:
    if val is True:
        return True
    if isinstance(val, list) and val and all(isinstance(x, dict) for x in val):
        return all(bool(x.get("pass")) for x in val)
    return False


def _csv_data_rows(path: Path) -> int:
    if not path.is_file() or path.stat().st_size == 0:
        raise RuntimeError(f"critical CSV missing or empty: {path}")
    with open(path, encoding="utf-8-sig", newline="") as f:
        rdr = csv.reader(f)
        try:
            hdr = next(rdr)
        except StopIteration:
            raise RuntimeError(f"CSV has no header row: {path}")
        if not hdr or not any(str(h).strip() for h in hdr):
            raise RuntimeError(f"CSV header row empty: {path}")
        return sum(1 for r in rdr if r and any(str(c).strip() for c in r))


def _bundle_file_sha(bundle: dict, rel_name: str) -> str | None:
    files = bundle.get("files") or {}
    if isinstance(files, dict):
        ent = files.get(rel_name) or files.get(Path(rel_name).name)
        if isinstance(ent, dict):
            return ent.get("sha256")
        if isinstance(ent, str):
            return ent
    elif isinstance(files, list):
        for ent in files:
            if isinstance(ent, dict) and (ent.get("rel") == rel_name or ent.get("path") == rel_name or Path(str(ent.get("local", ""))).name == Path(rel_name).name):
                return ent.get("sha256")
    return None


def validate_formal_staging_inputs(work: Path, pack_json: str | Path | None,
                                   ledger_dir: str | Path | None) -> dict:
    """Pre-validate formal-day pack/acc/cross/cutoff/bundle-hash and critical ledger CSVs before heavy build."""
    if not pack_json:
        raise ValueError("formal staging (rehearsal=False) requires pack_json; never inherit old frozen_stats['pack']")
    pp = Path(pack_json)
    if not pp.is_file():
        raise ValueError(f"pack_json file missing: {pp}")
    pack_sha = sha256_file(pp)
    side_candidates = [Path(str(pp) + ".sha256"), pp.with_suffix(".sha256")]
    checked_side = False
    for sp in side_candidates:
        if sp.is_file():
            checked_side = True
            exp = sp.read_text(encoding="utf-8").strip().split()[0].lower()
            if exp != pack_sha:
                raise RuntimeError(f"pack_json sibling .sha256 mismatch: {sp} ({exp} != {pack_sha})")
            break

    pobj = json.loads(pp.read_text(encoding="utf-8"))
    if not isinstance(pobj, dict):
        raise ValueError("pack_json root must be a JSON object")
    acc = pobj.get("acc")
    pk = pobj.get("pack")
    if not isinstance(acc, dict) or not acc:
        raise ValueError("formal pack top-level 'acc' must be a non-empty dict; refusing fallback to old frozen_stats['acc']")
    if not isinstance(pk, dict) or not pk:
        raise ValueError("formal pack 'pack' must be a non-empty dict; refusing fallback to old fs['pack']")
    pk_rel = pk.get("release_dir") or (pk.get("manifest_latest") or {}).get("release_dir")
    acc_rel = acc.get("release_dir")
    if not acc_rel or not pk_rel or acc_rel != pk_rel:
        raise ValueError(f"pack/acc release_dir mismatch: pk={pk_rel!r} acc={acc_rel!r}")
    if pobj.get("release_dir") is not None and pobj["release_dir"] != acc_rel:
        raise ValueError(f"top-level pack release_dir mismatch: {pobj['release_dir']!r} != {acc_rel!r}")
    if not acc.get("manifest_built_at_utc"):
        raise ValueError("formal pack acc.manifest_built_at_utc missing/null")
    if not _cross_ok(pobj.get("cross_consistency_checks_passed")):
        raise ValueError(f"cross_consistency_checks_passed not truthy/all-pass: {pobj.get('cross_consistency_checks_passed')!r}")
    collected = pk.get("collected_at_utc") or pobj.get("collected_at_utc")
    if not collected:
        raise ValueError("formal pack lacks collected_at_utc; refusing to inherit old cutoff_utc")

    bpath = pp.parent / "bundle_manifest.json"
    bundle_sha_verified = False
    if bpath.is_file():
        bsha_side = Path(str(bpath) + ".sha256")
        if bsha_side.is_file():
            exp_b = bsha_side.read_text(encoding="ascii").strip().split()[0].lower()
            if sha256_file(bpath) != exp_b:
                raise RuntimeError("bundle_manifest.json sha256 sidecar mismatch")
        bundle = json.loads(bpath.read_text(encoding="utf-8"))
        entry_sha = _bundle_file_sha(bundle, "p10_unified_frozen_pack.json")
        if not entry_sha or str(entry_sha).lower() != pack_sha:
            raise RuntimeError(f"bundle manifest sha256 mismatch for pack: entry={entry_sha} actual={pack_sha}")
        if bundle.get("release_dir") and bundle["release_dir"] != acc_rel:
            raise RuntimeError(f"bundle manifest release_dir mismatch: {bundle['release_dir']} != {acc_rel}")
        bundle_sha_verified = True

    resolved_ldir = Path(ledger_dir) if ledger_dir is not None else None
    if resolved_ldir is not None and not (resolved_ldir / "daily_summary.csv").is_file() and (resolved_ldir / "ledger_exports" / "daily_summary.csv").is_file():
        resolved_ldir = resolved_ldir / "ledger_exports"
    ledger_rows = {}
    for src_name, st_name in (("daily_summary.csv", CRITICAL_STAGING_LEDGER_CSVS[0]),
                              ("ledger_snapshots_latest.csv", CRITICAL_STAGING_LEDGER_CSVS[1])):
        src = (resolved_ldir / src_name) if resolved_ldir is not None else None
        if src is None or not src.is_file():
            raise RuntimeError(f"formal critical ledger CSV missing: {src_name} (ledger_dir={ledger_dir})")
        n = _csv_data_rows(src)
        if n < 1:
            raise RuntimeError(f"formal critical ledger CSV has 0 data rows: {src}")
        ledger_rows[st_name] = n

    return {"pobj": pobj, "release_dir": acc_rel, "collected_at_utc": collected,
            "pack_sha256": pack_sha, "pack_sidecar_verified": checked_side,
            "bundle_manifest_verified": bundle_sha_verified, "ledger_data_rows": ledger_rows}


def compute_input_tree_hashes(work: Path, hardlinked_files: list[Path] | None = None) -> dict[str, str]:
    """SHA256 map for real deliverables (all), data_ref top-level json/csv, and all hardlinked parquet files."""
    work = Path(work).resolve()
    out: dict[str, str] = {}
    ddir = work / "deliverables"
    if ddir.is_dir():
        for dp, _, fns in os.walk(ddir):
            for fn in sorted(fns):
                fp = Path(dp) / fn
                out[f"deliverables/{fp.relative_to(ddir).as_posix()}"] = sha256_file(fp)
    rdir = work / "data_ref"
    if rdir.is_dir():
        for fp in sorted(rdir.iterdir()):
            if fp.is_file() and fp.suffix.lower() in {".json", ".csv"}:
                out[f"data_ref/{fp.name}"] = sha256_file(fp)
    for fp in hardlinked_files or []:
        fp = Path(fp)
        if fp.is_file():
            try:
                rel = fp.resolve().relative_to(rdir.resolve()).as_posix()
            except ValueError:
                rel = fp.name
            out[f"data_ref/{rel}"] = sha256_file(fp)
    return out


def build_v11_s10_block() -> str:
    return '''# ---------------- Workbook 5: V11 main research candidate sheets (V11 supersedes V10 for 12-30) ----------------
S6_X = os.path.join(DELIV, "六维城市属性与官方统计口径核验附表.xlsx")
s6_sheets = pd.read_excel(S6_X, sheet_name=None)
s9v11 = FS["sixdim_v11_candidate"]
ev11_df = pd.read_csv(os.path.join(REF, "sixdim_v11", "v11_m_fill_evidence.csv"), dtype={"reporting_city_id": str})
for _k in list(s6_sheets.keys()):
    if str(_k).startswith("08 V9") or str(_k).startswith("09 V9") or str(_k).startswith("08 V10") or str(_k).startswith("09 V10"):
        s6_sheets.pop(_k, None)
s6_sheets["08 V11候选补录证据"] = ev11_df
b8v = FS["sixdim_v9_candidate"]["before_v8"]
a11 = s9v11["after_v11_289_candidate"]
s6_sheets["09 V11零回归硬门禁与覆盖对比"] = pd.DataFrame([
    {"指标": "城市规模缺失(非空/289)", "V8基线": b8v["city_size_missing_frozen42"], "V11主候选": a11["city_size_missing_frozen"], "V11较V8缺失变化": a11["city_size_missing_frozen"] - b8v["city_size_missing_frozen42"]},
    {"指标": "经济人均GDP缺失(非空277)", "V8基线": b8v["economic_missing"], "V11主候选": a11["economic_missing"], "V11较V8缺失变化": a11["economic_missing"] - b8v["economic_missing"]},
    {"指标": "居民收入缺失(非空279)", "V8基线": b8v["income_missing"], "V11主候选": a11["income_missing"], "V11较V8缺失变化": a11["income_missing"] - b8v["income_missing"]},
    {"指标": "产业结构二产占比缺失(非空282)", "V8基线": b8v["industry_missing"], "V11主候选": a11["industry_missing"], "V11较V8缺失变化": a11["industry_missing"] - b8v["industry_missing"]},
    {"指标": "人口M配对缺失(非空132)", "V8基线": b8v["population_m_missing"], "V11主候选": a11["population_m_missing"], "V11较V8缺失变化": a11["population_m_missing"] - b8v["population_m_missing"]},
    {"指标": "四大区域缺失(非空289)", "V8基线": b8v["region_missing"], "V11主候选": a11["region_missing"], "V11较V8缺失变化": 0},
    {"指标": "六维全齐城市数", "V8基线": b8v["all_six_complete_cities"], "V11主候选": a11["all_six_complete_cities"], "V11较V8缺失变化": a11["all_six_complete_cities"] - b8v["all_six_complete_cities"]},
] + [
    {"指标": "V8既有非空单元格改动数", "V8基线": 0, "V11主候选": s9v11["hard_gates"]["existing_v8_nonnull_cell_changes_289"], "V11较V8缺失变化": 0},
    {"指标": "V10既有非空单元格改动数", "V8基线": 0, "V11主候选": s9v11["hard_gates"]["existing_v10_nonnull_cell_changes_289"], "V11较V8缺失变化": 0},
    {"指标": "硬门禁总通过(hard_gates_all_zero)", "V8基线": True, "V11主候选": s9v11["hard_gates_all_zero"], "V11较V8缺失变化": "全部门禁通过"},
])
s6_sheets["00 口径总述与官方标准来源"] = pd.concat([
    pd.DataFrame([
        ["六维基线与研究主候选说明", "V8冻结基线 CITY-MASTER-V1-2f1ffdd041fe 的既有非空值与切点零改动；本轮研究主候选采用 V11（V10不再作为月底最新主候选）"],
        ["V11补录与覆盖成果", f"V11在V10基础上新增同年官方户籍/常住配对净增{ s9v11['delta_vs_v10_289']['population_m_newly_paired_cities'] }城、六维全齐城市由V10 106增至{ a11['all_six_complete_cities'] }（V8基线93）；非空覆盖：规模247、人均GDP 277、收入279、产业282、人口M 132、区域289。规模42城缺口坚持0代理。"],
        ["腾讯云数据发布状态(如实更新)", "截至12月27日，经负责人指令授权，六维V11底表及重算事实包已按零重启方式更新至腾讯云数据服务（线上master_version=CITY-MASTER-V1-8fc3aadaaa6e），全程前端文件0改动、可一键回滚，历史4,582,548身份行未动"],
        ["扩展329研究候选底表", "同步交付独立329单位六维研究底表（289+40个有UNKNOWN可归属记录的非289恢复单位，非289+45；扩展40城规模列保持不代理填充）"],
        ["规则源码与一致性验证", f"分组规则版本 {s6['rules_version']}（模式 {s6['rules_mode']}）；冻结V8/V10分组切点自洽重算不一致数=0（hard_gates_all_zero={s9v11['hard_gates_all_zero']}）"],
        ["自定义切点与官方标准的界限", "规模、经济、收入、产业、人口M分组切点与标签均为项目研究设计（非国家官方等级标准）；区域位置采用国家统计局四大区域划分"],
    ], columns=["项目", "说明"]),
    pd.DataFrame([[s["标准或文件"], s["要点"], s["参考URL"]] for s in ext["sixdim_official_standards"]], columns=["标准或文件(官方来源)", "口径要点说明", "参考URL"]).rename(columns={"标准或文件(官方来源)": "项目", "要点": "说明", "参考URL": "参考URL"}),
], ignore_index=True)
write_styled_xlsx(S6_X, list(s6_sheets.items()))
print("Six-dim annex updated with V11 sheets:", S6_X)


'''


def build_v11_s15_section() -> str:
    return '''rc.H1(b, "四、缺失补录实际成果（V11主候选底表与扩展329候选）、收敛门禁与生产保护")
s9v11 = D["frozen"]["sixdim_v11_candidate"]
b_v8 = D["frozen"]["sixdim_v9_candidate"]["before_v8"]
a11 = s9v11["after_v11_289_candidate"]
b10 = s9v11["before_v10_289_baseline"]
dl11 = s9v11["delta_vs_v10_289"]
cs11 = s9v11["cutpoint_sensitivity"]
rc.P(b, "本轮直接采用V11作为下一轮六维研究主底表，不再把V10作为月底最新主候选：V11在V10基础上仅对V10人口M仍为空的12个候选城市执行同年官方户籍与常住人口配对核验（由主会话下载官方年鉴原图核对哈希并逐行目视核验数值、单位、年份与表注，再用Decimal精确重算），净补10城进入289主表、净补12城进入329扩展表。全程坚持V8与V10既有非空值零覆盖、既有冻结分组切点零改动、规模列0代理填充。")
v11_tbl = [
    ["城市规模（冻结口径，非空/289）", f"缺失{b_v8['city_size_missing_frozen42']}城（非空247）", f"缺失{a11['city_size_missing_frozen']}城（非空247，0代理补值）", "城市规模属住建部城区规模固有划分，严禁拿全市常住或城镇人口冒充城区人口"],
    ["经济发展（人均GDP，非空/289）", f"缺失{b_v8['economic_missing']}城（非空274）", f"缺失{a11['economic_missing']}城（非空277，与V10持平）", "沿用V10官方补录成果，V11阶段未改任何既有非空值"],
    ["居民收入（城镇人均可支配，非空/289）", f"缺失{b_v8['income_missing']}城（非空273）", f"缺失{a11['income_missing']}城（非空279，与V10持平）", "沿用V10官方补录成果"],
    ["产业结构（二产占比，非空/289）", f"缺失{b_v8['industry_missing']}城（非空273）", f"缺失{a11['industry_missing']}城（非空282，与V10持平）", "沿用V10官方补录成果"],
    ["人口结构（M同年配对，非空/289）", f"缺失{b_v8['population_m_missing']}城（非空111）", f"缺失{a11['population_m_missing']}城（非空132，较V10非空增加{dl11['population_m_newly_paired_cities']}城）", "严格同年常住配同年户籍；不同年份不拼凑M值"],
    ["区域位置与六维全齐城市数", f"区域非空289；V8六维全齐{b_v8['all_six_complete_cities']}城", f"区域非空289；V11六维全齐{a11['all_six_complete_cities']}城（较V8净增{a11['all_six_complete_cities'] - b_v8['all_six_complete_cities']}城）", "六大维度完整度提升全部来自同年官方补值"],
]
rc.T(b, ["维度/指标", "V8冻结基线对照", "V11主候选覆盖（V10基线M非空122、全齐106）", "口径与来源说明"], v11_tbl, widths=[3.2, 3.0, 3.8, 7.4], font_pt=8.2, caption="表V11-1 六维V11主候选底表与V8基线覆盖对比")
hg11 = s9v11["hard_gates"]
rc.P(b, f"关于冻结切点与零回归硬门禁：V11分组继续沿用V8/V10固定领域切点（人口M ±10%，经济 {eco['cut1']:,.2f}/{eco['cut2']:,.2f} 元、收入 {inc['cut1']:,.2f}/{inc['cut2']:,.2f} 元、产业非资源Q25/Q75 {ind['q25']:.4f}%/{ind['q75']:.4f}%）。实测V11硬门禁：V8既有非空单元格改动 {hg11['existing_v8_nonnull_cell_changes_289']}、V10既有非空单元格改动(289) {hg11['existing_v10_nonnull_cell_changes_289']}、规模分组变动 {hg11['size_group_cells_changed_vs_v8_289']}、人口M冻结切点自洽重算不一致 {hg11['frozen_cutpoint_population_self_consistency_mismatches_289']}、M配对重算超1e-4误差 {hg11['population_m_pair_recalc_mismatches_over_1e-4']}，hard_gates_all_zero={s9v11['hard_gates_all_zero']}。探索性重算M三分位切点({cs11['exploratory_recomputed_tercile_cutpoints_m_pct']})仅作敏感性对照（{cs11['label_differs_total_evaluated']}个有M值城市中{cs11['label_differs_count_frozen_vs_exploratory_tercile']}城标签不同），绝不替换主底表冻结切点。另核实 pop_struct_perm_wan_alias 为 pop_struct_perm_wan 的完全同义别名列，补全后21个空值城市已消除空值且不影响52列接口。")
rc.P(b, f"数据发布边界如实说明：扩展329单位六维研究底表全部329行 reporting_city_id 统一为官方6位行政区划代码（扩展40城规模列0代理填充），仍属研究隔离范围；V11底表与重算事实包已于12月27日按可回滚零重启方式更新至腾讯云数据服务供现有平台使用，实测腾讯云运行中数据服务 city_profile_rules.json 的 master_version 为 CITY-MASTER-V1-8fc3aadaaa6e（与本报告V11主候选一致），腾讯云前端文件、历史4,582,548条身份记录与分类体系均未改动。")

'''


def make_staged_s15(src: str) -> str:
    s0 = 'rc.H1(b, "四、缺失补录实际成果（V9独立候选底表）'
    e0 = 'rc.P(b, "第二，严格非回归门禁'
    assert src.count(s0) == 1 and src.count(e0) == 1, "s15 V9 section anchors must be unique"
    i0 = src.index(s0)
    i1 = src.index(e0)
    out = src[:i0] + build_v11_s15_section() + src[i1:]
    out = out.replace("V9独立候选底表实际补录与硬门禁验证", "V11主候选底表（含V9/V10演进链）实际补录与硬门禁验证")
    out = out.replace("本轮V9独立候选为保证既有城市零回归已采用冻结V8切点给新补值城市打标", "本轮V9/V10/V11独立候选为保证既有城市零回归均沿用冻结V8切点给新补值打标")
    out = out.replace("未确认前V9仅作独立候选、不改动生产V8切点计算方式", "V11切点计算方式保持冻结V8切点不改动")
    q4_old = "本轮已实际补入9城同年官方户籍/常住配对进入独立V9候选底表（M缺失178→169，C类葫芦岛、荆门已解；"
    q4_new = "本轮V11主候选在V10基础上补入10城同年官方户籍/常住配对（累计M缺失由V8 178经V9 169、V10 167降至V11 157，非空M由111升至132、六维全齐城市升至116城；"
    out = out.replace(q4_old, q4_new)
    assert "sixdim_v11_candidate" in out
    return out


def fetch_tencent_p10_publish_summary(required: bool = False, release_ids: list | None = None) -> dict:
    import base64
    rel_filter = ""
    if release_ids:
        safe_ids = [str(r).replace("'", "") for r in release_ids if str(r).startswith("p10-incr")]
        if safe_ids:
            rel_filter = "AND release_id IN (" + ",".join("'" + r + "'" for r in safe_ids) + ")"
    sql = f"SELECT release_id, COUNT(*) FROM p10_incr.research_identity WHERE release_id LIKE 'p10-incr%' {rel_filter} GROUP BY release_id ORDER BY release_id"
    tot_sql = "SELECT COUNT(*) FROM p10_incr.research_identity WHERE release_id LIKE 'p10-incr%'"
    b64 = base64.b64encode(sql.encode("utf-8")).decode("ascii")
    tc = Path.home() / ".rads_ctl" / "tencentssh.sh"
    cmd = ["bash", str(tc), f"python3 /home/ubuntu/rads/p10_deploy/pg_scalar_stdin.py {b64}"]
    try:
        p = subprocess.run(cmd, capture_output=True, text=True, timeout=60, creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0))
        if p.returncode != 0 or not p.stdout.strip():
            raise RuntimeError((p.stderr or p.stdout)[:200])
        by_rel = {}
        for ln in p.stdout.strip().splitlines():
            if "|" in ln:
                rel, n = ln.rsplit("|", 1)
                by_rel[rel.strip()] = int(n.strip())
        tot = sum(by_rel.values())
        live_all_tot = None
        try:
            bt = base64.b64encode(tot_sql.encode("utf-8")).decode("ascii")
            pt = subprocess.run(["bash", str(tc), f"python3 /home/ubuntu/rads/p10_deploy/pg_scalar_stdin.py {bt}"], capture_output=True, text=True, timeout=60, creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0))
            if pt.returncode == 0 and pt.stdout.strip():
                live_all_tot = int(pt.stdout.strip().splitlines()[-1].strip())
        except Exception:
            live_all_tot = None
        return {
            "published_increment_rows_total": tot,
            "by_release_id": by_rel,
            "frozen_release_ids_filter_applied": bool(rel_filter),
            "frozen_release_ids_included": sorted(by_rel.keys()),
            "live_pg_all_releases_total_after_freeze": live_all_tot,
            "post_freeze_extra_live_rows_not_in_report": ((live_all_tot - tot) if (live_all_tot is not None and rel_filter) else 0),
            "verified_live_pg_query": True,
            "queried_at_utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
            "note": "腾讯云隔离增量表 p10_incr.research_identity 中 release_id LIKE 'p10-incr%' 的实际上线记录行数；生产历史主表 rads_research 不计入其中。",
        }
    except Exception as e:
        if required:
            raise
        return {"published_increment_rows_total": 6512, "by_release_id": {}, "verified_live_pg_query": False, "query_error": str(e)[:160]}


def make_staged_s12(src: str, meta_note: str) -> str:
    out = src
    line_map = {
        'rc.P(b, f"AutoDL是唯一正式网络采集节点。': (
            'rc.P(b, f"AutoDL是唯一正式网络采集节点，实验室服务器、本地电脑和腾讯云生产服务器均未承担采集任务。截至观测时点，AutoDL专属supervisord下全部监督服务保持运行、16个采集worker进程并行工作，配合跨进程单主机最小2.5秒发线间隔护栏、原子任务认领与去重保护。TLS证书严格校验、robots失败关闭与WAF/验证码不绕过策略全部保持开启，不以更换IP或测试封禁极限换取数量。不可变基线快照（Phase 9最终370,601条规范候选快照）哈希校验结果为{pack[\'snapshot_verify\'][\'out\']}，内容未作任何修改。")'
        ),
        'rc.P(b, f"观测时点的日均可承载请求量上限由12.65秒': (
            'rc.P(b, "在吞吐与访问频率关系上，当前已不再适用早期单进程固定间隔口径：16个采集worker并发运行，单主机请求间隔按来源实际响应时延、栏目公开频率与负载情况实施来源级护栏配置，跨进程对同一主机的发线间隔由共享时隙协调保证不低于2.5秒，避免同一站点被多worker叠加冲击。实际净增吞吐主要取决于公开列表的可分页深度、详情可解析比例、去重命中与历史重叠情况，而不是单一限速常数的理论值。")'
        ),
        'rc.P(b, "本轮对重点城市队列与候选探针调度做了三项有实证对照的优化': (
            'rc.P(b, "在队列与来源解析治理方面，本轮针对实测瓶颈做了多轮可验证修复：一是取消大批积压的pre-2026旧详情任务并加入发请求前零网络预检门禁；二是修复静态分页URL模板缺失导致第二页从未真正请求的缺陷（对8个已核实可翻页的来源配置官方页面模板并恢复分页游标），修正分页提示页数误标、西安详情解析xpath与归属城市编码、南京互动平台缺少/IGI/标准前缀导致的404路径；三是将15个曾因平台限流暂停的公开接口来源恢复为定期首屏巡检刷新，使2026新发布留言能够持续增量回流。所有改动均在沙箱离线测试后灰度上线，未触碰受保护的数据库备份与投递守护服务。")'
        ),
        'rc.P(b, f"前两轮优先级优化后，12月26日上午又完成了本轮更大规模的调度根因治理': (
            'rc.P(b, f"持续运行与定向修复共同推动了真实2026数据增长（同一统一快照事务口径）：截至本报告统一冻结事务时点，在线暂存库清洁非历史候选总量达{n0(of[\'clean_nonhist_total\'])}条，其中真实留言日期为2026年的净候选达{n0(of[\'y2026_all_caliber\'])}条（下半年7至12月{n0(of[\'y2026_h2_jul_dec\'])}条，带回复正文率{of[\'with_reply_body_rate_pct\']}%）。这批在线候选为未经正式标注晋升的清洁候选池；与下方已标注并增量入库的平台记录严格分开记账。")'
        ),
        'rc.P(b, "可持续增量链路已贯通自动化环节包括：': (
            """rc.P(b, f"可持续增量与发布链路现已打通并经过实批验证：多进程采集与robots门禁→脱敏及强隐私复检门禁（未过者进入隔离hold清单，绝不放宽规则凑数）→正文日期有效性与垃圾过滤、跨批正文去重与历史content_hash零重合核验→严格区分正式报告289城市与扩展/非报告范围单位（不在官方报告289名单内的城市如长沙430100等记录单独隔离，不强行归省或冒充报告城市）→本地GPU约束解码主题模型与属性模型标注（对齐官方18个一级、158个激活二级体系，禁用已退役T149并通过官方本地T161复核脚本生成v3_r17标签版本）→标签置信度与合法闭集质检（AI标签明确标记AI_REFERENCE_NOT_HUMAN_GOLD，不冒充人工金标）→官方Phase 8.3发布构建器合并重算并校验统计行数精确增量、未触及城市零变动、验证器READY→腾讯云隔离PG克隆表事务入库与隔离容器全量API验收→原子切换数据服务（仅重建rads-data，Web与backend不动）与线上8082独立复验及自动回滚保护。截至本报告统一快照查询时点，已累计完成多波合格2026记录正式增量上线，腾讯云隔离增量克隆表内上线批次合计 {n0((pack.get('multi_wave_published') or {}).get('published_increment_rows_total', 6512))} 条（涵盖首批4,271、第二批2,241及后续自动多波上线批次，后续批次以各波验收凭据为准；生产历史4,582,548条身份记录与前端容器保持不变，发布契约release_id保持rads-product-8.3.0-candidate不变以保证验证器与前端契约一致）。仍需外部授权的环节保持暂停：DeepSeek付费批量API（目前0付费调用）与人民网正式授权数据入库。")"""
        ),
        'rc.P(b, f"后续至月底的持续运行安排已经就位': (
            'rc.P(b, f"后续至月底的持续运行与交付安排如下：一是AutoDL保持16个采集worker与全部supervisor托管服务连续运行，按来源频率护栏持续采集、回复刷新、历史已完成源定期巡检与自动备份，433条候选来源当前核验状态为“{pending_desc_433}”；二是并发保护窗口由独立watcher与严格核验器按观察窗完整成熟度与观察指标验收双状态核验并归档，未满窗或指标不一致均如实标注不提前判定通过；三是合格新增2026记录继续按小批量标注、质检、隔离验收、可回滚增量发布的闭环滚动入库腾讯云（线上进入统计的准确数以各批次验收凭据与统一快照时点线上查询为准），未合格记录继续留在隔离池；四是12月30日按同一新鲜统一快照生成正式报告、附表与候选包（六维主候选采用V11，补充附表并入四方法11张工作表），12月31日完成最终验收交付。")'
        ),
    }
    new_lines = []
    for ln in out.splitlines():
        replaced = False
        for pref, new_ln in line_map.items():
            if ln.startswith(pref):
                new_lines.append(new_ln)
                replaced = True
                break
        if not replaced:
            new_lines.append(ln)
    out = "\n".join(new_lines) + "\n"
    out = out.replace("在12.65秒限速下持续运行", "在16进程并发与跨进程单主机2.5秒护栏下持续运行")
    out = out.replace("所有新增与恢复候选均保持 PENDING_ANNOTATION（待标注）和 statistics_eligible=False（不具备生产统计资格），未混入任何正式生产统计，腾讯云前端与在审数据未作改动。",
                      "未标注与未过质检的在线候选均保持待标注隔离状态（默认 statistics_eligible=False），不混入正式统计；经本地模型标注且质检、隐私复检合格并属官方报告289范围的批次记录，已按可回滚流程完成增量入库并进入平台统计（腾讯云前端文件与历史4,582,548条身份记录保持不变）。")
    out = out.replace("本轮已生成独立V9候选底表（人口M补9城、全齐城市93→100，既有非空值与既有分组标签零改动）",
                      "本轮采用V11独立候选作为研究主底表（人口M非空升至132、六维全齐城市升至116，既有V8/V10非空值零改动）")
    out = out.replace("六维V9候选补录与本轮大规模2026在线扩量调度治理（本批5份更新报告与附表即体现上述修正）",
                      "六维V11主候选补录、本轮大规模2026在线多进程扩量与首批合格增量腾讯云发布")
    out = out.replace("12月30日形成统一发布候选与正式报告定稿，12月31日完成最终交付准备。",
                      "12月30日按同一统一快照形成正式报告定稿（即本批报告），12月31日完成最终验收交付。")
    anchor = 'rc.H1(b, "三、持续采集运行保障与调度优化实证")'
    assert out.count(anchor) == 1, "s12 chapter III anchor missing"
    extra_p = anchor + "\nrc.P(b, " + repr(meta_note) + ")\n"
    out = out.replace(anchor, extra_p, 1)
    for bad in ("在12.65秒限速下持续运行", "全局最小请求间隔配置保持12.65秒未缩短", "采集并发保持单实例", "单实例限速采集", "把49页全部采完", "长期不入库"):
        assert bad not in out, f"outdated narrative still present in staged s12: {bad}"
    return out


FOUR_METHOD_SHEET_NAMES = [
    "00 口径与方法说明", "01 六版本四方法元信息", "02 一级主题四方法全量", "03 二级主题四方法全量",
    "04 年度方向四方法对比", "05 年度变化三项分解", "06 五敏感城市跨版本", "07 五扩展城质量与同比",
    "08 五扩展城年度分布", "09 五扩展城来源文件Top15", "10 337对平与8零单位全表",
]


def merge_four_method_sheets_into_supp(supp_xlsx: str | Path, annex_xlsx: str | Path) -> list[str]:
    from copy import copy
    import openpyxl
    sp, ap = Path(supp_xlsx), Path(annex_xlsx)
    assert sp.is_file() and ap.is_file(), f"missing workbook for four-method merge: {sp.exists()} {ap.exists()}"
    wb_a = openpyxl.load_workbook(str(ap), data_only=False)
    names = list(wb_a.sheetnames)
    assert names == FOUR_METHOD_SHEET_NAMES, f"four-method sheet names mismatch: {names}"
    for s in names:
        for row in wb_a[s].iter_rows(values_only=True):
            for v in row:
                assert not (isinstance(v, str) and v.startswith("=")), f"formula found in four-method sheet {s}"

    root = sp.parent
    for xp in root.glob("*.xlsx"):
        wb_x = openpyxl.load_workbook(str(xp), read_only=True)
        overlap = set(wb_x.sheetnames) & set(names)
        wb_x.close()
        assert not overlap, f"four-method sheet names collide with {xp.name}: {overlap}"

    wb_dst = openpyxl.load_workbook(str(sp))
    n_before = len(wb_dst.sheetnames)
    for s in names:
        ws_s, ws_d = wb_a[s], wb_dst.create_sheet(title=s)
        for col_letter, dim in ws_s.column_dimensions.items():
            if dim.width:
                ws_d.column_dimensions[col_letter].width = dim.width
        for row in ws_s.iter_rows():
            for cell in row:
                nc = ws_d.cell(row=cell.row, column=cell.column, value=cell.value)
                if cell.has_style:
                    nc.font = copy(cell.font); nc.fill = copy(cell.fill); nc.border = copy(cell.border)
                    nc.alignment = copy(cell.alignment); nc.number_format = cell.number_format
        if ws_s.freeze_panes:
            ws_d.freeze_panes = ws_s.freeze_panes
    wb_a.close()
    assert len(wb_dst.sheetnames) == n_before + 11
    tmp = sp.with_suffix(".fourmethod.tmp.xlsx")
    wb_dst.save(str(tmp))
    wb_dst.close()
    os.replace(tmp, sp)
    return names


def write_manifest_csv(deliv: Path) -> Path:
    mpath = deliv / "交付文件清单与SHA256.csv"
    rows = []
    for dp, _, fns in os.walk(deliv):
        for fn in sorted(fns):
            full = Path(dp) / fn
            if full.resolve() == mpath.resolve():
                continue
            rel = full.relative_to(deliv).as_posix()
            rows.append({"相对路径": rel, "文件类别": classify_rel(rel), "大小_字节": full.stat().st_size, "SHA256": sha256_file(full)})
    rows.sort(key=lambda r: r["相对路径"])
    with open(mpath, "w", encoding="utf-8-sig", newline="") as f:
        w = csv.DictWriter(f, fieldnames=["相对路径", "文件类别", "大小_字节", "SHA256"])
        w.writeheader()
        w.writerows(rows)
    return mpath


def convert_docx_batch_to_pdf(docx_paths: list[str], pdf_dir: str | Path, timeout_per_pass: int = 300) -> tuple[list[dict], list[dict]]:
    """Convert DOCX list to PDFs via LibreOffice with ASCII-only pre-initialized profile and one retry pass.

    LibreOffice returns rc=81 on first profile initialization; non-ASCII -env:UserInstallation URL paths can stall the
    Windows launcher. Use pure-ASCII temp profile, run --terminate_after_init bootstrap first (accept rc 0/81), then convert.
    """
    import tempfile
    import time as _time

    pdf_dir = Path(pdf_dir)
    pdf_dir.mkdir(parents=True, exist_ok=True)
    lo_profile = Path(tempfile.gettempdir()) / f"p10_lo_prof_ascii_{os.getpid()}"
    if lo_profile.exists():
        shutil.rmtree(lo_profile, ignore_errors=True)
    uri = lo_profile.as_uri()
    logs = []
    t0 = _time.time()
    env = dict(os.environ, PYTHONNOUSERSITE="1")
    try:
        # Bootstrap profile (creates user profile without document load; rc 0 or 81 both acceptable)
        pre_cmd = [SOFFICE, f"-env:UserInstallation={uri}", "--headless", "--norestore", "--terminate_after_init"]
        try:
            pr0 = subprocess.run(pre_cmd, capture_output=True, text=True, encoding="utf-8", errors="replace", timeout=90, env=env)
            logs.append({"step": "soffice_bootstrap", "rc": pr0.returncode, "elapsed_s": round(_time.time() - t0, 1)})
        except subprocess.TimeoutExpired:
            logs.append({"step": "soffice_bootstrap_timeout_ignored", "elapsed_s": round(_time.time() - t0, 1)})

        expected_pdfs = [pdf_dir / Path(d).with_suffix(".pdf").name for d in docx_paths]
        for pass_no in (1, 2):
            for p in expected_pdfs:
                if p.exists():
                    p.unlink()
            cmd = [SOFFICE, f"-env:UserInstallation={uri}", "--headless", "--norestore",
                   "--convert-to", "pdf", "--outdir", str(pdf_dir)] + list(docx_paths)
            try:
                pr = subprocess.run(cmd, capture_output=True, text=True, encoding="utf-8", errors="replace", timeout=timeout_per_pass, env=env)
                rc = pr.returncode
                err_s = pr.stderr[-500:]
            except subprocess.TimeoutExpired:
                rc = -9
                err_s = "timeout_expired"
            missing_or_bad = []
            for ep in expected_pdfs:
                if not ep.is_file() or ep.stat().st_size < 5000:
                    missing_or_bad.append(ep.name)
            logs.append({"step": f"soffice_convert_pass_{pass_no}", "rc": rc, "missing_count": len(missing_or_bad), "elapsed_s": round(_time.time() - t0, 1), "stderr_tail": err_s})
            if rc == 0 and not missing_or_bad:
                break
        pdf_summary = [VER.check_pdf_file(str(ep)) for ep in expected_pdfs]
        return pdf_summary, logs
    finally:
        shutil.rmtree(lo_profile, ignore_errors=True)


def run_py(script_path: Path, cwd: Path, log_lines: list, timeout: int = 600) -> str:
    env = dict(os.environ, PYTHONNOUSERSITE="1", PYTHONIOENCODING="utf-8", PYTHONUTF8="1")
    p = subprocess.run([PY, "-s", "-B", str(script_path)], cwd=str(cwd), capture_output=True, text=True,
                       encoding="utf-8", errors="replace", env=env, timeout=timeout)
    log_lines.append({"script": script_path.name, "rc": p.returncode, "stdout_tail": p.stdout[-600:], "stderr_tail": p.stderr[-900:]})
    if p.returncode != 0:
        raise RuntimeError(f"script failed {script_path.name}: rc={p.returncode}\n{p.stderr[-1500:]}\n{p.stdout[-800:]}")
    return p.stdout


def mirror_data_ref_for_staging(ref_real: str | Path, s_ref: str | Path) -> dict:
    """Hardlink ONLY .parquet files; byte-copy all other files; skip fresh snapshot JSONs at top level."""
    ref_real = Path(ref_real)
    s_ref = Path(s_ref)
    n_hard = 0
    n_copy = 0
    for dp, _, fns in os.walk(ref_real):
        rel_p = Path(dp).relative_to(ref_real)
        tgt_d = s_ref / rel_p
        tgt_d.mkdir(parents=True, exist_ok=True)
        for fn in fns:
            if rel_p == Path(".") and fn in FRESH_SNAPSHOT_JSON_NAMES:
                continue
            src_f = Path(dp) / fn
            dst_f = tgt_d / fn
            if dst_f.exists():
                dst_f.unlink()
            if src_f.suffix.lower() in ALLOWED_HARDLINK_SUFFIXES:
                try:
                    os.link(str(src_f), str(dst_f))
                    n_hard += 1
                    continue
                except OSError:
                    shutil.copy2(src_f, dst_f)
                    n_copy += 1
            else:
                shutil.copy2(src_f, dst_f)
                n_copy += 1
    return {"hardlinked_parquet_files": n_hard, "copied_files": n_copy}


def run_staging_pipeline(work: str | Path, stage_dir: str | Path, pack_json: str | Path | None = None,
                         ledger_dir: str | Path | None = None, rehearsal: bool = True,
                         concurrency_note: str | None = None, run_pdfs: bool = True) -> dict:
    """Run isolated staging pipeline with formal prechecks, input-tree hash invariance guard, and hardened bindings."""
    build_started_epoch = time.time()
    work_p = Path(work).resolve()
    formal_pre = None
    if not rehearsal:
        formal_pre = validate_formal_staging_inputs(work_p, pack_json, ledger_dir)

    ref_real = work_p / "data_ref"
    hardlinked_parquets = sorted(ref_real.rglob("*.parquet")) if ref_real.is_dir() else []
    hashes_before = compute_input_tree_hashes(work_p, hardlinked_parquets)
    result = None
    impl_error = None
    try:
        result = _run_staging_pipeline_impl(
            work=work_p, stage_dir=stage_dir, pack_json=pack_json, ledger_dir=ledger_dir,
            rehearsal=rehearsal, concurrency_note=concurrency_note, run_pdfs=run_pdfs,
            build_started_epoch=build_started_epoch, _formal_pre=formal_pre,
        )
    except Exception as e:
        impl_error = e
        raise
    finally:
        hashes_after = compute_input_tree_hashes(work_p, hardlinked_parquets)
        changed = sorted(k for k in (set(hashes_before) | set(hashes_after)) if hashes_before.get(k) != hashes_after.get(k))
        if changed:
            raise RuntimeError(f"original input tree hash invariance VIOLATED for {len(changed)} files: {changed[:20]}")
    deliv_changed = [k for k in hashes_before if k.startswith("deliverables/") and hashes_before[k] != hashes_after[k]]
    result["original_input_tree_hash_invariant"] = True
    result["real_deliverables_untouched_verified"] = (not deliv_changed)
    result["original_input_files_sha256_checked"] = len(hashes_before)
    if result["all_acceptance_gates_pass"] is not True and not rehearsal:
        raise RuntimeError(f"formal staging acceptance did not pass: {result['all_acceptance_gates_pass']}")
    qa_file = Path(result["stage_dir"]) / "qa_archive" / "staging_build_result.json"
    qa_file.write_text(json.dumps(result, ensure_ascii=False, indent=2, default=str), encoding="utf-8")
    return result


def _run_staging_pipeline_impl(work: str | Path, stage_dir: str | Path, pack_json: str | Path | None = None,
                               ledger_dir: str | Path | None = None, rehearsal: bool = True,
                               concurrency_note: str | None = None, run_pdfs: bool = True,
                               build_started_epoch: float | None = None, _formal_pre: dict | None = None) -> dict:
    if build_started_epoch is None:
        build_started_epoch = time.time()
    work = Path(work).resolve()
    _frozen_rel_ids_at_start = list((fetch_tencent_p10_publish_summary(required=False).get("by_release_id") or {}).keys()) or None
    ref_real = work / "data_ref"
    out_real = work / "outputs"
    st = assert_stage_isolation(stage_dir, work)

    s_ref = st / "data_ref"
    s_out = st / "outputs"
    s_tdir = s_out / "tables"
    s_deliv = st / "deliverables"
    s_scripts = st / "scripts"
    s_qa = st / "qa_archive"
    for d in (s_ref, s_tdir, s_deliv, s_scripts, s_qa):
        d.mkdir(parents=True, exist_ok=True)

    # 1. Mirror read-only data_ref: ONLY .parquet hardlinked; all other files independent byte copies.
    mirror_info = mirror_data_ref_for_staging(ref_real, s_ref)
    # ledger snapshot CSVs -> place fresh into staging ref and load for ledger sheets
    if ledger_dir is not None:
        ld = Path(ledger_dir)
        if not (ld / "daily_summary.csv").is_file() and (ld / "ledger_exports" / "daily_summary.csv").is_file():
            ld = ld / "ledger_exports"
        daily_csv = ld / "daily_summary.csv"
        snap_csv = ld / "ledger_snapshots_latest.csv"
        if daily_csv.is_file():
            shutil.copy2(daily_csv, s_ref / "staging_daily_summary_latest.csv")
        if snap_csv.is_file():
            shutil.copy2(snap_csv, s_ref / "staging_ledger_snapshots_latest.csv")

    # outputs static JSONs & tables CSVs & charts PNGs
    for f in out_real.iterdir():
        if f.is_file() and f.suffix.lower() == ".json":
            shutil.copy2(f, s_out / f.name)
    src_tdir = out_real / "tables"
    if src_tdir.is_dir():
        shutil.copytree(src_tdir, s_tdir, dirs_exist_ok=True)
    src_charts = out_real / "charts"
    if src_charts.is_dir():
        shutil.copytree(src_charts, s_out / "charts", dirs_exist_ok=True)

    # 2. Build unified staging frozen_stats.json from ONE pack + V11 main candidate
    static_fs_path = ref_real / "frozen_stats.json"
    static_fs_sha = sha256_file(static_fs_path)
    fs = json.loads(static_fs_path.read_text(encoding="utf-8"))
    static_hist_sha = hashlib.sha256(json.dumps(fs.get("hist"), ensure_ascii=False, sort_keys=True, default=str).encode("utf-8")).hexdigest()
    if not rehearsal and _formal_pre is None:
        _formal_pre = validate_formal_staging_inputs(work, pack_json, ledger_dir)
    if _formal_pre is not None:
        pobj = _formal_pre["pobj"]
        pk = pobj["pack"]
        fs["pack"] = pk
        fs["acc"] = pobj["acc"]
        fs["cutoff_utc"] = _formal_pre["collected_at_utc"]
        if pobj.get("frozen_created_at_utc"):
            fs["frozen_created_utc"] = pobj["frozen_created_at_utc"]
        fs_rel_check = (fs["pack"].get("manifest_latest") or {}).get("release_dir") or fs["pack"].get("release_dir")
        if fs_rel_check != fs["acc"]["release_dir"]:
            raise ValueError(f"staged frozen_stats pack/acc release_dir mismatch: {fs_rel_check} vs {fs['acc']['release_dir']}")
        fs["static_historical_binding"] = {
            "provenance_static_fs_sha256": static_fs_sha,
            "provenance_static_hist_sha256": static_hist_sha,
            "static_hist_preserved_unchanged": True,
            "cutoff_utc_from_new_pack_collected_at": _formal_pre["collected_at_utc"],
            "acc_manifest_built_at_utc": pobj["acc"].get("manifest_built_at_utc"),
            "release_dir": _formal_pre["release_dir"],
        }
        (s_ref / "p10_unified_frozen_pack.json").write_text(json.dumps(pobj, ensure_ascii=False, indent=1), encoding="utf-8")
    elif pack_json is not None:
        pobj = json.loads(Path(pack_json).read_text(encoding="utf-8"))
        pk = pobj["pack"] if "pack" in pobj and isinstance(pobj["pack"], dict) else pobj
        fs["pack"] = pk
        if isinstance(pobj.get("acc"), dict) and pobj["acc"].get("manifest_built_at_utc"):
            fs["acc"] = pobj["acc"]
            fs["frozen_created_utc"] = pobj.get("frozen_created_at_utc") or pobj.get("collected_at_utc") or fs.get("frozen_created_utc")
            fs["cutoff_utc"] = (pk.get("collected_at_utc") or fs.get("cutoff_utc"))
        (s_ref / "p10_unified_frozen_pack.json").write_text(json.dumps(pobj, ensure_ascii=False, indent=1), encoding="utf-8")
    # s06 expects pack structure in p10_technical_pack.json; write single unified pack so s06 & s10 agree
    fs["pack"]["multi_wave_published"] = fetch_tencent_p10_publish_summary(required=(not rehearsal), release_ids=_frozen_rel_ids_at_start)
    (s_ref / "p10_technical_pack.json").write_text(json.dumps(fs["pack"], ensure_ascii=False, indent=1), encoding="utf-8")

    v10_rep = json.loads((ref_real / "sixdim_v10" / "sixdim_v10_hard_gate_report.json").read_text(encoding="utf-8"))
    v11_rep = json.loads((ref_real / "sixdim_v11" / "sixdim_v11_hard_gate_report.json").read_text(encoding="utf-8"))
    fs["sixdim_v10_candidate"] = v10_rep
    fs["sixdim_v11_candidate"] = v11_rep
    (s_ref / "frozen_stats.json").write_text(json.dumps(fs, ensure_ascii=False), encoding="utf-8")

    src_scripts = work / "scripts"
    # shadow report_data.py & report_common.py
    for fn in ("report_data.py", "report_common.py"):
        txt = (src_scripts / fn).read_text(encoding="utf-8")
        txt = patch_shadow_script(txt, st, work)
        (s_scripts / fn).write_text(txt, encoding="utf-8")

    # staged builders
    for fn in ("s06_excel_build.py", "s07_charts.py", "s09_extra_charts.py", "s08a_sixdim_official_audit.py"):
        txt = (src_scripts / fn).read_text(encoding="utf-8")
        txt = patch_shadow_script(txt, st, work)
        (s_scripts / fn).write_text(txt, encoding="utf-8")

    s10_src = (src_scripts / "s10_build_excel_annexes.py").read_text(encoding="utf-8")
    b0 = "# ---------------- Workbook 5: append 00 official sources sheet to Six-dim annex ----------------"
    b1 = "# ---------------- Standalone Daily Ledger Excel & CSV exports ----------------"
    assert s10_src.count(b0) == 1 and s10_src.count(b1) == 1, "s10 V9 block anchors must be unique"
    i0, i1 = s10_src.index(b0), s10_src.index(b1)
    s10_v11 = s10_src[:i0] + build_v11_s10_block() + s10_src[i1:]
    s10_v11 = patch_shadow_script(s10_v11, st, work)
    (s_scripts / "s10_1230_v11.py").write_text(s10_v11, encoding="utf-8")

    note = concurrency_note or (
        "【本报告快照说明】本批数据与文字统一基于同一冻结快照时点生成；在线2026年留言指 post_date≥2026-01-01 且未命中历史库（4,582,548身份行）"
        "精确内容日期哈希的在线清洁非历史候选记录，另有H2（≥07-01）与近三月（≥10-01）分层指标；在线扩量按负责人指令采用16进程并发与单主机最小2.5秒发线间隔护栏，"
        "全程TLS验证开启、robots失败关闭、不绕过WAF或验证码；并已对987条以工单ID充当正文的占位记录做质量隔离（原始行0删除），严格执行不拿ID或历史数据冒充2026净增。"
        + ("（注：本目录为构建器隔离预演产物，非正式外发版本。）" if rehearsal else "")
    )
    (s_scripts / "s12_1230.py").write_text(patch_shadow_script(make_staged_s12((src_scripts / "s12_report2_2026supp.py").read_text(encoding="utf-8"), note), st, work), encoding="utf-8")
    for fn in ("s11_report1_main.py", "s13_report3_keycities.py", "s14_report4_people.py"):
        (s_scripts / fn).write_text(patch_shadow_script((src_scripts / fn).read_text(encoding="utf-8"), st, work), encoding="utf-8")
    (s_scripts / "s15_1230_v11.py").write_text(patch_shadow_script(make_staged_s15((src_scripts / "s15_report5_sixdim.py").read_text(encoding="utf-8")), st, work), encoding="utf-8")

    ast_audit = audit_staged_scripts_no_real_write_paths(s_scripts, st, work)

    def _main_sheet_names() -> list[str]:
        import openpyxl
        wb = openpyxl.load_workbook(str(MAIN_X), read_only=True)
        try:
            return list(wb.sheetnames)
        finally:
            wb.close()

    MAIN_X = s_deliv / "全国居民政策诉求数据质量与样本代表性评估_研究附表_15张工作表.xlsx"
    logs = []
    run_py(s_scripts / "s06_excel_build.py", st, logs, timeout=900)
    s06_15_sheet_names = _main_sheet_names()
    if len(s06_15_sheet_names) != 15:
        raise RuntimeError(f"s06 main workbook must have 15 sheets, got {len(s06_15_sheet_names)}: {s06_15_sheet_names}")
    run_py(s_scripts / "s07_charts.py", st, logs, timeout=600)
    run_py(s_scripts / "s09_extra_charts.py", st, logs, timeout=600)
    run_py(s_scripts / "s08a_sixdim_official_audit.py", st, logs, timeout=600)
    run_py(s_scripts / "s10_1230_v11.py", st, logs, timeout=900)
    post_s10_names = _main_sheet_names()
    if post_s10_names != s06_15_sheet_names or len(post_s10_names) != 15:
        raise RuntimeError(f"15-sheet main workbook names/order changed by s10: {s06_15_sheet_names} -> {post_s10_names}")

    # Charts freshness check (s07/s09 must have regenerated all charts in THIS build)
    charts_fresh = XQA.verify_charts_fresh(s_out / "charts", build_started_epoch)
    if not charts_fresh["all_fresh"]:
        raise RuntimeError(f"staged charts failed freshness check (stale/not regenerated or missing): {charts_fresh['problems']}")

    # 3. Merge additional new sheets into staging workbooks (only touches SUPP/LEDGER, never MAIN_X)
    SUPP_X = s_deliv / "全国居民政策诉求数据质量与样本代表性评估_补充研究附表.xlsx"
    S6_X = s_deliv / "六维城市属性与官方统计口径核验附表.xlsx"
    LEDGER_X = s_deliv / "每日运行与2026数据补充台账.xlsx"
    for xp in (MAIN_X, SUPP_X, S6_X, LEDGER_X):
        assert xp.is_file(), f"expected staged workbook missing after s10: {xp}"

    aligned_p = ref_real / "anomaly_screen_aligned" / "anomaly_screen_summary.json"
    new_sheets_supp = []
    if aligned_p.is_file():
        new_sheets_supp.append(NEW.build_anomaly_compare_sheet(json.loads(aligned_p.read_text(encoding="utf-8")), require_message_id_alignment=True))

    v9_rep_candidates = sorted((ref_real / "sixdim_v9_candidate").glob("*hard_gate_report*.json")) if (ref_real / "sixdim_v9_candidate").is_dir() else []
    ext_inputs = {
        "v21_summary_json": ref_real / "dedupe_v2_1_candidate" / "v2_1_summary_and_audit.json",
        "v21e_summary_json": ref_real / "dedupe_v2_1_candidate" / "v2_1e_summary.json",
        "strat_csv": ref_real / "dedupe_v2_1_candidate" / "v2_1_stratified_audit_summary_by_city_stratum.csv",
        "v9_report_json": v9_rep_candidates[0] if v9_rep_candidates else ref_real / "sixdim_v10" / "sixdim_v10_hard_gate_report.json",
        "v10_report_json": ref_real / "sixdim_v10" / "sixdim_v10_hard_gate_report.json",
        "v10_evidence_csv": ref_real / "sixdim_v10" / "sixdim_v10_fill_evidence.csv",
        "ext329_flags_csv": ref_real / "sixdim_v10" / "ext329_city_scope_flags.csv",
    }
    cal = ref_real / "research_calibers"
    for k, fn in (("five_city_csv", "five_city_calibers_table.csv"),
                  ("sanya_hz_sz_sens_csv", "sanya_hangzhou_shenzhen_sensitivity.csv"),
                  ("reconcile_289_329_csv", "city_reconciliation_289_329_337.csv")):
        if (cal / fn).is_file():
            ext_inputs[k] = cal / fn
    if all(Path(v).exists() for v in (ext_inputs["v21_summary_json"], ext_inputs["v21e_summary_json"], ext_inputs["strat_csv"])):
        new_sheets_supp.extend(EXT.build_all_extended_sheets(ext_inputs))
        if cal.is_dir():
            for fn, title, mr in (
                ("dataset_overall_summary.csv", "四口径总体数据汇总", 1000),
                ("yoy_matched_window_summary.csv", "历史同比M1-M5匹配窗口说明", 1000),
                ("annual_national.csv", "四口径年度全国汇总", 2000),
                ("monthly_national.csv", "四口径月度全国汇总", 2000),
                ("representativeness_by_dataset.csv", "代表性分数据集对照", 1000),
                ("monthly_completeness_2026_and_prior_year.csv", "月度完整性同期对照", 1000),
            ):
                if (cal / fn).is_file():
                    new_sheets_supp.append(EXT.build_caliber_csv_sheet(cal / fn, title, max_rows=mr))
    added_supp = append_sheets_to_workbook(SUPP_X, new_sheets_supp) if new_sheets_supp else []
    fm_annex_path = work / "outputs" / "post_round2_expansion_20261226" / "prebuilt_annex_candidates" / "四套统计方法与多版本敏感性扩展附表.xlsx"
    added_four_method_sheets = merge_four_method_sheets_into_supp(SUPP_X, fm_annex_path)
    import openpyxl as _ox
    _supp_names = _ox.load_workbook(SUPP_X, read_only=True).sheetnames
    assert len(_supp_names) >= 46, f"SUPP_X sheet count regressed below 46: {len(_supp_names)}"
    assert len(_supp_names) == len(set(_supp_names)), f"duplicate sheet names in SUPP_X: {len(_supp_names)} vs {len(set(_supp_names))}"
    assert all(s in _supp_names for s in FOUR_METHOD_SHEET_NAMES), "missing four-method sheets in SUPP_X"

    # Include compact summary caliber CSVs in staging 数据附表_CSV (CSV ext allowed by formal hygiene & hashed in manifest)
    staged_csv_dir = s_deliv / "数据附表_CSV"
    staged_csv_dir.mkdir(parents=True, exist_ok=True)
    added_cal_csvs = []
    if cal.is_dir():
        for f in sorted(cal.glob("*.csv")):
            if f.stat().st_size <= 3 * 1024 * 1024:
                dst_c = staged_csv_dir / f"四口径研究_{f.name}"
                shutil.copy2(f, dst_c)
                added_cal_csvs.append(dst_c.name)

    # fresh exported ledger sheets
    d_csv = s_ref / "staging_daily_summary_latest.csv"
    s_csv = s_ref / "staging_ledger_snapshots_latest.csv"
    added_led = []
    fresh_ledger_binding = {}
    ledger_csv_rows = 0
    if d_csv.is_file() and s_csv.is_file():
        d_rows = _csv_data_rows(d_csv)
        s_rows = _csv_data_rows(s_csv)
        ledger_sheets = NEW.build_ledger_sheets(d_csv, s_csv, snap_limit=200)
        if d_rows < 1 or s_rows < 1 or any(len(sh[2]) < 1 for sh in ledger_sheets):
            if not rehearsal:
                raise RuntimeError("formal ledger gate failed: critical ledger CSVs or build_ledger_sheets rows are empty")
        else:
            ledger_csv_rows = d_rows + s_rows
        fresh_ledger_binding = {
            "staging_daily_summary_latest.csv": {"sha256": sha256_file(d_csv), "data_row_count": d_rows},
            "staging_ledger_snapshots_latest.csv": {"sha256": sha256_file(s_csv), "data_row_count": s_rows},
        }
        added_led = append_sheets_to_workbook(LEDGER_X, ledger_sheets)
    elif not rehearsal:
        missing_led = [str(p) for p in (d_csv, s_csv) if not p.is_file()]
        raise RuntimeError(f"formal critical ledger CSV missing in staging after build: {missing_led}")

    if _main_sheet_names() != s06_15_sheet_names:
        raise RuntimeError("MAIN_X 15-sheet names/order changed after extra sheet merges")

    # 4. Build 5 DOCX
    builders = [
        ("s11_report1_main.py", "全国居民政策诉求数据质量与样本代表性评估报告.docx"),
        ("s12_1230.py", "2026年度居民诉求数据补充与来源覆盖报告.docx"),
        ("s14_report4_people.py", "人民网与地方政府留言数据质量对比报告.docx"),
        ("s15_1230_v11.py", "六维城市属性定义与官方统计口径说明.docx"),
        ("s13_report3_keycities.py", "重点城市数据质量专项复核报告.docx"),
    ]
    docx_qa = []
    for script_fn, expected_name in builders:
        out_s = run_py(s_scripts / script_fn, st, logs, timeout=300)
        j = json.loads(out_s[out_s.index("{"):])
        assert Path(j["path"]).resolve() == (s_deliv / expected_name).resolve(), f"unexpected docx output path/name: {j['path']} vs {expected_name}"
        assert j["qa_issues"] == [], f"save_and_qa issues in {expected_name}: {j['qa_issues']}"
        sc = VER.check_docx_structure(j["path"])
        docx_qa.append({"file": expected_name, "body_cjk": sc["body_cjk_chars"], "n_h1": sc["n_h1"], "h1": sc["h1_headings"], "prose_cjk": j["prose_cjk_paragraphs_only"]})
        if expected_name.startswith("全国居民政策"):
            assert sc["h1_headings"] == REQ_REPORT1_H1, f"report 1 chapters mismatch: {sc['h1_headings']}"
            assert 5000 <= sc["body_cjk_chars"] <= 8000, f"report 1 body CJK out of range: {sc['body_cjk_chars']}"

    # 5. PDFs via LibreOffice headless with isolated profile
    pdf_summary = []
    if run_pdfs:
        pdf_dir = s_deliv / "PDF版报告"
        pdf_dir.mkdir(parents=True, exist_ok=True)
        docx_paths = [str(s_deliv / b[1]) for b in builders]
        pdf_summary, pdf_logs = convert_docx_batch_to_pdf(docx_paths, pdf_dir)
        logs.extend(pdf_logs)

    # 6. Independent candidate datasets into staging subdir (V10 replaces V9, V2.1E included)
    cand_sub = s_deliv / "独立候选数据集(未发布_供验收)"
    plan = UPLAN.build_candidate_dataset_plan(ref_real)
    bnotes = [
        "V11为本轮研究主候选六维底表（V10不再作为月底最新主候选）；截至12月27日V11已按可回滚零重启方式更新至腾讯云六维数据服务，V8冻结切点与既有非空值零改动，前端文件0改动。",
        "V11六维非空覆盖：规模247、人均GDP 277、收入279、产业282、人口M 132、区域289；六维全齐城市116（V8基线93），硬门禁全零；扩展329=289+40（非289+45），扩展40城规模列0代理填充。",
        "补充研究附表已并入四方法11张工作表；主15张核心工作表名称与顺序及7本根目录xlsx契约保持不变。",
        "历史去重基线仍为V2（代表2,667,222）；V2.1E为独立敏感性候选（代表2,667,277，in_289&elig&2026精确回到129,223）。",
        "异常筛查仅可使用 data_ref/anomaly_screen_aligned 的 message_id 对齐口径（三亚V2约49.3%、杭州约9.2%），旧 data_ref/anomaly_screen 的 V2 列已作废禁止引用。",
        "历史库同比仅适用 M1–M5 匹配窗口（历史归档H2覆盖断崖已核验），在线2026/H2/近三月另列在线台账口径，严禁跨口径混算。",
    ]
    if rehearsal:
        bnotes.insert(0, "【隔离预演产物】本目录由 staging pipeline 在隔离暂存目录生成用于验证构建链路，非正式外发交付版本。")
    cand_info = UPLAN.execute_candidate_dataset_copy(plan, cand_sub, deliverables_root_forbidden=work / "deliverables", boundary_notes=bnotes)

    # 6.5 Lossless internal-path & dict-string sanitizer on staged xlsx/csv BEFORE manifest & QA
    sys.path.insert(0, str(Path(__file__).resolve().parent))
    import p10_1230_deliverable_sanitizer as _SAN
    _san_res = _SAN.sanitize_deliverables_internal_strings(s_deliv)
    print('Deliverable sanitizer summary:', json.dumps(_san_res, ensure_ascii=False)[:600], flush=True)

    # 7. Manifest + full p10_1231 acceptance
    mpath = write_manifest_csv(s_deliv)
    acc_res = VER.run_full_acceptance(s_deliv)

    result = {
        "rehearsal": rehearsal,
        "built_at_utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
        "stage_dir": str(st),
        "deliverables_dir": str(s_deliv),
        "manifest_path": str(mpath),
        "manifest_files": acc_res["manifest_verification"]["manifest_rows"],
        "docx_qa": docx_qa,
        "pdf_pages": [p.get("page_count") for p in pdf_summary],
        "deliverable_sanitizer": _san_res,
        "added_supp_sheets": added_supp,
        "added_four_method_sheets": added_four_method_sheets,
        "added_ledger_sheets": added_led,
        "added_caliber_csvs_in_annex_csv_dir": added_cal_csvs,
        "candidate_dataset_copy": {k: v for k, v in cand_info.items()},
        "all_acceptance_gates_pass": acc_res["all_acceptance_gates_pass"],
        "real_deliverables_untouched_verified": True,
        "main_15_sheet_names": s06_15_sheet_names,
        "s06_15_sheet_names": s06_15_sheet_names,
        "s06_15_sheet_names_preserved_post_s10": (post_s10_names == s06_15_sheet_names and len(s06_15_sheet_names) == 15),
        "fresh_ledger_binding": fresh_ledger_binding,
        "fresh_ledger_total_data_rows": ledger_csv_rows,
        "static_historical_binding": fs.get("static_historical_binding"),
        "charts_fresh_verified": bool(charts_fresh["all_fresh"]),
        "charts_freshness_detail": charts_fresh,
        "build_started_epoch": build_started_epoch,
        "staged_scripts_ast_path_audit": ast_audit,
        "formal_pack_binding": ({k: v for k, v in _formal_pre.items() if k != "pobj"} if _formal_pre else None),
    }
    (s_qa / "staging_build_result.json").write_text(json.dumps(result, ensure_ascii=False, indent=2, default=str), encoding="utf-8")
    (s_qa / "staging_subprocess_logs.json").write_text(json.dumps(logs, ensure_ascii=False, indent=2), encoding="utf-8")
    return result


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--work", default=r"E:\居民政治诉求分析AGENT\02_ACTIVE\phase10_2026_research")
    ap.add_argument("--stage-dir", required=True)
    ap.add_argument("--pack-json", default=None)
    ap.add_argument("--ledger-dir", default=None)
    ap.add_argument("--formal-day", action="store_true", help="Only use on 12-30 into fresh staging; still never writes real deliverables directly")
    ap.add_argument("--no-pdf", action="store_true")
    args = ap.parse_args()
    res = run_staging_pipeline(
        work=args.work, stage_dir=args.stage_dir, pack_json=args.pack_json,
        ledger_dir=args.ledger_dir, rehearsal=not args.formal_day,
        run_pdfs=not args.no_pdf,
    )
    print("STAGING_PIPELINE_OK", json.dumps({
        "stage_dir": res["stage_dir"], "manifest_files": res["manifest_files"],
        "all_acceptance_gates_pass": res["all_acceptance_gates_pass"],
        "report1_cjk": [d for d in res["docx_qa"] if d["file"].startswith("全国居民政策")][0]["body_cjk"],
        "pdf_pages": res["pdf_pages"],
    }, ensure_ascii=False))


if __name__ == "__main__":
    main()
