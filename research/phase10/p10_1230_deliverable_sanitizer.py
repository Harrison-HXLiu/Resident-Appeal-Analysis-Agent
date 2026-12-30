# -*- coding: utf-8 -*-
"""Lossless formatting/string sanitizer for staged deliverables before manifest & QA.

- Operates at OOXML sharedStrings.xml level for .xlsx (preserves styles, widths, images, formulas, charts).
- Operates streaming cell-by-cell for .csv (non-target cells byte-preserved).
- Never touches .docx, .pdf, .parquet (already verified 0 internal leaks in those formats).
"""
from __future__ import annotations

import ast
import csv
import io
import json
import re
import tempfile
import zipfile
import xml.etree.ElementTree as ET
from pathlib import Path

NS = "http://schemas.openxmlformats.org/spreadsheetml/2006/main"
ET.register_namespace("", NS)

PAT_RAW_NOTE = re.compile(r"\s+raw=/(?:root/autodl-tmp|ssd/rads|home/ubuntu/rads)[^\s，。；）)\"']*")
PAT_INTERNAL_PATH = re.compile(r"(?:/root/autodl-tmp|/ssd/rads|/home/ubuntu/rads|/home/ubuntu/p10_deploy)[^\s，。；）)\"']*")
PAT_SPECIAL_RELEASE = re.compile(r"规范候选 release 固定为\s*/root/autodl-tmp[^\s，。；）)\"']*")


def _fmt_val(v, depth=0):
    if isinstance(v, dict):
        if depth >= 2:
            return "、".join(str(x) for x in v.keys())
        return "（" + "；".join(f"{k}：{_fmt_val(val, depth + 1)}" for k, val in v.items()) + "）"
    if isinstance(v, list):
        if len(v) <= 8 and all(not isinstance(x, (dict, list)) for x in v):
            return "、".join(str(x) for x in v)
        return f"共{len(v)}项（前5项：" + "、".join(str(x)[:30] for x in v[:5]) + "）"
    if v is None:
        return "无"
    return str(v)


def clean_string(s: str) -> tuple[str, dict]:
    stats = {"internal_path_cleaned": 0, "none_token_cleaned": 0, "dict_cell_converted": 0}
    if not s or not isinstance(s, str):
        return s, stats
    out = s
    if PAT_SPECIAL_RELEASE.search(out):
        out = PAT_SPECIAL_RELEASE.sub("规范候选 release 采用 AutoDL 受控不可变构建区", out)
        stats["internal_path_cleaned"] += 1
    if PAT_RAW_NOTE.search(out):
        out = PAT_RAW_NOTE.sub("", out)
        stats["internal_path_cleaned"] += 1
    if PAT_INTERNAL_PATH.search(out):
        out = PAT_INTERNAL_PATH.sub("（内部工程路径略）", out)
        stats["internal_path_cleaned"] += 1
    if "http=None" in out:
        out = out.replace("http=None", "http=未记录")
        stats["none_token_cleaned"] += 1

    st = out.strip()
    if len(st) >= 10 and st.startswith("{") and st.endswith("}") and ("':" in st or '":' in st):
        obj = None
        try:
            obj = json.loads(st)
        except Exception:
            try:
                obj = ast.literal_eval(st)
            except Exception:
                obj = None
        if isinstance(obj, dict) and obj:
            # only convert if keys/values are simple enough to render cleanly
            out = "；".join(f"{k}：{_fmt_val(v)}" for k, v in obj.items())
            stats["dict_cell_converted"] += 1
    return out, stats


def sanitize_xlsx(path: Path) -> dict:
    st_total = {"internal_path_cleaned": 0, "none_token_cleaned": 0, "dict_cell_converted": 0, "shared_strings_replaced": 0}
    tmp_path = path.with_suffix(".sanitize.tmp.xlsx")
    with zipfile.ZipFile(path, "r") as zin:
        names = zin.namelist()
        has_ss = "xl/sharedStrings.xml" in names
        ss_new_bytes = None
        if has_ss:
            raw_ss = zin.read("xl/sharedStrings.xml")
            root = ET.fromstring(raw_ss)
            changed = 0
            for t in root.iter(f"{{{NS}}}t"):
                if t.text:
                    ns_s, st_d = clean_string(t.text)
                    if ns_s != t.text:
                        t.text = ns_s
                        changed += 1
                        for k in ("internal_path_cleaned", "none_token_cleaned", "dict_cell_converted"):
                            st_total[k] += st_d[k]
            st_total["shared_strings_replaced"] = changed
            if changed:
                ss_new_bytes = ET.tostring(root, encoding="utf-8", xml_declaration=True)
        # Also inline strings in worksheets (t="inlineStr" <is><t>)
        sheet_repl = {}
        for n in names:
            if n.startswith("xl/worksheets/sheet") and n.endswith(".xml"):
                try:
                    r = ET.fromstring(zin.read(n))
                    chg = 0
                    for t in r.iter(f"{{{NS}}}t"):
                        if t.text:
                            ns_s, st_d = clean_string(t.text)
                            if ns_s != t.text:
                                t.text = ns_s
                                chg += 1
                                for k in ("internal_path_cleaned", "none_token_cleaned", "dict_cell_converted"):
                                    st_total[k] += st_d[k]
                    if chg:
                        sheet_repl[n] = ET.tostring(r, encoding="utf-8", xml_declaration=True)
                        st_total["shared_strings_replaced"] += chg
                except Exception:
                    continue
        with zipfile.ZipFile(tmp_path, "w", compression=zipfile.ZIP_DEFLATED) as zout:
            for item in zin.infolist():
                if item.filename == "xl/sharedStrings.xml" and ss_new_bytes is not None:
                    zout.writestr(item, ss_new_bytes)
                elif item.filename in sheet_repl:
                    zout.writestr(item, sheet_repl[item.filename])
                else:
                    zout.writestr(item, zin.read(item.filename))
    if st_total["shared_strings_replaced"] > 0:
        # atomic-ish replace after validating zip integrity
        with zipfile.ZipFile(tmp_path, "r") as zc:
            assert zc.testzip() is None
        tmp_path.replace(path)
    else:
        tmp_path.unlink(missing_ok=True)
    return st_total


def sanitize_csv(path: Path) -> dict:
    raw = path.read_bytes()
    # quick pre-check: skip read/rewrite entirely if file bytes have no target substrings
    if not any(k in raw for k in (b"/root/autodl-tmp", b"/ssd/rads", b"http=None", b"{'", b'{"')):
        return {"internal_path_cleaned": 0, "none_token_cleaned": 0, "dict_cell_converted": 0, "cells_replaced": 0}
    enc = "utf-8-sig" if raw.startswith(b"\xef\xbb\xbf") else "utf-8"
    txt = raw.decode(enc, errors="replace")
    reader = csv.reader(io.StringIO(txt, newline=""))
    out_buf = io.StringIO()
    writer = csv.writer(out_buf, lineterminator="\n")
    st_total = {"internal_path_cleaned": 0, "none_token_cleaned": 0, "dict_cell_converted": 0, "cells_replaced": 0}
    changed = False
    for row in reader:
        nr = []
        for cell in row:
            nc, st_d = clean_string(cell)
            if nc != cell:
                changed = True
                st_total["cells_replaced"] += 1
                for k in ("internal_path_cleaned", "none_token_cleaned", "dict_cell_converted"):
                    st_total[k] += st_d[k]
            nr.append(nc)
        writer.writerow(nr)
    if changed:
        bom = b"\xef\xbb\xbf" if raw.startswith(b"\xef\xbb\xbf") else b""
        path.write_bytes(bom + out_buf.getvalue().encode("utf-8"))
    return st_total


def sanitize_deliverables_internal_strings(deliv_dir: str | Path) -> dict:
    root = Path(deliv_dir)
    agg = {"xlsx_files_changed": 0, "csv_files_changed": 0, "internal_path_cleaned": 0, "none_token_cleaned": 0, "dict_cell_converted": 0, "files": {}}
    for p in sorted(root.rglob("*.xlsx")):
        r = sanitize_xlsx(p)
        if r["shared_strings_replaced"]:
            agg["xlsx_files_changed"] += 1
            agg["files"][p.name] = r
        for k in ("internal_path_cleaned", "none_token_cleaned", "dict_cell_converted"):
            agg[k] += r[k]
    for p in sorted(root.rglob("*.csv")):
        if p.name == "交付文件清单与SHA256.csv":
            continue
        r = sanitize_csv(p)
        if r.get("cells_replaced"):
            agg["csv_files_changed"] += 1
            agg["files"][p.name] = r
        for k in ("internal_path_cleaned", "none_token_cleaned", "dict_cell_converted"):
            agg[k] += r[k]
    return agg


if __name__ == "__main__":
    import sys
    res = sanitize_deliverables_internal_strings(sys.argv[1])
    print(json.dumps(res, ensure_ascii=False, indent=2))
