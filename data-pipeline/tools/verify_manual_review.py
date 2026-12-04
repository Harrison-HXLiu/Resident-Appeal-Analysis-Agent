"""Verify the Gate 4 manual review workbook using only the stdlib.

Checks (against the workbook itself and manual_review_manifest.json):
  - sheet order and 1 header + 200 data rows
  - header columns match the contract
  - 200 人工L1 list validations referencing the L1 dictionary range
  - 200 人工L2 INDIRECT validations using the L2_<code> prefix
  - 200 同意 data validations with 3 options
  - hidden 字典 sheet carries 18 L1 labels and one L2_cXX named range per L1
  - every L2_cXX named range resolves to the dictionary column headed cXX and
    its cell values exactly fill the range (guards off-by-one column drift)
  - no INDIRECT formula misses the L2_ prefix

Output: manual_review/manual_review_verification.json (PASS/FAIL).
"""

from __future__ import annotations

import os

import json
import re
import zipfile
from datetime import datetime, timezone
from pathlib import Path
from xml.etree import ElementTree

ROOT = Path(os.environ.get("RADS_PROJECT_ROOT",
                    str(Path(__file__).resolve().parents[4])))
OUT = ROOT / "_phase4_semantic_delivery" / "manual_review"
XLSX = OUT / "人工审核200条.xlsx"
NS = {"m": "http://schemas.openxmlformats.org/spreadsheetml/2006/main"}
MAIN_NS = "{http://schemas.openxmlformats.org/spreadsheetml/2006/main}"


def parse_sheet_cells(xml_bytes: bytes, shared: list[str]) -> dict[tuple[str, int], str]:
    root = ElementTree.fromstring(xml_bytes)
    cells: dict[tuple[str, int], str] = {}
    for cell in root.findall(".//m:sheetData/m:row/m:c", NS):
        ref = cell.get("r") or ""
        match = re.match(r"^([A-Z]+)(\d+)$", ref)
        value = cell.find("m:v", NS)
        if not match or value is None or value.text is None:
            continue
        text = shared[int(value.text)] if cell.get("t") == "s" else value.text
        cells[(match.group(1), int(match.group(2)))] = text
    return cells


def main() -> int:
    with zipfile.ZipFile(XLSX) as archive:
        workbook = ElementTree.fromstring(archive.read("xl/workbook.xml"))
        sheet_names = [el.get("name") for el in workbook.findall(".//m:sheets/m:sheet", NS)]
        defined = [(el.get("name"), el.text or "")
                   for el in workbook.findall(".//m:definedNames/m:definedName", NS)]
        sheet1 = ElementTree.fromstring(archive.read("xl/worksheets/sheet1.xml"))
        shared = []
        if "xl/sharedStrings.xml" in archive.namelist():
            strings_root = ElementTree.fromstring(archive.read("xl/sharedStrings.xml"))
            for item in strings_root.findall("m:si", NS):
                shared.append("".join(t.text or "" for t in item.iter(MAIN_NS + "t")))
        dict_cells = parse_sheet_cells(archive.read("xl/worksheets/sheet2.xml"), shared)

    rows = sheet1.findall(".//m:sheetData/m:row", NS)
    validations = sheet1.findall(".//m:dataValidations/m:dataValidation", NS)

    def covered(validation, column: str) -> int:
        total = 0
        for ref in (validation.get("sqref") or "").split():
            match = re.match(rf"^{column}(\d+):{column}(\d+)$", ref)
            if match:
                total += int(match.group(2)) - int(match.group(1)) + 1
            elif re.match(rf"^{column}\d+$", ref):
                total += 1
        return total

    l1_covered = 0
    l2_indirect = 0
    indirect_all_prefixed = True
    consent_covered = 0
    for validation in validations:
        formula = validation.find("m:formula1", NS)
        text = formula.text if formula is not None else ""
        if text and "字典!$A$2:$A$19" in text:
            l1_covered += covered(validation, "K")
        if text and "INDIRECT" in text and "LEFT(" in text:
            l2_indirect += covered(validation, "L")
            if '"L2_"&' not in text:
                indirect_all_prefixed = False
        if text and "同意" in text and "不同意" in text:
            consent_covered += covered(validation, "M")

    header = []
    if rows:
        for cell in rows[0].findall("m:c", NS):
            value = cell.find("m:v", NS)
            if value is not None and value.text is not None:
                header.append(shared[int(value.text)] if cell.get("t") == "s" else value.text)

    l2_names = [(name, ref) for name, ref in defined if name and name.startswith("L2_")]
    range_issues: list[dict] = []
    l2_cols = [chr(65 + i) for i in range(1, 19)]
    dict_headers = {col: dict_cells.get((col, 1)) for col in l2_cols}
    for name, ref in l2_names:
        code = name[3:]
        match = re.match(r"^字典!\$([A-Z]+)\$2:\$([A-Z]+)\$(\d+)$", ref)
        if not match or match.group(1) != match.group(2):
            range_issues.append({"name": name, "ref": ref, "issue": "bad_ref"})
            continue
        col, last = match.group(1), int(match.group(3))
        if dict_headers.get(col) != code:
            range_issues.append({"name": name, "ref": ref,
                                 "issue": "header_mismatch", "header": dict_headers.get(col)})
            continue
        values = [dict_cells.get((col, row)) for row in range(2, last + 1)]
        if any(value is None for value in values):
            range_issues.append({"name": name, "ref": ref, "issue": "gap_in_range"})
            continue
        if dict_cells.get((col, last + 1)) is not None:
            range_issues.append({"name": name, "ref": ref, "issue": "truncated_range"})

    checks = [
        {"check": "sheets", "pass": sheet_names[:2] == ["审核包", "字典"], "actual": sheet_names},
        {"check": "data_rows", "pass": len(rows) == 201, "expected": 201, "actual": len(rows)},
        {"check": "header_合同", "pass": header[:14] == [
            "序号", "分组", "message_id", "城市", "季度", "标题（脱敏）", "内容（脱敏）",
            "模型L1", "模型L2", "模型一致性", "人工L1（下拉）", "人工L2（下拉）",
            "是否同意模型标签", "修改理由/备注"], "actual": header},
        {"check": "l1_dropdown_200", "pass": l1_covered == 200, "actual": l1_covered},
        {"check": "l2_cascade_200", "pass": l2_indirect == 200, "actual": l2_indirect},
        {"check": "l2_indirect_prefixed", "pass": indirect_all_prefixed,
         "note": "all INDIRECT formulas use the L2_ defined-name prefix"},
        {"check": "consent_dropdown_200", "pass": consent_covered == 200, "actual": consent_covered},
        {"check": "l2_named_ranges_18", "pass": len(l2_names) == 18, "actual": len(l2_names)},
        {"check": "l2_ranges_resolve", "pass": not range_issues, "issues": range_issues[:10]},
    ]
    manifest_path = OUT / "manual_review_manifest.json"
    manifest = json.loads(manifest_path.read_text(encoding="utf-8")) if manifest_path.exists() else {}
    checks.append({"check": "manifest_total_200",
                   "pass": manifest.get("rows", {}).get("total") == 200,
                   "actual": manifest.get("rows")})
    report = {
        "verification_version": "manual-review-verify-1.1.0",
        "generated_at_utc": datetime.now(timezone.utc).isoformat(),
        "workbook": str(XLSX),
        "checks": checks,
        "verdict": "PASS" if all(c["pass"] for c in checks) else "FAIL",
    }
    (OUT / "manual_review_verification.json").write_text(
        json.dumps(report, ensure_ascii=False, indent=1), encoding="utf-8")
    print(json.dumps({"verdict": report["verdict"],
                      "failed": [c["check"] for c in checks if not c["pass"]]}, ensure_ascii=False))
    return 0 if report["verdict"] == "PASS" else 1


if __name__ == "__main__":
    raise SystemExit(main())
