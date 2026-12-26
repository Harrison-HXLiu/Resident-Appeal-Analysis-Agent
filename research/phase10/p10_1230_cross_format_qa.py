# -*- coding: utf-8 -*-
"""Phase 10 formal deliverables cross-format KPI & legacy-erratum narrative lint (read-only).

Rules:
- Legacy erratum numbers (27.18% / 18.79% / 87,252 from pre-fix misaligned anomaly V2 columns) are forbidden ONLY in
  formal DOCX/PDF narrative text (NOT in raw CSV/XLSX data cells where unrelated data values may coincidentally match).
- Rehearsal watermark markers can optionally be linted (forbid_rehearsal=True on formal-day outputs).
- KPI matching supports DOCX full text, PDF whitespace-normalized text (handles line-wrapped numbers), and XLSX cells,
  with numeric boundary guard so '106' does not match '10,600' or '106,000'.
"""
from __future__ import annotations

import argparse
import json
import re
from pathlib import Path

HERE = Path(__file__).resolve().parent
import sys
if str(HERE) not in sys.path:
    sys.path.insert(0, str(HERE))

import p10_1231_delivery_acceptance_verify as VER  # noqa: E402

LEGACY_ERRATUM_TOKENS = ("27.18%", "18.79%")
LEGACY_2026_DENOM_RE = re.compile(r"(?<![\d,])87,?252(?![\d])")
REHEARSAL_TOKENS = ("隔离预演产物", "非正式外发版本")


def extract_docx_full(p: Path) -> str:
    import docx
    d = docx.Document(str(p))
    parts = [pa.text for pa in d.paragraphs]
    for t in d.tables:
        for r in t.rows:
            for c in r.cells:
                parts.append(c.text)
    return "\n".join(parts)


def extract_pdf_norm(p: Path) -> str:
    import fitz
    doc = fitz.open(str(p))
    txt = "".join(doc[i].get_text("text") for i in range(doc.page_count))
    doc.close()
    return txt


def _norm_for_num(s: str) -> str:
    return re.sub(r"\s+", "", s or "")


def token_in_narrative(token: str, text: str) -> bool:
    if token in text or _norm_for_num(token) in _norm_for_num(text):
        # guard numeric substrings e.g. 87,252 inside 187,252
        pat = re.escape(token).replace(r"\,", r"\s*,\s*")
        if token.startswith("87"):
            return bool(LEGACY_2026_DENOM_RE.search(text)) or bool(LEGACY_2026_DENOM_RE.search(_norm_for_num(text)))
        return True
    return False


def lint_narrative_and_kpis(
    deliverables_dir: str | Path,
    forbid_rehearsal: bool = True,
    required_kpis: dict | None = None,
    kpi_target_stems: list[str] | None = None,
) -> dict:
    root = Path(deliverables_dir).resolve()
    narrative_docs = {}
    for stem in VER.FORMAL_REPORT_STEMS:
        dp = root / f"{stem}.docx"
        pp = root / "PDF版报告" / f"{stem}.pdf"
        assert dp.is_file() and pp.is_file(), f"missing formal pair for {stem}"
        narrative_docs[f"DOCX:{stem}"] = extract_docx_full(dp)
        narrative_docs[f"PDF:{stem}"] = extract_pdf_norm(pp)

    forbidden_hits = []
    for label, txt in narrative_docs.items():
        for tok in LEGACY_ERRATUM_TOKENS:
            if tok in txt or _norm_for_num(tok) in _norm_for_num(txt):
                forbidden_hits.append({"target": label, "token": tok})
        if LEGACY_2026_DENOM_RE.search(txt) or LEGACY_2026_DENOM_RE.search(_norm_for_num(txt)):
            forbidden_hits.append({"target": label, "token": "87,252"})
        if forbid_rehearsal:
            for rt in REHEARSAL_TOKENS:
                if rt in txt:
                    forbidden_hits.append({"target": label, "token": rt})

    kpi_result = None
    if required_kpis and kpi_target_stems:
        targets = {}
        for stem in kpi_target_stems:
            if stem.startswith("DOCX:") or stem.startswith("PDF:"):
                targets[stem] = narrative_docs[stem]
            else:
                targets[f"DOCX:{stem}"] = narrative_docs[f"DOCX:{stem}"]
                targets[f"PDF:{stem}"] = narrative_docs[f"PDF:{stem}"]
        # Numeric boundary check on normalized texts so 106 never matches 106,000 or 10,600
        missing = {}
        for label, content in targets.items():
            ntxt = _norm_for_num(content)
            for kname, val in required_kpis.items():
                found_any = False
                for v in VER._norm_num_variants(val):
                    if v and v in ntxt and not _looks_partial_number(v, ntxt):
                        found_any = True
                        break
                if not found_any:
                    missing.setdefault(label, []).append(f"{kname}={val}")
        kpi_result = {"kpi_count": len(required_kpis), "targets": sorted(targets.keys()), "missing": missing, "all_present": not missing}

    ok = (not forbidden_hits) and (kpi_result is None or kpi_result["all_present"])
    return {"all_pass": ok, "forbidden_hits": forbidden_hits, "kpi_consistency": kpi_result}


def _looks_partial_number(v: str, ntxt: str) -> bool:
    # If variants already only appear inside larger numbers, treat as missing (conservative).
    # Check existence of at least one standalone occurrence: (no adjacent digit; no adjacent comma+3 digits on right).
    if not v:
        return True
    pat = re.escape(v)
    for m in re.finditer(pat, ntxt):
        a = ntxt[m.start() - 1] if m.start() > 0 else ""
        b = ntxt[m.end()] if m.end() < len(ntxt) else ""
        if a.isdigit() or (a == "," and m.start() >= 4 and ntxt[m.start() - 4].isdigit()):
            continue
        if b.isdigit() or (b == "," and m.end() + 3 < len(ntxt) and ntxt[m.end() + 1].isdigit() and ntxt[m.end() + 3].isdigit()):
            continue
        return False
    return True


def main(argv: list[str]) -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--deliverables", required=True)
    ap.add_argument("--report-out", required=True, help="outside deliverables archive path for JSON report")
    ap.add_argument("--allow-rehearsal-watermark", action="store_true")
    ap.add_argument("--kpis-json", default=None)
    ap.add_argument("--kpi-stems", default="全国居民政策诉求数据质量与样本代表性评估报告,2026年度居民诉求数据补充与来源覆盖报告")
    args = ap.parse_args(argv[1:])
    rout = Path(args.report_out).resolve()
    ddir = Path(args.deliverables).resolve()
    assert rout != ddir and ddir not in rout.parents
    kpis = json.loads(Path(args.kpis_json).read_text(encoding="utf-8")) if args.kpis_json else None
    stems = [s for s in args.kpi_stems.split(",") if s] if kpis else None
    res = lint_narrative_and_kpis(ddir, forbid_rehearsal=not args.allow_rehearsal_watermark, required_kpis=kpis, kpi_target_stems=stems)
    rout.parent.mkdir(parents=True, exist_ok=True)
    rout.write_text(json.dumps(res, ensure_ascii=False, indent=2), encoding="utf-8")
    print("FORMAL_TEXT_QA", json.dumps({"all_pass": res["all_pass"], "forbidden_hits": res["forbidden_hits"], "kpi_all_present": (res["kpi_consistency"] or {}).get("all_present")}, ensure_ascii=False))
    return 0 if res["all_pass"] else 1


if __name__ == "__main__":
    raise SystemExit(main(sys.argv))
