#!/usr/bin/env python3
"""Automated QA of the six DRAFT client materials: structure, forbidden terms in label text, key-number consistency and PDF glyph checks."""
from __future__ import annotations

import argparse
import json
from pathlib import Path

import fitz
import openpyxl

ACTIVE81 = Path(__file__).resolve().parents[3]
PROJECT = ACTIVE81.parents[1]
DRAFT_DIR = PROJECT / "03_DELIVERY/RADS_PHASE81/07_DRAFT_CLIENT_MATERIALS"


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--out", default=str(ACTIVE81 / "18_learning_curve/DRAFT_QA_V1.json"))
    args = ap.parse_args()
    checks = []

    def chk(name, ok, detail=""):
        checks.append({"check": name, "pass": bool(ok), "detail": str(detail)[:300]})

    expected_xlsx = {
        "DRAFT_01_居民政策诉求主题标签体系_V0.1.xlsx": ["说明", "一级标签", "二级标签", "分类边界"],
        "DRAFT_02_二级标签评估数据与图表.xlsx": ["说明", "评估总览", "实验一AI复核", "重叠扩展汇总", "跨一级次要组合Top", "开放主题扩展Top", "误差分析-一级混淆", "误差分析-二级混淆"],
        "DRAFT_03_二级标签完善建议清单.xlsx": ["说明", "可能过宽待复核", "零支持与低频", "主题候选线索" if False else "新增主题候选线索", "一级边界复核线索", "二级重叠线索"],
        "DRAFT_04_居民诉求四维属性分类体系.xlsx": ["说明", "诉求性质规范", "情感倾向规范", "回应方式规范", "回应效率方法与基线", "试标限制与复核"],
    }
    for fname, req in expected_xlsx.items():
        p = DRAFT_DIR / fname
        chk(f"exists::{fname}", p.exists())
        if not p.exists():
            continue
        wb = openpyxl.load_workbook(p, read_only=True, data_only=True)
        chk(f"sheets::{fname}", all(s in wb.sheetnames for s in req), f"{len(wb.sheetnames)} sheets")

    # DRAFT_01 label integrity
    tax = json.load(open(ACTIVE81 / "02_taxonomy/TAXONOMY_V01.json", encoding="utf-8"))
    wb = openpyxl.load_workbook(DRAFT_DIR / "DRAFT_01_居民政策诉求主题标签体系_V0.1.xlsx", read_only=True, data_only=True)
    l1 = list(wb["一级标签"].iter_rows(min_row=2, values_only=True))
    l2 = list(wb["二级标签"].iter_rows(min_row=2, values_only=True))
    chk("DRAFT_01::l1_count_18", len(l1) == 18, len(l1))
    chk("DRAFT_01::l2_count_158", len(l2) == 158, len(l2))
    chk("DRAFT_01::l2_ids_match_taxonomy", {r[0] for r in l2} == {x["l2_id"] for x in tax["l2"]} and {r[3] for r in l2} == {x["l2_name"] for x in tax["l2"]})
    chk("DRAFT_01::l01_renamed", any(r[0] == "L01" and r[1] == "住房及服务" for r in l1))
    bad_terms = []
    for r in l2:
        for c in (r[3], r[4], r[5]):
            s = str(c or "")
            for t in ("Qwen", "LoRA", "SFT", "AI辅助", "草稿", "DRAFT"):
                if t in s:
                    bad_terms.append((r[0], t))
    chk("DRAFT_01::no_engineering_terms_in_label_text", len(bad_terms) == 0, bad_terms[:5])

    # DRAFT_02 overview consistency vs sources
    s80 = json.load(open(ACTIVE81 / "07_empirical/study12_full100k/STUDY1_COVERAGE_S80K.json", encoding="utf-8"))
    s2_80 = json.load(open(ACTIVE81 / "07_empirical/study12_full100k/STUDY2_DISTRIBUTION_S80K.json", encoding="utf-8"))
    s2_20 = json.load(open(ACTIVE81 / "07_empirical/study12_full100k/STUDY2_DISTRIBUTION_P20K.json", encoding="utf-8"))
    rev = json.load(open(ACTIVE81 / "07_empirical/study1_review_v1/STUDY1_TRIAGE_REVIEW_V1.json", encoding="utf-8"))
    wb2 = openpyxl.load_workbook(DRAFT_DIR / "DRAFT_02_二级标签评估数据与图表.xlsx", read_only=True, data_only=True)
    ov = {r[0]: r[1] for r in wb2["评估总览"].iter_rows(min_row=2, values_only=True)}
    chk("DRAFT_02::rows_100000", ov.get("全量推理样本量") == 100000, ov.get("全量推理样本量"))
    chk("DRAFT_02::s80k_80000", ov.get("S80K 分层样本量") == s2_80["sample"]["n"] == 80000)
    chk("DRAFT_02::p20k_20000", ov.get("P20K 专项补样量") == s2_20["sample"]["n"] == 20000)
    chk("DRAFT_02::s80k_active_l2_133", ov.get("S80K 活跃二级类别数") == s2_80["l2_active_classes"] == 133)
    chk("DRAFT_02::p20k_active_l2_132", ov.get("P20K 活跃二级类别数") == s2_20["l2_active_classes"] == 132)
    chk("DRAFT_02::triage_uncovered_145", abs(float(ov.get("AI复核 二级未覆盖", -1)) - rev["triage_rates_among_parsed"]["L2_UNCOVERED"]) < 1e-9 and rev["triage_counts"]["L2_UNCOVERED"] == 145)
    chk("DRAFT_02::triage_normal_833", abs(float(ov.get("AI复核 正常匹配", -1)) - rev["triage_rates_among_parsed"]["NORMAL_MATCH"]) < 1e-9 and rev["triage_counts"]["NORMAL_MATCH"] == 833)

    wb4 = openpyxl.load_workbook(DRAFT_DIR / "DRAFT_04_居民诉求四维属性分类体系.xlsx", read_only=True, data_only=True)
    lim_rows = [r[0] for r in wb4["试标限制与复核"].iter_rows(min_row=2, values_only=True)]
    chk("DRAFT_04::has_ai_retest_row", "AI重测一致性（非人工）" in lim_rows, lim_rows)
    chk("DRAFT_04::has_raw_category_row", "平台原始类别混合" in lim_rows, lim_rows)

    # PDF checks
    pdf_specs = {
        "DRAFT_05_二级标签体系实证评估报告.pdf": {"pages": 4, "keywords": ["100,000", "0.9144", "0.8706", "14.5%", "9.6%", "1,261", "50.9%", "模型错误分析", "DRAFT_NOT_FINAL"]},
        "DRAFT_06_政府回应效率与回应方式研究报告.pdf": {"pages": 2, "keywords": ["2,020,943", "3.88", "47.2%", "69.4%", "46.1%", "标注稳定性检验", "平台原始类别核查", "DRAFT_NOT_FINAL"]},
    }
    for fname, spec in pdf_specs.items():
        p = DRAFT_DIR / fname
        chk(f"exists::{fname}", p.exists())
        if not p.exists():
            continue
        doc = fitz.open(p)
        text_pages = [pg.get_text() for pg in doc]
        chk(f"pdf_pages::{fname}", len(doc) == spec["pages"], len(doc))
        chk(f"pdf_no_missing_glyph::{fname}", all("\x00" not in t for t in text_pages))
        chk(f"pdf_draft_header_every_page::{fname}", all("DRAFT_NOT_FINAL" in t for t in text_pages))
        all_text = "".join(text_pages)
        missing = [k for k in spec["keywords"] if k not in all_text]
        chk(f"pdf_keywords::{fname}", len(missing) == 0, f"missing={missing}")

    passed = sum(1 for c in checks if c["pass"])
    result = {"qa": "DRAFT client materials automated QA (structure, label integrity, key-number consistency, PDF glyphs)", "draft_dir": str(DRAFT_DIR),
              "total_checks": len(checks), "passed": passed, "failed": len(checks) - passed, "PASS": passed == len(checks), "checks": checks}
    out = Path(args.out)
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(json.dumps(result, ensure_ascii=False, indent=2), encoding="utf-8")
    print(json.dumps({"total_checks": len(checks), "passed": passed, "failed": len(checks) - passed, "PASS": result["PASS"], "failures": [c for c in checks if not c["pass"]]}, ensure_ascii=False)[:1200])


if __name__ == "__main__":
    main()
