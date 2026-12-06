#!/usr/bin/env python3
"""Migrate the reusable Phase 4.1 / Phase 4.2-A pipeline scripts into the repo.

Only scripts that are needed to reproduce the frozen assets, re-run the
delivered products or run acceptance are migrated. One-off diagnostics and
historical experiment variants are recorded as skipped with a reason.

Every migrated file has its machine-specific root replaced by an environment
driven resolution, and the result is compile-checked.
"""
from __future__ import annotations

import argparse
import hashlib
import json
import py_compile
import re
import shutil
import sys
import time
from pathlib import Path

REPO = Path(__file__).resolve().parents[1]
TOOLS = REPO / "tools"

BOOTSTRAP = '''import sys as _sys
import pathlib as _pl

for _p in _pl.Path(__file__).resolve().parents:
    if (_p / "legacy_paths.py").exists():
        _sys.path.insert(0, str(_p))
        break

from legacy_paths import project_root  # noqa: E402

'''

ROOT_STR_RE = re.compile(r'^ROOT\s*=\s*r?"E:\\\\?居民政治诉求分析AGENT"\s*$', re.MULTILINE)
ROOT_PATH_RE = re.compile(r'^ROOT\s*=\s*Path\(r?"E:\\\\?居民政治诉求分析AGENT"\)\s*$', re.MULTILINE)

# (source relative to the production root, destination relative to tools/, category)
MIGRATE: list[tuple[str, str, str]] = [
    # Phase 4.1 taxonomy and annotation provenance
    ("02_ACTIVE/phase41_semantic_quality/tools/build_taxonomy_v11.py", "phase41/build_taxonomy_v11.py", "核心数据处理"),
    ("02_ACTIVE/phase41_semantic_quality/tools/finalize_taxonomy_v11.py", "phase41/finalize_taxonomy_v11.py", "核心数据处理"),
    ("02_ACTIVE/phase41_semantic_quality/tools/annotation_workbench.py", "phase41/annotation_workbench.py", "标注工具"),
    ("02_ACTIVE/phase41_semantic_quality/tools/audit_annotations.py", "phase41/audit_annotations.py", "验收工具"),
    ("02_ACTIVE/phase41_semantic_quality/tools/validate_wave.py", "phase41/validate_wave.py", "CLI"),
    ("02_ACTIVE/phase41_semantic_quality/tools/gate4_candidate_plan.py", "phase41/gate4_candidate_plan.py", "训练与评价"),
    ("02_ACTIVE/phase41_semantic_quality/tools/gate4_semantic_select.py", "phase41/gate4_semantic_select.py", "训练与评价"),
    ("02_ACTIVE/phase41_semantic_quality/tools/gate4_compare.py", "phase41/gate4_compare.py", "训练与评价"),
    ("02_ACTIVE/phase41_semantic_quality/tools/gate5_select_tests.py", "phase41/gate5_select_tests.py", "训练与评价"),
    ("02_ACTIVE/phase41_semantic_quality/tools/gate6_build_dataset.py", "phase41/gate6_build_dataset.py", "训练与评价"),
    ("02_ACTIVE/phase41_semantic_quality/tools/gate6_train_transformer.py", "phase41/gate6_train_transformer.py", "训练与评价"),
    ("02_ACTIVE/phase41_semantic_quality/tools/gate6_eval_test.py", "phase41/gate6_eval_test.py", "训练与评价"),
    ("02_ACTIVE/phase41_semantic_quality/tools/gate6_finalize.py", "phase41/gate6_finalize.py", "训练与评价"),
    ("02_ACTIVE/phase41_semantic_quality/tools/gate7_build_facts.py", "phase41/gate7_build_facts.py", "核心数据处理"),
    ("02_ACTIVE/phase41_semantic_quality/tools/gate8_batch_classify_national.py", "phase41/gate8_batch_classify_national.py", "全国推理"),
    ("02_ACTIVE/phase41_semantic_quality/tools/gate8_patch_facts.py", "phase41/gate8_patch_facts.py", "核心数据处理"),
    ("02_ACTIVE/phase41_semantic_quality/tools/gate8_verify.py", "phase41/gate8_verify.py", "验收工具"),
    ("02_ACTIVE/phase41_semantic_quality/tools/gate9_build_products.py", "phase41/gate9_build_products.py", "统计/地域/报告"),
    ("02_ACTIVE/phase41_semantic_quality/tools/gate10_backend_api.py", "phase41/gate10_backend_api.py", "API"),
    ("02_ACTIVE/phase41_semantic_quality/tools/gate10_api_tests.py", "phase41/gate10_api_tests.py", "验收工具"),
    # Phase 4.2-A frozen model pipeline
    ("02_ACTIVE/phase42_model_freeze/select_independent_test.py", "phase42a/select_independent_test.py", "训练与评价"),
    ("02_ACTIVE/phase42_model_freeze/ctype/calibrate_tfidf.py", "phase42a/ctype/calibrate_tfidf.py", "训练与评价"),
    ("02_ACTIVE/phase42_model_freeze/ctype/tfidf_baseline.py", "phase42a/ctype/tfidf_baseline.py", "训练与评价"),
    ("02_ACTIVE/phase42_model_freeze/ctype/train_ctype.py", "phase42a/ctype/train_ctype.py", "训练与评价"),
    ("02_ACTIVE/phase42_model_freeze/ctype/train_tfidf_ctype.py", "phase42a/ctype/train_tfidf_ctype.py", "训练与评价"),
    ("02_ACTIVE/phase42_model_freeze/date_quality/build_date_quality.py", "phase42a/date_quality/build_date_quality.py", "核心数据处理"),
    ("02_ACTIVE/phase42_model_freeze/date_quality/build_date_view.py", "phase42a/date_quality/build_date_view.py", "核心数据处理"),
    ("02_ACTIVE/phase42_model_freeze/experiments/eval_experiment.py", "phase42a/experiments/eval_experiment.py", "训练与评价"),
    ("02_ACTIVE/phase42_model_freeze/experiments/select_model.py", "phase42a/experiments/select_model.py", "训练与评价"),
    ("02_ACTIVE/phase42_model_freeze/experiments/stability_check.py", "phase42a/experiments/stability_check.py", "训练与评价"),
    ("02_ACTIVE/phase42_model_freeze/experiments/train_bge_head.py", "phase42a/experiments/train_bge_head.py", "训练与评价"),
    ("02_ACTIVE/phase42_model_freeze/experiments/train_dplus.py", "phase42a/experiments/train_dplus.py", "训练与评价"),
    ("02_ACTIVE/phase42_model_freeze/freeze/build_evidence_index.py", "phase42a/freeze/build_evidence_index.py", "验收工具"),
    ("02_ACTIVE/phase42_model_freeze/freeze/build_freeze_manifest.py", "phase42a/freeze/build_freeze_manifest.py", "验收工具"),
    ("02_ACTIVE/phase42_model_freeze/geo/build_reporting_cities.py", "phase42a/geo/build_reporting_cities.py", "地域"),
    ("02_ACTIVE/phase42_model_freeze/geo/reconcile_geo.py", "phase42a/geo/reconcile_geo.py", "地域"),
    ("02_ACTIVE/phase42_model_freeze/national/batch_classify_ctype.py", "phase42a/national/batch_classify_ctype.py", "全国推理"),
    ("02_ACTIVE/phase42_model_freeze/national/batch_classify_ctype_tfidf.py", "phase42a/national/batch_classify_ctype_tfidf.py", "全国推理"),
    ("02_ACTIVE/phase42_model_freeze/national/batch_classify_topic_v3.py", "phase42a/national/batch_classify_topic_v3.py", "全国推理"),
    ("02_ACTIVE/phase42_model_freeze/national/compare_v2_v3.py", "phase42a/national/compare_v2_v3.py", "统计"),
    ("02_ACTIVE/phase42_model_freeze/national/summarize_ctype_national.py", "phase42a/national/summarize_ctype_national.py", "统计"),
    ("02_ACTIVE/phase42_model_freeze/national/summarize_topic_v3.py", "phase42a/national/summarize_topic_v3.py", "统计"),
    ("02_ACTIVE/phase42_model_freeze/test_v3/evaluate_models.py", "phase42a/test_v3/evaluate_models.py", "训练与评价"),
    ("02_ACTIVE/phase42_model_freeze/training_supp/build_supp_dataset.py", "phase42a/training_supp/build_supp_dataset.py", "训练与评价"),
    ("02_ACTIVE/phase42_model_freeze/training_supp/select_supp.py", "phase42a/training_supp/select_supp.py", "训练与评价"),
]

SKIP: list[tuple[str, str]] = [
    ("02_ACTIVE/phase41_semantic_quality/tools/gate0_acceptance.py", "历史一次性验收，结论已封版"),
    ("02_ACTIVE/phase41_semantic_quality/tools/gate0_archive.py", "历史一次性归档"),
    ("02_ACTIVE/phase41_semantic_quality/tools/build_project_inventory.py", "历史一次性盘点"),
    ("02_ACTIVE/phase41_semantic_quality/tools/gate1_teacher_stats.py", "历史一次性诊断"),
    ("02_ACTIVE/phase41_semantic_quality/tools/gate1_v1_audit.py", "历史一次性诊断"),
    ("02_ACTIVE/phase41_semantic_quality/tools/gate1_review200.py", "历史一次性诊断"),
    ("02_ACTIVE/phase41_semantic_quality/tools/gate1_collapse_diagnosis.py", "历史一次性诊断"),
    ("02_ACTIVE/phase41_semantic_quality/tools/gate2_topic_probe.py", "历史一次性探针"),
    ("02_ACTIVE/phase41_semantic_quality/tools/gate6_baseline_ab.py", "研究对照方案，未被选定"),
    ("02_ACTIVE/phase41_semantic_quality/tools/gate6_hybrid_H.py", "研究对照方案，未被选定"),
    ("02_ACTIVE/phase41_semantic_quality/tools/gate6_retrieval_G.py", "研究对照方案，未被选定"),
    ("02_ACTIVE/phase41_semantic_quality/tools/privacy_regression.py", "历史一次性回归"),
    ("02_ACTIVE/phase41_semantic_quality/tools/xlsx_read.py", "已被仓库内 polars/openpyxl 读取器替代"),
]


def sha256(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as fh:
        for chunk in iter(lambda: fh.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def rewrite(text: str) -> tuple[str, list[str]]:
    changes: list[str] = []
    replacement = None
    if ROOT_PATH_RE.search(text):
        replacement = "ROOT = project_root()"
        changes.append("ROOT -> project_root() (Path)")
    elif ROOT_STR_RE.search(text):
        replacement = "ROOT = str(project_root())"
        changes.append("ROOT -> str(project_root())")

    text = re.sub(
        r'^PY\s*=\s*r?"D:\\\\?Anaconda_envs\\\\?PulseWeave\\\\?python\.exe"\s*$',
        "PY = sys.executable",
        text,
        flags=re.MULTILINE,
    )
    if 'PY = sys.executable' in text:
        changes.append("PY -> sys.executable")

    if replacement is not None:
        # Insert the bootstrap immediately before the ROOT assignment so that a
        # ``from __future__`` import stays at the top of the module.
        text = re.sub(
            r'^(ROOT\s*=\s*.*)$',
            BOOTSTRAP + replacement,
            text,
            count=1,
            flags=re.MULTILINE,
        )
        changes.append("added legacy_paths bootstrap")
    return text, changes


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--data-root", required=True)
    parser.add_argument("--out", required=True)
    args = parser.parse_args(argv)

    data_root = Path(args.data_root).resolve()
    migrated: list[dict] = []
    failed: list[dict] = []

    for src_rel, dest_rel, category in MIGRATE:
        src = data_root / src_rel
        dest = TOOLS / dest_rel
        if not src.exists():
            failed.append({"source": src_rel, "issue": "SOURCE_MISSING"})
            continue
        dest.parent.mkdir(parents=True, exist_ok=True)
        original = src.read_text(encoding="utf-8")
        rewritten, changes = rewrite(original)
        dest.write_text(rewritten, encoding="utf-8")
        try:
            py_compile.compile(str(dest), doraise=True)
            compiled = True
        except py_compile.PyCompileError as exc:
            compiled = False
            failed.append({"source": src_rel, "dest": dest_rel, "issue": f"COMPILE_ERROR: {exc}"})

        migrated.append(
            {
                "source": src_rel,
                "dest": f"tools/{dest_rel}",
                "category": category,
                "source_sha256": sha256(src),
                "dest_sha256": sha256(dest),
                "changes": changes,
                "compiles": compiled,
                "remaining_hardcoded_paths": len(re.findall(r'"[A-Za-z]:\\\\', rewritten)),
            }
        )

    payload = {
        "gate": "B1",
        "generated_at_utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
        "data_root": str(data_root),
        "migrated_count": len(migrated),
        "skipped_count": len(SKIP),
        "failed": failed,
        "migrated": migrated,
        "skipped": [{"source": s, "reason": r} for s, r in SKIP],
        "path_policy": (
            "migrated scripts resolve the production tree from RADS_DATA_ROOT via "
            "tools/legacy_paths.py and fail with a clear message when it is unset"
        ),
    }

    out = Path(args.out)
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(json.dumps(payload, ensure_ascii=False, indent=2), encoding="utf-8")
    print(f"migrated={len(migrated)} skipped={len(SKIP)} failed={len(failed)}")
    for item in failed:
        print("FAILED", item)
    bad = [m for m in migrated if m["remaining_hardcoded_paths"]]
    print(f"files with remaining drive-letter literals: {len(bad)}")
    for m in bad:
        print("  ", m["dest"], m["remaining_hardcoded_paths"])
    return 0 if not failed else 1


if __name__ == "__main__":
    raise SystemExit(main())
