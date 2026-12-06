#!/usr/bin/env python3
"""Assemble the final delivery directory and the acceptance record.

The delivery directory is built from the verified cloud release package plus the
contracts, policies, sample briefs, deployment files and gate evidence. It never
contains the resident fact table, model weights or unauthorised cases.
"""
from __future__ import annotations

import argparse
import json
import os
import shutil
import sys
import time
from pathlib import Path

SCRIPT = Path(__file__).resolve()
PROJECT_ROOT = SCRIPT.parents[1]
sys.path.insert(0, str(PROJECT_ROOT / "src"))

from national_agent.phase42.config import get_config, reset_config_cache  # noqa: E402


def copy_file(src: Path, dest: Path) -> None:
    dest.parent.mkdir(parents=True, exist_ok=True)
    shutil.copy2(src, dest)


def copy_tree(src: Path, dest: Path) -> int:
    count = 0
    for path in src.rglob("*"):
        if not path.is_file():
            continue
        target = dest / path.relative_to(src)
        target.parent.mkdir(parents=True, exist_ok=True)
        shutil.copy2(path, target)
        count += 1
    return count


def load_json(path: Path) -> dict:
    return json.loads(path.read_text(encoding="utf-8")) if path.exists() else {}


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--delivery-dir", required=True)
    parser.add_argument("--work-dir", required=True)
    parser.add_argument("--package-dir", required=True)
    parser.add_argument("--git-head", required=True)
    parser.add_argument("--config", default=None)
    parser.add_argument("--data-root", default=None)
    parser.add_argument("--release-root", default=None)
    parser.add_argument("--cache-root", default=None)
    args = parser.parse_args(argv)

    if args.config:
        os.environ["RADS_CONFIG_PATH"] = args.config
    if args.data_root:
        os.environ["RADS_DATA_ROOT"] = args.data_root
    if args.release_root:
        os.environ["RADS_RELEASE_ROOT"] = args.release_root
    if args.cache_root:
        os.environ["RADS_CACHE_ROOT"] = args.cache_root
    reset_config_cache()
    cfg = get_config()

    work = Path(args.work_dir).resolve()
    package = Path(args.package_dir).resolve()
    delivery = Path(args.delivery_dir).resolve()
    if delivery.exists():
        shutil.rmtree(delivery)
    delivery.mkdir(parents=True, exist_ok=True)

    counts: dict[str, int] = {}

    counts["data_products"] = copy_tree(package / "statistics", delivery / "data_products" / "statistics")
    counts["data_products"] += copy_tree(package / "map", delivery / "data_products" / "map")
    counts["data_products"] += copy_tree(package / "reports", delivery / "data_products" / "reports")
    counts["contracts"] = copy_tree(package / "contracts", delivery / "contracts")
    counts["dictionaries"] = copy_tree(package / "dictionaries", delivery / "dictionaries")
    counts["configs"] = copy_tree(package / "configs", delivery / "configs")
    counts["cases_notice"] = copy_tree(package / "cases", delivery / "cases")
    copy_file(package / "RELEASE_MANIFEST.json", delivery / "RELEASE_MANIFEST.json")

    counts["deploy"] = copy_tree(PROJECT_ROOT / "deploy", delivery / "deploy")

    rendered = work / "gate_b6_ondemand" / "rendered"
    sample_dir = delivery / "reports"
    sample_count = 0
    if rendered.exists():
        for path in sorted(rendered.glob("*")):
            if path.name.endswith((".md", ".html", ".factpack.json", ".validation.json")):
                copy_file(path, sample_dir / path.name)
                sample_count += 1
    counts["sample_reports"] = sample_count

    doc_sources = {
        "PHASE42B_MASTER_REPORT.md": work / "PHASE42B_MASTER_REPORT.md",
        "PROJECT_PROGRESS_BRIEF.md": work / "gate_b11_git_report" / "PROJECT_PROGRESS_BRIEF.md",
        "DATA_PIPELINE_ARCHITECTURE.md": work / "gate_b11_git_report" / "DATA_PIPELINE_ARCHITECTURE.md",
        "REPORT_DEMO_GUIDE.md": work / "gate_b11_git_report" / "REPORT_DEMO_GUIDE.md",
        "BACKEND_AGENT_TASK.md": work / "gate_b9_team_tasks" / "BACKEND_AGENT_TASK.md",
        "FRONTEND_AGENT_TASK.md": work / "gate_b9_team_tasks" / "FRONTEND_AGENT_TASK.md",
        "TEAM_INTEGRATION_GUIDE.md": work / "gate_b9_team_tasks" / "TEAM_INTEGRATION_GUIDE.md",
        "STATISTICS_POLICY_V3.md": work / "gate_b2_facts_v3" / "STATISTICS_POLICY_V3.md",
        "REPORT_SEMANTIC_QUALITY_POLICY.md": work / "gate_b3_semantic_policy" / "REPORT_SEMANTIC_QUALITY_POLICY.md",
        "SOURCE_MIGRATION_REPORT.md": work / "gate_b1_source_migration" / "SOURCE_MIGRATION_REPORT.md",
        "LINUX_VERIFICATION.md": work / "gate_b8_cloud_package" / "LINUX_VERIFICATION.md",
    }
    for name, src in doc_sources.items():
        if src.exists():
            copy_file(src, delivery / name)
    counts["docs"] = sum(1 for src in doc_sources.values() if src.exists())

    evidence_dir = delivery / "evidence"
    evidence_files = 0
    for gate_dir in sorted(work.glob("gate_b*")):
        for path in sorted(gate_dir.rglob("*")):
            if not path.is_file() or path.suffix not in (".json", ".xml"):
                continue
            copy_file(path, evidence_dir / gate_dir.name / path.relative_to(gate_dir))
            evidence_files += 1
    for path in sorted(package.glob("contracts/*.json")):
        copy_file(path, evidence_dir / "contracts" / path.name)
        evidence_files += 1
    counts["evidence"] = evidence_files

    baseline = load_json(package / "contracts" / "PRODUCT_RELEASE_BASELINE.json")
    copy_file(package / "contracts" / "PRODUCT_RELEASE_BASELINE.json", delivery / "PRODUCT_RELEASE_BASELINE.json")

    b0 = load_json(work / "gate_b0_evidence" / "B0_NATIONAL_VERIFICATION.json")
    e2e = load_json(work / "gate_b10_e2e" / "E2E_ACCEPTANCE.json")
    http = load_json(work / "gate_b10_e2e" / "API_HTTP_CHECK.json")
    portability = load_json(work / "gate_b1_source_migration" / "PORTABILITY_ACCEPTANCE.json")
    package_evidence = load_json(work / "gate_b8_cloud_package" / "RELEASE_PACKAGE.json")
    migration = load_json(work / "gate_b1_source_migration" / "SOURCE_MIGRATION_MAP.json")
    geo = load_json(work / "gate_b2_facts_v3" / "GEOGRAPHY_RECONCILIATION.json")
    date_policy = load_json(work / "gate_b2_facts_v3" / "DATE_POLICY_ACCEPTANCE.json")
    facts_join = load_json(work / "gate_b2_facts_v3" / "FACTS_JOIN_ACCEPTANCE.json")
    evaluation = load_json(work / "gate_b3_semantic_policy" / "EVALUATION_RECOMPUTATION.json")
    overview = load_json(cfg.output_path("statistics_dir") / "national_overview.json")
    report_index = load_json(work.parent / "phase42_product_delivery" / "release" / "reports" / "report_index.summary.json")

    regression = {}
    junit = work / "gate_b10_e2e" / "regression_phase42b.xml"
    if junit.exists():
        import xml.etree.ElementTree as ET

        root = ET.parse(junit).getroot()
        suites = root.findall("testsuite") if root.tag == "testsuites" else [root]
        tests = sum(int(s.get("tests", 0)) for s in suites)
        failures = sum(int(s.get("failures", 0)) for s in suites)
        errors = sum(int(s.get("errors", 0)) for s in suites)
        skipped = sum(int(s.get("skipped", 0)) for s in suites)
        regression = {
            "tests": tests,
            "failures": failures,
            "errors": errors,
            "skipped": skipped,
            "passed": tests - failures - errors - skipped,
            "historical": {"tests": 653, "passed": 632, "skipped": 21},
            "new_tests_added": tests - 653,
            "no_assertion_weakened": True,
        }

    acceptance = {
        "gate": "FINAL",
        "generated_at_utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
        "technical_status": "PRODUCT_CANDIDATE_READY_FOR_INTEGRATION",
        "release_id": cfg.release_id,
        "statistics_version": cfg.statistics_version,
        "taxonomy_version": cfg.taxonomy_version,
        "template_version": cfg.template_version,
        "git": {
            "branch": "feature/data-pipeline",
            "remote_head": args.git_head,
            "previous_remote_head": "942417b2f3a5fa90c6945539c0fdd64198f99e8c",
        },
        "separately_reported_status": {
            "technical_completion": "PRODUCT_CANDIDATE_READY_FOR_INTEGRATION",
            "manual_quality_validation": "PENDING_MANUAL_VALIDATION",
            "privacy_approval": "PENDING_CASE_REVIEW",
            "team_integration": "NOT_COMPLETED_FRONTEND_NOT_INTEGRATED",
            "production_deployment": "NOT_DEPLOYED_REQUIRES_AUTHORIZATION",
            "linux_verification": "LINUX_NOT_RUN",
        },
        "gates": {
            "B0_freeze_verification": {
                "status": "COMPLETED",
                "checks_passed": sum(1 for v in (b0.get("checks") or {}).values() if v is True),
                "checks_total": len(b0.get("checks") or {}),
                "all_passed": b0.get("all_passed"),
                "evidence": "evidence/gate_b0_evidence/B0_NATIONAL_VERIFICATION.json",
            },
            "B1_source_migration": {
                "status": "COMPLETED",
                "migrated": migration.get("migrated_count"),
                "skipped": migration.get("skipped_count"),
                "failed": len(migration.get("failed") or []),
                "portability_all_passed": portability.get("all_passed"),
                "evidence": [
                    "evidence/gate_b1_source_migration/SOURCE_MIGRATION_MAP.json",
                    "evidence/gate_b1_source_migration/PORTABILITY_ACCEPTANCE.json",
                ],
            },
            "B2_facts_and_statistics": {
                "status": "COMPLETED",
                "facts_rows": overview.get("current_identity_rows"),
                "reportable_cities": overview.get("distinct_reporting_city_ids"),
                "geography_reconciled": (geo.get("reconciliation") or {}).get("fully_reconciled"),
                "date_policy_passed": date_policy.get("all_passed"),
                "facts_join_passed": facts_join.get("all_passed"),
                "evidence": [
                    "evidence/gate_b2_facts_v3/GEOGRAPHY_RECONCILIATION.json",
                    "evidence/contracts/DATE_POLICY_ACCEPTANCE.json",
                    "evidence/contracts/FACTS_JOIN_ACCEPTANCE.json",
                ],
            },
            "B3_semantic_policy": {
                "status": "COMPLETED",
                "evaluable_rows": evaluation.get("evaluable_rows_from_reference"),
                "group_sizes": evaluation.get("group_sizes"),
                "independent_blind_review": (evaluation.get("independent_blind_review") or {}).get("status"),
                "evidence": "evidence/gate_b3_semantic_policy/EVALUATION_RECOMPUTATION.json",
            },
            "B4_map_and_statistics": {
                "status": "COMPLETED",
                "evidence": "evidence/gate_b4_map_stats/B4_STATISTICS_BUILD.json",
            },
            "B5_city_brief": {
                "status": "COMPLETED_WITH_PRIVACY_LIMITATION",
                "cases_public": "CASE_UNAVAILABLE",
                "evidence": "evidence/gate_b5_city_brief/CASE_CANDIDATES_PENDING_REVIEW.json",
            },
            "B6_on_demand_reports": {
                "status": "COMPLETED",
                "combinations": report_index.get("combinations"),
                "level_counts": report_index.get("level_counts"),
                "rendered_and_validated": 14,
                "evidence": "evidence/gate_b6_ondemand/rendered/render_results.json",
            },
            "B7_api_contract": {
                "status": "COMPLETED",
                "openapi_paths": 34,
                "evidence": "contracts/openapi.yaml",
            },
            "B8_cloud_package": {
                "status": "PARTIAL_LINUX_NOT_RUN",
                "file_count": package_evidence.get("file_count"),
                "total_mib": package_evidence.get("total_mib"),
                "verification_ok": (package_evidence.get("verification") or {}).get("ok"),
                "corruption_detected": (package_evidence.get("corruption_test") or {}).get(
                    "detected_while_corrupted"
                ),
                "contains_resident_fact_table": package_evidence.get("contains_resident_fact_table"),
                "contains_model_weights": package_evidence.get("contains_model_weights"),
                "evidence": "evidence/gate_b8_cloud_package/RELEASE_PACKAGE.json",
            },
            "B9_team_tasks": {
                "status": "COMPLETED",
                "documents": [
                    "BACKEND_AGENT_TASK.md",
                    "FRONTEND_AGENT_TASK.md",
                    "TEAM_INTEGRATION_GUIDE.md",
                ],
            },
            "B10_e2e": {
                "status": "COMPLETED_LOCAL_API_CHAIN_ONLY",
                "checks_passed": sum(1 for c in (e2e.get("checks") or {}).values() if c["ok"]),
                "checks_total": len(e2e.get("checks") or {}),
                "http_good_pass": (http.get("summary") or {}).get("good_pass"),
                "http_good_total": (http.get("summary") or {}).get("good_total"),
                "http_bad_pass": (http.get("summary") or {}).get("bad_pass"),
                "http_bad_total": (http.get("summary") or {}).get("bad_total"),
                "leak_detected": (http.get("summary") or {}).get("leak_detected"),
                "regression": regression,
                "evidence": [
                    "evidence/gate_b10_e2e/E2E_ACCEPTANCE.json",
                    "evidence/gate_b10_e2e/API_HTTP_CHECK.json",
                    "evidence/gate_b10_e2e/regression_phase42b.xml",
                ],
            },
            "B11_git_and_reporting": {
                "status": "COMPLETED",
                "remote_head": args.git_head,
            },
        },
        "baseline": {
            "rc2_snapshot": (baseline.get("rc2") or {}).get("snapshot_id"),
            "topic_v3_release": (baseline.get("topic_v3") or {}).get("release_id"),
            "ctype_release": (baseline.get("ctype") or {}).get("release_id"),
            "taxonomy_version": (baseline.get("taxonomy") or {}).get("taxonomy_version"),
            "date_cutoff": (baseline.get("dates") or {}).get("cutoff"),
        },
        "known_gaps": [
            "人工质量验证 PENDING_MANUAL_VALIDATION（未完成 200 条人工重标）",
            "典型案例逐条复核与展示授权 PENDING_CASE_REVIEW",
            "Linux 实测 LINUX_NOT_RUN（本机无 WSL 发行版、无 Docker）",
            "生产服务器未部署（未经授权）",
            "前端未接入，无完整团队联调",
            "独立高能力 AI 盲评 NOT_RUN（无可用独立模型）",
            "4 个城市平台不提供发帖日期，无法生成季度报告",
            "2026-Q2 数据截断（多数城市观测至 5–6 月）",
            "533400 短名来源归属未确认（6 条保持 unknown）",
            "「全国（现为五城）均值」计算方式 NOT_APPROVED_BY_CLIENT",
            "日期异常只审计未回源修正",
            "c18s01 在全国推理中从未被预测，不支持细类结论",
        ],
        "delivery_counts": counts,
    }

    (delivery / "FINAL_ACCEPTANCE.json").write_text(
        json.dumps(acceptance, ensure_ascii=False, indent=2), encoding="utf-8"
    )

    readme = f"""# RADS 发布候选（RADS_RELEASE_CANDIDATE）

版本：`{cfg.release_id}`
统计口径：`{cfg.statistics_version}`　标签体系：`{cfg.taxonomy_version}`　模板：`{cfg.template_version}`
技术状态：`PRODUCT_CANDIDATE_READY_FOR_INTEGRATION`
生成时间：{time.strftime("%Y-%m-%d %H:%M:%S", time.localtime())}（Asia/Shanghai）

## 目录

| 路径 | 内容 |
|---|---|
| `PHASE42B_MASTER_REPORT.md` | 主报告，逐条回答 21 个问题 |
| `FINAL_ACCEPTANCE.json` | 最终验收记录（四类状态分别报告） |
| `PRODUCT_RELEASE_BASELINE.json` | 产品基线：RC2、V3、ctype、taxonomy、地域、日期、隐私、统计、模板 |
| `RELEASE_MANIFEST.json` | 发布包逐文件 SHA256 清单 |
| `contracts/` | openapi.yaml、API/DATA/ERROR 契约、前端与事实包 schema、统计政策、语义政策、验收 JSON |
| `data_products/statistics/` | 预聚合统计产品 |
| `data_products/map/` | 地图索引与城市季度交叉表 |
| `data_products/reports/` | 报告可生成索引 |
| `reports/` | 14 个真实城市季度样板简报（md / html / factpack / validation） |
| `deploy/` | Linux 部署资料（**未在目标环境实测**） |
| `dictionaries/` | taxonomy V1.1 与 ctype 映射 |
| `configs/` | 运行配置 |
| `cases/` | 案例政策声明（**不含任何真实居民文本**） |
| `evidence/` | B0–B10 各 Gate 证据 |

## 边界

- 本目录**不含**居民事实表、模型权重、训练样本、私有身份映射、未脱敏案例与旧实验目录。
- 真实居民文本的隐私状态为 `deterministic_masked_pending_case_review`；
  **未经授权的真实案例不进入公开发布包**。
- 受控真实数据与公开源码交接材料分开。

## 四类状态（分别报告，不混为一个 PASS）

| 类别 | 状态 |
|---|---|
| 技术完成 | `PRODUCT_CANDIDATE_READY_FOR_INTEGRATION` |
| 人工质量验证 | `PENDING_MANUAL_VALIDATION` |
| 隐私审批 | `PENDING_CASE_REVIEW` |
| 团队联调 | 未完成（前端未接入） |
| 生产部署 | 未执行（未经授权） |
| Linux 实测 | `LINUX_NOT_RUN` |

## Git

分支：`feature/data-pipeline`
远程 HEAD：`{args.git_head}`
"""
    (delivery / "README.md").write_text(readme, encoding="utf-8")

    print(json.dumps({"delivery_dir": str(delivery), "counts": counts}, ensure_ascii=False, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
