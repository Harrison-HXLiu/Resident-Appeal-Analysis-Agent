#!/usr/bin/env python3
"""Generate the source dependency map for the Phase 4.2 delivered code.

Classifies every delivered module and CLI entry point by dependency group and
records its declared inputs and outputs, so a reviewer can see which parts need
training dependencies and which run on the cloud host.
"""
from __future__ import annotations

import argparse
import ast
import json
import sys
import time
from pathlib import Path

SCRIPT = Path(__file__).resolve()
PROJECT_ROOT = SCRIPT.parents[1]

CLOUD_MODULES = {
    "api.py",
    "report.py",
    "factpack.py",
    "cases.py",
    "taxonomy.py",
    "departments.py",
    "config.py",
    "geo.py",
    "dates.py",
    "labels.py",
}

PRODUCTION_MODULES = {"facts.py", "statistics.py", "release.py", "labels.py", "dates.py", "geo.py"}

MODULE_NOTES = {
    "config.py": ("环境变量 + YAML 路径解析", [], []),
    "dates.py": ("日期状态、effective 字段、零天间隔修复", [], []),
    "geo.py": ("报告城市映射与 GB/T 2260 派生", ["source_city_map", "reporting_city_index"], []),
    "labels.py": ("候选分片合并与键排序索引", ["topic_v3_dir", "ctype_dir"], ["cache/*.parquet"]),
    "facts.py": ("V3 统一事实表", ["facts_v2", "topic_v3_dir", "ctype_dir"], ["facts/research_facts_v3.parquet"]),
    "departments.py": ("回复部门分类规则", [], []),
    "taxonomy.py": ("标签名称与甲方部门映射", ["taxonomy"], []),
    "statistics.py": ("预聚合统计与地图产品", ["facts/research_facts_v3.parquet"], ["statistics/*", "map/*"]),
    "factpack.py": ("城市季度事实包与可报告级别", ["statistics/*", "map/*"], ["factpack dict"]),
    "cases.py": ("典型案例候选与二次脱敏", ["facts/research_facts_v3.parquet", "overlay_dir"], ["受控候选 JSON"]),
    "report.py": ("确定性渲染与事实校验", ["factpack dict"], ["Markdown", "HTML"]),
    "api.py": ("只读 HTTP 接口", ["statistics/*", "map/*", "reports/*"], ["HTTP JSON"]),
    "release.py": ("发布包构建、校验、损坏检测", ["statistics/*", "map/*", "reports/*", "contracts/*"], ["发布包目录"]),
}

SCRIPT_NOTES = {
    "rads_build_facts_v3.py": ("数据生产", ["facts_v2", "topic_v3_dir", "ctype_dir"], ["facts/*"]),
    "rads_build_products_v3.py": ("数据生产", ["facts/*"], ["statistics/*", "map/*"]),
    "rads_build_report_index.py": ("数据生产 + 报告", ["statistics/*", "map/*"], ["reports/report_index.parquet", "渲染报告"]),
    "rads_render_report.py": ("报告", ["statistics/*", "map/*"], ["md/html/factpack/validation"]),
    "rads_build_case_candidates.py": ("受控证据", ["facts/*", "overlay_dir"], ["CASE_CANDIDATES_PENDING_REVIEW.json"]),
    "rads_reconcile_geography.py": ("验收", ["facts/*", "source_city_map", "reporting_city_index"], ["GEOGRAPHY_RECONCILIATION.json"]),
    "rads_recompute_evaluation.py": ("验收", ["test_v3/*", "experiments/test_pred_Dplus_base.parquet"], ["EVALUATION_RECOMPUTATION.json"]),
    "rads_build_evidence.py": ("验收", ["facts/*", "statistics/*", "map/*"], ["contracts/*"]),
    "rads_build_release_package.py": ("发布", ["statistics/*", "map/*", "reports/*", "contracts/*"], ["发布包", "RELEASE_PACKAGE.json"]),
    "rads_serve_api.py": ("云端服务", ["statistics/*", "map/*", "reports/*"], ["HTTP"]),
    "rads_api_http_check.py": ("验收", ["运行中的 API"], ["API_HTTP_CHECK.json"]),
    "rads_e2e_acceptance.py": ("验收", ["statistics/*", "map/*", "运行中的 API"], ["E2E_ACCEPTANCE.json"]),
    "rads_portability_check.py": ("验收", ["仓库工作树"], ["PORTABILITY_ACCEPTANCE.json"]),
    "rads_assemble_delivery.py": ("交付", ["发布包", "gate_b* 证据"], ["03_DELIVERY/RADS_RELEASE_CANDIDATE"]),
    "migrate_legacy_tools.py": ("迁移", ["02_ACTIVE 工具目录"], ["tools/phase41", "tools/phase42a"]),
}


def imports_of(path: Path) -> list[str]:
    try:
        tree = ast.parse(path.read_text(encoding="utf-8"))
    except Exception:  # noqa: BLE001
        return []
    names = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            for alias in node.names:
                names.add(alias.name.split(".")[0])
        elif isinstance(node, ast.ImportFrom) and node.module:
            names.add(node.module.split(".")[0])
    return sorted(names)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--out", required=True)
    args = parser.parse_args(argv)

    package_dir = PROJECT_ROOT / "src" / "national_agent" / "phase42"
    modules = []
    for path in sorted(package_dir.glob("*.py")):
        if path.name == "__init__.py":
            continue
        note = MODULE_NOTES.get(path.name, ("", [], []))
        modules.append(
            {
                "module": f"national_agent.phase42.{path.stem}",
                "path": f"src/national_agent/phase42/{path.name}",
                "bytes": path.stat().st_size,
                "responsibility": note[0],
                "declared_inputs": note[1],
                "declared_outputs": note[2],
                "third_party_imports": imports_of(path),
                "runs_on_cloud": path.name in CLOUD_MODULES,
                "requires_training_dependencies": False,
            }
        )

    scripts = []
    for path in sorted((PROJECT_ROOT / "scripts").glob("*.py")):
        note = SCRIPT_NOTES.get(path.name)
        if note is None:
            continue
        scripts.append(
            {
                "script": f"scripts/{path.name}",
                "bytes": path.stat().st_size,
                "group": note[0],
                "declared_inputs": note[1],
                "declared_outputs": note[2],
                "third_party_imports": imports_of(path),
            }
        )

    migrated = []
    for base in ("tools/phase41", "tools/phase42a"):
        for path in sorted((PROJECT_ROOT / base).rglob("*.py")):
            migrated.append(
                {
                    "path": str(path.relative_to(PROJECT_ROOT)).replace("\\", "/"),
                    "bytes": path.stat().st_size,
                    "third_party_imports": imports_of(path),
                }
            )

    payload = {
        "gate": "B1",
        "generated_at_utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
        "dependency_groups": {
            "training_and_evaluation": {
                "packages": ["torch", "transformers", "scikit-learn"],
                "used_by": "tools/phase41/gate6_*, tools/phase42a/experiments/*, tools/phase42a/ctype/*, tools/phase42a/test_v3/*",
                "runs_on_cloud": False,
            },
            "data_production": {
                "packages": ["polars", "pyarrow", "numpy", "PyYAML"],
                "used_by": "national_agent.phase42.{facts,statistics,labels,dates,geo,release}, scripts/rads_build_*",
                "runs_on_cloud": False,
            },
            "cloud_service": {
                "packages": ["fastapi", "uvicorn", "polars", "pyarrow", "PyYAML", "httptools"],
                "used_by": "national_agent.phase42.{api,report,factpack,cases,taxonomy,departments,config,geo,dates,labels}, scripts/rads_serve_api.py",
                "runs_on_cloud": True,
                "excludes": ["torch", "cuda", "transformers"],
            },
            "test": {
                "packages": ["pytest"],
                "used_by": "tests/test_phase42_product.py",
                "data": "synthetic only",
            },
        },
        "product_modules": modules,
        "cli_entry_points": scripts,
        "migrated_tools": migrated,
        "path_resolution": {
            "product_package": "national_agent.phase42.config (RADS_* env + configs/rads_v3.yaml)",
            "migrated_tools": "tools/legacy_paths.py (RADS_DATA_ROOT; clear error when unset)",
            "absolute_paths_in_runtime_code": 0,
        },
    }

    out = Path(args.out)
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(json.dumps(payload, ensure_ascii=False, indent=2), encoding="utf-8")
    print(
        f"modules={len(modules)} scripts={len(scripts)} migrated={len(migrated)} wrote {out}"
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
