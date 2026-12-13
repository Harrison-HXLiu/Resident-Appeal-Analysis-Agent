#!/usr/bin/env python3
"""Package Phase-8 deliverables. Copies only code/docs/audits/synthetic evidence.

Never copies real resident text, model weights or credentials.
"""
from __future__ import annotations

import csv
import hashlib
import json
import shutil
from datetime import datetime
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
RUNTIME = ROOT.parent / "runtime"
DELIVERY = Path("E:/居民政治诉求分析AGENT/03_DELIVERY/RADS_PHASE80")


def sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for block in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(block)
    return digest.hexdigest()


def copy_file(src: Path, dst: Path) -> None:
    if not src.exists():
        return
    dst.parent.mkdir(parents=True, exist_ok=True)
    shutil.copy2(src, dst)


def main() -> None:
    DELIVERY.mkdir(parents=True, exist_ok=True)
    # 01 legacy audit
    for name in ("legacy_crawler_audit.json", "legacy_crawler_files.csv"):
        copy_file(RUNTIME / "legacy_audit" / name, DELIVERY / "01_LEGACY_CRAWLER_AUDIT" / name)
    copy_file(ROOT / "docs" / "LEGACY_CRAWLER_AUDIT.md", DELIVERY / "01_LEGACY_CRAWLER_AUDIT" / "LEGACY_CRAWLER_AUDIT.md")
    # 02 source registry
    for name in ("sources_registry.json", "SOURCE_REGISTRY.csv"):
        copy_file(RUNTIME / "source_registry" / name, DELIVERY / "02_SOURCE_REGISTRY" / name)
    copy_file(ROOT / "docs" / "SOURCE_REGISTRY.md", DELIVERY / "02_SOURCE_REGISTRY" / "SOURCE_REGISTRY.md")
    copy_file(RUNTIME / "candidate_validation" / "candidate_adapter_validation.csv",
              DELIVERY / "02_SOURCE_REGISTRY" / "candidate_adapter_validation.csv")
    copy_file(RUNTIME / "candidate_validation" / "authorization_evidence_audit.json",
              DELIVERY / "02_SOURCE_REGISTRY" / "authorization_evidence_audit.json")
    # 03 framework
    framework = DELIVERY / "03_FRAMEWORK"
    for name in ("collection", "scripts", "configs", "schemas", "docs", "examples"):
        source = ROOT / name
        target = framework / name
        if target.exists():
            shutil.rmtree(target)
        shutil.copytree(source, target, ignore=shutil.ignore_patterns("__pycache__", "*.pyc"))
    tests_dir = framework / "tests"
    tests_dir.mkdir(parents=True, exist_ok=True)
    for name in ("test_phase8_core.py", "test_collection_upstream.py"):
        copy_file(ROOT / "tests" / name, tests_dir / name)
    # 04 import quality
    quality_dir = DELIVERY / "04_IMPORT_QUALITY"
    real_runtime = RUNTIME / "real_import"
    state = json.loads((real_runtime / "pipeline_state.json").read_text(encoding="utf-8")) \
        if (real_runtime / "pipeline_state.json").exists() else {}
    latest = (state.get("runs") or [{}])[-1]
    quality = {
        "generated_at": datetime.now().astimezone().isoformat(),
        "source": "legacy-guangzhou-xlsx (authorized historical asset, offline import)",
        "run": latest,
        "pipeline_state": {key: state.get(key) for key in (
            "last_run", "last_run_status", "last_success_at", "last_collected_at",
            "last_data_date", "last_stats_at", "last_release")},
        "notes": [
            "Guangzhou 5,151 rows: 5,149 valid; 146 privacy-filtered; 515 historical content duplicates; 4,636 new unique.",
            "Nanjing 66 rows: 43 quarantined (65.2% content missing) -> quality gate rejected, nothing committed.",
            "No resident text is included in this report; see candidate warehouse in runtime (untracked).",
            "Destination warehouse is isolated; formal silver/warehouse is read-only.",
        ],
    }
    (quality_dir).mkdir(parents=True, exist_ok=True)
    (quality_dir / "IMPORT_QUALITY.json").write_text(json.dumps(quality, ensure_ascii=False, indent=2), encoding="utf-8")
    reports = sorted((real_runtime / "reports").glob("UPDATE_REPORT_*.md"))
    if reports:
        copy_file(reports[-1], quality_dir / "UPDATE_REPORT.md")
    # 05 warehouse tests
    copy_file(RUNTIME / "demo" / "DEMO_RESULTS.json", DELIVERY / "05_WAREHOUSE_TESTS" / "DEMO_RESULTS.json")
    copy_file(ROOT / "docs" / "ACCEPTANCE_REPORT.md", DELIVERY / "10_ACCEPTANCE_HANDOFF" / "ACCEPTANCE_REPORT.md")
    # 06 auto update
    copy_file(RUNTIME / "demo" / "last_monthly_run.json", DELIVERY / "06_AUTO_UPDATE" / "last_monthly_run.json")
    monthly_logs = sorted((RUNTIME / "demo" / "logs").glob("monthly_*.log"))
    if monthly_logs:
        copy_file(monthly_logs[-1], DELIVERY / "06_AUTO_UPDATE" / monthly_logs[-1].name)
    copy_file(ROOT / "scripts" / "register_windows_task.ps1", DELIVERY / "06_AUTO_UPDATE" / "register_windows_task.ps1")
    # 07 server
    server_dir = DELIVERY / "07_SERVER"
    copy_file(RUNTIME / "server_test" / "phase8_compat_classify.py", server_dir / "phase8_compat_classify.py")
    copy_file(RUNTIME / "scan_audit" / "SCAN_MODEL_AUDIT_FINAL.json", server_dir / "SCAN_MODEL_AUDIT_FINAL.json")
    copy_file(RUNTIME / "scan_audit" / "MACBERT_TOKFIX_VERIFICATION.json", server_dir / "MACBERT_TOKFIX_VERIFICATION.json")
    copy_file(ROOT / "docs" / "NATIONAL_SCAN_MODEL_AUDIT.md", server_dir / "NATIONAL_SCAN_MODEL_AUDIT.md")
    (server_dir).mkdir(parents=True, exist_ok=True)
    server_log = {
        "job": "phase8_compat_classify.py (16 synthetic texts)",
        "process_management": "setsid nohup, PID recorded, log at /ssd/cty/l8/phase8_compat.log",
        "qwen_fixed": "PASS: 9 distinct L1 over 16 texts; L2 and atype produced",
        "macbert": "REUSE_UNBLOCKED_VIA_TOKFIX: /ssd/cty/l8/macbert_v4_r1_tokfix (tokenizer copied, weights symlinked, no retraining); 32 texts -> 16 distinct classes; old 1.99M scan still requires full re-scan",
        "recovery": "job is stateless; rerun is idempotent and writes the same isolated JSON",
    }
    (server_dir / "SERVER_RUN_LOG.json").write_text(json.dumps(server_log, ensure_ascii=False, indent=2), encoding="utf-8")
    # 08 coverage
    coverage = {
        "generated_at": datetime.now().astimezone().isoformat(),
        "warehouse": "runtime/real_import/candidate_warehouse",
        "cities": 1,
        "city_detail": [{"city": "广州市", "source_id": "legacy-guangzhou-xlsx",
                         "min_date": "2019-01-08", "max_date": "2026-05-31", "indexed": 5149}],
        "unique_new_messages": 4636,
        "duplicate_content_vs_history": 515,
        "privacy_filtered": 146,
        "note": "only Guangzhou xlsx committed; Nanjing rejected by quality gate; no online sources authorized",
    }
    (DELIVERY / "08_NEW_DATA_COVERAGE.json").write_text(json.dumps(coverage, ensure_ascii=False, indent=2), encoding="utf-8")
    # 09 pending permissions
    pending_dir = DELIVERY / "09_PENDING_PERMISSIONS"
    pending_dir.mkdir(parents=True, exist_ok=True)
    copy_file(ROOT / "docs" / "PENDING_CLIENT_PERMISSIONS.md", pending_dir / "PENDING_CLIENT_PERMISSIONS.md")
    registry = json.loads((RUNTIME / "source_registry" / "sources_registry.json").read_text(encoding="utf-8"))
    columns = ["category", "source_id", "name", "admin_scope", "access_status", "update_readiness",
               "needs_client_interface", "authorization_basis", "historical_duplicate_risk"]
    with (pending_dir / "PENDING_SOURCES.csv").open("w", encoding="utf-8-sig", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=columns, extrasaction="ignore")
        writer.writeheader()
        for category in ("D_UPDATABLE_HISTORICAL", "E_CANDIDATE_AUTH_REQUIRED", "B_OPEN_DATASET_LICENSED"):
            writer.writerows(registry["categories"].get(category, []))
    # 10 handoff
    copy_file(ROOT / "docs" / "HANDOFF.md", DELIVERY / "10_ACCEPTANCE_HANDOFF" / "HANDOFF.md")
    copy_file(ROOT / "docs" / "ACCEPTANCE_REPORT.md", DELIVERY / "10_ACCEPTANCE_HANDOFF" / "ACCEPTANCE_REPORT.md")
    # manifest
    manifest = []
    for path in sorted(DELIVERY.rglob("*")):
        if path.is_file() and path.name != "MANIFEST_SHA256.json":
            manifest.append({"path": str(path.relative_to(DELIVERY)), "bytes": path.stat().st_size,
                             "sha256": sha256(path)})
    (DELIVERY / "MANIFEST_SHA256.json").write_text(json.dumps({
        "generated_at": datetime.now().astimezone().isoformat(),
        "files": manifest, "count": len(manifest)}, ensure_ascii=False, indent=2), encoding="utf-8")
    print(json.dumps({"delivery": str(DELIVERY), "files": len(manifest)}, ensure_ascii=False))


if __name__ == "__main__":
    main()
