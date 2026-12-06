"""Build the controlled RADS V1.0 RC2 composite candidate.

This script deliberately does not run national data processing.  It only reads
existing accepted evidence, hashes referenced files, and assembles a versioned
base snapshot plus an independent privacy overlay.

Hard prerequisites are checked before any output directory is created:
  * _phase26_quality_closure/d2_acceptance.json has status PASS;
  * _phase26_quality_closure/gate6_pilot/pilot_foundation_validation.json has status PASS;
  * the national privacy overlay manifest and its acceptance file exist, and
    the acceptance file has status PASS.

The expanded Gate 6 pilot supersedes the initial smoke pilot for RC2 acceptance.
"""

from __future__ import annotations

import argparse
import csv
import hashlib
import json
import os
import re
import shutil
import subprocess
import sys
import tempfile
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Iterable

ROOT = Path(__file__).resolve().parents[2]
PHASE26 = "_phase26_quality_closure"
SNAPSHOT_ID = "rads-v1.0-rc2-candidate"
PUBLICATION_STATUS = "NOT_PUBLISHED"
BASE_SNAPSHOT_ID = "rads-v1.0-candidate-001"
BASE_MANIFEST_REL = "warehouse/phase2_candidate/snapshots/rads-v1.0-candidate-001/manifest.json"
CANDIDATE002_MANIFEST_REL = "warehouse/phase2_candidate/snapshots/rads-v1.0-candidate-002/manifest.json"
CURRENT_REL = "warehouse/phase2_candidate/CURRENT"
RC2_DIR_REL = f"warehouse/phase2_candidate/rc2/{SNAPSHOT_ID}"
HANDOFF_REL = f"{PHASE26}/TEAM_HANDOFF_RC2"
D2_ACCEPTANCE_REL = f"{PHASE26}/d2_acceptance.json"
GATE6_ACCEPTANCE_REL = f"{PHASE26}/gate6_pilot/pilot_foundation_validation.json"
# Overlay file_hashes are relative to the manifest parent for rc2_reader.py --deep.
OVERLAY_MANIFEST_REL = f"{PHASE26}/overlay_rc2/manifest.json"
OVERLAY_ACCEPTANCE_REL = f"{PHASE26}/overlay_rc2_acceptance.json"
REGRESSION_EVIDENCE_REL = f"{PHASE26}/logs/final_regression.json"
GATE7_EVIDENCE_REL = f"{PHASE26}/gate7_regression_matrix.json"
PROTECTED_AUDIT_REL = f"{PHASE26}/protected_assets_final_audit.json"
BASELINE_REL = f"{PHASE26}/BASELINE_PROTECTION.json"
STATE_HASH_REL = f"{PHASE26}/state_hash_check.json"
RECOVERY_REL = f"{PHASE26}/RECOVERY_CHECKPOINT.json"
ROW_RECONCILIATION_REL = f"{PHASE26}/ROW_COUNT_DISCREPANCY.json"
ADMIN_VALIDATION_REL = f"{PHASE26}/admin_mapping_validation.json"
QUALITY_SUMMARY_REL = "_phase25_overnight/quality/dataset_quality_summary.json"
CURRENT_QUALITY_REL = "_phase25_overnight/quality/current_message_quality.json"
READINESS_REL = f"{PHASE26}/gate6_pilot/availability_matrix.csv"
METRIC_DICTIONARY_REL = f"{PHASE26}/gate6_pilot/report_metric_dictionary.csv"
RADS_STANDARD_REL = "_phase25_overnight/TEAM_HANDOFF_RC1/RADS_V1.0.md"
FIELD_DICTIONARY_REL = "_phase25_overnight/TEAM_HANDOFF_RC1/data_dictionary.csv"
CLASSIFICATION_CONTRACT_REL = "_phase25_overnight/TEAM_HANDOFF_RC1/contracts/CLASSIFICATION_CONTRACT.md"
INCREMENTAL_CONTRACT_REL = "_phase25_overnight/TEAM_HANDOFF_RC1/INCREMENTAL_UPDATE_OPERATIONS.md"
PIPELINE_CONTRACT_REL = "_phase25_overnight/TEAM_HANDOFF_RC1/DATA_PIPELINE_OPERATIONS.md"
SOURCE_REGISTRY_REL = "warehouse/manifests/source_file_registry.csv"
OVERLAY_FINAL_ACCEPTANCE_REL = f"{PHASE26}/OVERLAY_FINAL_ACCEPTANCE.json"
OVERLAY_FINAL_ACCEPTANCE_MD_REL = f"{PHASE26}/OVERLAY_FINAL_ACCEPTANCE.md"
PRIVACY_OVERLAY_MANIFEST_REL = f"{PHASE26}/PRIVACY_OVERLAY_MANIFEST.json"
PRIVACY_OVERLAY_AUDIT_REL = f"{PHASE26}/PRIVACY_OVERLAY_AUDIT.json"
OVERLAY_RESOURCE_SUMMARY_REL = f"{PHASE26}/overlay_resource_summary.json"
OVERLAY_TASK_RECONCILIATION_REL = f"{PHASE26}/overlay_task_reconciliation.csv"
OVERLAY_PRIVACY_SUMMARY_REL = f"{PHASE26}/overlay_privacy_summary.json"
SEMANTIC_REPLAY_AUDIT_REL = f"{PHASE26}/OVERLAY_SEMANTIC_REPLAY_AUDIT.json"
OVERLAY_RESUME_AUTHORIZATION_REL = f"{PHASE26}/overlay_rc2/resume_authorization.json"
OVERLAY_CHECKPOINT_COPY_REL = f"{PHASE26}/overlay_rc2/checkpoint_manifest.json"
OVERLAY_PROGRESS_REL = f"{PHASE26}/overlay_rc2/progress.json"
NATIONAL_AGENT_REL = "national-agent"
PHASE26_DIR_REL = Path(PHASE26)
# Section 8.3 requires these sixteen categories; the builder numbers its own
# documents, so this table is the only place the mapping is asserted.
HANDOFF_REQUIRED_CATEGORIES = (
    (1, "README", ("README.md",)),
    (2, "数据目录结构", ("17_DIRECTORY_STRUCTURE.md",)),
    (3, "数据字典", ("02_FIELD_DICTIONARY.csv",)),
    (4, "数据标准", ("01_DATA_STANDARD.md",)),
    (5, "去重口径", ("04_DEDUPE_METHOD.md",)),
    (6, "隐私规则说明", ("18_PRIVACY_RULES.md",)),
    (7, "Overlay运行说明", ("19_OVERLAY_OPERATIONS.md",)),
    (8, "报告统计分母规范", ("07_DENOMINATOR_STANDARD.md",)),
    (9, "城市季度数据可用性", ("11_READINESS_SUMMARY.md",)),
    (10, "分类输入输出契约", ("08_CLASSIFICATION_IO.md",)),
    (11, "增量处理契约", ("09_INCREMENTAL_UPDATE.md",)),
    (12, "运行命令", ("12_RUN_COMMANDS.md",)),
    (13, "数据版本信息", ("20_DATA_VERSION_INFO.md",)),
    (14, "独立验收报告", ("21_INDEPENDENT_ACCEPTANCE.md",)),
    (15, "审批与风险清单", ("15_APPROVAL_RISKS.md",)),
    (16, "SHA256 Manifest", ("16_SHA256_MANIFEST.txt",)),
)
HANDOFF_SUPPORTING_FILES = (
    "03_DATA_PIPELINE.md", "05_QUALITY_SUMMARY.md", "06_GEOGRAPHY_STANDARD.md",
    "10_EVIDENCE_PROTOCOL.md", "13_JSON_SCHEMAS", "14_SYNTHETIC_DEMO", "evidence_index.json",
)
D2_REQUIRED = (
    "FILE_LINEAGE_REPORT.md",
    "file_overlap_matrix.csv",
    "source_lineage_graph.json",
    "dedupe_candidate_tiers.csv",
    "dedupe_scenario_summary.csv",
    "city_quarter_dedupe_impact.csv",
    "dedupe_review_priority.csv",
)
OVERLAY_FIELDS = {
    "message_id": "当前留言身份主键；与基础 current_message_index 对齐",
    "content_hash": "原始观察内容哈希；跨版本保持不变",
    "title_masked": "按当前隐私规则脱敏后的标题",
    "content_masked": "按当前隐私规则脱敏后的正文",
    "city_code": "候选官方行政区划代码；不等于居民居住地",
    "post_date": "留言日期；保留原日期精度和未知状态",
    "ctype_raw": "来源留言类型原值；不是正式主题分类",
    "schema_version": "分类输入 schema 版本",
    "cleaning_version": "清洗规则版本",
    "classification_status": "分类输入状态；不代表正式分类已完成",
    "reply_masked": "按当前隐私规则脱敏后的回复",
    "privacy_version": "实际应用的脱敏规则版本",
    "classification_input_hash": "由 masked 文本、地域、日期和版本重算的模型输入身份",
    "source_content_hash": "来源内容哈希；必须等于 content_hash",
    "privacy_status": "脱敏处理状态；规则通过不是合规认证",
}

PII_PATTERNS = {
    "mobile_phone": re.compile(r"(?<![A-Za-z0-9])(?:\+?86[-\s]?)?1[3-9](?:[-\s]?\d){9}(?![A-Za-z0-9])"),
    "email": re.compile(r"(?<![\w.+-])[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}(?![\w.-])"),
    "cn_id_card": re.compile(r"(?<![A-Za-z0-9])\d{17}[\dXx](?![A-Za-z0-9])"),
    "url": re.compile(r"(?i)\b(?:https?://|www\.)\S+"),
    "landline_phone": re.compile(r"(?<!\d)(?:\+?86[-\s]?)?0\d{2,3}(?:[-\s]?\d){7,8}(?!\d)"),
    "bank_account": re.compile(r"(?<!\d)\d{16,19}(?!\d)"),
    "labeled_resident_name": re.compile(r"(?:姓名|当事人|联系人|居民姓名)\s*[:：]\s*[\u4e00-\u9fff]{2,4}"),
    "labeled_residential_address": re.compile(r"(?:现住址|居住地址|通讯地址|联系地址|户籍地址|住址|地址|所在地)\s*[:：]\s*[^\n。；;]{4,}"),
}
SENSITIVE_PATH_PATTERNS = {
    "absolute_resident_data_path": re.compile(r"(?i)(?:[a-z]:[\\/]+|/(?:home|mnt|data)/)[^\n\r\"']*(?:居民政治诉求|/data/|current_index\.sqlite)"),
    "database_file": re.compile(r"(?i)(?:^|[\s\"'`(])[^\s\"'`()]*\.(?:sqlite3?|db)(?![\w])"),
    "raw_text_asset": re.compile(r"(?i)(?:^|[\s\"'`(])[^\s\"'`()]*(?:raw_text|original_text|privacy_review_candidates)[^\s\"'`()]*"),
}


class BuildError(RuntimeError):
    """A deterministic, user-facing RC2 build failure."""


def utc_now() -> str:
    return datetime.now(timezone.utc).isoformat()


def read_json(relative_or_absolute: str | Path) -> dict[str, Any]:
    path = Path(relative_or_absolute)
    if not path.is_absolute():
        path = ROOT / path
    if not path.is_file():
        raise BuildError(f"required JSON missing: {path}")
    try:
        value = json.loads(path.read_text(encoding="utf-8-sig"))
    except (UnicodeError, json.JSONDecodeError) as exc:
        raise BuildError(f"invalid UTF-8 JSON: {path}: {exc}") from exc
    if not isinstance(value, dict):
        raise BuildError(f"JSON root must be an object: {path}")
    return value


def sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for block in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(block)
    return digest.hexdigest()


def resolve(relative: str | Path) -> Path:
    path = Path(relative)
    if not path.is_absolute():
        path = ROOT / path
    path = path.resolve()
    if not path.is_relative_to(ROOT.resolve()):
        raise BuildError(f"path escapes project root: {path}")
    return path


def relative_path(path: Path) -> str:
    return path.resolve().relative_to(ROOT.resolve()).as_posix()


def portable_relpath(path: Path, start: Path) -> str:
    return Path(os.path.relpath(path.resolve(), start.resolve())).as_posix()


def require_file(relative: str | Path) -> Path:
    path = resolve(relative)
    if not path.is_file():
        raise BuildError(f"required file missing: {relative_path(path)}")
    return path


def read_json_optional(relative_or_absolute: str | Path) -> dict[str, Any] | None:
    path = Path(relative_or_absolute)
    if not path.is_absolute():
        path = ROOT / path
    if not path.is_file():
        return None
    try:
        value = json.loads(path.read_text(encoding="utf-8-sig"))
    except (UnicodeError, json.JSONDecodeError, OSError):
        return None
    return value if isinstance(value, dict) else None


def detect_code_version() -> dict[str, str]:
    """Record the tracked git identity of the national-agent sources."""
    repo = ROOT / NATIONAL_AGENT_REL
    result = {"repository": NATIONAL_AGENT_REL, "status": "NOT_VERIFIED"}
    try:
        commit = subprocess.run(
            ["git", "-C", str(repo), "rev-parse", "--short", "HEAD"],
            capture_output=True, text=True, timeout=30, check=True,
        )
        branch = subprocess.run(
            ["git", "-C", str(repo), "symbolic-ref", "--short", "HEAD"],
            capture_output=True, text=True, timeout=30, check=True,
        )
        dirty = subprocess.run(
            ["git", "-C", str(repo), "status", "--porcelain", "-uno"],
            capture_output=True, text=True, timeout=120, check=True,
        )
        result["commit"] = commit.stdout.strip()
        result["branch"] = branch.stdout.strip()
        result["tracked_working_tree"] = "DIRTY" if dirty.stdout.strip() else "CLEAN"
        result["remote_push_performed"] = "NO"
        result["status"] = "VERIFIED"
    except Exception as exc:  # noqa: BLE001 - evidence absence is reported, never invented.
        result["detail"] = f"git_unavailable:{type(exc).__name__}"
    return result


def checks_rows(document: dict[str, Any] | None, *, limit: int = 40) -> list[list[Any]]:
    if not document:
        return [["证据文件缺失", "NOT_RUN", "见构建日志"]]
    rows: list[list[Any]] = []
    for item in document.get("checks", [])[:limit]:
        if not isinstance(item, dict):
            continue
        detail = str(item.get("detail") or item.get("note") or "")
        rows.append([
            str(item.get("id") or item.get("name") or "?"),
            str(item.get("status") or "?"),
            (detail[:160] + "...") if len(detail) > 160 else (detail or "-"),
        ])
    return rows or [["无 checks 数组", "NOT_RUN", "见原始证据文件"]]


def write_json(path: Path, value: Any) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    payload = json.dumps(value, ensure_ascii=False, indent=2) + "\n"
    descriptor, temporary_name = tempfile.mkstemp(prefix=f".{path.name}.", dir=path.parent)
    temporary = Path(temporary_name)
    try:
        with os.fdopen(descriptor, "w", encoding="utf-8") as handle:
            handle.write(payload)
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(temporary, path)
    finally:
        temporary.unlink(missing_ok=True)


def write_text(path: Path, value: str) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(value.rstrip() + "\n", encoding="utf-8")


def write_rc2_field_dictionary(source: Path, destination: Path) -> None:
    with source.open("r", encoding="utf-8-sig", newline="") as handle:
        reader = csv.DictReader(handle)
        fieldnames = list(reader.fieldnames or [])
        rows = list(reader)
    if "field" not in fieldnames:
        raise BuildError("RC1 field dictionary has no field column")
    existing = {row.get("field") for row in rows}
    for name, description in OVERLAY_FIELDS.items():
        if name in existing:
            continue
        row = {key: "" for key in fieldnames}
        metadata = {
            "field": name, "arrow_type": "string", "logical_type": "string",
            "tier": "L3_masked_analysis", "core_prd16": "no", "required_in_record": "yes",
            "description": description, "phase1_source": "RC2 privacy overlay",
            "mapping_rule": "RADS-V1-RC2-OVERLAY", "null_policy": "preserve_source_null",
            "status": "candidate", "quality_rule": "schema/hash/privacy_version_check",
            "owner": "待项目组指定", "updated_at": "2026-12-02",
            "change_log": "RC2 overlay field; supersedes base classification_input",
        }
        row.update({key: value for key, value in metadata.items() if key in fieldnames})
        rows.append(row)
    with destination.open("w", encoding="utf-8", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=fieldnames)
        writer.writeheader()
        writer.writerows(rows)


def evidence_time(document: dict[str, Any], *keys: str) -> str | None:
    for key in keys:
        value = document.get(key)
        if isinstance(value, str) and value:
            return value
    return None


def clean_regression(document: dict[str, Any]) -> bool:
    return (
        document.get("status") == "PASS" and document.get("returncode") == 0
        and document.get("xml_from_current_run") is True
        and all(document.get(key) == 0 for key in ("failed", "errors", "skipped"))
        and isinstance(document.get("tests"), int) and document.get("tests", 0) > 0
    )


def gate7_evidence_valid(document: dict[str, Any]) -> bool:
    requirements = document.get("requirements", [])
    return (
        document.get("status") == "PASS" and len(requirements) == 16
        and all(
            item.get("status") == "PASS" and isinstance(item.get("evidence"), list)
            and bool(item.get("evidence"))
            and all(test.get("executed") is True and test.get("passed") is True for test in item.get("evidence", []))
            for item in requirements
        )
    )


def preflight() -> dict[str, Any]:
    """Check hard gates without creating files or hashing national datasets."""
    missing: list[dict[str, str]] = []
    documents: dict[str, dict[str, Any]] = {}
    for name, relative in (
        ("d2_acceptance", D2_ACCEPTANCE_REL),
        ("gate6_acceptance", GATE6_ACCEPTANCE_REL),
        ("overlay_acceptance", OVERLAY_ACCEPTANCE_REL),
        ("final_regression", REGRESSION_EVIDENCE_REL),
        ("gate7_matrix", GATE7_EVIDENCE_REL),
        ("protected_assets_audit", PROTECTED_AUDIT_REL),
    ):
        path = ROOT / relative
        if not path.is_file():
            missing.append({"gate": name, "path": relative, "reason": "FILE_MISSING"})
            continue
        document = read_json(path)
        documents[name] = document
        if document.get("status") != "PASS":
            missing.append({"gate": name, "path": relative, "reason": f"STATUS_{document.get('status', 'MISSING')}"})

    if "final_regression" in documents and not clean_regression(documents["final_regression"]):
        missing.append({"gate": "final_regression", "path": REGRESSION_EVIDENCE_REL, "reason": "REGRESSION_NOT_CLEAN"})

    if "gate7_matrix" in documents and not gate7_evidence_valid(documents["gate7_matrix"]):
        missing.append({"gate": "gate7_matrix", "path": GATE7_EVIDENCE_REL, "reason": "ITEM_EVIDENCE_NOT_COMPLETE"})

    if "protected_assets_audit" in documents:
        protected = documents["protected_assets_audit"]
        if not protected.get("checks") or not all(value is True for value in protected.get("checks", {}).values()):
            missing.append({"gate": "protected_assets_audit", "path": PROTECTED_AUDIT_REL, "reason": "PROTECTED_CHECKS_NOT_ALL_TRUE"})

    overlay_path = ROOT / OVERLAY_MANIFEST_REL
    if not overlay_path.is_file():
        missing.append({"gate": "overlay_manifest", "path": OVERLAY_MANIFEST_REL, "reason": "FILE_MISSING"})
    else:
        overlay = read_json(overlay_path)
        if not extract_manifest_paths(overlay):
            missing.append({"gate": "overlay_manifest", "path": OVERLAY_MANIFEST_REL, "reason": "NO_DATASET_FILES"})

    if "d2_acceptance" in documents:
        d2 = documents["d2_acceptance"]
        artifact_names = {Path(item.get("path", "")).name for item in d2.get("artifacts", []) if isinstance(item, dict)}
        absent = [name for name in D2_REQUIRED if name not in artifact_names]
        if absent:
            missing.append({"gate": "d2_acceptance", "path": D2_ACCEPTANCE_REL, "reason": "MISSING_DELIVERABLES:" + ",".join(absent)})
        else:
            missing.extend(verify_acceptance_artifacts(d2, "d2_acceptance"))

    if "gate6_acceptance" in documents:
        missing.extend(verify_acceptance_artifacts(documents["gate6_acceptance"], "gate6_acceptance"))

    if "overlay_acceptance" in documents:
        overlay_acceptance = documents["overlay_acceptance"]
        missing.extend(verify_acceptance_artifacts(overlay_acceptance, "overlay_acceptance"))
        if overlay_path.is_file():
            overlay = read_json(overlay_path)
            accepted_paths = {
                str(record.get("path")) for record in overlay_acceptance.get("files", []) if isinstance(record, dict)
            }
            declared_paths = {
                (overlay_path.parent / relative).resolve().relative_to(ROOT.resolve()).as_posix()
                for relative in extract_manifest_paths(overlay)
            }
            required_paths = declared_paths | {OVERLAY_MANIFEST_REL}
            if not required_paths <= accepted_paths:
                missing.append({"gate": "overlay_acceptance", "path": OVERLAY_ACCEPTANCE_REL,
                                "reason": "MISSING_MANIFEST_OR_DATASET_HASH_BINDING"})

    for relative in (BASE_MANIFEST_REL, BASELINE_REL, STATE_HASH_REL, RADS_STANDARD_REL, FIELD_DICTIONARY_REL):
        if not (ROOT / relative).is_file():
            missing.append({"gate": "required_reference", "path": relative, "reason": "FILE_MISSING"})

    for relative in (f"{ROOT / RC2_DIR_REL}", f"{ROOT / HANDOFF_REL}"):
        if Path(relative).exists():
            missing.append({"gate": "immutable_output", "path": relative_path(Path(relative)), "reason": "OUTPUT_ALREADY_EXISTS"})

    return {
        "checked_at_utc": utc_now(),
        "ready": not missing,
        "missing": missing,
        "gate6_artifact": GATE6_ACCEPTANCE_REL,
        "overlay_manifest": OVERLAY_MANIFEST_REL,
        "overlay_acceptance": OVERLAY_ACCEPTANCE_REL,
        "note": "No output is created when a hard prerequisite is missing.",
    }


def extract_manifest_paths(manifest: dict[str, Any]) -> list[str]:
    """Return dataset file paths from supported existing manifest layouts."""
    paths: list[str] = []

    def add(value: Any) -> None:
        if isinstance(value, str) and value:
            paths.append(value)
        elif isinstance(value, list):
            for item in value:
                add(item)
        elif isinstance(value, dict):
            if isinstance(value.get("path"), str):
                add(value["path"])
            elif isinstance(value.get("paths"), list):
                add(value["paths"])

    datasets = manifest.get("datasets")
    if isinstance(datasets, dict):
        for dataset in datasets.values():
            if isinstance(dataset, dict):
                add(dataset.get("paths", dataset.get("files")))
    elif isinstance(datasets, list):
        for dataset in datasets:
            if isinstance(dataset, dict):
                add(dataset.get("paths", dataset.get("files")))
    add(manifest.get("files"))
    add(manifest.get("outputs"))

    normalized: list[str] = []
    seen: set[str] = set()
    for item in paths:
        portable = item.replace("\\", "/")
        path = Path(portable)
        if path.is_absolute() or ".." in path.parts:
            raise BuildError(f"dataset manifest contains unsafe path: {item}")
        if portable not in seen:
            seen.add(portable)
            normalized.append(portable)
    return normalized


def manifest_file_records(manifest: dict[str, Any]) -> dict[str, dict[str, Any]]:
    records: dict[str, dict[str, Any]] = {}

    def collect(value: Any) -> None:
        if isinstance(value, dict):
            if isinstance(value.get("path"), str):
                records[value["path"].replace("\\", "/")] = value
            for nested in value.values():
                collect(nested)
        elif isinstance(value, list):
            for nested in value:
                collect(nested)

    collect(manifest.get("files", []))
    collect(manifest.get("datasets", {}))
    return records


def authenticate_dataset_hashes(manifest_path: Path, hashes: dict[str, str]) -> None:
    manifest = read_json(manifest_path)
    records = manifest_file_records(manifest)
    if set(records) != set(hashes):
        raise BuildError(f"dataset hash/file set mismatch: {relative_path(manifest_path)}")
    for relative, actual in hashes.items():
        record = records[relative]
        expected = record.get("sha256")
        if not isinstance(expected, str) or expected.lower() != actual.lower():
            raise BuildError(f"dataset hash not authenticated by manifest: {relative}")
        if "bytes" in record and int(record["bytes"]) != (manifest_path.parent / relative).stat().st_size:
            raise BuildError(f"dataset byte count not authenticated by manifest: {relative}")


def dataset_file_hashes(manifest_path: Path) -> dict[str, str]:
    manifest = read_json(manifest_path)
    hashes: dict[str, str] = {}
    for relative in extract_manifest_paths(manifest):
        data_path = (manifest_path.parent / relative).resolve()
        if not data_path.is_relative_to(ROOT.resolve()):
            raise BuildError(f"dataset file escapes project root: {relative}")
        if not data_path.is_file():
            raise BuildError(f"dataset file missing: {relative_path(data_path)}")
        hashes[relative] = sha256(data_path)
    if not hashes:
        raise BuildError(f"dataset manifest has no files: {relative_path(manifest_path)}")
    return hashes


def verify_acceptance_artifacts(document: dict[str, Any], label: str) -> list[dict[str, str]]:
    missing: list[dict[str, str]] = []
    records = document.get("artifacts") or document.get("files") or document.get("outputs") or []
    if not isinstance(records, list) or not records:
        return [{"gate": label, "path": "ARTIFACT_LIST", "reason": "EMPTY_OR_INVALID"}]
    for record in records:
        if not isinstance(record, dict) or not record.get("path"):
            missing.append({"gate": label, "path": "INVALID_ARTIFACT_RECORD", "reason": "INVALID_RECORD"})
            continue
        relative = str(record["path"])
        path = (ROOT / relative).resolve()
        if not path.is_relative_to(ROOT.resolve()) or not path.is_file():
            missing.append({"gate": label, "path": relative, "reason": "FILE_MISSING_OR_UNSAFE"})
        elif record.get("sha256") != sha256(path) or ("bytes" in record and record["bytes"] != path.stat().st_size):
            missing.append({"gate": label, "path": relative, "reason": "ARTIFACT_HASH_OR_BYTES_CHANGED"})
    return missing


def protected_guard() -> dict[str, str]:
    guard: dict[str, str] = {}
    for relative in (BASE_MANIFEST_REL, CANDIDATE002_MANIFEST_REL):
        path = require_file(relative)
        guard[relative] = sha256(path)
    current = require_file(CURRENT_REL)
    guard[CURRENT_REL] = current.read_text(encoding="utf-8-sig").strip()
    return guard


def assert_guard(guard: dict[str, str]) -> None:
    for relative, expected in guard.items():
        path = ROOT / relative
        actual = sha256(path) if relative != CURRENT_REL else path.read_text(encoding="utf-8-sig").strip()
        if actual != expected:
            raise BuildError(f"protected historical asset changed during build: {relative}")


def scan_shared_file(path: Path) -> list[dict[str, str]]:
    findings: list[dict[str, str]] = []
    try:
        text = path.read_text(encoding="utf-8-sig")
    except UnicodeDecodeError as exc:
        return [{"file": relative_path(path), "rule": "utf8", "detail": str(exc)}]
    for rule, pattern in PII_PATTERNS.items():
        for match in pattern.finditer(text):
            findings.append({"file": relative_path(path), "rule": rule, "detail": "redacted-match"})
    for rule, pattern in SENSITIVE_PATH_PATTERNS.items():
        for match in pattern.finditer(text):
            findings.append({"file": relative_path(path), "rule": rule, "detail": "redacted-match"})
    return findings


def scan_shared_tree(directory: Path) -> dict[str, Any]:
    files = sorted(path for path in directory.rglob("*") if path.is_file())
    findings: list[dict[str, str]] = []
    for path in files:
        findings.extend(scan_shared_file(path))
    return {
        "checked_at_utc": utc_now(),
        "files_scanned": len(files),
        "status": "PASS" if not findings else "FAIL",
        "findings": findings,
        "policy": "Reject suspected mobile or landline phone, email, CN ID card, bank account, labeled resident name/address, URL, resident-data absolute path, database file, or raw-text asset.",
    }


def asset(asset_id: str, kind: str, path: Path, manifest_dir: Path, **extra: Any) -> dict[str, Any]:
    if not path.is_file():
        raise BuildError(f"asset missing: {asset_id}: {path}")
    return {
        "id": asset_id,
        "kind": kind,
        "path": portable_relpath(path, manifest_dir),
        "sha256": sha256(path),
        "bytes": path.stat().st_size,
        **extra,
    }


def acceptance_report(
    *,
    d2: dict[str, Any],
    gate6: dict[str, Any],
    overlay_acceptance: dict[str, Any],
    baseline: dict[str, Any],
    state_hash: dict[str, Any],
    recovery: dict[str, Any],
    row_reconciliation: dict[str, Any],
    admin: dict[str, Any],
    scan: dict[str, Any],
    regression: dict[str, Any],
    protected_audit: dict[str, Any],
    content_binding: dict[str, Any],
) -> dict[str, Any]:
    checks: list[dict[str, Any]] = []

    def add(check_id: str, requirement: str, status: str, evidence: list[dict[str, Any]], detail: str) -> None:
        checks.append({"id": check_id, "requirement": requirement, "status": status, "evidence": evidence, "detail": detail})

    add("8.1.01", "原始文件未改变", "PASS" if protected_audit.get("status") == "PASS" and protected_audit.get("checks", {}).get("all_registry_raw_files_unchanged") is True else "FAIL", [
        {"path": PROTECTED_AUDIT_REL, "observed_at": evidence_time(protected_audit, "generated_at_utc"), "status": protected_audit.get("status")},
        {"path": BASELINE_REL, "observed_at": evidence_time(baseline, "generated_at"), "status": baseline.get("status")},
    ], "Final protected-asset audit rehashes every registered raw file before RC2 assembly.")
    phase2_unchanged = protected_audit.get("status") == "PASS" and bool(protected_audit.get("checks")) and all(
        value is True for value in protected_audit.get("checks", {}).values()
    )
    add("8.1.02", "Phase 1及Phase 2数据未改变", "PASS" if phase2_unchanged else "FAIL", [
        {"path": PROTECTED_AUDIT_REL, "observed_at": evidence_time(protected_audit, "generated_at_utc"), "status": protected_audit.get("status")},
        {"path": BASELINE_REL, "observed_at": evidence_time(baseline, "generated_at"), "status": baseline.get("status")},
        {"path": STATE_HASH_REL, "observed_at": evidence_time(state_hash, "checked_at_utc"), "sha256": state_hash.get("sha256")},
    ], "Final audit verifies candidate-001, the Phase2 state hash, and CURRENT; Gate0 evidence covers 3347 Phase1 outputs.")
    add("8.1.03", "Phase 2.5有效代码未丢失", "PASS" if recovery.get("status") == "PASS" else "FAIL", [
        {"path": RECOVERY_REL, "observed_at": evidence_time(recovery, "created_at"), "status": recovery.get("status"), "recovery_commit": recovery.get("recovery_commit")},
    ], "Recovery checkpoint preserves the Phase2.5 partial-ready handoff. No historical code is deleted or rewritten by this builder.")
    add("8.1.04", "D2全国分析真实完成", "PASS" if d2.get("status") == "PASS" else "FAIL", [
        {"path": D2_ACCEPTANCE_REL, "observed_at": evidence_time(d2, "generated_at_utc"), "status": d2.get("status")},
    ], "Hard build gate requires D2 acceptance PASS; candidates remain analytical and are not automatically merged.")
    d2_artifacts = {Path(item.get("path", "")).name for item in d2.get("artifacts", []) if isinstance(item, dict)}
    add("8.1.05", "七个缺失交付物完整", "PASS" if set(D2_REQUIRED) <= d2_artifacts else "FAIL", [
        {"path": D2_ACCEPTANCE_REL, "observed_at": evidence_time(d2, "generated_at_utc"), "artifacts": sorted(set(D2_REQUIRED) & d2_artifacts)},
    ], "All seven Gate 2 deliverables must be bound by the accepted D2 artifact list.")
    add("8.1.06", "全量新版脱敏overlay实际生成", "PASS" if overlay_acceptance.get("status") == "PASS" else "FAIL", [
        {"path": OVERLAY_MANIFEST_REL, "status": "REFERENCED"},
        {"path": OVERLAY_ACCEPTANCE_REL, "observed_at": evidence_time(overlay_acceptance, "generated_at_utc", "accepted_at_utc"), "status": overlay_acceptance.get("status")},
    ], "Hard build gate requires a real national overlay manifest and PASS acceptance; this builder never synthesizes overlay rows.")
    add("8.1.07", "跨表统计行数差异已解释", "PASS" if row_reconciliation.get("all_machine_counts_agree") is True else "FAIL", [
        {"path": ROW_RECONCILIATION_REL, "observed_at": evidence_time(row_reconciliation, "generated_at_utc"), "status": row_reconciliation.get("status")},
    ], f"Machine-supported total={row_reconciliation.get('authoritative_rows')}; unsupported narrative difference={row_reconciliation.get('difference_rows')}. {row_reconciliation.get('conclusion')}")
    reconciliation = d2.get("checks", {}).get("dataset_reconciliation_zero_mismatch")
    add("8.1.08", "当前留言身份可追溯", "PASS" if reconciliation is True else "FAIL", [
        {"path": D2_ACCEPTANCE_REL, "observed_at": evidence_time(d2, "generated_at_utc"), "check": "dataset_reconciliation_zero_mismatch"},
        {"path": BASE_MANIFEST_REL, "snapshot_id": BASE_SNAPSHOT_ID},
    ], "Base current_message_index remains the identity authority; D2 acceptance must report zero current/index and history/standard mismatches.")
    add("8.1.09", "行政区划关联可解释", "REVIEW_REQUIRED" if admin.get("status") == "PASS" and admin.get("human_resolution_performed") is not True else "FAIL", [
        {"path": ADMIN_VALIDATION_REL, "observed_at": evidence_time(admin, "generated_at_utc"), "status": admin.get("status"), "human_resolution_performed": admin.get("human_resolution_performed")},
    ], f"Internal keys={admin.get('counts', {}).get('internal_city_keys')}; candidate code keys={admin.get('counts', {}).get('candidate_official_code_keys')}; unresolved={admin.get('counts', {}).get('unresolved_keys')}. Official-code candidates are not human-approved source attribution.")
    add("8.1.10", "候选统计视图数量对账", "REVIEW_REQUIRED" if gate6.get("status") == "PASS" else "FAIL", [
        {"path": GATE6_ACCEPTANCE_REL, "observed_at": evidence_time(gate6, "generated_at_utc"), "status": gate6.get("status"), "scope": gate6.get("scope")},
    ], f"Gate6 national arithmetic checks pass for {gate6.get('scope', {}).get('city_quarters', 'unknown')} city-quarter rows across {len(gate6.get('scope', {}).get('cities', {}))} candidate official codes and {len(gate6.get('scope', {}).get('quarters', []))} explicit quarters. Business review remains required.")
    add("8.1.11", "所有报告数据质量指标具有明确分母", "PASS" if gate6.get("checks", {}).get("metric_dictionary_covers_all_count_fields") is True else "FAIL", [
        {"path": METRIC_DICTIONARY_REL, "observed_at": evidence_time(gate6, "generated_at_utc")},
        {"path": GATE6_ACCEPTANCE_REL, "observed_at": evidence_time(gate6, "generated_at_utc"), "status": gate6.get("status")},
    ], "Metric dictionary defines numerator, denominator, exclusions, source columns, candidate status, and caveats; pilot validation checks coverage of all count fields.")
    add("8.1.12", "脱敏规则及版本一致", "PASS" if overlay_acceptance.get("status") == "PASS" else "FAIL", [
        {"path": OVERLAY_ACCEPTANCE_REL, "observed_at": evidence_time(overlay_acceptance, "generated_at_utc", "accepted_at_utc"), "status": overlay_acceptance.get("status")},
    ], "Overlay acceptance must bind privacy_version, cleaning_version, input hashes, row reconciliation, and sensitive-information scan. No version is invented by the builder.")
    add("8.1.13", "无真实个人信息进入可共享交接包", "PASS" if scan.get("status") == "PASS" else "FAIL", [
        {"path": HANDOFF_REL, "observed_at": scan.get("checked_at_utc"), "files_scanned": scan.get("files_scanned"), "findings": len(scan.get("findings", [])), "policy": scan.get("policy", "")},
    ], "Every generated shared text file is scanned for suspected mobile/landline phone, email, CN ID, bank account, labeled resident name/address, URL, resident-data path, database file, and raw-text asset. No real text or raw database is copied.")
    gate7 = read_json(GATE7_EVIDENCE_REL)
    regression_ok = clean_regression(regression) and gate7_evidence_valid(gate7)
    excluded = regression.get("excluded")
    if regression_ok and regression.get("tests", 0) >= 492 and excluded == []:
        regression_acceptance = "PASS"
    elif regression.get("status") in {None, "NOT_RUN"} or (regression_ok and excluded != []):
        regression_acceptance = "NOT_RUN"
    else:
        regression_acceptance = "FAIL"
    add("8.1.14", "新增代码及原有492项测试完成必要全量回归", regression_acceptance, [
        {"path": REGRESSION_EVIDENCE_REL, "observed_at": evidence_time(regression, "generated_at_utc"), "status": regression.get("status"), "tests": regression.get("tests"), "failed": regression.get("failed"), "excluded": excluded},
        {"path": GATE7_EVIDENCE_REL, "observed_at": evidence_time(gate7, "generated_at_utc"), "status": gate7.get("status"), "requirements": len(gate7.get("requirements", []))},
    ], "PASS requires at least 492 executed tests, zero failures/errors/skips, and an explicitly empty exclusion list. Excluded tests remain NOT_RUN even when the collectable suite passes; the builder never executes tests or substitutes historical logs.")
    current_path = ROOT / CURRENT_REL
    independent_baseline_path = ROOT / "_phase25_overnight/FINAL_BASELINE_PROTECTION.json"
    try:
        current_pointer = current_path.read_text(encoding="utf-8").strip()
    except OSError:
        current_pointer = None
    try:
        baseline_current_pointer = json.loads(independent_baseline_path.read_text(encoding="utf-8")).get("current_pointer")
    except (OSError, json.JSONDecodeError):
        baseline_current_pointer = None
    current_unchanged = (
        current_pointer is not None
        and current_pointer == baseline_current_pointer
        and protected_audit.get("checks", {}).get("current_pointer_not_switched") is True
    )
    unpublished = PUBLICATION_STATUS == "NOT_PUBLISHED" and current_unchanged
    add("8.1.15", "未经审批的数据没有被正式发布", "PASS" if unpublished else "FAIL", [
        {"path": f"{RC2_DIR_REL}/manifest.json", "publication_status": PUBLICATION_STATUS},
        {"path": CURRENT_REL, "observed_current_pointer": current_pointer},
        {"path": "_phase25_overnight/FINAL_BASELINE_PROTECTION.json", "baseline_current_pointer": baseline_current_pointer},
        {"path": PROTECTED_AUDIT_REL, "check": "current_pointer_not_switched", "status": protected_audit.get("checks", {}).get("current_pointer_not_switched")},
    ], "RC2 is NOT_PUBLISHED; the builder rereads CURRENT, compares it with the independent Phase2.5 baseline, and requires the final protected-asset audit to confirm it was not switched. No push, production publication, or business approval is performed.")

    counts: dict[str, int] = {}
    for item in checks:
        counts[item["status"]] = counts.get(item["status"], 0) + 1
    technical_status = "FAIL" if counts.get("FAIL") else "NOT_RUN" if counts.get("NOT_RUN") else "PASS"
    overall = "FAIL" if counts.get("FAIL") else "NOT_RUN" if counts.get("NOT_RUN") else "REVIEW_REQUIRED" if counts.get("REVIEW_REQUIRED") else technical_status
    return {
        "schema_version": "1.0",
        "snapshot_id": SNAPSHOT_ID,
        "generated_at_utc": utc_now(),
        "acceptance_status": overall,
        "technical_acceptance_status": technical_status,
        "business_approval_status": "REVIEW_REQUIRED" if counts.get("REVIEW_REQUIRED") else "PENDING_APPROVAL",
        "publication_status": PUBLICATION_STATUS,
        "content_binding": content_binding,
        "checks": checks,
        "status_counts": counts,
        "evidence_time_policy": "Timestamps are copied from existing evidence. Missing timestamps remain null; file mtime is not substituted for acceptance time.",
        "limitations": [
            "Acceptance reuses existing baseline/state/D2/Gate6/overlay evidence and does not rerun national scans.",
            "A PASS item is evidence-backed, not a claim that this builder independently reran the original national task.",
            "REVIEW_REQUIRED and NOT_RUN prevent technical-ready or production publication claims.",
            "technical_acceptance_status excludes business REVIEW_REQUIRED items but still fails on FAIL or NOT_RUN; it does not grant business approval.",
        ],
    }


def md_table(headers: list[str], rows: Iterable[list[Any]]) -> str:
    lines = ["| " + " | ".join(headers) + " |", "|" + "|".join(["---"] * len(headers)) + "|"]
    for row in rows:
        lines.append("| " + " | ".join(str(value).replace("|", "\\|") for value in row) + " |")
    return "\n".join(lines)


def build_handoff_documents(
    handoff: Path,
    *,
    d2: dict[str, Any],
    gate6: dict[str, Any],
    overlay_acceptance: dict[str, Any],
    baseline: dict[str, Any],
    state_hash: dict[str, Any],
    row_reconciliation: dict[str, Any],
    admin: dict[str, Any],
    report: dict[str, Any],
) -> None:
    handoff.mkdir(parents=True, exist_ok=True)
    generated = utc_now()
    base_counts = read_json(BASE_MANIFEST_REL).get("counts", {})
    admin_counts = admin.get("counts", {})

    write_text(handoff / "01_DATA_STANDARD.md", f"""# 01 数据标准

状态：候选标准，`pending_approval`。本文件提炼自现有 `{RADS_STANDARD_REL}`，不虚构新版正式分类或审批。

## 层级与权限

- L1 原始层：只读封存，按来源授权访问，不进入共享交接包。
- L2 标准观察层：保留清洗后原文、日期、来源、版本、质量与分类状态，仅内部受控。
- L3 脱敏分析层：分类/RAG 使用 masked 字段；脱敏不等于完全匿名化。
- L4 聚合发布层：只发布聚合及经独立审批的脱敏案例。

## RC2 组合契约

- 基础快照：`{BASE_SNAPSHOT_ID}`，4 个数据集、{base_counts.get('files')} 个文件、{base_counts.get('total_rows')} 行。
- 新版分类输入：以独立 overlay 覆盖基础旧版 `classification_input`；原文哈希与模型输入哈希必须区分。
- 去重：D0/D1 保持基础身份权威；D2-A/B/C/U 与 S0-S3 仅为分析候选，不自动归并。
- 分类：正式主题分类未运行；`topic_l1/topic_l2` 不为空即视为新增结果，必须另有模型、taxonomy、时间和审批证据。
- 发布：RC2 固定 `NOT_PUBLISHED`，所有待审批规则保持 candidate/pending。

## 版本与身份映射

- 基础身份权威：`{BASE_SNAPSHOT_ID}` 的 `current_message_index.message_id`；D2 候选不得改写该主键。
- 来源内容身份：`content_hash == source_content_hash`，用于判断来源内容是否变化。
- 模型输入身份：`classification_input_hash` 由 masked 标题/正文/回复、city_code、post_date、ctype_raw、schema_version、cleaning_version、privacy_version 重算。
- 缓存失效：source_content_hash、classification_input_hash、privacy_version、schema_version、cleaning_version 任一变化均拒绝旧分类缓存。
- 版本优先级：基础快照提供标准观察、当前身份和历史版本；RC2 overlay 仅覆盖 classification_input，不覆盖原文或身份表。

## 真实性限制

最新 PRD 核对状态沿用既有证据；辅助 PDF 的标签数量冲突和正式 taxonomy 审批不得由本包关闭。所有数量必须来自确定性统计，不由大模型估计。
""")

    dictionary = require_file(FIELD_DICTIONARY_REL)
    write_rc2_field_dictionary(dictionary, handoff / "02_FIELD_DICTIONARY.csv")

    write_text(handoff / "03_DATA_PIPELINE.md", f"""# 03 数据处理流程

本流程继承 `{PIPELINE_CONTRACT_REL}` 与 `{INCREMENTAL_CONTRACT_REL}`。

1. 来源登记：绑定 source_file_id、文件 SHA256、原始行定位与快照；原始文件只读。
2. 批次校验：检查 schema、编码、count、文件哈希与 synthetic 标记；失败批次不得进入标准化。
3. 标准化：NFKC、HTML 转文本、控制字符清理、日期精度/状态保留；不补造缺失值。
4. 身份与版本：按可信平台命名空间/稳定链接建立当前身份；保留历史观察和冲突，不按文本相似自动合并。
5. 质量与地域：质量标记独立保存；内部城市键、来源行政单位、官方区划、报告统计城市分列。
6. 脱敏 overlay：按当前身份索引生成 masked 分类输入，记录 privacy/cleaning/input/source hashes；旧缓存必须失效。
7. 候选统计：按明确 view、分子、分母、排除项和 coverage 生成；候选公开案例不等于已批准公开。
8. 组装 RC2：基础 manifest 逐文件哈希 + overlay manifest 逐文件哈希 + 受控引用资产；不复制全国原文。
9. 验证与发布边界：reader 浅验证资产、`--deep` 验证 dataset_manifest 文件；RC2 不切换 CURRENT、不自动发布。

任何全国任务失败或证据缺失时保留 checkpoint，状态降级为 PARTIAL_READY/BLOCKED，不得生成伪完成候选。
""")

    write_text(handoff / "04_DEDUPE_METHOD.md", f"""# 04 去重口径及影响

来源：`{D2_ACCEPTANCE_REL}` 及其绑定的七个 Gate 2 交付物。

- D0：同一观察重复导入；保留观察证据。
- D1：可信平台编号命名空间或经验证稳定链接；基础当前身份权威。
- D2-A：明确来源关系且强身份匹配；仍为候选，未审批不得正式归并。
- D2-B：同来源且关键字段精确匹配但缺强身份编号；仍为候选。
- D2-C：部分字段相同或文本高度相似；只供复核。
- D2-U：证据不足；不得自动合并。

不同居民使用相同文本不得自动归并。LLM/Embedding 相似度不得作为删除依据。S0/S1/S2/S3 是独立敏感性视图，不能用候选涉及行数直接减当前留言数；必须按实际身份等价关系、冲突约束和归并结果重算。

D2 验收观测时间：`{evidence_time(d2, 'generated_at_utc') or '未提供'}`；验收状态：`{d2.get('status')}`。组计数与情景计数以验收 JSON 为准，本包不重述未机器验证的口头数量。
""")

    write_text(handoff / "05_QUALITY_SUMMARY.md", f"""# 05 数据质量摘要

- 四数据集机器支持总行数：`{row_reconciliation.get('authoritative_rows')}`。
- 历史叙述差异：`{row_reconciliation.get('difference_rows')}` 行；结论：`{row_reconciliation.get('conclusion')}`。
- 当前身份主分母：`{base_counts.get('total_rows')}` 是四数据集累计行数，不能当作当前留言量；当前留言分母读取基础 `current_message_index`。
- 质量字段缺失率必须以对应数据集实际行数为分母；schema 不存在的字段记 NOT_APPLICABLE，不按 0 缺失。
- 异常文本、未来日期、回复早于来件、地域未确认和版本冲突保留原始记录与原因，不不可逆删除。
- `collected_at` 未知保持 null；入库时间不冒充采集时间。
- 2026-Q3 的 205 条历史分类缺口与 Phase2 清洗损失分开对账。
- 回复缺失不等于未回复；公开回复不等于办结；来源城市不等于居民居住地。
- 新版全国脱敏 overlay 验收：`{overlay_acceptance.get('status')}`；写入 `{overlay_acceptance.get('new_rows')}` 行，标题/正文脱敏文本变化 `{overlay_acceptance.get('title_content_masked_text_changed')}` 行，独立持久化PII信号 `{overlay_acceptance.get('independent_persisted_pii_records')}` 条。
- 隐私规则通过不等于完全匿名化；复杂姓名、私人精确地址及跨字段组合信息仍需受控复核，人工候选不进入本共享包。

详细字段级证据：`{QUALITY_SUMMARY_REL}`、`{CURRENT_QUALITY_REL}`、`{ROW_RECONCILIATION_REL}`、`{OVERLAY_ACCEPTANCE_REL}`。证据时间：`{evidence_time(row_reconciliation, 'generated_at_utc') or '未提供'}`。
""")

    write_text(handoff / "06_GEOGRAPHY_STANDARD.md", f"""# 06 地域统计规范

必须分列：内部来源城市键、实际来源行政单位、官方行政区划单位、报告统计城市单位。关系为 `internal_city_id -> official_admin_code -> reporting_city_id`，地图 feature 映射另存。

- 内部城市键数：{admin_counts.get('internal_city_keys')}。
- 候选官方代码键数：{admin_counts.get('candidate_official_code_keys')}。
- 不同官方代码数：{admin_counts.get('distinct_official_codes')}。
- 未解决内部键：{admin_counts.get('unresolved_keys')}。
- 人工解决：{admin.get('human_resolution_performed')}。

同一官方代码可对应多个内部键，但不能为减少键数合并来源身份。同一留言不得因多种地域关联重复计数。未知/未分配地域单列，不为追求 100% 匹配填造代码。官方代码唯一不等于来源归属已确认；2024 区划存档不证明 2025/2026 无历史变更。

来源：`{ADMIN_VALIDATION_REL}`；观测时间：`{evidence_time(admin, 'generated_at_utc') or '未提供'}`。本包不把候选地图连接键写成已回填生产地图。
""")

    write_text(handoff / "07_DENOMINATOR_STANDARD.md", f"""# 07 统计分母规范

每个指标必须同时给出 numerator、denominator、exclusions、aggregation_scope、coverage_status 和规则版本。

## 候选统计准入视图

- `current_messages`：仅取 current_message_index 的当前身份行；历史版本不重复进入分母。
- `valid_text_messages`：current_messages 中标题或正文脱敏后非空、无阻断编码错误的记录；回复不替代来件正文。
- `valid_dated_messages`：valid_text_messages 中留言日期可解析且精度状态明确的记录；未知日期单列，不补造。
- `valid_city_quarter_messages`：valid_dated_messages 中报告城市与季度均可确定且通过候选地域映射的记录；未映射记录单列。
- `classification_ready_messages`：满足当前 overlay 双哈希、隐私版本和输入 schema 校验的记录；未分类不等于负类。
- 任一视图均须记录排除数量和原因；view 名称、分子、分母与规则版本不得在报告中临时改变。

## 分母边界

- 原始观察数：standard_observations 行数；不等于当前留言或居民人数。
- 当前留言身份数：current_message_index 当前行数；是候选描述统计主分母，不是人口分母。
- 有效文本/时间/来源城市/官方地图/城市季度/回复时长/分类输入覆盖率：以对应 city-quarter 的 current_identities 为分母，原始观察指标除外。
- 主题占比：分母必须是已完成分类且满足同一有效视图的记录，不能把未分类当零。
- 公开案例率：eligible 是候选标志，不等于审批数；公开报告只能使用审批后案例。
- 重复投诉率：必须绑定去重情景和身份等价关系，不把文本重复当独立居民支持人数。
- 未覆盖时期：不得视为零诉求； quarter 比较需 coverage 与可比性状态。

字段级定义以 `{METRIC_DICTIONARY_REL}` 为准；Gate6 试点验收时间：`{evidence_time(gate6, 'generated_at_utc') or '未提供'}`。样本量与可比性阈值仍待研究团队批准。
""")

    write_text(handoff / "08_CLASSIFICATION_IO.md", f"""# 08 分类输入输出规范

来源：`{CLASSIFICATION_CONTRACT_REL}` 与新版 overlay 验收。

## 输入

使用 overlay 的 `message_id/content_hash/title_masked/content_masked/city_code/post_date/ctype_raw/schema_version/cleaning_version/privacy_version/classification_input_hash/source_content_hash/privacy_status/classification_status`。不得回退原文，不得把 source_content_hash 当模型输入哈希。

## 输出

Canonical 字段：`message_id/content_hash/topic_l1_id/topic_l2_id/classification_status/confidence/model_version/taxonomy_version/classified_at`。状态限 classified/unclassified/needs_review/weak_labeled/approved_gold；confidence 为 [0,1] 有限数。

## 回写拒绝条件

message_id 不存在、content_hash 过期、旧 version_no 冲突、重复、未来时间、默认超过 90 天过期、分数越界、状态非法、taxonomy/model 不兼容。拒绝证据不含原文。

本包不创建正式 taxonomy、Gold 集或分类结果。合成演示仅验证接口形状。
""")

    write_text(handoff / "09_INCREMENTAL_UPDATE.md", f"""# 09 增量更新规范

1. 新批次使用独立 staging；校验 `batch_id + file_sha256` 幂等性，同编号不同内容必须拒绝。
2. 标准化后执行身份匹配；新增回复、正文修订、日期修正、地域映射更新分别记录，不无条件覆盖历史。
3. 无法确定最新版本时保留旧当前版本并生成 candidate conflict。
4. 隐私版本升级必须重建分类输入并使旧分类缓存失效；过期分类结果拒绝回写。
5. 已完成分片 checkpoint 幂等恢复；失败不破坏上一有效快照。
6. 发布与回滚在 writer lock 内原子切换；RC2 构建器不执行 publish/rollback，也不修改 CURRENT。
7. 历史重放、合成变更和实际在线新增必须分别标记；本轮无在线新增时 real_incremental=0。

既有 100k 增量结果 reused 前必须注明其数据性质；不得冒充最新采集。来源：`{INCREMENTAL_CONTRACT_REL}`。
""")

    write_text(handoff / "10_EVIDENCE_PROTOCOL.md", f"""# 10 报告证据协议

每个重要报告指标必须可追溯：snapshot_id、statistics_version、cleaning_version、dedupe_version、geography_version、taxonomy_version、model_version、aggregation_scope、numerator、denominator、query_id、coverage_status。

- 数量、比例、排名和变化由确定性统计程序计算，不由大模型估计。
- 指标证据绑定输入文件 SHA256、生成时间、代码版本和查询/视图定义。
- 典型案例绑定稳定 message_id、当前版本、脱敏审核状态；候选案例不等于批准公开。
- 原始文本与脱敏对照样本仅存受控目录，不进入共享包。
- 时间字段区分来件、回复、采集、入库、实际观察和确认覆盖截止；未知采集时间保持 null。
- 所有 PASS/FAIL/NOT_RUN/REVIEW_REQUIRED 必须保留证据时间；不得用文件 mtime 冒充验收时间。

基础保护证据：`{BASELINE_REL}`（{evidence_time(baseline, 'generated_at') or '未提供'}）；state 哈希证据：`{STATE_HASH_REL}`（{evidence_time(state_hash, 'checked_at_utc') or '未提供'}）。
""")

    pilot_rows = gate6.get("scope", {}).get("rows")
    pilot_cities = gate6.get("scope", {}).get("cities", {})
    write_text(handoff / "11_READINESS_SUMMARY.md", f"""# 11 报告数据就绪矩阵摘要

Gate6 试点验收：`{gate6.get('status')}`；观测时间：`{evidence_time(gate6, 'generated_at_utc') or '未提供'}`；范围：{pilot_rows} 个 city-quarter 行，城市 {', '.join(pilot_cities.values()) or '见证据'}。

状态必须区分 READY_FOR_DESCRIPTIVE_ANALYSIS、READY_FOR_CLASSIFICATION、PARTIAL_COVERAGE、INSUFFICIENT_SAMPLE、UNKNOWN_COVERAGE、NOT_COMPARABLE、NO_DATA、PENDING_APPROVAL。既有试点使用 CANDIDATE_READY/NO_CURRENT_RECORDS 等候选状态，不自动升级为正式 READY。

本包只给聚合摘要，不复制真实城市季度明细。完整受控证据：`{READINESS_REL}`、`{METRIC_DICTIONARY_REL}`、`{GATE6_ACCEPTANCE_REL}`。试点通过不等于全国所有城市季度就绪，也不等于正式分类完成。
""")

    write_text(handoff / "12_RUN_COMMANDS.md", f"""# 12 运行命令

在项目根目录执行；仅使用已授权 Python，不安装依赖，不运行全国数据任务。

```bash
export PYTHONNOUSERSITE=1
PYTHON='D:/Anaconda_envs/PulseWeave/python.exe'

# 非生成式预检：硬门禁缺失时明确报告 BLOCKED
"$PYTHON" -s -X utf8 _phase26_quality_closure/tools/build_rc2_delivery.py --check

# 仅在 D2、Gate6、全国 overlay 验收均 PASS 后组装候选
"$PYTHON" -s -X utf8 _phase26_quality_closure/tools/build_rc2_delivery.py

# reader 浅验证：资产 SHA256
"$PYTHON" -s -X utf8 _phase26_quality_closure/tools/rc2_reader.py --verify

# reader 深验证：基础 3114 文件及 overlay 文件逐文件 SHA256
"$PYTHON" -s -X utf8 _phase26_quality_closure/tools/rc2_reader.py --verify --deep

# 仅验证既有 RC2，不构建
"$PYTHON" -s -X utf8 _phase26_quality_closure/tools/build_rc2_delivery.py --verify
```

构建器拒绝覆盖已存在的 RC2 或交接目录。`--check` 不创建文件、不计算 8GB 基础数据哈希。深验证会真实读取全部引用数据文件，应在资源允许时执行。
""")

    schema_dir = handoff / "13_JSON_SCHEMAS"
    schema_dir.mkdir(parents=True, exist_ok=True)
    write_json(schema_dir / "rc2_manifest.schema.json", {
        "$id": "urn:rads:rc2-manifest:1.0",
        "title": "RADS RC2 composite manifest",
        "type": "object",
        "required": ["snapshot_id", "publication_status", "technical_acceptance_status", "base_snapshot", "datasets", "overlay", "assets", "read_policy", "acceptance_status"],
        "properties": {
            "snapshot_id": {"const": SNAPSHOT_ID},
            "publication_status": {"const": PUBLICATION_STATUS},
            "technical_acceptance_status": {"enum": ["PASS", "FAIL", "NOT_RUN"]},
            "base_snapshot": {"type": "object", "required": ["snapshot_id", "asset_id"]},
            "datasets": {"type": "array", "minItems": 1},
            "overlay": {"type": "object", "required": ["asset_id", "precedence"]},
            "assets": {"type": "array", "minItems": 2, "items": {"type": "object", "required": ["id", "kind", "path", "sha256"], "properties": {"kind": {"enum": ["dataset_manifest", "reference", "document", "standard"]}, "sha256": {"type": "string", "pattern": "^[0-9a-f]{{64}}$"}}}},
            "read_policy": {"type": "object"},
            "acceptance_status": {"enum": ["PASS", "FAIL", "REVIEW_REQUIRED", "NOT_RUN"]},
        },
        "additionalProperties": True,
    })
    write_json(schema_dir / "classification_result.schema.json", {
        "$id": "urn:rads:classification-result:1.0",
        "title": "Canonical classification result",
        "type": "object",
        "required": ["message_id", "content_hash", "topic_l1_id", "topic_l2_id", "classification_status", "confidence", "model_version", "taxonomy_version", "classified_at"],
        "properties": {
            "message_id": {"type": "string", "minLength": 1},
            "content_hash": {"type": "string", "pattern": "^[0-9a-f]{64}$"},
            "topic_l1_id": {"type": ["string", "null"]},
            "topic_l2_id": {"type": ["string", "null"]},
            "classification_status": {"enum": ["classified", "unclassified", "needs_review", "weak_labeled", "approved_gold"]},
            "confidence": {"type": "number", "minimum": 0, "maximum": 1},
            "model_version": {"type": "string", "minLength": 1},
            "taxonomy_version": {"type": "string", "minLength": 1},
            "classified_at": {"type": "string", "format": "date-time"},
        },
        "additionalProperties": False,
    })
    write_json(schema_dir / "acceptance_check.schema.json", {
        "$id": "urn:rads:acceptance-check:1.0",
        "title": "Gate 8.1 acceptance check",
        "type": "object",
        "required": ["id", "requirement", "status", "evidence", "detail"],
        "properties": {
            "id": {"type": "string"},
            "requirement": {"type": "string"},
            "status": {"enum": ["PASS", "FAIL", "NOT_RUN", "REVIEW_REQUIRED"]},
            "evidence": {"type": "array"},
            "detail": {"type": "string"},
        },
        "additionalProperties": False,
    })

    demo = handoff / "14_SYNTHETIC_DEMO"
    demo.mkdir(parents=True, exist_ok=True)
    write_text(demo / "classification_input_demo.csv", """message_id,content_hash,title_masked,content_masked,city_code,post_date,schema_version,cleaning_version,privacy_version,classification_input_hash,source_content_hash,privacy_status,classification_status
demo-msg-0001,1111111111111111111111111111111111111111111111111111111111111111,合成公共设施建议,合成演示：建议完善公共设施，不含真实居民信息。,320500,2026-01-15,rads-v1.0-candidate,demo-cleaning,demo-privacy,2222222222222222222222222222222222222222222222222222222222222222,3333333333333333333333333333333333333333333333333333333333333333,MASKED_SYNTHETIC,not_run
demo-msg-0002,4444444444444444444444444444444444444444444444444444444444444444,合成道路维护建议,合成演示：建议优化公共道路维护。,320500,2026-02-15,rads-v1.0-candidate,demo-cleaning,demo-privacy,5555555555555555555555555555555555555555555555555555555555555555,6666666666666666666666666666666666666666666666666666666666666666,MASKED_SYNTHETIC,not_run""")
    write_json(demo / "classification_result_demo.json", [
        {"message_id": "demo-msg-0001", "content_hash": "1" * 64, "topic_l1_id": "demo-topic-l1", "topic_l2_id": None, "classification_status": "weak_labeled", "confidence": 0.61, "model_version": "demo-model-not-real", "taxonomy_version": "demo-taxonomy-not-approved", "classified_at": "2026-02-01T00:00:00+00:00"},
        {"message_id": "demo-msg-0002", "content_hash": "4" * 64, "topic_l1_id": None, "topic_l2_id": None, "classification_status": "unclassified", "confidence": 0.0, "model_version": "demo-model-not-real", "taxonomy_version": "demo-taxonomy-not-approved", "classified_at": "2026-02-01T00:00:00+00:00"},
    ])
    write_json(demo / "ingest_batch_demo.json", {
        "source_id": "demo-source", "platform_id": "demo-platform", "external_id": "demo-0001", "source_url": None,
        "province": "江苏省", "city": "苏州市", "city_code": "320500", "post_date": "2026-01-15",
        "title": "合成公共设施建议", "content": "此内容仅用于合成接口演示。", "reply_date": None, "reply": None,
        "dept": None, "ctype_raw": None, "collected_at": None, "batch_id": "demo-batch-001",
        "coverage": "synthetic", "status": "valid", "count": 1, "synthetic": True,
    })
    write_json(demo / "SYNTHETIC_NOTICE.json", {
        "synthetic": True, "contains_real_resident_data": False, "usable_as_statistical_evidence": False,
        "notice": "All records are invented for interface/schema demonstration. IDs, hashes, model and taxonomy versions are demonstrative and not approved.",
    })

    write_text(handoff / "15_APPROVAL_RISKS.md", f"""# 15 审批与残余风险清单

| 事项 | 当前状态 | 风险/所需动作 |
|---|---|---|
| RC2 发布 | NOT_PUBLISHED | 未授权生产发布，不切换 CURRENT |
| D2-A/B 归并 | candidate / pending_approval | 需身份等价关系、冲突约束与影响审批 |
| 地域主数据 | 候选映射；{admin_counts.get('unresolved_keys')} 键未解决 | 需来源归属、历史区划和报告统计城市确认 |
| 报告统计视图 | 候选；Gate6 仅试点 | 需全国视图对账与样本量/可比性阈值审批 |
| 正式 taxonomy/分类 | 未运行/未批准 | 不得虚构十大问题、特色或正式主题 |
| 隐私 overlay | 验收文件状态 {overlay_acceptance.get('status')} | 规则扫描通过不等于完全匿名化；复杂 PII 有残余风险 |
| 公开案例 | 候选不等于批准 | 需独立人工审核、授权和最小化 |
| 最新 PRD | 沿用既有核对状态 | 缺失/冲突项不得表述为已核对 |
| 新增代码回归 | {next(item['status'] for item in report['checks'] if item['id'] == '8.1.14')} | 需最终全量回归结果后更新 |
| 数据代表性 | 未证明 | 留言量不等于居民比例，来源城市不等于居住地，未覆盖不等于零 |

所有审批角色、签字、日期和批准文号必须来自真实书面证据；本包不代填。
""")

    overlay_manifest = read_json_optional(OVERLAY_MANIFEST_REL) or {}
    resume_auth = read_json_optional(OVERLAY_RESUME_AUTHORIZATION_REL) or {}
    checkpoint_copy = read_json_optional(OVERLAY_CHECKPOINT_COPY_REL) or {}
    final_acceptance = read_json_optional(OVERLAY_FINAL_ACCEPTANCE_REL) or {}
    privacy_summary = read_json_optional(OVERLAY_PRIVACY_SUMMARY_REL) or {}
    resource_summary = read_json_optional(OVERLAY_RESOURCE_SUMMARY_REL) or {}
    replay_audit = read_json_optional(SEMANTIC_REPLAY_AUDIT_REL) or {}
    gate7 = read_json_optional(GATE7_EVIDENCE_REL) or {}
    env_probe = read_json_optional(f"{PHASE26}/logs/environment_probe.json") or {}
    openpyxl_probe = read_json_optional(f"{PHASE26}/logs/openpyxl_probe.json") or {}
    code_version = detect_code_version()
    leak_scan = overlay_manifest.get("leak_scan") or {}
    verification = overlay_manifest.get("verification") or {}
    window = (overlay_manifest.get("resources") or {}).get("execution_window") or {}
    overlay_files = overlay_manifest.get("files") or []
    overlay_rows = overlay_manifest.get("rows_written")
    base_datasets = read_json(BASE_MANIFEST_REL).get("datasets") or {}
    current_index_rows = (base_datasets.get("current_message_index") or {}).get("rows")
    invalid_exclusions = (
        current_index_rows - overlay_rows
        if isinstance(current_index_rows, int) and isinstance(overlay_rows, int) else None
    )
    top_level = sorted(
        f"{p.name}/" if p.is_dir() else p.name
        for p in ROOT.iterdir() if not p.name.startswith(".")
    )

    write_text(handoff / "17_DIRECTORY_STRUCTURE.md", f"""# 17 数据目录结构

项目根（本轮全部路径均以该根目录为基准，交接包内不写入带盘符的绝对路径）。

{md_table(["顶层目录", "角色", "是否随交接包发布"], [
    ["data/", "第一方来源文件封存，只读，不覆盖不删除", "否"],
    ["warehouse/", "候选快照、dataset_manifest 与 `CURRENT` 指针", "否"],
    ["warehouse/phase2_candidate/snapshots/", "candidate-001 / candidate-002 历史候选，保持不可变", "否（仅哈希引用）"],
    ["warehouse/phase2_candidate/rc2/", "本 RC2 组合清单目录", "清单与入口文档"],
    ["national-agent/", "代码、测试与 src 布局，Git 跟踪", "否（仅记录版本标识）"],
    ["_phase2_data_evidence/", "Phase2 数据层证据", "否（仅哈希引用）"],
    ["_phase25_overnight/", "RC1 交接包与夜间运行证据", "否（仅哈希引用）"],
    ["_phase26_quality_closure/", "本轮质量闭环证据、Overlay 与交接包", "是（本包所在目录）"],
])}

实际顶层条目（构建时枚举）：`{'`, `'.join(top_level)}`。

## 基础快照内部结构

`warehouse/phase2_candidate/snapshots/{BASE_SNAPSHOT_ID}/` 下按数据集分子目录，每个数据集由 `part-*.parquet` 分片组成，`manifest.json` 记录逐分片字节数与 SHA256。

{md_table(["数据集", "分片数", "行数", "字节", "清单哈希前缀"], [
    [name, item.get("files"), item.get("rows"), item.get("bytes"), str(item.get("sha256"))[:12]]
    for name, item in sorted(base_datasets.items())
])}

合计：{base_counts.get("datasets")} 个数据集、{base_counts.get("files")} 个文件、{base_counts.get("total_rows")} 行、{base_counts.get("total_bytes")} 字节。上述行数是多数据集累计，不得当作当前留言数。

## Overlay 目录结构

`{OVERLAY_MANIFEST_REL}` 由基础快照的当前身份索引重新生成，结构：

- `manifest.json`：构建结果、行数、逐分片哈希、主键对账、验收位、资源与泄漏扫描；
- `part-00000.parquet ... part-{max(0, len(overlay_files) - 1):05d}.parquet`：{len(overlay_files)} 个分片，{overlay_rows} 行；
- `resource_monitor.jsonl`：资源守门与任务事件（仅事件与计数，不含居民文本）；
- `checkpoint_manifest.json`、`resume_authorization.json`：恢复链证据（如存在）。

分片按写入顺序连续命名，分片边界不对应任务边界；任何按行序或分片序推断任务归属的做法均无效，主键一律使用 `message_id`。

## 交接包与组合读取

`{HANDOFF_REL}/` 为本包；`{RC2_DIR_REL}/manifest.json` 为组合清单，采用「版本化基础快照 + 独立 Overlay」引用组合，不复制全部历史数据。目录结构文档只描述布局与数量，不复制真实明细。
""")

    privacy_version = overlay_manifest.get("privacy_version") or "未记录"
    privacy_status_value = str(
        leak_scan.get("privacy_status") or overlay_manifest.get("privacy_status")
        or "deterministic_masked_pending_case_review"
    )
    detector_names = ", ".join(sorted(PII_PATTERNS))
    write_text(handoff / "18_PRIVACY_RULES.md", f"""# 18 隐私规则说明

- 实际生效规则版本：`{privacy_version}`（来源 `{OVERLAY_MANIFEST_REL}`，非人工填写字段）
- 清洗版本：`{read_json(BASE_MANIFEST_REL).get("cleaning_version")}`；schema 版本：`{read_json(BASE_MANIFEST_REL).get("schema_version")}`
- 记录状态：`{privacy_status_value}`
- 输入过滤：`{overlay_manifest.get("source_filter")}`

## 覆盖字段与处理方式

{md_table(["字段", "含义", "处理"], [[k, v, "脱敏输出" if "masked" in k else ("原值保留" if k == "ctype_raw" else "身份/版本字段")] for k, v in OVERLAY_FIELDS.items()])}

`title/content/reply` 三个来源文本字段仅以 masked 形式进入 Overlay；`ctype_raw` 为来源类型原值，不含正文。

## 确定性脱敏与双哈希

1. `redact_record` 为确定性规则：同一输入恒得同一输出，不含随机盐、不含模型推断。
2. `classification_input_hash` 由 masked 标题/正文/回复、city_code、post_date、ctype_raw、schema_version、cleaning_version、privacy_version 的规范化 JSON 计算。
3. `source_content_hash` 恒等于来源观察 `content_hash`，用于判断来源内容是否变化；两者不得互换。
4. 任一版本或哈希变化都会使旧分类缓存失效。

## 独立复扫

验收使用与生成代码分离的独立检测器复扫持久化文本，检测类别：`{detector_names}`。检测命中只记录类别与摘要，绝不落盘命中值。

实测：持久化行独立 PII 信号 `{overlay_acceptance.get('independent_persisted_pii_records', leak_scan.get('persisted_records_with_independent_pii_signals'))}`；残留高置信 PII `{leak_scan.get('records_with_residual_high_confidence_pii')}`；重复姓名残留 `{leak_scan.get('records_with_repeated_name_residual')}`；隐私版本非目标值 `{privacy_summary.get('privacy_version_not_current')}`。

## 排除项与边界

- 无效文本排除 `{invalid_exclusions if invalid_exclusions is not None else "未确定"}` 条：等于基础 `current_message_index` 行数（{current_index_rows}）减 Overlay 行数（{overlay_rows}），即标题与正文脱敏后同时为空、不满足文本分析条件的当前身份记录；回复文本不替代来件正文。
- 规则扫描通过不等于完全匿名化，不等于合规审批通过；复杂姓名、私人精确地址、跨字段组合信息仍需受控人工复核。
- 本包不含真实居民文本、原始数据库导出、明文 PII 或人工审核候选样本。
""")

    write_text(handoff / "19_OVERLAY_OPERATIONS.md", f"""# 19 Overlay 运行说明

## 解释器隔离（强制）

```bash
export PYTHONNOUSERSITE=1
export PYTEST_DISABLE_PLUGIN_AUTOLOAD=1
export PYTHONPATH=national-agent/src
PY='D:/Anaconda_envs/PulseWeave/python.exe'
"$PY" -s -X utf8 -u -m national_agent.phase25.privacy_review ...
```

禁止使用系统默认 Python：历史上存在用户级 CPU 版 PyTorch 污染，`-s` 与 `PYTHONNOUSERSITE=1` 必须保留。本轮不安装、不升级、不替换依赖，不新建环境。

## 全量构建

```bash
"$PY" -s -X utf8 -m national_agent.phase25.privacy_review --overlay \
  --overlay-output _phase26_quality_closure/overlay_rc2 \
  --execution-window _phase26_quality_closure/execution_window.json \
  --batch-size 2000
```

目标目录已存在即拒绝覆盖；来源文件超过阈值时按 row group 拆分为独立任务，父子进程均受执行窗口与资源守门约束。

## 断点恢复（本轮使用）

```bash
# 1) 认证 checkpoint 后，原子复制进 staging（原件不改）
"$PY" -s -X utf8 -m national_agent.phase25.privacy_review \
  --overlay-resume-staging <staging-name> --copy-overlay-checkpoint

# 2) 生成独立授权记录（绑定 run_id、deadline、checkpoint 哈希、语义审计哈希与状态）
"$PY" -s -X utf8 -m national_agent.phase25.privacy_review \
  --overlay-resume-staging <staging-name> --authorize-overlay-resume \
  --semantic-audit {SEMANTIC_REPLAY_AUDIT_REL} --authorized-by <授权方> \
  --execution-window <新窗口>

# 3) 仅执行剩余任务
"$PY" -s -X utf8 -m national_agent.phase25.privacy_review --overlay \
  --overlay-output _phase26_quality_closure/overlay_rc2 \
  --overlay-resume-staging <staging-name> --execution-window <新窗口> --batch-size 2000
```

恢复前置条件：`resume_authorized` 位必须为 `false` 且不得改写；授权记录缺失、过期、run_id/deadline/checkpoint 哈希/隐私规则版本不一致、语义审计未通过或为抽样冒烟，均在任何子进程启动前拒绝。监督入口：`{PHASE26}/run_phase26_overnight.ps1`，运行证据写入 `{PHASE26}/logs/overnight/`（窗口 JSON、心跳监视、状态、结果）。

## 执行窗口与资源守门

- 窗口 `run_id`/`started_at`/`deadline` 由启动时刻动态生成，禁止复用旧 deadline。
- 保留下限：可用内存 1,073,741,824 字节；E 盘保留 25,769,803,776 字节；临时卷守门；scratch 预算 42,949,672,960 字节；全国并发 1；CPU worker 上限 6；Overlay 来源文件隔离开启。
- 最终化预留：有可靠验收估时取 1.5 倍且不少于 5,400 秒，否则不少于 7,200 秒；预留期内不得启动新长任务；到点强制终止整个进程树并落盘结果。

## 发布与回滚

`manifest.json` 的 `verification` 全项为真（schema、行数、主键集合、内容哈希集合、泄漏扫描、`CURRENT` 指针未变）时才执行 `staging.replace(output_dir)` 原子提升；未通过即保留 staging 供诊断，禁止把不完整 staging 改名为正式目录。发布与回滚沿用 `national-agent/src/national_agent/phase2/snapshot.py` 的 writer lock 原子机制；RC2 构建器与 Overlay 恢复均不调用 publish，不切换 `CURRENT`。

## 禁止事项

重跑已完成任务、删除历史 staging、修改 `CURRENT`、重跑 D2、绕过资源守门、修改系统时间、把采样替代全国全量核对、把验收文件版本字段手工改成目标隐私版本。
""")

    write_text(handoff / "20_DATA_VERSION_INFO.md", f"""# 20 数据版本信息

{md_table(["项", "值", "证据"], [
    ["RC2 候选标识", SNAPSHOT_ID, f"{RC2_DIR_REL}/manifest.json"],
    ["发布状态", PUBLICATION_STATUS, "组合清单固定值"],
    ["基础快照", BASE_SNAPSHOT_ID, BASE_MANIFEST_REL],
    ["基础快照清单 SHA256 前缀", sha256(require_file(BASE_MANIFEST_REL))[:12], BASE_MANIFEST_REL],
    ["基础快照创建时间", str(read_json(BASE_MANIFEST_REL).get("created_at")), BASE_MANIFEST_REL],
    ["基础行数（四数据集累计）", base_counts.get("total_rows"), "counts.total_rows"],
    ["历史候选 candidate-002", "只读引用，未修改", CANDIDATE002_MANIFEST_REL],
    ["CURRENT 指针文本", require_file(CURRENT_REL).read_text(encoding="utf-8-sig").strip(), CURRENT_REL],
    ["Overlay 目录", OVERLAY_MANIFEST_REL.rsplit("/", 1)[0], "本轮生成"],
    ["Overlay 隐私规则版本", privacy_version, OVERLAY_MANIFEST_REL],
    ["Overlay 行数 / 期望行数", f"{overlay_rows} / {overlay_manifest.get('expected_rows')}", OVERLAY_MANIFEST_REL],
    ["Overlay 分片数", len(overlay_files), "manifest.files"],
    ["Overlay 来源清单哈希前缀", str(overlay_manifest.get("source_manifest_sha256"))[:12], OVERLAY_MANIFEST_REL],
    ["恢复 checkpoint 哈希前缀", str(checkpoint_copy.get("sha256") or (replay_audit.get("checkpoint") or {}).get("sha256"))[:12], OVERLAY_CHECKPOINT_COPY_REL],
    ["恢复授权记录", "存在" if resume_auth else "不存在", OVERLAY_RESUME_AUTHORIZATION_REL],
    ["恢复执行窗口", f"{window.get('run_id')} → {window.get('deadline')}", OVERLAY_MANIFEST_REL],
    ["代码仓库 / 分支 / 提交", f"{NATIONAL_AGENT_REL} / {code_version.get('branch', '未验证')} / {code_version.get('commit', '未验证')}", "git（只读）"],
    ["工作区状态", code_version.get("tracked_working_tree", "未验证"), "git status --porcelain -uno"],
    ["远程推送", "未执行", code_version.get("remote_push_performed", "NO")],
    ["构建时间", generated, "本包"],
])}

## 运行环境（隔离解释器实测）

{md_table(["组件", "值"], [
    ["Python 解释器", str(env_probe.get("executable", "未探测"))],
    ["torch", env_probe.get("torch", "未探测")],
    ["torchvision", env_probe.get("torchvision", "未探测")],
    ["CUDA runtime", env_probe.get("cuda_runtime", "未探测")],
    ["CUDA 可用", env_probe.get("cuda_available", "未探测")],
    ["GPU 设备", env_probe.get("device", "未探测")],
    ["pyarrow / pandas", f"{env_probe.get('pyarrow_available')} / {env_probe.get('pandas_available')}"],
    ["openpyxl", f"{openpyxl_probe.get('openpyxl_available')}（{openpyxl_probe.get('impact', '未探测')}）"],
])}

依赖安装、升级、替换均未执行；GPU 仅在本轮质量闭环的可选推理场景可用，Overlay 恢复为 CPU 流式处理，不使用模型推理。

## 版本绑定含义

- 基础快照提供 standard_observations、current_message_index、history_versions；
- 本 Overlay 仅覆盖 classification_input，不覆盖原文与身份表；
- 隐私规则版本升级必须重建分类输入并使旧分类缓存失效；
- 候选版本标识不等于正式发布版本，`{PUBLICATION_STATUS}` 不因本包改变。
""")

    write_text(handoff / "21_INDEPENDENT_ACCEPTANCE.md", f"""# 21 独立验收报告

本节汇总独立验收证据的状态与观测时间，不重述未经机器验证的口头数量。哈希仅显示前 12 位。

{md_table(["证据", "状态", "观测时间", "SHA256 前缀"], [
    ["全国语义重放审计", replay_audit.get("status", "NOT_RUN"), evidence_time(replay_audit, "generated_at_utc") or "未提供", sha256(resolve(SEMANTIC_REPLAY_AUDIT_REL))[:12] if resolve(SEMANTIC_REPLAY_AUDIT_REL).is_file() else "-"],
    ["Overlay 最终验收（全量）", final_acceptance.get("status", "NOT_RUN"), evidence_time(final_acceptance, "generated_at_utc") or "未提供", sha256(resolve(OVERLAY_FINAL_ACCEPTANCE_REL))[:12] if resolve(OVERLAY_FINAL_ACCEPTANCE_REL).is_file() else "-"],
    ["Overlay 独立哈希/PII 审计", overlay_acceptance.get("status", "NOT_RUN"), evidence_time(overlay_acceptance, "generated_at_utc", "accepted_at_utc") or "未提供", sha256(resolve(OVERLAY_ACCEPTANCE_REL))[:12] if resolve(OVERLAY_ACCEPTANCE_REL).is_file() else "-"],
    ["Overlay manifest 验证位", "VERIFIED" if verification.get("verified") else "NOT_VERIFIED", evidence_time(overlay_manifest, "created_at_utc") or "未提供", sha256(resolve(OVERLAY_MANIFEST_REL))[:12] if resolve(OVERLAY_MANIFEST_REL).is_file() else "-"],
    ["Gate 2 D2 验收", d2.get("status", "NOT_RUN"), evidence_time(d2, "generated_at_utc") or "未提供", sha256(resolve(D2_ACCEPTANCE_REL))[:12] if resolve(D2_ACCEPTANCE_REL).is_file() else "-"],
    ["Gate 6 试点验收", gate6.get("status", "NOT_RUN"), evidence_time(gate6, "generated_at_utc") or "未提供", sha256(resolve(GATE6_ACCEPTANCE_REL))[:12] if resolve(GATE6_ACCEPTANCE_REL).is_file() else "-"],
    ["回归矩阵 Gate 7", gate7.get("status", "NOT_RUN"), evidence_time(gate7, "generated_at_utc") or "未提供", sha256(resolve(GATE7_EVIDENCE_REL))[:12] if resolve(GATE7_EVIDENCE_REL).is_file() else "-"],
    ["保护基线审计", baseline.get("status", "NOT_RUN"), evidence_time(baseline, "generated_at") or "未提供", sha256(resolve(BASELINE_REL))[:12] if resolve(BASELINE_REL).is_file() else "-"],
    ["行数对账", row_reconciliation.get("status", "NOT_RUN"), evidence_time(row_reconciliation, "generated_at_utc") or "未提供", sha256(resolve(ROW_RECONCILIATION_REL))[:12] if resolve(ROW_RECONCILIATION_REL).is_file() else "-"],
    ["地域映射校验", admin.get("status", "NOT_RUN"), evidence_time(admin, "generated_at_utc") or "未提供", sha256(resolve(ADMIN_VALIDATION_REL))[:12] if resolve(ADMIN_VALIDATION_REL).is_file() else "-"],
])}

## 语义重放审计要点

重放以稳定业务主键 `message_id` 匹配、不依赖 Parquet 行顺序，覆盖全部已持久化行与全部已完成任务；采样不得替代全国全量核对。

{md_table(["字段", "值"], [[k, json.dumps(v, ensure_ascii=False)[:120] if not isinstance(v, (int, float, bool, str)) else v] for k, v in sorted((replay_audit.get("totals") or {}).items())][:24] or [["无 totals 字段", "见原始证据文件"]])}

不一致即停止：任一行字段、哈希、PII 复扫或任务覆盖不匹配，staging 必须保持隔离状态并记为 BLOCKED，禁止修补分片文件。

## Overlay 最终验收要点（全量）

{md_table(["检查项", "状态", "摘要"], checks_rows(final_acceptance))}

## Overlay 独立审计要点

{md_table(["检查项", "状态", "摘要"], checks_rows(overlay_acceptance))}

## 资源与稳定性

峰值进程工作集 `{resource_summary.get('peak_process_rss_bytes', (overlay_manifest.get('resources') or {}).get('peak_working_set_bytes'))}` 字节；最低可用内存 `{resource_summary.get('lowest_free_memory_bytes')}` 字节；最低可用磁盘 `{resource_summary.get('lowest_free_disk_bytes')}` 字节；守门越界 `{json.dumps(resource_summary.get('breaches', []), ensure_ascii=False)[:200]}`。扫描前后 manifest 与数据文件稳定性、`CURRENT` 指针不变性由上述验收项独立复核。

## 结论边界

以上状态描述技术验收，不构成业务审批、隐私合规认证或生产发布授权。`{PUBLICATION_STATUS}` 与 `CURRENT` 指针保持不变。
""")

    def category_rows(self_file: str | None) -> list[list[Any]]:
        rows = []
        for number, name, files in HANDOFF_REQUIRED_CATEGORIES:
            states = []
            for rel in files:
                target = handoff / rel
                if rel == self_file:
                    states.append("本文件")
                elif rel == "16_SHA256_MANIFEST.txt":
                    states.append("构建流程随后生成，清单不含自身")
                elif target.exists() or target.is_dir():
                    states.append("已生成")
                else:
                    states.append("缺失")
            rows.append([number, name, ", ".join(f"`{f}`" for f in files), " / ".join(states)])
        return rows

    def missing_categories(rows: list[list[Any]]) -> list[str]:
        return [row[1] for row in rows if "缺失" in row[3]]

    coverage_rows = category_rows("README.md")
    missing = missing_categories(coverage_rows)

    write_text(handoff / "README.md", f"""# RADS V1.0 RC2 团队交接包

- 快照：`{SNAPSHOT_ID}`
- 生成时间：`{generated}`
- 发布状态：`{PUBLICATION_STATUS}`
- 验收状态：`{report['acceptance_status']}`
- 内容性质：规范、聚合证据索引、JSON Schema 与合成演示；不含真实居民文本或原始数据库。

## 组合读取顺序

1. 先读取 `warehouse/phase2_candidate/snapshots/{BASE_SNAPSHOT_ID}/manifest.json` 对应的基础快照。
2. 再读取 `{OVERLAY_MANIFEST_REL}` 对应的新版脱敏分类输入 overlay；overlay 对基础 `classification_input` 具有覆盖优先级。
3. 地域、去重、质量、就绪度和审批状态读取本包索引所引用的受控证据；不得把候选规则视为正式发布规则。
4. 使用 `_phase26_quality_closure/tools/rc2_reader.py --verify --deep` 验证资产及 dataset_manifest 逐文件哈希。

## 要求的十六类内容

{md_table(["#", "要求类别", "对应文件", "状态"], coverage_rows)}

缺失项：`{", ".join(missing) or "无"}`。补充文档：`{'`, `'.join(HANDOFF_SUPPORTING_FILES)}`。

本包不授权公开真实案例，不替代隐私审批，不切换 `CURRENT`，不发布生产数据。
""")

    final_rows = category_rows(None)
    final_missing = missing_categories(final_rows)
    write_json(handoff / "evidence_index.json", {
        "schema_version": "1.0", "snapshot_id": SNAPSHOT_ID, "generated_at_utc": generated,
        "contains_real_data": False,
        "handoff_category_coverage": {
            "required_count": len(HANDOFF_REQUIRED_CATEGORIES),
            "present_count": len(HANDOFF_REQUIRED_CATEGORIES) - len(final_missing),
            "missing": final_missing,
            "status": "PASS" if not final_missing else "INCOMPLETE",
            "sha256_manifest_note": "16_SHA256_MANIFEST.txt is written by write_handoff_sha_manifest() after this index and excludes itself.",
            "categories": [
                {"no": number, "requirement": name, "files": list(files)}
                for number, name, files in HANDOFF_REQUIRED_CATEGORIES
            ],
        },
        "evidence": [
            {"path": BASELINE_REL, "observed_at": evidence_time(baseline, "generated_at"), "purpose": "raw_and_phase1_integrity"},
            {"path": STATE_HASH_REL, "observed_at": evidence_time(state_hash, "checked_at_utc"), "purpose": "phase2_state_integrity"},
            {"path": D2_ACCEPTANCE_REL, "observed_at": evidence_time(d2, "generated_at_utc"), "purpose": "national_d2_acceptance"},
            {"path": GATE6_ACCEPTANCE_REL, "observed_at": evidence_time(gate6, "generated_at_utc"), "purpose": "report_foundation_pilot"},
            {"path": OVERLAY_ACCEPTANCE_REL, "observed_at": evidence_time(overlay_acceptance, "generated_at_utc", "accepted_at_utc"), "purpose": "national_privacy_overlay_acceptance"},
            {"path": ROW_RECONCILIATION_REL, "observed_at": evidence_time(row_reconciliation, "generated_at_utc"), "purpose": "row_count_discrepancy"},
            {"path": ADMIN_VALIDATION_REL, "observed_at": evidence_time(admin, "generated_at_utc"), "purpose": "candidate_geography_mapping"},
            {"path": SEMANTIC_REPLAY_AUDIT_REL, "observed_at": evidence_time(replay_audit, "generated_at_utc"), "purpose": "national_semantic_replay_of_checkpoint"},
            {"path": OVERLAY_FINAL_ACCEPTANCE_REL, "observed_at": evidence_time(final_acceptance, "generated_at_utc"), "purpose": "national_overlay_final_acceptance"},
            {"path": OVERLAY_PRIVACY_SUMMARY_REL, "observed_at": evidence_time(privacy_summary, "generated_at_utc"), "purpose": "overlay_privacy_summary"},
            {"path": OVERLAY_RESOURCE_SUMMARY_REL, "observed_at": evidence_time(resource_summary, "generated_at_utc"), "purpose": "overlay_resource_summary"},
            {"path": OVERLAY_RESUME_AUTHORIZATION_REL, "observed_at": evidence_time(resume_auth, "authorized_at_utc"), "purpose": "overlay_resume_authorization"},
            {"path": PRIVACY_OVERLAY_MANIFEST_REL, "observed_at": evidence_time(overlay_manifest, "created_at_utc"), "purpose": "overlay_manifest_copy_in_handoff"},
            {"path": PRIVACY_OVERLAY_AUDIT_REL, "observed_at": evidence_time(final_acceptance, "generated_at_utc"), "purpose": "overlay_independent_audit"},
            {"path": OVERLAY_TASK_RECONCILIATION_REL, "observed_at": evidence_time(final_acceptance, "generated_at_utc"), "purpose": "overlay_task_reconciliation"},
        ],
    })


def write_handoff_sha_manifest(handoff: Path) -> Path:
    target = handoff / "16_SHA256_MANIFEST.txt"
    lines = ["# SHA256 manifest for TEAM_HANDOFF_RC2; this file excludes itself."]
    for path in sorted(item for item in handoff.rglob("*") if item.is_file() and item != target):
        lines.append(f"{sha256(path)}  {path.relative_to(handoff).as_posix()}")
    write_text(target, "\n".join(lines))
    return target


def reference_assets(manifest_dir: Path) -> list[dict[str, Any]]:
    specs = (
        ("source-registry", "reference", SOURCE_REGISTRY_REL),
        ("rads-standard", "standard", RADS_STANDARD_REL),
        ("field-dictionary-source", "standard", FIELD_DICTIONARY_REL),
        ("classification-contract", "document", CLASSIFICATION_CONTRACT_REL),
        ("incremental-contract", "document", INCREMENTAL_CONTRACT_REL),
        ("baseline-protection", "document", BASELINE_REL),
        ("state-hash-check", "document", STATE_HASH_REL),
        ("recovery-checkpoint", "document", RECOVERY_REL),
        ("d2-acceptance", "document", D2_ACCEPTANCE_REL),
        ("gate6-pilot-acceptance", "document", GATE6_ACCEPTANCE_REL),
        ("overlay-acceptance", "document", OVERLAY_ACCEPTANCE_REL),
        ("row-reconciliation", "document", ROW_RECONCILIATION_REL),
        ("admin-validation", "document", ADMIN_VALIDATION_REL),
        ("quality-summary", "document", QUALITY_SUMMARY_REL),
        ("current-quality", "document", CURRENT_QUALITY_REL),
        ("readiness-matrix", "reference", READINESS_REL),
        ("metric-dictionary", "standard", METRIC_DICTIONARY_REL),
    )
    assets: list[dict[str, Any]] = []
    for asset_id, kind, relative in specs:
        path = require_file(relative)
        assets.append(asset(asset_id, kind, path, manifest_dir))
    d2_root = ROOT / "_phase25_overnight/dedupe"
    for name in D2_REQUIRED:
        path = require_file(d2_root / name)
        assets.append(asset(f"d2-{Path(name).stem.lower()}", "reference", path, manifest_dir))
    return assets


def rebase_handoff_asset_paths(manifest: dict[str, Any], old_prefix: str, new_prefix: str) -> None:
    for item in manifest["assets"]:
        if item["path"].startswith(old_prefix):
            item["path"] = new_prefix + item["path"][len(old_prefix):]


def build() -> dict[str, Any]:
    gate = preflight()
    if not gate["ready"]:
        return {"status": "BLOCKED", **gate}

    guard = protected_guard()
    d2 = read_json(D2_ACCEPTANCE_REL)
    gate6 = read_json(GATE6_ACCEPTANCE_REL)
    overlay_acceptance = read_json(OVERLAY_ACCEPTANCE_REL)
    baseline = read_json(BASELINE_REL)
    state_hash = read_json(STATE_HASH_REL)
    recovery = read_json(RECOVERY_REL)
    row_reconciliation = read_json(ROW_RECONCILIATION_REL)
    admin = read_json(ADMIN_VALIDATION_REL)
    regression = read_json(REGRESSION_EVIDENCE_REL)
    protected_audit = read_json(PROTECTED_AUDIT_REL)
    base_manifest_path = require_file(BASE_MANIFEST_REL)
    base_manifest = read_json(base_manifest_path)
    overlay_manifest_path = require_file(OVERLAY_MANIFEST_REL)
    overlay_manifest = read_json(overlay_manifest_path)

    if base_manifest.get("snapshot_id") != BASE_SNAPSHOT_ID:
        raise BuildError("base manifest snapshot_id mismatch")
    if base_manifest.get("counts", {}).get("files") != 3114:
        raise BuildError("base manifest must contain exactly 3114 dataset files")
    if len(extract_manifest_paths(base_manifest)) != 3114:
        raise BuildError("base manifest path count is not 3114")

    # Hash every referenced dataset file before creating the final manifest.
    # This is streaming and intentionally may read about 8 GB; it does not copy it.
    base_hashes = dataset_file_hashes(base_manifest_path)
    overlay_hashes = dataset_file_hashes(overlay_manifest_path)
    authenticate_dataset_hashes(base_manifest_path, base_hashes)
    authenticate_dataset_hashes(overlay_manifest_path, overlay_hashes)
    if overlay_manifest.get("snapshot_id") != BASE_SNAPSHOT_ID:
        raise BuildError("overlay source snapshot_id mismatch")
    if str(overlay_manifest.get("source_manifest_sha256", "")).lower() != sha256(base_manifest_path).lower():
        raise BuildError("overlay is not bound to the packaged base manifest")
    accepted_overlay_hashes = {
        record.get("path"): record.get("sha256")
        for record in overlay_acceptance.get("files", []) if isinstance(record, dict)
    }
    for relative, actual in overlay_hashes.items():
        accepted = accepted_overlay_hashes.get((overlay_manifest_path.parent / relative).resolve().relative_to(ROOT.resolve()).as_posix())
        if not isinstance(accepted, str) or accepted.lower() != actual.lower():
            raise BuildError(f"overlay hash differs from independent acceptance: {relative}")
    content_binding = {
        "snapshot_id": SNAPSHOT_ID,
        "base_manifest_sha256": sha256(base_manifest_path),
        "overlay_manifest_sha256": sha256(overlay_manifest_path),
        "dataset_file_hashes": {
            "base-candidate-001": base_hashes,
            "privacy-overlay-rc2": overlay_hashes,
        },
    }
    assert_guard(guard)

    rc2_target = ROOT / RC2_DIR_REL
    handoff_target = ROOT / HANDOFF_REL
    rc2_target.parent.mkdir(parents=True, exist_ok=True)
    handoff_target.parent.mkdir(parents=True, exist_ok=True)
    rc2_staging = Path(tempfile.mkdtemp(prefix=".rc2-staging-", dir=rc2_target.parent))
    handoff_staging = Path(tempfile.mkdtemp(prefix=".handoff-staging-", dir=handoff_target.parent))
    try:
        preliminary_scan = scan_shared_tree(handoff_staging)
        if preliminary_scan["status"] != "PASS":
            raise BuildError(f"shared-file scan failed: {preliminary_scan['findings']}")
        report = acceptance_report(
            d2=d2, gate6=gate6, overlay_acceptance=overlay_acceptance,
            baseline=baseline, state_hash=state_hash, recovery=recovery,
            row_reconciliation=row_reconciliation, admin=admin, scan=preliminary_scan,
            regression=regression, protected_audit=protected_audit,
            content_binding=content_binding,
        )
        build_handoff_documents(
            handoff_staging, d2=d2, gate6=gate6, overlay_acceptance=overlay_acceptance,
            baseline=baseline, state_hash=state_hash, row_reconciliation=row_reconciliation,
            admin=admin, report=report,
        )
        final_handoff_scan = scan_shared_tree(handoff_staging)
        if final_handoff_scan["status"] != "PASS":
            raise BuildError(f"shared-file scan failed: {final_handoff_scan['findings']}")
        # Refresh the PII check evidence now that all shared files exist.
        report = acceptance_report(
            d2=d2, gate6=gate6, overlay_acceptance=overlay_acceptance,
            baseline=baseline, state_hash=state_hash, recovery=recovery,
            row_reconciliation=row_reconciliation, admin=admin, scan=final_handoff_scan,
            regression=regression, protected_audit=protected_audit,
            content_binding=content_binding,
        )
        write_json(rc2_staging / "acceptance_report.json", report)
        write_handoff_sha_manifest(handoff_staging)
        missing_sections = [
            f"{number}:{name}:{relative}"
            for number, name, files in HANDOFF_REQUIRED_CATEGORIES
            for relative in files
            if not (handoff_staging / relative).exists()
        ]
        if missing_sections:
            raise BuildError(f"section 8.3 handoff categories missing: {missing_sections}")

        read_entry = f"""# RADS V1.0 RC2 受控读取入口

- snapshot_id: `{SNAPSHOT_ID}`
- publication_status: `{PUBLICATION_STATUS}`
- acceptance_status: `{report['acceptance_status']}`
- base_snapshot: `{BASE_SNAPSHOT_ID}`（3114 个基础数据文件，不复制）
- overlay: `{OVERLAY_MANIFEST_REL}`（位于 RC2 目录外，按 overlay manifest 自身目录解析 file_hashes）

## 读取规则

先读基础快照，再用 overlay 覆盖分类输入；overlay 优先于基础旧版 classification_input。D2、地域、质量和就绪度规则保持候选状态。真实原文、原始数据库和受控对照样本不在本包中。

## 验证

```bash
export PYTHONNOUSERSITE=1
PYTHON='D:/Anaconda_envs/PulseWeave/python.exe'
"$PYTHON" -s -X utf8 _phase26_quality_closure/tools/rc2_reader.py --verify
"$PYTHON" -s -X utf8 _phase26_quality_closure/tools/rc2_reader.py --verify --deep
```

`--deep` 会真实计算基础 3114 文件及 overlay 文件的 SHA256。RC2 不修改 candidate-001/002/CURRENT，不构成生产发布或业务审批。
"""
        write_text(rc2_staging / "READ_ENTRY.md", read_entry)

        assets: list[dict[str, Any]] = [
            asset("base-candidate-001", "dataset_manifest", base_manifest_path, rc2_staging, snapshot_id=BASE_SNAPSHOT_ID, file_hashes=base_hashes),
            asset("privacy-overlay-rc2", "dataset_manifest", overlay_manifest_path, rc2_staging, snapshot_id=overlay_manifest.get("snapshot_id", "national-privacy-overlay-rc2"), file_hashes=overlay_hashes),
        ]
        assets.extend(reference_assets(rc2_staging))
        assets.extend([
            asset("statistical-admission-rules", "document", handoff_staging / "07_DENOMINATOR_STANDARD.md", rc2_staging),
            asset("data-version-identity-map", "document", handoff_staging / "01_DATA_STANDARD.md", rc2_staging),
        ])
        for path in sorted(handoff_staging.rglob("*")):
            if path.is_file():
                assets.append(asset(f"handoff-{path.relative_to(handoff_staging).as_posix().replace('/', '-')}", "document", path, rc2_staging))
        assets.append(asset("acceptance-report", "document", rc2_staging / "acceptance_report.json", rc2_staging))
        assets.append(asset("read-entry", "document", rc2_staging / "READ_ENTRY.md", rc2_staging))

        manifest = {
            "schema_version": "1.0",
            "snapshot_id": SNAPSHOT_ID,
            "publication_status": PUBLICATION_STATUS,
            "created_at_utc": utc_now(),
            "base_snapshot": {
                "snapshot_id": BASE_SNAPSHOT_ID,
                "asset_id": "base-candidate-001",
                "manifest_path": portable_relpath(base_manifest_path, rc2_staging),
                "counts": base_manifest.get("counts", {}),
                "file_hash_count": len(base_hashes),
                "verification": "rc2_reader.py --deep hashes every file_hashes entry relative to the base manifest parent",
            },
            "datasets": [
                {"name": "raw_source_reference", "asset_id": "source-registry", "role": "controlled_reference", "status": "REFERENCED_NOT_COPIED"},
                {"name": "standard_observations", "asset_id": "base-candidate-001", "role": "base", "status": "INHERITED"},
                {"name": "current_message_index", "asset_id": "base-candidate-001", "role": "identity_authority", "status": "INHERITED"},
                {"name": "history_versions", "asset_id": "base-candidate-001", "role": "base", "status": "INHERITED"},
                {"name": "classification_input", "asset_id": "privacy-overlay-rc2", "role": "overlay_replacement", "status": "CANDIDATE"},
                {"name": "d2_candidates_and_scenarios", "asset_id": "d2-acceptance", "role": "analytical_candidate", "status": "NO_AUTO_MERGE"},
                {"name": "reporting_geography", "asset_id": "admin-validation", "role": "candidate_master_data", "status": "PENDING_APPROVAL"},
                {"name": "quality_evidence", "asset_id": "quality-summary", "role": "quality_flags_and_summary", "status": "CANDIDATE"},
                {"name": "report_readiness", "asset_id": "readiness-matrix", "role": "pilot_readiness", "status": "CANDIDATE"},
            ],
            "overlay": {
                "asset_id": "privacy-overlay-rc2",
                "manifest_path": portable_relpath(overlay_manifest_path, rc2_staging),
                "precedence": "OVERRIDES_BASE_CLASSIFICATION_INPUT",
                "file_hash_base": "OVERLAY_MANIFEST_PARENT",
                "acceptance_asset_id": "overlay-acceptance",
                "status": "CANDIDATE_NOT_PUBLISHED",
            },
            "assets": assets,
            "read_policy": {
                "access": "CONTROLLED_INTERNAL_ONLY",
                "base_first_overlay_second": True,
                "raw_text_in_handoff": False,
                "raw_database_in_handoff": False,
                "real_text_requires_separate_authorization": True,
                "candidate_rules_require_approval": True,
                "current_pointer_modified": False,
                "production_publication": False,
                "deep_verification_command": "PYTHONNOUSERSITE=1 D:/Anaconda_envs/PulseWeave/python.exe -s -X utf8 _phase26_quality_closure/tools/rc2_reader.py --verify --deep",
            },
            "acceptance_status": report["acceptance_status"],
            "technical_acceptance_status": report["technical_acceptance_status"],
            "acceptance_report_asset_id": "acceptance-report",
            "approval_status": "pending_approval",
        }
        write_json(rc2_staging / "manifest.json", manifest)

        # Validate the staged manifest through the existing reader's resolver.
        sys.path.insert(0, str(ROOT / PHASE26 / "tools"))
        import rc2_reader  # type: ignore

        verification = rc2_reader.verify(rc2_staging / "manifest.json", deep=True)
        shared_scan = scan_shared_tree(rc2_staging)
        if shared_scan["status"] != "PASS":
            raise BuildError(f"RC2 shared-file scan failed: {shared_scan['findings']}")
        assert_guard(guard)
        if rc2_target.exists() or handoff_target.exists():
            raise BuildError("an output path appeared during build; refusing to overwrite")
        original_manifest = (rc2_staging / "manifest.json").read_bytes()
        staged_manifest_path = rc2_target / "manifest.json"
        os.replace(rc2_staging, rc2_target)
        try:
            os.replace(handoff_staging, handoff_target)
            committed_manifest = json.loads(staged_manifest_path.read_text(encoding="utf-8"))
            old_prefix = portable_relpath(handoff_staging, rc2_staging) + "/"
            new_prefix = portable_relpath(handoff_target, rc2_target) + "/"
            rebase_handoff_asset_paths(committed_manifest, old_prefix, new_prefix)
            write_json(staged_manifest_path, committed_manifest)
            verification = rc2_reader.verify(staged_manifest_path, deep=True)
        except Exception:
            if staged_manifest_path.exists():
                staged_manifest_path.write_bytes(original_manifest)
            if handoff_target.exists():
                os.replace(handoff_target, handoff_staging)
            if rc2_target.exists():
                os.replace(rc2_target, rc2_staging)
            raise
        return {
            "status": "BUILT_NOT_PUBLISHED",
            "snapshot_id": SNAPSHOT_ID,
            "manifest": relative_path(rc2_target / "manifest.json"),
            "handoff": relative_path(handoff_target),
            "acceptance_status": report["acceptance_status"],
            "base_files_hashed": len(base_hashes),
            "overlay_files_hashed": len(overlay_hashes),
            "reader_deep_verification": verification,
            "shared_scan": shared_scan,
        }
    finally:
        if rc2_staging.exists():
            shutil.rmtree(rc2_staging)
        if handoff_staging.exists():
            shutil.rmtree(handoff_staging)


def verify_existing() -> dict[str, Any]:
    manifest = ROOT / RC2_DIR_REL / "manifest.json"
    if not manifest.is_file():
        return {"status": "BLOCKED", "reason": "RC2_MANIFEST_MISSING", "path": RC2_DIR_REL + "/manifest.json"}
    sys.path.insert(0, str(ROOT / PHASE26 / "tools"))
    import rc2_reader  # type: ignore

    result = rc2_reader.verify(manifest, deep=True)
    handoff = ROOT / HANDOFF_REL
    missing = [
        f"{number}:{name}:{relative}"
        for number, name, files in HANDOFF_REQUIRED_CATEGORIES
        for relative in files
        if not (handoff / relative).exists()
    ]
    result["handoff_section_coverage"] = {
        "directory": HANDOFF_REL,
        "required": len(HANDOFF_REQUIRED_CATEGORIES),
        "missing": missing,
        "status": "PASS" if not missing else "FAIL",
    }
    if missing and result.get("status") == "PASS":
        result["status"] = "FAIL"
    return result


def main() -> int:
    parser = argparse.ArgumentParser(description="Build or verify the controlled RADS V1.0 RC2 composite candidate")
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--check", action="store_true", help="check hard prerequisites without writing or hashing national datasets")
    mode.add_argument("--verify", action="store_true", help="verify an existing RC2 manifest without rebuilding")
    args = parser.parse_args()
    try:
        if args.check:
            result = preflight()
            print(json.dumps(result, ensure_ascii=False, indent=2))
            return 0 if result["ready"] else 2
        if args.verify:
            result = verify_existing()
            print(json.dumps(result, ensure_ascii=False, indent=2))
            return 0 if result.get("status") == "PASS" else 2
        result = build()
        print(json.dumps(result, ensure_ascii=False, indent=2))
        return 0 if result.get("status") == "BUILT_NOT_PUBLISHED" else 2
    except (BuildError, OSError, ValueError) as exc:
        print(json.dumps({"status": "FAIL", "error": str(exc)}, ensure_ascii=False, indent=2))
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
