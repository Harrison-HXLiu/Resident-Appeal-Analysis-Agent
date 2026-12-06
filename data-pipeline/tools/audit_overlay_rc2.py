from __future__ import annotations

import csv
import hashlib
import json
import re
import sqlite3
import sys
import tempfile
from collections import Counter
from datetime import datetime, timezone
from pathlib import Path

import pyarrow.parquet as pq

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "national-agent" / "src"))
from national_agent.phase25.privacy_review import _independent_findings, _synthetic_metrics
from national_agent.phase2.privacy import redact_record

CLOSURE = ROOT / "_phase26_quality_closure"
NEW = CLOSURE / "overlay_rc2"
OLD_MANIFEST = ROOT / "warehouse" / "phase2_candidate" / "snapshots" / "rads-v1.0-candidate-001" / "manifest.json"
OLD = OLD_MANIFEST.parent
OUT = CLOSURE / "overlay_rc2_acceptance.json"
EXPECTED_COLUMNS = (
    "message_id", "content_hash", "title_masked", "content_masked", "city_code", "post_date",
    "ctype_raw", "schema_version", "cleaning_version", "classification_status", "reply_masked",
    "privacy_version", "classification_input_hash", "source_content_hash", "privacy_status",
)


def sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for block in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(block)
    return digest.hexdigest()


def manifest_files(directory: Path, manifest: dict) -> list[Path]:
    files = []
    for row in manifest["files"]:
        relative = Path(row["path"])
        path = (directory / relative).resolve()
        if relative.is_absolute() or ".." in relative.parts or not path.is_relative_to(directory.resolve()):
            raise ValueError(f"unsafe overlay manifest path: {relative}")
        if not path.is_file():
            raise FileNotFoundError(f"overlay dataset file not found: {relative}")
        files.append(path)
    return files


def masked_text_digest(row: dict) -> str:
    text = "\n".join(str(row.get(name) or "") for name in ("title_masked", "content_masked", "reply_masked"))
    return hashlib.sha256(text.encode("utf-8")).hexdigest()


def recomputed_input_hash(row: dict) -> str:
    payload = {
        "masked_text": {name: row.get(f"{name}_masked") or "" for name in ("title", "content", "reply")},
        "city_code": row.get("city_code"), "post_date": row.get("post_date"),
        "ctype_raw": row.get("ctype_raw"), "schema_version": row.get("schema_version"),
        "cleaning_version": row.get("cleaning_version"), "privacy_version": row.get("privacy_version"),
    }
    return hashlib.sha256(json.dumps(payload, ensure_ascii=False, sort_keys=True, default=str).encode("utf-8")).hexdigest()


MASK_TOKENS = {
    "phone": "[手机号已脱敏]",
    "landline": "[电话已脱敏]",
    "id_card": "[证件号码已脱敏]",
    "email": "[邮箱已脱敏]",
    "account": "[账户已脱敏]",
    "name": "[姓名已脱敏]",
    "address": "[详细地址已脱敏]",
}
PUBLIC_TERMS = re.compile(r"财政局|住建局|教育局|卫健委|人民医院|学校|社区|道路|大道|公路|政策|文号|万元|亿元|地铁|公交")
SENSITIVE_CONTEXT = re.compile(r"姓名|联系人|当事人|住址|地址|身份证|手机|电话|邮箱|账号|账户|银行卡")
URL_CONTEXT = re.compile(r"(?i)https?://|www\.")
REVIEW_SAMPLE_LIMIT = 1_000
REVIEW_SAMPLE_RATE = 0.002


def _review_reason(text: str, masked_categories: set[str]) -> str | None:
    if masked_categories and PUBLIC_TERMS.search(text):
        return "masked_text_with_public_terms_possible_overmask"
    if masked_categories:
        return "masked_complex_pii_manual_review"
    if SENSITIVE_CONTEXT.search(text):
        return "sensitive_context_without_known_mask"
    if URL_CONTEXT.search(text):
        return "url_parameter_review"
    return None


def _write_json(path: Path, payload: dict) -> None:
    path.write_text(json.dumps(payload, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")


def _write_privacy_artifacts(
    *, new: dict, old: dict, result: dict, old_privacy_versions: set[str],
    empty_counts: Counter, mask_counts: Counter, records_with_mask: int,
    review_candidates: list[dict], synthetic_metrics: dict,
) -> list[dict]:
    review_dir = CLOSURE / "privacy_review_candidates"
    review_dir.mkdir(parents=True, exist_ok=True)
    candidates_path = review_dir / "candidates.jsonl"
    with candidates_path.open("w", encoding="utf-8", newline="\n") as handle:
        for row in review_candidates:
            handle.write(json.dumps(row, ensure_ascii=False, sort_keys=True) + "\n")
    candidates_hash = sha256(candidates_path)
    if not old_privacy_versions:
        manifest_version = old.get("privacy_column_finalization", {}).get("rules_version")
        if manifest_version:
            old_privacy_versions = {str(manifest_version)}
    review_manifest = {
        "schema_version": "1.0",
        "generated_at_utc": result["generated_at_utc"],
        "status": "CONTROLLED_LOCAL_REVIEW_REQUIRED",
        "sample_limit": REVIEW_SAMPLE_LIMIT,
        "deterministic_hash_sample_rate": REVIEW_SAMPLE_RATE,
        "candidate_count": len(review_candidates),
        "contains_raw_text": False,
        "contains_masked_text": True,
        "shareable": False,
        "candidates_sha256": candidates_hash,
        "selection": "SHA256(message_id) prefix below threshold; first bounded candidates in overlay order",
        "limitations": ["复杂姓名和私人精确地址仍需人工或经授权本地NER复核", "候选不是准确率标注集"],
    }
    _write_json(review_dir / "manifest.json", review_manifest)
    (review_dir / "README.md").write_text(
        "# 隐私人工复核候选（受控本地）\n\n"
        "本目录仅含新版 overlay 的脱敏文本与复核原因，不含原文，不得进入可共享交接包。\n"
        "候选采用确定性哈希抽样，用于复杂 PII 与可能误伤的人工复核，不代表真实准确率。\n",
        encoding="utf-8",
    )

    diff_path = CLOSURE / "privacy_version_diff.csv"
    old_version = sorted(old_privacy_versions)[0] if len(old_privacy_versions) == 1 else "|".join(sorted(old_privacy_versions))
    with diff_path.open("w", encoding="utf-8-sig", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=[
            "old_privacy_version", "new_privacy_version", "old_rows", "new_rows",
            "missing_message_ids", "extra_message_ids", "source_content_hash_changed",
            "classification_input_hash_changed", "title_content_masked_text_changed",
            "nonempty_masked_text_blanked", "independent_rule_replay_rows",
            "independent_rule_replay_mismatches", "independent_rule_replay_missing",
        ])
        writer.writeheader()
        writer.writerow({
            "old_privacy_version": old_version,
            "new_privacy_version": new.get("privacy_version"),
            "old_rows": result["old_rows"], "new_rows": result["new_rows"],
            "missing_message_ids": result["missing_message_ids"],
            "extra_message_ids": result["extra_message_ids"],
            "source_content_hash_changed": result["source_content_hash_changed"],
            "classification_input_hash_changed": result["classification_input_hash_changed"],
            "title_content_masked_text_changed": result["title_content_masked_text_changed"],
            "nonempty_masked_text_blanked": result["nonempty_masked_text_blanked"],
            "independent_rule_replay_rows": result["independent_rule_replay_rows"],
            "independent_rule_replay_mismatches": result["independent_rule_replay_mismatches"],
            "independent_rule_replay_missing": result["independent_rule_replay_missing"],
        })

    manifest_copy = CLOSURE / "privacy_overlay_manifest.json"
    manifest_copy.write_text(json.dumps(new, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    environment_path = CLOSURE / "logs" / "environment_probe.json"
    environment = json.loads(environment_path.read_text(encoding="utf-8")) if environment_path.is_file() else None
    model_inventory_path = CLOSURE / "logs" / "local_model_inventory.json"
    model_inventory = json.loads(model_inventory_path.read_text(encoding="utf-8")) if model_inventory_path.is_file() else None
    quality = {
        "schema_version": "1.0",
        "generated_at_utc": result["generated_at_utc"],
        "status": result["status"],
        "scope": "全国当前且符合文本分析条件的classification_input全量overlay",
        "source_snapshot_id": old.get("snapshot_id"),
        "source_filter": new.get("source_filter"),
        "privacy_version": new.get("privacy_version"),
        "rows": {"old": result["old_rows"], "new": result["new_rows"], "expected": new.get("expected_rows")},
        "version_diff": {
            "old_privacy_versions": sorted(old_privacy_versions),
            "missing_message_ids": result["missing_message_ids"],
            "extra_message_ids": result["extra_message_ids"],
            "source_content_hash_changed": result["source_content_hash_changed"],
            "classification_input_hash_changed": result["classification_input_hash_changed"],
            "title_content_masked_text_changed": result["title_content_masked_text_changed"],
            "nonempty_masked_text_blanked": result["nonempty_masked_text_blanked"],
        },
        "text_accounting": {
            "null_or_empty_by_field": dict(sorted(empty_counts.items())),
            "records_with_known_mask_token": records_with_mask,
            "known_mask_token_hits_by_category": dict(sorted(mask_counts.items())),
        },
        "independent_rule_replay": {
            "rows": result["independent_rule_replay_rows"],
            "mismatches": result["independent_rule_replay_mismatches"],
            "missing": result["independent_rule_replay_missing"],
        },
        "persisted_privacy_scan": new.get("leak_scan", {}),
        "checks": result["checks"],
        "resources": {
            "source_shards_completed": result["source_shards_completed"],
            "source_row_group_tasks_completed": result["source_row_group_tasks_completed"],
            "source_shard_peak_working_set_bytes": result["source_shard_peak_working_set_bytes"],
            "execution_window": new.get("resources", {}).get("execution_window"),
        },
        "review_candidates": {"count": len(review_candidates), "path": "privacy_review_candidates", "shareable": False},
        "environment": environment,
        "local_model_inventory": model_inventory,
        "synthetic_regression": synthetic_metrics,
        "residual_risks": result["residual_risks"] + [
            "没有经人工确认标注，不声称真实脱敏准确率",
            "未验证经授权本地中文NER模型，复杂姓名和私人地址自动识别基准为NOT_RUN",
            "全量规则扫描通过不等于完全匿名化",
        ],
        "publication_status": result["publication_status"],
    }
    quality_path = CLOSURE / "privacy_quality_summary.json"
    _write_json(quality_path, quality)

    benchmark_path = CLOSURE / "LOCAL_MODEL_PRIVACY_BENCHMARK.md"
    benchmark_path.write_text(
        "# 本地模型隐私基准\n\n"
        "## 环境与模型检查\n"
        f"- 环境探针：`{json.dumps(environment, ensure_ascii=False)}`\n"
        f"- 本地模型清单：`{json.dumps(model_inventory, ensure_ascii=False)}`\n"
        "- 本地中文NER模型：未发现可验证的经授权模型与许可证证据，状态为 `NOT_RUN`。\n"
        "- 本地Embedding模型：未用于身份归并、删除或分类判断。\n"
        "- 禁止未经确认下载模型；本轮未下载、未调用外部API、未上传居民数据。\n\n"
        "## 已执行\n"
        f"- 确定性规则合成边界回归：{synthetic_metrics.get('cases')} 例，通过 {synthetic_metrics.get('passed')}，失败 {synthetic_metrics.get('failed')}。\n"
        f"- 全国独立规则重放：{result['independent_rule_replay_rows']} 行， mismatch {result['independent_rule_replay_mismatches']}，缺失 {result['independent_rule_replay_missing']}。\n\n"
        "## 未执行\n"
        "- 1,000条人工标注分层样本准确率：`NOT_RUN`（无人工确认标注）。\n"
        "- 10,000条NER吞吐量及CPU/GPU成本比较：`NOT_RUN`（无经授权本地NER模型）。\n"
        "- 规则与NER结合实验：`NOT_RUN`。\n\n"
        "## 结论\n"
        "继续使用确定性脱敏方案完成全量overlay。复杂姓名、私人精确地址及跨字段组合信息保留人工复核风险；不得把本报告解释为真实准确率或完全匿名化认证。\n",
        encoding="utf-8",
    )

    report_path = CLOSURE / "PRIVACY_OVERLAY_FINAL_REPORT.md"
    failed_checks = [name for name, passed in result["checks"].items() if not passed]
    report_path.write_text(
        "# 全国新版脱敏 Overlay 最终报告\n\n"
        f"- 审计状态：**{result['status']}**。\n"
        f"- 来源快照：`{old.get('snapshot_id')}`；过滤条件：`{new.get('source_filter')}`。\n"
        f"- 旧/新行数：{result['old_rows']} / {result['new_rows']}；缺失 {result['missing_message_ids']}，额外 {result['extra_message_ids']}。\n"
        f"- 源文本哈希变化：{result['source_content_hash_changed']}；分类输入哈希变化：{result['classification_input_hash_changed']}。\n"
        f"- 标题/正文脱敏文本变化：{result['title_content_masked_text_changed']}；非空文本被清空：{result['nonempty_masked_text_blanked']}。\n"
        f"- 独立规则重放：{result['independent_rule_replay_rows']} 行，mismatch {result['independent_rule_replay_mismatches']}，缺失 {result['independent_rule_replay_missing']}。\n"
        f"- 持久化独立PII信号记录：{result['independent_persisted_pii_records']}。\n"
        f"- 源分片/任务：{result['source_shards_completed']} / {result['source_row_group_tasks_completed']}；分片峰值工作集：{result['source_shard_peak_working_set_bytes']} bytes。\n"
        f"- 失败检查：{failed_checks or '无'}。\n"
        f"- 发布状态：`{result['publication_status']}`；CURRENT未切换。\n\n"
        "## 交付物\n"
        "- `privacy_overlay_manifest.json`\n"
        "- `privacy_version_diff.csv`\n"
        "- `privacy_quality_summary.json`\n"
        "- `privacy_review_candidates/`（受控本地，仅脱敏文本）\n"
        "- `LOCAL_MODEL_PRIVACY_BENCHMARK.md`\n"
        "- `PRIVACY_OVERLAY_FINAL_REPORT.md`\n\n"
        "## 残余风险与边界\n"
        "- 全量规则扫描通过不等于完全匿名化；复杂姓名、私人精确地址和跨字段组合信息仍需人工复核。\n"
        "- 没有人工确认标注，不声称真实脱敏准确率。\n"
        "- 未验证经授权本地中文NER模型，因此NER基准保持 `NOT_RUN`，未下载模型或上传居民数据。\n"
        "- 原文与脱敏对照样本不进入可共享交接包；本报告及候选目录不得直接对外共享。\n",
        encoding="utf-8",
    )
    artifacts = [manifest_copy, diff_path, quality_path, candidates_path, review_dir / "manifest.json", benchmark_path, report_path]
    artifacts.extend(path for path in (environment_path, model_inventory_path) if path.is_file())
    evidence_manifest = {
        "schema_version": "1.0",
        "generated_at_utc": result["generated_at_utc"],
        "status": result["status"],
        "overlay_acceptance": {"path": OUT.relative_to(ROOT).as_posix(), "bytes": OUT.stat().st_size, "sha256": sha256(OUT)},
        "artifacts": [
            {"path": path.relative_to(ROOT).as_posix(), "bytes": path.stat().st_size, "sha256": sha256(path)}
            for path in artifacts
        ],
        "controlled_local_only": ["privacy_review_candidates"],
    }
    _write_json(CLOSURE / "privacy_evidence_manifest.json", evidence_manifest)
    return artifacts


def main() -> None:
    new_dir = NEW
    new = json.loads((new_dir / "manifest.json").read_text(encoding="utf-8"))
    initial_new_manifest_hash = sha256(new_dir / "manifest.json")
    old = json.loads(OLD_MANIFEST.read_text(encoding="utf-8"))
    files = manifest_files(new_dir, new)
    old_files = [OLD / relative for relative in old["datasets"]["classification_input"]["paths"]]
    current_pointer = (ROOT / "warehouse" / "phase2_candidate" / "CURRENT").read_text(encoding="utf-8").strip()
    checks = {
        "new_overlay_exists": new_dir.is_dir(),
        "current_pointer_actually_unchanged": current_pointer == "snapshots/rads-v1.0-candidate-001",
        "built_verified": new.get("handoff_status") == "BUILT_VERIFIED",
        "required_privacy_version": new.get("privacy_version") == "phase2-privacy-v0.2.1-candidate",
        "source_file_isolation_enforced": new.get("resources", {}).get("execution_window", {}).get("isolate_overlay_source_files") is True,
        "not_published": new.get("publication_status") == "NOT_PUBLISHED" and new.get("current_pointer_changed") is False,
        "expected_row_count": new.get("rows_written") == new.get("expected_rows") == 4_582_432,
        "verification_all_true": bool(new.get("verification")) and all(new["verification"].values()),
        "key_reconciliation_zero": new.get("key_reconciliation", {}).get("all_zero") is True,
        "persisted_full_scan": new.get("leak_scan", {}).get("persisted_rows_scanned") == new.get("rows_written"),
        "persisted_pii_zero": new.get("leak_scan", {}).get("persisted_records_with_independent_pii_signals") == 0,
        "reply_pii_zero": new.get("leak_scan", {}).get("records_with_residual_high_confidence_pii") == 0,
        "resource_workers_one": new.get("resources", {}).get("workers") == 1 and new.get("resources", {}).get("use_threads") is False,
        "execution_window_present": bool(new.get("resources", {}).get("execution_window")),
    }
    shard_peaks = []
    shard_peaks_valid = True
    observed_tasks = Counter()
    source_shard_peaks: dict[str, int] = {}
    monitor_timestamps = []
    monitor_path = new_dir / "resource_monitor.jsonl"
    with monitor_path.open(encoding="utf-8") as monitor_handle:
        for line in monitor_handle:
            event = json.loads(line)
            if event.get("event") == "overlay_shard_complete":
                peak = event.get("peak_working_set_bytes")
                shard_peaks.append(peak)
                shard_peaks_valid = shard_peaks_valid and isinstance(peak, int) and not isinstance(peak, bool) and 0 <= peak <= 1024**3
                source = event.get("source_file")
                if isinstance(source, str):
                    source_shard_peaks[source] = max(source_shard_peaks.get(source, 0), peak or 0)
                    observed_tasks[(source, event.get("source_row_group"))] += 1
            if event.get("checked_at_utc"):
                monitor_timestamps.append(datetime.fromisoformat(event["checked_at_utc"]))
    execution_window = new.get("resources", {}).get("execution_window", {})
    deadline = datetime.fromisoformat(str(execution_window.get("deadline")).replace("Z", "+00:00"))
    created_at = datetime.fromisoformat(str(new.get("created_at_utc")).replace("Z", "+00:00"))
    checks["all_monitor_events_within_deadline"] = bool(monitor_timestamps) and all(value <= deadline for value in monitor_timestamps)
    checks["overlay_completed_within_deadline"] = created_at <= deadline
    checks["manifest_written_within_deadline"] = datetime.fromtimestamp((new_dir / "manifest.json").stat().st_mtime, timezone.utc) <= deadline
    checks["all_881_source_shards_completed"] = len(source_shard_peaks) == 881
    checks["source_shard_peaks_within_1gib"] = bool(shard_peaks) and shard_peaks_valid
    pre_scan_hashes = {record["path"]: sha256(new_dir / record["path"]) for record in new.get("files", [])}
    declared_paths = {record["path"] for record in new.get("files", [])}
    actual_paths = {path.relative_to(new_dir).as_posix() for path in new_dir.rglob("*.parquet") if path.is_file()}
    checks["declared_and_actual_file_sets_equal"] = declared_paths == actual_paths
    old_manifest_hash = sha256(OLD_MANIFEST)
    checks["source_snapshot_binding"] = new.get("snapshot_id") == old.get("snapshot_id") and str(new.get("source_manifest_sha256", "")).lower() == old_manifest_hash
    old_records = {
        record["path"]: record
        for record in old.get("files", [])
        if isinstance(record, dict) and isinstance(record.get("path"), str)
    }
    old_file_integrity = set(old["datasets"]["classification_input"]["paths"]) <= set(old_records)
    old_scan_hashes = {}
    for relative in old["datasets"]["classification_input"]["paths"]:
        record = old_records.get(relative)
        path = (OLD / relative).resolve()
        if (
            record is None
            or Path(relative).is_absolute()
            or ".." in Path(relative).parts
            or not path.is_relative_to(OLD.resolve())
            or not path.is_file()
            or path.stat().st_size != record.get("bytes")
            or sha256(path) != str(record.get("sha256", "")).lower()
        ):
            old_file_integrity = False
        else:
            old_scan_hashes[relative] = sha256(path)
    checks["baseline_classification_input_files_authenticated"] = old_file_integrity
    if not old_file_integrity:
        raise RuntimeError("baseline classification input failed manifest authentication")
    actual_rows = 0
    schemas = set()
    hashes_valid = True
    privacy_versions = set()
    old_privacy_versions = set()
    empty_counts = Counter()
    mask_counts = Counter()
    records_with_mask = 0
    review_candidates: list[dict] = []
    file_integrity_valid = len(files) == len(new.get("files", [])) and bool(files)
    persisted_pii_records = 0
    source_hash_mismatches = 0
    input_hash_mismatches = 0
    nonempty_text_blanked = 0
    for record in new.get("files", []):
        relative = Path(record["path"])
        path = (new_dir / relative).resolve()
        if relative.is_absolute() or ".." in relative.parts or not path.is_relative_to(new_dir.resolve()):
            raise ValueError(f"unsafe overlay manifest path: {relative}")
        if not path.is_file() or path.stat().st_size != record.get("bytes") or sha256(path) != record.get("sha256"):
            file_integrity_valid = False
    for path in files:
        parquet = pq.ParquetFile(path)
        actual_rows += parquet.metadata.num_rows
        schemas.add(tuple(parquet.schema_arrow.names))
        for batch in parquet.iter_batches(batch_size=8192, columns=["message_id", "content_hash", "classification_input_hash", "source_content_hash", "privacy_version", "title_masked", "content_masked", "reply_masked", "ctype_raw", "city_code", "post_date", "schema_version", "cleaning_version"], use_threads=False):
            for row in batch.to_pylist():
                source_hash_mismatches += row.get("source_content_hash") != row.get("content_hash")
                expected_input_hash = recomputed_input_hash(row)
                input_hash_mismatches += row.get("classification_input_hash") != expected_input_hash
                for field in ("classification_input_hash", "source_content_hash"):
                    value = row.get(field) or ""
                    if len(value) != 64 or any(char not in "0123456789abcdef" for char in value):
                        hashes_valid = False
                privacy_versions.add(row.get("privacy_version"))
                text = "\n".join(str(row.get(name) or "") for name in ("title_masked", "content_masked", "reply_masked", "ctype_raw"))
                persisted_pii_records += bool(_independent_findings(text))
                for field in ("title_masked", "content_masked", "reply_masked"):
                    if not str(row.get(field) or "").strip():
                        empty_counts[field] += 1
                masked_categories = {category for category, token in MASK_TOKENS.items() if token in text}
                if masked_categories:
                    records_with_mask += 1
                    mask_counts.update(masked_categories)
                reason = _review_reason(text, masked_categories)
                if reason is not None and len(review_candidates) < REVIEW_SAMPLE_LIMIT:
                    score = int(hashlib.sha256(str(row.get("message_id")).encode("utf-8")).hexdigest()[:8], 16) / 2**32
                    if score < REVIEW_SAMPLE_RATE:
                        review_candidates.append({
                            "message_id": row.get("message_id"),
                            "city_code": row.get("city_code"),
                            "post_date": row.get("post_date"),
                            "ctype_raw": row.get("ctype_raw"),
                            "reason": reason,
                            "masked_categories": sorted(masked_categories),
                            "title_masked": row.get("title_masked") or "",
                            "content_masked": row.get("content_masked") or "",
                            "reply_masked": row.get("reply_masked") or "",
                        })
    checks["manifest_file_hashes_and_bytes_match"] = file_integrity_valid
    checks["independent_persisted_pii_scan_zero"] = persisted_pii_records == 0
    checks["all_files_15_column_schema"] = schemas == {EXPECTED_COLUMNS}
    checks["actual_rows_match_manifest"] = actual_rows == new.get("rows_written")
    checks["dual_hashes_well_formed"] = hashes_valid
    checks["classification_input_hash_recomputed_for_every_row"] = input_hash_mismatches == 0
    checks["source_content_hash_equals_row_content_hash"] = source_hash_mismatches == 0
    checks["privacy_version_consistent"] = len(privacy_versions) == 1 and new.get("privacy_version") in privacy_versions

    with tempfile.TemporaryDirectory(prefix="overlay-diff-") as temp:
        db = sqlite3.connect(str(Path(temp) / "identities.sqlite"))
        db.execute("PRAGMA journal_mode=OFF")
        db.execute("PRAGMA synchronous=OFF")
        db.execute("CREATE TABLE replay (message_id TEXT PRIMARY KEY, text_digest TEXT NOT NULL) WITHOUT ROWID")
        db.execute("CREATE TABLE old (message_id TEXT PRIMARY KEY, content_hash TEXT, input_hash TEXT, text_digest TEXT, old_nonempty INTEGER)")
        db.execute("CREATE TABLE new (message_id TEXT PRIMARY KEY, content_hash TEXT, input_hash TEXT, text_digest TEXT, new_nonempty INTEGER, all_text_digest TEXT)")
        old_rows = 0
        replay_rows = 0
        expected_tasks = Counter()
        standard_dir = OLD
        for relative in old["datasets"]["standard_observations"]["paths"]:
            path = (standard_dir / relative).resolve()
            if not path.is_relative_to(standard_dir.resolve()) or not path.is_file():
                raise RuntimeError("standard observation path is unsafe or missing")
            parquet = pq.ParquetFile(path)
            if parquet.metadata.num_rows > 100_000:
                expected_tasks.update({(path.name, row_group): 1 for row_group in range(parquet.metadata.num_row_groups)})
            else:
                expected_tasks[(path.name, None)] = 1
            columns = ["message_id", "title", "content", "reply", "is_current", "valid_for_text_analysis"]
            for batch in parquet.iter_batches(batch_size=2048, columns=columns, use_threads=False):
                values = []
                for row in batch.to_pylist():
                    if not row.get("is_current") or not row.get("valid_for_text_analysis"):
                        continue
                    masked, _ = redact_record({name: row.get(name) for name in ("title", "content", "reply")})
                    values.append((str(row["message_id"]), masked_text_digest(masked)))
                db.executemany("INSERT INTO replay VALUES (?,?)", values)
                replay_rows += len(values)
                del batch, values
            parquet.close()
            db.commit()
        for path in old_files:
            parquet = pq.ParquetFile(path)
            names = set(parquet.schema_arrow.names)
            input_hash = "classification_input_hash" if "classification_input_hash" in names else None
            selected = ["message_id", "content_hash", "title_masked", "content_masked"] + ([input_hash] if input_hash else [])
            if "privacy_version" in names:
                selected.append("privacy_version")
            for batch in parquet.iter_batches(batch_size=8192, columns=selected, use_threads=False):
                values = []
                for row in batch.to_pylist():
                    if row.get("privacy_version"):
                        old_privacy_versions.add(str(row["privacy_version"]))
                    text = str(row.get("title_masked") or "") + "\n" + str(row.get("content_masked") or "")
                    values.append((str(row["message_id"]), row.get("content_hash"), row.get(input_hash) if input_hash else None,
                                   hashlib.sha256(text.encode("utf-8")).hexdigest(), int(bool(text.strip()))))
                db.executemany("INSERT INTO old VALUES (?,?,?,?,?)", values)
                old_rows += len(values)
        for path in files:
            parquet = pq.ParquetFile(path)
            for batch in parquet.iter_batches(batch_size=8192, columns=["message_id", "content_hash", "classification_input_hash", "title_masked", "content_masked", "reply_masked"], use_threads=False):
                values = []
                for row in batch.to_pylist():
                    text = str(row.get("title_masked") or "") + "\n" + str(row.get("content_masked") or "")
                    values.append((str(row["message_id"]), row.get("content_hash"), row.get("classification_input_hash"),
                                   hashlib.sha256(text.encode("utf-8")).hexdigest(), int(bool(text.strip())), masked_text_digest(row)))
                db.executemany("INSERT INTO new VALUES (?,?,?,?,?,?)", values)
        db.commit()
        missing = db.execute("SELECT count(*) FROM old o LEFT JOIN new n USING(message_id) WHERE n.message_id IS NULL").fetchone()[0]
        extra = db.execute("SELECT count(*) FROM new n LEFT JOIN old o USING(message_id) WHERE o.message_id IS NULL").fetchone()[0]
        content_changed = db.execute("SELECT count(*) FROM old o JOIN new n USING(message_id) WHERE o.content_hash IS NOT n.content_hash").fetchone()[0]
        input_changed = db.execute("SELECT count(*) FROM old o JOIN new n USING(message_id) WHERE o.input_hash IS NOT n.input_hash").fetchone()[0]
        text_changed = db.execute("SELECT count(*) FROM old o JOIN new n USING(message_id) WHERE o.text_digest IS NOT n.text_digest").fetchone()[0]
        nonempty_text_blanked = db.execute("SELECT count(*) FROM old o JOIN new n USING(message_id) WHERE o.old_nonempty=1 AND n.new_nonempty=0").fetchone()[0]
        replay_mismatches = db.execute("SELECT count(*) FROM replay r JOIN new n USING(message_id) WHERE r.text_digest IS NOT n.all_text_digest").fetchone()[0]
        replay_missing = db.execute("SELECT count(*) FROM new n LEFT JOIN replay r USING(message_id) WHERE r.message_id IS NULL").fetchone()[0]
        db.close()
    checks.update({
        "baseline_classification_input_exists": OLD_MANIFEST.is_file(),
        "message_key_sets_equal": missing == 0 and extra == 0,
        "source_content_hash_unchanged": content_changed == 0,
        "classification_input_hash_changed_for_all_rows": old_rows == actual_rows and input_changed == actual_rows,
        "privacy_upgrade_changes_nonempty_masked_text": text_changed > 0,
        "nonempty_masked_text_not_blanked": nonempty_text_blanked == 0,
        "masked_text_matches_independent_rule_replay": replay_rows == actual_rows and replay_missing == 0 and replay_mismatches == 0,
        "current_pointer_unchanged_after_full_scan": (ROOT / "warehouse" / "phase2_candidate" / "CURRENT").read_text(encoding="utf-8").strip() == "snapshots/rads-v1.0-candidate-001",
        "every_expected_source_row_group_task_completed_exactly_once": observed_tasks == expected_tasks,
    })
    post_scan_hashes = {record["path"]: sha256(new_dir / record["path"]) for record in new.get("files", [])}
    checks["scanned_bytes_identical_to_accepted_bytes"] = pre_scan_hashes == post_scan_hashes
    if not checks["scanned_bytes_identical_to_accepted_bytes"]:
        raise RuntimeError("overlay files changed between scan and acceptance hashing")
    artifacts = [{"path": path.relative_to(ROOT).as_posix(), "bytes": path.stat().st_size, "sha256": post_scan_hashes[path.relative_to(new_dir).as_posix()]} for path in files]
    manifest_hash_before = initial_new_manifest_hash
    manifest_hash_after = sha256(new_dir / "manifest.json")
    checks["manifest_stable_during_audit"] = manifest_hash_before == manifest_hash_after
    artifacts.insert(0, {"path": (new_dir / "manifest.json").relative_to(ROOT).as_posix(), "sha256": manifest_hash_after, "bytes": (new_dir / "manifest.json").stat().st_size})
    checks["baseline_manifest_stable_during_audit"] = old_manifest_hash == sha256(OLD_MANIFEST)
    checks["baseline_scanned_bytes_identical_to_authenticated_bytes"] = old_scan_hashes == {
        relative: sha256((OLD / relative).resolve())
        for relative in old["datasets"]["classification_input"]["paths"]
    }
    result = {
        "schema_version": "1.0", "generated_at_utc": datetime.now(timezone.utc).isoformat(),
        "status": "PASS" if all(checks.values()) else "FAILED", "checks": checks,
        "old_rows": old_rows, "new_rows": actual_rows, "missing_message_ids": missing, "extra_message_ids": extra,
        "source_content_hash_changed": content_changed, "classification_input_hash_changed": input_changed,
        "title_content_masked_text_changed": text_changed,
        "independent_rule_replay_rows": replay_rows,
        "independent_rule_replay_mismatches": replay_mismatches,
        "independent_rule_replay_missing": replay_missing,
        "comparison_baseline": "candidate-001 classification_input; no prior full overlay existed",
        "privacy_versions": sorted(privacy_versions), "independent_persisted_pii_records": persisted_pii_records,
        "source_shards_completed": len(source_shard_peaks),
        "source_row_group_tasks_completed": len(shard_peaks),
        "source_shard_peak_working_set_bytes": max(source_shard_peaks.values(), default=None),
        "files": artifacts,
        "residual_risks": ["deterministic masking is not a case-level privacy certification", "complex names/private addresses require controlled review"],
        "publication_status": "NOT_PUBLISHED",
    }
    synthetic_metrics = _synthetic_metrics()
    OUT.write_text(json.dumps(result, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    _write_privacy_artifacts(
        new=new, old=old, result=result, old_privacy_versions=old_privacy_versions,
        empty_counts=empty_counts, mask_counts=mask_counts, records_with_mask=records_with_mask,
        review_candidates=review_candidates, synthetic_metrics=synthetic_metrics,
    )
    print(json.dumps({"status": result["status"], "checks": checks, "old_rows": old_rows, "new_rows": actual_rows}, ensure_ascii=False))
    if result["status"] != "PASS":
        raise SystemExit(1)


if __name__ == "__main__":
    main()
