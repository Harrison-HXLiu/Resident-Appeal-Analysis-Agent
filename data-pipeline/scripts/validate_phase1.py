from __future__ import annotations

import argparse
import csv
import hashlib
import json
import os
import re
import subprocess
from pathlib import Path
from typing import Any

import jsonschema
import pyarrow.parquet as pq

REQUIRED = [
    "_phase1_evidence/PHASE1_MASTER_REPORT.md",
    "_phase1_evidence/BASELINE_AND_UPSTREAM_REVIEW.md",
    "_phase1_evidence/upstream/UPSTREAM_REVIEW.md",
    "_phase1_evidence/upstream/upstream_reuse_matrix.csv",
    "_phase1_evidence/baseline/phase0_baseline_review.json",
    "_phase1_evidence/pipeline/run_summary.json",
    "_phase1_evidence/pipeline/final_validation_summary.json",
    "_phase1_evidence/pipeline/input_output_reconciliation.json",
    "_phase1_evidence/pipeline/file_reconciliation.csv",
    "_phase1_evidence/pipeline/backup_exclusion.json",
    "_phase1_evidence/pipeline/manifest_update_explanation.json",
    "_phase1_evidence/environment/user_gpu_verification.json",
    "_phase1_evidence/code_audit/FINAL_CODE_AUDIT.md",
    "_phase1_evidence/pipeline/idempotency_validation.json",
    "_phase1_evidence/pipeline/recovery_validation.json",
    "_phase1_evidence/classification/CLASSIFICATION_BENCHMARK_REPORT.md",
    "_phase1_evidence/classification/dataset_manifest.json",
    "_phase1_evidence/classification/throughput_benchmark.json",
    "_phase1_evidence/collection/UPDATE_PIPELINE_REPORT.md",
    "_phase1_evidence/api/API.md",
    "_phase1_evidence/api/schema_validation.json",
    "warehouse/manifests/raw_file_sha256.csv",
    "warehouse/manifests/source_file_registry.csv",
    "warehouse/manifests/platform_registry.csv",
    "warehouse/manifests/city_registry.csv",
    "warehouse/manifests/department_registry.csv",
    "warehouse/manifests/source_city_mapping.csv",
    "warehouse/manifests/mapping_conflicts.csv",
    "warehouse/manifests/mapping_review_queue.csv",
    "warehouse/releases/classification_pilot/dataset_manifest.json",
    "warehouse/releases/classification_pilot/throughput_benchmark.json",
    "national-agent/configs/taxonomy.yaml",
    "national-agent/configs/adapters.yaml",
    "national-agent/UPSTREAM_NOTICE.md",
]
PATTERNS = {
    "phone": re.compile(r"(?<![A-Za-z0-9_])1[3-9]\d{9}(?![A-Za-z0-9_])"),
    "id_card": re.compile(r"(?<![A-Za-z0-9_])\d{17}[\dXx](?![A-Za-z0-9_])"),
    "email": re.compile(r"[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}"),
    "landline": re.compile(r"(?<![A-Za-z0-9_])0\d{2,3}[ -]?\d{7,8}(?![A-Za-z0-9_])"),
}
LONG_HEX_RE = re.compile(r"(?<![A-Za-z0-9])[0-9a-f]{32,}(?![A-Za-z0-9])", re.IGNORECASE)
STRUCTURAL_NUMBER_RE = re.compile(r'^\s*"[^"]*(?:bytes|count|rows|records|seconds|rps|rss|memory|disk)[^"]*":\s*\d+,?\s*$', re.IGNORECASE)
SYNTHETIC_EVIDENCE_PREFIXES = (
    "_phase1_evidence/tests/",
    "_phase1_evidence/upstream/upstream_test_results.json",
    "_phase1_evidence/classification/pytest_output.txt",
    "_phase1_evidence/classification/test_results.json",
)


def read_json(path: Path) -> Any:
    return json.loads(path.read_text(encoding="utf-8-sig"))


def sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        while chunk := handle.read(4 * 1024 * 1024):
            digest.update(chunk)
    return digest.hexdigest()


def parquet_summary(path: Path, required_fields: set[str] | None = None) -> dict:
    files = sorted(path.rglob("*.parquet"))
    rows = 0
    bytes_ = 0
    schema_errors: list[str] = []
    for p in files:
        parquet = pq.ParquetFile(p)
        rows += parquet.metadata.num_rows
        bytes_ += p.stat().st_size
        if required_fields:
            missing = sorted(required_fields - set(parquet.schema_arrow.names))
            if missing:
                schema_errors.append(f"{p.name}:{missing}")
    return {"files": len(files), "rows": rows, "bytes": bytes_, "schema_errors": schema_errors}


def directory_stats(path: Path) -> dict:
    files = 0
    bytes_ = 0
    for p in path.rglob("*"):
        if p.is_file():
            files += 1
            bytes_ += p.stat().st_size
    return {"files": files, "bytes": bytes_}


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--root", default=os.getenv("RADS_PROJECT_ROOT", str(Path(__file__).resolve().parents[2])))
    args = ap.parse_args()
    root = Path(args.root)
    result: dict[str, Any] = {"required_files": {}, "parquet": {}, "sensitive_pattern_hits": [], "errors": []}
    for rel in REQUIRED:
        result["required_files"][rel] = (root / rel).is_file()
    for rel in ("warehouse/bronze", "warehouse/silver", "warehouse/enriched", "warehouse/gold", "warehouse/releases"):
        try:
            required = None
            if rel == "warehouse/silver":
                required = {"record_id", "message_id", "source_observation_id", "source_file_id", "platform_key", "source_city_code", "source_city_name", "message_date", "reply_date", "title", "body", "reply_body", "department", "raw_category", "content_hash", "identity_key", "original_link_raw", "version_no", "dedupe_reason", "mapping_version", "pipeline_version", "quality_flags"}
            result["parquet"][rel] = parquet_summary(root / rel, required)
        except Exception as e:
            result["errors"].append(f"{rel}: {type(e).__name__}: {e}")
    try:
        result["raw_data_stats"] = directory_stats(root / "data")
        result["raw_data_stats"]["expected_files"] = 11345
        result["raw_data_stats"]["expected_bytes"] = 4466827379
        result["raw_data_stats"]["matches_phase0"] = result["raw_data_stats"]["files"] == 11345 and result["raw_data_stats"]["bytes"] == 4466827379
        if not result["raw_data_stats"]["matches_phase0"]:
            result["errors"].append("raw data file count or byte total differs from Phase 0")
        with (root / "warehouse/manifests/raw_file_sha256.csv").open(encoding="utf-8-sig", newline="") as handle:
            raw_rows = list(csv.DictReader(handle))
        result["raw_manifest"] = {
            "rows": len(raw_rows),
            "unique_paths": len({r["relative_path"] for r in raw_rows}),
            "formal_files": sum(r["in_formal_processing_scope"].lower() == "true" for r in raw_rows),
            "bytes": sum(int(r["size_bytes"]) for r in raw_rows),
            "all_sha256_valid": all(re.fullmatch(r"[0-9a-f]{64}", r["sha256"]) for r in raw_rows),
            "manifest_sha256": hashlib.sha256((root / "warehouse/manifests/raw_file_sha256.csv").read_bytes()).hexdigest(),
        }
        missing: list[str] = []
        mismatched: list[str] = []
        for row in raw_rows:
            path = root / row["relative_path"]
            if not path.is_file():
                missing.append(row["relative_path"])
            elif sha256_file(path) != row["sha256"]:
                mismatched.append(row["relative_path"])
        result["raw_manifest"].update({
            "independently_rehashed_files": len(raw_rows) - len(missing),
            "missing_files": missing,
            "sha256_mismatches": mismatched,
            "all_raw_hashes_match": not missing and not mismatched,
        })
        if missing or mismatched:
            result["errors"].append("raw source integrity failure: missing or SHA256-mismatched files")
    except Exception as e:
        result["errors"].append(f"raw baseline: {type(e).__name__}: {e}")
    try:
        dataset = read_json(root / "warehouse/releases/classification_pilot/dataset_manifest.json")
        throughput = read_json(root / "warehouse/releases/classification_pilot/throughput_benchmark.json")
        result["classification"] = {
            "dataset_keys": sorted(dataset),
            "throughput_keys": sorted(throughput),
            "accuracy_claimed": throughput.get("accuracy_claimed"),
            "backends": [b.get("backend") for b in throughput.get("backends", [])],
            "input_scope": dataset.get("input_scope"),
            "rows": dataset.get("rows"),
            "review_candidates_actual_rows": dataset.get("review_candidates_actual_rows"),
        }
        if throughput.get("accuracy_claimed") is not False:
            result["errors"].append("classification throughput must set accuracy_claimed=false")
        if dataset.get("input_scope") != "pipeline_full":
            result["errors"].append("classification dataset must use pipeline_full scope")
        if not 2000 <= int(dataset.get("candidate_rows_after_content_dedupe", 0)) <= 3000:
            result["errors"].append("classification pilot must contain 2000-3000 candidates")
        if not 300 <= int(dataset.get("review_candidates_actual_rows", 0)) <= 500:
            result["errors"].append("review candidates must contain 300-500 rows")
        for overlap_map in (dataset.get("identity_group_overlaps", {}), dataset.get("content_hash_overlap_check", {})):
            if any(int(value) != 0 for value in overlap_map.values()):
                result["errors"].append("classification split leakage detected")
        backend_types = {b.get("backend_type") for b in throughput.get("backends", [])}
        if not {"rule", "tfidf"}.issubset(backend_types):
            result["errors"].append("throughput must include rule and tfidf backends")
        for backend in throughput.get("backends", []):
            for size in (10000, 100000):
                if not any(m.get("requested_rows") == size and m.get("status") == "measured" and m.get("actual_rows") == size for m in backend.get("measurements", [])):
                    result["errors"].append(f"missing measured {size}-row throughput for {backend.get('backend')}")
    except Exception as e:
        result["errors"].append(f"classification evidence: {type(e).__name__}: {e}")
    try:
        release_index_schema = pq.ParquetFile(root / "warehouse/releases/current_message_index.parquet").schema_arrow
        result["release_index_columns"] = release_index_schema.names
        forbidden = {"title", "body", "reply_body", "source_file_path"}
        leaked = sorted(forbidden.intersection(release_index_schema.names))
        result["release_index_forbidden_columns"] = leaked
        if leaked:
            result["errors"].append("release index must not contain raw text or source paths")
    except Exception as e:
        result["errors"].append(f"release index schema: {type(e).__name__}: {e}")
    try:
        pairs = {"city_report_descriptive.json": "city_report_schema.json", "map_index.json": "map_index_schema.json"}
        api_build = read_json(root / "_phase1_evidence/api/build_summary.json")
        if api_build.get("counts", {}).get("unavailable_reports", 0) > 0:
            pairs["city_report_unavailable.json"] = "city_report_schema.json"
        result["api_schema_validation"] = {}
        for example, schema_name in pairs.items():
            data = read_json(root / "_phase1_evidence/api/examples" / example)
            schema = read_json(root / "_phase1_evidence/api/contracts" / schema_name)
            jsonschema.validate(data, schema)
            result["api_schema_validation"][example] = "passed"
    except Exception as e:
        result["errors"].append(f"api schema: {type(e).__name__}: {e}")
    evidence = root / "_phase1_evidence"
    for p in evidence.rglob("*"):
        if not p.is_file() or p.suffix.lower() not in {".md", ".json", ".csv", ".txt", ".yaml", ".yml"}:
            continue
        rel = p.relative_to(root).as_posix()
        if rel.startswith(SYNTHETIC_EVIDENCE_PREFIXES):
            continue
        try:
            text = p.read_text(encoding="utf-8-sig")
        except Exception:
            continue
        for line_no, line in enumerate(text.splitlines(), 1):
            if STRUCTURAL_NUMBER_RE.match(line):
                continue
            scan_line = LONG_HEX_RE.sub("", line)
            for name, pattern in PATTERNS.items():
                for m in pattern.finditer(scan_line):
                    result["sensitive_pattern_hits"].append({"file": rel, "pattern": name, "line": line_no})
    repo = root / "national-agent"
    try:
        tracked = subprocess.run(["git", "-C", str(repo), "ls-files"], capture_output=True, text=True, check=True).stdout.splitlines()
        bad = [p for p in tracked if re.search(r"(^|/)(data|warehouse|instance|uploads|models|weights)/|\.(db|sqlite|sqlite3|env|log|parquet|xlsx|jsonl)$", p, re.I)]
        result["git_tracked_sensitive_paths"] = bad
        result["git_head"] = subprocess.run(["git", "-C", str(repo), "rev-parse", "HEAD"], capture_output=True, text=True, check=True).stdout.strip()
        result["git_status"] = subprocess.run(["git", "-C", str(repo), "status", "--short"], capture_output=True, text=True, check=True).stdout.splitlines()
        diff_check = subprocess.run(["git", "-C", str(repo), "diff", "--check"], capture_output=True, text=True)
        result["git_diff_check"] = {"returncode": diff_check.returncode, "output": diff_check.stdout + diff_check.stderr}
    except Exception as e:
        result["errors"].append(f"git: {type(e).__name__}: {e}")
    result["all_required_present"] = all(result["required_files"].values())
    invocation = read_json(root / "_phase1_evidence/pipeline/full_run_invocation.json")
    backup_exclusion = read_json(root / "_phase1_evidence/pipeline/backup_exclusion.json")
    result["pipeline_invocation"] = invocation
    result["backup_exclusion"] = backup_exclusion
    if invocation.get("pipeline_version") != "phase1-v0.5":
        result["errors"].append("final full run must use pipeline_version phase1-v0.5")
    if invocation.get("link_semantics_version") != "tracking-param-filter-stable-identity-v1":
        result["errors"].append("final full run must use stable link semantics")
    if invocation.get("formal_scope", {}).get("formal_files") != 886:
        result["errors"].append("final full run must select 886 formal files")
    if invocation.get("formal_scope", {}).get("formal_expected_records") != 5306866:
        result["errors"].append("final full run must expect 5306866 formal records")
    if backup_exclusion.get("excluded_files") != 2 or backup_exclusion.get("excluded_expected_records") != 192615:
        result["errors"].append("backup exclusion evidence is incomplete")
    final_summary = read_json(root / "_phase1_evidence/pipeline/final_validation_summary.json")
    if final_summary.get("pipeline_version") != "phase1-v0.5" or final_summary.get("status") == "superseded":
        result["errors"].append("final pipeline summary must be current v0.5")
    result["warehouse_tmp_files"] = [str(p.relative_to(root)) for p in (root / "warehouse").rglob("*.tmp")]
    result["no_sensitive_patterns"] = not result["sensitive_pattern_hits"]
    result["no_tracked_sensitive_paths"] = not result.get("git_tracked_sensitive_paths")
    result["ok"] = result["all_required_present"] and result["no_sensitive_patterns"] and result["no_tracked_sensitive_paths"] and not result["warehouse_tmp_files"] and not result["errors"]
    out = evidence / "tests" / "phase1_acceptance.json"
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(json.dumps(result, ensure_ascii=False, indent=2), encoding="utf-8")
    print(json.dumps({k: v for k, v in result.items() if k not in {"required_files", "sensitive_pattern_hits", "git_status"}}, ensure_ascii=False, indent=2))
    return 0 if result["ok"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
