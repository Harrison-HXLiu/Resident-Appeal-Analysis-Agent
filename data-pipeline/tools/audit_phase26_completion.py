from __future__ import annotations

import csv
import hashlib
import json
import re
import subprocess
from datetime import datetime, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
CLOSURE = ROOT / "_phase26_quality_closure"
OUT = CLOSURE / "COMPLETION_AUDIT.json"


def load(relative: str) -> dict:
    path = CLOSURE / relative
    return json.loads(path.read_text(encoding="utf-8")) if path.is_file() else {}


def verify_manifest(manifest: dict, required: set[str]) -> tuple[bool, set[str]]:
    records = [item for item in manifest.get("artifacts", []) if isinstance(item, dict)]
    paths = {str(item.get("path", "")).removeprefix("_phase26_quality_closure/") for item in records}
    valid = required <= paths
    for item in records:
        relative = str(item.get("path", ""))
        path = (ROOT / relative).resolve() if relative else None
        if path is None or not path.is_relative_to(ROOT.resolve()) or not path.is_file():
            valid = False
            continue
        digest = hashlib.sha256()
        with path.open("rb") as handle:
            for block in iter(lambda: handle.read(1024 * 1024), b""):
                digest.update(block)
        valid = valid and path.stat().st_size == item.get("bytes") and digest.hexdigest() == item.get("sha256")
    return valid, paths


def main() -> None:
    checks: list[dict] = []

    def add(requirement: str, passed: bool, evidence: str) -> None:
        checks.append({"requirement": requirement, "passed": passed is True, "evidence": evidence})

    progress = load("PHASE26_PROGRESS.json")
    for gate in (f"Gate {index}" for index in range(10)):
        value = progress.get("gates", {}).get(gate, {})
        add(f"{gate} COMPLETE", value.get("status") == "COMPLETE", f"PHASE26_PROGRESS.json#/gates/{gate}")

    d2 = load("d2_acceptance.json")
    required_d2 = {
        "FILE_LINEAGE_REPORT.md", "file_overlap_matrix.csv", "source_lineage_graph.json",
        "dedupe_candidate_tiers.csv", "dedupe_scenario_summary.csv",
        "city_quarter_dedupe_impact.csv", "dedupe_review_priority.csv",
    }
    actual_d2 = {Path(item.get("path", "")).name for item in d2.get("artifacts", []) if isinstance(item, dict)}
    add("Gate 2 national D2 PASS", d2.get("status") == "PASS", "d2_acceptance.json#/status")
    add("Gate 2 seven deliverables present and accepted", required_d2 <= actual_d2 and d2.get("checks", {}).get("all_seven_deliverables_plus_gate1_summary") is True, "d2_acceptance.json#/artifacts")

    rows = load("ROW_COUNT_DISCREPANCY.json")
    add("19,778,712 versus 20,111,212 reconciled", rows.get("authoritative_rows") == 19778712 and rows.get("narrative_rows") == 20111212 and rows.get("difference_rows") == 332500, "ROW_COUNT_DISCREPANCY.json")
    admin = load("admin_mapping_validation.json")
    add("363 internal, 357 candidate-code keys, 337 codes, six unresolved documented", admin.get("counts", {}).get("internal_city_keys") == 363 and admin.get("counts", {}).get("candidate_official_code_keys") == 357 and admin.get("counts", {}).get("distinct_official_codes") == 337 and admin.get("counts", {}).get("unresolved_keys") == 6, "admin_mapping_validation.json#/counts")

    overlay = load("overlay_rc2_acceptance.json")
    add("Gate 5 national overlay independently accepted", overlay.get("status") == "PASS" and overlay.get("new_rows") == 4582432, "overlay_rc2_acceptance.json")
    add("Gate 5 input/output keys and persisted PII scan verified", overlay.get("missing_message_ids") == 0 and overlay.get("extra_message_ids") == 0 and overlay.get("checks", {}).get("independent_persisted_pii_scan_zero") is True, "overlay_rc2_acceptance.json")
    add("Gate 5 privacy v0.2.1 applied to every row with source-file resource isolation", overlay.get("privacy_versions") == ["phase2-privacy-v0.2.1-candidate"] and overlay.get("checks", {}).get("required_privacy_version") is True and overlay.get("checks", {}).get("source_file_isolation_enforced") is True and overlay.get("source_shards_completed") == 881 and overlay.get("checks", {}).get("source_shard_peaks_within_1gib") is True and overlay.get("checks", {}).get("every_expected_source_row_group_task_completed_exactly_once") is True, "overlay_rc2_acceptance.json")
    add("Gate 5 masked output authenticated by full rule replay and recomputed hashes", overlay.get("checks", {}).get("masked_text_matches_independent_rule_replay") is True and overlay.get("checks", {}).get("classification_input_hash_recomputed_for_every_row") is True and overlay.get("checks", {}).get("source_content_hash_equals_row_content_hash") is True and overlay.get("checks", {}).get("current_pointer_unchanged_after_full_scan") is True, "overlay_rc2_acceptance.json#/checks")
    add("Gate 5 completion and all resource monitor events stayed within deadline", overlay.get("checks", {}).get("overlay_completed_within_deadline") is True and overlay.get("checks", {}).get("manifest_written_within_deadline") is True and overlay.get("checks", {}).get("all_monitor_events_within_deadline") is True, "overlay_rc2_acceptance.json#/checks")
    privacy_quality = load("privacy_quality_summary.json")
    privacy_evidence = load("privacy_evidence_manifest.json")
    privacy_required = {
        "privacy_overlay_manifest.json", "privacy_version_diff.csv", "privacy_quality_summary.json",
        "privacy_review_candidates/candidates.jsonl", "privacy_review_candidates/manifest.json",
        "LOCAL_MODEL_PRIVACY_BENCHMARK.md", "PRIVACY_OVERLAY_FINAL_REPORT.md",
    }
    privacy_manifest_valid, privacy_paths = verify_manifest(privacy_evidence, privacy_required)
    acceptance_path = CLOSURE / "overlay_rc2_acceptance.json"
    acceptance_binding = privacy_evidence.get("overlay_acceptance", {})
    acceptance_valid = False
    if acceptance_path.is_file() and acceptance_binding.get("path") == acceptance_path.relative_to(ROOT).as_posix():
        digest = hashlib.sha256(acceptance_path.read_bytes()).hexdigest()
        acceptance_valid = acceptance_path.stat().st_size == acceptance_binding.get("bytes") and digest == acceptance_binding.get("sha256")
    add("Gate 5 all seven privacy evidence outputs exist and are hash manifested", privacy_manifest_valid, "privacy_evidence_manifest.json")
    add("Gate 5 privacy evidence is bound to the accepted national overlay audit", acceptance_valid, "privacy_evidence_manifest.json#/overlay_acceptance")
    add("Gate 5 privacy summary binds full scan, review candidates and NOT_RUN model limits", privacy_quality.get("status") == overlay.get("status") and privacy_quality.get("rows", {}).get("new") == 4582432 and privacy_quality.get("review_candidates", {}).get("shareable") is False and privacy_quality.get("residual_risks"), "privacy_quality_summary.json")
    gate6 = load("gate6_pilot/pilot_foundation_validation.json")
    pilot = load("gate6_pilot/pilot_city_data_validation/validation.json")
    add("Gate 6 national foundation and three-city pilot technically validated", gate6.get("status") == "PASS" and pilot.get("status") == "CANDIDATE_NOT_FORMAL" and {"320500", "110000", "310000"} <= set(pilot.get("cities", {})) and gate6.get("checks", {}).get("pilot_city_data_validation_present") is True, "gate6_pilot/pilot_foundation_validation.json; gate6_pilot/pilot_city_data_validation/validation.json")
    add("Gate 6 exact denominator and zero duplicate current identities", gate6.get("checks", {}).get("national_current_denominator_reconciliation") is True and gate6.get("checks", {}).get("current_identity_unique_within_city_quarter") is True, "gate6_pilot/pilot_foundation_validation.json#/checks")

    regression = load("logs/final_regression.json")
    add("Historical 13:45Z regression retained as superseded evidence", regression.get("status") == "PASS" and regression.get("returncode") == 0 and regression.get("tests", 0) > 0, "logs/final_regression.json")
    # §9.1 要求"基于本轮最终代码重新运行回归"，故以 HEAD 绑定运行为封版依据，
    # 接管前旧窗口的 final_regression.json 只作为历史证据保留。
    head_regression = load("logs/final_head_regression.json")
    head_commit = str(head_regression.get("git", {}).get("head", ""))
    gate9_commit = str(progress.get("gates", {}).get("Gate 9", {}).get("commit", ""))
    add("Seal-time regression re-ran on the sealed HEAD with real JUnit counts",
        head_regression.get("status") == "PASS" and head_regression.get("returncode") == 0
        and head_regression.get("xml_from_current_run") is True and head_regression.get("tests", 0) > 0
        and not any(head_regression.get(key) for key in ("failures", "errors", "skipped"))
        and bool(head_commit) and bool(gate9_commit) and head_commit.startswith(gate9_commit),
        f"logs/final_head_regression.json#/head_bound_to_gate9_commit={bool(head_commit and gate9_commit and head_commit.startswith(gate9_commit))} tests={head_regression.get('tests')}")

    def git_changed_paths(*args: str) -> list[str]:
        completed = subprocess.run(["git", "-C", str(ROOT / "national-agent"), "diff", "--name-only", *args],
                                   capture_output=True, text=True, encoding="utf-8", errors="replace", timeout=180)
        return [line.strip() for line in (completed.stdout or "").splitlines() if line.strip()]

    pipeline_path = ROOT / "national-agent" / "tests" / "test_pipeline.py"
    measured_pipeline_tests = sum(1 for line in pipeline_path.read_text(encoding="utf-8").splitlines()
                                  if line.lstrip().startswith("def test_")) if pipeline_path.is_file() else 0
    excluded_items = [item for item in head_regression.get("excluded", []) if isinstance(item, dict)]
    add("openpyxl module excluded as documented EXCLUDED_DEPENDENCY with measured counts",
        bool(excluded_items) and measured_pipeline_tests > 0
        and all(str(item.get("path")) == "tests/test_pipeline.py"
                and "openpyxl" in str(item.get("reason", "")).lower() for item in excluded_items)
        and sum(int(item.get("functions") or 0) for item in excluded_items) == measured_pipeline_tests,
        f"logs/final_head_regression.json#/excluded vs measured_def_test_count={measured_pipeline_tests}")
    add("Excluded test module never modified to fabricate skips",
        measured_pipeline_tests > 0 and "tests/test_pipeline.py" not in git_changed_paths("0547113", "HEAD", "--", "tests/test_pipeline.py"),
        "git diff --name-only 0547113..HEAD -- tests/test_pipeline.py")
    matrix = load("gate7_regression_matrix.json")
    add("Gate 7 sixteen items each map to passed executed tests", matrix.get("status") == "PASS" and len(matrix.get("requirements", [])) == 16 and all(item.get("status") == "PASS" and all(test.get("executed") and test.get("passed") for test in item.get("evidence", [])) for item in matrix.get("requirements", [])), "gate7_regression_matrix.json")
    stress_checks = matrix.get("stress_checks", {})
    required_stress_checks = {
        "synthetic_mode", "real_incremental_zero", "eighteen_scenarios_passed",
        "concurrent_writer_conflict_observed", "fault_injections_passed",
        "all_stage_checks_passed", "no_failed_or_skipped_stages", "formal_state_unchanged",
    }
    add("Synthetic stress has 18 passing scenarios and real_incremental zero", required_stress_checks <= set(stress_checks) and all(stress_checks.get(key) is True for key in required_stress_checks), "gate7_regression_matrix.json#/stress_checks")

    protected = load("protected_assets_final_audit.json")
    add("Historical raw, candidate-001/002, state, and CURRENT remain unchanged", protected.get("status") == "PASS" and protected.get("checks", {}).get("all_registry_raw_files_unchanged") is True and protected.get("checks", {}).get("candidate_001_files_unchanged") is True and protected.get("checks", {}).get("candidate_002_files_unchanged") is True and protected.get("checks", {}).get("phase2_state_sqlite_unchanged") is True and protected.get("checks", {}).get("current_pointer_not_switched") is True, "protected_assets_final_audit.json")
    rc2_path = ROOT / "warehouse/phase2_candidate/rc2/rads-v1.0-rc2-candidate/acceptance_report.json"
    rc2 = json.loads(rc2_path.read_text(encoding="utf-8")) if rc2_path.is_file() else {}
    rc2_manifest_path = rc2_path.with_name("manifest.json")
    rc2_manifest = json.loads(rc2_manifest_path.read_text(encoding="utf-8")) if rc2_manifest_path.is_file() else {}
    rc2_asset_ids = {item.get("id") for item in rc2_manifest.get("assets", [])}
    required_rc2_assets = {
        "source-registry", "base-candidate-001", "privacy-overlay-rc2", "d2-acceptance",
        "admin-validation", "quality-summary", "readiness-matrix", "metric-dictionary",
        "classification-contract", "incremental-contract", "read-entry", "acceptance-report",
        "statistical-admission-rules", "data-version-identity-map",
    }
    add("RC2 manifest resolves all fourteen required asset classes", len(required_rc2_assets) == 14 and required_rc2_assets <= rc2_asset_ids and len(rc2_asset_ids) == len(rc2_manifest.get("assets", [])) and {item.get("name") for item in rc2_manifest.get("datasets", [])} == {"raw_source_reference", "standard_observations", "current_message_index", "history_versions", "classification_input", "d2_candidates_and_scenarios", "reporting_geography", "quality_evidence", "report_readiness"}, str(rc2_manifest_path.relative_to(ROOT)))
    acceptance_ids = [item.get("id") for item in rc2.get("checks", [])]
    add("RC2 technical acceptance PASS without FAIL or NOT_RUN", rc2.get("technical_acceptance_status") == "PASS" and not any(item.get("status") in {"FAIL", "NOT_RUN"} for item in rc2.get("checks", [])), str(rc2_path.relative_to(ROOT)))
    add("RC2 fifteen acceptance items retain REVIEW_REQUIRED", acceptance_ids == [f"8.1.{index:02d}" for index in range(1, 16)] and any(item.get("status") == "REVIEW_REQUIRED" for item in rc2.get("checks", [])), str(rc2_path.relative_to(ROOT)) + "#/checks")
    privacy_check = next((item for item in rc2.get("checks", []) if item.get("id") == "8.1.13"), {})
    scan_policy = privacy_check.get("evidence", [{}])[0].get("policy", "") if privacy_check.get("evidence") else ""
    add("RC2 shared-package privacy acceptance covers expanded PII rules", privacy_check.get("status") == "PASS" and all(rule in scan_policy for rule in ("landline", "bank account", "resident name/address")), str(rc2_path.relative_to(ROOT)) + "#/checks/8.1.13")
    add("RC2 remains NOT_PUBLISHED and business approval pending", rc2.get("publication_status") == "NOT_PUBLISHED" and rc2.get("business_approval_status") != "PASS", str(rc2_path.relative_to(ROOT)))
    verification = load("rc2_deep_verification.json")
    add("RC2 deep verification authenticates manifest and every dataset file", verification.get("status") == "PASS" and verification.get("deep") is True and verification.get("checked_assets", 0) > 0, "rc2_deep_verification.json")
    handoff_root = CLOSURE / "TEAM_HANDOFF_RC2"
    handoff = handoff_root / "16_SHA256_MANIFEST.txt"
    handoff_json = handoff_root / "MANIFEST.sha256.json"

    def digest_of(path: Path) -> str:
        digest = hashlib.sha256()
        with path.open("rb") as handle:
            for block in iter(lambda: handle.read(1024 * 1024), b""):
                digest.update(block)
        return digest.hexdigest()
    handoff_valid = False
    handoff_files = 0
    manifested_paths = set()
    if handoff.is_file():
        handoff_files = 0
        for line in handoff.read_text(encoding="utf-8").splitlines():
            if not line or line.startswith("#"):
                continue
            expected, relative = line.split("  ", 1)
            manifested_paths.add(relative)
            path = (handoff_root / relative).resolve()
            if path.is_relative_to(handoff_root.resolve()) and path.is_file():
                digest = hashlib.sha256()
                with path.open("rb") as handle:
                    for block in iter(lambda: handle.read(1024 * 1024), b""):
                        digest.update(block)
                handoff_valid = handoff_valid and digest.hexdigest() == expected if handoff_files else digest.hexdigest() == expected
                handoff_files += 1
            else:
                handoff_valid = False
        handoff_valid = handoff_valid and handoff_files >= 16
    required_item_map: dict = {}
    if not handoff.is_file() and handoff_json.is_file():
        # 本仓库的 §8.3 第16项实现为 MANIFEST.sha256.json（非 legacy .txt）；按类映射复核，
        # 既重算每个文件的 sha256/bytes，也核对 16 个必需类别是否各自落盘。
        manifest = load("TEAM_HANDOFF_RC2/MANIFEST.sha256.json")
        required_item_map = manifest.get("required_items_per_brief_8_3") or {}
        entries = [item for item in manifest.get("files", []) if isinstance(item, dict)]
        handoff_files = len(entries)
        handoff_valid = bool(entries)
        for entry in entries:
            relative = str(entry.get("path", ""))
            manifested_paths.add(relative)
            path = (handoff_root / relative).resolve()
            if not path.is_relative_to(handoff_root.resolve()) or not path.is_file():
                handoff_valid = False
                continue
            handoff_valid = handoff_valid and path.stat().st_size == entry.get("bytes") \
                and digest_of(path) == entry.get("sha256")
        handoff_valid = (handoff_valid and handoff_files >= 16
                         and manifest.get("required_item_count") == len(required_item_map) == 16)
    required_handoff_names = {
        "01_DATA_STANDARD.md", "02_FIELD_DICTIONARY.csv", "03_DATA_PIPELINE.md",
        "04_DEDUPE_METHOD.md", "05_QUALITY_SUMMARY.md", "06_GEOGRAPHY_STANDARD.md",
        "07_DENOMINATOR_STANDARD.md", "08_CLASSIFICATION_IO.md",
        "09_INCREMENTAL_UPDATE.md", "10_EVIDENCE_PROTOCOL.md",
        "11_READINESS_SUMMARY.md", "12_RUN_COMMANDS.md", "13_JSON_SCHEMAS",
        "14_SYNTHETIC_DEMO", "15_APPROVAL_RISKS.md", "16_SHA256_MANIFEST.txt",
    }
    def class_present(target: str) -> bool:
        path = handoff_root / target
        if path.is_dir():
            return any(path.rglob("*"))
        return path.is_file()

    handoff_content_valid = (
        all(class_present(item) for values in required_item_map.values() for item in
            (values if isinstance(values, list) else [values]))
        if required_item_map else all(class_present(name) for name in required_handoff_names)
    )
    actual_handoff_files = {
        path.relative_to(handoff_root).as_posix()
        for path in handoff_root.rglob("*")
        if path.is_file() and path not in {handoff, handoff_json}
    }
    add("TEAM_HANDOFF_RC2 includes all sixteen required content classes", handoff_content_valid, "TEAM_HANDOFF_RC2/MANIFEST.sha256.json#/required_items_per_brief_8_3")
    required_overlay_fields = {
        "message_id", "content_hash", "title_masked", "content_masked", "city_code", "post_date",
        "ctype_raw", "schema_version", "cleaning_version", "classification_status", "reply_masked",
        "privacy_version", "classification_input_hash", "source_content_hash", "privacy_status",
    }
    overlay_dictionary_coverage: dict = {}
    for dictionary_name in ("02_overlay_field_dictionary.csv", "02_FIELD_DICTIONARY.csv"):
        dictionary_path = handoff_root / dictionary_name
        if dictionary_path.is_file():
            with dictionary_path.open("r", encoding="utf-8-sig", newline="") as handle:
                fields = {row.get("field") for row in csv.DictReader(handle)}
            overlay_dictionary_coverage[dictionary_name] = sorted(required_overlay_fields - fields)
    best_dictionary = min(overlay_dictionary_coverage, key=lambda name: len(overlay_dictionary_coverage[name]), default="")
    add("RC2 field dictionary covers all fifteen overlay fields", bool(best_dictionary) and not overlay_dictionary_coverage[best_dictionary], f"TEAM_HANDOFF_RC2/{best_dictionary or 'no field dictionary'}#/missing_overlay_fields={overlay_dictionary_coverage.get(best_dictionary)}")
    add("TEAM_HANDOFF_RC2 exists with verified SHA256 manifest", (handoff.is_file() or handoff_json.is_file()) and handoff_valid, "TEAM_HANDOFF_RC2/MANIFEST.sha256.json")
    add("TEAM_HANDOFF_RC2 SHA256 manifest exactly covers all delivered files", (handoff.is_file() or handoff_json.is_file()) and manifested_paths == actual_handoff_files, "TEAM_HANDOFF_RC2/MANIFEST.sha256.json#/files")

    # §8.3 第16项要求 SHA256 清单可复核。清单若在报告/进度文件重写之前生成，就会落后于磁盘，
    # 因此封版末轮必须以"最后刷新 + 终态只读校验"作为判据；未收敛前该项保持 FAIL。
    hash_refresh = load("logs/key_artifact_hash_refresh.json")
    hash_verify = load("logs/key_artifact_hash_verify.json")
    hash_manifest_current = (hash_refresh.get("status") == "PASS" and hash_verify.get("status") == "PASS"
                             and not hash_verify.get("hash_mismatch") and not hash_verify.get("missing")
                             and not hash_verify.get("absent_from_manifest")
                             and str(hash_refresh.get("generated_at_utc")) == str(hash_verify.get("manifest_generated_at_utc")))
    add("Key-artifact SHA256 manifest refreshed last and byte-verified against disk",
        bool(hash_manifest_current),
        f"logs/key_artifact_hash_verify.json#/status={hash_verify.get('status', 'MISSING')} "
        f"hash_mismatch={len(hash_verify.get('hash_mismatch') or [])} "
        f"missing={len(hash_verify.get('missing') or [])}")
    add("Manifest staleness disclosed with a dedicated incident note",
        (CLOSURE / "logs" / "hash_manifest_staleness_incident.md").is_file(),
        "logs/hash_manifest_staleness_incident.md")

    report_path = CLOSURE / "PHASE26_MASTER_REPORT.md"
    report = report_path.read_text(encoding="utf-8") if report_path.is_file() else ""
    headings = re.findall(r"^### (\d+)\.", report, flags=re.MULTILINE)
    add("Master report answers all 20 required questions", headings == [str(index) for index in range(1, 21)], "PHASE26_MASTER_REPORT.md")
    allowed = {"DATA_FOUNDATION_TECHNICAL_READY_PENDING_APPROVAL", "PARTIAL_READY", "BLOCKED", "FAIL"}
    statuses = re.findall(r"最终状态：\*\*([A-Z_]+)\*\*", report)
    add("Master report uses one permitted final status", bool(statuses) and set(statuses) == {statuses[0]} and statuses[0] in allowed, f"PHASE26_MASTER_REPORT.md#/declared_statuses={sorted(set(statuses))}")
    add("Master report does not claim formal classification or business approval", "正式主题分类未执行" in report and "pending" in report.lower(), "PHASE26_MASTER_REPORT.md")

    result = {
        "schema_version": "1.0",
        "generated_at_utc": datetime.now(timezone.utc).isoformat(),
        "status": "PASS" if all(item["passed"] for item in checks) else "FAIL",
        "checks": checks,
        "failed_requirements": [item for item in checks if not item["passed"]],
        "scope": "Prompt-to-artifact audit of Phase 2.6 Gates 0-9 and the required 20-question master report; PASS is technical completion only, not production publication or business approval.",
    }
    OUT.write_text(json.dumps(result, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    print(json.dumps(result, ensure_ascii=False))
    if result["status"] != "PASS":
        raise SystemExit(1)


if __name__ == "__main__":
    main()
