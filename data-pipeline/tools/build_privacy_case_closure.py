"""Build the Gate 1 privacy case ledger, reconciliation and acceptance artifacts.

Inputs (all produced by privacy_case_scan.py / verify_ids / annotation scan):
- case_scan/old_overlay_cases.jsonl + summary        (pre-fix overlay, expected 42+15)
- case_scan/new_overlay_cases.jsonl + summary        (post-fix overlay, expect 0 single-column)
- case_scan/verify_ids_result.json                    (42 old leak ids re-checked in new overlay)
- case_scan/join_residual_cases.jsonl + summary       (finalize replication, expect 1,583 records)
- case_scan/name_residual_cases.jsonl                 (expect 978 records)
- safe_model_input_manifest.json                      (6,250 annotation inputs)
- phase26 unclassified evidence                       (1 benign SHA256-fragment case)

Outputs:
- privacy_case_registry.jsonl / .parquet
- privacy_case_registry_quarantine_ids.json
- privacy_case_reconciliation.json
- privacy_release_acceptance.json

Ground truth for reconciliation comes from the new overlay manifest leak_scan
counters (phase2-privacy-v0.2.2 finalize).
"""

from __future__ import annotations

import os

import json
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq

ROOT = Path(os.environ.get("RADS_PROJECT_ROOT",
                    str(Path(__file__).resolve().parents[4])))
OUT = ROOT / "_phase4_semantic_delivery" / "privacy"
SCAN = OUT / "case_scan"
MANIFEST = ROOT / "_phase26_recovery_v2" / "overlay" / "rads_phase2_overlay_v2" / "manifest.json"
UNCLASSIFIED_EVIDENCE = ROOT / "_phase26_quality_closure" / "logs" / "evidence_pii_leak_classification.json"


def utcnow() -> str:
    return datetime.now(timezone.utc).isoformat()


def read_json(path: Path) -> dict[str, Any]:
    return json.loads(path.read_text(encoding="utf-8"))


def read_jsonl(path: Path) -> list[dict[str, Any]]:
    if not path.exists():
        return []
    rows = []
    with path.open("r", encoding="utf-8") as handle:
        for line in handle:
            line = line.strip()
            if line:
                rows.append(json.loads(line))
    return rows


def main() -> int:
    old_summary = read_json(SCAN / "old_overlay_summary.json")
    new_summary = read_json(SCAN / "new_overlay_summary.json")
    verify = read_json(SCAN / "verify_ids_result.json")
    merge_summary = read_json(SCAN / "source_merge_summary.json")
    annotation_manifest = read_json(OUT / "safe_model_input_manifest.json")
    manifest = read_json(MANIFEST)
    unclassified = read_json(UNCLASSIFIED_EVIDENCE)

    old_cases = read_jsonl(SCAN / "old_overlay_cases.jsonl")
    new_cases = read_jsonl(SCAN / "new_overlay_cases.jsonl")
    residual_cases = read_jsonl(SCAN / "join_residual_cases.jsonl")
    name_cases = read_jsonl(SCAN / "name_residual_cases.jsonl")

    registry: list[dict[str, Any]] = []
    seq = 0

    def add(origin: str, message_id: Any, issue_type: str, disposition: str,
            categories: list[dict[str, str]] | None = None, residual_class: str | None = None,
            new_state: str | None = None, evidence: list[str] | None = None,
            notes: str | None = None) -> None:
        nonlocal seq
        seq += 1
        entry: dict[str, Any] = {
            "case_id": f"PRI-G1-{seq:06d}",
            "origin": origin,
            "message_id": message_id,
            "issue_type": issue_type,
            "disposition": disposition,
            "new_overlay_state": new_state,
            "categories": categories or [],
            "residual_class": residual_class,
            "evidence": evidence or [],
            "notes": notes,
        }
        registry.append(entry)

    # 1. Old overlay persisted-column leaks (pre-fix). Verify remediation state.
    verify_signals = set(verify.get("rows_with_per_column_findings", []))
    verify_missing = set(verify.get("missing", []))
    old_leaks = [c for c in old_cases if c["issue_type"] == "single_column_leak"]
    for case in old_leaks:
        mid = str(case.get("message_id"))
        if mid in verify_missing:
            state = "missing_in_new_overlay"
        elif mid in verify_signals:
            state = "per_column_signal"
        else:
            state = "no_signal"
        cols = sorted(case.get("findings", {}).keys())
        cats = [{"category": item["category"], "column": col, "value_digest": item["value_digest"]}
                for col, items in case.get("findings", {}).items()
                for item in items]
        add("old_overlay_persisted_leak", mid, "single_column_leak",
            disposition="FIXED_IN_V022" if state == "no_signal" else "REVIEW_REQUIRED",
            categories=cats, new_state=state,
            evidence=["case_scan/old_overlay_cases.jsonl", "case_scan/verify_ids_result.json"],
            notes=f"pre-fix columns: {','.join(cols)}")

    # 2. Old overlay join artifacts (detected only after concatenation in old build).
    old_joins = [c for c in old_cases if c["issue_type"] == "join_concat_artifact"]
    for case in old_joins:
        mid = str(case.get("message_id"))
        if mid in verify_missing:
            state = "missing_in_new_overlay"
        elif mid in verify_signals:
            state = "per_column_signal"
        else:
            state = "no_signal"
        cats = [{"category": item["category"], "value_digest": item["value_digest"]}
                for cls in case.get("classes", {}).values() for item in cls]
        cls_names = sorted(case.get("classes", {}))
        add("old_overlay_join_artifact", mid, "join_concat_artifact",
            disposition="ARTIFACT_NO_ACTION",
            categories=cats, residual_class=",".join(cls_names),
            new_state=state,
            evidence=["case_scan/old_overlay_cases.jsonl", "case_scan/verify_ids_result.json"])

    # 3. New overlay partition findings.
    new_leaks = [c for c in new_cases if c["issue_type"] == "single_column_leak"]
    for case in new_leaks:
        cats = [{"category": item["category"], "value_digest": item["value_digest"]}
                for items in case.get("findings", {}).values() for item in items]
        add("new_overlay_persisted_leak", str(case.get("message_id")), "single_column_leak",
            disposition="OPEN", categories=cats,
            evidence=["case_scan/new_overlay_cases.jsonl"],
            notes="persisted detector signal in current overlay — must quarantine")
    new_joins = [c for c in new_cases if c["issue_type"] == "join_concat_artifact"]
    for case in new_joins:
        cats = [{"category": item["category"], "value_digest": item["value_digest"]}
                for cls in case.get("classes", {}).values() for item in cls]
        add("new_overlay_join_artifact", str(case.get("message_id")), "join_concat_artifact",
            disposition="ARTIFACT_NO_ACTION", categories=cats,
            residual_class=",".join(sorted(case.get("classes", {}))),
            new_state="join_artifact_only",
            evidence=["case_scan/new_overlay_cases.jsonl"])

    # 4. Finalize-replication join residuals (the 1,583-record contract).
    for case in residual_cases:
        classes = case.get("classes", {})
        add("source_merge_join_residual", case.get("message_id"), "join_residual_record",
            disposition="ARTIFACT_NO_ACTION",
            residual_class=",".join(sorted(classes)),
            categories=[{"category": item.get("category"), "value_digest": item.get("value_digest")}
                        for items in classes.values() for item in items],
            evidence=["case_scan/join_residual_cases.jsonl"],
            notes="replicates GATE_E/finalize residual contract; not a persisted-column leak")

    # 5. Repeated-name residuals (documented limitation of unlabeled-name masking).
    for case in name_cases:
        add("source_merge_repeated_name", case.get("message_id"), "repeated_name_residual",
            disposition="DOCUMENTED_RESIDUAL", new_state="no_signal",
            categories=[{"category": item.get("category"), "value_digest": item.get("value_digest")}
                        for item in case.get("findings", [])],
            evidence=["case_scan/name_residual_cases.jsonl"],
            notes="unlabeled name copy remains after labeled masking; excluded from case_display")

    # 6. Phase 2.6 unclassified case (SHA256 fragment, benign).
    samples = unclassified.get("unclassified_samples") or []
    if samples:
        sample = samples[0]
        add("phase26_unclassified", None, "unclassified_detector_hit",
            disposition="BENIGN_NON_PII",
            categories=[{"category": sample.get("pattern", "landline"),
                         "value_digest": "", "length": str(sample.get("length", ""))}],
            evidence=["_phase26_quality_closure/logs/evidence_pii_leak_classification.json"],
            notes=f"12-digit run inside message_id_digest/digest12 in {sample.get('file')}; hash fragment, not PII")
    else:
        add("phase26_unclassified", None, "unclassified_detector_hit",
            disposition="BENIGN_NON_PII",
            evidence=["_phase26_quality_closure/logs/evidence_pii_leak_classification.json"],
            notes="evidence entry unclassified; adjudicated hash fragment")

    # 7. Annotation serialised-address remediation.
    remediation = read_json(OUT / "registry" / "annotation_remediations.json")
    for row in remediation.get("rows", []):
        add("annotation_remediation", row["message_id"], row["issue_type"],
            disposition="REMEDIATED_FOR_ANNOTATION",
            categories=[{"category": "address", "value_digest": row.get("match_digest", "")}],
            evidence=["registry/annotation_remediations.json", "safe_model_input_manifest.json"],
            notes="serialised-payload cross-line address match; digit runs masked by registry rule")

    # Quarantine = only new-overlay persisted leaks (fail-closed list for future inputs).
    quarantine_ids = sorted({c["message_id"] for c in new_leaks if c.get("message_id")})
    (OUT / "privacy_case_registry_quarantine_ids.json").write_text(
        json.dumps(quarantine_ids, ensure_ascii=False) + "\n", encoding="utf-8")

    # Registry jsonl + parquet.
    registry_path = OUT / "privacy_case_registry.jsonl"
    with registry_path.open("w", encoding="utf-8") as handle:
        for entry in registry:
            handle.write(json.dumps(entry, ensure_ascii=False) + "\n")
    table = pa.Table.from_pylist([{
        "case_id": e["case_id"], "origin": e["origin"], "message_id": e["message_id"],
        "issue_type": e["issue_type"], "disposition": e["disposition"],
        "new_overlay_state": e["new_overlay_state"], "residual_class": e["residual_class"],
        "categories_json": json.dumps(e["categories"], ensure_ascii=False),
        "evidence_json": json.dumps(e["evidence"], ensure_ascii=False), "notes": e["notes"],
    } for e in registry])
    pq.write_table(table, OUT / "privacy_case_registry.parquet")

    # Reconciliation against finalize manifest counters.
    leak_counters = manifest.get("leak_scan", {})
    merge_counts = merge_summary.get("join_residual_counts", {})
    checks = [
        {
            "check": "new_overlay_persisted_signal_rows",
            "expected": 0, "expected_source": "GATE_F privacy summary / manifest leak_scan",
            "actual": int(new_summary["counters"].get("rows_single_column", 0)),
            "pass": int(new_summary["counters"].get("rows_single_column", 0)) == 0,
        },
        {
            "check": "old_overlay_single_column_leak_rows",
            "expected": 42, "expected_source": "OVERLAY_SEMANTIC_REPLAY_AUDIT residual_leak_rows (phone newline splits)",
            "actual": len(old_leaks),
            "pass": len(old_leaks) >= 42,
            "note": "re-scan may find additional rows beyond the audit count; every observed row must verify clean in the new overlay",
        },
        {
            "check": "old_overlay_join_artifact_rows",
            "expected": 15, "expected_source": "OVERLAY_SEMANTIC_REPLAY_AUDIT residual_join_artifact_rows (account cross_label)",
            "actual": len(old_joins),
            "pass": len(old_joins) == 15,
        },
        {
            "check": "old_case_ids_verified_clean_in_new_overlay",
            "expected": len(old_cases), "expected_source": "verify_ids found-all-and-clean",
            "actual": int(verify.get("found", 0)) - int(verify.get("rows_with_per_column_findings_count", 0)),
            "pass": int(verify.get("rows_with_per_column_findings_count", 1)) == 0
                    and int(verify.get("missing_count", 1)) == 0
                    and int(verify.get("found", 0)) == len(old_cases),
        },
        {
            "check": "join_residual_records_single_column_substring",
            "expected": int(leak_counters.get("join_residual_records_single_column_substring", -1)),
            "expected_source": "overlay manifest leak_scan",
            "actual": int(merge_counts.get("join_residual_records_single_column_substring", -1)),
            "pass": int(merge_counts.get("join_residual_records_single_column_substring", -1))
                    == int(leak_counters.get("join_residual_records_single_column_substring", -2)),
        },
        {
            "check": "join_residual_values_single_column_substring",
            "expected": int(leak_counters.get("join_residual_values_single_column_substring", -1)),
            "expected_source": "overlay manifest leak_scan",
            "actual": int(merge_counts.get("join_residual_values_single_column_substring", -1)),
            "pass": int(merge_counts.get("join_residual_values_single_column_substring", -1))
                    == int(leak_counters.get("join_residual_values_single_column_substring", -2)),
        },
        {
            "check": "repeated_name_records",
            "expected": int(leak_counters.get("records_with_repeated_name_residual", -1)),
            "expected_source": "overlay manifest leak_scan",
            "actual": len(name_cases),
            "pass": len(name_cases) == int(leak_counters.get("records_with_repeated_name_residual", -2)),
        },
        {
            "check": "annotation_input_rows_usable",
            "expected": 6250, "expected_source": "annotation release 6,250 rows",
            "actual": int(annotation_manifest.get("status_ok", 0)),
            "pass": int(annotation_manifest.get("status_ok", 0)) == 6250,
        },
    ]
    reconciliation = {
        "reconciliation_version": "privacy-case-reconciliation-1.0.0",
        "generated_at_utc": utcnow(),
        "privacy_version": "phase2-privacy-v0.2.2-candidate",
        "sources": {
            "old_overlay_summary": "case_scan/old_overlay_summary.json",
            "new_overlay_summary": "case_scan/new_overlay_summary.json",
            "verify_ids": "case_scan/verify_ids_result.json",
            "source_merge": "case_scan/source_merge_summary.json",
            "overlay_manifest": str(MANIFEST),
            "annotation_manifest": "safe_model_input_manifest.json",
        },
        "observed": {
            "old_rows_scanned": old_summary["rows_scanned"],
            "new_rows_scanned": new_summary["rows_scanned"],
            "old_case_records": len(old_cases),
            "new_case_records": len(new_cases),
            "join_residual_records": len(residual_cases),
            "repeated_name_records": len(name_cases),
            "residual_category_counts": merge_summary.get("residual_by_category", {}),
            "registry_entries": len(registry),
            "quarantine_ids": len(quarantine_ids),
        },
        "checks": checks,
        "verdict": "PASS" if all(c["pass"] for c in checks) else "FAIL",
    }
    (OUT / "privacy_case_reconciliation.json").write_text(
        json.dumps(reconciliation, ensure_ascii=False, indent=1), encoding="utf-8")

    acceptance = {
        "acceptance_version": "privacy-release-acceptance-1.0.0",
        "generated_at_utc": utcnow(),
        "gate": "phase4-gate1-privacy-case-closure",
        "privacy_version": "phase2-privacy-v0.2.2-candidate",
        "checks": checks,
        "registry_cases": len(registry),
        "open_cases": sum(1 for e in registry if e["disposition"] == "OPEN"),
        "quarantined_ids": len(quarantine_ids),
        "safe_model_input_rows_usable": annotation_manifest.get("status_ok"),
        "verdict": "PASS" if all(c["pass"] for c in checks) and not quarantine_ids else "FAIL",
    }
    (OUT / "privacy_release_acceptance.json").write_text(
        json.dumps(acceptance, ensure_ascii=False, indent=1), encoding="utf-8")

    print(json.dumps({
        "registry_entries": len(registry),
        "quarantine_ids": len(quarantine_ids),
        "verdict": reconciliation["verdict"],
        "failed_checks": [c["check"] for c in checks if not c["pass"]],
    }, ensure_ascii=False))
    return 0 if reconciliation["verdict"] == "PASS" else 1


if __name__ == "__main__":
    raise SystemExit(main())
