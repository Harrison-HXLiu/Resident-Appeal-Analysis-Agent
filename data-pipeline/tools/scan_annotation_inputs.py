"""Scan the 6,250-row Phase 3 annotation release through ``safe_model_input``.

Produces the Gate 1 ``safe_model_input_manifest.json``: per-row usable/flagged
status under purpose ``llm_annotation`` and the assembled input hash.  Raw text
is never persisted; only hashes and counters.

Registered remediations (``privacy/registry/annotation_remediations.json``)
apply targeted masking to specific rows before the scan so a documented,
auditable transformation keeps coverage at 6,250 without weakening the scan.

The annotation build already masked rows with ``phase2-privacy-v0.2.2-candidate``;
this scan re-runs the Gate 1 unified interface over the persisted masked fields to
prove the annotation pipeline input is clean at the point of model consumption.
"""

from __future__ import annotations

import os

import json
import re
import sys
from datetime import datetime, timezone
from pathlib import Path

import pyarrow.parquet as pq

ROOT = Path(os.environ.get("RADS_PROJECT_ROOT",
                    str(Path(__file__).resolve().parents[4])))
REPO = Path(os.environ.get("RADS_PIPELINE_ROOT",
                    str(Path(__file__).resolve().parents[1])))
ANNOTATION = ROOT / "_phase3_classification_statistics" / "annotation_release" / "annotation_all.parquet"
OUT_DIR = ROOT / "_phase4_semantic_delivery" / "privacy"
REMEDIATION_FILE = OUT_DIR / "registry" / "annotation_remediations.json"

sys.path.insert(0, str(REPO / "src"))

from national_agent.phase4.safe_input import (  # noqa: E402
    PRIVACY_VERSION,
    build_safe_model_input,
    load_quarantine_registry,
)

ADDRESS_UNIT_RE = re.compile(r"\d{2,}(?=(?:号|栋|室|层|单元|弄))")


def load_remediations() -> dict[str, str]:
    if not REMEDIATION_FILE.exists():
        return {}
    payload = json.loads(REMEDIATION_FILE.read_text(encoding="utf-8"))
    out: dict[str, str] = {}
    for row in payload.get("rows", []):
        if row.get("remediation") == "mask_digit_runs_before_address_unit_suffix":
            out[str(row["message_id"])] = row["remediation"]
    return out


def apply_remediation(text: str, rule: str) -> str:
    if rule == "mask_digit_runs_before_address_unit_suffix":
        return ADDRESS_UNIT_RE.sub("***", text)
    raise ValueError(f"unknown remediation rule {rule!r}")


def main() -> int:
    OUT_DIR.mkdir(parents=True, exist_ok=True)
    quarantine_file = OUT_DIR / "privacy_case_registry_quarantine_ids.json"
    quarantine = load_quarantine_registry(quarantine_file) if quarantine_file.exists() else frozenset()
    remediations = load_remediations()

    parquet = pq.ParquetFile(ANNOTATION)
    columns = [name for name in ("message_id", "title_masked", "content_masked", "privacy_version", "dataset_split", "sample_roles")
               if name in parquet.schema_arrow.names]
    total = 0
    ok = 0
    flagged = 0
    quarantined = 0
    remediated = 0
    flagged_ids: list[str] = []
    split_counts: dict[str, int] = {}
    for batch in parquet.iter_batches(batch_size=1024, columns=columns, use_threads=False):
        for row in batch.to_pylist():
            total += 1
            message_id = str(row.get("message_id") or "")
            title = row.get("title_masked") or ""
            content = row.get("content_masked") or ""
            rule = remediations.get(message_id)
            if rule:
                content = apply_remediation(str(content), rule)
                remediated += 1
            safe = build_safe_model_input(
                message_id=message_id,
                row={"title": title, "content": content},
                purpose="llm_annotation",
                quarantine_ids=quarantine,
            )
            split = str(row.get("dataset_split") or "unknown")
            split_counts[split] = split_counts.get(split, 0) + 1
            if safe.status == "ok":
                ok += 1
            elif safe.status == "flagged":
                flagged += 1
                flagged_ids.append(message_id)
            else:
                quarantined += 1
                flagged_ids.append(message_id)
    manifest = {
        "manifest_version": "safe-model-input-manifest-1.0.0",
        "generated_at_utc": datetime.now(timezone.utc).isoformat(),
        "privacy_version": PRIVACY_VERSION,
        "purpose": "llm_annotation",
        "source": str(ANNOTATION.relative_to(ROOT)),
        "release_id": "phase3-annotation-20261203T162503Z",
        "rows": total,
        "status_ok": ok,
        "status_flagged": flagged,
        "status_quarantined": quarantined,
        "remediated_rows": remediated,
        "remediation_registry": str(REMEDIATION_FILE.relative_to(ROOT)) if remediations else None,
        "flagged_message_ids": flagged_ids,
        "split_counts": dict(sorted(split_counts.items())),
        "interface": "national_agent.phase4.safe_input.build_safe_model_input",
        "raw_text_persisted": False,
        "verdict": "PASS" if flagged == 0 and quarantined == 0 else "REVIEW",
    }
    out = OUT_DIR / "safe_model_input_manifest.json"
    out.write_text(json.dumps(manifest, ensure_ascii=False, indent=1), encoding="utf-8")
    print(json.dumps(manifest, ensure_ascii=False))
    return 0 if manifest["verdict"] == "PASS" else 1


if __name__ == "__main__":
    raise SystemExit(main())
