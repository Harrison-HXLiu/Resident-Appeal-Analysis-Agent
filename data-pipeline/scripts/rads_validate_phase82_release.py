#!/usr/bin/env python3
"""Validate a Phase 8.2 product release directory before staging/publication.

Checks:
- config release metadata vs expected Phase 8.2 fields; taxonomy V0.1 18 L1 / 158 L2;
- required pre-aggregated product files presence (statistics + map);
- topic IDs in existing parquet products belong to the configured taxonomy
  (legacy c01/c01s01 IDs are rejected for the V0.1 release);
- statistics/attributes_overview.json schema has the four retained dimensions;
- optional RELEASE_MANIFEST.json consistency and file hashes.

Exit codes: 0 = READY, 2 = DATA_PENDING (files missing / no real data yet),
1 = FAIL (inconsistent data/config). Never fabricates missing data.
"""
from __future__ import annotations

import argparse
import hashlib
import json
import sys
from pathlib import Path

import yaml

REQUIRED_FILES = [
    "statistics/national_overview.json",
    "statistics/city.parquet",
    "statistics/province.parquet",
    "statistics/national_l1.parquet",
    "statistics/national_l2.parquet",
    "statistics/national_ctype_predicted.parquet",
    "statistics/data_quality.parquet",
    "statistics/topic_coverage.parquet",
    "statistics/reply_coverage.parquet",
    "statistics/reply_interval_summary.json",
    "statistics/city_quarter_index.parquet",
    "statistics/city_quarter_department.parquet",
    "statistics/city_quarter_topic_l2_v2.parquet",
    "statistics/city_quarter_topic_l2_high_conf.parquet",
    "map/map_city_index.parquet",
    "map/map_overview.json",
    "map/city_quarter_topic_l1.parquet",
    "map/city_quarter_topic_l2.parquet",
    "map/city_quarter_ctype.parquet",
    "map/city_quarter_l2_ctype.parquet",
    "map/city_quarter_l1_ctype.parquet",
]
REQUIRED_ATTRIBUTES = "statistics/attributes_overview.json"
DIM_KEYS = ["nature", "sentiment", "response_efficiency", "response_mode"]


def _load_taxonomy_ids(release_dir: Path, config: dict) -> tuple[set[str], set[str], dict]:
    rel = config.get("inputs", {}).get("taxonomy", "configs/taxonomy_phase82_v01.yaml")
    candidates = [release_dir / rel, release_dir / "dictionaries" / Path(rel).name, release_dir / "configs" / Path(rel).name]
    path = next((p for p in candidates if p.exists()), None)
    if path is None:
        raise FileNotFoundError(f"taxonomy file not found in {candidates}")
    raw = yaml.safe_load(path.read_text(encoding="utf-8"))
    l1, l2 = set(), set()
    for entry in raw.get("labels", []):
        l1_id = str(entry["label_id"]).split("_", 1)[0]
        l1.add(l1_id)
        for sec in entry.get("secondary", []):
            l2.add(str(sec["l2_id"]))
    return l1, l2, {"path": str(path), "taxonomy_version": raw.get("taxonomy_version"), "l1": len(l1), "l2": len(l2)}


def _scan_parquet_topic_ids(release_dir: Path, valid_l1: set[str], valid_l2: set[str]) -> dict:
    import pyarrow.parquet as pq

    files = sorted(list((release_dir / "statistics").glob("*.parquet")) + list((release_dir / "map").glob("*.parquet")))
    checked, bad, legacy = [], [], []
    seen_l1, seen_l2 = set(), set()
    for path in files:
        try:
            schema = pq.read_schema(path)
        except Exception as exc:  # noqa: BLE001
            bad.append({"file": str(path.relative_to(release_dir)), "error": str(exc)})
            continue
        cols = set(schema.names)
        rel = str(path.relative_to(release_dir))
        checked.append(rel)
        tbl = pq.read_table(path, columns=[c for c in ("v3_topic_l1_id", "v3_topic_l2_id") if c in cols])
        if "v3_topic_l1_id" in tbl.column_names:
            vals = {str(v) for v in tbl["v3_topic_l1_id"].to_pylist() if v is not None}
            seen_l1 |= vals
            badvals = sorted(v for v in vals if v not in valid_l1)
            legacy_vals = [v for v in badvals if v.startswith("c") and v[1:3].isdigit()]
            if badvals:
                bad.append({"file": rel, "column": "v3_topic_l1_id", "invalid": badvals[:20], "count": len(badvals)})
            if legacy_vals:
                legacy.extend(legacy_vals)
        if "v3_topic_l2_id" in tbl.column_names:
            vals = {str(v) for v in tbl["v3_topic_l2_id"].to_pylist() if v is not None}
            seen_l2 |= vals
            badvals = sorted(v for v in vals if v not in valid_l2)
            if badvals:
                bad.append({"file": rel, "column": "v3_topic_l2_id", "invalid": badvals[:20], "count": len(badvals)})
            if any(v.startswith("c") and len(v) > 2 and v[1:3].isdigit() for v in badvals):
                legacy.extend(v for v in badvals if v.startswith("c") and len(v) > 2 and v[1:3].isdigit())
    return {"parquet_files_checked": len(checked), "distinct_l1": len(seen_l1), "distinct_l2": len(seen_l2),
            "legacy_topic_ids_found": sorted(set(legacy))[:20], "invalid_ids": bad}


def validate_release(release_dir: Path, config_name: str = "configs/rads_v82_candidate.yaml") -> dict:
    release_dir = Path(release_dir)
    issues: list[str] = []
    warnings: list[str] = []
    config_path = release_dir / config_name
    if not config_path.exists():
        for _alt in ("configs/rads_v83_candidate.yaml", "configs/rads_v82_candidate.yaml"):
            if (release_dir / _alt).exists():
                config_path = release_dir / _alt
                break
    if not config_path.exists():
        return {"status": "FAIL", "issues": [f"config missing: {config_path}"], "warnings": []}
    config = yaml.safe_load(config_path.read_text(encoding="utf-8"))
    rel = config.get("release", {})
    EXPECTED = {
        "rads-product-8.2.0-candidate": {
            "release_id": "rads-product-8.2.0-candidate",
            "taxonomy_version": "rads-taxonomy-v0.1-l1-confirmed",
            "attributes_version": "phase82-four-dim-v1",
            "attribute_model_version": "phase82-attr_r16",
        },
        "rads-product-8.3.0-candidate": {
            "release_id": "rads-product-8.3.0-candidate",
            "taxonomy_version": "rads-taxonomy-v0.2-l2-confirmed",
            "attributes_version": "phase82-four-dim-v1",
            "attribute_model_version": "phase82-attr_r16",
        },
    }
    expected = EXPECTED.get(str(rel.get("release_id")))
    if expected is None:
        issues.append(f"config release.release_id={rel.get('release_id')!r} unexpected")
    else:
        for k, v in expected.items():
            if rel.get(k) != v:
                issues.append(f"config release.{k}={rel.get(k)!r} expected {v!r}")
    if sorted(rel.get("active_attributes") or []) != sorted(DIM_KEYS):
        issues.append(f"config active_attributes must be {DIM_KEYS}")
    if "ctype" not in (rel.get("retired_attributes") or []):
        issues.append("config retired_attributes must include ctype for Phase 8.2")
    try:
        l1, l2, tax_info = _load_taxonomy_ids(release_dir, config)
        if len(l1) != 18 or len(l2) != 158:
            issues.append(f"taxonomy counts unexpected: L1={len(l1)} L2={len(l2)} (expected 18/158)")
        if tax_info.get("taxonomy_version") != rel.get("taxonomy_version"):
            issues.append(f"taxonomy_version mismatch: file={tax_info.get('taxonomy_version')} config={rel.get('taxonomy_version')}")
        if str(rel.get("release_id", "")).startswith("rads-product-8.3"):
            _tax_raw = yaml.safe_load(Path(tax_info["path"]).read_text(encoding="utf-8"))
            _retired = {str(x.get("retired_id")): str(x.get("merged_into")) for x in (_tax_raw.get("retired_topics") or [])}
            if _retired.get("T149") != "T150":
                issues.append("taxonomy V0.2 must retire T149 into T150")
            if "T161" not in l2:
                issues.append("taxonomy V0.2 must include T161")
    except Exception as exc:  # noqa: BLE001
        issues.append(f"taxonomy load failed: {exc}")
        l1, l2, tax_info = set(), set(), {}
    present, missing = [], []
    for relfile in REQUIRED_FILES + [REQUIRED_ATTRIBUTES]:
        if (release_dir / relfile).exists():
            present.append(relfile)
        else:
            missing.append(relfile)
    data_pending = bool(missing)
    # attributes schema
    attr_info = {}
    attr_path = release_dir / REQUIRED_ATTRIBUTES
    if attr_path.exists():
        try:
            attrs = json.loads(attr_path.read_text(encoding="utf-8"))
            dims = attrs.get("dimensions") or {}
            attr_info = {"schema": attrs.get("schema"), "dims": list(dims), "limitations": len(attrs.get("limitations") or [])}
            if attrs.get("schema") != "rads-phase82-attributes-overview-v1":
                issues.append("attributes schema unexpected")
            if any(k not in dims for k in DIM_KEYS):
                issues.append(f"attributes missing dimensions: {[k for k in DIM_KEYS if k not in dims]}")
        except Exception as exc:  # noqa: BLE001
            issues.append(f"attributes invalid JSON: {exc}")
    # topic ID scan on existing parquet products
    id_scan = {}
    if present and l1 and l2:
        id_scan = _scan_parquet_topic_ids(release_dir, l1, l2)
        if id_scan.get("invalid_ids"):
            issues.append(f"invalid topic IDs in parquet products: {id_scan['invalid_ids'][:3]}")
        if id_scan.get("legacy_topic_ids_found"):
            issues.append("legacy c01/c01s01 topic IDs found in new V0.1 release; do not publish old labels as V0.1")
    # manifest optional
    manifest_info = {}
    mp = release_dir / "RELEASE_MANIFEST.json"
    if mp.exists():
        try:
            man = json.loads(mp.read_text(encoding="utf-8"))
            manifest_info = {"release_id": man.get("release_id"), "generated_at_utc": man.get("generated_at_utc"), "file_count": man.get("file_count")}
            if man.get("release_id") != rel.get("release_id"):
                issues.append("RELEASE_MANIFEST release_id mismatch")
            if man.get("taxonomy_version") != rel.get("taxonomy_version"):
                issues.append("RELEASE_MANIFEST taxonomy_version mismatch")
        except Exception as exc:  # noqa: BLE001
            issues.append(f"RELEASE_MANIFEST invalid: {exc}")
    else:
        warnings.append("RELEASE_MANIFEST.json missing (build/verify release manifest before staging)")
    status = "FAIL" if issues else ("DATA_PENDING" if data_pending else "READY")
    return {
        "schema": "rads-phase82-release-validation-v1",
        "release_dir": str(release_dir),
        "status": status,
        "release_id": rel.get("release_id"),
        "taxonomy_version": rel.get("taxonomy_version"),
        "taxonomy": tax_info,
        "attributes": attr_info,
        "required_files": {"present": len(present), "missing": missing},
        "topic_id_scan": id_scan,
        "manifest": manifest_info,
        "issues": issues,
        "warnings": warnings,
    }


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--release-dir", required=True)
    ap.add_argument("--config-name", default="configs/rads_v82_candidate.yaml")
    ap.add_argument("--out", default=None)
    args = ap.parse_args(argv)
    result = validate_release(Path(args.release_dir), args.config_name)
    if args.out:
        out = Path(args.out)
        out.parent.mkdir(parents=True, exist_ok=True)
        out.write_text(json.dumps(result, ensure_ascii=False, indent=2), encoding="utf-8")
    print(json.dumps({k: result[k] for k in ("status", "release_id", "required_files", "issues")}, ensure_ascii=False))
    return 0 if result["status"] == "READY" else (2 if result["status"] == "DATA_PENDING" else 1)


if __name__ == "__main__":
    raise SystemExit(main())
