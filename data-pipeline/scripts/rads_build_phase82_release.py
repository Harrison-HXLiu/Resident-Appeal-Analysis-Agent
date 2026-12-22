#!/usr/bin/env python3
"""One-command controlled-environment Phase 8.2 release builder.

Pipeline (run where the formal facts table is available; never upload raw facts):
1. merge V0.1 candidate labels into the formal V3 facts copy (legacy columns preserved,
   unmatched rows flagged not_in_rescan_pool);
2. build statistics/map products with rads_v82_candidate config;
3. build reports/report_index.parquet from product tables;
4. build clean cloud release package (facts excluded by policy) + manifest;
5. verify package integrity and run the Phase 8.2 release validator (must be READY).

Synthetic data is fine for testing; real data requires full-scan completion and approval.
"""
from __future__ import annotations

import argparse
import importlib.util
import json
import os
import shutil
import sys
import time
from pathlib import Path

import polars as pl
import yaml

PROJECT_ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(PROJECT_ROOT / "src"))
SCRIPT_DIR = Path(__file__).resolve().parent


def _load_script(name: str):
    spec = importlib.util.spec_from_file_location(name, SCRIPT_DIR / f"{name}.py")
    mod = importlib.util.module_from_spec(spec)
    assert spec.loader is not None
    spec.loader.exec_module(mod)
    return mod


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--facts-in", required=True, help="formal legacy research_facts_v3.parquet (controlled env)")
    ap.add_argument("--labels", required=True, help="candidate_labels_v3_r16.parquet")
    ap.add_argument("--build-root", required=True, help="controlled build root (will hold raw facts; do not publish)")
    ap.add_argument("--package-out", required=True, help="clean cloud release package output dir")
    ap.add_argument("--attributes-overview", default=None)
    ap.add_argument("--four-dim", default=None, help="FOUR_DIM_COVERAGE_QUALITY_V1.json (if attributes-overview not given)")
    ap.add_argument("--config", default=str(PROJECT_ROOT / "configs" / "rads_v82_candidate.yaml"))
    ap.add_argument("--taxonomy", default=str(PROJECT_ROOT / "configs" / "taxonomy_phase82_v01.yaml"))
    ap.add_argument("--release-id", default="rads-phase82-v3_r16-research-candidate")
    ap.add_argument("--pool-chunks", default=None, help="controlled dedup pool chunks (pid/content_hash) to enable content_hash inheritance")
    ap.add_argument("--apply-overrides", action="store_true", help="apply reviewed geography overrides + statistics_eligible (streaming, low memory)")
    ap.add_argument("--geography-overrides", default=None, help="override yaml (default repo configs/geography_overrides_v1.yaml)")
    ap.add_argument("--facts-projection-report", default=None, help="privacy projection audit json when overrides were pre-applied before server-side build")
    ap.add_argument("--report-out", required=True)
    args = ap.parse_args(argv)

    build_root = Path(args.build_root).expanduser().resolve()
    package_out = Path(args.package_out).expanduser().resolve()
    if not build_root.exists():
        build_root.mkdir(parents=True)
    for sub in ("configs", "dictionaries", "statistics", "map", "reports", "contracts", "facts"):
        (build_root / sub).mkdir(parents=True, exist_ok=True)
    cfg_dst = build_root / "configs" / Path(args.config).name
    tax_name = Path(args.taxonomy).name
    tax_dst = build_root / "configs" / tax_name
    shutil.copy2(args.config, cfg_dst)
    _cfg_text = cfg_dst.read_text(encoding="utf-8")
    if "data_updated_at:" not in _cfg_text.split("inputs:", 1)[0]:
        _stamp = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
        _cfg_text = _cfg_text.replace("release:\n", "release:\n  data_updated_at: '" + _stamp + "'\n", 1)
        cfg_dst.write_text(_cfg_text, encoding="utf-8")
    shutil.copy2(args.taxonomy, tax_dst)
    shutil.copy2(args.taxonomy, build_root / "dictionaries" / tax_name)
    _tax_raw = yaml.safe_load(Path(args.taxonomy).read_text(encoding="utf-8"))
    _taxonomy_version = str(_tax_raw.get("taxonomy_version", ""))
    # attributes overview
    attr_dst = build_root / "statistics" / "attributes_overview.json"
    if args.attributes_overview:
        shutil.copy2(args.attributes_overview, attr_dst)
    elif args.four_dim:
        bmod = _load_script("rads_build_phase82_attributes")
        payload = bmod.build_overview(Path(args.four_dim))
        attr_dst.write_text(json.dumps(payload, ensure_ascii=False, indent=2), encoding="utf-8")
    else:
        raise SystemExit("provide --attributes-overview or --four-dim")

    # 1) merge V0.1 labels into formal facts copy (streaming path for real full facts:
    #    PID direct + content_hash dedup inheritance + reviewed geography overrides)
    merge_mod = _load_script("rads_merge_phase82_v01_labels")
    facts_out = build_root / "facts" / "research_facts_v3.parquet"
    if args.pool_chunks or args.apply_overrides:
        ovp = Path(args.geography_overrides) if args.geography_overrides else (PROJECT_ROOT / "configs" / "geography_overrides_v1.yaml")
        merge_report = merge_mod.merge_facts_streaming(
            Path(args.facts_in), Path(args.labels), facts_out,
            pool_chunks=args.pool_chunks,
            overrides_path=ovp if args.apply_overrides else None,
            release_id=args.release_id, taxonomy_version=_taxonomy_version,
        )
        if args.facts_projection_report and Path(args.facts_projection_report).exists():
            _proj = json.loads(Path(args.facts_projection_report).read_text(encoding="utf-8"))
            merge_report["preapplied_overrides"] = _proj.get("override")
            merge_report["preapplied_override_hits"] = _proj.get("override_hits")
            merge_report["facts_projection_report"] = args.facts_projection_report
    else:
        labels = merge_mod.load_labels(Path(args.labels))
        facts = pl.read_parquet(args.facts_in)
        merged, merge_report = merge_mod.merge_facts(facts, labels, args.release_id, taxonomy_version=_taxonomy_version)
        merged.write_parquet(facts_out, compression="zstd")
    merge_report["facts_out"] = str(facts_out)

    # 2) env + build_statistics
    os.environ["RADS_CONFIG_PATH"] = str(cfg_dst)
    os.environ["RADS_DATA_ROOT"] = str(build_root)
    os.environ["RADS_RELEASE_ROOT"] = str(build_root)
    os.environ["RADS_CACHE_ROOT"] = str(build_root / ".cache")
    from national_agent.phase42.config import get_config, reset_config_cache
    reset_config_cache()
    cfg = get_config()
    from national_agent.phase42.statistics import build_statistics
    stats_report = build_statistics(cfg, log=lambda *a: None)

    # 3) report index
    from national_agent.phase42.factpack import ProductStore, build_eligibility_index
    from national_agent.phase42.taxonomy import Taxonomy
    taxonomy = Taxonomy(cfg.input_path("taxonomy"), department_map=cfg.section("taxonomy_departments"))
    store = ProductStore(cfg=cfg, taxonomy=taxonomy)
    index = build_eligibility_index(store)
    reports_dir = cfg.output_path("reports_dir")
    reports_dir.mkdir(parents=True, exist_ok=True)
    index.write_parquet(reports_dir / "report_index.parquet", compression="zstd")

    # 4) clean release package (facts excluded)
    from national_agent.phase42.release import build_package, verify_package, detect_corruption
    manifest = build_package(cfg, package_out)
    verification = verify_package(package_out)
    corruption = detect_corruption(package_out)

    # 5) Phase 8.2 validator on clean package
    val_mod = _load_script("rads_validate_phase82_release")
    validation = val_mod.validate_release(package_out, config_name=f"configs/{cfg_dst.name}")

    report = {
        "schema": "rads-phase82-release-build-v1",
        "generated_at": time.strftime("%Y-%m-%dT%H:%M:%S%z"),
        "build_root": str(build_root),
        "package_out": str(package_out),
        "merge": {k: merge_report.get(k) for k in ("rows", "matched_rows", "matched_direct_rows", "matched_inherited_rows", "unmatched_rows", "ok_rows", "flagged_rows", "label_rows", "statistics_eligible_rows", "release_id", "taxonomy_version", "inheritance_policy", "override")},
        "statistics": {
            "rows": stats_report["overview"].get("current_identity_rows"),
            "topic_ok_rows": stats_report["overview"].get("topic_ok_rows"),
            "distinct_l1": stats_report["overview"].get("distinct_l1"),
            "distinct_l2": stats_report["overview"].get("distinct_l2"),
            "artifact_count": len(stats_report["artifacts"]),
        },
        "report_index_rows": index.height,
        "report_index_cities": index["reporting_city_id"].n_unique() if index.height else 0,
        "package": {"file_count": manifest["file_count"], "total_mib": manifest["total_mib"], "verify_ok": verification.get("ok"), "corruption_detect_ok": bool(corruption.get("detected_while_corrupted") and corruption.get("ok_after_restore"))},
        "validator": {"status": validation["status"], "required_files": validation["required_files"], "issues": validation["issues"]},
        "ok": bool(validation["status"] == "READY" and verification.get("ok") and not validation["issues"] and manifest["file_count"] > 0),
        "warning": "build_root contains raw facts; keep controlled; package_out is clean and contains no facts (build_package excludes facts/).",
    }
    rp = Path(args.report_out)
    rp.parent.mkdir(parents=True, exist_ok=True)
    rp.write_text(json.dumps(report, ensure_ascii=False, indent=2), encoding="utf-8")
    print(json.dumps({k: report[k] for k in ("ok", "merge", "statistics", "report_index_rows", "package", "validator")}, ensure_ascii=False))
    return 0 if report["ok"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
