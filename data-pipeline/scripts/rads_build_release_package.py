#!/usr/bin/env python3
"""Build, verify and corruption-test the cloud release package."""
from __future__ import annotations

import argparse
import json
import os
import sys
from pathlib import Path

SCRIPT = Path(__file__).resolve()
PROJECT_ROOT = SCRIPT.parents[1]
sys.path.insert(0, str(PROJECT_ROOT / "src"))

from national_agent.phase42.config import get_config, reset_config_cache  # noqa: E402
from national_agent.phase42.release import (  # noqa: E402
    build_package,
    detect_corruption,
    verify_package,
)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--out-dir", required=True)
    parser.add_argument("--evidence-out", required=True)
    parser.add_argument("--config", default=None)
    parser.add_argument("--data-root", default=None)
    parser.add_argument("--release-root", default=None)
    parser.add_argument("--cache-root", default=None)
    args = parser.parse_args(argv)

    if args.config:
        os.environ["RADS_CONFIG_PATH"] = args.config
    if args.data_root:
        os.environ["RADS_DATA_ROOT"] = args.data_root
    if args.release_root:
        os.environ["RADS_RELEASE_ROOT"] = args.release_root
    if args.cache_root:
        os.environ["RADS_CACHE_ROOT"] = args.cache_root
    reset_config_cache()
    cfg = get_config()

    out_dir = Path(args.out_dir)
    manifest = build_package(cfg, out_dir)
    verification = verify_package(out_dir)
    corruption = detect_corruption(out_dir)

    evidence = {
        "gate": "B8",
        "package_dir": str(out_dir),
        "package_version": manifest["package_version"],
        "file_count": manifest["file_count"],
        "total_bytes": manifest["total_bytes"],
        "total_mib": manifest["total_mib"],
        "under_3gb": manifest["total_bytes"] < 3 * 1024 * 1024 * 1024,
        "verification": verification,
        "corruption_test": corruption,
        "excluded_policy": manifest["excluded_policy"],
        "skipped": manifest["skipped"],
        "contains_resident_fact_table": any(
            f["path"].endswith("research_facts_v3.parquet") for f in manifest["files"]
        ),
        "contains_model_weights": any(
            f["path"].endswith((".pt", ".pkl", ".safetensors")) for f in manifest["files"]
        ),
    }
    evidence["all_passed"] = (
        verification["ok"]
        and corruption["detected_while_corrupted"]
        and corruption["ok_after_restore"]
        and evidence["under_3gb"]
        and not evidence["contains_resident_fact_table"]
        and not evidence["contains_model_weights"]
    )

    out = Path(args.evidence_out)
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(json.dumps(evidence, ensure_ascii=False, indent=2), encoding="utf-8")
    print(json.dumps({k: evidence[k] for k in ("file_count", "total_mib", "under_3gb", "all_passed")}, ensure_ascii=False, indent=2))
    return 0 if evidence["all_passed"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
