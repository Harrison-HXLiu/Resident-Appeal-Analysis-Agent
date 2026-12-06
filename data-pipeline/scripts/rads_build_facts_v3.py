#!/usr/bin/env python3
"""Build the unified Phase 4.2 V3 research fact table.

Reads the frozen V2 fact table, the national V3 topic candidate, the national
ctype candidate, the verified reporting-city map and the frozen date policy, and
writes ``research_facts_v3.parquet`` plus its manifest.

Paths come from ``RADS_DATA_ROOT`` / ``RADS_RELEASE_ROOT`` / ``RADS_CACHE_ROOT``
and ``configs/rads_v3.yaml``; no machine-specific path is embedded here.
"""
from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

SCRIPT = Path(__file__).resolve()
PROJECT_ROOT = SCRIPT.parents[1]
sys.path.insert(0, str(PROJECT_ROOT / "src"))

from national_agent.phase42.config import get_config  # noqa: E402
from national_agent.phase42.facts import build_facts_v3  # noqa: E402


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--config", default=None, help="override RADS_CONFIG_PATH")
    parser.add_argument("--data-root", default=None, help="override RADS_DATA_ROOT")
    parser.add_argument("--release-root", default=None, help="override RADS_RELEASE_ROOT")
    parser.add_argument("--cache-root", default=None, help="override RADS_CACHE_ROOT")
    args = parser.parse_args(argv)

    import os

    if args.config:
        os.environ["RADS_CONFIG_PATH"] = args.config
    if args.data_root:
        os.environ["RADS_DATA_ROOT"] = args.data_root
    if args.release_root:
        os.environ["RADS_RELEASE_ROOT"] = args.release_root
    if args.cache_root:
        os.environ["RADS_CACHE_ROOT"] = args.cache_root

    from national_agent.phase42.config import reset_config_cache

    reset_config_cache()
    cfg = get_config()

    manifest = build_facts_v3(cfg)
    print(json.dumps({k: v for k, v in manifest.items() if k not in {"geo_summary"}}, ensure_ascii=False, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
