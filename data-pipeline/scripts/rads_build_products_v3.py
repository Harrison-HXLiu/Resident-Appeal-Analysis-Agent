#!/usr/bin/env python3
"""Build the Phase 4.2 V3 pre-aggregated statistics and map products.

Reads the unified V3 fact table and writes every national, provincial, city,
city-quarter, city-month, topic, ctype, department, reply-coverage,
reply-interval, quality and time-coverage product, plus the map indexes.
"""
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
from national_agent.phase42.statistics import build_statistics  # noqa: E402


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--config", default=None)
    parser.add_argument("--data-root", default=None)
    parser.add_argument("--release-root", default=None)
    parser.add_argument("--cache-root", default=None)
    parser.add_argument("--out", default=None, help="write the build report JSON here")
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

    report = build_statistics(cfg)
    if args.out:
        out = Path(args.out)
        out.parent.mkdir(parents=True, exist_ok=True)
        out.write_text(json.dumps(report, ensure_ascii=False, indent=2), encoding="utf-8")
    print(json.dumps(report["overview"], ensure_ascii=False, indent=2))
    print(f"artifacts={len(report['artifacts'])}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
