#!/usr/bin/env python3
"""Serve the Phase 4.2 read-only API.

Conservative defaults for a 4 vCPU / 8 GB host: a single worker, bounded
concurrency and no reload. The service never loads PyTorch, CUDA or any
transformer model.
"""
from __future__ import annotations

import argparse
import os
import sys
from pathlib import Path

SCRIPT = Path(__file__).resolve()
PROJECT_ROOT = SCRIPT.parents[1]
sys.path.insert(0, str(PROJECT_ROOT / "src"))


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=8080)
    parser.add_argument("--workers", type=int, default=1)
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

    import uvicorn

    from national_agent.phase42.api import get_app

    uvicorn.run(
        get_app(),
        host=args.host,
        port=args.port,
        workers=args.workers,
        log_level="info",
        access_log=True,
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
