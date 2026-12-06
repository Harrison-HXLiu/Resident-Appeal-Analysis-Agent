#!/usr/bin/env python3
"""Run the RADS business backend."""
from __future__ import annotations

import argparse
import os
import sys
from pathlib import Path

SCRIPT = Path(__file__).resolve()
sys.path.insert(0, str(SCRIPT.parent))


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--host", default=None)
    parser.add_argument("--port", type=int, default=None)
    args = parser.parse_args(argv)

    import uvicorn

    from backend.app.api.app import get_app
    from backend.app.config import get_settings

    settings = get_settings()
    host = args.host or settings.host
    port = args.port or settings.port
    uvicorn.run(get_app(), host=host, port=port, workers=1, log_level="info")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
