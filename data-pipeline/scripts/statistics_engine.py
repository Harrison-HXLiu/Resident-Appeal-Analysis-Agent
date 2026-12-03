#!/usr/bin/env python3
"""Run deterministic non-semantic Phase 3 statistics over the masked RC2 overlay."""
from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

SCRIPT = Path(__file__).resolve()
PROJECT_ROOT = SCRIPT.parents[1]
AGENT_ROOT = SCRIPT.parents[4]
sys.path.insert(0, str(PROJECT_ROOT / "src"))

from national_agent.statistics.engine import run_statistics  # noqa: E402

DEFAULT_OVERLAY = AGENT_ROOT / "_phase26_recovery_v2" / "overlay" / "rads_phase2_overlay_v2"
DEFAULT_OUTPUT = AGENT_ROOT / "_phase3_classification_statistics" / "statistics_results"


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--overlay", default=str(DEFAULT_OVERLAY))
    parser.add_argument("--output", default=str(DEFAULT_OUTPUT))
    parser.add_argument("--min-cell", type=int, default=50)
    parser.add_argument("--sample-city", action="append", default=[])
    args = parser.parse_args()
    result = run_statistics(
        args.overlay, args.output, min_cell=args.min_cell, sample_cities=tuple(args.sample_city),
    )
    print(json.dumps({
        "rows": result["manifest"]["rows"],
        "output": result["manifest"]["output"],
        "status": result["manifest"]["status"],
        "validation": {
            key: result["validation"][key]
            for key in ("city_reconciles", "quarter_reconciles", "message_id_unique", "pilot_cities")
        },
        "unavailable_metrics": result["national"]["unavailable_metrics"],
    }, ensure_ascii=False, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
