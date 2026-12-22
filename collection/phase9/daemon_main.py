from __future__ import annotations

import argparse
import json
from pathlib import Path

from .engine import Engine


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--runtime", type=Path, required=True)
    ap.add_argument("--config", type=Path, required=True)
    ap.add_argument("--max-runtime-s", type=float, default=None)
    ap.add_argument("--max-iterations", type=int, default=None)
    ap.add_argument("--no-export", action="store_true")
    a = ap.parse_args()
    cfg = json.loads(a.config.read_text(encoding="utf-8"))
    eng = Engine(a.runtime, cfg)
    try:
        stats = eng.run(max_iterations=a.max_iterations, max_runtime_s=a.max_runtime_s,
                        run_mode="supervised_cycle" if a.max_runtime_s else "daemon",
                        export_at_end=not a.no_export)
        print(json.dumps({"run_result": "ok", "stats": stats}, ensure_ascii=False), flush=True)
    finally:
        eng.close()


if __name__ == "__main__":
    main()
