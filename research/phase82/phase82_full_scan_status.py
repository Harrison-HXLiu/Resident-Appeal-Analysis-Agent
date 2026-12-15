#!/usr/bin/env python3
"""Phase 8.2 — update FULL_SCAN_PROGRESS_V1.json for national_rescan_v2_2026 full pool scan."""
from __future__ import annotations

import glob
import json
import time
from pathlib import Path

BASE = Path("/root/autodl-tmp/rads/outputs/phase82/national_rescan_v2_2026")
MAN = BASE / "FULL_SCAN_MANIFEST_V1.json"
OUT_DIR = BASE / "full_scan_v1"
PROG = BASE / "FULL_SCAN_PROGRESS_V1.json"


def main():
    man = json.load(open(MAN, encoding="utf-8"))
    expected = {int(s["shard"]): int(s["rows"]) for s in man["shards"]}
    n_total = int(man["total_rows"])
    n_jsons = sorted(glob.glob(str(OUT_DIR / "shard_*.json")))
    done_rows = 0; parse_w = 0.0; legal_w = 0.0; time_sum = 0.0
    done_shards = 0
    for jf in n_jsons:
        pf = jf.replace(".json", ".pred.parquet")
        if not Path(pf).exists() or Path(pf).stat().st_size == 0:
            continue
        try:
            j = json.load(open(jf, encoding="utf-8"))
        except Exception:
            continue
        n = int(j.get("n", 0))
        if n <= 0:
            continue
        done_shards += 1
        done_rows += n
        parse_w += n * float(j.get("parse_rate", 0) or 0)
        legal_w += n * float(j.get("legal_l2_rate", 0) or 0)
        time_sum += float(j.get("total_s", 0) or 0)
    elapsed_total = time_sum
    prog = {
        "schema": "rads-national-full-scan-progress-v1", "updated_at": time.strftime("%Y-%m-%dT%H:%M:%S%z"),
        "namespace": "national_rescan_v2_2026", "status": "RUNNING" if done_rows < n_total else "DONE",
        "n_shards_total": int(man["n_shards"]), "n_shards_done": done_shards,
        "rows_total": n_total, "rows_done": int(done_rows), "pct_done": round(100.0 * done_rows / max(1, n_total), 4),
        "parse_rate_done": round(parse_w / max(1, done_rows), 5), "legal_l2_rate_done": round(legal_w / max(1, done_rows), 5),
        "sum_shard_total_s": round(time_sum, 1), "samples_per_s": round(done_rows / max(1e-6, time_sum), 3) if time_sum else None,
        "est_total_hours_at_current_rate": round((n_total - done_rows) / max(1e-6, (done_rows / time_sum)) / 3600, 2) if time_sum and done_rows < n_total else None,
        "adapter": man.get("route"), "note": "Incremental resumable scan; every completed shard has .json + .pred.parquet. Do not claim full completion until rows_done == rows_total."}
    PROG.write_text(json.dumps(prog, ensure_ascii=False, indent=2), encoding="utf-8")
    print(json.dumps({k: prog[k] for k in ["status", "n_shards_done", "rows_done", "pct_done", "parse_rate_done", "legal_l2_rate_done", "samples_per_s"]}, ensure_ascii=False))


if __name__ == "__main__":
    main()
