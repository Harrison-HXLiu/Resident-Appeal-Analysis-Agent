#!/bin/bash
# Phase 8.2 — auto-start resumable full attr_r16 batch after the real-sample benchmark passes sanity checks.
set -u
JOBS=/root/autodl-tmp/rads/control/jobs
OUT=/root/autodl-tmp/rads/outputs/phase82/attr_batch_bench
A=/root/autodl-tmp/rads/outputs/phase82/attr_batch_full_v1
CODE=/root/autodl-tmp/rads/code/phase82
PY=/root/autodl-tmp/rads/venv/bin/python
export PYTHONIOENCODING=utf-8
mkdir -p "$A"
echo "WAIT_ATTR_BENCH_RC $(date '+%F %T')"
for i in $(seq 1 14400); do [ -f "$JOBS/p82_attr_bench.rc" ] && break; sleep 30; done
if [ ! -f "$JOBS/p82_attr_bench.rc" ]; then echo "TIMEOUT waiting p82_attr_bench.rc"; exit 2; fi
BRC=$(cat "$JOBS/p82_attr_bench.rc" 2>/dev/null)
echo "ATTR_BENCH_RC=$BRC $(date '+%F %T')"
[ "$BRC" = "0" ] || { echo "benchmark failed rc=$BRC"; exit 1; }
"$PY" - <<'PY' || exit 1
import json, sys
j=json.load(open("/root/autodl-tmp/rads/outputs/phase82/attr_batch_bench/ATTR_BATCH_BENCH_V1.json",encoding="utf-8"))
print("bench", {k:j.get(k) for k in ("rows","batch_size","elapsed_s","rows_per_s","nature_parse_rate","sentiment_parse_rate","eta_hours_for_1992550_rows","peak_alloc_gib")})
if int(j.get("rows",0))!=300:
    print("BENCH_BAD rows"); sys.exit(1)
if float(j.get("nature_parse_rate",0) or 0) < 0.90 or float(j.get("sentiment_parse_rate",0) or 0) < 0.90:
    print("BENCH_LOW_PARSE_RATE; review before full batch"); sys.exit(1)
if float(j.get("rows_per_s",0) or 0) <= 0:
    print("BENCH_NO_THROUGHPUT"); sys.exit(1)
print("BENCH_SANITY_PASS; starting full resumable batch (batch_size=16, tile_rows=20000)")
PY
echo "ATTR_FULL_START $(date '+%F %T')"
"$PY" "$CODE/phase82_attr_batch_full.py" --batch-size 16 --tile-rows 20000 > "$A/full_batch.log" 2>&1
rc=$?
echo "ATTR_FULL_RC=$rc $(date '+%F %T')"
if [ "$rc" != "0" ]; then tail -60 "$A/full_batch.log"; exit "$rc"; fi
tail -5 "$A/full_batch.log"
echo "P82_ATTR_FULL_AUTO_DONE $(date '+%F %T')"
