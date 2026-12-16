#!/bin/bash
# Phase 8.2 attribute (attr_r16) throughput benchmark: waits for full scan rc, then runs on real pool sample.
set -u
JOBS=/root/autodl-tmp/rads/control/jobs
CODE=/root/autodl-tmp/rads/code/phase82
OUT=/root/autodl-tmp/rads/outputs/phase82/attr_batch_bench
PY=/root/autodl-tmp/rads/venv/bin/python
mkdir -p "$OUT"
echo "WAIT_SCAN_RC $(date '+%F %T')"
for i in $(seq 1 14400); do [ -f "$JOBS/p82_full_scan.rc" ] && break; sleep 30; done
if [ ! -f "$JOBS/p82_full_scan.rc" ]; then echo "TIMEOUT waiting p82_full_scan.rc"; exit 2; fi
SRC=$(cat "$JOBS/p82_full_scan.rc" 2>/dev/null)
echo "SCAN_RC=$SRC $(date '+%F %T')"
[ "$SRC" = "0" ] || { echo "scan failed rc=$SRC; skip attribute benchmark"; exit 1; }
nvidia-smi --query-gpu=memory.used,memory.total,utilization.gpu --format=csv,noheader || true
"$PY" "$CODE/phase82_attr_batch_bench.py"   --input /root/autodl-tmp/rads/datasets/phase82/national_pool_v1/pool_chunk_00.parquet   --text-col text --rows 300 --batch-size 16 --max-chars 800 --max-new 24   --out "$OUT/ATTR_BATCH_BENCH_V1.json" > "$OUT/ATTR_BATCH_BENCH_V1.log" 2>&1
rc=$?
echo "ATTR_BENCH_RC=$rc $(date '+%F %T')"
if [ "$rc" != "0" ]; then tail -40 "$OUT/ATTR_BATCH_BENCH_V1.log"; exit "$rc"; fi
cat "$OUT/ATTR_BATCH_BENCH_V1.json"
echo "P82_ATTR_BENCH_DONE $(date '+%F %T')"
