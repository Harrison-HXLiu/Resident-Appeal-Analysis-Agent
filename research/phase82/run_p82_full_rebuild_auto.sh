#!/bin/bash
# Phase 8.2 — wait for full attr_r16 batch job rc, then rebuild full clean package v2 with actual overview.
set -u
JOBS=/root/autodl-tmp/rads/control/jobs
echo "WAIT_ATTR_FULL_RC $(date '+%F %T')"
for i in $(seq 1 172800); do [ -f "$JOBS/p82_attr_full_auto.rc" ] && break; sleep 30; done
if [ ! -f "$JOBS/p82_attr_full_auto.rc" ]; then echo "TIMEOUT waiting p82_attr_full_auto.rc"; exit 2; fi
RC=$(cat "$JOBS/p82_attr_full_auto.rc" 2>/dev/null)
echo "ATTR_FULL_AUTO_RC=$RC $(date '+%F %T')"
[ "$RC" = "0" ] || { echo "attr full batch failed rc=$RC"; exit 1; }
bash /root/autodl-tmp/rads/code/phase82/run_p82_full_rebuild_after_attr.sh
