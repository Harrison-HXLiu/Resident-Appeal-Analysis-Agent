#!/usr/bin/env bash
# Liveness + readiness probe for the RADS API.
set -uo pipefail

BASE="${1:-http://127.0.0.1:8080}"

health="$(curl -fsS --max-time 5 "${BASE}/health" || true)"
if [ -z "${health}" ]; then
  echo "HEALTH_FAILED"
  exit 1
fi
echo "HEALTH_OK ${health}"

ready_code="$(curl -s -o /dev/null -w '%{http_code}' --max-time 15 "${BASE}/ready")"
if [ "${ready_code}" != "200" ]; then
  echo "READY_FAILED status=${ready_code}"
  exit 2
fi
echo "READY_OK"
