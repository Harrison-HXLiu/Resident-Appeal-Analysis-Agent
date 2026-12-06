#!/usr/bin/env bash
# Start the RADS read-only API in the foreground (used by systemd and by manual runs).
set -euo pipefail

APP_DIR="${APP_DIR:-/opt/rads/app}"
VENV_PY="${VENV_PY:-/opt/rads/venv/bin/python}"

cd "${APP_DIR}"
exec "${VENV_PY}" scripts/rads_serve_api.py \
  --host "${RADS_HOST:-127.0.0.1}" \
  --port "${RADS_PORT:-8080}" \
  --workers "${RADS_WORKERS:-1}"
