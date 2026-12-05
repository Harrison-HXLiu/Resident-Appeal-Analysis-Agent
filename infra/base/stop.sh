#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ENV_FILE="$SCRIPT_DIR/.env"
COMPOSE_FILE="$SCRIPT_DIR/docker-compose.yml"

usage() {
    cat <<'EOF'
Usage: stop.sh

Stop and remove Resident Appeal Analysis base middleware containers while preserving persistent data.
EOF
}

if [[ "${1:-}" == "-h" || "${1:-}" == "--help" ]]; then
    usage
    exit 0
fi

if ! command -v docker >/dev/null 2>&1 || ! docker compose version >/dev/null 2>&1; then
    echo "ERROR: docker / docker compose is not available." >&2
    exit 1
fi

if [[ -f "$ENV_FILE" ]]; then
    docker compose --env-file "$ENV_FILE" -f "$COMPOSE_FILE" down
    set -a
    # shellcheck disable=SC1090
    source "$ENV_FILE"
    set +a
else
    echo "WARN: $ENV_FILE not found, running compose down without --env-file." >&2
    docker compose -f "$COMPOSE_FILE" down
fi

echo "Base middleware containers stopped. Persistent data under DATA_ROOT (${DATA_ROOT:-./data}) is preserved."
