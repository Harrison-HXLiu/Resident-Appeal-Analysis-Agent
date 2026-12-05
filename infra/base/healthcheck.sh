#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ENV_FILE="$SCRIPT_DIR/.env"
COMPOSE_FILE="$SCRIPT_DIR/docker-compose.yml"

if [[ "${1:-}" == "-h" || "${1:-}" == "--help" ]]; then
    echo "Usage: healthcheck.sh"
    echo "Verify PostgreSQL+pgvector, SCRAM app authentication, and MinIO readiness."
    exit 0
fi

if [[ ! -f "$ENV_FILE" ]]; then
    echo "ERROR: Missing $ENV_FILE." >&2
    exit 1
fi

set -a
# shellcheck disable=SC1090
source "$ENV_FILE"
set +a

compose_cmd=(docker compose --env-file "$ENV_FILE" -f "$COMPOSE_FILE")

check_health_status() {
    local service="$1"
    local cid
    cid="$("${compose_cmd[@]}" ps -q "$service")"
    if [[ -z "$cid" ]]; then
        echo "FAIL: Service '$service' is not running." >&2
        return 1
    fi
    local status
    status="$(docker inspect --format '{{if .State.Health}}{{.State.Health.Status}}{{else}}{{.State.Status}}{{end}}' "$cid")"
    if [[ "$status" != "healthy" ]]; then
        echo "FAIL: Service '$service' status is '$status' (expected 'healthy')." >&2
        return 1
    fi
    echo "[PASS] $service container health = $status"
}

check_health_status "postgres"
check_health_status "minio"

echo "Checking PostgreSQL extensions (vector, pg_trgm, pgcrypto)..."
"${compose_cmd[@]}" exec -T postgres psql \
    -U "$POSTGRES_USER" \
    -d "$POSTGRES_DB" \
    -c "SELECT extname, extversion FROM pg_extension WHERE extname IN ('vector','pg_trgm','pgcrypto') ORDER BY extname;"

echo "Testing PostgreSQL application role TCP authentication ($POSTGRES_APP_USER)..."
"${compose_cmd[@]}" exec -T -e PGPASSWORD="$POSTGRES_APP_PASSWORD" postgres psql \
    -h 127.0.0.1 \
    -U "$POSTGRES_APP_USER" \
    -d "$POSTGRES_DB" \
    -c "SELECT current_user AS app_role, vector_dims('[1,2,3]'::vector) AS pgvector_dims;"

init_cid="$("${compose_cmd[@]}" ps -a -q minio-init)"
if [[ -z "$init_cid" ]]; then
    echo "FAIL: minio-init container not found." >&2
    exit 1
fi
init_exit="$(docker inspect --format '{{.State.ExitCode}}' "$init_cid")"
if [[ "$init_exit" != "0" ]]; then
    echo "FAIL: minio-init exit code is '$init_exit' (expected 0)." >&2
    exit 1
fi
echo "[PASS] minio-init exit code = 0"

echo "Checking MinIO live endpoint..."
if command -v curl >/dev/null 2>&1 && [[ "${BIND_HOST:-127.0.0.1}" == "127.0.0.1" || "${BIND_HOST:-127.0.0.1}" == "0.0.0.0" ]]; then
    curl -fsS "http://127.0.0.1:${MINIO_API_PORT:-9000}/minio/health/live" >/dev/null
    echo "[PASS] MinIO HTTP /minio/health/live responded 200 OK"
else
    "${compose_cmd[@]}" exec -T minio sh -c "if command -v mc >/dev/null 2>&1; then mc ready local; else curl -fsS http://127.0.0.1:9000/minio/health/live; fi" >/dev/null
    echo "[PASS] MinIO internal readiness check passed"
fi

echo "All base middleware health and authentication checks passed."
