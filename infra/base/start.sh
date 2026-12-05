#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ENV_FILE="$SCRIPT_DIR/.env"
COMPOSE_FILE="$SCRIPT_DIR/docker-compose.yml"

PULL_IMAGES=false
RUN_CHECK=false

usage() {
    cat <<'EOF'
Usage: start.sh [OPTIONS]

One-click startup for Resident Appeal Analysis base middleware (PostgreSQL+pgvector, MinIO).

Options:
  --pull       Pull container images before starting services
  --check      Run healthcheck.sh after services reach healthy/completed state
  -h, --help   Show this help message and exit
EOF
}

while [[ $# -gt 0 ]]; do
    case "$1" in
        --pull)
            PULL_IMAGES=true
            shift
            ;;
        --check)
            RUN_CHECK=true
            shift
            ;;
        -h|--help)
            usage
            exit 0
            ;;
        *)
            echo "ERROR: Unknown option '$1'" >&2
            usage >&2
            exit 1
            ;;
    esac
done

require_cmd() {
    if ! command -v "$1" >/dev/null 2>&1; then
        echo "ERROR: Required command '$1' is not installed or not in PATH." >&2
        exit 1
    fi
}

require_cmd docker
if ! docker compose version >/dev/null 2>&1; then
    echo "ERROR: 'docker compose' plugin is not available." >&2
    exit 1
fi

if [[ ! -f "$ENV_FILE" ]]; then
    echo "ERROR: Missing $ENV_FILE." >&2
    echo "Please copy .env.example to .env and fill in strong passwords/keys first:" >&2
    echo "  cp \"$SCRIPT_DIR/.env.example\" \"$ENV_FILE\"" >&2
    exit 1
fi

# Load .env safely into current shell for preflight validation
set -a
# shellcheck disable=SC1090
source "$ENV_FILE"
set +a

validate_secret() {
    local var_name="$1"
    local min_len="${2:-1}"
    local val="${!var_name:-}"
    if [[ -z "$val" ]]; then
        echo "ERROR: $var_name must not be empty in $ENV_FILE." >&2
        exit 1
    fi
    if [[ "$val" == CHANGE_ME* ]]; then
        echo "ERROR: $var_name still uses placeholder value in $ENV_FILE. Please set a real secret." >&2
        exit 1
    fi
    if [[ "${#val}" -lt "$min_len" ]]; then
        echo "ERROR: $var_name must be at least $min_len characters." >&2
        exit 1
    fi
}

validate_secret "POSTGRES_DB" 1
validate_secret "POSTGRES_USER" 1
validate_secret "POSTGRES_PASSWORD" 8
validate_secret "POSTGRES_APP_USER" 1
validate_secret "POSTGRES_APP_PASSWORD" 8
validate_secret "MINIO_ROOT_USER" 3
validate_secret "MINIO_ROOT_PASSWORD" 8
validate_secret "MINIO_APP_ACCESS_KEY" 3
validate_secret "MINIO_APP_SECRET_KEY" 8

DATA_ROOT_RAW="${DATA_ROOT:-./data}"
if [[ "$DATA_ROOT_RAW" = /* ]]; then
    DATA_ROOT_ABS="$DATA_ROOT_RAW"
else
    DATA_ROOT_ABS="$SCRIPT_DIR/${DATA_ROOT_RAW#./}"
fi

echo "Preparing persistent data directories under: $DATA_ROOT_ABS"
mkdir -p "$DATA_ROOT_ABS/postgres" "$DATA_ROOT_ABS/minio"

chmod +x "$SCRIPT_DIR/postgres/init/"*.sh "$SCRIPT_DIR/minio/init-minio.sh"

compose_cmd=(docker compose --env-file "$ENV_FILE" -f "$COMPOSE_FILE")

if [[ "$PULL_IMAGES" == true ]]; then
    echo "Pulling base middleware images..."
    "${compose_cmd[@]}" pull
fi

echo "Starting base middleware containers..."
"${compose_cmd[@]}" up -d

wait_for_health() {
    local service="$1"
    local timeout_sec="${2:-90}"
    local elapsed=0
    local cid=""
    local status=""

    cid="$("${compose_cmd[@]}" ps -q "$service")"
    if [[ -z "$cid" ]]; then
        echo "ERROR: Could not resolve container ID for service '$service'." >&2
        return 1
    fi

    echo "Waiting for '$service' to become healthy (timeout: ${timeout_sec}s)..."
    while [[ "$elapsed" -lt "$timeout_sec" ]]; do
        status="$(docker inspect --format '{{if .State.Health}}{{.State.Health.Status}}{{else}}{{.State.Status}}{{end}}' "$cid" 2>/dev/null || echo "unknown")"
        if [[ "$status" == "healthy" ]]; then
            echo "  [OK] $service is healthy."
            return 0
        fi
        if [[ "$status" == "exited" || "$status" == "dead" ]]; then
            echo "ERROR: Service '$service' stopped unexpectedly (status: $status)." >&2
            "${compose_cmd[@]}" logs --tail=50 "$service" >&2 || true
            return 1
        fi
        sleep 2
        elapsed=$((elapsed + 2))
    done

    echo "ERROR: Timed out waiting for '$service' to become healthy (last status: $status)." >&2
    "${compose_cmd[@]}" logs --tail=50 "$service" >&2 || true
    return 1
}

wait_for_oneshot() {
    local service="$1"
    local timeout_sec="${2:-90}"
    local elapsed=0
    local cid=""
    local state_status=""
    local exit_code=""

    cid="$("${compose_cmd[@]}" ps -a -q "$service")"
    if [[ -z "$cid" ]]; then
        echo "ERROR: Could not resolve container ID for service '$service'." >&2
        return 1
    fi

    echo "Waiting for '$service' initialization job to finish (timeout: ${timeout_sec}s)..."
    while [[ "$elapsed" -lt "$timeout_sec" ]]; do
        state_status="$(docker inspect --format '{{.State.Status}}' "$cid" 2>/dev/null || echo "unknown")"
        if [[ "$state_status" == "exited" ]]; then
            exit_code="$(docker inspect --format '{{.State.ExitCode}}' "$cid" 2>/dev/null || echo "1")"
            if [[ "$exit_code" == "0" ]]; then
                echo "  [OK] $service completed successfully."
                return 0
            else
                echo "ERROR: Service '$service' exited with code $exit_code." >&2
                "${compose_cmd[@]}" logs --tail=80 "$service" >&2 || true
                return 1
            fi
        fi
        sleep 2
        elapsed=$((elapsed + 2))
    done

    echo "ERROR: Timed out waiting for '$service' to finish (last state: $state_status)." >&2
    "${compose_cmd[@]}" logs --tail=80 "$service" >&2 || true
    return 1
}

wait_for_health "postgres" 90
wait_for_health "minio" 90
wait_for_oneshot "minio-init" 90

echo ""
echo "Current service status:"
"${compose_cmd[@]}" ps -a

BIND_DISPLAY="${BIND_HOST:-127.0.0.1}"
echo ""
echo "Base middleware is ready:"
echo "  PostgreSQL+pgvector : ${BIND_DISPLAY}:${POSTGRES_PORT:-5432} (db=${POSTGRES_DB}, app_user=${POSTGRES_APP_USER})"
echo "  MinIO S3 API        : http://${BIND_DISPLAY}:${MINIO_API_PORT:-9000}"
echo "  MinIO Console       : http://${BIND_DISPLAY}:${MINIO_CONSOLE_PORT:-9001}"
echo "  MinIO App AccessKey : ${MINIO_APP_ACCESS_KEY}"
echo "  MinIO Buckets       : ${MINIO_BUCKETS:-appeals-raw,appeals-processed,appeals-reports,appeals-exports}"
echo "  Shared Network      : ${SHARED_NETWORK_NAME:-resident_appeal_net}"
echo "  Data Root           : $DATA_ROOT_ABS"

if [[ "$RUN_CHECK" == true ]]; then
    echo ""
    bash "$SCRIPT_DIR/healthcheck.sh"
fi
