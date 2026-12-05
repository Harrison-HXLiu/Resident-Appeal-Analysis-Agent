#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
DEPLOY_ENV_FILE="$SCRIPT_DIR/.env.deploy"

DRY_RUN=false
SYNC_ENV=false
RUN_UP=false
RUN_CHECK=false
RUN_STATUS=false

usage() {
    cat <<'EOF'
Usage: sync-server.sh [OPTIONS]

Sync infra/base configuration files to the Ubuntu 24.04 server via rsync over SSH.
Configuration is loaded from .env.deploy (copy from .env.deploy.example).
By default, .env, .env.deploy, data/, backups/, and logs/ are excluded to protect server secrets and data.

Options:
  --dry-run    Preview rsync changes without modifying the remote server
  --sync-env   Also upload local .env to remote (does NOT touch remote data/)
  --up         Run remote 'bash start.sh' after syncing
  --start      Alias for --up
  --check      Pass '--check' when running remote 'start.sh' (use with --up)
  --status     Show remote 'docker compose ps -a' after syncing
  -h, --help   Show this help message and exit
EOF
}

while [[ $# -gt 0 ]]; do
    case "$1" in
        --dry-run)
            DRY_RUN=true
            shift
            ;;
        --sync-env)
            SYNC_ENV=true
            shift
            ;;
        --up|--start)
            RUN_UP=true
            shift
            ;;
        --check)
            RUN_CHECK=true
            shift
            ;;
        --status)
            RUN_STATUS=true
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

if ! command -v rsync >/dev/null 2>&1; then
    echo "ERROR: 'rsync' is required but not installed." >&2
    exit 1
fi
if ! command -v ssh >/dev/null 2>&1; then
    echo "ERROR: 'ssh' is required but not installed." >&2
    exit 1
fi

if [[ ! -f "$DEPLOY_ENV_FILE" ]]; then
    echo "ERROR: Missing $DEPLOY_ENV_FILE." >&2
    echo "Copy .env.deploy.example to .env.deploy and fill in your server SSH settings:" >&2
    echo "  cp \"$SCRIPT_DIR/.env.deploy.example\" \"$DEPLOY_ENV_FILE\"" >&2
    exit 1
fi

set -a
# shellcheck disable=SC1090
source "$DEPLOY_ENV_FILE"
set +a

: "${REMOTE_HOST:?REMOTE_HOST is required in .env.deploy}"
: "${REMOTE_USER:?REMOTE_USER is required in .env.deploy}"
: "${REMOTE_DIR:?REMOTE_DIR is required in .env.deploy}"
REMOTE_PORT="${REMOTE_PORT:-22}"

ssh_args=(-p "$REMOTE_PORT")
if [[ -n "${SSH_KEY:-}" ]]; then
    ssh_args+=(-i "$SSH_KEY")
fi
if [[ -n "${SSH_OPTS:-}" ]]; then
    # shellcheck disable=SC2206
    extra_opts=($SSH_OPTS)
    ssh_args+=("${extra_opts[@]}")
fi

SSH_CMD="ssh ${ssh_args[*]}"
REMOTE_TARGET="${REMOTE_USER}@${REMOTE_HOST}"

if [[ "$DRY_RUN" == false ]]; then
    echo "Ensuring remote directory exists: $REMOTE_TARGET:$REMOTE_DIR"
    ssh "${ssh_args[@]}" "$REMOTE_TARGET" "mkdir -p '$REMOTE_DIR'"
fi

rsync_args=(
    -avz
    --delete
    --exclude='.env'
    --exclude='.env.deploy'
    --exclude='data/'
    --exclude='backups/'
    --exclude='logs/'
    --exclude='secrets/'
    --exclude='.DS_Store'
    --exclude='*.log'
    -e "$SSH_CMD"
)

if [[ "$DRY_RUN" == true ]]; then
    rsync_args+=(--dry-run)
fi

echo "Syncing $SCRIPT_DIR/ -> $REMOTE_TARGET:$REMOTE_DIR/"
rsync "${rsync_args[@]}" "$SCRIPT_DIR/" "$REMOTE_TARGET:$REMOTE_DIR/"

if [[ "$SYNC_ENV" == true ]]; then
    if [[ ! -f "$SCRIPT_DIR/.env" ]]; then
        echo "ERROR: --sync-env requested, but $SCRIPT_DIR/.env does not exist." >&2
        exit 1
    fi
    env_rsync_args=(-avz -e "$SSH_CMD")
    if [[ "$DRY_RUN" == true ]]; then
        env_rsync_args+=(--dry-run)
    fi
    echo "Syncing .env to $REMOTE_TARGET:$REMOTE_DIR/.env"
    rsync "${env_rsync_args[@]}" "$SCRIPT_DIR/.env" "$REMOTE_TARGET:$REMOTE_DIR/.env"
fi

if [[ "$DRY_RUN" == true ]]; then
    echo "Dry-run complete. No remote changes were made."
    exit 0
fi

ssh "${ssh_args[@]}" "$REMOTE_TARGET" "chmod +x '$REMOTE_DIR/'*.sh '$REMOTE_DIR/postgres/init/'*.sh '$REMOTE_DIR/minio/init-minio.sh'"

if ! ssh "${ssh_args[@]}" "$REMOTE_TARGET" "test -f '$REMOTE_DIR/.env'"; then
    echo ""
    echo "WARN: Remote $REMOTE_DIR/.env does not exist yet."
    echo "Create it on the server (or re-run with --sync-env) before starting services:"
    echo "  ssh ${ssh_args[*]} $REMOTE_TARGET 'cp $REMOTE_DIR/.env.example $REMOTE_DIR/.env && chmod 600 $REMOTE_DIR/.env'"
fi

if [[ "$RUN_UP" == true ]]; then
    start_flags=""
    if [[ "$RUN_CHECK" == true ]]; then
        start_flags="--check"
    fi
    echo "Running remote start.sh ${start_flags}..."
    ssh "${ssh_args[@]}" "$REMOTE_TARGET" "cd '$REMOTE_DIR' && bash ./start.sh $start_flags"
fi

if [[ "$RUN_STATUS" == true ]]; then
    echo "Fetching remote compose status..."
    ssh "${ssh_args[@]}" "$REMOTE_TARGET" "cd '$REMOTE_DIR' && docker compose --env-file .env -f docker-compose.yml ps -a"
fi
