#!/bin/bash
# Phase 9.4 idempotent supervisor bootstrap (called by /etc/autodl.sh on boot; safe to re-run manually).
# Phase 9.4 fix: when supervisord is already running, also check child program states and recover
# STOPPED/EXITED/FATAL programs (respecting explicit stop-flag files so operator stop is never overridden).
set -u
SUP_DIR="/root/autodl-tmp/p93_persistent/supervisor"
SUP_CONF="$SUP_DIR/supervisord.conf"
SUP_PID_FILE="$SUP_DIR/supervisord.pid"
SUPD="/root/miniconda3/bin/supervisord"
SCTL="/root/miniconda3/bin/supervisorctl"

# Phase 9.5 idempotent safeguard: ensure /ssd symlink resolves to persistent ssd root before starting services
if [ ! -e /ssd/rads_phase91 ] && [ -d /root/autodl-tmp/p93_persistent/ssd/rads_phase91 ]; then
    if [ -L /ssd ] || [ ! -e /ssd ]; then
        ln -sfn /root/autodl-tmp/p93_persistent/ssd /ssd || true
        echo "ensured /ssd -> /root/autodl-tmp/p93_persistent/ssd symlink"
    fi
fi

mkdir -p "$SUP_DIR/logs"
if [ ! -f "$SUP_CONF" ]; then
    echo "FATAL: $SUP_CONF missing" >&2
    exit 1
fi

ensure_children_running() {
    # Reads supervisorctl status and starts non-running children unless their STOP flag file exists
    "$SCTL" -c "$SUP_CONF" status 2>/dev/null | while IFS= read -r line; do
        prog=$(printf '%s' "$line" | awk '{print $1}')
        st=$(printf '%s' "$line" | awk '{print $2}')
        flag=""
        case "$prog" in
            p93-official-collector) flag="/ssd/rads_phase91/online_crawl/STOP" ;;
            p93-msg-snapshot-exporter) flag="/ssd/rads_phase91/online_crawl/msg_snapshots/STOP_EXPORTER" ;;
            p93-reply-refresh-scheduler) flag="/ssd/rads_phase91/online_crawl/STOP_REPLY_REFRESH_SCHEDULER" ;;
            p93-run-status-reporter) flag="/ssd/rads_phase91/online_crawl/STOP_RUN_STATUS_REPORTER" ;;
            p93-authorized-drop-worker) flag="/ssd/rads_phase90/drop_service/STOP_DROP_WORKER" ;;
            p93-backup-service) flag="/ssd/rads_phase91/online_crawl/STOP_BACKUP_SERVICE" ;;
        esac
        if [ "$st" = "RUNNING" ] || [ "$st" = "STARTING" ]; then
            continue
        fi
        if [ -n "$flag" ] && [ -e "$flag" ]; then
            echo "skip $prog (operator stop flag exists: $flag)"
            continue
        fi
        if [ -n "$prog" ]; then
            if [ "$st" = "FATAL" ]; then
                "$SCTL" -c "$SUP_CONF" clear "$prog" >/dev/null 2>&1 || true
            fi
            echo "recovering non-running program $prog (state=$st)"
            "$SCTL" -c "$SUP_CONF" start "$prog" || true
        fi
    done
}

# Check if our exact supervisord instance is alive
RUNNING_SUP=0
if [ -f "$SUP_PID_FILE" ]; then
    OLD_PID=$(cat "$SUP_PID_FILE" 2>/dev/null || true)
    if [ -n "$OLD_PID" ] && [ -d "/proc/$OLD_PID" ]; then
        CMDLINE=$(tr '\0' ' ' < "/proc/$OLD_PID/cmdline" 2>/dev/null || true)
        case "$CMDLINE" in
            *p93_persistent/supervisor/supervisord.conf*)
                RUNNING_SUP=1
                ;;
        esac
    fi
fi
if [ "$RUNNING_SUP" -eq 0 ]; then
    if $SCTL -c "$SUP_CONF" pid >/dev/null 2>&1; then
        RUNNING_SUP=1
    fi
fi

if [ "$RUNNING_SUP" -eq 1 ]; then
    echo "supervisord already running; ensuring child programs running"
    ensure_children_running
    $SCTL -c "$SUP_CONF" status || true
    exit 0
fi

rm -f "$SUP_PID_FILE"
$SUPD -c "$SUP_CONF"
rc=$?
sleep 3
if [ "$rc" -eq 0 ]; then
    ensure_children_running
fi
$SCTL -c "$SUP_CONF" status || true
exit "$rc"
