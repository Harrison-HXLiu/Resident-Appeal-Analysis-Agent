#!/bin/bash
# Phase 9.3 idempotent supervisor bootstrap (called by /etc/autodl.sh and safe to re-run).
set -u
SUP_CONF="/root/autodl-tmp/p93_persistent/supervisor/supervisord.conf"
SUP_PID_FILE="/root/autodl-tmp/p93_persistent/supervisor/supervisord.pid"
SUPD="/root/miniconda3/bin/supervisord"
SCTL="/root/miniconda3/bin/supervisorctl"
mkdir -p "/root/autodl-tmp/p93_persistent/supervisor/logs"
if [ ! -f "$SUP_CONF" ]; then
    echo "FATAL: $SUP_CONF missing" >&2
    exit 1
fi
# Check if our exact supervisord instance is alive
if [ -f "$SUP_PID_FILE" ]; then
    OLD_PID=$(cat "$SUP_PID_FILE" 2>/dev/null || true)
    if [ -n "$OLD_PID" ] && [ -d "/proc/$OLD_PID" ]; then
        CMDLINE=$(tr '\0' ' ' < "/proc/$OLD_PID/cmdline" 2>/dev/null || true)
        case "$CMDLINE" in
            *p93_persistent/supervisor/supervisord.conf*)
                echo "supervisord already running (pid=$OLD_PID); ensuring programs started"
                $SCTL -c "$SUP_CONF" status || true
                exit 0
                ;;
        esac
    fi
fi
# Double-check via unix socket (stale pidfile protection)
if $SCTL -c "$SUP_CONF" pid >/dev/null 2>&1; then
    echo "supervisord responding on socket; nothing to do"
    $SCTL -c "$SUP_CONF" status || true
    exit 0
fi
rm -f "$SUP_PID_FILE"
$SUPD -c "$SUP_CONF"
exit $?
