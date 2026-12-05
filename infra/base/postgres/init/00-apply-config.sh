#!/bin/sh
set -eu

CONF_FILE="${PGDATA}/postgresql.conf"
INCLUDE_LINE="include_if_exists = '/etc/postgresql/custom.conf'"

if [ -f "$CONF_FILE" ]; then
    if ! grep -Fqx "$INCLUDE_LINE" "$CONF_FILE"; then
        printf '\n# Resident Appeal Analysis custom configuration\n%s\n' "$INCLUDE_LINE" >> "$CONF_FILE"
    fi
fi
