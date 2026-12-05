#!/bin/sh
set -eu

: "${POSTGRES_DB:?POSTGRES_DB is required}"
: "${POSTGRES_USER:?POSTGRES_USER is required}"
: "${POSTGRES_APP_USER:?POSTGRES_APP_USER is required}"
: "${POSTGRES_APP_PASSWORD:?POSTGRES_APP_PASSWORD is required}"

if [ "$POSTGRES_APP_USER" = "$POSTGRES_USER" ]; then
    echo "POSTGRES_APP_USER matches POSTGRES_USER ($POSTGRES_USER); skipping separate app role creation."
    exit 0
fi

psql -v ON_ERROR_STOP=1 \
    --username "$POSTGRES_USER" \
    --dbname "$POSTGRES_DB" \
    -v app_user="$POSTGRES_APP_USER" \
    -v app_password="$POSTGRES_APP_PASSWORD" \
    -v app_db="$POSTGRES_DB" <<'EOSQL'
SELECT set_config('app.init_user', :'app_user', false);
SELECT set_config('app.init_password', :'app_password', false);
SELECT set_config('app.init_db', :'app_db', false);

DO $$
DECLARE
    v_user text := current_setting('app.init_user');
    v_pass text := current_setting('app.init_password');
    v_db   text := current_setting('app.init_db');
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = v_user) THEN
        EXECUTE format(
            'CREATE ROLE %I WITH LOGIN PASSWORD %L NOSUPERUSER NOCREATEDB NOCREATEROLE NOINHERIT',
            v_user,
            v_pass
        );
    ELSE
        EXECUTE format('ALTER ROLE %I WITH LOGIN PASSWORD %L', v_user, v_pass);
    END IF;

    REVOKE CREATE ON SCHEMA public FROM PUBLIC;

    EXECUTE format('GRANT CONNECT, TEMP ON DATABASE %I TO %I', v_db, v_user);
    EXECUTE format('GRANT USAGE, CREATE ON SCHEMA public TO %I', v_user);
    EXECUTE format('GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA public TO %I', v_user);
    EXECUTE format('GRANT USAGE, SELECT, UPDATE ON ALL SEQUENCES IN SCHEMA public TO %I', v_user);
    EXECUTE format('ALTER DEFAULT PRIVILEGES IN SCHEMA public GRANT SELECT, INSERT, UPDATE, DELETE ON TABLES TO %I', v_user);
    EXECUTE format('ALTER DEFAULT PRIVILEGES IN SCHEMA public GRANT USAGE, SELECT, UPDATE ON SEQUENCES TO %I', v_user);
END $$;
EOSQL
