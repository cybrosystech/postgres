#!/bin/bash
# DBblue container entrypoint.  Takes the same variables as the official
# postgres image, so an existing Odoo docker-compose file works unchanged:
#   POSTGRES_PASSWORD          password for POSTGRES_USER (required, unless
#                              POSTGRES_HOST_AUTH_METHOD=trust)
#   POSTGRES_USER              superuser to create        (default: postgres)
#   POSTGRES_DB                database to create         (default: POSTGRES_USER)
#   POSTGRES_HOST_AUTH_METHOD  auth for TCP connections   (default: scram-sha-256)
#   POSTGRES_INITDB_ARGS       extra initdb options, e.g. "--no-auto-tune"
# Files in /docker-entrypoint-initdb.d (*.sh, *.sql, *.sql.gz) run once, after
# the cluster is first created.
set -Eeuo pipefail

if [ "$1" = 'postgres' ]; then
    if [ ! -s "$PGDATA/PG_VERSION" ]; then
        : "${POSTGRES_USER:=postgres}"
        : "${POSTGRES_DB:=$POSTGRES_USER}"
        : "${POSTGRES_HOST_AUTH_METHOD:=scram-sha-256}"

        if [ -z "${POSTGRES_PASSWORD:-}" ] && [ "$POSTGRES_HOST_AUTH_METHOD" != 'trust' ]; then
            echo >&2 'error: set POSTGRES_PASSWORD (or POSTGRES_HOST_AUTH_METHOD=trust)'
            exit 1
        fi

        pwfile=''
        if [ -n "${POSTGRES_PASSWORD:-}" ]; then
            pwfile=$(mktemp); printf '%s' "$POSTGRES_PASSWORD" > "$pwfile"
        fi

        # --huge-pages=skip: there is no root and no terminal here to reserve
        # them; huge_pages stays at "try".  initdb's auto-tune reads the
        # container's --memory/--cpus limits (cgroup), not the host's.
        initdb -D "$PGDATA" \
            --username="$POSTGRES_USER" \
            ${pwfile:+--pwfile="$pwfile"} \
            --encoding=UTF8 --locale=C.UTF-8 \
            --auth-local=trust \
            --auth-host="$POSTGRES_HOST_AUTH_METHOD" \
            --huge-pages=skip \
            ${POSTGRES_INITDB_ARGS:-}
        [ -n "$pwfile" ] && rm -f "$pwfile"

        # The default pg_hba.conf only lets in localhost; Odoo connects from
        # another container, so allow every address (with the password).
        echo "host all all all $POSTGRES_HOST_AUTH_METHOD" >> "$PGDATA/pg_hba.conf"

        # Start on the Unix socket only while setting up.
        pg_ctl -D "$PGDATA" -o "-c listen_addresses=''" -w start

        if [ "$POSTGRES_DB" != 'postgres' ]; then
            createdb -U "$POSTGRES_USER" "$POSTGRES_DB"
        fi

        for f in /docker-entrypoint-initdb.d/*; do
            case "$f" in
                *.sh)     echo "run $f"; . "$f" ;;
                *.sql)    echo "run $f"; psql -U "$POSTGRES_USER" -d "$POSTGRES_DB" -v ON_ERROR_STOP=1 -f "$f" ;;
                *.sql.gz) echo "run $f"; gunzip -c "$f" | psql -U "$POSTGRES_USER" -d "$POSTGRES_DB" -v ON_ERROR_STOP=1 ;;
                *)        [ -e "$f" ] && echo "skip $f" ;;
            esac
        done

        pg_ctl -D "$PGDATA" -m fast -w stop
        echo 'DBblue init complete'
    fi

    set -- "$@" -c listen_addresses='*'
fi

exec "$@"
