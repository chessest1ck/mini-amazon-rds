#!/usr/bin/env bash
set -euo pipefail

: "${MINIRDS_ROLE:?MINIRDS_ROLE must be set (primary or replica)}"
: "${MINIRDS_INSTANCE:?MINIRDS_INSTANCE must be set}"

if [ -s "$PGDATA/PG_VERSION" ]; then
  exec docker-entrypoint.sh postgres -c cluster_name="$MINIRDS_INSTANCE"
fi

case "$MINIRDS_ROLE" in
  primary)
    ;;
  replica)
    : "${MINIRDS_UPSTREAM:?MINIRDS_UPSTREAM must be set for a replica}"
    mkdir -p "$PGDATA" && chown postgres:postgres "$PGDATA" && chmod 700 "$PGDATA"
    export PGPASSWORD="$POSTGRES_PASSWORD"
    gosu postgres pg_basebackup \
      -h "$MINIRDS_UPSTREAM" -U postgres -D "$PGDATA" \
      -X stream -R -C -S "slot_${MINIRDS_INSTANCE//-/_}" \
      -d "application_name=$MINIRDS_INSTANCE"
    ;;
  *)
    echo "unknown MINIRDS_ROLE=$MINIRDS_ROLE" >&2
    exit 1
    ;;
esac

exec docker-entrypoint.sh postgres -c cluster_name="$MINIRDS_INSTANCE"
