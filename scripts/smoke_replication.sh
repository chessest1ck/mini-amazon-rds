#!/usr/bin/env bash
# Manual replication check for the minirds/postgres:17 image (TASKS.md Task 2).
# Starts a primary and two replicas, checks streaming, sync quorum and a manual
# failover, then prints SMOKE OK. Any mismatch exits non-zero.
set -euo pipefail

IMAGE=minirds/postgres:17
NET=minirds
NAMES=(smoke-1 smoke-2 smoke-3)

# helpers
cleanup() { docker rm -f "${NAMES[@]}" >/dev/null 2>&1 || true; }
trap cleanup EXIT

fail() { echo "SMOKE FAIL: $*" >&2; exit 1; }

psql_on() { local c=$1; shift; docker exec "$c" psql -U postgres -Atqc "$*"; }

wait_for() {
  local what=$1; shift
  for _ in $(seq 30); do
    if "$@" >/dev/null 2>&1; then return 0; fi
    sleep 1
  done
  fail "timed out waiting for $what"
}

start() {
  docker run -d --name "$1" --network "$NET" \
    -e POSTGRES_PASSWORD=postgres \
    -e MINIRDS_ROLE="$2" -e MINIRDS_INSTANCE="$1" -e MINIRDS_UPSTREAM="${3:-}" \
    "$IMAGE" >/dev/null
}

accepts_tcp()     { docker exec "$1" pg_isready -h localhost -U postgres; }
has_row()         { [ "$(psql_on "$1" "SELECT count(*) FROM t WHERE id = $2")" = 1 ]; }
streaming_count() { [ "$(psql_on "$1" "SELECT count(*) FROM pg_stat_replication WHERE state = 'streaming'")" = "$2" ]; }
quorum_count()    { [ "$(psql_on "$1" "SELECT count(*) FROM pg_stat_replication WHERE sync_state = 'quorum'")" = "$2" ]; }


# tests
docker network inspect "$NET" >/dev/null 2>&1 || docker network create "$NET" >/dev/null
cleanup

echo "1. start smoke-1 (primary) and smoke-2, smoke-3 (replicas)"
start smoke-1 primary
wait_for "smoke-1 to accept connections" accepts_tcp smoke-1
start smoke-2 replica smoke-1
start smoke-3 replica smoke-1
wait_for "2 replicas streaming from smoke-1" streaming_count smoke-1 2

echo "2. a row written on the primary reaches both replicas"
psql_on smoke-1 "CREATE TABLE t (id int PRIMARY KEY, note text)"
psql_on smoke-1 "INSERT INTO t VALUES (1, 'async')"
wait_for "row 1 on smoke-2" has_row smoke-2 1
wait_for "row 1 on smoke-3" has_row smoke-3 1

echo "3. sync mode: both replicas show sync_state = quorum"
psql_on smoke-1 "ALTER SYSTEM SET synchronous_standby_names = 'ANY 1 (\"smoke-2\",\"smoke-3\")'"
psql_on smoke-1 "SELECT pg_reload_conf()" >/dev/null
wait_for "quorum on both replicas" quorum_count smoke-1 2
psql_on smoke-1 "INSERT INTO t VALUES (2, 'sync')"
wait_for "row 2 on smoke-3" has_row smoke-3 2

echo "4. failover: stop smoke-1, promote smoke-2, re-point smoke-3"
docker stop smoke-1 >/dev/null
[ "$(psql_on smoke-2 "SELECT pg_promote()")" = t ] || fail "pg_promote on smoke-2 returned false"
[ "$(psql_on smoke-2 "SELECT pg_is_in_recovery()")" = f ] || fail "smoke-2 is still a standby"
psql_on smoke-2 "SELECT pg_create_physical_replication_slot('slot_smoke_3')" >/dev/null
psql_on smoke-3 "ALTER SYSTEM SET primary_conninfo = 'host=smoke-2 user=postgres password=postgres application_name=smoke-3'"
psql_on smoke-3 "SELECT pg_reload_conf()" >/dev/null
psql_on smoke-2 "INSERT INTO t VALUES (3, 'after failover')"
wait_for "row 3 on smoke-3 (streaming from smoke-2)" has_row smoke-3 3

echo "SMOKE OK"
