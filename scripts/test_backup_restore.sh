#!/usr/bin/env bash
# Backups and restore, end to end: automatic and requested backups, a point-in-time
# restore, a restore of the latest state, and the API's validation.
#
# Needs the stack running (docker compose -f deploy/docker-compose.yml up -d --build).
# Run from the repo root:
#   bash scripts/test_backup_restore.sh
set -euo pipefail
cd "$(dirname "$0")/.."

API=http://localhost:8081
N=$(printf '%05d' $((RANDOM % 100000)))
SRC="bk$N"
PITR="$SRC-pitr"
LATEST="$SRC-latest"
MC=/opt/bitnami/minio-client/bin/mc
MINIO_IMAGE=bitnamilegacy/minio:2025.7.23-debian-12-r5
NET=minirds

fail() { echo "FAIL: $*" >&2; exit 1; }
ok() { echo "ok: $*"; }
etcdctl() { docker exec etcd1 etcdctl "$@"; }
wait_until() {
  local n=$1 i
  shift
  for i in $(seq 1 "$n"); do
    if "$@" >/dev/null 2>&1; then return 0; fi
    sleep 1
  done
  return 1
}
primary_of() { etcdctl get "/minirds/clusters/$1/primary" --print-value-only; }
port_of() { curl -s "$API/clusters/$1" | sed -E 's/.*"writer_port":([0-9]+).*/\1/'; }
available() { curl -s "$API/clusters/$1" | grep -q '"phase":"available"'; }
backup_count() { curl -s "$API/clusters/$1/backups" | grep -o '"name"' | wc -l | tr -d ' ' || true; }
has_backup() { [ "$(backup_count "$1")" -ge 1 ]; }
backups_grew() { [ "$(backup_count "$SRC")" -gt "$BEFORE" ]; }
no_containers() { [ -z "$(docker ps -aq --filter "label=minirds.cluster=$1")" ]; }

# sql_primary <cluster> <sql>: directly in the primary's container.
sql_primary() {
  docker exec -u postgres -e PGPASSWORD=postgres "$(primary_of "$1")" \
    psql -h 127.0.0.1 -U postgres -d postgres -Atq -c "$2"
}
# sql_writer <cluster> <sql>: through the cluster's writer port on the proxy.
sql_writer() {
  docker exec -u postgres -e PGPASSWORD=postgres "$(primary_of "$1")" \
    psql -h proxy -p "$(port_of "$1")" -U postgres -d postgres -Atq -c "$2"
}
writer_works() { [ "$(sql_writer "$1" "select 1")" = 1 ]; }
rows() { sql_writer "$1" "select coalesce(string_agg(v, ',' order by v), '') from t"; }

clean_prefix() {
  docker run --rm --network "$NET" --entrypoint /bin/bash "$MINIO_IMAGE" -c \
    "$MC alias set l http://minio:9000 minioadmin minioadmin >/dev/null && $MC rm --recursive --force l/minirds-backups/$1 >/dev/null" \
    >/dev/null 2>&1 || true
}

cleanup() {
  local c
  for c in "$PITR" "$LATEST" "$SRC"; do
    curl -s -X DELETE "$API/clusters/$c" >/dev/null 2>&1 || true
  done
  for c in "$PITR" "$LATEST" "$SRC"; do
    wait_until 120 no_containers "$c" || true
  done
  for c in "$PITR" "$LATEST" "$SRC"; do
    clean_prefix "$c"
  done
}
trap cleanup EXIT

echo "== source cluster $SRC"
curl -sf -X POST "$API/clusters" -H 'content-type: application/json' \
  -d "{\"name\":\"$SRC\",\"replicas\":1}" >/dev/null || fail "create $SRC"
wait_until 180 available "$SRC" || fail "$SRC did not become available"
ok "$SRC available"
wait_until 90 has_backup "$SRC" || fail "no automatic backup within 90 s"
ok "first automatic backup listed"

echo "== data and an on-demand backup"
wait_until 60 writer_works "$SRC" || fail "writer port of $SRC does not answer"
sql_writer "$SRC" "create table t(v text)" >/dev/null || fail "create table"
sql_writer "$SRC" "insert into t values ('A')" >/dev/null || fail "insert A"
BEFORE=$(backup_count "$SRC")
code=$(curl -s -o /dev/null -w '%{http_code}' -X POST "$API/clusters/$SRC/backups")
[ "$code" = 202 ] || fail "POST backups returned $code"
wait_until 90 backups_grew || fail "requested backup did not appear"
ok "requested backup listed ($BEFORE -> $(backup_count "$SRC"))"
T=$(date -u +%Y-%m-%dT%H:%M:%SZ)
sleep 3
sql_writer "$SRC" "insert into t values ('B')" >/dev/null || fail "insert B"
sql_primary "$SRC" "select pg_switch_wal()" >/dev/null || fail "switch wal"
sleep 15
ok "A before T=$T, B after, WAL archived"

echo "== point-in-time restore $PITR"
curl -sf -X POST "$API/clusters" -H 'content-type: application/json' \
  -d "{\"name\":\"$PITR\",\"replicas\":1,\"restore\":{\"from_cluster\":\"$SRC\",\"target_time\":\"$T\"}}" \
  >/dev/null || fail "create $PITR"
wait_until 180 available "$PITR" || fail "$PITR did not become available"
wait_until 60 writer_works "$PITR" || fail "writer port of $PITR does not answer"
[ "$(rows "$PITR")" = A ] || fail "$PITR has rows '$(rows "$PITR")', expected only A"
ok "$PITR has A and not B"
REPLICA=$(docker ps --format '{{.Names}}' --filter "label=minirds.cluster=$PITR" | grep -vx "$(primary_of "$PITR")" | head -1)
[ -n "$REPLICA" ] || fail "no replica container for $PITR"
rec=$(docker exec -u postgres -e PGPASSWORD=postgres "$REPLICA" \
  psql -h 127.0.0.1 -U postgres -d postgres -Atq -c "select pg_is_in_recovery()")
[ "$rec" = t ] || fail "replica $REPLICA is not in recovery ($rec)"
ok "replica $REPLICA is healthy"

echo "== restore without a target $LATEST"
curl -sf -X POST "$API/clusters" -H 'content-type: application/json' \
  -d "{\"name\":\"$LATEST\",\"replicas\":1,\"restore\":{\"from_cluster\":\"$SRC\"}}" \
  >/dev/null || fail "create $LATEST"
wait_until 180 available "$LATEST" || fail "$LATEST did not become available"
wait_until 60 writer_works "$LATEST" || fail "writer port of $LATEST does not answer"
[ "$(rows "$LATEST")" = A,B ] || fail "$LATEST has rows '$(rows "$LATEST")', expected A,B"
ok "$LATEST has A and B"

echo "== validation"
code=$(curl -s -o /dev/null -w '%{http_code}' -X POST "$API/clusters" -H 'content-type: application/json' \
  -d "{\"name\":\"$SRC-self\",\"replicas\":1,\"restore\":{\"from_cluster\":\"$SRC-self\"}}")
[ "$code" = 400 ] || fail "restore from itself returned $code, expected 400"
ok "restore from itself is rejected (400)"

echo "== the restored cluster is a normal cluster"
sql_writer "$PITR" "insert into t values ('C')" >/dev/null || fail "insert C into $PITR"
[ "$(rows "$PITR")" = A,C ] || fail "$PITR has rows '$(rows "$PITR")', expected A,C"
ok "writes work on $PITR"

echo "BACKUP RESTORE OK"
