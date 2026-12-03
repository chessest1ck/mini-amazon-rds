#!/usr/bin/env bash
# Restore-mode smoke test (needs MinIO running on the minirds network).
set -euo pipefail

IMAGE="${IMAGE:-minirds/postgres:17}"
NET=minirds
PREFIX="s3://minirds-backups/rsmoke"
MC=/opt/bitnami/minio-client/bin/mc
MINIO_IMAGE=bitnamilegacy/minio:2025.7.23-debian-12-r5
ALL=(rsmoke-1 rsmoke-2 rsmoke-3 rsmoke-4)

clean_prefix() {
  docker run --rm --network "$NET" --entrypoint /bin/bash "$MINIO_IMAGE" -c \
    "$MC alias set l http://minio:9000 minioadmin minioadmin >/dev/null && $MC rm --recursive --force l/minirds-backups/rsmoke >/dev/null" \
    >/dev/null 2>&1 || true
}
cleanup() {
  local c
  for c in "${ALL[@]}"; do
    docker rm -fv "$c" >/dev/null 2>&1 || true
    docker volume rm -f "${c}-data" >/dev/null 2>&1 || true
  done
  clean_prefix
}
trap cleanup EXIT
cleanup

fail() { echo "RESTORE SMOKE FAIL: $*" >&2; exit 1; }
q() { docker exec -u postgres -e PGPASSWORD=postgres "$1" psql -h 127.0.0.1 -U postgres -d postgres -Atq -c "$2"; }

run_pg() { # run_pg <name> <role> [extra args]
  local name=$1 role=$2; shift 2
  docker run -d --name "$name" --network "$NET" -v "${name}-data:/var/lib/postgresql/data" \
    -e POSTGRES_PASSWORD=postgres -e MINIRDS_ROLE="$role" -e MINIRDS_INSTANCE="$name" \
    -e AWS_ACCESS_KEY_ID=minioadmin -e AWS_SECRET_ACCESS_KEY=minioadmin \
    -e AWS_ENDPOINT=http://minio:9000 -e AWS_S3_FORCE_PATH_STYLE=true -e AWS_REGION=us-east-1 \
    "$@" "$IMAGE" >/dev/null
}
wait_eq() { # wait_eq <container> <sql> <expected> <desc> [tries]
  local i got=""
  for i in $(seq 1 "${5:-90}"); do
    if [ "$(docker inspect -f '{{.State.Running}}' "$1" 2>/dev/null)" != true ]; then
      docker logs "$1" >&2 || true; fail "$1 exited ($4)"
    fi
    got=$(q "$1" "$2" 2>/dev/null || true)
    [ "$got" = "$3" ] && return 0
    sleep 1
  done
  docker logs "$1" >&2 || true
  fail "$4: expected '$3', got '$got'"
}

echo "== source primary rsmoke-1"
run_pg rsmoke-1 primary -e WALG_S3_PREFIX="$PREFIX"
wait_eq rsmoke-1 "select 1" 1 "rsmoke-1 ready"
q rsmoke-1 "create table t(v text)" >/dev/null
q rsmoke-1 "insert into t values ('A')" >/dev/null
docker exec -u postgres rsmoke-1 wal-g backup-push /var/lib/postgresql/data >/dev/null 2>&1 \
  || fail "backup-push failed"
sleep 1
T_UTC=$(date -u +%Y-%m-%dT%H:%M:%SZ)
# Same instant expressed with a +07:00 offset (computed with TZ-shifted wall clock).
T_OFF=$(TZ=Etc/GMT-7 date +%Y-%m-%dT%H:%M:%S+07:00)
sleep 2
q rsmoke-1 "insert into t values ('B')" >/dev/null
q rsmoke-1 "select pg_switch_wal()" >/dev/null
sleep 15
echo "target(UTC)=$T_UTC target(+07:00)=$T_OFF"

echo "== restore to target (non-UTC offset)"
run_pg rsmoke-2 restore -e MINIRDS_RESTORE_PREFIX="$PREFIX" -e MINIRDS_RESTORE_TARGET="$T_OFF"
wait_eq rsmoke-2 "select pg_is_in_recovery()" f "rsmoke-2 promoted"
[ "$(q rsmoke-2 "select count(*) from t where v='A'")" = 1 ] || fail "rsmoke-2 missing A"
[ "$(q rsmoke-2 "select count(*) from t where v='B'")" = 0 ] || fail "rsmoke-2 has B"

echo "== restore latest"
run_pg rsmoke-3 restore -e MINIRDS_RESTORE_PREFIX="$PREFIX"
wait_eq rsmoke-3 "select pg_is_in_recovery()" f "rsmoke-3 promoted"
[ "$(q rsmoke-3 "select count(*) from t where v in ('A','B')")" = 2 ] || fail "rsmoke-3 missing A/B"

echo "== restore from bogus prefix"
run_pg rsmoke-4 restore -e MINIRDS_RESTORE_PREFIX="s3://minirds-backups/rsmoke-nope"
code=$(docker wait rsmoke-4)
[ "$code" != 0 ] || fail "rsmoke-4 exited 0"
logs=$(docker logs rsmoke-4 2>&1)
echo "$logs" | grep -q "ERROR" || fail "no wal-g error in logs: $logs"
left=$(docker run --rm -v rsmoke-4-data:/d --entrypoint /bin/sh "$IMAGE" -c 'find /d -mindepth 1 | wc -l')
[ "$left" = 0 ] || fail "rsmoke-4 PGDATA not empty ($left entries)"

echo "RESTORE SMOKE OK"
