#!/usr/bin/env bash
# Restore-mode smoke test (needs MinIO running on the minirds network).
set -euo pipefail

LABEL="RESTORE SMOKE"
. "$(dirname "$0")/smoke_lib.sh"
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
  rm_pg "${ALL[@]}"
  clean_prefix
}
trap cleanup EXIT
cleanup

echo "== source primary rsmoke-1"
run_pg rsmoke-1 primary -e WALG_S3_PREFIX="$PREFIX"
wait_ready rsmoke-1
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
wal=$(q rsmoke-1 "select pg_walfile_name(pg_current_wal_lsn())")
q rsmoke-1 "select pg_switch_wal()" >/dev/null
wait_eq rsmoke-1 "select coalesce(last_archived_wal >= '$wal', false) from pg_stat_archiver" t "$wal archived"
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
