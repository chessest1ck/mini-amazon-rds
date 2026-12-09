#!/usr/bin/env bash
# Scaling a cluster, end to end: add a replica, remove it, ask for more replicas than there are
# hosts, scale a sync cluster down, and the API's validation.
#
# Needs the stack running (docker compose -f deploy/docker-compose.yml up -d --build) with
# three hosts. Run from the repo root:
#   bash scripts/test_scale.sh
set -euo pipefail
cd "$(dirname "$0")/.."

API=http://localhost:8081
N=$(printf '%05d' $((RANDOM % 100000)))
C="sc$N"
S="sc$N-sync"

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
no_containers() { [ -z "$(docker ps -aq --filter "label=minirds.cluster=$1")" ]; }
topology_of() { etcdctl get "/minirds/clusters/$1/topology" --print-value-only; }
# members_of <cluster>: the member instance ids, one per line, sorted.
members_of() { topology_of "$1" | grep -o '"instance":"[^"]*"' | sed -E 's/"instance":"([^"]*)"/\1/' | sort; }
member_count() { members_of "$1" | grep -c . || true; }
has_members() { [ "$(member_count "$1")" = "$2" ]; }
sync_count() {
  local names
  names=$(topology_of "$1" | sed -E 's/.*"sync_names":\[([^]]*)\].*/\1/')
  if [ -z "$names" ]; then echo 0; else echo "$names" | tr ',' '\n' | grep -c .; fi
}
has_sync() { [ "$(sync_count "$1")" = "$2" ]; }
status_of() { etcdctl get "/minirds/clusters/$1/status/$2" --print-value-only; }
patch_code() {
  curl -s -o /dev/null -w '%{http_code}' -X PATCH "$API/clusters/$1" \
    -H 'content-type: application/json' -d "{\"replicas\":$2}"
}

# sql_writer <cluster> <sql>: through the cluster's writer port on the proxy. The timeout stops
# a write that waits for a standby from hanging the script.
sql_writer() {
  docker exec -u postgres -e PGPASSWORD=postgres "$(primary_of "$1")" \
    timeout 5 psql -h proxy -p "$(port_of "$1")" -U postgres -d postgres -Atq -c "$2"
}
writer_works() { [ "$(sql_writer "$1" "select 1")" = 1 ]; }
# sql_in <instance> <sql>: directly in one instance's container.
sql_in() {
  docker exec -u postgres -e PGPASSWORD=postgres "$1" \
    psql -h 127.0.0.1 -U postgres -d postgres -Atq -c "$2"
}
has_row() { [ "$(sql_in "$1" "select count(*) from t where v = 'A'")" = 1 ]; }
container_gone() { [ -z "$(docker ps -aq --filter "name=^/$1\$")" ]; }
status_gone() { [ -z "$(etcdctl get "/minirds/clusters/$1/status/$2" --keys-only)" ]; }
replica_of_primary() {
  local s
  s=$(status_of "$1" "$2")
  echo "$s" | grep -q '"role":"replica"' && echo "$s" | grep -q "\"upstream\":\"$(primary_of "$1")\""
}
stays_at() {
  local i
  for i in $(seq 1 15); do
    has_members "$1" "$2" || return 1
    sleep 1
  done
}
phase_stays_available() {
  local i
  for i in $(seq 1 15); do
    available "$1" || return 1
    sleep 1
  done
}

cleanup() {
  local c
  for c in "$S" "$C"; do
    curl -s -X DELETE "$API/clusters/$c" >/dev/null 2>&1 || true
  done
  for c in "$S" "$C"; do
    wait_until 120 no_containers "$c" || true
  done
}
trap cleanup EXIT

echo "== create $C with 1 replica"
curl -sf -X POST "$API/clusters" -H 'content-type: application/json' \
  -d "{\"name\":\"$C\",\"replicas\":1}" >/dev/null || fail "create $C"
wait_until 180 available "$C" || fail "$C did not become available"
wait_until 60 writer_works "$C" || fail "writer port of $C does not answer"
sql_writer "$C" "create table t(v text)" >/dev/null || fail "create table"
sql_writer "$C" "insert into t values ('A')" >/dev/null || fail "insert A"
ok "$C available with 2 members and a row"

echo "== scale up to 2 replicas"
BEFORE=$(members_of "$C")
code=$(patch_code "$C" 2)
[ "$code" = 202 ] || fail "PATCH replicas 2 returned $code"
wait_until 120 has_members "$C" 3 || fail "$C did not reach 3 members"
NEW=$(comm -13 <(echo "$BEFORE") <(members_of "$C"))
[ -n "$NEW" ] || fail "no new member found"
ok "topology has 3 members, new one is $NEW"
wait_until 120 replica_of_primary "$C" "$NEW" || fail "$NEW is not a replica of the primary"
ok "$NEW is a replica of $(primary_of "$C")"
wait_until 120 has_row "$NEW" || fail "$NEW does not have the row"
ok "$NEW has the row"
available "$C" || fail "$C is not available"
ok "$C still available"

echo "== scale down to 1 replica"
code=$(patch_code "$C" 1)
[ "$code" = 202 ] || fail "PATCH replicas 1 returned $code"
wait_until 60 has_members "$C" 2 || fail "$C did not go back to 2 members"
members_of "$C" | grep -qx "$NEW" && fail "$NEW is still a member"
wait_until 60 container_gone "$NEW" || fail "container $NEW is still there"
wait_until 60 status_gone "$C" "$NEW" || fail "status key of $NEW is still there"
ok "$NEW removed: container and status key are gone"
wait_until 30 writer_works "$C" || fail "writer port of $C does not answer"
sql_writer "$C" "insert into t values ('B')" >/dev/null || fail "insert B after scale down"
ok "writes still work"

echo "== more replicas than hosts"
# Three hosts hold at most three members: replicas 3 needs four.
code=$(patch_code "$C" 3)
[ "$code" = 202 ] || fail "PATCH replicas 3 returned $code"
wait_until 120 has_members "$C" 3 || fail "$C did not reach 3 members"
stays_at "$C" 3 || fail "member count of $C changed from 3 (there are only 3 hosts)"
phase_stays_available "$C" || fail "$C left the available phase"
ok "member count stays at 3 (no free host), phase available"

echo "== sync cluster $S"
curl -sf -X POST "$API/clusters" -H 'content-type: application/json' \
  -d "{\"name\":\"$S\",\"replicas\":2,\"mode\":\"sync\"}" >/dev/null || fail "create $S"
code=$(patch_code "$S" 1)
[ "$code" = 409 ] || fail "PATCH while creating returned $code, expected 409"
ok "PATCH while creating is rejected (409)"
wait_until 180 available "$S" || fail "$S did not become available"
wait_until 60 writer_works "$S" || fail "writer port of $S does not answer"
sql_writer "$S" "create table t(v text)" >/dev/null || fail "create table in $S"
code=$(patch_code "$S" 0)
[ "$code" = 400 ] || fail "PATCH replicas 0 on a sync cluster returned $code, expected 400"
ok "replicas 0 on a sync cluster is rejected (400)"
code=$(patch_code "$S" 1)
[ "$code" = 202 ] || fail "PATCH replicas 1 on $S returned $code"
wait_until 60 has_members "$S" 2 || fail "$S did not go down to 2 members"
wait_until 60 has_sync "$S" 1 || fail "sync_names of $S has $(sync_count "$S") names, expected 1"
ok "$S has 2 members and 1 sync name"
# The removed standby must not block commits: the insert has to return within the 5 s timeout.
wait_until 30 sql_writer "$S" "insert into t values ('A')" || fail "insert into $S did not commit within 5 s"
ok "writes commit on $S"

echo "SCALE OK"
