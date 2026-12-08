#!/usr/bin/env bash
# Real failover, end to end: the primary's whole host dies (agent + Postgres),
# and the controller and the agents must recover on their own.
#
# Needs the controller's failover (feat/controller-failure) and the agent's
# promote/repoint (agent-repoint) in the same build. Run from the repo root:
#   bash scripts/test_real_failover.sh
set -euo pipefail
cd "$(dirname "$0")/.."

COMPOSE="docker compose -f deploy/docker-compose.yml"
API=http://localhost:8081
C=realfo

fail() { echo "FAIL: $*" >&2; exit 1; }
ok() { echo "ok: $*"; }
etcdctl() { docker exec etcd1 etcdctl "$@"; }
sql() { docker exec "$1" psql -U postgres -Atc "$2" 2>&1 || true; }
host_of() { docker inspect -f '{{index .Config.Labels "minirds.host"}}' "$1"; }
wait_until() {
  local n=$1 i
  shift
  for i in $(seq 1 "$n"); do
    if "$@" >/dev/null 2>&1; then return 0; fi
    sleep 1
  done
  return 1
}
topology() { etcdctl get "/minirds/clusters/$C/topology" --print-value-only; }
primary_now() { topology | sed -E 's/.*"primary":"([^"]+)".*/\1/'; }

cleanup() {
  [ -n "${HP:-}" ] && docker start "$HP" >/dev/null 2>&1 || true
  curl -s -X DELETE "$API/clusters/$C" >/dev/null 2>&1 || true
}
trap cleanup EXIT

no_containers() { [ -z "$(docker ps -aq --filter "label=minirds.cluster=$C")" ]; }
three_hosts() { [ "$(etcdctl get --prefix /minirds/hosts/ --keys-only | grep -c hosts/)" = 3 ]; }
available() { curl -s "$API/clusters/$C" | grep -q '"phase":"available"'; }
moved() { [ "$(primary_now)" != "$P" ]; }
promoted() { [ "$(sql "$N" "SELECT pg_is_in_recovery()")" = f ]; }
streams_from_new() { sql "$N" "SELECT application_name || ':' || state FROM pg_stat_replication" | grep -q "^$R:streaming$"; }
copied() { [ "$(sql "$R" "SELECT string_agg(x, ',' ORDER BY x) FROM t")" = "after,before" ]; }
has_first_row() { [ "$(sql "$1" "SELECT count(*) FROM t")" = 1 ]; }
writer_key_moved() { [ "$(etcdctl get "/minirds/clusters/$C/primary" --print-value-only)" = "$N" ]; }

echo "== setup"
docker network create minirds >/dev/null 2>&1 || true
$COMPOSE up -d --build etcd1 etcd2 etcd3 host1 host2 host3 controller2 >/dev/null 2>&1
wait_until 60 three_hosts || fail "3 hosts did not register"
ok "3 agents registered"
curl -s -X DELETE "$API/clusters/$C" >/dev/null 2>&1 || true
wait_until 90 no_containers || fail "old $C containers are still there"
curl -s -X POST "$API/clusters" -H 'content-type: application/json' \
  -d "{\"name\":\"$C\",\"replicas\":2}" >/dev/null
wait_until 90 available || fail "cluster did not become available"
P=$(primary_now)
HP=$(host_of "$P")
ok "cluster $C is available (primary $P on $HP)"
sql "$P" "CREATE TABLE t(x text); INSERT INTO t VALUES ('before');" | grep -q "INSERT 0 1" || fail "first write failed"
# Wait until both replicas have the row, so either can be chosen without losing it.
for r in "$C-0" "$C-1" "$C-2"; do
  [ "$r" = "$P" ] && continue
  wait_until 30 has_first_row "$r" || fail "$r did not get the first row"
done
ok "wrote 'before' on $P, both replicas have it"

echo "== $HP dies (agent and primary)"
docker stop "$HP" >/dev/null
docker kill "$P" >/dev/null
wait_until 120 moved || fail "the controller did not pick a new primary within 120 s"
N=$(primary_now)
for r in "$C-0" "$C-1" "$C-2"; do
  if [ "$r" != "$P" ] && [ "$r" != "$N" ]; then R=$r; fi
done
ok "controller chose $N as the new primary"
wait_until 60 promoted || fail "$N was not promoted"
ok "$N is now a primary"
wait_until 60 available || fail "cluster did not go back to available"
wait_until 10 writer_key_moved || fail "/primary does not point at $N"
ok "cluster is available again and /primary points at $N"
wait_until 60 streams_from_new || fail "$R does not stream from $N"
ok "$R streams from $N"

echo "== no write lost"
[ "$(sql "$N" "SELECT count(*) FROM t WHERE x = 'before'")" = 1 ] || fail "'before' is missing on $N"
sql "$N" "INSERT INTO t VALUES ('after');" | grep -q "INSERT 0 1" || fail "write on $N failed"
wait_until 30 copied || fail "$R does not have both rows"
ok "$N kept 'before', and $R has both rows"

echo "== $HP comes back"
docker start "$HP" >/dev/null
sleep 15
[ "$(docker inspect -f '{{.State.Running}}' "$P")" = false ] || fail "old primary $P was started again"
ok "old primary $P stays stopped"

echo "== cleanup"
curl -s -X DELETE "$API/clusters/$C" >/dev/null
wait_until 120 no_containers || fail "$C containers were not removed"
ok "cluster deleted and its containers removed"
trap - EXIT
echo "REAL FAILOVER TEST PASSED"
