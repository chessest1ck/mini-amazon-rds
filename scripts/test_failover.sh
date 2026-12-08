#!/usr/bin/env bash
# End-to-end test for the agent's side of a failover: promote and repoint.
#
# The controller is stopped and the test writes what its failover writes:
# Stop for the old primary, Run as primary for the chosen replica, Run as a
# replica of it for the other one, and a topology at epoch + 1. Then it checks
# that the agents carried it out: the chosen replica is promoted, the other
# replica streams from it (with a slot), and no write is lost.
#
# Run from the repo root:
#   bash scripts/test_failover.sh
set -euo pipefail
cd "$(dirname "$0")/.."

COMPOSE="docker compose -f deploy/docker-compose.yml"
API=http://localhost:8081
C=fotest

fail() { echo "FAIL: $*" >&2; exit 1; }
ok() { echo "ok: $*"; }
etcdctl() { docker exec etcd1 etcdctl "$@"; }
# psql exits 1 when a statement fails; we check the output text instead.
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
now() { date -u +%Y-%m-%dT%H:%M:%SZ; }
# command <instance> <action json>: write what the controller would write.
command() {
  etcdctl put "/minirds/commands/$(host_of "$1")/$1" \
    "{\"cluster\":\"$C\",\"instance\":\"$1\",\"epoch\":$E2,\"action\":$2}" >/dev/null
}

cleanup() {
  $COMPOSE start controller2 >/dev/null 2>&1 || true
  curl -s -X DELETE "$API/clusters/$C" >/dev/null 2>&1 || true
}
trap cleanup EXIT

no_containers() { [ -z "$(docker ps -aq --filter "label=minirds.cluster=$C")" ]; }
three_hosts() { [ "$(etcdctl get --prefix /minirds/hosts/ --keys-only | grep -c hosts/)" = 3 ]; }
available() { curl -s "$API/clusters/$C" | grep -q '"phase":"available"'; }
stopped() { [ "$(docker inspect -f '{{.State.Running}}' "$P")" = false ]; }
promoted() { [ "$(sql "$N" "SELECT pg_is_in_recovery()")" = f ]; }
streams_from_new() { sql "$N" "SELECT application_name || ':' || state FROM pg_stat_replication" | grep -q "^$R:streaming$"; }
copied() { [ "$(sql "$R" "SELECT string_agg(x, ',' ORDER BY x) FROM t")" = "after,before" ]; }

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
TOPO=$(etcdctl get "/minirds/clusters/$C/topology" --print-value-only)
P=$(echo "$TOPO" | sed -E 's/.*"primary":"([^"]+)".*/\1/')
E=$(echo "$TOPO" | sed -E 's/.*"epoch":([0-9]+).*/\1/')
E2=$((E + 1))
if [ "$P" = "$C-0" ]; then N="$C-1"; R="$C-2"; else N="$C-0"; R="$C-1"; fi
ok "cluster $C is available (primary $P, replicas $N and $R)"
sql "$P" "CREATE TABLE t(x text); INSERT INTO t VALUES ('before');" | grep -q "INSERT 0 1" || fail "first write failed"
ok "wrote 'before' on $P"

echo "== failover: $P -> $N"
$COMPOSE stop controller2 >/dev/null 2>&1
T=$(now)
command "$P" '{"action":"stop"}'
wait_until 30 stopped || fail "$P was not stopped"
ok "old primary $P is stopped"
etcdctl put "/minirds/clusters/$C/topology" "$(echo "$TOPO" | sed -E \
  "s/\"epoch\":$E/\"epoch\":$E2/; s/\"primary\":\"$P\"/\"primary\":\"$N\"/; s/\"phase\":\"available\"/\"phase\":\"failing_over\"/")" >/dev/null
command "$N" '{"action":"run","role":"primary","upstream":null,"mode":"async"}'
command "$R" "{\"action\":\"run\",\"role\":\"replica\",\"upstream\":\"$N\",\"mode\":\"async\"}"
ok "commands written for epoch $E2"
wait_until 60 promoted || fail "$N was not promoted"
ok "$N is now a primary"
wait_until 60 streams_from_new || fail "$R does not stream from $N"
ok "$R streams from $N"
[ "$(sql "$N" "SELECT active FROM pg_replication_slots WHERE slot_name = 'slot_${R//-/_}'")" = t ] \
  || fail "no active slot for $R on $N"
ok "$N has an active slot for $R"

echo "== no write lost"
sql "$N" "INSERT INTO t VALUES ('after');" | grep -q "INSERT 0 1" || fail "write on $N failed"
wait_until 30 copied || fail "$R does not have both rows: $(sql "$R" "SELECT string_agg(x, ',') FROM t")"
ok "$R has both rows: after,before"
grep -q "promoted to primary" <<<"$(docker logs --since "$T" "$(host_of "$N")" 2>&1)" || fail "no 'promoted' log line"
grep -q "repointed" <<<"$(docker logs --since "$T" "$(host_of "$R")" 2>&1)" || fail "no 'repointed' log line"
ok "log: promoted on $(host_of "$N"), repointed on $(host_of "$R")"

echo "== cleanup"
$COMPOSE start controller2 >/dev/null 2>&1
curl -s -X DELETE "$API/clusters/$C" >/dev/null
wait_until 120 no_containers || fail "$C containers were not removed"
ok "cluster deleted and its containers removed"
trap - EXIT
echo "FAILOVER TEST PASSED"
