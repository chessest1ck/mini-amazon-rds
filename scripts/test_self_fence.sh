#!/usr/bin/env bash
# End-to-end test for agent self-fencing.
#
# A: freeze all of etcd -> the primary makes itself read-only;
#    unfreeze -> it unlocks itself (it is still the primary).
# B: freeze etcd, and a "failover" (topology now names another primary at a
#    newer epoch) lands as etcd comes back -> the old primary stays read-only.
#
# Compose puts everything on one network, so instead of cutting off one host
# this pauses all three etcd containers. Run from the repo root:
#   bash scripts/test_self_fence.sh
set -euo pipefail
cd "$(dirname "$0")/.."

COMPOSE="docker compose -f deploy/docker-compose.yml"
API=http://localhost:8081
C=fencetest

fail() { echo "FAIL: $*" >&2; exit 1; }
ok() { echo "ok: $*"; }
etcdctl() { docker exec etcd1 etcdctl "$@"; }
# psql exits 1 when a statement fails (e.g. a refused write). We check the
# output text instead, so never let that exit code stop the script.
psql_at() { docker exec "$P" psql -U postgres -Atc "$1" 2>&1 || true; }
read_only() { psql_at "SHOW default_transaction_read_only"; }
# wait_until <seconds> <command...>: retry the command once a second until it succeeds.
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

cleanup() {
  docker unpause etcd1 etcd2 etcd3 >/dev/null 2>&1 || true
  $COMPOSE start controller2 >/dev/null 2>&1 || true
  curl -s -X DELETE "$API/clusters/$C" >/dev/null 2>&1 || true
}
trap cleanup EXIT

no_containers() { [ -z "$(docker ps -aq --filter "label=minirds.cluster=$C")" ]; }
three_hosts() { [ "$(etcdctl get --prefix /minirds/hosts/ --keys-only | grep -c hosts/)" = 3 ]; }
available() { curl -s "$API/clusters/$C" | grep -q '"phase":"available"'; }
is_on() { [ "$(read_only)" = on ]; }
is_off() { [ "$(read_only)" = off ]; }

echo "== setup"
docker network create minirds >/dev/null 2>&1 || true
$COMPOSE up -d --build etcd1 etcd2 etcd3 host1 host2 host3 controller2 >/dev/null 2>&1
wait_until 60 three_hosts || fail "3 hosts did not register"
ok "3 agents registered"
# Leftovers from an earlier run: delete and let the agents clean up.
curl -s -X DELETE "$API/clusters/$C" >/dev/null 2>&1 || true
wait_until 90 no_containers || fail "old $C containers are still there"
curl -s -X POST "$API/clusters" -H 'content-type: application/json' \
  -d "{\"name\":\"$C\",\"replicas\":2}" >/dev/null
wait_until 90 available || fail "cluster did not become available"
TOPO=$(etcdctl get "/minirds/clusters/$C/topology" --print-value-only)
P=$(echo "$TOPO" | sed -E 's/.*"primary":"([^"]+)".*/\1/')
H=$(docker inspect -f '{{index .Config.Labels "minirds.host"}}' "$P")
ok "cluster $C is available (primary $P on $H)"
psql_at "CREATE TABLE t(x int); INSERT INTO t VALUES (1);" | grep -q "INSERT 0 1" || fail "first write failed"
ok "primary accepts writes"

echo "== A: lose etcd, then get it back"
T=$(now)
docker pause etcd1 etcd2 etcd3 >/dev/null
wait_until 15 is_on || fail "$P did not lock itself within 15 s"
psql_at "INSERT INTO t VALUES (2);" | grep -q "read-only transaction" || fail "write succeeded while etcd was frozen"
ok "etcd frozen: $P is read-only"
docker unpause etcd1 etcd2 etcd3 >/dev/null
wait_until 30 is_off || fail "$P did not unlock within 30 s of etcd coming back"
psql_at "INSERT INTO t VALUES (3);" | grep -q "INSERT 0 1" || fail "write failed after unlock"
ok "etcd back: $P accepts writes again"
LOG=$(docker logs --since "$T" "$H" 2>&1)
grep -q "lost contact with etcd, fencing my own primary" <<<"$LOG" || fail "no 'lost contact' log line"
grep -q "self-fenced" <<<"$LOG" || fail "no 'self-fenced' log line"
grep -q "etcd is back and I'm still primary, unfenced" <<<"$LOG" || fail "no 'unfenced' log line"
ok "log: lost contact -> self-fenced -> unfenced"

echo "== B: a failover happens while cut off"
$COMPOSE stop controller2 >/dev/null 2>&1
TOPO=$(etcdctl get "/minirds/clusters/$C/topology" --print-value-only)
E=$(echo "$TOPO" | sed -E 's/.*"epoch":([0-9]+).*/\1/')
if [ "$P" = "$C-0" ]; then O="$C-1"; else O="$C-0"; fi
NEW=$(echo "$TOPO" | sed -E "s/\"epoch\":$E/\"epoch\":$((E + 1))/; s/\"primary\":\"$P\"/\"primary\":\"$O\"/")
T=$(now)
docker pause etcd1 etcd2 etcd3 >/dev/null
wait_until 15 is_on || fail "$P did not lock itself within 15 s"
docker unpause etcd1 etcd2 etcd3 >/dev/null
etcdctl put "/minirds/clusters/$C/topology" "$NEW" >/dev/null
ok "topology now says $O is primary at epoch $((E + 1))"
sleep 10
is_on || fail "$P unlocked even though $O is primary now"
psql_at "INSERT INTO t VALUES (4);" | grep -q "read-only transaction" || fail "old primary accepted a write"
ok "10 s later $P is still read-only"
LOG=$(docker logs --since "$T" "$H" 2>&1)
grep -q "self-fenced" <<<"$LOG" || fail "no 'self-fenced' log line"
if grep -q "unfenced" <<<"$LOG"; then
  # The agent read etcd before the put landed; the fence loop must lock it again.
  grep -q "stale primary, fencing" <<<"$LOG" || fail "unfenced without being fenced again"
  ok "log: self-fenced -> (briefly unfenced) -> stale primary, fencing"
else
  ok "log: self-fenced, never unfenced"
fi

echo "== cleanup"
$COMPOSE start controller2 >/dev/null 2>&1
curl -s -X DELETE "$API/clusters/$C" >/dev/null
wait_until 90 no_containers || fail "$C containers were not removed"
ok "cluster deleted and its containers removed"
trap - EXIT
echo "SELF-FENCE TEST PASSED"
