#!/usr/bin/env bash
# A primary that locked itself (lost etcd) must not stay locked forever just
# because its agent restarted in the meantime.
#
# Freeze all of etcd -> the primary makes itself read-only. Then restart the
# primary's host agent while etcd is still frozen, so the agent forgets what it
# locked. Unfreeze -> the new agent must find the read-only primary, see that
# it is still the primary, and unlock it. Run from the repo root:
#   bash scripts/test_remember_fence.sh
set -euo pipefail
cd "$(dirname "$0")/.."

COMPOSE="docker compose -f deploy/docker-compose.yml"
API=http://localhost:8081
C=remfence

fail() { echo "FAIL: $*" >&2; exit 1; }
ok() { echo "ok: $*"; }
etcdctl() { docker exec etcd1 etcdctl "$@"; }
# psql exits 1 when a statement fails (e.g. a refused write); we check the text.
psql_at() { docker exec "$P" psql -U postgres -Atc "$1" 2>&1 || true; }
read_only() { psql_at "SHOW default_transaction_read_only"; }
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
  [ -n "${H:-}" ] && docker start "$H" >/dev/null 2>&1 || true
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
curl -s -X DELETE "$API/clusters/$C" >/dev/null 2>&1 || true
wait_until 90 no_containers || fail "old $C containers are still there"
curl -s -X POST "$API/clusters" -H 'content-type: application/json' \
  -d "{\"name\":\"$C\",\"replicas\":1}" >/dev/null
wait_until 90 available || fail "cluster did not become available"
P=$(etcdctl get "/minirds/clusters/$C/topology" --print-value-only | sed -E 's/.*"primary":"([^"]+)".*/\1/')
H=$(docker inspect -f '{{index .Config.Labels "minirds.host"}}' "$P")
ok "cluster $C is available (primary $P on $H)"
psql_at "CREATE TABLE t(x int); INSERT INTO t VALUES (1);" | grep -q "INSERT 0 1" || fail "first write failed"
ok "primary accepts writes"

echo "== lose etcd, restart the agent while it is gone"
docker pause etcd1 etcd2 etcd3 >/dev/null
wait_until 15 is_on || fail "$P did not lock itself within 15 s"
ok "etcd frozen: $P is read-only"
docker stop "$H" >/dev/null
T=$(now)
docker start "$H" >/dev/null
[ "$(docker inspect -f '{{.State.Running}}' "$P")" = true ] || fail "$P stopped with its agent"
is_on || fail "$P is no longer read-only after the agent restart"
ok "agent $H restarted, $P is still running and read-only"

echo "== etcd comes back"
docker unpause etcd1 etcd2 etcd3 >/dev/null
wait_until 30 is_off || fail "$P is still read-only 30 s after etcd came back"
psql_at "INSERT INTO t VALUES (2);" | grep -q "INSERT 0 1" || fail "write failed after unlock"
ok "$P accepts writes again"
LOG=$(docker logs --since "$T" "$H" 2>&1)
grep -q "found my primary still read-only from before the restart" <<<"$LOG" || fail "no 'found my primary still read-only' log line"
grep -q "etcd is back and I'm still primary, unfenced" <<<"$LOG" || fail "no 'unfenced' log line"
ok "log: found my primary still read-only -> unfenced"

echo "== cleanup"
curl -s -X DELETE "$API/clusters/$C" >/dev/null
wait_until 90 no_containers || fail "$C containers were not removed"
ok "cluster deleted and its containers removed"
trap - EXIT
echo "REMEMBER-FENCE TEST PASSED"
