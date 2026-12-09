#!/usr/bin/env bash
# When the controller replaces a replica, the agent that destroys the old one
# must also drop its replication slot on the primary. Otherwise the primary
# keeps WAL forever for a replica that will never come back.
#
# The test makes a cluster with one replica (2 of the 3 hosts), then retires
# the replica by writing a Stop for it, the way the controller marks a retired
# member. The real controller then replaces it on the free host and sends the
# old one Destroy. Run from the repo root:
#   bash scripts/test_drop_slot.sh
set -euo pipefail
cd "$(dirname "$0")/.."

COMPOSE="docker compose -f deploy/docker-compose.yml"
API=http://localhost:8081
C=dslot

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
topology() { etcdctl get "/minirds/clusters/$C/topology" --print-value-only; }
primary_now() { topology | sed -E 's/.*"primary":"([^"]+)".*/\1/'; }
slots_on_primary() { sql "$P" "SELECT string_agg(slot_name, ',' ORDER BY slot_name) FROM pg_replication_slots"; }

cleanup() {
  curl -s -X DELETE "$API/clusters/$C" >/dev/null 2>&1 || true
}
trap cleanup EXIT

no_containers() { [ -z "$(docker ps -aq --filter "label=minirds.cluster=$C")" ]; }
three_hosts() { [ "$(etcdctl get --prefix /minirds/hosts/ --keys-only | grep -c hosts/)" = 3 ]; }
available() { curl -s "$API/clusters/$C" | grep -q '"phase":"available"'; }
has_old_slot() { [ "$(slots_on_primary)" = "$OLD_SLOT" ]; }
new_is_member() { topology | grep -q "\"instance\":\"$NEW\"" && ! topology | grep -q "\"instance\":\"$R\""; }
old_is_gone() { [ -z "$(docker ps -aq --filter "name=^$R\$")" ]; }
old_status_gone() { [ -z "$(etcdctl get "/minirds/clusters/$C/status/$R" --print-value-only)" ]; }
only_new_slot() { [ "$(slots_on_primary)" = "$NEW_SLOT" ]; }
new_streams() { sql "$P" "SELECT application_name || ':' || state FROM pg_stat_replication" | grep -q "^$NEW:streaming$"; }
new_has_row() { [ "$(sql "$NEW" "SELECT count(*) FROM t")" = 1 ]; }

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
P=$(primary_now)
if [ "$P" = "$C-0" ]; then R="$C-1"; else R="$C-0"; fi
HR=$(host_of "$R")
NEW="$C-2"
OLD_SLOT="slot_${R//-/_}"
NEW_SLOT="slot_${NEW//-/_}"
ok "cluster $C is available (primary $P, replica $R on $HR)"
sql "$P" "CREATE TABLE t(x text); INSERT INTO t VALUES ('before');" | grep -q "INSERT 0 1" || fail "write failed"
wait_until 30 has_old_slot || fail "$P does not have $OLD_SLOT (it has: $(slots_on_primary))"
ok "$P has $R's slot $OLD_SLOT"

echo "== retire $R"
E=$(topology | sed -E 's/.*"epoch":([0-9]+).*/\1/')
etcdctl put "/minirds/commands/$HR/$R" \
  "{\"cluster\":\"$C\",\"instance\":\"$R\",\"epoch\":$E,\"action\":{\"action\":\"stop\"}}" >/dev/null
wait_until 60 new_is_member || fail "the controller did not replace $R with $NEW"
ok "controller replaced $R with $NEW"
wait_until 60 old_is_gone || fail "$R was not destroyed"
wait_until 30 old_status_gone || fail "the status key of $R is still there"
ok "$R is destroyed and its status key is gone"

echo "== slots on the primary"
wait_until 90 new_streams || fail "$NEW does not stream from $P"
wait_until 30 only_new_slot || fail "$P should only have $NEW_SLOT, it has: $(slots_on_primary)"
ok "$P has only $NEW_SLOT ($OLD_SLOT was dropped)"
grep -q "dropped the removed replica's slot" <<<"$(docker logs "$HR" 2>&1)" \
  || fail "agent did not log the slot drop"
ok "the agent logged the slot drop"
wait_until 30 new_has_row || fail "$NEW does not have the row"
ok "$NEW streams from $P and has the row"

echo "== cleanup"
curl -s -X DELETE "$API/clusters/$C" >/dev/null
wait_until 120 no_containers || fail "$C containers were not removed"
ok "cluster deleted and its containers removed"
trap - EXIT
echo "DROP SLOT TEST PASSED"
