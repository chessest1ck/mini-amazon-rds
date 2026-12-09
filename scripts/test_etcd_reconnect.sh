#!/usr/bin/env bash
# An agent cut off from the network must register again once the network is
# back. Before the fix, a call made during the cut could wait forever on the
# dead connection, and the host key never came back (only a restart helped).
#
# Cuts host1's agent off the network 3 times (it doesn't hang every time) and
# checks that it registers in etcd again each time. Run from the repo root:
#   bash scripts/test_etcd_reconnect.sh
set -euo pipefail
cd "$(dirname "$0")/.."

COMPOSE="docker compose -f deploy/docker-compose.yml"
NET=minirds
H=host1
ROUNDS=3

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
now() { date -u +%Y-%m-%dT%H:%M:%SZ; }

cleanup() {
  docker network connect "$NET" "$H" >/dev/null 2>&1 || true
}
trap cleanup EXIT

three_hosts() { [ "$(etcdctl get --prefix /minirds/hosts/ --keys-only | grep -c hosts/)" = 3 ]; }
registered() { [ -n "$(etcdctl get "/minirds/hosts/$H" --keys-only)" ]; }
gone() { ! registered; }

echo "== setup"
docker network create "$NET" >/dev/null 2>&1 || true
$COMPOSE up -d --build etcd1 etcd2 etcd3 host1 host2 host3 >/dev/null 2>&1
wait_until 60 three_hosts || fail "3 hosts did not register"
ok "3 agents registered"

for r in $(seq 1 "$ROUNDS"); do
  echo "== round $r: cut $H off the network"
  T=$(now)
  docker network disconnect "$NET" "$H" >/dev/null
  wait_until 15 gone || fail "$H's host key did not expire while it was cut off"
  ok "$H's host key expired"
  sleep 5
  docker network connect "$NET" "$H" >/dev/null
  wait_until 30 registered || fail "$H did not register in etcd again within 30 s"
  grep -q "registered host" <<<"$(docker logs --since "$T" "$H" 2>&1)" || fail "no 'registered host' log line"
  ok "network back: $H registered again"
done

trap - EXIT
echo "ETCD RECONNECT TEST PASSED"
