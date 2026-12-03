#!/usr/bin/env bash
# Proves the 3-node etcd cluster keeps working with 1 node down, and refuses
# writes with 2 nodes down (no majority). Restarts the stopped nodes on exit.
set -euo pipefail
KEY="/minirds-test/survival-$$"

fail() { echo "ETCD SURVIVAL FAIL: $*" >&2; exit 1; }
ctl() { local node=$1; shift; docker exec "$node" etcdctl --command-timeout=3s "$@"; }
value() { ctl "$1" get "$KEY" --print-value-only; }
wait_healthy() {
  local i
  for i in $(seq 1 30); do
    ctl etcd1 endpoint health --cluster >/dev/null 2>&1 && return 0
    sleep 1
  done
  return 1
}
# An election may be in progress right after a node stops.
retry_put() {
  local i
  for i in $(seq 1 15); do
    ctl "$1" put "$KEY" "$2" >/dev/null 2>&1 && return 0
    sleep 1
  done
  return 1
}
restore() {
  docker start etcd1 etcd2 etcd3 >/dev/null 2>&1 || true
  wait_healthy && ctl etcd1 del "$KEY" >/dev/null 2>&1 || true
}
trap restore EXIT

wait_healthy || fail "cluster is not healthy at the start"
ctl etcd1 put "$KEY" before >/dev/null

for down in etcd1 etcd2 etcd3; do
  survivor=etcd1
  if [ "$down" = etcd1 ]; then survivor=etcd2; fi
  echo "== $down down"
  docker stop "$down" >/dev/null
  retry_put "$survivor" "without-$down" || fail "write refused with only $down down"
  [ "$(value "$survivor")" = "without-$down" ] || fail "read is wrong with $down down"
  docker start "$down" >/dev/null
  wait_healthy || fail "$down did not rejoin"
  [ "$(value "$down")" = "without-$down" ] || fail "$down missed the write made while it was down"
done

echo "== etcd2 and etcd3 down"
docker stop etcd2 etcd3 >/dev/null
if ctl etcd1 put "$KEY" no-majority >/dev/null 2>&1; then fail "write accepted without a majority"; fi
docker start etcd2 etcd3 >/dev/null
wait_healthy || fail "cluster did not recover"
retry_put etcd1 after || fail "write refused after recovery"
echo "ETCD SURVIVAL OK"
