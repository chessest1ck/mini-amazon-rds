#!/usr/bin/env bash
# Sync mode test for the controller. Starts a temporary etcd and a local controller,
# registers fake hosts, checks the API and what ends up in etcd, then removes both.
# It does not touch the compose stack, and does not test Postgres replication.
#
# Needs Docker, cargo, protoc and curl. Run: bash crates/controller/sync-test.sh
set -euo pipefail

cd "$(dirname "$0")/../.."

ETCD=sync-test-etcd
ETCD_PORT=${ETCD_PORT:-23790}
API_PORT=${API_PORT:-18090}
IMAGE=quay.io/coreos/etcd:v3.6.17
B=http://127.0.0.1:$API_PORT
TMP=$(mktemp -d)
PID=

cleanup() {
  if [ -n "$PID" ]; then
    kill "$PID" 2>/dev/null || true
    wait "$PID" 2>/dev/null || true
  fi
  docker rm -f "$ETCD" >/dev/null 2>&1 || true
  rm -rf "$TMP"
}
trap cleanup EXIT

fail() {
  echo "FAIL: $1"
  echo "--- controller log"
  tail -20 "$TMP/controller.log" 2>/dev/null || true
  exit 1
}

e() { docker exec "$ETCD" etcdctl "$@"; }
topology() { e get --print-value-only "/minirds/clusters/$1/topology"; }

# post <expected status> <json body> <description>
post() {
  local code
  code=$(curl -s -o "$TMP/body" -w '%{http_code}' -X POST "$B/clusters" \
    -H 'content-type: application/json' -d "$2")
  [ "$code" = "$1" ] || fail "$3: expected $1, got $code $(cat "$TMP/body")"
  echo "ok: $3 ($code)"
}

# wait_for <text> <description> <command...>: retry until the command output contains text.
wait_for() {
  local text=$1 what=$2
  shift 2
  for _ in $(seq 20); do
    if "$@" | grep -qF -- "$text"; then
      echo "ok: $what"
      return
    fi
    sleep 1
  done
  fail "$what: did not find $text in: $("$@")"
}

cargo build -q -p minirds-controller

docker run -d --name "$ETCD" -p "127.0.0.1:$ETCD_PORT:2379" "$IMAGE" etcd \
  --listen-client-urls http://0.0.0.0:2379 \
  --advertise-client-urls "http://127.0.0.1:$ETCD_PORT" >/dev/null

MINIRDS_ETCD="http://127.0.0.1:$ETCD_PORT" MINIRDS_LISTEN="127.0.0.1:$API_PORT" \
  "${CARGO_TARGET_DIR:-target}/debug/minirds-controller" >"$TMP/controller.log" 2>&1 &
PID=$!

curl -sf --retry 30 --retry-connrefused --retry-delay 1 "$B/clusters" >/dev/null ||
  fail "controller did not start"

for h in h1 h2 h3; do
  e put "/minirds/hosts/$h" "{\"host\":\"$h\",\"agent_url\":\"http://$h:7000\"}" >/dev/null
done

SYNC='{"name":"payments","replicas":2,"mode":"sync"}'
post 202 "$SYNC" "create a sync cluster"
post 202 "$SYNC" "send the same request again"
post 409 '{"name":"payments","replicas":2}' "same name without mode"
post 400 '{"name":"solo","replicas":0,"mode":"sync"}' "sync with 0 replicas"
post 202 '{"name":"orders","replicas":2}' "create an async cluster"

wait_for '"sync_names":["payments-1","payments-2"]' "sync cluster lists its replicas" \
  topology payments
wait_for '"mode":"sync"' "sync mode reaches the agent command" \
  e get --print-value-only /minirds/commands/h2/payments-1
wait_for '"members":[{' "async cluster is placed" topology orders
wait_for '"sync_names":[]' "async cluster has no sync_names" topology orders

e put /minirds/clusters/orders/spec \
  '{"id":"orders","replicas":2,"mode":"sync","restore":null,"deleting":false}' >/dev/null
wait_for '"sync_names":["orders-1","orders-2"]' "spec edited to sync gets sync_names" \
  topology orders

# Once filled, later passes must not rewrite anything.
before=$(grep -c 'applied plan' "$TMP/controller.log")
sleep 11
after=$(grep -c 'applied plan' "$TMP/controller.log")
[ "$before" = "$after" ] || fail "controller kept writing: $before then $after applied plans"
echo "ok: no repeated writes"

echo "PASS"
