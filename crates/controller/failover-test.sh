#!/usr/bin/env bash
# Failover test for the controller. Starts a temporary etcd and a local controller, with fake
# hosts and fake instance statuses instead of agents and Postgres, then fails the primary and
# checks what the controller writes. It does not touch the compose stack.
#
# Fake hosts hold long leases. A background loop rewrites every instance's status each second
# from small files in $TMP/st, so the statuses stay fresh and the test can change them.
# The primary reports db_reachable false, which is how detection fails it without a database.
# The cluster is in sync mode, to check that sync_names drops the old primary.
#
# Needs Docker, cargo, protoc and curl. Run: bash crates/controller/failover-test.sh
set -euo pipefail

cd "$(dirname "$0")/../.."

ETCD=failover-test-etcd
ETCD_PORT=${ETCD_PORT:-23792}
API_PORT=${API_PORT:-18093}
IMAGE=quay.io/coreos/etcd:v3.6.17
BIN="${CARGO_TARGET_DIR:-target}/debug/minirds-controller"
B=http://127.0.0.1:$API_PORT
TMP=$(mktemp -d)
mkdir "$TMP/st"
PID=
LOOP=

cleanup() {
  for pid in "$LOOP" "$PID"; do
    if [ -n "$pid" ]; then
      kill "$pid" 2>/dev/null || true
      wait "$pid" 2>/dev/null || true
    fi
  done
  docker rm -f "$ETCD" >/dev/null 2>&1 || true
  rm -rf "$TMP"
}
trap cleanup EXIT

fail() {
  echo "FAIL: $1"
  echo "--- controller log (last 25 lines)"
  tail -25 "$TMP/controller.log" 2>/dev/null || true
  exit 1
}

e() { docker exec "$ETCD" etcdctl "$@"; }
topology() { e get --print-value-only /minirds/clusters/orders/topology; }
primary_key() { e get --print-value-only /minirds/clusters/orders/primary; }
command_of() { e get --print-value-only "/minirds/commands/$1/$2"; }

# wait_until <seconds> <description> <command...>: retry once a second until it succeeds.
wait_until() {
  local limit=$1 what=$2
  shift 2
  for _ in $(seq "$limit"); do
    if "$@" >/dev/null 2>&1; then
      echo "ok: $what"
      return
    fi
    sleep 1
  done
  fail "$what (gave up after ${limit}s)"
}

# has <text> <command...>: the command's output contains the text.
has() {
  local text=$1
  shift
  "$@" | grep -qF -- "$text"
}

# set_state <instance> <host> <role> <epoch_seen> <receive_lsn> <db_reachable> <upstream json>
set_state() {
  printf '%s\n' "$*" >"$TMP/st/$1.tmp"
  mv "$TMP/st/$1.tmp" "$TMP/st/$1"
}

# Rewrite every status once a second. The etcd image has no shell, so each put is its own call.
status_loop() {
  while true; do
    now=$(date -u +%Y-%m-%dT%H:%M:%SZ)
    for f in "$TMP"/st/*; do
      [ -f "$f" ] || continue
      read -r inst host role epoch lsn reach up <"$f"
      json="{\"instance\":\"$inst\",\"host\":\"$host\",\"role\":\"$role\",\"db_reachable\":$reach,\"receive_lsn\":$lsn,\"replay_lsn\":$lsn,\"timeline\":1,\"epoch_seen\":$epoch,\"upstream\":$up,\"reported_at\":\"$now\"}"
      e put "/minirds/clusters/orders/status/$inst" "$json" >/dev/null 2>&1 || true
    done
    sleep 1
  done
}

cargo build -q -p minirds-controller

docker run -d --name "$ETCD" -p "127.0.0.1:$ETCD_PORT:2379" "$IMAGE" etcd \
  --listen-client-urls http://0.0.0.0:2379 \
  --advertise-client-urls "http://127.0.0.1:$ETCD_PORT" >/dev/null
wait_until 20 "etcd answers" e endpoint health

NO_COLOR=1 MINIRDS_ETCD="http://127.0.0.1:$ETCD_PORT" MINIRDS_LISTEN="127.0.0.1:$API_PORT" \
  MINIRDS_CONTROLLER_ID=ctl-test "$BIN" >"$TMP/controller.log" 2>&1 &
PID=$!
wait_until 30 "controller serves its API" curl -sf "$B/clusters"

# Fake hosts. A lease that long is never renewed, and never expires during the test.
for h in h1 h2 h3; do
  lease=$(e lease grant 600 | awk '{print $2}')
  e put --lease="$lease" "/minirds/hosts/$h" \
    "{\"host\":\"$h\",\"agent_url\":\"http://$h:7000\"}" >/dev/null
done

# orders-0 is the primary, orders-2 is the replica with more WAL (200 against 100).
set_state orders-0 h1 primary 1 300 true null
set_state orders-1 h2 replica 1 100 true '"orders-0"'
set_state orders-2 h3 replica 1 200 true '"orders-0"'
status_loop &
LOOP=$!

# 1. A three-member cluster becomes available.
curl -sf -X POST "$B/clusters" -H 'content-type: application/json' \
  -d '{"name":"orders","replicas":2,"mode":"sync"}' >/dev/null || fail "create orders"
cluster_available() { curl -sf "$B/clusters/orders" | grep -q '"phase":"available"'; }
wait_until 40 "the cluster becomes available" cluster_available
has '"primary":"orders-0"' topology || fail "the primary should start as orders-0"
has '"sync_names":["orders-1","orders-2"]' topology || fail "a sync cluster lists both replicas"

# 2. The primary's database stops answering. After 10 to 20 s the controller starts a failover.
set_state orders-0 h1 primary 1 300 false null
started=$SECONDS
wait_until 45 "the topology moves to epoch 2, failing over" has '"phase":"failing_over"' topology
echo "    failover started after about $((SECONDS - started))s"
has '"epoch":2' topology || fail "the epoch should be 2"
has '"primary":"orders-2"' topology || fail "the replica with the most WAL should be chosen"
[ "$(primary_key)" = "orders-0" ] || fail "/primary must still name the old primary"
has '"sync_names":["orders-1"]' topology ||
  fail "sync_names must drop the old primary and the new primary"
echo "ok: epoch 2, primary is orders-2, /primary still names orders-0"
echo "ok: sync_names is orders-1 only, without the stopped old primary"

has '"role":"primary"' command_of h3 orders-2 || fail "orders-2 should be told to run as primary"
has '"epoch":2' command_of h3 orders-2 || fail "the command for orders-2 should carry epoch 2"
has '"upstream":null' command_of h3 orders-2 || fail "the new primary has no upstream"
has '"role":"replica","upstream":"orders-2"' command_of h2 orders-1 ||
  fail "orders-1 should follow orders-2"
has '"epoch":2' command_of h2 orders-1 || fail "the command for orders-1 should carry epoch 2"
has '"action":"stop"' command_of h1 orders-0 || fail "the old primary should be told to stop"
echo "ok: commands are primary, replica of the new primary, and stop for the old primary"

# 3. The candidate reports that it is the primary at the new epoch.
set_state orders-2 h3 primary 2 200 true null
set_state orders-1 h2 replica 2 100 true '"orders-2"'
wait_until 30 "the cluster becomes available again" cluster_available
wait_until 10 "/primary names the new primary" has orders-2 primary_key
has '"epoch":2' topology || fail "the epoch should still be 2"

# 4. It settles. Once the failover is confirmed the retired old primary is replaced (see
# replace-test.sh), here by orders-3 on the host it freed. Nothing else happens.
wait_until 40 "the retired old primary is replaced" has '"instance":"orders-3"' topology
sleep 12
has '"epoch":2' topology || fail "the epoch changed again"
has '"phase":"available"' topology || fail "the phase should stay available"
has '"instance":"orders-0"' topology && fail "the old primary should have left the members"
has '"sync_names":["orders-1","orders-3"]' topology ||
  fail "sync_names should list the two replicas, not the removed old primary"
has '"action":"destroy"' command_of h1 orders-0 || fail "the old primary must be destroyed"
[ "$(primary_key)" = "orders-2" ] || fail "/primary changed again"
echo "ok: stable after the failover, and the old primary was replaced"

echo "PASS"
