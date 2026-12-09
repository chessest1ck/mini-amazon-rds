#!/usr/bin/env bash
# Replace-members test for the controller. Starts a temporary etcd and a local controller
# (MINIRDS_REPLACE_AFTER=10), with four fake hosts and fake instance statuses instead of agents
# and Postgres. It checks that a replica on a dead host is replaced by a new member on the
# spare host, that the old member's Destroy stays until its status key is gone, and that after a
# failover the retired old primary is replaced too. It does not touch the compose stack.
#
# Fake hosts hold long leases; one test revokes a lease to make its host disappear. A background
# loop rewrites every instance's status each second from small files in $TMP/st, so the
# statuses stay fresh and the test can change them, or stop one the way a destroyed instance does.
#
# Needs Docker, cargo, protoc and curl. Run: bash crates/controller/replace-test.sh
set -euo pipefail

cd "$(dirname "$0")/../.."

ETCD=replace-test-etcd
ETCD_PORT=${ETCD_PORT:-23794}
API_PORT=${API_PORT:-18096}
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

NO_COLOR=1 MINIRDS_REPLACE_AFTER=10 MINIRDS_ETCD="http://127.0.0.1:$ETCD_PORT" MINIRDS_LISTEN="127.0.0.1:$API_PORT" \
  MINIRDS_CONTROLLER_ID=ctl-test "$BIN" >"$TMP/controller.log" 2>&1 &
PID=$!
wait_until 30 "controller serves its API" curl -sf "$B/clusters"

# Fake hosts. A lease that long is never renewed, and never expires during the test.
# h2's lease is kept so that the test can revoke it, which makes the host disappear.
for h in h1 h2 h3 h4; do
  lease=$(e lease grant 600 | awk '{print $2}')
  [ "$h" = h2 ] && H2_LEASE=$lease
  e put --lease="$lease" "/minirds/hosts/$h" \
    "{\"host\":\"$h\",\"agent_url\":\"http://$h:7000\"}" >/dev/null
done

# orders-0 is the primary, orders-2 is the replica with more WAL (200 against 100).
set_state orders-0 h1 primary 1 300 true null
set_state orders-1 h2 replica 1 100 true '"orders-0"'
set_state orders-2 h3 replica 1 200 true '"orders-0"'
status_loop &
LOOP=$!

# 1. A cluster with two replicas becomes available on h1, h2 and h3. h4 is the spare.
curl -sf -X POST "$B/clusters" -H 'content-type: application/json' \
  -d '{"name":"orders","replicas":2}' >/dev/null || fail "create orders"
cluster_available() { curl -sf "$B/clusters/orders" | grep -q '"phase":"available"'; }
wait_until 40 "the cluster becomes available" cluster_available
for i in orders-0 orders-1 orders-2; do
  has "\"instance\":\"$i\"" topology || fail "$i should be a member"
done
members() { topology | grep -o '"instance":"[a-z0-9-]*"' | sort | tr '\n' ' '; }

# 2. h2 disappears. About 10 to 20 s later orders-1 is replaced by orders-3 on the spare host.
e lease revoke "$H2_LEASE" >/dev/null
started=$SECONDS
wait_until 60 "a new member orders-3 appears" has '"instance":"orders-3"' topology
echo "    replacement planned after about $((SECONDS - started))s"
has '"instance":"orders-1"' topology && fail "orders-1 should have left the members"
has '"instance":"orders-3","host":"h4"' topology || fail "orders-3 should be on the spare host h4"
has '"epoch":1' topology || fail "a replacement must not change the epoch"
has '"primary":"orders-0"' topology || fail "a replacement must not change the primary"
[ "$(primary_key)" = "orders-0" ] || fail "/primary changed"
has '"action":"destroy"' command_of h2 orders-1 || fail "the old member should get Destroy under h2"
has '"role":"replica"' command_of h4 orders-3 || fail "orders-3 should run as a replica"
has '"upstream":"orders-0"' command_of h4 orders-3 || fail "orders-3 should follow the primary"
echo "ok: orders-1 replaced by orders-3 on h4; Destroy for orders-1; primary and epoch unchanged"

# The new member comes up and reports. Replicas keep following the primary.
set_state orders-3 h4 replica 1 100 true '"orders-0"'

# 3. The Destroy stays while orders-1 still has a status key, and goes once the agent has
# removed the instance and deleted that key.
sleep 7
has '"action":"destroy"' command_of h2 orders-1 || fail "the Destroy was deleted while the status key exists"
echo "ok: the Destroy stays while the old instance still has a status key"
rm -f "$TMP/st/orders-1"
sleep 2
e del /minirds/clusters/orders/status/orders-1 >/dev/null
destroy_gone() { [ -z "$(command_of h2 orders-1)" ]; }
wait_until 20 "the Destroy is deleted after the status key is gone" destroy_gone
has '"instance":"orders-3"' topology || fail "orders-3 must stay a member"

# 4. The primary fails. After the failover the retired old primary is replaced as well.
set_state orders-0 h1 primary 1 300 false null
wait_until 45 "the failover starts" has '"phase":"failing_over"' topology
has '"primary":"orders-2"' topology || fail "orders-2 has the most WAL and should be chosen"
set_state orders-2 h3 primary 2 200 true null
set_state orders-3 h4 replica 2 100 true '"orders-2"'
wait_until 30 "the cluster becomes available again" cluster_available
wait_until 10 "/primary names the new primary" has orders-2 primary_key
wait_until 40 "the retired old primary is replaced by orders-4" has '"instance":"orders-4"' topology
has '"instance":"orders-0"' topology && fail "orders-0 should have left the members"
[ "$(members | wc -w | tr -d " ")" = 3 ] || fail "the cluster should be back to 3 members, got: $(members)"
has '"epoch":2' topology || fail "the epoch should still be 2"
has '"action":"destroy"' command_of h1 orders-0 || fail "the old primary should get Destroy"
has '"upstream":"orders-2"' command_of h1 orders-4 || fail "orders-4 should follow the new primary"
[ "$(primary_key)" = "orders-2" ] || fail "/primary should name orders-2"
echo "ok: after the failover orders-0 is replaced by orders-4; 3 members: $(members)"

# 5. It settles: nothing else is replaced.
set_state orders-4 h1 replica 2 100 true '"orders-2"'
sleep 12
[ "$(members | wc -w | tr -d " ")" = 3 ] || fail "the members changed again: $(members)"
has '"epoch":2' topology || fail "the epoch changed again"
echo "ok: stable afterwards"

echo "PASS"
