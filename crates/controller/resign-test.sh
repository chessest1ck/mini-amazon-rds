#!/usr/bin/env bash
# Shutdown test for the controller. Starts a temporary etcd and two local controllers, sends
# SIGTERM, and checks that a leader resigns (so the other one takes over in under 3 s instead
# of waiting for the 5 s lease), that a follower leaves the leader's key alone, and that both
# exit with status 0. It does not touch the compose stack and needs no Postgres.
#
# Needs Docker, cargo, protoc and curl. Run: bash crates/controller/resign-test.sh
set -euo pipefail

cd "$(dirname "$0")/../.."

ETCD=resign-test-etcd
ETCD_PORT=${ETCD_PORT:-23793}
PORT_A=${PORT_A:-18094}
PORT_B=${PORT_B:-18095}
IMAGE=quay.io/coreos/etcd:v3.6.17
BIN="${CARGO_TARGET_DIR:-target}/debug/minirds-controller"
TMP=$(mktemp -d)
PID_A=
PID_B=

cleanup() {
  for pid in "$PID_A" "$PID_B"; do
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
  for n in a b; do
    echo "--- controller $n log (last 12 lines)"
    tail -12 "$TMP/$n.log" 2>/dev/null || true
  done
  exit 1
}

e() { docker exec "$ETCD" etcdctl "$@"; }
count() { grep -c -- "$1" "$2" || true; }
election_keys() { e get --prefix --keys-only /minirds/controller/leader/ | grep . || true; }

# wait_until <seconds> <description> <command...>: retry every 0.2 s until it succeeds.
wait_until() {
  local limit=$1 what=$2
  shift 2
  for _ in $(seq $((limit * 5))); do
    if "$@" >/dev/null 2>&1; then
      echo "ok: $what"
      return
    fi
    sleep 0.2
  done
  fail "$what (gave up after ${limit}s)"
}

start() { # <name> <port>: run a controller in the background, log to $TMP/<name>.log
  NO_COLOR=1 MINIRDS_ETCD="http://127.0.0.1:$ETCD_PORT" MINIRDS_LISTEN="127.0.0.1:$2" \
    MINIRDS_CONTROLLER_ID="ctl-$1" "$BIN" >"$TMP/$1.log" 2>&1 &
}

# exits_zero <pid>: wait for the process and require status 0.
exits_zero() {
  local rc=0
  wait "$1" || rc=$?
  [ "$rc" = 0 ] || fail "process $1 exited with status $rc"
}

cargo build -q -p minirds-controller

docker run -d --name "$ETCD" -p "127.0.0.1:$ETCD_PORT:2379" "$IMAGE" etcd \
  --listen-client-urls http://0.0.0.0:2379 \
  --advertise-client-urls "http://127.0.0.1:$ETCD_PORT" >/dev/null
wait_until 20 "etcd answers" e endpoint health

# 1. A leads, B follows.
start a "$PORT_A"
PID_A=$!
wait_until 20 "controller a becomes leader" grep -q 'became leader' "$TMP/a.log"
start b "$PORT_B"
PID_B=$!
wait_until 20 "controller b serves its API" curl -sf "http://127.0.0.1:$PORT_B/clusters"
sleep 2
leader_key=$(election_keys | head -1)
[ "$(election_keys | wc -l | tr -d ' ')" = 2 ] || fail "expected two election keys (leader and queued follower)"

# 2. SIGTERM to the follower. It leaves quickly, exits 0, and the leader's key is untouched.
kill -TERM "$PID_B"
exits_zero "$PID_B"
PID_B=
echo "ok: the follower exited with status 0"
grep -q 'stopped campaigning' "$TMP/b.log" || fail "b should log that it stopped campaigning"
[ "$(election_keys)" = "$leader_key" ] || fail "the leader's key changed, or b left its own behind"
[ "$(count 'became leader' "$TMP/b.log")" = 0 ] || fail "b should never have led"
[ "$(count 'lost leadership' "$TMP/a.log")" = 0 ] || fail "a must not lose leadership"
echo "ok: the leader's key was left alone, and b's queue entry is gone"

# 3. SIGTERM to the leader. The other controller leads in under 3 s, well before the lease.
start b "$PORT_B"
PID_B=$!
wait_until 20 "b serves its API again" curl -sf "http://127.0.0.1:$PORT_B/clusters"
sleep 2
kill -TERM "$PID_A"
wait_until 3 "b becomes leader within 3 s of the signal" grep -q 'became leader' "$TMP/b.log"
exits_zero "$PID_A"
PID_A=
echo "ok: the leader exited with status 0"
grep -q 'resigned leadership' "$TMP/a.log" || fail "a should log that it resigned"
[ "$(election_keys | grep -c "$leader_key" || true)" = 0 ] || fail "a's election key is still there"
echo "ok: the leader resigned, and its key is gone"

kill -TERM "$PID_B"
exits_zero "$PID_B"
PID_B=
echo "PASS"
