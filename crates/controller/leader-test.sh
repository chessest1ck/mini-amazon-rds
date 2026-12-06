#!/usr/bin/env bash
# Leader election test for the controller. Starts a temporary etcd and two local controllers,
# then checks that only one of them reconciles, and that the other takes over when the
# leader loses its key or dies. It does not touch the compose stack and needs no Postgres.
#
# Needs Docker, cargo, protoc and curl. Run: bash crates/controller/leader-test.sh
set -euo pipefail

cd "$(dirname "$0")/../.."

ETCD=leader-test-etcd
ETCD_PORT=${ETCD_PORT:-23791}
PORT_A=${PORT_A:-18091}
PORT_B=${PORT_B:-18092}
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
    echo "--- controller $n log (last 15 lines)"
    tail -15 "$TMP/$n.log" 2>/dev/null || true
  done
  exit 1
}

e() { docker exec "$ETCD" etcdctl "$@"; }
count() { grep -c -- "$1" "$2" || true; }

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

start() { # <name> <port>: run a controller in the background, log to $TMP/<name>.log
  NO_COLOR=1 MINIRDS_ETCD="http://127.0.0.1:$ETCD_PORT" MINIRDS_LISTEN="127.0.0.1:$2" \
    MINIRDS_CONTROLLER_ID="ctl-$1" "$BIN" >"$TMP/$1.log" 2>&1 &
}

create() { # <port> <cluster>
  curl -sf -X POST "http://127.0.0.1:$1/clusters" -H 'content-type: application/json' \
    -d "{\"name\":\"$2\",\"replicas\":2}" >/dev/null || fail "create $2 through port $1"
}

placed() { e get --print-value-only "/minirds/clusters/$1/topology" | grep -q '"members":\[{'; }
applied() { # <cluster> <log>: number of plans this controller applied for the cluster
  count "applied plan.*cluster=$1 " "$2"
}

cargo build -q -p minirds-controller

docker run -d --name "$ETCD" -p "127.0.0.1:$ETCD_PORT:2379" "$IMAGE" etcd \
  --listen-client-urls http://0.0.0.0:2379 \
  --advertise-client-urls "http://127.0.0.1:$ETCD_PORT" >/dev/null
wait_until 20 "etcd answers" e endpoint health

for h in h1 h2 h3; do
  e put "/minirds/hosts/$h" "{\"host\":\"$h\",\"agent_url\":\"http://$h:7000\"}" >/dev/null
done

# 1. Two controllers, one leader. A starts first, so it wins.
start a "$PORT_A"
PID_A=$!
wait_until 20 "controller a becomes leader" grep -q 'became leader' "$TMP/a.log"
start b "$PORT_B"
PID_B=$!
wait_until 20 "controller b serves its API" curl -sf "http://127.0.0.1:$PORT_B/clusters"
sleep 4
[ "$(count 'became leader' "$TMP/a.log")" = 1 ] || fail "a should become leader once"
[ "$(count 'became leader' "$TMP/b.log")" = 0 ] || fail "b is a follower and must not become leader"
echo "ok: only one controller became leader"

# 2. A cluster created through either API is reconciled once, by the leader.
create "$PORT_A" alpha
create "$PORT_B" beta
wait_until 20 "alpha is placed" placed alpha
wait_until 20 "beta is placed" placed beta
sleep 8 # more than one tick: a repeat would show up as another applied plan
for c in alpha beta; do
  [ "$(applied $c "$TMP/a.log")" = 1 ] || fail "$c should be applied once by the leader"
  [ "$(applied $c "$TMP/b.log")" = 0 ] || fail "$c was reconciled by the follower"
done
[ "$(count 'reconcile:' "$TMP/b.log")" = 0 ] || fail "the follower ran a reconcile pass"
echo "ok: each cluster was applied once, by the leader only"

# 3. The leader's key disappears. It must notice, and the follower must take over.
leader_key=$(grep -o 'key=/minirds/controller/leader/[0-9a-f]*' "$TMP/a.log" | head -1 | cut -d= -f2)
[ -n "$leader_key" ] || fail "no leader key in a's log"
e del "$leader_key" >/dev/null
wait_until 10 "a notices it lost the key" grep -q 'lost leadership' "$TMP/a.log"
wait_until 10 "b becomes leader" grep -q 'became leader' "$TMP/b.log"

# 4. The leader dies without a goodbye. The other controller takes over within about 10 s.
kill -9 "$PID_B"
wait "$PID_B" 2>/dev/null || true
PID_B=
started=$SECONDS
a_led_twice() { [ "$(count 'became leader' "$TMP/a.log")" = 2 ]; }
wait_until 15 "a becomes leader again" a_led_twice
took=$((SECONDS - started))
[ "$took" -le 12 ] || fail "takeover took ${took}s"
echo "ok: takeover after kill -9 took about ${took}s"

create "$PORT_A" gamma
wait_until 20 "the new leader reconciles a new cluster" placed gamma
[ "$(applied gamma "$TMP/a.log")" = 1 ] || fail "gamma should be applied once"

# 5. A paused leader. Bring b back, freeze a (the leader) until its lease runs out, and let b
# take over. When a wakes up, it must not write anything.
start b "$PORT_B"
PID_B=$!
wait_until 20 "b serves its API again" curl -sf "http://127.0.0.1:$PORT_B/clusters"
kill -STOP "$PID_A"
wait_until 15 "b becomes leader while a is frozen" grep -q 'became leader' "$TMP/b.log"
create "$PORT_B" delta
wait_until 20 "b places a new cluster" placed delta
kill -CONT "$PID_A"
a_lost_twice() { [ "$(count 'lost leadership' "$TMP/a.log")" -ge 2 ]; }
wait_until 10 "a notices it lost leadership after waking up" a_lost_twice
sleep 6
[ "$(applied delta "$TMP/a.log")" = 0 ] || fail "the old leader wrote after it lost its lease"
[ "$(applied delta "$TMP/b.log")" = 1 ] || fail "delta should be applied once, by b"
echo "ok: a paused leader did not write after it woke up"

echo "PASS"
