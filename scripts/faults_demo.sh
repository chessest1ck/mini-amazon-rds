#!/usr/bin/env bash
# Manual demo of scripts/faults/*.sh on a real cluster.
#
# Creates a cluster through the controller API, keeps the write checker
# writing through the proxy, and runs each fault script against the primary:
# pause, kill and partition (followed by heal). After each one it checks that
# no acknowledged write was lost and reports the longest write gap and whether
# the controller failed over (the epoch went up).
# On exit it heals, deletes the cluster and removes its temp files.
#
# Needs the whole stack: docker compose -f deploy/docker-compose.yml up -d --build
set -euo pipefail
cd "$(dirname "$0")/.."

API=${API:-http://localhost:8080}
C=fdemo
F=scripts/faults
CHECK=target/debug/minirds-check
DIR=

fail() { echo "FAULTS DEMO FAIL: $*" >&2; exit 1; }
ok() { echo "ok: $*"; }
topo() { docker exec etcd1 etcdctl get "/minirds/clusters/$C/topology" --print-value-only; }
epoch() { topo | jq -r .epoch; }
primary() { topo | jq -r '.primary // "-"'; }
available() { curl -s "$API/clusters/$C" | jq -e '.phase == "available"' >/dev/null 2>&1; }
gone() { [ -z "$(docker ps -aq --filter "label=minirds.cluster=$C")" ]; }
wait_for() { local n=$1; shift; for _ in $(seq "$n"); do "$@" && return 0; sleep 1; done; return 1; }

cleanup() {
  "$F/heal.sh" "$C" >/dev/null 2>&1 || true
  # An agent that stayed cut off from etcd would block the cluster's removal; restart it.
  local h
  for h in host1 host2 host3; do
    if ! docker exec etcd1 etcdctl get "/minirds/hosts/$h" --keys-only 2>/dev/null | grep -q .; then
      echo "cleanup: $h is not registered in etcd, restarting it" >&2
      docker restart "$h" >/dev/null 2>&1 || true
    fi
  done
  curl -s -X DELETE "$API/clusters/$C" >/dev/null 2>&1 || true
  [ -n "$DIR" ] && rm -rf "$DIR"
  return 0
}
trap cleanup EXIT

# run_fault <name> <seconds to write> <same|failover> <command...>: write through the
# proxy and run the fault after 8 s. For "failover", wait until the controller has
# moved the primary (epoch up) before healing. Then heal and verify.
run_fault() {
  local name=$1 secs=$2 expect=$3; shift 3
  local e0 p0 h0 acks="$DIR/$name.acks" report code gap
  e0=$(epoch); p0=$(primary); h0=$(topo | jq -r --arg p "$p0" '.members[] | select(.instance == $p) | .host')
  "$CHECK" write --dsn "$DSN" --duration "${secs}s" --out "$acks" 2>"$DIR/$name.log" &
  local w=$!
  sleep 8
  echo "fault record: $("$@" 2>/dev/null)"
  if [ "$expect" = failover ]; then
    wait_for 90 sh -c "[ \"\$(docker exec etcd1 etcdctl get /minirds/clusters/$C/topology --print-value-only | jq .epoch)\" -gt $e0 ]" \
      || fail "$name: the controller did not fail over within 90 s"
  fi
  wait_for 90 available || fail "$name: cluster did not become available again"
  "$F/heal.sh" "$C" >/dev/null
  wait_for 30 sh -c "docker exec etcd1 etcdctl get /minirds/hosts/$h0 --keys-only | grep -q ." \
    || fail "$name: after heal, $h0's agent did not register in etcd again within 30 s"
  wait "$w" || fail "$name: writer failed: $(tail -2 "$DIR/$name.log")"
  set +e; report=$("$CHECK" verify --dsn "$DSN" --acks "$acks" 2>/dev/null); code=$?; set -e
  [ "$code" = 0 ] || fail "$name: verify exited $code: $report"
  gap=$(jq .max_unavailable_ms <<<"$report")
  if [ "$expect" = same ] && [ "$(epoch)" != "$e0" ]; then fail "$name: expected no failover, but the epoch moved"; fi
  ok "$name: acked $(jq .acked <<<"$report"), lost $(jq -c .lost <<<"$report"), longest gap ${gap} ms, epoch $e0 -> $(epoch), primary $p0 -> $(primary)"
  wait_for 120 available || fail "$name: cluster not available after heal"
}

echo "== setup"
command -v jq >/dev/null || fail "jq is required"
curl -sf "$API/clusters" >/dev/null || fail "controller API not reachable at $API (start the stack first)"
cargo build -q -p minirds-check
DIR=$(mktemp -d)
curl -s -X DELETE "$API/clusters/$C" >/dev/null || true
wait_for 120 gone || fail "an old $C cluster is still being removed"
curl -s -X POST "$API/clusters" -H 'content-type: application/json' -d "{\"name\":\"$C\",\"replicas\":2}" >/dev/null
wait_for 120 available || fail "cluster did not become available"
PORT=$(curl -s "$API/clusters/$C" | jq -r .writer_port)
DSN="host=127.0.0.1 port=$PORT user=postgres password=postgres dbname=postgres connect_timeout=2"
ok "cluster $C is available, primary $(primary), writer port $PORT"

echo "== 1. pause the primary for 5 s (shorter than failure detection)"
run_fault pause 25 same "$F/pause_primary.sh" "$C" 5

echo "== 2. kill the primary's Postgres (its agent is still alive)"
run_fault kill 25 same "$F/kill_primary.sh" "$C"

echo "== 3. partition the primary and its host agent, then heal"
run_fault partition 60 failover "$F/partition_primary.sh" "$C"

echo "FAULTS DEMO OK"
