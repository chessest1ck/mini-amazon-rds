#!/usr/bin/env bash
# Experiment runner: inject one fault into a fresh 2-replica cluster while a write
# loop runs through the proxy, and append one CSV row per run to
# results/<fault>_<mode>.csv.
#
# Usage: scripts/experiments/run.sh <kill|pause|partition> <async|sync> <runs N>
# Needs the whole stack (docker compose -f deploy/docker-compose.yml up -d --build) and jq.
# API=http://localhost:<port> if the controller API is not on localhost:8080.
# RESULTS_PREFIX=<p> writes results/<p><fault>_<mode>.csv instead.
#
# Timeline of one run (t=0 is the start of the write loop):
#   t=20 s fault, t=40 s heal.sh, write loop ends at t=60 s.
set -euo pipefail
cd "$(dirname "$0")/../.."

API=${API:-http://localhost:8080}
F=scripts/faults
CHECK=target/debug/minirds-check
RESULTS_PREFIX=${RESULTS_PREFIX:-}
DIR=
C=
POLLER=
WRITER=
PAUSER=

fail() { echo "EXPERIMENT FAIL: $*" >&2; exit 1; }
now_ms() { perl -MTime::HiRes=time -e 'printf "%d\n", time()*1000'; }
iso_ms() { # RFC3339 UTC with milliseconds -> epoch ms
  perl -MTime::Local=timegm -e '
    $_ = shift; /^(\d+)-(\d+)-(\d+)T(\d+):(\d+):(\d+)\.(\d+)Z$/ or die "bad time $_\n";
    printf "%d\n", timegm($6,$5,$4,$3,$2-1,$1)*1000 + $7' "$1"
}
topo_of() {
  local n out
  for n in etcd1 etcd2 etcd3; do
    if out=$(docker exec "$n" etcdctl --command-timeout=3s get "/minirds/clusters/$1/topology" --print-value-only 2>/dev/null); then
      echo "$out"; return 0
    fi
  done
  return 1
}
available() { curl -s "$API/clusters/$C" | jq -e '.phase == "available"' >/dev/null 2>&1; }
registered() { docker exec etcd1 etcdctl get "/minirds/hosts/$1" --keys-only 2>/dev/null | grep -q .; }
containers_gone() { [ -z "$(docker ps -aq --filter "label=minirds.cluster=$C")" ]; }
wait_for() { local n=$1; shift; for _ in $(seq "$n"); do "$@" && return 0; sleep 1; done; return 1; }

# restart_missing_agents: restart every host agent not registered in etcd; sets RESTARTED=1 if any.
restart_missing_agents() {
  local h
  for h in host1 host2 host3; do
    if ! registered "$h"; then
      echo "note: $h is not registered in etcd, restarting it" >&2
      docker restart "$h" >/dev/null 2>&1 || true
      RESTARTED=1
      wait_for 30 registered "$h" || true
    fi
  done
}

cleanup() {
  local rc=$?
  set +e
  [ -n "$POLLER" ] && kill "$POLLER" 2>/dev/null
  [ -n "$WRITER" ] && kill "$WRITER" 2>/dev/null
  [ -n "$PAUSER" ] && kill "$PAUSER" 2>/dev/null
  if [ -n "$C" ]; then
    "$F/heal.sh" "$C" >/dev/null 2>&1
    RESTARTED=0; restart_missing_agents 2>/dev/null
    curl -s -X DELETE "$API/clusters/$C" >/dev/null 2>&1
  fi
  [ -n "$DIR" ] && rm -rf "$DIR"
  exit "$rc"
}
trap cleanup EXIT

[ $# -eq 3 ] || { echo "usage: $0 <kill|pause|partition> <async|sync> <runs N>" >&2; exit 1; }
FAULT=$1; MODE=$2; RUNS=$3
case $FAULT in kill|pause|partition) ;; *) fail "unknown fault '$FAULT'";; esac
case $MODE in async|sync) ;; *) fail "unknown mode '$MODE'";; esac
[[ "$RUNS" =~ ^[1-9][0-9]*$ ]] || fail "runs must be a positive integer"

command -v jq >/dev/null || fail "jq is required"
curl -sf "$API/clusters" | jq -e 'type == "array"' >/dev/null 2>&1 \
  || fail "no minirds controller API at $API (start the stack first)"
cargo build -q -p minirds-check || fail "cargo build -p minirds-check failed"
mkdir -p results
OUT="results/${RESULTS_PREFIX}${FAULT}_${MODE}.csv"
HEADER="run,cluster,failover_ms,max_unavailable_ms,lost,unknown_present,p50_ms,p99_ms,split_brain,writable,agent_restarted"
[ -f "$OUT" ] || echo "$HEADER" > "$OUT"
DIR=$(mktemp -d)

for _ in $(seq "$RUNS"); do
  last=$(tail -n +2 "$OUT" | tail -1 | cut -d, -f1)
  i=$(( ${last:-0} + 1 ))
  C="x${FAULT:0:1}${MODE:0:1}-${i}-$(printf '%05d' $(( $(date +%s) % 100000 )))"
  [[ "$C" =~ ^[a-z][a-z0-9-]{2,30}$ ]] || fail "bad cluster name $C"
  RESTARTED=0
  rm -f "$DIR"/*

  # 1. create
  code=$(curl -s -o "$DIR/create.json" -w '%{http_code}' -X POST "$API/clusters" \
    -H 'content-type: application/json' -d "{\"name\":\"$C\",\"replicas\":2,\"mode\":\"$MODE\"}")
  [ "$code" = 202 ] || fail "creating $C was refused (HTTP $code): $(cat "$DIR/create.json")"
  wait_for 120 available || fail "$C did not become available within 2 min: $(curl -s "$API/clusters/$C")"
  PORT=$(curl -s "$API/clusters/$C" | jq -r .writer_port)
  DSN="host=127.0.0.1 port=$PORT user=postgres password=postgres dbname=postgres connect_timeout=2"
  e0=$(topo_of "$C" | jq -r .epoch)

  # 2. writer
  T0=$(now_ms)
  "$CHECK" write --dsn "$DSN" --duration 60s --out "$DIR/acks.jsonl" 2>"$DIR/writer.log" &
  WRITER=$!

  # 3. failover poller (first time epoch > e0 with a primary and phase available)
  (
    while :; do
      t=$(topo_of "$C" 2>/dev/null) || t=
      if [ -n "$t" ] && jq -e --argjson e "$e0" '.epoch > $e and .primary != null and .phase == "available"' <<<"$t" >/dev/null 2>&1; then
        now_ms > "$DIR/failover_ts"
        exit 0
      fi
      sleep 0.2
    done
  ) &
  POLLER=$!

  # 4. fault at t=20 s
  sleep $(( 20 - ($(now_ms) - T0) / 1000 ))
  case $FAULT in
    kill)      "$F/kill_primary.sh" "$C" > "$DIR/fault.out" 2>"$DIR/fault.err" || fail "kill_primary.sh failed: $(cat "$DIR/fault.err")" ;;
    partition) "$F/partition_primary.sh" "$C" > "$DIR/fault.out" 2>"$DIR/fault.err" || fail "partition_primary.sh failed: $(cat "$DIR/fault.err")" ;;
    pause)     "$F/pause_primary.sh" "$C" 10 > "$DIR/fault.out" 2>"$DIR/fault.err" &
               PAUSER=$!
               wait_for 20 test -s "$DIR/fault.out" || fail "pause_primary.sh printed no record: $(cat "$DIR/fault.err")" ;;
  esac
  rec=$(head -1 "$DIR/fault.out")
  fault_ms=$(iso_ms "${rec%% *}") || fail "cannot parse fault record '$rec'"

  # 5. heal at t=40 s, stuck-agent check
  sleep $(( 40 - ($(now_ms) - T0) / 1000 ))
  "$F/heal.sh" "$C" >/dev/null 2>"$DIR/heal.err" || fail "heal.sh failed: $(cat "$DIR/heal.err")"
  restart_missing_agents
  [ -z "$PAUSER" ] || { wait "$PAUSER" 2>/dev/null || true; PAUSER=; }

  # 6. wait for writer, availability, fencing
  wait "$WRITER" || fail "writer failed: $(tail -2 "$DIR/writer.log")"
  WRITER=
  wait_for 60 available || fail "$C not available 60 s after the writer finished"
  sleep 5

  # 7. verify
  set +e; report=$("$CHECK" verify --dsn "$DSN" --acks "$DIR/acks.jsonl" 2>"$DIR/verify.err"); vcode=$?; set -e
  case $vcode in 0|2) ;; *) fail "verify exited $vcode: $(tail -2 "$DIR/verify.err")";; esac
  lost=$(jq '.lost | length' <<<"$report")
  unknown=$(jq .unknown_present <<<"$report")
  gap=$(jq .max_unavailable_ms <<<"$report")
  p50=$(jq .p50_ms <<<"$report")
  p99=$(jq .p99_ms <<<"$report")

  # 8. split brain: running members that are writable primaries
  writable=0
  for inst in $(topo_of "$C" | jq -r '.members[]?.instance'); do
    is_up=$(docker inspect -f '{{.State.Running}}' "$inst" 2>/dev/null || true)
    [ "$is_up" = true ] || continue
    row=$(docker exec "$inst" psql -U postgres -Atc "select pg_is_in_recovery(), current_setting('default_transaction_read_only')" 2>/dev/null || true)
    [ "$row" = "f|off" ] && writable=$((writable + 1))
  done
  split=0; [ "$writable" -gt 1 ] && split=1

  # 9. CSV row
  fo=
  if [ -s "$DIR/failover_ts" ]; then fo=$(( $(cat "$DIR/failover_ts") - fault_ms )); fi
  kill "$POLLER" 2>/dev/null || true; wait "$POLLER" 2>/dev/null || true; POLLER=
  # restart_missing_agents before the delete (step 10)
  restart_missing_agents
  echo "$i,$C,$fo,$gap,$lost,$unknown,$p50,$p99,$split,$writable,$RESTARTED" >> "$OUT"
  echo "run $i: cluster $C, failover_ms ${fo:-none}, max_unavailable_ms $gap, lost $lost, unknown_present $unknown, p50 ${p50} ms, p99 ${p99} ms, split_brain $split (writable $writable), agent_restarted $RESTARTED"

  # 10. delete and wait for the containers to go
  curl -s -X DELETE "$API/clusters/$C" >/dev/null || fail "DELETE $C failed"
  containers_gone_wait() { wait_for 120 containers_gone; }
  containers_gone_wait || fail "containers of $C still exist 2 min after DELETE"
  C=
done
