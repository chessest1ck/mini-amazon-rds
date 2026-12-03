#!/usr/bin/env bash
# Smoke test for scripts/faults/*.sh (no controller or agent needed).
# Fake cluster: a fake topology in etcd, one real minirds/postgres:17 primary,
# `sleep` containers as the other instance and as the "host agents".
set -euo pipefail

IMAGE="${IMAGE:-minirds/postgres:17}"
NET=minirds
HERE="$(cd "$(dirname "$0")" && pwd)"
F="$HERE/faults"
C="smokefault${RANDOM}${RANDOM}"
B="${C}b"      # primary not in members (abort case)
NOPRIM="${C}n" # primary null (abort case)
P0="$C-0" P1="$C-1" H1="$C-h1" H2="$C-h2"
CONTAINERS=("$P0" "$P1" "$H1" "$H2")

fail() { echo "FAULTS SMOKE FAIL: $*" >&2; exit 1; }
ctl() { docker exec etcd1 etcdctl --command-timeout=5s "$@"; }

cleanup() {
  local c
  for c in "${CONTAINERS[@]}"; do
    docker rm -fv "$c" >/dev/null 2>&1 || true
  done
  docker volume rm -f "${P0}-data" >/dev/null 2>&1 || true
  ctl del --prefix "/minirds/clusters/$C/" >/dev/null 2>&1 || true
  ctl del --prefix "/minirds/clusters/$B/" >/dev/null 2>&1 || true
  ctl del --prefix "/minirds/clusters/$NOPRIM/" >/dev/null 2>&1 || true
}
trap cleanup EXIT

docker network inspect "$NET" >/dev/null 2>&1 || docker network create "$NET" >/dev/null

put_topology() { # put_topology <cluster> <primary-or-null> [members-json]
  local cl=$1 primary=$2 members=${3:-}
  [ -n "$members" ] || members="[{\"instance\":\"$P0\",\"host\":\"$H1\"},{\"instance\":\"$P1\",\"host\":\"$H2\"}]"
  local json
  json=$(jq -cn --arg p "$primary" --argjson m "$members" \
    '{phase:"available",epoch:1,primary:(if $p=="null" then null else $p end),members:$m,sync_names:[],writer_port:6599,next_ordinal:2}')
  ctl put "/minirds/clusters/$cl/topology" "$json" >/dev/null
}

# --- fixture -------------------------------------------------------------
for h in "$H1" "$H2" "$P1"; do
  docker run -d --name "$h" --network "$NET" --entrypoint sleep "$IMAGE" infinity >/dev/null
done
docker run -d --name "$P0" --network "$NET" -v "${P0}-data:/var/lib/postgresql/data" \
  -e POSTGRES_PASSWORD=postgres -e MINIRDS_ROLE=primary -e MINIRDS_INSTANCE="$P0" "$IMAGE" >/dev/null
put_topology "$C" "$P0"
# The official entrypoint runs a temporary socket-only server first: ask over TCP.
for i in $(seq 1 90); do
  docker exec -u postgres -e PGPASSWORD=postgres "$P0" psql -h 127.0.0.1 -U postgres -Atqc 'select 1' >/dev/null 2>&1 && break
  [ "$(docker inspect -f '{{.State.Running}}' "$P0")" = true ] || { docker logs "$P0" >&2; fail "$P0 exited"; }
  [ "$i" -lt 90 ] || fail "$P0 never accepted connections"
  sleep 1
done

# --- helpers -------------------------------------------------------------
LINE_RE='^[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}\.[0-9]{3}Z'
attached() { docker inspect -f '{{range $k, $v := .NetworkSettings.Networks}}{{$k}} {{end}}' "$1" | tr ' ' '\n' | grep -qx "$NET"; }
paused() { [ "$(docker inspect -f '{{.State.Paused}}' "$1")" = true ]; }
running() { [ "$(docker inspect -f '{{.State.Running}}' "$1")" = true ]; }
wait_for() { # wait_for <seconds> <cmd...>
  local n=$1 i; shift
  for i in $(seq 1 $((n * 10))); do "$@" && return 0; sleep 0.1; done
  return 1
}
expect_line() { # expect_line <output> <fault> <cluster> <instance> <host>
  [[ "$1" =~ $LINE_RE\ $2\ $3\ $4\ $5$ ]] || fail "bad record line for $2: '$1'"
}
snapshot() { # container state + both topologies
  local c
  for c in "${CONTAINERS[@]}"; do
    docker inspect -f '{{.Name}} run={{.State.Running}} paused={{.State.Paused}} nets={{range $k, $v := .NetworkSettings.Networks}}{{$k}},{{end}}' "$c"
  done
  ctl get --prefix "/minirds/clusters/" --print-value-only
}
expect_abort() { # expect_abort <script> <args...>: exit 1, no stdout, nothing changed
  local before after out rc=0
  before=$(snapshot)
  out=$("$F/$1" "${@:2}" 2>/dev/null) || rc=$?
  [ "$rc" -eq 1 ] || fail "$* should exit 1, got $rc"
  [ -z "$out" ] || fail "$* printed to stdout on abort: $out"
  after=$(snapshot)
  [ "$before" = "$after" ] || fail "$* changed state on abort"
}

# --- pause ---------------------------------------------------------------
echo "== pause"
"$F/pause_primary.sh" "$C" 3 >"$HERE/.pause.$$" 2>/dev/null &
PID=$!
wait_for 5 paused "$P0" || fail "pause_primary did not pause $P0"
wait "$PID" || fail "pause_primary failed"
out=$(cat "$HERE/.pause.$$"); rm -f "$HERE/.pause.$$"
expect_line "$out" pause "$C" "$P0" "$H1"
paused "$P0" && fail "$P0 still paused after the pause time"

echo "== pause is undone when the script is terminated"
"$F/pause_primary.sh" "$C" 60 >/dev/null 2>&1 &
PID=$!
wait_for 5 paused "$P0" || fail "pause_primary did not pause $P0"
kill -TERM "$PID"
wait "$PID" || true
wait_for 5 running "$P0" && ! paused "$P0" || fail "TERM left $P0 paused"

echo "== heal unpauses"
docker pause "$P0" >/dev/null
out=$("$F/heal.sh" "$C" 2>/dev/null)
expect_line "$out" heal "$C" - -
paused "$P0" && fail "heal did not unpause $P0"

# --- partition -----------------------------------------------------------
echo "== partition"
out=$("$F/partition_primary.sh" "$C" 2>/dev/null)
expect_line "$out" partition "$C" "$P0" "$H1"
attached "$P0" && fail "$P0 still on $NET"
attached "$H1" && fail "$H1 still on $NET"
attached "$P1" || fail "$P1 must not be touched"
attached "$H2" || fail "$H2 must not be touched"

echo "== heal after the topology primary moved to the other member"
put_topology "$C" "$P1"
out=$("$F/heal.sh" "$C" 2>/dev/null)
expect_line "$out" heal "$C" - -
attached "$P0" || fail "heal did not reconnect old primary $P0"
attached "$H1" || fail "heal did not reconnect $H1"

echo "== second heal is a no-op"
before=$(snapshot)
err=$("$F/heal.sh" "$C" 2>&1 >/dev/null)
echo "$err" | grep -Eq 'unpaused|reconnected|FAILED' && fail "second heal acted: $err"
[ "$before" = "$(snapshot)" ] || fail "second heal changed state"

echo "== partition rolls back when the second disconnect fails"
put_topology "$C" "$P0"
docker network disconnect "$NET" "$P0" >/dev/null # instance already detached: its disconnect will fail
rc=0
"$F/partition_primary.sh" "$C" >/dev/null 2>&1 || rc=$?
[ "$rc" -eq 1 ] || fail "partition with failing second disconnect should exit 1, got $rc"
attached "$H1" || fail "$H1 was not reconnected after the failed partition"
"$F/heal.sh" "$C" >/dev/null 2>&1
attached "$P0" || fail "heal did not reconnect $P0"

# --- aborts (before the kill, while everything is healthy) ----------------
echo "== aborts change nothing"
put_topology "$B" "$P0" "[{\"instance\":\"other-0\",\"host\":\"$H1\"}]"
put_topology "$NOPRIM" null
for s in kill_primary pause_primary partition_primary heal; do
  expect_abort "$s.sh"
  expect_abort "$s.sh" "$C" extra extra extra
  expect_abort "$s.sh" Bad_Id
  expect_abort "$s.sh" nosuchcluster"$RANDOM"
done
for s in kill_primary pause_primary partition_primary; do
  expect_abort "$s.sh" "$NOPRIM"
  expect_abort "$s.sh" "$B"
done
expect_abort pause_primary.sh "$C" zero
expect_abort pause_primary.sh "$C" 0

# --- kill ----------------------------------------------------------------
echo "== kill"
out=$("$F/kill_primary.sh" "$C" 2>/dev/null)
expect_line "$out" kill "$C" "$P0" "$H1"
running "$P0" && fail "$P0 still running after kill"
echo "== heal never starts a killed instance"
"$F/heal.sh" "$C" >/dev/null 2>&1
running "$P0" && fail "heal started $P0"

echo "== aborts on a stopped target"
for s in kill_primary pause_primary partition_primary; do
  expect_abort "$s.sh" "$C"
done

echo "FAULTS SMOKE OK"
