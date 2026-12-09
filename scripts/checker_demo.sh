#!/usr/bin/env bash
# Manual demo of the write checker (crates/checker) with a real PostgreSQL.
#
# Starts one throwaway Postgres container, runs `minirds-check write` and
# `minirds-check verify` against it, restarts the database in the middle of a
# run, and deletes acknowledged rows on purpose to show that loss is caught.
# On exit it removes the container, its volume and the temp acks files.
#
# Needs the Postgres image: docker build -t minirds/postgres:17 deploy/postgres
set -euo pipefail
cd "$(dirname "$0")/.."

PG=checker-demo
DIR=
CHECK=target/debug/minirds-check

fail() { echo "CHECKER DEMO FAIL: $*" >&2; exit 1; }
ok() { echo "ok: $*"; }

cleanup() {
  docker rm -fv "$PG" >/dev/null 2>&1 || true
  docker volume rm -f "$PG-data" >/dev/null 2>&1 || true
  [ -n "$DIR" ] && rm -rf "$DIR"
  return 0
}
trap cleanup EXIT
cleanup
DIR=$(mktemp -d)

field() { # field <name> <json>: a number from the verify report
  echo "$2" | sed -nE "s/.*\"$1\": ([0-9.]+).*/\1/p"
}
lost() { # the "lost" list from the verify report, on one line
  echo "$1" | tr -d ' \n' | sed -nE 's/.*"lost":\[([^]]*)\].*/[\1]/p'
}
# Runs verify; sets REPORT (stdout) and CODE (exit status).
run_verify() {
  set +e
  REPORT=$("$CHECK" verify --dsn "$DSN" --acks "$1" 2>/dev/null)
  CODE=$?
  set -e
}

echo "== setup"
cargo build -q -p minirds-check
# A fixed free port: a random published port (-p ::5432) would change on restart.
PORT=$(python3 -c 'import socket; s=socket.socket(); s.bind(("127.0.0.1", 0)); print(s.getsockname()[1])')
docker run -d --name "$PG" -p "127.0.0.1:$PORT:5432" -v "$PG-data:/var/lib/postgresql/data" \
  -e POSTGRES_PASSWORD=postgres -e MINIRDS_ROLE=primary -e MINIRDS_INSTANCE="$PG" minirds/postgres:17 >/dev/null
DSN="host=127.0.0.1 port=$PORT user=postgres password=postgres dbname=postgres connect_timeout=2"
for _ in $(seq 1 60); do
  docker exec -u postgres "$PG" psql -h 127.0.0.1 -Atqc "select 1" >/dev/null 2>&1 && break
  sleep 1
done
ok "Postgres is running on 127.0.0.1:$PORT"

echo "== 1. clean run: nothing lost"
"$CHECK" write --dsn "$DSN" --duration 5s --out "$DIR/clean.acks" 2>&1 | tail -1
run_verify "$DIR/clean.acks"
[ "$CODE" = 0 ] || fail "verify exited $CODE on a clean run"
[ "$(lost "$REPORT")" = "[]" ] || fail "clean run reported lost rows: $(lost "$REPORT")"
ok "verify exit 0, acked $(field acked "$REPORT"), lost [], p50 $(field p50_ms "$REPORT") ms"

echo "== 2. database restarted during a run: nothing lost, the gap is measured"
"$CHECK" write --dsn "$DSN" --duration 15s --out "$DIR/restart.acks" 2>"$DIR/restart.log" &
W=$!
sleep 4
docker restart -t 2 "$PG" >/dev/null
wait "$W" || fail "write failed: $(tail -3 "$DIR/restart.log")"
tail -1 "$DIR/restart.log"
run_verify "$DIR/restart.acks"
[ "$CODE" = 0 ] || fail "verify exited $CODE after a restart"
[ "$(lost "$REPORT")" = "[]" ] || fail "restart lost rows: $(lost "$REPORT")"
GAP=$(field max_unavailable_ms "$REPORT")
[ "$GAP" -ge 1000 ] || fail "the restart should show as a gap of at least 1 s, got $GAP ms"
ok "verify exit 0, lost [], longest gap without an acked write: $GAP ms"

echo "== 3. acknowledged rows deleted on purpose: caught as lost"
docker exec -u postgres "$PG" psql -h 127.0.0.1 -Atqc "delete from checks where id in (5, 6, 7)" >/dev/null
run_verify "$DIR/clean.acks"   # ids 5-7 were acked in run 1
[ "$CODE" = 2 ] || fail "verify should exit 2 when acked rows are missing, got $CODE"
[ "$(lost "$REPORT")" = "[5,6,7]" ] || fail "expected lost [5,6,7], got $(lost "$REPORT")"
ok "verify exit 2, lost [5,6,7]"

echo "== 4. a usage mistake exits 1, not 2"
set +e
"$CHECK" verify --dsn "$DSN" >/dev/null 2>&1
CODE=$?
set -e
[ "$CODE" = 1 ] || fail "a missing --acks should exit 1, got $CODE"
ok "missing --acks exits 1, so scripts can't mistake it for data loss"

echo "CHECKER DEMO OK"
