#!/usr/bin/env bash
# Manual demo of the writer proxy (crates/proxy) with real PostgreSQL.
#
# Builds the proxy from this checkout, starts it next to two Postgres
# containers on the minirds network, and plays the controller's part by
# writing a topology and status keys to etcd by hand. No controller or agent
# is involved. On exit it removes its containers, volumes and etcd keys.
#
# Needs etcd1-3 running: docker compose -f deploy/docker-compose.yml up -d etcd1 etcd2 etcd3
# and the Postgres image: docker build -t minirds/postgres:17 deploy/postgres
set -euo pipefail
cd "$(dirname "$0")/.."

C=pxdemo                     # cluster id
P0=$C-0 P1=$C-1              # instances; the proxy dials <instance>:5432
PROXY=$C-proxy
PORT=6590                    # writer port, reached inside the minirds network only
IMAGE=minirds/proxy-demo:local
NET=minirds

fail() { echo "PROXY DEMO FAIL: $*" >&2; exit 1; }
ok() { echo "ok: $*"; }
ctl() { docker exec etcd1 etcdctl "$@"; }

cleanup() {
  docker rm -fv "$PROXY" "$P0" "$P1" >/dev/null 2>&1 || true
  docker volume rm -f "$P0-data" "$P1-data" >/dev/null 2>&1 || true
  ctl del --prefix "/minirds/clusters/$C/" >/dev/null 2>&1 || true
}
trap cleanup EXIT
cleanup
docker network inspect "$NET" >/dev/null 2>&1 || docker network create "$NET" >/dev/null

# Run SQL on a Postgres container directly (not through the proxy).
direct() { docker exec -u postgres -e PGPASSWORD=postgres "$1" psql -h 127.0.0.1 -U postgres -Atqc "$2"; }
# Run SQL through the proxy. psql runs inside $P0 because only containers on the network can reach the proxy.
via_proxy() { docker exec -e PGPASSWORD=postgres "$P0" psql -h "$PROXY" -p "$PORT" -U postgres -Atqc "$1" 2>&1; }

topology() { # topology <epoch> <primary>
  ctl put "/minirds/clusters/$C/topology" "{\"phase\":\"available\",\"epoch\":$1,\"primary\":\"$2\",\"members\":[{\"instance\":\"$P0\",\"host\":\"h0\"},{\"instance\":\"$P1\",\"host\":\"h1\"}],\"sync_names\":[],\"writer_port\":$PORT,\"next_ordinal\":2}" >/dev/null
}
status() { # status <instance> <role> <epoch_seen>
  ctl put "/minirds/clusters/$C/status/$1" "{\"instance\":\"$1\",\"host\":\"h\",\"role\":\"$2\",\"db_reachable\":true,\"receive_lsn\":0,\"replay_lsn\":0,\"timeline\":1,\"epoch_seen\":$3,\"upstream\":null,\"reported_at\":\"$(date -u +%Y-%m-%dT%H:%M:%SZ)\"}" >/dev/null
}
# Retry for up to 10 s: the proxy re-reads etcd on every change and every second.
expect() { # expect <description> <want> <sql>
  local got i
  for i in $(seq 1 20); do
    got=$(via_proxy "$3" || true)
    [ "$got" = "$2" ] && { ok "$1"; return 0; }
    sleep 0.5
  done
  fail "$1: wanted '$2', got '$got'"
}
expect_refused() { # expect_refused <description>
  local i
  for i in $(seq 1 20); do
    if ! via_proxy "select 1" >/dev/null; then ok "$1"; return 0; fi
    sleep 0.5
  done
  fail "$1: the proxy still let a connection through"
}

echo "== setup"
docker build -q -f deploy/Dockerfile.rust -t "$IMAGE" . >/dev/null
for i in "$P0" "$P1"; do
  docker run -d --name "$i" --network "$NET" -v "$i-data:/var/lib/postgresql/data" \
    -e POSTGRES_PASSWORD=postgres -e MINIRDS_ROLE=primary -e MINIRDS_INSTANCE="$i" "minirds/postgres:17" >/dev/null
done
for i in "$P0" "$P1"; do
  for _ in $(seq 1 60); do direct "$i" "select 1" >/dev/null 2>&1 && break; sleep 1; done
  direct "$i" "create table who(name text); insert into who values ('$i')" >/dev/null || fail "$i did not start"
done
docker run -d --name "$PROXY" --network "$NET" \
  -e MINIRDS_ETCD=http://etcd1:2379,http://etcd2:2379,http://etcd3:2379 "$IMAGE" minirds-proxy >/dev/null
ok "two Postgres containers ($P0, $P1) and the proxy are running"

echo "== 1. primary confirmed: connections go to it"
topology 1 "$P0"
status "$P0" primary 1
expect "a client on port $PORT reaches $P0" "$P0" "select name from who"

echo "== 2. primary has not seen the current epoch: refused"
topology 2 "$P0"
expect_refused "refused while $P0 reports epoch 1 but the topology says epoch 2"
status "$P0" primary 2
expect "allowed again once $P0 reports epoch 2" "$P0" "select name from who"

echo "== 3. failover: new connections move, an open one is cut"
docker exec -e PGPASSWORD=postgres "$P0" psql -h "$PROXY" -p "$PORT" -U postgres -Atqc "select pg_sleep(30)" >/dev/null 2>&1 &
LONG=$!
sleep 1
topology 3 "$P1"
status "$P1" primary 3
expect "new connections now reach $P1" "$P1" "select name from who"
for _ in $(seq 1 10); do kill -0 "$LONG" 2>/dev/null || break; sleep 0.5; done
if kill -0 "$LONG" 2>/dev/null; then fail "the open connection to $P0 was not cut"; fi
wait "$LONG" && fail "the open connection to $P0 finished normally instead of being cut"
ok "the connection that was open to $P0 was closed by the proxy"

echo "== 4. a status hiccup refuses new connections but keeps open ones"
docker exec -e PGPASSWORD=postgres "$P0" psql -h "$PROXY" -p "$PORT" -U postgres -Atqc "select pg_sleep(5); select name from who" > /dev/null 2>&1 &
LONG=$!
sleep 1
status "$P1" unknown 3   # the agent briefly cannot tell the role; epoch and primary unchanged
expect_refused "new connections are refused while $P1's status says 'unknown'"
status "$P1" primary 3
wait "$LONG" || fail "the status hiccup cut an open connection"
ok "the connection that was already open survived the hiccup"
expect "new connections are allowed again once $P1 reports 'primary'" "$P1" "select name from who"

echo "== 5. cluster deleted: the port closes"
ctl del --prefix "/minirds/clusters/$C/" >/dev/null
expect_refused "nothing listens on $PORT after the cluster's keys are gone"

echo "PROXY DEMO OK"
