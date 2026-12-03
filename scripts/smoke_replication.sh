#!/usr/bin/env bash
# Manual replication smoke test for minirds/postgres:17 (no controller needed).
set -euo pipefail

LABEL="SMOKE"
. "$(dirname "$0")/smoke_lib.sh"
ALL=(smoke-1 smoke-2 smoke-3 smoke-4)

cleanup() { rm_pg "${ALL[@]}"; }
trap cleanup EXIT
cleanup
ensure_network

echo "== primary smoke-1"
run_pg smoke-1 primary
wait_ready smoke-1
q smoke-1 "create table smoke(id int primary key, v text)" >/dev/null
q smoke-1 "insert into smoke values (1,'one')" >/dev/null

echo "== replicas smoke-2, smoke-3"
run_pg smoke-2 replica -e MINIRDS_UPSTREAM=smoke-1
wait_ready smoke-2
run_pg smoke-3 replica -e MINIRDS_UPSTREAM=smoke-1
wait_ready smoke-3
wait_eq smoke-2 "select v from smoke where id=1" one "row on smoke-2"
wait_eq smoke-3 "select v from smoke where id=1" one "row on smoke-3"
for r in smoke-2 smoke-3; do
  got=$(q "$r" 'show synchronous_standby_names') || fail "cannot query $r"
  [ -z "$got" ] || fail "$r inherited sync names: $got"
done

echo "== quorum sync"
q smoke-1 "alter system set synchronous_standby_names='ANY 1 (\"smoke-2\",\"smoke-3\")'" >/dev/null
q smoke-1 "select pg_reload_conf()" >/dev/null
wait_eq smoke-1 "select count(*) from pg_stat_replication where sync_state='quorum'" 2 "quorum standbys"
q smoke-1 "insert into smoke values (2,'two')" >/dev/null
wait_eq smoke-3 "select v from smoke where id=2" two "sync insert on smoke-3"

echo "== failover smoke-1 -> smoke-2"
docker stop smoke-1 >/dev/null
q smoke-2 "select pg_promote()" >/dev/null
wait_eq smoke-2 "select pg_is_in_recovery()" f "smoke-2 promoted"
q smoke-2 "select pg_create_physical_replication_slot('slot_smoke_3')" >/dev/null
q smoke-3 "alter system set primary_conninfo='host=smoke-2 port=5432 user=postgres password=postgres application_name=smoke-3'" >/dev/null
q smoke-3 "select pg_reload_conf()" >/dev/null
q smoke-2 "insert into smoke values (3,'three')" >/dev/null
wait_eq smoke-3 "select v from smoke where id=3" three "post-failover insert on smoke-3"

echo "== sync names rendering"
docker rm -fv smoke-1 smoke-2 smoke-3 >/dev/null
run_pg smoke-4 primary -e MINIRDS_SYNC_NAMES=smoke-2,smoke-3
wait_ready smoke-4
got=$(q smoke-4 "show synchronous_standby_names")
[ "$got" = 'ANY 1 ("smoke-2","smoke-3")' ] || fail "sync names rendered as: $got"

echo "SMOKE OK"
