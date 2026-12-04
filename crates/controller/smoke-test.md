# Controller smoke test

## 1. Start etcd

```bash
docker network create minirds      # once; an "already exists" error is fine
docker compose -f deploy/docker-compose.yml up -d etcd1 etcd2 etcd3
docker compose -f deploy/docker-compose.yml stop controller1   # if running, so only your controller reconciles
```

## 2. Terminal A: run the controller

```bash
MINIRDS_ETCD=http://127.0.0.1:2379 MINIRDS_LISTEN=127.0.0.1:18080 cargo run -p minirds-controller
```

## 3. Terminal B: set up helpers and start clean

> **Warning:** the last command deletes all Mini-RDS data in this etcd.

```bash
etcdctl() { docker compose -f deploy/docker-compose.yml exec -T etcd1 etcdctl "$@"; }
B=http://127.0.0.1:18080
etcdctl del --prefix /minirds/
```

## 4. Register three fake hosts and create a cluster

```bash
for h in h1 h2 h3; do
  etcdctl put /minirds/hosts/$h "{\"host\":\"$h\",\"agent_url\":\"http://$h:7000\"}"
done
curl -s -X POST $B/clusters -H 'content-type: application/json' -d '{"name":"orders","replicas":2}'
sleep 7
etcdctl get --prefix /minirds/
```

**Expect:**
- `epoch: 1`
- `orders-0` on `h1` as primary
- `orders-1` and `orders-2` on `h2` and `h3`
- three `run` commands
- `writer_port: 6500` in the topology, and `/minirds/clusters/orders/primary` set to `orders-0`
- the phase is still `creating`

## 5. Fake healthy statuses

```bash
put_status() {  # instance host role reachable upstream(JSON)
  etcdctl put /minirds/clusters/orders/status/$1 "{\"instance\":\"$1\",\"host\":\"$2\",\"role\":\"$3\",\"db_reachable\":$4,\"receive_lsn\":100,\"replay_lsn\":100,\"timeline\":1,\"epoch_seen\":1,\"upstream\":$5,\"reported_at\":\"2026-12-04T00:00:00Z\"}"
}
put_status orders-0 h1 primary true null
put_status orders-1 h2 replica true '"orders-0"'
put_status orders-2 h3 replica true '"orders-0"'
sleep 7
curl -s $B/clusters/orders
```

**Expect:** `"phase":"available"`. In terminal A, no new `applied plan` lines should appear after that.

## 6. Delete the cluster

```bash
curl -s -X DELETE $B/clusters/orders
sleep 7
etcdctl get --prefix /minirds/commands/
```

**Expect:** `"phase":"deleting"` in the response and three `stop` commands.

## 7. Mark the members stopped

```bash
put_status orders-0 h1 stopped false null
put_status orders-1 h2 stopped false null
put_status orders-2 h3 stopped false null
sleep 7
etcdctl get --prefix /minirds/ --keys-only
```

**Expect:** only the three `/minirds/hosts/` keys.

## 8. Clean up

Press `Ctrl+C` in terminal A, then:

```bash
etcdctl del --prefix /minirds/
docker compose -f deploy/docker-compose.yml start controller1   # only if you stopped it
```