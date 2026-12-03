# minirds-controller (step 1)

The controller decides what the cluster should look like. Agents act on Postgres.
etcd stores everything. This step covers the HTTP API for cluster specs and a
reconciler that only observes. There is no failover and no agent commands yet.

## Run it

Prerequisites: Rust (1.98+), Docker, and `protoc`. `etcd-client` needs `protoc` to build,
so `cargo run` fails without it. See the root README for install commands.

From the repository root:

```sh
# 1. Start the 3-node etcd from deploy/docker-compose.yml (create the network once)
docker network create minirds
docker compose -f deploy/docker-compose.yml up -d etcd1 etcd2 etcd3

# 2. Run the controller
MINIRDS_ETCD=http://127.0.0.1:2379 MINIRDS_LISTEN=127.0.0.1:8080 \
  cargo run -p minirds-controller
```

Configuration (environment variables):

| Variable         | Default                 | Meaning                                              |
| ---------------- | ----------------------- | ---------------------------------------------------- |
| `MINIRDS_ETCD`   | `http://127.0.0.1:2379` | Comma-separated etcd endpoints                       |
| `MINIRDS_LISTEN` | `127.0.0.1:8080`        | Address for the HTTP API                             |
| `RUST_LOG`       | `info`                  | Log filter, e.g. `RUST_LOG=debug`                    |

## Try it with curl

```sh
B=http://127.0.0.1:8080

# Create (202). Sending the same request again returns 202 with the existing cluster.
curl -s -X POST $B/clusters -H 'content-type: application/json' \
  -d '{"name":"orders","replicas":2}'

# Same name, different replicas: 409
curl -s -X POST $B/clusters -H 'content-type: application/json' \
  -d '{"name":"orders","replicas":3}'

curl -s $B/clusters               # list (200)
curl -s $B/clusters/orders        # one cluster (200), or 404
curl -s -X DELETE $B/clusters/orders   # soft delete (202); idempotent
```

Names must match `^[a-z][a-z0-9-]{2,30}$`. `replicas` is the number of standby
replicas, not counting the primary, so `replicas: 2` means three instances in total.
It must be 0 to 4, which keeps the total at five or fewer.

Responses are flat and use the same field names as the request:

```json
{"name": "orders", "replicas": 2, "mode": "async", "restore": null,
 "deleting": false, "phase": "creating"}
```

`phase` is one of `creating | available | failing_over | deleting`. It comes from
`topology.phase`.

## Inspect etcd directly

```sh
docker compose -f deploy/docker-compose.yml exec etcd1 etcdctl get --prefix /minirds/
```

Key layout (defined only in `crates/common/src/keys.rs`):

```
/minirds/clusters/{c}/spec                 ClusterSpec (written by the controller)
/minirds/clusters/{c}/topology             Topology, including phase (controller)
/minirds/clusters/{c}/status/{instance}    InstanceStatus (written by agents)
/minirds/hosts/{h}                         HostInfo
```

## Design notes

- **Create is one etcd transaction.** It writes the spec and an initial topology
  (`phase: creating`, no primary, no members) only when no spec exists
  (`create_revision == 0`). Otherwise it reads both back in the same transaction. So a
  retry is safe and never overwrites anything.
- **Delete is soft.** It sets `spec.deleting = true` and `topology.phase = deleting`,
  guarded by the `mod_revision` of both keys, so a concurrent topology write (for example a
  failover) makes it fail with 409 instead of being overwritten. Teardown belongs to the
  reconciler, added later.
- **`writer_port` is 0 (unassigned)** until the proxy's port is decided.
- **The reconciler is level-triggered.** It watches `/minirds/clusters/` and wakes on each
  event or every 5 s. Each wake re-lists everything, so a missed watch event is caught on
  the next tick. If the watch breaks, it is re-created. Instance statuses sit under the
  clusters prefix, so one watch covers specs, topology, and statuses.
- **Keys are never hardcoded in the controller.** Use `common::keys`. Cluster IDs are
  extracted from keys with `keys::cluster_of`, not string suffix matching.

## Not in this step

Failover, restore, rebuild, workflows, agent commands, the lease check, and the proxy's
writer endpoint. Each reconcile pass only logs `desired vs actual`.
