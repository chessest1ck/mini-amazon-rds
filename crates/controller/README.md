# minirds-controller

The controller decides what the cluster should look like. Agents act on Postgres.
etcd stores everything. The controller serves the cluster HTTP API and runs a
reconciler. The reconciler places instances on hosts, tells agents what to run through
commands, moves clusters through their phases, and removes deleted clusters. It does not
fail over yet.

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
`topology.phase`. Only `creating`, `available`, and `deleting` are set in this step.

## Placement

A cluster with `replicas: N` needs `N + 1` distinct live hosts. A host is live while its
`/minirds/hosts/{h}` key exists, because the agent holds that key on a lease. Statuses are
never used to decide liveness.

When the topology has no members yet, the reconciler sorts the live hosts by name and
does the following:

- Places the primary on the first host, and standbys on the next `N` hosts.
- Names instances `{cluster}-{ordinal}`, with ordinals from 0 in the order placed.
- Sets `topology.epoch` to 1, and `topology.primary` to the primary instance.

With fewer than `N + 1` live hosts, nothing is placed and the cluster stays `creating`.

## Phases

- **creating → available.** A cluster becomes `available` once every member has a status
  with all of these: `db_reachable` true, `epoch_seen` equal to the topology epoch, role
  `primary` for the primary, and role `replica` with `upstream` set to the primary for each
  standby.
- **deleting.** Set by a delete request. The cluster stays in `deleting` until removal.
- **Known gap:** the `available` check does not look at host liveness yet. A stale status
  from a host that has died could still satisfy it. This will be handled with failover.

## Commands

The reconciler writes one command per member:

```
/minirds/commands/{host}/{instance}        AgentCommand (controller, no lease)
```

Each command has the cluster, instance, the topology epoch, and an action. A standby's
`Run` looks like this on the wire:

```json
{"cluster":"orders","instance":"orders-1","epoch":1,
 "action":{"action":"run","role":"replica","upstream":"orders-0","mode":"async"}}
```

The action is nested under `action`. Its own tag is `action`. The primary's `Run` has
`"role":"primary"` and `"upstream":null`. `Stop` and `Destroy` have only the tag,
for example `{"action":"stop"}`.

When a cluster is deleting, each member on a live host gets a `Stop` command. A command
for an instance that is no longer a member is deleted.

## Deletion

A deleted cluster is removed once every member is either stopped (its status role is
`stopped`) or on a host that is not live. Removal deletes these exact keys: the spec, the
topology, every status of the cluster, and every command of the cluster.

## Inspect etcd directly

```sh
docker compose -f deploy/docker-compose.yml exec etcd1 etcdctl get --prefix /minirds/
```

Key layout (defined only in `crates/common/src/keys.rs`):

```
/minirds/clusters/{c}/spec                 ClusterSpec (written by the controller)
/minirds/clusters/{c}/topology             Topology, including phase (controller)
/minirds/clusters/{c}/status/{instance}    InstanceStatus (written by agents)
/minirds/hosts/{h}                         HostInfo (written by agents, leased)
/minirds/commands/{h}/{instance}           AgentCommand (written by the controller)
```

`status/*` and `hosts/*` keys appear only after agents write them. Right after a create,
`etcdctl get --prefix /minirds/` shows just the spec and topology, and then the commands
once placement happens.

## Design notes

- **Create is one etcd transaction.** It writes the spec and an initial topology
  (`phase: creating`, no primary, no members) only when no spec exists
  (`create_revision == 0`). Otherwise it reads both back in the same transaction. So a
  retry is safe and never overwrites anything.
- **Delete is soft at the API.** It sets `spec.deleting = true` and `topology.phase = deleting`,
  guarded by the `mod_revision` of both keys. A concurrent topology write makes the request
  fail with 409 instead of being overwritten.
- **Writes are guarded by the topology revision.** The reconciler reads the topology and
  its `mod_revision` first. It applies the plan in one transaction that compares that
  revision. If the topology changed, the transaction does nothing, and the next tick plans
  again from fresh data.
- **The plan is pure.** `plan::plan` takes the stored state and returns the next topology,
  the commands, the keys to delete, and whether anything changed. It makes no etcd calls and
  is tested on its own. `changed` compares against the stored values, so a pass that finds
  nothing to change writes nothing.
- **The reconciler is level-triggered.** It watches `/minirds/clusters/` and wakes on each
  event or every 5 s. Each wake re-reads everything, so a missed watch event is caught on
  the next tick. If the watch breaks, it is re-created.
- **`writer_port` is 0 (unassigned)** until the proxy's port is decided.
- **Keys are never hardcoded in the controller.** Use `common::keys`. Cluster IDs are
  extracted from keys with `keys::cluster_of`, not string suffix matching.
- **The controller never writes `status/*` or `hosts/*`.** Agents own those keys.

## Not in this step

Failover, restore, rebuild, workflows, the proxy's writer endpoint, and the host liveness
check for `available`.
