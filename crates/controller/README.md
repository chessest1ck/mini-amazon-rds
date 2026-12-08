# minirds-controller

The controller decides what the cluster should look like. Agents act on Postgres.
etcd stores everything. The controller serves the cluster HTTP API and runs a
reconciler. The reconciler places instances on hosts, tells agents what to run through
commands, moves clusters through their phases, and removes deleted clusters. It also fails over
when a primary has failed, but the agent cannot yet carry out the promotion.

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
| `MINIRDS_PORT_RANGE` | `6500-6599`         | Writer ports handed out to clusters, both ends included |
| `MINIRDS_CONTROLLER_ID` | hostname         | This controller's name in the leader election and the logs |
| `MINIRDS_FAILOVER_WARN_AFTER` | `60`       | Seconds in `failing_over` before the controller warns (see Failover) |
| `RUST_LOG`       | `info`                  | Log filter, e.g. `RUST_LOG=debug`                    |

## Try it with curl

```sh
B=http://127.0.0.1:8080

# Create (202). Sending the same request again returns 202 with the existing cluster.
curl -s -X POST $B/clusters -H 'content-type: application/json' \
  -d '{"name":"orders","replicas":2}'

# A synchronous cluster. "mode" is "async" (the default) or "sync".
curl -s -X POST $B/clusters -H 'content-type: application/json' \
  -d '{"name":"payments","replicas":2,"mode":"sync"}'

# Same name, different replicas or mode: 409
curl -s -X POST $B/clusters -H 'content-type: application/json' \
  -d '{"name":"orders","replicas":3}'

curl -s $B/clusters               # list (200)
curl -s $B/clusters/orders        # one cluster (200), or 404
curl -s -X DELETE $B/clusters/orders   # soft delete (202); idempotent
```

Names must match `^[a-z][a-z0-9-]{2,30}$`. `replicas` is the number of standby
replicas, not counting the primary, so `replicas: 2` means three instances in total.
It must be 0 to 4, which keeps the total at five or fewer. `mode` is optional and defaults to
`async`. `sync` needs at least 1 replica (400 otherwise).

Responses are flat and use the same field names as the request:

```json
{"name": "orders", "replicas": 2, "mode": "async", "restore": null,
 "deleting": false, "phase": "creating", "writer_port": null}
```

`writer_port` is `null` until the reconciler places the cluster.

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
- Sets `topology.writer_port` to the lowest port in `MINIRDS_PORT_RANGE` that no cluster
  holds. A deleted cluster frees its port once it is removed.
- Writes the primary's instance id to `/minirds/clusters/{c}/primary`, as plain text, in
  the same transaction as the topology.

In `sync` mode `topology.sync_names` lists every member except the primary, and in `async`
mode it is empty. A commit waits for any one of the listed replicas, not all of them. The
list is recomputed on every pass, so a topology stored without it is filled in.

With fewer than `N + 1` live hosts, or no free port, nothing is placed and the cluster stays
`creating`. A topology placed earlier without a port gets a port and its `primary` key on a
later pass.

A port is only unique while one controller reconciles. Leader election makes sure of that:
only the leader reconciles, and every write is guarded by the leader's key (see Leader
election).

## Phases

- **creating → available.** A cluster becomes `available` once it has a writer port, and
  every member is on a live host and has a status with all of these: `db_reachable` true, `epoch_seen` equal to the topology epoch, role
  `primary` for the primary, and role `replica` with `upstream` set to the primary for each
  standby.
- **deleting.** Set by a delete request. The cluster stays in `deleting` until removal.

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

When a cluster is deleting, every member gets a `Stop` command, including a member on a
host that is not live. A command for an instance that is no longer a member is deleted.

## Deletion

A deleted cluster is removed once every member is either stopped (its status role is
`stopped`) or on a host that is not live. Removal deletes these exact keys: the spec, the
topology, the `primary` key, every status of the cluster, and every command of the cluster.

Because removal deletes the commands, a host that comes back after the removal finds no
command for its old instance.

**Pending agreement with Friend B:** deleting `status/*` keys at removal is current
behaviour, although agents own and write those keys. The alternative is that the agent
deletes its own status after it stops, and the controller leaves `status/*` alone.

## Inspect etcd directly

```sh
docker compose -f deploy/docker-compose.yml exec etcd1 etcdctl get --prefix /minirds/
```

Key layout (defined only in `crates/common/src/keys.rs`):

```
/minirds/clusters/{c}/spec                 ClusterSpec (written by the controller)
/minirds/clusters/{c}/topology             Topology, including phase (controller)
/minirds/clusters/{c}/primary              Primary's instance id, plain text (controller)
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
  event or every 5 s. Status reports are the exception: agents rewrite them every second, so
  they do not wake it, and the 5 s tick reads them. Each wake re-reads everything, so a
  missed watch event is caught on the next tick. If the watch breaks, it is re-created.
- **`writer_port` is 0 in etcd while unassigned.** The API shows that as `null`.
- **Keys are never hardcoded in the controller.** Use `common::keys`. Cluster IDs are
  extracted from keys with `keys::cluster_of`, not string suffix matching.
- **The controller never puts `status/*` or `hosts/*`.** Agents own those keys. The one
  exception to leaving them alone is that cluster removal deletes the cluster's `status/*`
  keys (see Deletion).

## Failure detection

Each pass, for every member of an `available` cluster that is not being deleted, the
controller decides how healthy the member is (`common::MemberHealth`). It uses two signals
and keeps them apart: the agent (its `hosts/{h}` lease and its status report) and the
database itself (`common::pg::direct_check`). A dead agent alone is not a failure.

| Host lease | Status | Direct DB check | Health |
|---|---|---|---|
| live | fresh, `db_reachable` true | not run | `Healthy` |
| live | fresh, `db_reachable` false | not run | `Unreachable` |
| live | missing or stale | answers | `Suspect` (agent stuck, database fine) |
| live | missing or stale | silent | `Unreachable` |
| gone | any | answers | `AgentLost` (agent down, database fine) |
| gone | any | silent | `Unreachable` |

A status is stale once it is `STALE_AFTER` (5 s) old. A member becomes `Failed` when it has
been `Unreachable` on every pass for at least `FAIL_AFTER` (9 s) and over at least
`GRACE_PASSES` (3) passes, which is about 10 to 15 s after its database stops. `Suspect` and
`AgentLost` never count toward failure. The streak is kept in memory, so a controller restart
only delays a verdict.

Detection logs one line per member and writes nothing to etcd. The reconciler gives the
`Failed` members to the planner, which fails over (see Failover). It runs for `available` and
`failing_over` clusters, and skips clusters that are `creating` or being deleted.

The direct check reaches Postgres by container name (for example `orders-0:5432`), so it
only works when the controller runs on the `minirds` Docker network. With `cargo run` on a
laptop every member will log `Unreachable` and then `Failed`; ignore that.

## Leader election

Compose runs two controllers, and only one may act at a time. Each controller campaigns on
`/minirds/controller/leader` (`keys::LEADER`) with its own lease: a 5 s TTL, renewed every
1.5 s, like the agent. The value is `MINIRDS_CONTROLLER_ID`. etcd makes the oldest campaigner
the leader, and the others queue behind it.

- **The API runs on every controller.** Only the leader runs reconcile passes. A follower
  does no detection, planning or writing, and logs nothing from the loop.
- **Losing the lease drops leadership at once.** If a renewal fails, times out, or the
  election key is gone, the controller logs `lost leadership` and campaigns again.
- **Every write is guarded.** `store::apply_plan` adds a check that the election key still
  has the revision it was won at. A leader that was paused and lost its lease cannot write,
  even before it notices. The write returns false, like a topology conflict.
- **Failure streaks start empty on a new leader.** They are only in memory, so a takeover
  delays a failure verdict by about 10 s.
- **Takeover time.** When the leader dies, its key goes away after the 5 s TTL, so the other
  controller leads about 5 s later. A leader that is stopped cleanly is faster (see Shutdown).

**Shutdown.** The controller handles SIGTERM (what `docker stop` sends) and SIGINT. A leader
resigns first: it stops campaigning, deletes its election key and revokes its lease, each
with a 2 s timeout so shutdown cannot hang. The key is deleted in one transaction that checks
it still has the revision the controller won it at, so a resigning controller never removes
another controller's key. It logs `resigned leadership`, and the other controller leads
within about 2 s instead of 5 s. Then the HTTP server finishes its open requests (at most 5 s)
and the process exits with status 0. A follower that gets a signal only gives up its place in
the queue, and leaves the leader's key alone.

Test it (needs Docker, cargo, protoc and curl; uses its own etcd and ports 23791, 18091 and
18092, and does not touch the compose stack):

```sh
bash crates/controller/leader-test.sh
bash crates/controller/resign-test.sh   # shutdown; ports 23793, 18094 and 18095
```

It checks that only one controller becomes leader, that clusters created through either API
are reconciled once, and that the other controller takes over when the leader's key is
deleted, when the leader is killed, and when the leader is paused past its lease.

## Failover

**Trigger.** The primary of an `available` cluster is `Failed` (see Failure detection). A
failed replica, or a failed primary in a cluster that is `creating` or being deleted, does
nothing. The decision is a pure step in `plan::plan`, and the progress is kept in the
topology. The topology revision check is the lock. Any leader can resume a failover.

**Phases.**

1. **Start.** The controller picks a candidate: a replica that is not retired or failed, is on
   a live host, reports role `replica` with a reachable database, and has seen the current
   epoch. It takes the largest `receive_lsn`, and ties go to the lowest ordinal (`x-2` before
   `x-10`). In sync mode, a replica in `sync_names` beats one outside it. If none is in it, the
   best replica is still used and a warning says acknowledged writes may be lost. With no
   candidate, nothing changes and a warning is logged each pass.
   It then writes `phase: failing_over`, `epoch + 1` and the candidate as `primary`. It does
   **not** write `/primary` yet.
2. **`failing_over`.** All commands carry the new epoch. The candidate gets `Run` as primary,
   every other member gets `Run` as a replica of the candidate, and the old primary gets
   `Stop`. It stays a member and stays stopped, so it cannot come back as a second primary.
   A stored `Stop` is what marks a retired member.
3. **Done.** When the candidate's status shows role `primary`, a reachable database and the
   new epoch, on a live host, the phase goes back to `available` and `/primary` is written in
   the same transaction. `/primary` only moves once the promotion is confirmed.

If the candidate fails before it is confirmed, the controller retires it and chooses another
at `epoch + 1`. With no other candidate it stays in `failing_over` and warns each pass. A
cluster being deleted always follows the delete path.

**A stuck failover.** The controller never aborts a failover, because the candidate may only
be slow. After `MINIRDS_FAILOVER_WARN_AFTER` seconds (default 60) in `failing_over`, it logs a
warning on every pass with the cluster, the candidate, the epoch, how long it has waited, and
what the candidate's status shows (role, epoch seen, db reachable, or no status). The clock is
kept in memory, so a new leader starts it again.

**`sync_names` after a failover.** In sync mode it lists the members that are not the primary
and not retired, so the stopped old primary is not in it. If that leaves no standby, it stays
empty, the mode is not changed, and the controller warns on every pass that the cluster has no
standby and writes will wait. Writes stay stalled until a standby exists, which needs
replacement members. The agent reads an empty `sync_names` as "every other member" (see
`sync_targets` in the agent), so it may still wait for the stopped member.

**Does not do yet.**
- Carry out the promotion. That is the agent's job: today a `Run` as primary for a running
  replica is not carried out. The tests use fake statuses.
- Make the proxy follow `/primary`.
- Rejoin the old primary, replace dead members, run `pg_rewind`, create replication slots on
  the new primary, or keep a failover lock and workflow records.
- Replace members, so a sync cluster that lost its standby cannot accept writes again.

Test it (needs Docker, cargo, protoc and curl; uses its own etcd and ports 23792 and 18093,
and does not touch the compose stack):

```sh
bash crates/controller/failover-test.sh
```

It uses fake hosts on leases and fake statuses rewritten every second, with no Postgres. The
primary reports `db_reachable: false`. It checks that the cluster becomes available, that
after about 10 to 20 s the topology is at epoch 2, `failing_over`, with the replica that has
the most WAL as primary, that `/primary` still names the old primary and the commands are as
above, and that once the candidate reports role `primary` at epoch 2 the phase is `available`
and `/primary` names the candidate.

## Not in this step

Restore, rebuild, workflows, and the proxy's writer endpoint.
