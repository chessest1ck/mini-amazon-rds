# minirds-controller
 
The controller decides what the cluster should look like. Agents act on Postgres.
etcd stores everything. The controller serves the cluster HTTP API and runs a
reconciler. The reconciler places instances on hosts, tells agents what to run through
commands, moves clusters through their phases, fails over when a primary has failed, replaces
dead or retired members, scales clusters up and down, and removes deleted clusters. Two
controllers run side by side, and only the elected leader reconciles. Backups and restores
are driven by the agent and WAL-G, and the controller only stores the requests and the
restore source (see Backups and restore).
 
## Architecture
 
```
 client ──HTTP──> controller (API, every instance)
                      │ spec, topology, backup_request        ┌──────────────┐
                      ▼                                       │ agent (host) │
                    etcd <── status, hosts (leased), backups ─┤  + Postgres  │
                      ▲                                       └──────────────┘
 controller (leader) ─┴─ reconciler: plan → commands/{host}/{instance} ──> agents
```
 
The controller never talks to Postgres to change it, never talks to S3, and never writes
`status/*` or `hosts/*` (the one exception is cluster removal, see Deletion). The only direct
contact with Postgres is the read-only failure check (see Failure detection).
 
Source files (`crates/controller/src/`):
 
| File | Role |
| --- | --- |
| `main.rs` | Startup, wiring, graceful shutdown on SIGTERM/SIGINT |
| `config.rs` | Environment variable parsing and validation |
| `api.rs` | HTTP handlers, request validation, error mapping |
| `store.rs` | All etcd reads and writes, including the guarded plan transaction |
| `reconciler.rs` | The loop: watch + 5 s tick, one pass per wake, leader only |
| `plan.rs` | Pure planning: placement, phases, commands, failover, replacement, scaling, restore |
| `detect.rs` | Member health from lease, status and the direct Postgres check |
| `leader.rs` | Leader election on a lease, resignation |
| `replace.rs` | In-memory clocks for dead hosts and failed databases |
| `stuck.rs` | In-memory clock and warnings for a stuck failover |
| `etcd.rs` | etcd connection |
 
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
| `MINIRDS_ETCD`   | `http://127.0.0.1:2379` | Comma-separated etcd endpoints (blanks ignored, at least one) |
| `MINIRDS_LISTEN` | `127.0.0.1:8080`        | Address for the HTTP API                             |
| `MINIRDS_PORT_RANGE` | `6500-6599`         | Writer ports handed out to clusters, both ends included |
| `MINIRDS_CONTROLLER_ID` | hostname         | This controller's name in the leader election and the logs |
| `MINIRDS_FAILOVER_WARN_AFTER` | `60`       | Seconds in `failing_over` before the controller warns (see Failover) |
| `MINIRDS_REPLACE_AFTER` | `300`            | Seconds a member's host must be gone, or its database failed, before it is replaced (see Replacing members) |
| `RUST_LOG`       | `info`                  | Log filter, e.g. `RUST_LOG=debug`                    |
 
Validation: `MINIRDS_LISTEN` must be a socket address (`ip:port`). `MINIRDS_PORT_RANGE` is
`first-last` with `first` at least 1 (0 means "unassigned") and `first <= last`; at most one
cluster per port, so the range size is the cluster limit. `MINIRDS_FAILOVER_WARN_AFTER` and
`MINIRDS_REPLACE_AFTER` are whole seconds, at least 1. `MINIRDS_CONTROLLER_ID` falls back to
`HOSTNAME`, then to `controller`; a blank value counts as unset. A bad value is logged
(`invalid configuration: ...`) and the process exits with status 2. If etcd cannot be reached,
or the API address cannot be bound, it exits with status 1.
 
The backup schedule is not a controller setting. `MINIRDS_BACKUP_INTERVAL_SECS` is read by the
agent (see Backups and restore).
 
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
curl -s -X PATCH $B/clusters/orders -H 'content-type: application/json' \
  -d '{"replicas":3}'             # scale (202); see Scaling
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
`topology.phase`. All four are set by the controller: `failing_over` by a failover (see
Failover).
 
### API reference
 
| Method and path | Body | Success | Errors |
| --- | --- | --- | --- |
| `POST /clusters` | `{name, replicas, mode?, restore?}` | 202 cluster (also for an identical repeat) | 400 invalid, 409 same name with a different spec |
| `GET /clusters` | | 200 `[cluster]` | |
| `GET /clusters/{name}` | | 200 cluster | 400 bad name, 404 |
| `PATCH /clusters/{name}` | `{replicas}` | 202 cluster | 400, 404, 409 deleting / still creating / concurrent change |
| `DELETE /clusters/{name}` | | 202 cluster (idempotent) | 400 bad name, 404, 409 concurrent change |
| `POST /clusters/{name}/backups` | none | 202 `{"requested_at": "<RFC 3339>"}` | 404, 409 deleting |
| `GET /clusters/{name}/backups` | | 200 `[{"name", "finish_time"}]` | 404 |
 
Every error has the body `{"error": "<message>"}`. Store failures return 500 with
`internal error`, and the details go to the log only.
 
Examples:
 
```sh
# Create a cluster restored from another cluster's backups, to a point in time
curl -s -X POST $B/clusters -H 'content-type: application/json' \
  -d '{"name":"orders-copy","replicas":1,
       "restore":{"from_cluster":"orders","target_time":"2026-12-09T10:00:00Z"}}'
# -> 202 {"name":"orders-copy","replicas":1,"mode":"async",
#         "restore":{"from_cluster":"orders","target_time":"2026-12-09T10:00:00Z"},
#         "deleting":false,"phase":"creating","writer_port":null}
 
# Request a backup now, then list backups
curl -s -X POST $B/clusters/orders/backups     # 202 {"requested_at":"2026-12-09T10:00:00.123Z"}
curl -s $B/clusters/orders/backups
# 200 [{"name":"base_000000010000000000000004","finish_time":"2026-12-09T10:00:07Z"}]
 
# Errors
curl -s -X POST $B/clusters -H 'content-type: application/json' \
  -d '{"name":"Bad_Name","replicas":1}'
# 400 {"error":"invalid cluster name \"Bad_Name\": must match ^[a-z][a-z0-9-]{2,30}$"}
curl -s $B/clusters/nope                       # 404 {"error":"cluster not found"}
```
 
The cluster `mode` cannot be changed after creation, and a cluster's name is its id. The
`restore` source must be a valid cluster name other than the cluster itself (400).
 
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
- **failing_over.** Set by the controller when the primary has failed, back to `available` when
  the new primary is confirmed (see Failover).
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
host that is not live. A command for an instance that is no longer a member is deleted,
except a `Destroy` for a member that was replaced, which stays until the instance's status key
is gone (see Replacing members).
 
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
standby and writes will wait. Writes stay stalled until a standby exists, which the
replacement of members brings back (see Replacing members). The agent reads an empty `sync_names` as "every other member" (see
`sync_targets` in the agent), so it may still wait for the stopped member.
 
**Does not do yet.**
- Make the proxy follow `/primary`.
- Run `pg_rewind`, create replication slots on the new primary, or keep a failover lock and
  workflow records. The old primary is not rejoined: it is replaced (see Replacing members).
 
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
and `/primary` names the candidate. It then checks that the retired old primary is replaced and
`sync_names` lists the two replicas.
 
## Replacing members
 
**Rebuild, do not rejoin.** A retired or dead member is never brought back. It leaves
`members`, its data is destroyed, and a new instance with a new ordinal takes its place on a
live host. The old name is never reused (`next_ordinal` only goes up), so an old volume cannot
come back as a replica by accident, and no `pg_rewind` is needed. The state is the topology and
the stored commands, and the topology revision check is the lock.
 
**Replaceable.** A member is replaceable when the cluster is `available` (not creating, failing
over or deleting), it is not the primary, and one of these holds:
 
- **Retired.** It has a stored `Stop`: the old primary after a failover, or a candidate that
  failed. It is replaced at once, because it is stopped on purpose.
- **Dead host.** Its host has had no live `/minirds/hosts/{h}` key for `MINIRDS_REPLACE_AFTER`
  seconds (default 300).
- **Failed database.** Detection has said `Failed` for `MINIRDS_REPLACE_AFTER` seconds. A
  member that this controller has not seen healthy needs 10 minutes as a member first, because
  a new replica has no database while it copies its data.
 
The clocks are in memory (`replace.rs`), so a new leader starts them again, which only delays a
replacement. The primary is never replaced.
 
**The step.** In `plan::plan`, at most one member per pass, lowest ordinal first (`x-2` before
`x-10`), none in a pass that starts or confirms a failover, and none while the primary has failed
with no candidate (a new replica would copy from a dead primary). For the chosen member `old`:
 
1. The new member is `{cluster}-{next_ordinal}` on the first sorted live host that holds no other
   member. `old`'s own host counts as free, so a retired member on a live host can be replaced on
   the same host, because the new instance has another name and volume. With no such host
   nothing changes and the controller warns on every pass: `no host to replace old`. If the
   lowest member has no host but a later one does, the later one is replaced.
2. `old` leaves `members`, and `next_ordinal` goes up by one. The epoch and `primary` do not
   change, because this is not a failover. `/primary` is not written.
3. The new member gets `Run` as a replica of the primary at the current epoch. `old` gets
   `Destroy` at the current epoch under its own host's command key, replacing its stored `Stop`
   or `Run`. `sync_names` is recomputed from the new members.
 
**The `Destroy` stays.** A stored command for an instance that is not a member is deleted, except
a `Destroy` while the instance still has a status key. The agent deletes the status key when it
has removed the instance, so the controller deletes the `Destroy` after that. For a host that is
down, the `Destroy` stays and runs when the host comes back. A removed member that is waiting for
its `Destroy` counts nowhere: not in detection, `sync_names` or the choice of a host.
 
**Needs from the agent.** The new member only becomes healthy when the agent starts a replica from an
empty volume (it does: the Postgres entrypoint runs `pg_basebackup`). Dropping the replication
slot of a removed replica on the primary is not done by the agent yet, so the slot of a removed
member stays on the primary and holds WAL back, up to `max_slot_wal_keep_size`.
 
Test it (needs Docker, cargo, protoc and curl; uses its own etcd and ports 23794 and 18096, and
does not touch the compose stack):
 
```sh
bash crates/controller/replace-test.sh
```
 
It runs the controller with `MINIRDS_REPLACE_AFTER=10`, four fake hosts and fake statuses, with no
Postgres. It checks that the cluster becomes available with three members, that after one
replica's host lease is revoked the topology gets a new member `orders-3` on the spare host while
the old one leaves `members` and its host's command key holds `Destroy`, that the `Destroy` is
deleted once the old instance's status key is gone, and that after a failover the retired old
primary is replaced and the cluster is back to three members with `/primary` on the new primary.
 
## Scaling
 
`PATCH /clusters/{name}` with `{"replicas": N}` changes the spec and returns 202 with the
cluster. `N` follows the create rules: 0 to 4, and a sync cluster needs at least 1 (400).
404 for an unknown cluster. 409 while the cluster is being deleted or is still `creating`
("wait until available"). The same `N` as now returns 202 and writes nothing. The write is
compare-and-swap on the spec and topology revisions, so a concurrent change gives 409 ("retry").
 
The reconciler does the work, one membership change per pass (`scale_step` in `plan.rs`), only
in a pass where the cluster is `available`, the primary has not failed and no member was
replaced. The wanted size is `replicas + 1` members.
 
- **Up:** one new member (next ordinal) on the lowest-named live host that has no member of this
  cluster. It then gets `Run Replica` like any member, and joins `sync_names` in a sync cluster.
  With no free host nothing changes and the controller warns on every pass: `scale: no free host to add a member`.
- **Down:** one non-primary member is removed per pass: a retired one first, otherwise the highest
  ordinal. It leaves `members` (and `sync_names`) and gets a `Destroy`, exactly like a replaced
  member. The primary is never removed.
 
Try it end to end (needs the stack up): `bash scripts/test_scale.sh`.
 
## Backups and restore
 
Backups are base backups plus a WAL archive, made by WAL-G into the MinIO bucket
`minirds-backups`, under one prefix per cluster: `s3://minirds-backups/{cluster}`. The controller
never talks to S3. Everything goes through etcd, like the rest of the system.
 
- Every instance gets `WALG_S3_PREFIX` for its cluster, and the MinIO settings the agent itself
  has (`AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY`, `AWS_ENDPOINT`), so WAL archiving works.
- The agent next to a healthy primary runs `wal-g backup-push` when the cluster has no backup yet,
  when someone asked for one, and every `MINIRDS_BACKUP_INTERVAL_SECS` (default 3600). After each
  backup it stores the list at `/minirds/clusters/{c}/backups` (JSON, newest last).
- `POST /clusters/{name}/backups` writes `/minirds/clusters/{c}/backup_request` and returns 202
  `{"requested_at": ...}`. The agent backs up as soon as it sees a request newer than its newest
  backup. 404 for an unknown cluster, 409 while it is being deleted.
- `GET /clusters/{name}/backups` returns `[{"name": ..., "finish_time": ...}]` (empty when there
  is none yet), 404 for an unknown cluster.
- `POST /clusters` accepts `"restore": {"from_cluster": "src", "target_time": "2026-12-09T10:00:00Z"}`.
  `target_time` is optional (the latest state is restored). `from_cluster` must be a valid cluster
  name and not the cluster itself (400).
 
While a restored cluster is `creating`, its primary command carries the restore source and the
agent starts the container with `MINIRDS_ROLE=restore`. Replicas get no command until the primary
reports `primary`, that is, until Postgres has replayed the archive and promoted itself (the agent
does not promote it earlier). After that the cluster follows the normal path, and the restore
source is dropped from the command.
 
Known limits:
 
- No retention and no backup deletion. Reusing a deleted cluster's name reuses its S3 prefix and
  mixes its WAL archive with the old one. Don't do that if the old backups still matter.
- A restore from a cluster with no backups never becomes available (the restore container exits).
  The API cannot check S3 up front.
- A `target_time` later than the newest archived WAL never becomes available either: Postgres stops
  with `recovery ended before configured recovery target was reached`. WAL is archived when a
  segment fills or `archive_timeout` (10 s) passes **with new writes**, so on an idle source the
  last few seconds may not be in MinIO yet. Pick a time before the last write that was archived,
  or run `select pg_switch_wal()` on the source first. Delete the stuck cluster; deleting works.
- CLI commands `backup`, `backups` and `restore` are on branch `cli-backups` (stacked on `cli`).
 
Try it end to end (needs the stack up): `bash scripts/test_backup_restore.sh`.
 
**Backup schedule.** The schedule lives in the agent, not the controller. The agent beside a
healthy primary backs up when the cluster has no backup yet, when a `backup_request` is newer
than its newest backup, and every `MINIRDS_BACKUP_INTERVAL_SECS` (default 3600). The controller
only writes `backup_request` (from `POST .../backups`), reads `backups` (for `GET .../backups`)
and ignores both keys in its watch, so a backup never triggers a reconcile pass.
 
**What the controller does for a restore.** The spec keeps `restore`. While the cluster is
`creating`, the primary's `Run` command carries `restore: {prefix, target_time}`, where the
prefix is `s3://minirds-backups/{from_cluster}`. Replicas get no command until the primary's
status shows role `primary` with a reachable database. When the cluster leaves `creating`, the
commands are rewritten without the restore source. A restored cluster has the same placement
rules, port allocation and phases as any other.
 
## Testing
 
Unit tests need no etcd or Docker (most are the pure planner in `plan.rs`, plus config
parsing, API validation and election logic):
 
```sh
cargo test -p minirds-controller
cargo clippy -p minirds-controller
```
 
End-to-end scripts in `crates/controller/`. Each starts its own throwaway etcd and controller
on its own ports and does not touch the compose stack. They use fake hosts and statuses, so
they test the controller, not Postgres. They need Docker, cargo, protoc and curl.
 
| Script | Covers |
| --- | --- |
| `sync-test.sh` | Sync mode: `sync_names`, API validation |
| `leader-test.sh` | One leader; takeover on key delete, kill and pause |
| `resign-test.sh` | Resignation on SIGTERM; fast takeover |
| `failover-test.sh` | Detection, failover to the most advanced replica, `/primary` update |
| `replace-test.sh` | Replacement of dead, retired and old-primary members; `Destroy` cleanup |
 
`smoke-test.md` is a manual walk through the API against a real stack. The scripts
`scripts/test_scale.sh` and `scripts/test_backup_restore.sh` (repository root) need the full
stack up.
 
## Limitations
 
- **No authentication or TLS** on the API. It binds to `MINIRDS_LISTEN`, so keep it on a trusted
  network.
- **One cluster per writer port.** The cluster count is capped by `MINIRDS_PORT_RANGE`
  (default 100). With no free port a cluster stays `creating`.
- **At most 5 instances per cluster** (`replicas` 0 to 4), one instance per host. Placement
  needs `replicas + 1` live hosts.
- **Detection and timers are in memory.** After a controller restart or leader change, failure
  streaks, the failover warning clock and the replace clocks start again, which only delays
  decisions.
- **Detection needs the Docker network.** The direct Postgres check reaches members by container
  name, so outside the `minirds` network every member looks `Failed`.
- **The mode and name of a cluster are fixed** after creation; only `replicas` can change.
- **The old primary is replaced, never rejoined.** No `pg_rewind`. Replication slots of removed
  members are not dropped by the agent yet and hold WAL back.
- **Failover is not forced to be lossless in async mode**, and in sync mode a replica outside
  `sync_names` can be promoted with a warning (see Failover). A stuck failover is only warned
  about, never aborted.
- **The proxy following `/primary` is not done by the controller.**
- **Backups:** no retention or deletion, S3 prefix reuse after a delete mixes archives, and a
  restore from a cluster with no backups or past the newest WAL never becomes available (see
  Backups and restore).
- **Cluster removal deletes `status/*` keys** although agents own them (pending agreement, see
  Deletion).
 