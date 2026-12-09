# Mini-RDS

A small control plane for replicated PostgreSQL clusters, modelled on the Amazon RDS layer
that manages Aurora. It creates clusters (one primary plus replicas), watches their health,
fails over automatically without split brain, scales them, and backs them up to S3-compatible
storage with point-in-time restore. PostgreSQL runs in Docker containers; everything that manages
them is written in Rust.

- [What it does](#what-it-does)
- [Architecture](#architecture)
- [Prerequisites](#prerequisites)
- [Quick start](#quick-start)
- [Using it](#using-it)
- [How it works](#how-it-works)
- [Repository layout](#repository-layout)
- [Configuration](#configuration)
- [Testing](#testing)
- [Evaluation](#evaluation)
- [Limits and non-goals](#limits-and-non-goals)

## What it does

| Feature | How |
|---|---|
| Create, list, get, scale and delete clusters | REST API on the controller, and the `minirds` CLI |
| Consistent metadata | 3-node etcd. Every change is a compare-and-swap transaction |
| Host agents | One per host. It runs the Postgres containers, holds a 5 s etcd lease, and reports each instance's role and replication position every second |
| Reconciliation | The controller compares the desired state with the reported state on every etcd change and on a timer, and fixes the difference |
| Automatic failover | Detects a failed primary (agent silent **and** direct database checks fail, for about 10–15 s), promotes the most up-to-date replica, bumps the cluster's epoch, and repoints the other replicas |
| Fencing | The writer proxy only routes to the primary of the current epoch. Agents make a stale primary read-only, and a primary whose agent loses etcd fences itself |
| Async or sync replication | Per cluster. Sync mode uses `synchronous_standby_names = 'ANY 1 (...)'` |
| Writer endpoint | One port per cluster (6500–6599) on the proxy. It always leads to the current primary |
| Backups and PITR | WAL-G: continuous WAL archiving and base backups to MinIO, restore into a new cluster, optionally to a point in time |
| Measurements | Fault injection scripts, a write-checking client, and an experiment runner. Results are in [`docs/EVALUATION.md`](docs/EVALUATION.md) |

## Architecture

```
                      REST (8080/8081)
   minirds CLI ───────────────────────────► controller1, controller2
                                            (API on both; the etcd leader runs
                                             the reconciler and failover)
                                                      │ watch / txn
                                                      ▼
                                            etcd1, etcd2, etcd3
                                                      ▲ leases, status, commands
                 ┌────────────────────────────────────┼─────────────────────┐
                 │                                    │                     │
             host1 agent                          host2 agent           host3 agent
           ┌─────────────┐                      ┌─────────────┐       ┌─────────────┐
           │ Postgres    │ ── streaming ──────► │ Postgres    │       │ Postgres    │
           │ (primary)   │    replication       │ (replica)   │       │ (replica)   │
           └─────────────┘                      └─────────────┘       └─────────────┘
                 ▲               WAL archive + base backups (WAL-G)
   SQL ──► proxy │ (writer port per cluster) ───────────────────────────► MinIO
```

- **The controller and the agents never talk to each other directly.** The controller writes one
  command per instance to `/minirds/commands/{host}/{instance}`, and each agent writes its
  instances' status to `/minirds/clusters/{c}/status/{instance}`. etcd is the only channel.
- **Two controllers run at once.** Both serve the API, and etcd leader election picks the one that
  reconciles. If the leader dies, the other takes over and continues from the state in etcd.

etcd keys (all JSON):

| Key | Written by | Holds |
|---|---|---|
| `/minirds/hosts/{host}` | agent, with its lease | the host is alive |
| `/minirds/clusters/{c}/spec` | API | desired state: replicas, mode, restore source, deleting |
| `/minirds/clusters/{c}/topology` | controller | phase, epoch, primary, members, sync names, writer port |
| `/minirds/clusters/{c}/status/{instance}` | agent | role, reachable, LSNs, epoch seen, upstream |
| `/minirds/clusters/{c}/backups` | agent | the cluster's backup list |
| `/minirds/commands/{host}/{instance}` | controller | run as primary or replica, stop, or destroy |
| `/minirds/controller/leader` | controllers | leader election |

## Prerequisites

- **Docker** with the `docker compose` plugin. Everything in `deploy/` runs in containers.
- **Rust 1.98 or newer**, only to build the CLI, the write checker or the tests on your machine.
- **protoc** (protobuf compiler), only if you build with `cargo` on your machine.
  `etcd-client` compiles its protobuf code with `protoc` during `cargo build`, and the build
  fails without it.
  - macOS: `brew install protobuf`
  - Debian or Ubuntu: `sudo apt install protobuf-compiler libprotobuf-dev`
- **jq**, **curl**, **perl** and **python3** for the test and experiment scripts.

The Docker images install everything they need themselves. Check the local tools:

```sh
docker compose version && protoc --version && cargo --version && jq --version
```

## Quick start

From the repository root:

```sh
docker network create minirds                          # once
docker build -t minirds/postgres:17 deploy/postgres    # Postgres 17 + WAL-G
docker compose -f deploy/docker-compose.yml up -d --build
```

This starts 3 etcd nodes, MinIO (with the `minirds-backups` bucket), 3 host agents, 2 controllers
(API on `localhost:8080` and `localhost:8081`) and the writer proxy (ports 6500–6599). The first
build takes a few minutes.

Create a cluster with one primary and two replicas, and wait until it's available:

```sh
cargo build -q -p minirds                  # the CLI, at target/debug/minirds
target/debug/minirds create orders --replicas 2
until target/debug/minirds get orders | grep -q 'phase: available'; do sleep 2; done
target/debug/minirds list
```

Connect through its writer endpoint (the `WRITER` column; the password is `postgres`):

```sh
psql "host=localhost port=6500 user=postgres password=postgres" -c 'select inet_server_addr()'
```

With no `psql` installed, use the one in the image:

```sh
docker run --rm --network minirds -e PGPASSWORD=postgres minirds/postgres:17 \
  psql -h proxy -p 6500 -U postgres -c 'select 1'
```

Clean up:

```sh
target/debug/minirds delete orders
docker compose -f deploy/docker-compose.yml down        # add -v to also drop etcd and MinIO data
```

## Using it

### CLI

```
minirds create <name> [--replicas N] [--sync]   # N standbys (default 2); async unless --sync
minirds list
minirds get <name>                              # alias: status
minirds scale <name> --replicas N               # 0 to 4 standbys
minirds delete <name>
minirds backup <name>                           # take a backup now
minirds backups <name>                          # list backups, oldest first
minirds restore <new> --from <cluster> [--at <RFC3339>] [--replicas N] [--sync]
```

`--api <url>` or `MINIRDS_API` selects the controller (default `http://localhost:8080`). Errors
go to stderr and exit with status 1. Details: [`crates/cli/README.md`](crates/cli/README.md).

### REST API

| Method and path | Body | Answer |
|---|---|---|
| `POST /clusters` | `{"name", "replicas", "mode"?: "async"\|"sync", "restore"?: {"from_cluster", "target_time"?}}` | 202 + cluster |
| `GET /clusters` | | 200 + list |
| `GET /clusters/{name}` | | 200, 404 |
| `PATCH /clusters/{name}` | `{"replicas": N}` | 202, 400, 404, 409 while creating or deleting |
| `DELETE /clusters/{name}` | | 202, 404 |
| `POST /clusters/{name}/backups` | | 202 `{"requested_at"}`, 404, 409 |
| `GET /clusters/{name}/backups` | | 200 `[{"name", "finish_time"}]`, 404 |

A cluster looks like this:

```json
{"name": "orders", "replicas": 2, "mode": "async", "restore": null, "deleting": false,
 "phase": "available", "writer_port": 6500}
```

Cluster names match `^[a-z][a-z0-9-]{2,30}$`. Phases: `creating`, `available`, `failing_over`,
`deleting`. With curl:

```sh
curl -s -X POST localhost:8080/clusters -H 'content-type: application/json' \
  -d '{"name":"orders","replicas":2,"mode":"sync"}'
curl -s -X PATCH localhost:8080/clusters/orders -H 'content-type: application/json' -d '{"replicas":1}'
```

### Restore to a point in time

```sh
target/debug/minirds backup orders
# ... later, after some writes ...
target/debug/minirds restore orders-copy --from orders --at 2026-12-09T13:02:33Z --replicas 1
```

The new cluster starts from the latest backup finished before that time, replays the archived WAL
up to it, then promotes itself and gets its replicas. Without `--at` it restores everything that
was archived. The time must be before the source's last archived write (see
[Limits](#limits-and-non-goals)).

## How it works

**Health detection.** Each agent keeps its host key alive with a 5 s etcd lease and reports every
instance once a second. A member is unreachable when its database reports itself down, or when
its lease is gone or its status is stale (over 5 s) **and** the controller's direct check of the
database fails too. It counts as failed only after it has been unreachable for at least 9 s over
at least 3 reconcile passes, which is about 10–15 s after the database stops. A dead agent with a
live database never counts, and neither does a short pause or network blip.

**Failover.** The leader controller picks the replica with the highest received LSN, then writes
`phase: failing_over`, `epoch + 1` and `primary: none` in a single compare-and-swap on the
topology. While `primary` is none, the proxy refuses connections. The candidate's agent promotes
it, the controller records it as the primary, and the other replicas are repointed. All progress
lives in the topology, so a new leader resumes a half-done failover instead of starting again. The
old primary is never rejoined: once it comes back, it's destroyed and replaced by a fresh replica.

**Fencing (no split brain).** There are three layers:
1. The proxy routes a cluster only to the instance the topology names for the current epoch, and
   only if that instance reports itself as primary in that epoch. Open connections are cut as soon
   as the primary or epoch changes. If the proxy can't read etcd for 5 s, it stops routing anything.
2. Each agent compares its instances with the topology and makes a primary from an older epoch
   read-only.
3. An agent that can't renew its lease makes its own primary read-only, even without etcd.

**Sync mode.** The primary waits for `ANY 1` of the replicas in `topology.sync_names` before it
acknowledges a commit. In a sync failover, a replica in `sync_names` beats one outside it, and the
highest received LSN still decides among them.

**Placement, replacement and scaling.** A cluster has at most one instance per host. A member
whose host has been gone, or whose database has failed, for `MINIRDS_REPLACE_AFTER` seconds
(default 300) is replaced on a free host. Scaling adds or removes one replica per reconcile pass,
never the primary.

**Backups.** Every Postgres archives WAL to `s3://minirds-backups/<cluster>` with WAL-G
(`archive_timeout` is 10 s). The agent on the primary's host runs `wal-g backup-push` when a
cluster is new, every hour, and on request, then publishes the backup list in etcd.

More detail: [`crates/controller/README.md`](crates/controller/README.md) covers the controller's
phases, failure detection, leader election, failover, replacement, scaling and backups.

## Repository layout

| Path | What |
|---|---|
| `crates/common` | Shared types (`ClusterSpec`, `Topology`, `InstanceStatus`, `AgentCommand`, ...), etcd key layout, the etcd `Store` wrapper, timings, LSN helpers |
| `crates/controller` | REST API, reconciler and planner, failure detection, failover, replacement, scaling, leader election (`minirds-controller`) |
| `crates/agent` | Host agent: container lifecycle (Docker API), lease heartbeat, status reports, commands, fencing and self-fencing, sync settings, cleanup, backups (`minirds-agent`) |
| `crates/proxy` | Epoch-checked writer endpoint (`minirds-proxy`) |
| `crates/cli` | Command-line client (`minirds`) |
| `crates/checker` | Write-checking client for experiments (`minirds-check`) |
| `deploy/` | `docker-compose.yml`, the Rust image, and the Postgres 17 + WAL-G image with its entrypoint (primary, replica and restore modes) |
| `scripts/` | Smoke tests, end-to-end tests, demos, fault injection (`scripts/faults/`), experiments (`scripts/experiments/`) |
| `results/`, `docs/EVALUATION.md` | Experiment data and the write-up |

## Configuration

Set these in `deploy/docker-compose.yml`. The defaults suit the compose stack.

| Variable | Used by | Default | Meaning |
|---|---|---|---|
| `MINIRDS_ETCD` | all | `http://127.0.0.1:2379` | Comma-separated etcd endpoints |
| `MINIRDS_LISTEN` | controller | `127.0.0.1:8080` | API listen address |
| `MINIRDS_PORT_RANGE` | controller | `6500-6599` | Writer ports handed to clusters |
| `MINIRDS_CONTROLLER_ID` | controller | hostname | Name in the leader election |
| `MINIRDS_REPLACE_AFTER` | controller | `300` | Seconds before a dead member is replaced |
| `MINIRDS_FAILOVER_WARN_AFTER` | controller | `60` | Warn if a failover takes longer than this |
| `MINIRDS_HOST` | agent | | This host's id (`host1`, ...) |
| `MINIRDS_BACKUP_INTERVAL_SECS` | agent | `3600` | Time between scheduled backups |
| `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY`, `AWS_ENDPOINT` | agent | | MinIO credentials and address, passed on to Postgres for WAL-G |
| `MINIRDS_API` | CLI | `http://localhost:8080` | Controller URL |
| `RUST_LOG` | all | `info` | Log filter |

## Testing

### Unit tests (no Docker)

```sh
cargo test --workspace
cargo clippy --workspace --all-targets
```

### Integration tests (`#[ignore]`, need etcd or Postgres)

```sh
docker compose -f deploy/docker-compose.yml up -d etcd1 etcd2 etcd3
cargo test -p common --test store_it -- --ignored --test-threads=1
cargo test -p minirds-proxy -- --ignored --test-threads=1
cargo test -p minirds-check -- --ignored --test-threads=1
```

### End-to-end scripts

Run them from the repository root, with the whole stack up unless noted. Each one cleans up after
itself and prints a final `... OK` (or `PASSED`) line.

| Script | Checks | Needs |
|---|---|---|
| `scripts/smoke_replication.sh` | The image: replication, sync mode, manual promote and repoint | image only |
| `scripts/smoke_restore.sh` | The image's restore mode and PITR | MinIO |
| `scripts/etcd_survival.sh` | etcd works with 1 node down, refuses writes with 2 down | etcd |
| `scripts/store_demo.sh` | The etcd `Store` wrapper | etcd |
| `scripts/proxy_demo.sh` | The proxy with real Postgres, including a failover and an etcd hiccup | etcd |
| `scripts/checker_demo.sh` | The write checker: clean run, a database restart, detecting lost rows | image |
| `scripts/smoke_faults.sh` | The fault scripts against a fake cluster | etcd |
| `scripts/test_failover.sh` | The agent's promote and repoint | stack |
| `scripts/test_real_failover.sh` | A whole host dies: failover, then the old primary is replaced | stack |
| `scripts/test_self_fence.sh` | An agent cut off from etcd fences its primary | stack |
| `scripts/test_remember_fence.sh` | A self-fenced primary is unlocked after its agent restarts | stack |
| `scripts/test_drop_slot.sh` | A replaced replica's slot is dropped on the primary | stack |
| `scripts/test_etcd_reconnect.sh` | An agent registers again after a network cut | stack |
| `scripts/faults_demo.sh` | Pause, kill and partition on a real cluster under writes, with 0 lost | stack |
| `scripts/test_backup_restore.sh` | Automatic and requested backups, PITR, restoring the latest state | stack |
| `scripts/test_scale.sh` | Scaling up and down, async and sync | stack |

### Fault injection

`scripts/faults/` has `kill_primary.sh`, `pause_primary.sh <c> [seconds]`,
`partition_primary.sh` and `heal.sh`. Each takes a cluster name, finds the current primary in etcd,
and prints one line, `<time> <fault> <cluster> <instance> <host>`. They refuse bad input without
changing anything.

## Evaluation

`scripts/experiments/run.sh <kill|pause|partition> <async|sync> <runs>` creates a fresh cluster
for each run, writes through the proxy for 60 s, injects the fault at 20 s, heals at 40 s, then
checks for lost writes and split brain. Full results and discussion:
[`docs/EVALUATION.md`](docs/EVALUATION.md). Summary of 60 runs (10 per row):

| Fault | Mode | Failovers | Write gap (median) | Acked writes lost | Split brain |
|---|---|---|---|---|---|
| kill (Postgres only) | async / sync | 0 / 0 (the agent restarts it in place) | 1.8 s / 5.0 s | 0 | 0 |
| pause 10 s | async / sync | 0 / 0 (no false failover) | 10.7 s / 10.6 s | 0 | 0 |
| partition | async / sync | 10 / 10, in about 20–24 s | 20.4 s / 20.5 s | 0 | 0 |

Sync mode adds about 0.15 ms to the median write (0.52 ms vs 0.37 ms). With a 3 s lease, failover
is faster but one async run lost one acknowledged write. With a 10 s lease, most partitions healed
before any failover.

## Limits and non-goals

- **Non-goals:** authentication and TLS, multiple regions, read-replica endpoints, engines other
  than PostgreSQL, resizing storage, `pg_rewind`, a web UI.
- **One instance per host:** with the 3 hosts in compose, a cluster has at most 2 replicas.
- **No backup retention.** Reusing a deleted cluster's name reuses its S3 prefix and mixes the two
  WAL archives, so use a new name.
- **A restore can't succeed** from a cluster with no backups, or to a time after the source's last
  archived WAL (Postgres stops with `recovery ended before configured recovery target was
  reached`). On an idle source, run `select pg_switch_wal()` first. A stuck restore can be deleted.
- **Old primaries aren't rejoined** after a failover: they're replaced with a fresh replica.
- **Credentials are test-only:** `postgres`/`postgres` for Postgres, and `minioadmin`/`minioadmin`
  for MinIO.
