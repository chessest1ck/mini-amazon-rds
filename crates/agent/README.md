# minirds-agent

The host agent. One runs on every host (`host1`, `host2`, `host3` in compose). It starts and
stops the Postgres containers on its host, reports what they are doing, and keeps them safe
during failures. The controller decides what should exist. The agent makes it real on its own
machine.

- [The story in one minute](#the-story-in-one-minute)
- [Run it](#run-it)
- [A tour of the agent](#a-tour-of-the-agent)
  1. [Waking up](#1-waking-up-mainrs)
  2. ["I'm alive": the lease](#2-im-alive-the-lease-heartbeatrs)
  3. ["Here's what I see": status](#3-heres-what-i-see-status-statusrs)
  4. ["Do what the controller says": commands](#4-do-what-the-controller-says-commands-commandsrs-runtimers)
  5. [Failover: promote and repoint](#5-failover-promote-and-repoint-rolesrs)
  6. [Fencing: lock a stale primary](#6-fencing-lock-a-stale-primary-fencers)
  7. [Self-fencing: lock yourself when etcd is gone](#7-self-fencing-lock-yourself-when-etcd-is-gone-selffencers)
  8. [Restart safety: remember what was locked](#8-restart-safety-remember-what-was-locked)
  9. [Sync mode](#9-sync-mode-syncrs-pgconfrs)
  10. [Clean delete and orphan cleanup](#10-clean-delete-and-orphan-cleanup-cleanuprs)
  11. [Dropping a removed replica's slot](#11-dropping-a-removed-replicas-slot-slotsrs)
  12. [Surviving a network cut](#12-surviving-a-network-cut-heartbeatrs)
  13. [Shared timings](#13-shared-timings-commontiming)
  14. [Backups](#14-backups-backupsrs)
- [All the timings in one place](#all-the-timings-in-one-place)
- [Testing](#testing)

## The story in one minute

Think of the system as a small restaurant chain.

- **etcd** is the shared whiteboard in the back office. Nobody talks to anybody directly.
  Everyone reads and writes notes on the whiteboard.
- **The controller** is the manager. It writes orders on the whiteboard.
- **The agent** is the shift lead in each kitchen. It reads the orders for its own kitchen,
  starts and stops the cooks, and writes back what it sees.
- **Postgres** is the cook. One is the **primary**, the only one that takes writes. The others
  are **replicas**, copies that follow its diary (the WAL).

The agent never takes a call from the controller. It only reads and writes these etcd keys:

| Key | The agent | What it means |
|---|---|---|
| `/minirds/hosts/{host}` | writes, on a 5 s lease | "this host is alive" |
| `/minirds/commands/{host}/{instance}` | reads (watches) | the controller's order for one instance: run as primary, run as replica of X, stop, or destroy |
| `/minirds/clusters/{c}/topology` | reads | who the primary is, the epoch, the members, the sync names |
| `/minirds/clusters/{c}/status/{instance}` | writes every second, deletes on Destroy | role, reachable, LSNs, epoch seen, upstream |
| `/minirds/clusters/{c}/backups` | writes | the cluster's backup list |
| `/minirds/clusters/{c}/backup_request` | reads | "take a backup now" from the API |

The **epoch** is the cluster's "term number". Every failover adds 1. A primary from an older
epoch is stale and must not take writes.

## Run it

Normally it runs in compose as `host1`, `host2` and `host3`, each with the Docker socket mounted:

```sh
docker compose -f deploy/docker-compose.yml up -d --build
docker compose -f deploy/docker-compose.yml logs -f host1
```

To run one by hand (Docker, the `minirds` network, the `minirds/postgres:17` image and etcd must
exist):

```sh
MINIRDS_HOST=host1 MINIRDS_ETCD=http://127.0.0.1:2379 cargo run -p minirds-agent
```

| Variable | Default | Meaning |
|---|---|---|
| `MINIRDS_HOST` | (required) | This host's id, e.g. `host1` |
| `MINIRDS_ETCD` | `http://127.0.0.1:2379` | Comma-separated etcd endpoints |
| `MINIRDS_AGENT_URL` | `http://{host}:7000` | Stored in the host key. Nothing calls it, since commands go through etcd |
| `MINIRDS_BACKUP_INTERVAL_SECS` | `3600` | Time between scheduled backups |
| `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY`, `AWS_ENDPOINT` | | Passed on to every Postgres container so WAL-G can reach MinIO |
| `RUST_LOG` | `info` | Log filter (`debug` shows more) |

## A tour of the agent

Each stop says what the feature is for, in plain words, where the code is, and which script
shows it working. The test scripts check a feature and print `PASSED`. The demo scripts show
it step by step for an audience. Run them all from the repository root with the stack up.

### 1. Waking up (`main.rs`)

When the agent starts, it reads its settings, connects to etcd and Docker, and does two
"remember" jobs before anything else (stops 8 and 3 explain why). Then it starts **eight loops**
that run side by side, forever:

| Loop | Every | File | Job |
|---|---|---|---|
| lease | 1.5 s | `heartbeat.rs` | "I'm alive" |
| status | 1 s | `status.rs` | "here's what I see" |
| commands | on change, or 2 s | `commands.rs` | "do what the controller says" |
| fence | 1 s | `fence.rs` | lock stale primaries |
| self-fence | 1 s | `selffence.rs` | lock my own primaries if I lose etcd |
| sync | 2 s | `sync.rs` | keep each primary's sync setting right |
| cleanup | 5 s | `cleanup.rs` | clear away leftovers from deleted clusters |
| backups | 5 s | `backups.rs` | back up my primaries |

Each loop handles its own errors: a failed round is logged and tried again next time, and one
bad instance never stops the others. The agent only exits on Ctrl+C or `docker stop`.

### 2. "I'm alive": the lease (`heartbeat.rs`)

**The idea.** A parking meter. The agent puts `/minirds/hosts/{host}` in etcd on a 5-second
lease and feeds the meter every 1.5 s. If the agent or its machine dies, nobody feeds it, and
etcd deletes the key by itself about 5 s later. That is how the controller learns a host is gone.
Its Postgres keeps running, because only the agent died.

The loop also records **when etcd last confirmed the lease** (`LastRenewed`). Self-fencing
(stop 7) reads that.

Shown by: `scripts/demo_01_lease.sh`. Test: `cargo test -p minirds-agent --test heartbeat_it -- --ignored`.

### 3. "Here's what I see": status (`status.rs`)

**The idea.** A report card every second. For each Postgres container on this host, the agent
asks Postgres how it is doing and writes the answer to `/minirds/clusters/{c}/status/{instance}`:

- `role`: `primary`, `replica`, `fenced` (a primary we locked), `stopped` (container stopped) or
  `unknown` (running but Postgres didn't answer within 1 s)
- `db_reachable`, `receive_lsn`, `replay_lsn`, `timeline`: how far along the diary it is. If
  Postgres doesn't answer, the last known values are kept, because failover needs each
  replica's last position to pick the best one.
- `epoch_seen`: the newest epoch the controller told this instance about. The controller only
  calls a member healthy once this shows the current epoch.
- `upstream`: which primary a replica follows.

The status key has **no lease** on purpose, so a replica's last LSN survives its agent
restarting. The agent only reports instances that still have a command and aren't being
destroyed, so a leftover container can't bring back keys the controller removed.

Shown by: `scripts/demo_02_status.sh`.

### 4. "Do what the controller says": commands (`commands.rs`, `runtime.rs`)

**The idea.** The order slip. The controller writes one `AgentCommand` per instance to
`/minirds/commands/{host}/{instance}`. The agent **watches** that folder, and also re-reads
everything every 2 s in case it missed a change. For each command it makes the container match:

| Command | What the agent does |
|---|---|
| `Run { role: primary }` | Make sure the container exists and runs with `MINIRDS_ROLE=primary` |
| `Run { role: replica, upstream }` | Same, with `MINIRDS_ROLE=replica` and `MINIRDS_UPSTREAM` |
| `Run { role: primary, restore }` | Same, with `MINIRDS_ROLE=restore` and the backup to restore from |
| `Stop` | `docker stop`, keep the disk |
| `Destroy` | Remove the container **and its disk**, drop its slot (stop 11), then delete its status key |

Every step is **safe to repeat**: starting a running container or removing a missing one does
nothing. That's why the 2 s re-check is harmless, and it also means a Postgres that crashed or
was stopped by hand gets started again within about 2 s.

`runtime.rs` is the Docker side (create, start, stop, remove, list, exec), through the Docker
API. Every container is labelled with its host, cluster and instance, and has its own volume
`minirds-{instance}`. All containers use one image, `minirds/postgres:17`.

Shown by: `scripts/demo_03_commands.sh`. Test: `cargo test -p minirds-agent --test runtime_it -- --ignored`.

### 5. Failover: promote and repoint (`roles.rs`)

**The idea.** After a failover, the containers are already running, so "make sure it runs"
changes nothing. The agent has to compare what the controller wants with what Postgres actually
is, and fix the difference. This runs as part of every `Run` command:

| The controller wants | Postgres is | Fix |
|---|---|---|
| primary | a replica | **Promote** (`pg_promote`) |
| replica of X | a replica following Y | **Repoint**: create our slot on X, then set `primary_slot_name` and `primary_conninfo` and reload. No restart |
| primary, while restoring | a replica replaying backups | Nothing. It promotes itself when it reaches its target time |
| replica | a primary | Nothing. Postgres can't turn a primary back into a copy in place, so the controller replaces old primaries instead |

Shown by: `scripts/demo_06_failover.sh`. Tests: `scripts/test_failover.sh` (fakes the
controller's failover writes) and `scripts/test_real_failover.sh` (a whole host dies).

### 6. Fencing: lock a stale primary (`fence.rs`)

**The idea.** Two cooks both think they're in charge. After a failover, the old primary may come
back (its host was cut off, or its agent restarted) still thinking it's the boss. Two writers
would split the data (split brain). Every second the agent compares each local primary with the
topology. It fences one when:

- the topology names **another** primary, or
- the topology names **no** primary (a failover is in progress) and this instance hasn't seen
  the current epoch. The replica being promoted was just told the new epoch, so it's left alone.

**Fencing** means: set `default_transaction_read_only = on`, reload, and disconnect every client.
The status then reports `fenced`. The proxy is the first wall; this is the second.

Shown by: `scripts/demo_04_fence.sh`.

### 7. Self-fencing: lock yourself when etcd is gone (`selffence.rs`)

**The idea.** A cook who loses contact with the office stops taking orders. A host cut off from
etcd can't see that someone else became primary, so stop 6 can't help. If the lease hasn't been
renewed for **4 s**, the agent locks its own primaries. That is before the 5 s lease runs out,
so it happens before the controller could start a failover. It only uses Docker and Postgres
for this, never etcd, because etcd is what it can't reach.

When etcd answers again, an instance it locked this way is unlocked **only if** the topology
still names it primary for an epoch it has seen. Otherwise it stays locked and stop 6 takes over.

Shown by: `scripts/demo_05_self_fence.sh`. Test: `scripts/test_self_fence.sh`.

### 8. Restart safety: remember what was locked

**The idea.** The agent's memory is lost on restart, but the database isn't. Two things are read
back at startup:

- **Epochs** (`seed_epoch_seen` in `status.rs`): for each local instance the topology names as
  primary, remember its epoch. Without this, a restarted agent would think its rightful primary
  is at epoch 0, and fencing would lock it.
- **Locks** (`find_locked_primaries` in `selffence.rs`): the read-only lock is written to disk by
  `ALTER SYSTEM`, so a primary can still be locked after the agent restarts. The agent asks
  Postgres which primaries are read-only and treats them as "locked by me". The self-fence loop
  then unlocks the ones that are still the rightful primary, and the rest stay locked.

Shown by: `scripts/demo_10_restart_safety.sh`. Test: `scripts/test_remember_fence.sh`.

### 9. Sync mode (`sync.rs`, `pgconf.rs`)

**The idea.** In async mode the primary says "saved!" as soon as the write is in its own diary.
If it dies a moment later, the replicas may not have it. In sync mode the primary waits until at
least one replica has it on disk.

Postgres does this with one setting, `synchronous_standby_names`. Every 2 s the agent checks
each local primary that the topology still names as primary and sets it to:

- `''` (don't wait) in async mode, or in sync mode with no replicas left,
- `ANY 1 ("orders-1","orders-2")` in sync mode, using `topology.sync_names` when the controller
  fills it in, and otherwise every other member.

It reads the current value first and only reloads when it differs.

Shown by: `scripts/demo_07_sync.sh`.

### 10. Clean delete and orphan cleanup (`cleanup.rs`)

**The idea.** Deleting a cluster should leave nothing behind. On `Destroy` the agent removes the
container and its disk, then deletes the status key. The controller removes the cluster's keys
once every status key is gone.

But if a host was down during the delete, it never saw the `Destroy`. When it comes back, the
old container and its old data are still there, and a new cluster with the same name could pick
them up. So every 5 s the agent looks for **orphans**: local containers whose cluster has no
topology and no command for them. One that stays an orphan for **30 s in a row** is removed
(the wait protects a live database from a short etcd blip). The agent also forgets the epoch it
had seen for it, so a new cluster with the same name, starting again at epoch 1, can become
available.

Shown by: `scripts/demo_08_clean_delete.sh`.

### 11. Dropping a removed replica's slot (`slots.rs`)

**The idea.** Each replica has a bookmark on its primary, the slot `slot_<instance>`, that makes
the primary keep its diary pages until that replica has read them. When the controller replaces
a replica, the bookmark would stay forever and the primary would keep piling up WAL for a reader
that never comes back.

So on `Destroy`, after removing the container, the agent drops that slot on the current primary,
and **only then** deletes the status key. If the primary can't be reached, it stops there: the
status key stays, the controller keeps the `Destroy`, and the agent tries again 2 s later. There
is nothing to drop when the whole cluster is deleted, during a half-done failover, for the
primary itself, or for an instance that is still a member.

Shown by: `scripts/demo_09_drop_slot.sh`. Test: `scripts/test_drop_slot.sh`.

### 12. Surviving a network cut (`heartbeat.rs`)

**The idea.** After the network comes back, the agent must register again by itself. Before
this fix, an etcd call made during the cut could wait forever on a dead connection, and only a
restart brought the host back. Now:

- every etcd call in the lease loop gives up after **2 s**,
- the connection sends keep-alive pings, so a dead line is noticed within about 4 s,
- every time the lease is lost, the loop opens a **brand-new** connection instead of reusing
  the old one.

Shown by: `scripts/demo_11_partition.sh`. Test: `scripts/test_etcd_reconnect.sh`.

### 13. Shared timings (`common::timing`)

**The idea.** The agent and the controller must agree on the clock. If the agent reported every
3 s but the controller called a status stale after 2 s, healthy hosts would look dead. So the
numbers both sides depend on live in one place, `crates/common/src/timing.rs`:

| Constant | Value | Agent uses it for | Controller uses it for |
|---|---|---|---|
| `HOST_LEASE_TTL_SECS` | 5 | the host key's lease | knowing when a host key will vanish |
| `STATUS_REPORT_EVERY` | 1 s | the status loop | |
| `STATUS_STALE_AFTER` | 5 s | | calling a status stale |

Their unit tests check that a few missed reports don't make a status stale, and that "stale"
matches the lease.

Shown by: `scripts/demo_12_timings.sh`.

### 14. Backups (`backups.rs`)

**The idea.** Every Postgres archives its diary to MinIO with WAL-G on its own. The agent adds
full snapshots (base backups). Every 5 s it looks at each local primary that is running,
reachable, not replaying and not fenced, and runs `wal-g backup-push` when one is due:

- the cluster has no backup yet,
- someone asked for one through the API (`backup_request`), or
- the last one is older than `MINIRDS_BACKUP_INTERVAL_SECS` (default 1 hour).

After a backup it stores the list from `wal-g backup-list` in `/minirds/clusters/{c}/backups`
for the API to serve. A failed backup waits at least 30 s before the next try. Backups run one
at a time, so two backups of one instance never overlap.

Test: `scripts/test_backup_restore.sh`.

## All the timings in one place

| What | Value | Where |
|---|---|---|
| Host lease | 5 s | `common::timing::HOST_LEASE_TTL_SECS` |
| Lease renewal | every 1.5 s | `heartbeat::KEEPALIVE_EVERY` |
| One etcd call in the lease loop | gives up after 2 s | `heartbeat.rs` |
| Status report | every 1 s | `common::timing::STATUS_REPORT_EVERY` |
| One Postgres probe | gives up after 1 s | `status.rs` |
| Command re-check | every 2 s, plus on every change | `commands::RESYNC_EVERY` |
| Fence check | every 1 s | `fence::CHECK_EVERY` |
| Self-fence | after 4 s without a renewal | `selffence::SELF_FENCE_AFTER` |
| Sync setting check | every 2 s | `sync::CHECK_EVERY` |
| Orphan check | every 5 s, removed after 30 s | `cleanup::CHECK_EVERY`, `cleanup::GRACE` |
| Backup check | every 5 s, retry 30 s after a failure | `backups.rs` |

## Testing

Unit tests (no Docker). Every rule above that decides something (`must_fence`, `may_unfence`,
`role_fix`, `plan_command`, `slot_to_drop`, `orphans_to_remove`, `backup_due`, ...) is a pure
function with its own tests:

```sh
cargo test -p minirds-agent
```

Integration tests (`#[ignore]`):

```sh
docker compose -f deploy/docker-compose.yml up -d etcd1 etcd2 etcd3
cargo test -p minirds-agent --test heartbeat_it -- --ignored     # needs etcd
cargo test -p minirds-agent --test runtime_it -- --ignored       # needs Docker, the minirds network and image
```

End-to-end scripts (whole stack up; each cleans up after itself):

| Script | Checks |
|---|---|
| `scripts/test_failover.sh` | Promote and repoint, with the controller's failover writes faked |
| `scripts/test_real_failover.sh` | A whole host dies: failover, then the old primary is replaced |
| `scripts/test_self_fence.sh` | An agent cut off from etcd locks its primary, and unlocks it after |
| `scripts/test_remember_fence.sh` | A self-fenced primary is unlocked after its agent restarts |
| `scripts/test_drop_slot.sh` | A replaced replica's slot is dropped on the primary |
| `scripts/test_etcd_reconnect.sh` | An agent registers again after a network cut, 3 times |
| `scripts/test_backup_restore.sh` | Automatic and requested backups, and restoring them |

Demos, one per stop of the tour: `scripts/demo_01_lease.sh` to `scripts/demo_12_timings.sh`
(they share `scripts/demo_lib.sh`), and `scripts/demo_full.sh` for the whole system end to end.
They work with the bash that ships with macOS.
