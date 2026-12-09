# Evaluation

This document reports fault-injection experiments on mini-RDS. All numbers come from the CSV files in `results/`. The tables were made with `python3 scripts/experiments/summarize.py results/*.csv`; a few extra figures (ranges, medians over groups, counts per column) were computed from the same CSVs.

## Setup

- Machine: Apple Mac15,3, 8 CPUs, 16 GiB RAM, macOS 15.7.9.
- Docker engine 29.9.2. Everything runs on this one machine.
- Stack (`deploy/docker-compose.yml`): 3 etcd nodes, 3 host agents, 2 controllers, 1 proxy, 1 MinIO.
- Each test cluster has 1 primary and 2 replicas.
- Host lease TTL 5 s, host status every 1 s (the TTL was changed temporarily for the tuning runs, see below).
- Writer: `minirds-check write` through the proxy writer port. It does one autocommit insert at a time for 60 s.

## Method

One run (`scripts/experiments/run.sh <fault> <mode> <runs>`):

1. Create a new cluster (new name every run) and wait for phase `available`.
2. t=0: start the writer. It records every acknowledged insert.
3. t=20 s: inject the fault into the primary (`kill`, `pause` for 10 s, or `partition`).
4. t=40 s: heal. If a host agent is no longer registered in etcd, the script restarts it and counts it (`agent_restarted`).
5. t=60 s: the writer stops. Wait for the cluster to be `available`, wait 5 s, then run `minirds-check verify`.
6. Delete the cluster.

Definitions:

- `failover_ms`: time from the fault until etcd shows a higher epoch, a primary, and phase `available` (polled every 200 ms). Empty if that never happens.
- `max_unavailable_ms`: the longest gap between successful writes, from the verifier.
- `lost`: acknowledged writes that are missing after the run.
- `unknown_present`: inserts that timed out (no ack) but are present afterwards. These are not losses.
- `split_brain`: 1 if more than one running member is a writable primary after the run (not in recovery, not read-only). `writable` is that count.
- p50 and p99: write latency in ms.

## Summary

Six cells, 10 runs each. Medians; p95 for failover in brackets.

| Fault | Mode | Failovers | failover_ms | max_unavailable_ms | Lost | Split brain | p50 ms | p99 ms | Agent restarts |
|---|---|---|---|---|---|---|---|---|---|
| kill | async | 0/10 | - | 1768 | 0 | 0 | 0.37 | 1.26 | 1 |
| kill | sync | 0/10 | - | 5022 | 0 | 0 | 0.52 | 1.58 | 0 |
| pause | async | 0/10 | - | 10665 | 0 | 0 | 0.38 | 1.05 | 1 |
| pause | sync | 0/10 | - | 10633 | 0 | 0 | 0.51 | 1.39 | 0 |
| partition | async | 10/10 | 23922 (24224) | 20356 | 0 | 0 | 0.37 | 1.00 | 9 |
| partition | sync | 10/10 | 23953 (24425) | 20537 | 0 | 0 | 0.53 | 1.32 | 9 |

Pass criteria, all met:

- `split_brain` is 0 in all 60 runs.
- `lost` is 0 in all 60 matrix runs, sync and async.
- No failover in any pause run.

## Async vs sync

- Loss: none in either mode in the matrix. (Async can lose writes in principle; see the TTL 3 s result below.)
- Latency: the median p50 over the 30 async matrix runs is 0.37 ms and over the 30 sync runs 0.52 ms. Sync costs about 0.15 ms per write, because the commit waits for a replica. p99 is also higher with sync (1.0 to 1.3 ms async, 1.3 to 1.6 ms sync).
- Failover time and write gap for partitions are the same in both modes (about 24 s and 20 s medians).

## Pause (false failovers?)

The primary is frozen for 10 s. No run failed over (0/20). The write gap is about the pause length (10.2 to 11.2 s in all 20 runs). The pause is shorter than detection time (5 s lease plus direct database health checks), so the controller correctly does nothing.

`unknown_present` is 1 in all 20 pause runs. The insert that was in flight during the pause times out at the client, but commits after the unpause. It is not a loss.

## Partition (failover time, split brain)

The primary's container is disconnected from the Docker network at t=20 s and reconnected at t=40 s.

| Cell | failover_ms range | max_unavailable_ms range | Lost | Split brain |
|---|---|---|---|---|
| partition async | 20.2 to 24.2 s | 15.6 to 21.0 s | 0 | 0 |
| partition sync | 20.1 to 24.4 s | 15.6 to 20.9 s | 0 | 0 |

- Failover happened in 20/20 runs. split_brain is 0 in 20/20 after heal.
- Write gaps are bimodal (observed). In the 20 runs, 7 gaps are between 15.6 and 16.3 s and 13 are between 20.3 and 21.0 s. The failover time follows the same pattern: about 20.1 to 20.7 s or about 23.7 to 24.4 s. Cause unknown; it may be the phase of the reconcile or detection timer relative to the fault.
- `failover_ms` is larger than `max_unavailable_ms` by about 4 s. Writes resume as soon as the proxy sees the new primary. `failover_ms` waits until the cluster reaches phase `available`.
- Sync partition runs show `unknown_present` in 4 of 10 runs (in-flight inserts that timed out and committed). Async partition runs show 0.

## Kill (crash, same host)

`docker kill` of the Postgres container never causes a failover (0/20). The host agent restarts the same Postgres on the same host in about 1 to 2 s, with no controller involvement. So this is the "crash, same host" case, not a host failure.

| Mode | max_unavailable_ms range | median | unknown_present runs |
|---|---|---|---|
| async | 1.3 to 2.5 s | 1.8 s | 2 of 10 |
| sync | 5.01 to 5.03 s | 5.02 s | 5 of 10 |

Sync is always about 5.02 s. 5 s is the checker's per-operation timeout (`OP_TIMEOUT` in `crates/checker/src/runner.rs`). Likely cause (not proven): after the restart, the in-flight synchronous commit waits for a standby to re-attach and acknowledge, and the checker gives up at 5 s. Those inserts show up as `unknown_present`. So the sync gap is probably capped by the checker, not by the database.

## TTL tuning

Partition, async, 5 runs each, with the host lease TTL changed temporarily. The TTL change was reverted afterwards. The 5 s row is the matrix (10 runs).

| TTL | Runs | Failovers | failover_ms (median) | max_unavailable_ms (median) | Lost | Split brain |
|---|---|---|---|---|---|---|
| 3 s | 5 | 5/5 | 20077 | 15752 | 1 | 0 |
| 5 s | 10 | 10/10 | 23922 | 20356 | 0 | 0 |
| 10 s | 5 | 2/5 | 24413 | 20546 | 0 | 0 |

- TTL 3 s: faster detection, with gaps of 15.6 to 16.2 s. But run 1 lost 1 acknowledged write. Async mode allows this: the promoted replica may lag behind the old primary when the primary is cut off. This is the cost of faster failover with async replication.
- TTL 10 s: 3 of 5 runs had no failover. The heal at t=40 s came before detection, so the old primary resumed after a gap of about 20.4 s (20.4 to 20.5 s in those three runs). In the 2 runs that did fail over, failover_ms was 24.4 to 24.5 s.
- TTL 5 s is a middle point: always fails over, no loss seen in 10 async runs.
- Only 5 runs per TTL, so the single loss at TTL 3 s shows that loss is possible, not how often it happens.

## Agent bugs found

Not fixed (agent code is out of scope for this task).

1. Hang after a partition heals. The host agent can hang forever on etcd: `lease_grant` and `put` have no timeout, and the etcd client has no keep-alive. The host stays unregistered. `run.sh` restarts such agents and counts them in `agent_restarted`. Count per cell: partition async 9/10, partition sync 9/10, TTL 3 s 5/5, TTL 10 s 5/5. It also occurred in 1 kill async run and 1 pause async run, and in 0 sync kill or pause runs.
2. Remembered epoch. Agents remember an instance's epoch by name. If a failed-over cluster is deleted and a new cluster is created with the same name, it sticks in `creating`. `run.sh` uses a new cluster name for every run to avoid this.

## Threats to validity

- Single machine: no real network latency, and all components share CPU and disk.
- Docker network disconnect is not a real network fault. It is clean and complete, with no partial loss, delay or asymmetry.
- Split brain is checked only after heal, not during the partition. A short overlap during the fault would not be seen. Fencing of the old primary is verified only by its end state.
- The harness restarts hung agents, which may shorten recovery compared to a real deployment. That happened in most partition runs.
- 10 runs per cell, 5 for the TTL tests. Rare events (such as loss in async mode) may be missed. Medians and p95 on 10 samples are rough.
- The write gaps are bimodal and the cause is not known, so the medians hide two clusters of values.
- One write client, one insert at a time. Behaviour under concurrent load is not tested.
