//! The reconcile loop: read what is stored, plan each cluster, apply the plan, and judge the
//! health of running members.
//!
//! Only the leader controller reconciles; see `leader`. A follower wakes up and does nothing.
//!
//! Design: level-triggered. Every wake-up (a watch event or the 5 s tick) re-reads all
//! clusters and their instance statuses. The watch only makes the loop react sooner;
//! the timer means a missed watch event is caught on the next tick. Status reports do not
//! wake the loop: agents rewrite them every second, so the tick reads them instead.

use std::collections::{HashMap, HashSet};
use std::ops::RangeInclusive;
use std::time::{Duration, Instant};

use common::health::Utc;
use common::{ClusterId, ClusterPhase, InstanceId, MemberHealth, Role, keys};
use etcd_client::{Client, WatchOptions, WatchResponse, WatchStream};
use tokio::sync::watch;
use tokio::time::MissedTickBehavior;
use tracing::{info, warn};

use crate::detect::{self, FailureTracker, MemberReport, PgProbe};
use crate::leader::Leadership;
use crate::plan::{FailoverEvent, ReplaceEvent, ReplaceReason, ScaleEvent};
use crate::replace::ReplaceTracker;
use crate::stuck::{self, FailoverClock};
use crate::{plan, store};

const TICK: Duration = Duration::from_secs(5);

enum Wake {
    Tick,
    Event,
    Leader,
    WatchBroken,
}

pub async fn run(
    client: Client,
    port_range: RangeInclusive<u16>,
    mut leader: watch::Receiver<Option<Leadership>>,
    failover_warn_after: Duration,
    replace_after: Duration,
) {
    let mut tick = tokio::time::interval(TICK);
    // After a slow pass, wait a full tick again instead of running the missed ones at once.
    tick.set_missed_tick_behavior(MissedTickBehavior::Delay);
    let mut watch: Option<WatchStream> = None;
    // Failure detection state. The tracker remembers unreachable streaks between passes.
    // `health` is this pass's verdict per cluster, kept for step 4 (failover) to read.
    let mut tracker = FailureTracker::default();
    let mut health: HashMap<ClusterId, Vec<MemberReport>> = HashMap::new();
    // How long each cluster has been failing over, to warn about a stuck one.
    let mut clock = FailoverClock::new(failover_warn_after);
    // How long each member's host has been gone or its database failed. A new leader starts
    // these again, which only delays a replacement.
    let mut replacer = ReplaceTracker::new(replace_after);

    loop {
        if watch.is_none() {
            watch = open_watch(&client).await;
        }

        let wake = match watch.as_mut() {
            Some(stream) => tokio::select! {
                _ = tick.tick() => Wake::Tick,
                // Reconcile at once on becoming leader instead of waiting for the tick.
                _ = leadership_changed(&mut leader) => Wake::Leader,
                msg = stream.message() => match msg {
                    Ok(Some(resp)) if wakes_loop(&resp) => Wake::Event,
                    Ok(Some(_)) => continue,
                    Ok(None) => { warn!("watch stream ended"); Wake::WatchBroken }
                    Err(e) => { warn!("watch error: {e}"); Wake::WatchBroken }
                },
            },
            None => {
                tokio::select! {
                    _ = tick.tick() => Wake::Tick,
                    _ = leadership_changed(&mut leader) => Wake::Leader,
                }
            }
        };

        if let Wake::WatchBroken = wake {
            // Re-created at the top of the next loop. The timer keeps us going meanwhile.
            watch = None;
        }

        let leadership = leader.borrow().clone();
        let Some(leadership) = leadership else {
            // A follower does not detect, plan or write. When it becomes leader it starts
            // with empty failure streaks, which only delays a failover by about FAIL_AFTER.
            tracker = FailureTracker::default();
            health.clear();
            // Also reset, so a new leader counts a failover's wait from its own first pass.
            clock = FailoverClock::new(failover_warn_after);
            replacer = ReplaceTracker::new(replace_after);
            continue;
        };
        reconcile_all(
            &client,
            &port_range,
            &leadership,
            &PgProbe,
            &mut tracker,
            &mut health,
            &mut clock,
            &mut replacer,
        )
        .await;
    }
}

/// Resolves when leadership changes. Never resolves if the election task has gone away, so
/// the loop falls back to the timer instead of spinning.
async fn leadership_changed(leader: &mut watch::Receiver<Option<Leadership>>) {
    if leader.changed().await.is_err() {
        std::future::pending::<()>().await;
    }
}

/// Whether a watch message is a reason to reconcile now.
fn wakes_loop(resp: &WatchResponse) -> bool {
    resp.events()
        .iter()
        .filter_map(|event| event.kv())
        .any(|kv| kv.key_str().is_ok_and(is_wake_key))
}

/// True for any cluster key except a status report or a backup key: neither changes what
/// the controller has to decide.
fn is_wake_key(key: &str) -> bool {
    keys::cluster_of(key).is_some_and(|c| {
        !key.starts_with(&keys::status_prefix(c))
            && key != keys::backups(c)
            && key != keys::backup_request(c)
    })
}

async fn open_watch(client: &Client) -> Option<WatchStream> {
    let mut watch_client = client.watch_client();
    match watch_client
        .watch(
            keys::CLUSTERS_PREFIX,
            Some(WatchOptions::new().with_prefix()),
        )
        .await
    {
        Ok(stream) => {
            info!(prefix = keys::CLUSTERS_PREFIX, "watching for changes");
            Some(stream)
        }
        Err(e) => {
            warn!("could not start watch: {e}");
            None
        }
    }
}

// The pass's in-memory state is passed in piece by piece, as the tests and the loop own it.
#[allow(clippy::too_many_arguments)]
async fn reconcile_all(
    client: &Client,
    port_range: &RangeInclusive<u16>,
    leadership: &Leadership,
    probe: &PgProbe,
    tracker: &mut FailureTracker,
    health: &mut HashMap<ClusterId, Vec<MemberReport>>,
    clock: &mut FailoverClock,
    replacer: &mut ReplaceTracker,
) {
    health.clear();
    let mut failing: HashSet<ClusterId> = HashSet::new();
    let mut watched: HashSet<InstanceId> = HashSet::new();
    let clusters = match store::list_clusters(client).await {
        Ok(c) => c,
        Err(e) => {
            warn!("reconcile: could not list clusters: {e}");
            return;
        }
    };
    // Read once per pass. A status key existing does not mean its host is alive.
    let live = match store::list_live_hosts(client).await {
        Ok(h) => h,
        Err(e) => {
            warn!("reconcile: could not list live hosts: {e}");
            return;
        }
    };
    let live_ids: HashSet<&str> = live.iter().map(|h| h.host.as_str()).collect();
    let commands = match store::list_all_commands(client).await {
        Ok(c) => c,
        Err(e) => {
            warn!("reconcile: could not list commands: {e}");
            return;
        }
    };

    // Ports held by any cluster, including ones being deleted. Grows as this pass assigns more.
    let mut used_ports: HashSet<u16> = clusters.iter().filter_map(|c| c.writer_port).collect();

    for rec in clusters {
        let id = rec.spec.id.clone();
        let statuses = match store::list_instance_status(client, &id).await {
            Ok(s) => s,
            Err(e) => {
                warn!(cluster = %id, "reconcile: could not read instance status: {e}");
                continue;
            }
        };

        let reachable = statuses
            .iter()
            .filter(|s| s.db_reachable && live_ids.contains(s.host.as_str()))
            .count();
        let primary = statuses
            .iter()
            .find(|s| s.role == Role::Primary)
            .map(|s| s.instance.as_str());

        info!(
            cluster = %id,
            phase = ?rec.phase,
            deleting = rec.spec.deleting,
            desired_replicas = rec.spec.replicas,
            actual_instances = statuses.len(),
            live_hosts = live.len(),
            reachable,
            primary = ?primary,
            "reconcile: desired vs actual"
        );

        let (topo, rev) = match store::get_topology(client, &id).await {
            Ok(Some(found)) => found,
            Ok(None) => {
                warn!(cluster = %id, "reconcile: spec has no topology; skipping");
                continue;
            }
            Err(e) => {
                warn!(cluster = %id, "reconcile: could not read topology: {e}");
                continue;
            }
        };

        // Failure detection. Only for a running cluster: members of a Creating cluster are
        // not up yet, and a deleting cluster is being stopped on purpose. It also runs while
        // failing over, because the new primary can fail before it is confirmed.
        let mut failed: HashSet<InstanceId> = HashSet::new();
        let mut replaceable: HashSet<InstanceId> = HashSet::new();
        let running = matches!(
            topo.phase,
            ClusterPhase::Available | ClusterPhase::FailingOver
        );
        if running && !rec.spec.deleting {
            let reports = detect::assess(
                probe,
                tracker,
                &topo.members,
                &statuses,
                &live_ids,
                Utc::now(),
                Instant::now(),
            )
            .await;
            for r in &reports {
                watched.insert(r.instance.clone());
                log_health(&id, r);
            }
            failed.extend(
                reports
                    .iter()
                    .filter(|r| r.health == MemberHealth::Failed)
                    .map(|r| r.instance.clone()),
            );
            replaceable = replacer.observe(Instant::now(), &topo.members, &live_ids, &reports);
            health.insert(id.clone(), reports);
        }

        // A cluster being deleted is no longer failing over, whatever its stored phase says.
        let phase = if rec.spec.deleting {
            ClusterPhase::Deleting
        } else {
            topo.phase
        };
        if phase == ClusterPhase::FailingOver {
            failing.insert(id.clone());
        }
        if let Some(waited) = clock.observe(&id, phase, Instant::now()) {
            let candidate = topo.primary.as_deref().unwrap_or("none");
            warn!(
                cluster = %id,
                candidate,
                epoch = topo.epoch,
                waited_secs = waited.as_secs(),
                candidate_status = %stuck::describe_candidate(&statuses, candidate),
                "failover: still waiting for the candidate to become primary"
            );
        }

        let free_port = plan::lowest_free_port(port_range, &used_ports);
        if free_port.is_none() && topo.writer_port == 0 && !rec.spec.deleting {
            warn!(cluster = %id, range = ?port_range, "reconcile: no free writer port");
        }
        let plan = plan::plan(
            &rec.spec,
            &topo,
            &statuses,
            &live,
            &commands,
            free_port,
            &failed,
            &replaceable,
        );
        // With no candidate nothing changes, so say so on every pass until one appears.
        if let Some(FailoverEvent::NoCandidate { primary }) = &plan.failover {
            warn!(
                cluster = %id,
                %primary,
                "failover: the primary failed but no replica can take over; trying again"
            );
        }
        // Nothing changes without a free host, so say so on every pass until one appears.
        if let Some(ReplaceEvent::NoHost { old }) = &plan.replace {
            warn!(cluster = %id, %old, "replace: no host to replace {old}");
        }
        if let Some(ScaleEvent::NoHost { want, have }) = &plan.scale {
            warn!(cluster = %id, want, have, "scale: no free host to add a member");
        }
        if plan.no_standby {
            warn!(
                cluster = %id,
                "sync cluster has no standby; writes will wait"
            );
        }
        if !plan.changed {
            continue;
        }
        match store::apply_plan(client, &id, rev, leadership, &plan).await {
            Ok(true) => {
                if plan.topology.writer_port != 0 {
                    used_ports.insert(plan.topology.writer_port);
                }
                info!(
                    cluster = %id,
                    phase = ?plan.topology.phase,
                    writer_port = plan.topology.writer_port,
                    commands = plan.commands.len(),
                    deletes = plan.delete_keys.len(),
                    "reconcile: applied plan"
                );
                log_failover(&id, plan.failover.as_ref());
                log_replace(&id, plan.replace.as_ref());
                log_scale(&id, plan.scale.as_ref());
            }
            // The topology changed after we read it, or we are no longer the leader. The
            // next tick plans again from fresh data, or does nothing if we are a follower.
            Ok(false) => info!(
                cluster = %id,
                "reconcile: topology or leadership changed; retrying next tick"
            ),
            Err(e) => warn!(cluster = %id, "reconcile: could not apply plan: {e}"),
        }
    }
    // Drop streaks for instances that are gone or no longer watched.
    tracker.retain(&watched);
    replacer.retain(&watched);
    clock.retain(&failing);
}

/// Log a failover decision once it has been written.
fn log_failover(cluster: &str, event: Option<&FailoverEvent>) {
    match event {
        Some(FailoverEvent::Started(p)) | Some(FailoverEvent::Switched(p)) => {
            let what = match event {
                Some(FailoverEvent::Switched(_)) => "failover: candidate failed, chose another",
                _ => "failover: started",
            };
            info!(
                cluster,
                old_primary = %p.from,
                candidate = %p.to,
                receive_lsn = p.receive_lsn,
                epoch = p.epoch,
                "{what}"
            );
            if p.sync_fallback {
                warn!(
                    cluster,
                    candidate = %p.to,
                    "failover: no replica in sync_names could be used; acknowledged writes may be lost"
                );
            }
        }
        Some(FailoverEvent::Completed { primary }) => {
            info!(cluster, %primary, "failover: completed, the new primary is running");
        }
        Some(FailoverEvent::NoCandidate { .. }) | None => {}
    }
}

/// Log a replacement once it has been written.
fn log_replace(cluster: &str, event: Option<&ReplaceEvent>) {
    if let Some(ReplaceEvent::Replaced {
        old,
        new,
        host,
        reason,
        ..
    }) = event
    {
        let why = match reason {
            ReplaceReason::Retired => "it was retired",
            ReplaceReason::Unhealthy => "its host or database has been gone too long",
        };
        info!(cluster, %old, %new, %host, why, "replace: replacing a member; the old one is destroyed");
    }
}

/// Log a scaling step once it has been written.
fn log_scale(cluster: &str, event: Option<&ScaleEvent>) {
    match event {
        Some(ScaleEvent::Added { instance, host }) => {
            info!(cluster, %instance, %host, "scale: adding a replica");
        }
        Some(ScaleEvent::Removed { instance, host }) => {
            info!(cluster, %instance, %host, "scale: removing a replica; it is destroyed");
        }
        Some(ScaleEvent::NoHost { .. }) | None => {}
    }
}

fn log_health(cluster: &str, r: &MemberReport) {
    let (cluster, instance, host, health) = (cluster, &r.instance, &r.host, r.health);
    match r.health {
        MemberHealth::Healthy => {
            info!(cluster, %instance, %host, ?health, "detect: member healthy")
        }
        MemberHealth::Suspect => warn!(
            cluster, %instance, %host, ?health,
            "detect: status missing or stale, but the database answers; the agent may be stuck"
        ),
        MemberHealth::AgentLost => warn!(
            cluster, %instance, %host, ?health,
            "detect: host lease gone, but the database answers; not a failure"
        ),
        MemberHealth::Unreachable => warn!(
            cluster, %instance, %host, ?health,
            "detect: database not answering; failed if this continues"
        ),
        MemberHealth::Failed => warn!(
            cluster, %instance, %host, ?health,
            "detect: member FAILED, database unreachable past the grace period"
        ),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn status_reports_do_not_wake_the_loop() {
        assert!(!is_wake_key(&keys::status("orders", "orders-0")));
        assert!(is_wake_key(&keys::spec("orders")));
        assert!(is_wake_key(&keys::topology("orders")));
        assert!(!is_wake_key(&keys::backups("orders")));
        assert!(!is_wake_key(&keys::backup_request("orders")));
        // A cluster that happens to be called "status" still wakes the loop.
        assert!(is_wake_key(&keys::spec("status")));
    }
}
