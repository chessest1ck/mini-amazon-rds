//! Cleaning up leftovers from deleted clusters.
//!
//! Normally the controller sends Destroy for every member when a cluster is
//! deleted. But if this host was down at that moment, it never saw the
//! Destroy: when it comes back, the cluster's keys are already gone and the old
//! container (with its old data) is still here. If a cluster with the same
//! name were created later, that old data could come back.
//!
//! So the agent removes a local container when its cluster has no topology
//! and the controller has no command for it, for 30 seconds in a row. The
//! wait protects against a short etcd blip making a live database look orphaned.

use std::collections::{HashMap, HashSet};
use std::time::{Duration, Instant};

use anyhow::Result;
use common::{HostId, InstanceId, keys};
use etcd_client::Client;
use tracing::{info, warn};

use crate::commands::list_commands;
use crate::runtime::Runtime;
use crate::status::{EpochSeen, cluster_of_instance};

/// How long a container must look orphaned before we remove it.
pub const GRACE: Duration = Duration::from_secs(30);
/// How often we look for orphans.
pub const CHECK_EVERY: Duration = Duration::from_secs(5);

/// Given the instances that look orphaned right now, return the ones that have
/// looked orphaned for at least `grace`. `first_seen` remembers when each one
/// started looking orphaned; an instance that stops looking orphaned is forgotten,
/// so its 30 s start again from zero. Pure (no I/O), so it is easy to test.
pub fn orphans_to_remove(
    orphaned_now: &HashSet<InstanceId>,
    first_seen: &mut HashMap<InstanceId, Instant>,
    now: Instant,
    grace: Duration,
) -> Vec<InstanceId> {
    first_seen.retain(|i, _| orphaned_now.contains(i));
    let mut ready = Vec::new();
    for i in orphaned_now {
        let since = *first_seen.entry(i.clone()).or_insert(now);
        if now.duration_since(since) >= grace {
            ready.push(i.clone());
        }
    }
    ready.sort();
    ready
}

/// Check every 5 s, forever. A failed round is logged and does not count
/// towards anyone's 30 s.
pub async fn run_cleanup_loop(mut client: Client, rt: Runtime, host: HostId, epoch_seen: EpochSeen) {
    let mut first_seen = HashMap::new();
    let mut tick = tokio::time::interval(CHECK_EVERY);
    loop {
        tick.tick().await;
        if let Err(e) = cleanup_once(&mut client, &rt, &host, &epoch_seen, &mut first_seen).await {
            warn!(%host, error = %e, "orphan check failed");
            first_seen.clear();
        }
    }
}

/// One round: find orphans, remove the ones that have been orphaned long enough.
async fn cleanup_once(
    client: &mut Client,
    rt: &Runtime,
    host: &HostId,
    epoch_seen: &EpochSeen,
    first_seen: &mut HashMap<InstanceId, Instant>,
) -> Result<()> {
    let wanted: HashSet<InstanceId> = list_commands(client, host)
        .await?
        .into_iter()
        .map(|c| c.instance)
        .collect();

    let mut orphaned_now = HashSet::new();
    for (instance, _running) in rt.list_local(host).await? {
        if wanted.contains(&instance) {
            continue;
        }
        let Some(cluster) = cluster_of_instance(&instance) else { continue };
        // The cluster still exists: maybe the controller is about to write this
        // instance's command. Not an orphan, leave it alone.
        if !client.get(keys::topology(cluster), None).await?.kvs().is_empty() {
            continue;
        }
        orphaned_now.insert(instance);
    }

    for instance in orphans_to_remove(&orphaned_now, first_seen, Instant::now(), GRACE) {
        warn!(%instance, "leftover from a deleted cluster, removing it and its volume");
        rt.remove(&instance, true).await?;
        // Forget the epoch it had seen, like Destroy does. Otherwise a new
        // cluster with the same name (starting again at epoch 1) would report
        // the old, higher epoch and never become available.
        epoch_seen.lock().unwrap().remove(&instance);
        if let Some(cluster) = cluster_of_instance(&instance) {
            client.delete(keys::status(cluster, &instance), None).await?;
        }
        first_seen.remove(&instance);
        info!(%instance, "leftover removed");
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn set(names: &[&str]) -> HashSet<InstanceId> {
        names.iter().map(|s| s.to_string()).collect()
    }

    #[test]
    fn waits_for_the_grace_period() {
        let t0 = Instant::now();
        let mut seen = HashMap::new();
        let grace = Duration::from_secs(30);
        assert!(orphans_to_remove(&set(&["old-0"]), &mut seen, t0, grace).is_empty());
        assert!(orphans_to_remove(&set(&["old-0"]), &mut seen, t0 + Duration::from_secs(29), grace).is_empty());
        assert_eq!(orphans_to_remove(&set(&["old-0"]), &mut seen, t0 + grace, grace), vec!["old-0"]);
    }

    #[test]
    fn a_blip_restarts_the_clock() {
        let t0 = Instant::now();
        let mut seen = HashMap::new();
        let grace = Duration::from_secs(30);
        orphans_to_remove(&set(&["orders-0"]), &mut seen, t0, grace);
        // 20 s later the cluster is visible again: not an orphan, forgotten.
        orphans_to_remove(&set(&[]), &mut seen, t0 + Duration::from_secs(20), grace);
        // Orphaned again at 40 s: the 30 s count starts from here, not from t0.
        let at_40 = orphans_to_remove(&set(&["orders-0"]), &mut seen, t0 + Duration::from_secs(40), grace);
        assert!(at_40.is_empty());
    }
}
