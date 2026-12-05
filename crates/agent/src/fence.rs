//! Fencing: stop a stale primary from taking writes.
//!
//! After a failover the old primary may come back (its host was cut off, or
//! its agent restarted). It still thinks it is the primary and would happily
//! accept writes, so we'd have two writers (split brain). The agent compares
//! each local primary with the cluster's topology in etcd, and if the topology
//! says someone else is in charge now, it makes the old one read-only.

use std::collections::HashSet;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use anyhow::Result;
use common::pg;
use common::{HostId, InstanceId, Role, Topology, instance_addr, keys};
use etcd_client::Client;
use tracing::{info, warn};

use crate::runtime::Runtime;
use crate::status::{EpochSeen, cluster_of_instance, probe_instance, role_from_probe};

/// Local instances we already made read-only. The status loop reports them as
/// `Fenced`, and the fence loop doesn't kick their clients off again every second.
pub type Fenced = Arc<Mutex<HashSet<InstanceId>>>;

/// How often we compare local primaries with the topology.
pub const CHECK_EVERY: Duration = Duration::from_secs(1);

/// Should this local instance be fenced? Pure (no I/O), so it is easy to test.
///
/// - Only a running primary can be fenced. A replica can't take writes anyway.
/// - The topology names another primary: we are stale, fence.
/// - The topology names no primary (a failover is in the middle of promoting
///   someone): fence only if we haven't seen the current epoch. The candidate
///   being promoted was just told about the new epoch, so it is left alone.
pub fn must_fence(local: &InstanceId, local_role: Role, epoch_seen: u64, topo: &Topology) -> bool {
    if local_role != Role::Primary {
        return false;
    }
    match topo.primary.as_deref() {
        Some(primary) => primary != local.as_str(),
        None => epoch_seen < topo.epoch,
    }
}

/// Check every second, forever. A failed round is logged and retried next second.
pub async fn run_fence_loop(
    mut client: Client,
    rt: Runtime,
    host: HostId,
    epoch_seen: EpochSeen,
    fenced: Fenced,
) {
    let mut tick = tokio::time::interval(CHECK_EVERY);
    loop {
        tick.tick().await;
        if let Err(e) = fence_once(&mut client, &rt, &host, &epoch_seen, &fenced).await {
            warn!(%host, error = %e, "fence check failed");
        }
    }
}

/// One round: look at every running local instance and fence the stale primaries.
async fn fence_once(
    client: &mut Client,
    rt: &Runtime,
    host: &HostId,
    epoch_seen: &EpochSeen,
    fenced: &Fenced,
) -> Result<()> {
    let local = rt.list_local(host).await?;
    // Forget instances that no longer exist here (destroyed).
    fenced
        .lock()
        .unwrap()
        .retain(|i| local.iter().any(|(l, _)| l == i));

    for (instance, running) in local {
        if !running || fenced.lock().unwrap().contains(&instance) {
            continue;
        }
        // One bad instance must not stop us from checking the others.
        if let Err(e) = check_instance(client, &instance, epoch_seen, fenced).await {
            warn!(%instance, error = %e, "fence check failed for instance");
        }
    }
    Ok(())
}

/// Read this instance's topology, ask Postgres what it is, and fence it if needed.
async fn check_instance(
    client: &mut Client,
    instance: &InstanceId,
    epoch_seen: &EpochSeen,
    fenced: &Fenced,
) -> Result<()> {
    let Some(cluster) = cluster_of_instance(instance) else {
        return Ok(());
    };
    let resp = client.get(keys::topology(cluster), None).await?;
    // No topology: the cluster was deleted. Stopping it is the controller's job, not ours.
    let Some(kv) = resp.kvs().first() else {
        return Ok(());
    };
    let topo: Topology = serde_json::from_slice(kv.value())?;

    // Ask Postgres itself: a stale primary is one that is NOT in recovery.
    let Some(probe) = probe_instance(instance).await else {
        return Ok(());
    };
    let role = role_from_probe(true, Some(&probe));
    let seen = epoch_seen
        .lock()
        .unwrap()
        .get(instance)
        .copied()
        .unwrap_or(0);

    if must_fence(instance, role, seen, &topo) {
        warn!(%instance, epoch_seen = seen, topo_epoch = topo.epoch, primary = ?topo.primary, "stale primary, fencing");
        let c = pg::connect(&instance_addr(instance)).await?;
        pg::fence_read_only(&c).await?;
        fenced.lock().unwrap().insert(instance.clone());
        info!(%instance, "fenced: read-only, clients disconnected");
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use common::ClusterPhase;

    fn topo(primary: Option<&str>, epoch: u64) -> Topology {
        Topology {
            phase: ClusterPhase::Available,
            epoch,
            primary: primary.map(String::from),
            members: vec![],
            sync_names: vec![],
            writer_port: 6500,
            next_ordinal: 3,
        }
    }

    fn me() -> InstanceId {
        "orders-0".into()
    }

    #[test]
    fn fences_when_not_recorded_primary() {
        assert!(must_fence(
            &me(),
            Role::Primary,
            1,
            &topo(Some("orders-1"), 2)
        ));
    }

    #[test]
    fn fences_other_primary_even_with_same_epoch() {
        // We may have been told about epoch 2 (e.g. "become a replica") but are
        // still running as a primary: someone else is in charge, so fence.
        assert!(must_fence(
            &me(),
            Role::Primary,
            2,
            &topo(Some("orders-1"), 2)
        ));
    }

    #[test]
    fn fences_when_primary_none() {
        assert!(must_fence(&me(), Role::Primary, 1, &topo(None, 2)));
    }

    #[test]
    fn no_fence_for_promoted_candidate_mid_failover() {
        assert!(!must_fence(&me(), Role::Primary, 2, &topo(None, 2)));
    }

    #[test]
    fn no_fence_for_recorded_primary() {
        assert!(!must_fence(
            &me(),
            Role::Primary,
            1,
            &topo(Some("orders-0"), 1)
        ));
    }

    #[test]
    fn no_fence_for_replica() {
        assert!(!must_fence(
            &me(),
            Role::Replica,
            0,
            &topo(Some("orders-1"), 2)
        ));
        assert!(!must_fence(&me(), Role::Unknown, 0, &topo(None, 2)));
    }
}
