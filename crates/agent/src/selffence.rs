//! Self-fencing: a primary that can't reach etcd locks itself.
//!
//! The normal fence loop needs etcd to see that someone else is primary now.
//! A host cut off from etcd can't see that, while the controller may already
//! be promoting a replica elsewhere. So if our lease hasn't been renewed for
//! 4 s (less than the 5 s lease, so before etcd forgets us and before any
//! failover can start), the agent makes its local primaries read-only.
//!
//! When etcd is reachable again, an instance we locked this way is unlocked
//! only if the topology still names it primary for an epoch it has seen.
//! Otherwise it stays locked and the normal fence loop takes over.

use std::collections::HashSet;
use std::time::{Duration, Instant};

use anyhow::Result;
use common::pg;
use common::{HostId, InstanceId, Topology, instance_addr, keys};
use etcd_client::Client;
use tracing::{info, warn};

use crate::fence::Fenced;
use crate::heartbeat::LastRenewed;
use crate::runtime::Runtime;
use crate::status::{EpochSeen, cluster_of_instance, probe_instance};

/// How often we check the lease.
pub const CHECK_EVERY: Duration = Duration::from_secs(1);

/// Lock local primaries when the lease is older than this.
pub const SELF_FENCE_AFTER: Duration = Duration::from_secs(4);

/// Has etcd been silent for longer than `limit`? Pure, so it is easy to test.
pub fn lease_lost(last_renewed: Instant, now: Instant, limit: Duration) -> bool {
    now.saturating_duration_since(last_renewed) > limit
}

/// Is it safe to unlock an instance we self-fenced? Only if the topology still
/// names it primary, and it has seen the current epoch (no failover happened
/// behind its back).
pub fn may_unfence(me: &InstanceId, epoch_seen: u64, topo: &Topology) -> bool {
    topo.primary.as_deref() == Some(me.as_str()) && epoch_seen >= topo.epoch
}

/// Is this a primary that is locked (read-only)? `read_only` is what
/// `SHOW default_transaction_read_only` says. Pure, so it is easy to test.
pub fn is_locked_primary(in_recovery: bool, read_only: &str) -> bool {
    !in_recovery && read_only == "on"
}

/// On startup: find the local primaries that are already read-only.
///
/// The lock lives in Postgres (ALTER SYSTEM writes it to disk), but the
/// agent's list of what it locked lives in memory. After an agent restart the
/// list is empty while the databases are still locked, so we read the lock
/// back from Postgres. An instance we can't reach yet is skipped.
pub async fn find_locked_primaries(rt: &Runtime, host: &HostId) -> Result<HashSet<InstanceId>> {
    let mut locked = HashSet::new();
    for (instance, running) in rt.list_local(host).await? {
        if !running {
            continue;
        }
        let check = async {
            let c = pg::connect(&instance_addr(&instance)).await?;
            let in_recovery: bool = c.query_one("SELECT pg_is_in_recovery()", &[]).await?.get(0);
            let read_only: String =
                c.query_one("SHOW default_transaction_read_only", &[]).await?.get(0);
            anyhow::Ok(is_locked_primary(in_recovery, &read_only))
        };
        match check.await {
            Ok(true) => {
                info!(%instance, "found my primary still read-only from before the restart");
                locked.insert(instance);
            }
            Ok(false) => {}
            Err(e) => warn!(%instance, error = %e, "could not check whether it is read-only"),
        }
    }
    Ok(locked)
}

/// Check every second, forever.
/// `fenced` is shared with the status loop (reports "fenced") and the fence
/// loop (skips what is already locked). `self_fenced` is only ours: the
/// instances *this* loop locked, the only ones it may unlock again. It starts
/// as `already_locked`: what find_locked_primaries found at startup.
pub async fn run_self_fence_loop(
    mut client: Client,
    rt: Runtime,
    host: HostId,
    last_renewed: LastRenewed,
    epoch_seen: EpochSeen,
    fenced: Fenced,
    already_locked: HashSet<InstanceId>,
) {
    let mut self_fenced: HashSet<InstanceId> = already_locked;
    let mut tick = tokio::time::interval(CHECK_EVERY);
    loop {
        tick.tick().await;
        let last = *last_renewed.lock().unwrap();
        let result = if lease_lost(last, Instant::now(), SELF_FENCE_AFTER) {
            lock_primaries(&rt, &host, &fenced, &mut self_fenced).await
        } else {
            unlock_if_safe(&mut client, &rt, &host, &epoch_seen, &fenced, &mut self_fenced).await
        };
        if let Err(e) = result {
            warn!(%host, error = %e, "self-fence check failed");
        }
    }
}

/// etcd is silent: make every running local primary read-only. Uses only
/// Docker and Postgres, never etcd, because etcd is what we can't reach.
async fn lock_primaries(
    rt: &Runtime,
    host: &HostId,
    fenced: &Fenced,
    self_fenced: &mut HashSet<InstanceId>,
) -> Result<()> {
    for (instance, running) in rt.list_local(host).await? {
        if !running || fenced.lock().unwrap().contains(&instance) {
            continue; // stopped, or already locked (by us or by the fence loop)
        }
        let Some(probe) = probe_instance(&instance).await else { continue };
        if probe.in_recovery {
            continue; // a replica can't take writes anyway
        }
        warn!(%instance, "lost contact with etcd, fencing my own primary");
        let c = pg::connect(&instance_addr(&instance)).await?;
        pg::fence_read_only(&c).await?;
        fenced.lock().unwrap().insert(instance.clone());
        self_fenced.insert(instance.clone());
        info!(%instance, "self-fenced: read-only until etcd confirms I'm still primary");
    }
    Ok(())
}

/// etcd answers again: unlock each instance we self-fenced, if it is still the
/// primary for an epoch it knows. Otherwise leave it locked.
async fn unlock_if_safe(
    client: &mut Client,
    rt: &Runtime,
    host: &HostId,
    epoch_seen: &EpochSeen,
    fenced: &Fenced,
    self_fenced: &mut HashSet<InstanceId>,
) -> Result<()> {
    if self_fenced.is_empty() {
        return Ok(());
    }
    // Forget instances that no longer exist here.
    let local: HashSet<InstanceId> = rt.list_local(host).await?.into_iter().map(|(i, _)| i).collect();
    self_fenced.retain(|i| local.contains(i));

    for instance in self_fenced.clone() {
        let Some(cluster) = cluster_of_instance(&instance) else { continue };
        let resp = client.get(keys::topology(cluster), None).await?;
        let Some(kv) = resp.kvs().first() else { continue }; // cluster deleted
        let topo: Topology = serde_json::from_slice(kv.value())?;
        let seen = epoch_seen.lock().unwrap().get(&instance).copied().unwrap_or(0);
        if !may_unfence(&instance, seen, &topo) {
            continue; // a failover happened: stay locked, the fence loop agrees
        }
        let c = pg::connect(&instance_addr(&instance)).await?;
        pg::set_conf_and_reload(&c, "default_transaction_read_only", "off").await?;
        fenced.lock().unwrap().remove(&instance);
        self_fenced.remove(&instance);
        info!(%instance, epoch = topo.epoch, "etcd is back and I'm still primary, unfenced");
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

    #[test]
    fn lease_lost_only_after_the_limit() {
        let t0 = Instant::now();
        let limit = Duration::from_secs(4);
        assert!(!lease_lost(t0, t0, limit));
        assert!(!lease_lost(t0, t0 + Duration::from_secs(4), limit));
        assert!(lease_lost(t0, t0 + Duration::from_millis(4001), limit));
    }

    #[test]
    fn unfence_when_still_the_primary() {
        assert!(may_unfence(&"orders-0".into(), 1, &topo(Some("orders-0"), 1)));
    }

    #[test]
    fn stay_fenced_after_a_failover() {
        // Someone else was promoted while we were cut off.
        assert!(!may_unfence(&"orders-0".into(), 1, &topo(Some("orders-1"), 2)));
        // A failover is in progress (no primary yet).
        assert!(!may_unfence(&"orders-0".into(), 1, &topo(None, 2)));
        // Named primary, but for an epoch we never heard about.
        assert!(!may_unfence(&"orders-0".into(), 1, &topo(Some("orders-0"), 2)));
    }

    #[test]
    fn a_read_only_primary_is_locked() {
        assert!(is_locked_primary(false, "on"));
    }

    #[test]
    fn a_writable_primary_or_a_replica_is_not_locked() {
        assert!(!is_locked_primary(false, "off"));
        // A replica is read-only anyway; that isn't our lock.
        assert!(!is_locked_primary(true, "on"));
        assert!(!is_locked_primary(true, "off"));
    }
}
