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

use std::time::{Duration, Instant};

use common::{InstanceId, Topology};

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
}
