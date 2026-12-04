//! Fencing: stop a stale primary from taking writes.
//!
//! After a failover the old primary may come back (its host was cut off, or
//! its agent restarted). It still thinks it is the primary and would happily
//! accept writes, so we'd have two writers (split brain). The agent compares
//! each local primary with the cluster's topology in etcd, and if the topology
//! says someone else is in charge now, it makes the old one read-only.

use common::{InstanceId, Role, Topology};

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
        assert!(must_fence(&me(), Role::Primary, 1, &topo(Some("orders-1"), 2)));
    }

    #[test]
    fn fences_other_primary_even_with_same_epoch() {
        // We may have been told about epoch 2 (e.g. "become a replica") but are
        // still running as a primary: someone else is in charge, so fence.
        assert!(must_fence(&me(), Role::Primary, 2, &topo(Some("orders-1"), 2)));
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
        assert!(!must_fence(&me(), Role::Primary, 1, &topo(Some("orders-0"), 1)));
    }

    #[test]
    fn no_fence_for_replica() {
        assert!(!must_fence(&me(), Role::Replica, 0, &topo(Some("orders-1"), 2)));
        assert!(!must_fence(&me(), Role::Unknown, 0, &topo(None, 2)));
    }
}
