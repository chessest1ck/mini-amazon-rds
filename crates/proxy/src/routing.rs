//! Pure routing decision: may a client be sent to this cluster's primary?

use common::{InstanceStatus, Role, Topology};

/// True only if the topology records a primary and that primary's own agent
/// reports that it is primary in the current epoch.
pub fn routable(topo: &Topology, primary_status: Option<&InstanceStatus>) -> bool {
    let (Some(p), Some(st)) = (&topo.primary, primary_status) else {
        return false;
    };
    st.instance == *p && st.role == Role::Primary && st.epoch_seen == topo.epoch
}

#[cfg(test)]
mod tests {
    use super::*;
    use common::ClusterPhase;

    fn topo(primary: Option<&str>, epoch: u64) -> Topology {
        Topology {
            phase: ClusterPhase::Available,
            epoch,
            primary: primary.map(Into::into),
            members: vec![],
            sync_names: vec![],
            writer_port: 6500,
            next_ordinal: 3,
        }
    }

    fn status(instance: &str, role: Role, epoch_seen: u64) -> InstanceStatus {
        InstanceStatus {
            instance: instance.into(),
            host: "h1".into(),
            role,
            db_reachable: true,
            receive_lsn: 1,
            replay_lsn: 1,
            timeline: 1,
            epoch_seen,
            upstream: None,
            reported_at: chrono::Utc::now(),
        }
    }

    #[test]
    fn routes_to_current_primary() {
        let st = status("orders-1", Role::Primary, 4);
        assert!(routable(&topo(Some("orders-1"), 4), Some(&st)));
    }

    #[test]
    fn refuses_when_primary_none() {
        let st = status("orders-1", Role::Primary, 4);
        assert!(!routable(&topo(None, 4), Some(&st)));
    }

    #[test]
    fn refuses_when_primary_epoch_stale() {
        let st = status("orders-1", Role::Primary, 3);
        assert!(!routable(&topo(Some("orders-1"), 4), Some(&st)));
    }

    #[test]
    fn refuses_when_status_missing() {
        assert!(!routable(&topo(Some("orders-1"), 4), None));
    }

    #[test]
    fn refuses_when_role_not_primary() {
        for role in [Role::Replica, Role::Fenced, Role::Stopped, Role::Unknown] {
            let st = status("orders-1", role, 4);
            assert!(!routable(&topo(Some("orders-1"), 4), Some(&st)), "{role:?}");
        }
    }
}
