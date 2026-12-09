//! Pure routing decision: may a client be sent to this cluster's primary?

use common::{InstanceStatus, Role, Topology, instance_addr};

#[derive(Debug, PartialEq, Eq)]
pub enum Route {
    /// Backend address and the epoch it was approved for.
    To(String, u64),
    Refuse,
}

/// Route only to the recorded primary, and only if its own agent reports that
/// it is primary in the current epoch. Everything else is refused.
pub fn route(topo: &Topology, primary_status: Option<&InstanceStatus>) -> Route {
    let (Some(p), Some(st)) = (&topo.primary, primary_status) else {
        return Route::Refuse;
    };
    if st.instance == *p && st.role == Role::Primary && st.epoch_seen == topo.epoch {
        Route::To(instance_addr(p), topo.epoch)
    } else {
        Route::Refuse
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
        assert_eq!(
            route(&topo(Some("orders-1"), 4), Some(&st)),
            Route::To("orders-1:5432".into(), 4)
        );
    }

    #[test]
    fn refuses_when_primary_none() {
        let st = status("orders-1", Role::Primary, 4);
        assert_eq!(route(&topo(None, 4), Some(&st)), Route::Refuse);
    }

    #[test]
    fn refuses_when_primary_epoch_stale() {
        let st = status("orders-1", Role::Primary, 3);
        assert_eq!(route(&topo(Some("orders-1"), 4), Some(&st)), Route::Refuse);
    }

    #[test]
    fn refuses_when_status_missing() {
        assert_eq!(route(&topo(Some("orders-1"), 4), None), Route::Refuse);
    }

    #[test]
    fn refuses_when_role_not_primary() {
        for role in [Role::Replica, Role::Fenced, Role::Stopped, Role::Unknown] {
            let st = status("orders-1", role, 4);
            assert_eq!(route(&topo(Some("orders-1"), 4), Some(&st)), Route::Refuse, "{role:?}");
        }
    }
}
