//! Dropping the replication slot of a replica that was removed.
//!
//! Every replica has a slot (`slot_<instance>`) on its primary: a bookmark
//! that makes the primary keep WAL until that replica has read it. When the
//! controller replaces a replica, the old one is destroyed, but its bookmark
//! would stay on the primary forever, and the primary would keep piling up
//! WAL for a reader that never comes back. So on `Destroy` the agent drops it.

use anyhow::Result;
use common::{AgentCommand, InstanceId, Topology, instance_addr, keys, pg};
use etcd_client::Client;
use tracing::info;

/// Which slot to drop, and on which primary, when `instance` is destroyed.
/// Pure (no I/O), so it is easy to test.
///
/// Nothing to drop when:
/// - there is no topology (the whole cluster was deleted, its primary too),
/// - the topology has no primary (a failover is half done; we retry later),
/// - the instance is the primary itself (a retired old primary has no slot
///   of its own on the new primary),
/// - the instance is still a member (then it isn't really being removed).
pub fn slot_to_drop(topo: Option<&Topology>, instance: &InstanceId) -> Option<(InstanceId, String)> {
    let topo = topo?;
    let primary = topo.primary.as_ref()?;
    if primary == instance || topo.members.iter().any(|m| &m.instance == instance) {
        return None;
    }
    Some((primary.clone(), pg::slot_name(instance)))
}

/// Drop the slot of a destroyed replica on its cluster's primary, if there is
/// one to drop. Returns an error when the primary can't be reached, so the
/// caller keeps the status key and tries again on the next pass (2 s later).
pub async fn drop_removed_slot(client: &mut Client, cmd: &AgentCommand) -> Result<()> {
    let resp = client.get(keys::topology(&cmd.cluster), None).await?;
    let topo = match resp.kvs().first() {
        Some(kv) => Some(serde_json::from_slice::<Topology>(kv.value())?),
        None => None,
    };
    let Some((primary, slot)) = slot_to_drop(topo.as_ref(), &cmd.instance) else {
        return Ok(());
    };
    let c = pg::connect(&instance_addr(&primary)).await?;
    pg::drop_slot(&c, &cmd.instance).await?;
    info!(instance = %cmd.instance, %primary, %slot, "dropped the removed replica's slot");
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use common::{ClusterPhase, Member};

    fn topo(primary: Option<&str>, members: &[&str]) -> Topology {
        Topology {
            phase: ClusterPhase::Available,
            epoch: 1,
            primary: primary.map(String::from),
            members: members
                .iter()
                .map(|i| Member { instance: i.to_string(), host: "h1".into() })
                .collect(),
            sync_names: vec![],
            writer_port: 6500,
            next_ordinal: 4,
        }
    }

    #[test]
    fn removed_replica_slot_is_dropped_on_the_primary() {
        let t = topo(Some("orders-0"), &["orders-0", "orders-2", "orders-3"]);
        assert_eq!(
            slot_to_drop(Some(&t), &"orders-1".into()),
            Some(("orders-0".to_string(), "slot_orders_1".to_string()))
        );
    }

    #[test]
    fn nothing_to_drop_without_topology_or_primary() {
        assert_eq!(slot_to_drop(None, &"orders-1".into()), None);
        let t = topo(None, &["orders-2"]);
        assert_eq!(slot_to_drop(Some(&t), &"orders-1".into()), None);
    }

    #[test]
    fn nothing_to_drop_for_the_primary_or_a_member() {
        let t = topo(Some("orders-0"), &["orders-0", "orders-1"]);
        assert_eq!(slot_to_drop(Some(&t), &"orders-0".into()), None);
        assert_eq!(slot_to_drop(Some(&t), &"orders-1".into()), None);
    }
}
