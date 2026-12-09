//! Sync mode: the primary waits for a replica before it says "committed".
//!
//! In async mode the primary answers the client as soon as the change is in
//! its own WAL. If the primary dies a moment later, the replicas may not have
//! that change yet, so a "saved" write can be lost in a failover.
//!
//! In sync mode the primary waits until at least one replica says "I have it
//! on disk" before answering. Postgres does this through one setting,
//! `synchronous_standby_names`, e.g. `ANY 1 ("orders-1","orders-2")`.
//! The agent keeps that setting on each local primary in line with the
//! controller's command (async or sync) and the cluster's members.

use std::collections::HashMap;
use std::time::Duration;

use anyhow::Result;
use common::pg;
use common::{AgentCommand, CommandAction, HostId, InstanceId, Role, Topology, instance_addr, keys};
use etcd_client::Client;
use tracing::{info, warn};

use crate::commands::list_commands;
use crate::pgconf::sync_standby_names;
use crate::runtime::Runtime;

/// How often we check each local primary's setting.
pub const CHECK_EVERY: Duration = Duration::from_secs(2);

/// Which replicas the primary `me` may wait for.
/// The topology's `sync_names` wins when the controller fills it in;
/// otherwise every other member of the cluster counts.
pub fn sync_targets(topo: &Topology, me: &InstanceId) -> Vec<InstanceId> {
    let names: Vec<InstanceId> = if topo.sync_names.is_empty() {
        topo.members.iter().map(|m| m.instance.clone()).collect()
    } else {
        topo.sync_names.clone()
    };
    names.into_iter().filter(|n| n != me).collect()
}

/// The `synchronous_standby_names` value this instance should have, or None
/// if we shouldn't touch it: only a primary that the topology still names as
/// primary gets one. (A stale primary is the fence loop's job.)
pub fn desired_sync_setting(cmd: &AgentCommand, topo: &Topology) -> Option<String> {
    let CommandAction::Run { role: Role::Primary, mode, .. } = &cmd.action else {
        return None;
    };
    if topo.primary.as_deref() != Some(cmd.instance.as_str()) {
        return None;
    }
    Some(sync_standby_names(*mode, &sync_targets(topo, &cmd.instance)))
}

/// Check every 2 s, forever. A failed round is logged and retried next time.
pub async fn run_sync_loop(mut client: Client, rt: Runtime, host: HostId) {
    let mut tick = tokio::time::interval(CHECK_EVERY);
    loop {
        tick.tick().await;
        if let Err(e) = sync_once(&mut client, &rt, &host).await {
            warn!(%host, error = %e, "sync check failed");
        }
    }
}

/// One round: for every running local instance the controller wants as a
/// primary, make its synchronous_standby_names match what it should be.
async fn sync_once(client: &mut Client, rt: &Runtime, host: &HostId) -> Result<()> {
    let running: HashMap<InstanceId, bool> = rt.list_local(host).await?.into_iter().collect();
    for cmd in list_commands(client, host).await? {
        if running.get(&cmd.instance) != Some(&true) {
            continue; // not started yet, or stopped: nothing to set
        }
        // One bad instance must not stop us from checking the others.
        if let Err(e) = sync_instance(client, &cmd).await {
            warn!(instance = %cmd.instance, error = %e, "could not update sync setting");
        }
    }
    Ok(())
}

/// Read the topology, work out the setting, and change it only if it differs.
async fn sync_instance(client: &mut Client, cmd: &AgentCommand) -> Result<()> {
    let resp = client.get(keys::topology(&cmd.cluster), None).await?;
    let Some(kv) = resp.kvs().first() else { return Ok(()) }; // cluster deleted
    let topo: Topology = serde_json::from_slice(kv.value())?;
    let Some(want) = desired_sync_setting(cmd, &topo) else { return Ok(()) };

    let c = pg::connect(&instance_addr(&cmd.instance)).await?;
    let have: String = c.query_one("SHOW synchronous_standby_names", &[]).await?.get(0);
    if have != want {
        pg::set_conf_and_reload(&c, "synchronous_standby_names", &want).await?;
        info!(instance = %cmd.instance, from = %have, to = %want, "sync setting updated");
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use common::{ClusterPhase, Member, ReplicationMode};

    fn topo(primary: &str, sync_names: &[&str]) -> Topology {
        Topology {
            phase: ClusterPhase::Available,
            epoch: 1,
            primary: Some(primary.into()),
            members: ["orders-0", "orders-1", "orders-2"]
                .iter()
                .zip(["host1", "host2", "host3"])
                .map(|(i, h)| Member { instance: i.to_string(), host: h.to_string() })
                .collect(),
            sync_names: sync_names.iter().map(|s| s.to_string()).collect(),
            writer_port: 6500,
            next_ordinal: 3,
        }
    }

    fn cmd(instance: &str, role: Role, mode: ReplicationMode) -> AgentCommand {
        AgentCommand {
            cluster: "orders".into(),
            instance: instance.into(),
            epoch: 1,
            action: CommandAction::Run { role, upstream: None, mode, restore: None },
        }
    }

    #[test]
    fn targets_are_the_other_members() {
        assert_eq!(sync_targets(&topo("orders-0", &[]), &"orders-0".into()), vec!["orders-1", "orders-2"]);
    }

    #[test]
    fn targets_follow_topology_sync_names() {
        assert_eq!(sync_targets(&topo("orders-0", &["orders-2"]), &"orders-0".into()), vec!["orders-2"]);
    }

    #[test]
    fn sync_primary_waits_for_any_one_replica() {
        let c = cmd("orders-0", Role::Primary, ReplicationMode::Sync);
        assert_eq!(desired_sync_setting(&c, &topo("orders-0", &[])).as_deref(), Some(r#"ANY 1 ("orders-1","orders-2")"#));
    }

    #[test]
    fn async_primary_waits_for_nobody() {
        let c = cmd("orders-0", Role::Primary, ReplicationMode::Async);
        assert_eq!(desired_sync_setting(&c, &topo("orders-0", &[])).as_deref(), Some(""));
    }

    #[test]
    fn replicas_and_stale_primaries_are_left_alone() {
        let replica = cmd("orders-1", Role::Replica, ReplicationMode::Sync);
        assert_eq!(desired_sync_setting(&replica, &topo("orders-0", &[])), None);
        let stale = cmd("orders-0", Role::Primary, ReplicationMode::Sync);
        assert_eq!(desired_sync_setting(&stale, &topo("orders-1", &[])), None);
    }
}
