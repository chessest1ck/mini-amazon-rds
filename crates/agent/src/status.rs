//! The agent's status report: every second, for each Postgres container on
//! this host, ask it how it's doing (Task 4's `probe`) and write the answer
//! to `/minirds/clusters/{cluster}/status/{instance}`.
//!
//! The status key has no lease (see `common::keys`): failover needs a
//! replica's last LSN even if its agent just restarted.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use anyhow::Result;
use chrono::{DateTime, Utc};
use common::pg::{self, PgProbe};
use common::{
    AgentCommand, CommandAction, HostId, InstanceId, InstanceStatus, Role, Topology, instance_addr,
    keys,
};
use etcd_client::Client;
use tracing::warn;

use crate::commands::list_commands;
use crate::fence::Fenced;
use crate::runtime::Runtime;

/// The newest epoch each local instance was told it is primary for.
/// Fencing (Task 8) compares it with the topology's epoch.
pub type EpochSeen = Arc<Mutex<HashMap<InstanceId, u64>>>;

/// How often we report. Shared with the controller.
pub const REPORT_EVERY: Duration = common::timing::STATUS_REPORT_EVERY;
/// One probe (connect + questions) must finish within this, or the DB counts as unreachable.
const PROBE_TIMEOUT: Duration = Duration::from_secs(1);

/// Turn "is the container running?" + "what did Postgres answer?" into a role.
pub fn role_from_probe(running: bool, probe: Option<&PgProbe>) -> Role {
    match (running, probe) {
        (false, _) => Role::Stopped,   // container is stopped
        (true, None) => Role::Unknown, // running, but Postgres didn't answer
        (true, Some(p)) if p.in_recovery => Role::Replica,
        (true, Some(_)) => Role::Primary,
    }
}

/// A primary we made read-only is reported as `Fenced`, so the controller and
/// anyone reading etcd can see it is no longer a usable primary.
pub fn apply_fenced(role: Role, is_fenced: bool) -> Role {
    if role == Role::Primary && is_fenced {
        Role::Fenced
    } else {
        role
    }
}

/// Should we write a status for this local instance? Only while the controller
/// still wants it (it has a command for it) and isn't destroying it. A leftover
/// container from a deleted cluster has no command, so it can't bring back
/// status keys the controller already removed.
pub fn should_report(cmd: Option<&AgentCommand>) -> bool {
    matches!(cmd, Some(c) if c.action != CommandAction::Destroy)
}

/// "orders-1" -> "orders", "orders-eu-2" -> "orders-eu". Instance ids are
/// `{cluster}-{ordinal}`, so the cluster is everything before the last `-`.
pub fn cluster_of_instance(i: &str) -> Option<&str> {
    let (cluster, ordinal) = i.rsplit_once('-')?;
    ordinal.parse::<u32>().ok()?;
    Some(cluster)
}

/// The last LSNs and timeline we saw for one instance. Kept so that while its
/// database is unreachable we still report the last known values.
#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub struct LastSeen {
    pub receive_lsn: u64,
    pub replay_lsn: u64,
    pub timeline: u32,
}

/// Build one status report. Pure (no I/O), so it is easy to unit test.
pub fn build_status(
    instance: &InstanceId,
    host: &HostId,
    running: bool,
    probe: Option<&PgProbe>,
    last: &mut LastSeen,
    epoch_seen: u64,
    now: DateTime<Utc>,
) -> InstanceStatus {
    if let Some(p) = probe {
        *last = LastSeen {
            receive_lsn: p.lsn,
            replay_lsn: p.replay_lsn,
            timeline: p.timeline,
        };
    }
    InstanceStatus {
        instance: instance.clone(),
        host: host.clone(),
        role: role_from_probe(running, probe),
        db_reachable: probe.is_some(),
        receive_lsn: last.receive_lsn,
        replay_lsn: last.replay_lsn.min(last.receive_lsn),
        timeline: last.timeline,
        epoch_seen,
        upstream: probe.and_then(|p| p.upstream.clone()),
        reported_at: now,
    }
}

/// On startup: for every local instance that the topology records as its
/// cluster's primary, remember that epoch. Without this, a restarted agent
/// would think its legitimate primary has epoch 0, and fencing (Task 8) would
/// stop it.
pub async fn seed_epoch_seen(
    client: &mut Client,
    rt: &Runtime,
    host: &HostId,
) -> Result<HashMap<InstanceId, u64>> {
    let mut seen = HashMap::new();
    for (instance, _running) in rt.list_local(host).await? {
        let Some(cluster) = cluster_of_instance(&instance) else {
            continue;
        };
        let resp = client.get(keys::topology(cluster), None).await?;
        let Some(kv) = resp.kvs().first() else {
            continue;
        }; // no topology: cluster unknown/deleted
        let topo: Topology = serde_json::from_slice(kv.value())?;
        if topo.primary.as_deref() == Some(instance.as_str()) {
            seen.insert(instance, topo.epoch);
        }
    }
    Ok(seen)
}

/// Report every second, forever. A failed round is logged and retried next second.
pub async fn run_status_loop(
    mut client: Client,
    rt: Runtime,
    host: HostId,
    epoch_seen: EpochSeen,
    fenced: Fenced,
) {
    let mut last: HashMap<InstanceId, LastSeen> = HashMap::new();
    let mut tick = tokio::time::interval(REPORT_EVERY);
    loop {
        tick.tick().await;
        if let Err(e) = report_once(&mut client, &rt, &host, &epoch_seen, &fenced, &mut last).await
        {
            warn!(%host, error = %e, "status report failed");
        }
    }
}

/// One round: probe every local instance and write its status.
async fn report_once(
    client: &mut Client,
    rt: &Runtime,
    host: &HostId,
    epoch_seen: &EpochSeen,
    fenced: &Fenced,
    last: &mut HashMap<InstanceId, LastSeen>,
) -> Result<()> {
    // What the controller currently wants on this host, by instance.
    let commands: HashMap<InstanceId, AgentCommand> = list_commands(client, host)
        .await?
        .into_iter()
        .map(|c| (c.instance.clone(), c))
        .collect();
    for (instance, running) in rt.list_local(host).await? {
        let Some(cluster) = cluster_of_instance(&instance) else {
            warn!(%instance, "container name is not {{cluster}}-{{ordinal}}, skipping");
            continue;
        };
        if !should_report(commands.get(&instance)) {
            continue;
        }
        let probe = if running {
            probe_instance(&instance).await
        } else {
            None
        };
        let seen = epoch_seen
            .lock()
            .unwrap()
            .get(&instance)
            .copied()
            .unwrap_or(0);
        let mut status = build_status(
            &instance,
            host,
            running,
            probe.as_ref(),
            last.entry(instance.clone()).or_default(),
            seen,
            Utc::now(),
        );
        status.role = apply_fenced(status.role, fenced.lock().unwrap().contains(&instance));
        client
            .put(
                keys::status(cluster, &instance),
                serde_json::to_vec(&status)?,
                None,
            )
            .await?;
    }
    Ok(())
}

/// Connect + probe within 1 s. None = the database didn't answer in time.
pub async fn probe_instance(instance: &InstanceId) -> Option<PgProbe> {
    let attempt = async {
        let c = pg::connect(&instance_addr(instance)).await?;
        pg::probe(&c).await
    };
    match tokio::time::timeout(PROBE_TIMEOUT, attempt).await {
        Ok(Ok(p)) => Some(p),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn probe(in_recovery: bool, lsn: u64, replay: u64) -> PgProbe {
        PgProbe {
            in_recovery,
            lsn,
            replay_lsn: replay,
            timeline: 2,
            upstream: in_recovery.then(|| "orders-0".to_string()),
        }
    }

    #[test]
    fn role_mapping() {
        assert_eq!(role_from_probe(false, None), Role::Stopped);
        assert_eq!(role_from_probe(true, None), Role::Unknown);
        assert_eq!(
            role_from_probe(true, Some(&probe(false, 1, 1))),
            Role::Primary
        );
        assert_eq!(
            role_from_probe(true, Some(&probe(true, 1, 1))),
            Role::Replica
        );
    }

    #[test]
    fn fenced_primary_is_reported_as_fenced() {
        assert_eq!(apply_fenced(Role::Primary, true), Role::Fenced);
        assert_eq!(apply_fenced(Role::Primary, false), Role::Primary);
        assert_eq!(apply_fenced(Role::Stopped, true), Role::Stopped);
    }

    #[test]
    fn reports_only_instances_the_controller_still_wants() {
        let cmd = |action| AgentCommand {
            cluster: "orders".into(),
            instance: "orders-1".into(),
            epoch: 1,
            action,
        };
        let run = cmd(CommandAction::Run {
            role: Role::Replica,
            upstream: Some("orders-0".into()),
            mode: common::ReplicationMode::Async,
            restore: None,
        });
        assert!(should_report(Some(&run)));
        assert!(should_report(Some(&cmd(CommandAction::Stop))), "the controller waits for Stopped");
        assert!(!should_report(Some(&cmd(CommandAction::Destroy))));
        assert!(!should_report(None), "leftover with no command");
    }

    #[test]
    fn cluster_from_instance_id() {
        assert_eq!(cluster_of_instance("orders-1"), Some("orders"));
        assert_eq!(cluster_of_instance("orders-eu-12"), Some("orders-eu"));
        assert_eq!(cluster_of_instance("orders"), None);
        assert_eq!(cluster_of_instance("orders-x"), None);
    }

    #[test]
    fn replica_status_from_probe() {
        let mut last = LastSeen::default();
        let s = build_status(
            &"orders-1".into(),
            &"host2".into(),
            true,
            Some(&probe(true, 200, 150)),
            &mut last,
            0,
            Utc::now(),
        );
        assert_eq!(s.role, Role::Replica);
        assert!(s.db_reachable);
        assert_eq!((s.receive_lsn, s.replay_lsn, s.timeline), (200, 150, 2));
        assert_eq!(s.upstream.as_deref(), Some("orders-0"));
    }

    #[test]
    fn unreachable_db_keeps_last_known_lsn() {
        let mut last = LastSeen::default();
        build_status(
            &"orders-1".into(),
            &"host2".into(),
            true,
            Some(&probe(true, 200, 150)),
            &mut last,
            3,
            Utc::now(),
        );

        // Next second Postgres doesn't answer.
        let s = build_status(
            &"orders-1".into(),
            &"host2".into(),
            true,
            None,
            &mut last,
            3,
            Utc::now(),
        );
        assert_eq!(s.role, Role::Unknown);
        assert!(!s.db_reachable);
        assert_eq!(s.receive_lsn, 200, "failover still needs the last LSN");
        assert_eq!(s.epoch_seen, 3);
        assert_eq!(s.upstream, None);
    }
}
