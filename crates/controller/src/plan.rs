//! Pure planning for one cluster. Given what is stored, decide the next topology, the
//! commands agents should run, and the keys to delete. No etcd calls happen here; the
//! reconciler applies the result.
//!
//! Inputs for one cluster: its spec, its topology, its statuses, the live hosts, the
//! stored commands, a writer port that no cluster uses yet, and the members that failure
//! detection has judged `Failed`. Callers pass statuses for this cluster only. Commands may
//! include other clusters; only commands whose `cluster` is this cluster are looked at.
//!
//! Failover lives here too, as a pure step. The saved progress is the topology itself:
//! `phase = FailingOver`, the new epoch and the new primary. Any leader can resume from it.
//! A stored `Stop` command is the record of a member that was retired (the old primary, or a
//! candidate that failed); it stays stopped until it is rebuilt, which is not done yet.

use std::cmp::Reverse;
use std::collections::{HashMap, HashSet};
use std::ops::RangeInclusive;

use common::{
    AgentCommand, ClusterPhase, ClusterSpec, CommandAction, HostInfo, InstanceId, InstanceStatus,
    Member, ReplicationMode, Role, Topology, instance_id, keys,
};

#[derive(Debug, Clone, PartialEq)]
pub struct Plan {
    /// The topology to store. Equal to the input when nothing about it changes.
    pub topology: Topology,
    /// The commands this cluster should have now, as (key, command) pairs.
    pub commands: Vec<(String, AgentCommand)>,
    /// The instance id to write to the cluster's `primary` key, in the same transaction as
    /// the topology. Set only when this plan places the primary or assigns the writer port.
    pub primary_put: Option<String>,
    /// Exact keys to delete. Filled when a deleted cluster is fully stopped, and for stored
    /// commands that point at an instance that is not a member.
    pub delete_keys: Vec<String>,
    /// True when applying the plan would change etcd. Computed against the stored values,
    /// not as set equality, so a stored command that is no longer planned does not keep
    /// the loop going.
    pub changed: bool,
    /// What the failover step decided this pass, for the caller to log.
    pub failover: Option<FailoverEvent>,
    /// A sync cluster with no standby left to wait for. For the caller to warn about.
    pub no_standby: bool,
}

/// A replica chosen to become the primary.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Promotion {
    /// The primary that was replaced.
    pub from: InstanceId,
    pub to: InstanceId,
    pub receive_lsn: u64,
    pub epoch: u64,
    /// Sync mode, but no replica in `sync_names` could be used. Acknowledged writes may be
    /// lost.
    pub sync_fallback: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum FailoverEvent {
    /// The primary failed and a candidate was chosen.
    Started(Promotion),
    /// The candidate failed before it was confirmed, so another one was chosen.
    Switched(Promotion),
    /// The candidate is running as the primary. `/primary` moves in the same transaction.
    Completed { primary: InstanceId },
    /// The primary has failed and no replica can take over. Nothing was changed.
    NoCandidate { primary: InstanceId },
}

pub fn plan(
    spec: &ClusterSpec,
    topo: &Topology,
    statuses: &[InstanceStatus],
    live: &[HostInfo],
    commands: &[(String, AgentCommand)],
    free_port: Option<u16>,
    failed: &HashSet<InstanceId>,
) -> Plan {
    let cluster = spec.id.as_str();
    let live_hosts: HashSet<&str> = live.iter().map(|h| h.host.as_str()).collect();
    let mut next = topo.clone();
    let mut planned: Vec<(String, AgentCommand)> = Vec::new();
    let mut delete_keys: Vec<String> = Vec::new();
    let mut cluster_removed = false;
    let mut failover = None;
    let mut no_standby = false;
    // Members kept stopped: a stored Stop is written in the same transaction as the topology
    // change that retired the member, so it survives a restart of the controller.
    let mut retired = retired_members(commands, cluster);

    if spec.deleting {
        next.phase = ClusterPhase::Deleting;
        // Done when every member is stopped, or its host is gone. A cluster with no
        // members is also done.
        let all_stopped = next.members.iter().all(|m| {
            !live_hosts.contains(m.host.as_str()) || member_role(statuses, m) == Some(Role::Stopped)
        });
        if all_stopped {
            cluster_removed = true;
            delete_keys.push(keys::spec(cluster));
            delete_keys.push(keys::topology(cluster));
            delete_keys.push(keys::primary(cluster));
            delete_keys.extend(statuses.iter().map(|s| keys::status(cluster, &s.instance)));
            delete_keys.extend(
                commands
                    .iter()
                    .filter(|(_, c)| c.cluster == cluster)
                    .map(|(k, _)| k.clone()),
            );
        } else {
            // Every member gets Stop, including one on a dead host. That replaces its stored
            // Run, so a host that comes back during teardown does not start the instance again.
            for m in &next.members {
                planned.push(command(cluster, m, next.epoch, CommandAction::Stop));
            }
        }
    } else {
        // Without a free port nothing is placed: the cluster could not be reached.
        if next.phase == ClusterPhase::Creating && next.members.is_empty() && free_port.is_some() {
            place(&mut next, cluster, spec.replicas, live);
        }
        // Covers a new placement, and a topology that was placed before ports were assigned.
        if next.writer_port == 0 && !next.members.is_empty() {
            next.writer_port = free_port.unwrap_or(0);
        }
        failover = failover_step(
            spec,
            topo,
            &mut next,
            statuses,
            &live_hosts,
            failed,
            &mut retired,
        );
        // Recomputed every pass, so it follows the mode and the current primary, and fills
        // in topologies that were stored without it.
        // After the failover step, so `retired` already holds an old primary that was just
        // replaced: Postgres must not wait for a standby that is stopped.
        next.sync_names = sync_names(&next, spec.mode, &retired);
        // With nobody to wait for, sync mode stalls writes until a standby exists. The mode
        // is left alone: acknowledging writes that no replica has would break the promise.
        // Replacing members is not done yet.
        no_standby = spec.mode == ReplicationMode::Sync
            && !next.members.is_empty()
            && next.sync_names.is_empty();
        for m in next.members.clone() {
            let action = run_action(&next, &m, spec.mode, &retired);
            planned.push(command(cluster, &m, next.epoch, action));
        }
        if next.phase == ClusterPhase::Creating
            && !next.members.is_empty()
            && next.writer_port != 0
            && next
                .members
                .iter()
                .all(|m| member_healthy(statuses, &live_hosts, m, &next))
        {
            next.phase = ClusterPhase::Available;
        }
    }

    // A stored command for this cluster that does not belong to a member is stale.
    // Skipped when the cluster is removed, because every command is already in delete_keys.
    if !cluster_removed {
        for (key, cmd) in commands.iter().filter(|(_, c)| c.cluster == cluster) {
            let is_member = next.members.iter().any(|m| m.instance == cmd.instance);
            if !is_member {
                delete_keys.push(key.clone());
            }
        }
    }

    // The primary key is written on first placement (or when the port is assigned) and when
    // a failover is confirmed, never while one is in progress: it must only move once the
    // new primary is really running.
    let promoted = topo.phase == ClusterPhase::FailingOver && next.phase == ClusterPhase::Available;
    let placed = next.primary != topo.primary || next.writer_port != topo.writer_port;
    let primary_put = if next.phase != ClusterPhase::FailingOver && (promoted || placed) {
        next.primary.clone()
    } else {
        None
    };

    let stored: HashMap<&str, &AgentCommand> =
        commands.iter().map(|(k, c)| (k.as_str(), c)).collect();
    let changed = next != *topo
        || planned
            .iter()
            .any(|(k, c)| stored.get(k.as_str()) != Some(&c))
        || !delete_keys.is_empty();

    Plan {
        topology: next,
        commands: planned,
        primary_put,
        delete_keys,
        changed,
        failover,
        no_standby,
    }
}

/// Members with a stored `Stop` command for this cluster.
fn retired_members(commands: &[(String, AgentCommand)], cluster: &str) -> HashSet<InstanceId> {
    commands
        .iter()
        .filter(|(_, c)| c.cluster == cluster && c.action == CommandAction::Stop)
        .map(|(_, c)| c.instance.clone())
        .collect()
}

/// Start, confirm or redirect a failover. Changes `next` only when it acts.
fn failover_step(
    spec: &ClusterSpec,
    topo: &Topology,
    next: &mut Topology,
    statuses: &[InstanceStatus],
    live_hosts: &HashSet<&str>,
    failed: &HashSet<InstanceId>,
    retired: &mut HashSet<InstanceId>,
) -> Option<FailoverEvent> {
    let current = topo.primary.clone()?;
    match topo.phase {
        ClusterPhase::Available if failed.contains(&current) => {
            let found = choose_candidate(spec, topo, statuses, live_hosts, failed, retired);
            promote(
                next,
                retired,
                current.clone(),
                found,
                FailoverEvent::Started,
            )
            .or(Some(FailoverEvent::NoCandidate { primary: current }))
        }
        ClusterPhase::FailingOver => {
            let candidate = topo.members.iter().find(|m| m.instance == current)?;
            // Same test as for a new cluster: this is the primary, on a live host, at this epoch.
            if member_healthy(statuses, live_hosts, candidate, topo) {
                next.phase = ClusterPhase::Available;
                return Some(FailoverEvent::Completed { primary: current });
            }
            if !failed.contains(&current) {
                return None;
            }
            // The candidate died before it was confirmed. Retire it and try another.
            let mut excluded = retired.clone();
            excluded.insert(current.clone());
            let found = choose_candidate(spec, topo, statuses, live_hosts, failed, &excluded);
            promote(
                next,
                retired,
                current.clone(),
                found,
                FailoverEvent::Switched,
            )
            .or(Some(FailoverEvent::NoCandidate { primary: current }))
        }
        _ => None,
    }
}

/// Move `next` to the new primary: a new epoch, in phase `FailingOver`. The old primary is
/// retired so that its container stays stopped and cannot come back as a second primary.
fn promote(
    next: &mut Topology,
    retired: &mut HashSet<InstanceId>,
    from: InstanceId,
    found: Option<(Promotion, bool)>,
    event: fn(Promotion) -> FailoverEvent,
) -> Option<FailoverEvent> {
    let (mut chosen, sync_fallback) = found?;
    next.phase = ClusterPhase::FailingOver;
    next.epoch += 1;
    next.primary = Some(chosen.to.clone());
    retired.insert(from.clone());
    chosen.from = from;
    chosen.epoch = next.epoch;
    chosen.sync_fallback = sync_fallback;
    Some(event(chosen))
}

/// The replica to promote. Eligible: not retired, not the current primary, not `Failed`, on a
/// live host, and reporting role Replica with a reachable database at the current epoch.
/// The best has the largest `receive_lsn` (the most WAL on disk), and ties go to the lowest
/// ordinal. In sync mode a replica in `sync_names` always beats one outside it. Returns
/// whether that preference could not be met.
fn choose_candidate(
    spec: &ClusterSpec,
    topo: &Topology,
    statuses: &[InstanceStatus],
    live_hosts: &HashSet<&str>,
    failed: &HashSet<InstanceId>,
    excluded: &HashSet<InstanceId>,
) -> Option<(Promotion, bool)> {
    let sync = spec.mode == ReplicationMode::Sync;
    let eligible: Vec<(&Member, &InstanceStatus)> = topo
        .members
        .iter()
        .filter(|m| topo.primary.as_deref() != Some(m.instance.as_str()))
        .filter(|m| !excluded.contains(&m.instance) && !failed.contains(&m.instance))
        .filter(|m| live_hosts.contains(m.host.as_str()))
        .filter_map(|m| member_status(statuses, m).map(|s| (m, s)))
        .filter(|(_, s)| s.role == Role::Replica && s.db_reachable && s.epoch_seen == topo.epoch)
        .collect();
    let in_sync = |m: &Member| sync && topo.sync_names.contains(&m.instance);
    let (m, s) = eligible
        .into_iter()
        .max_by_key(|&(m, s)| (in_sync(m), s.receive_lsn, Reverse(ordinal(&m.instance))))?;
    let promotion = Promotion {
        from: topo.primary.clone().unwrap_or_default(),
        to: m.instance.clone(),
        receive_lsn: s.receive_lsn,
        epoch: topo.epoch + 1,
        sync_fallback: false,
    };
    Some((promotion, sync && !in_sync(m)))
}

/// The number after the last `-` in an instance id. Compared as a number, so `x-2` comes
/// before `x-10`. An id without one sorts last.
fn ordinal(instance: &str) -> u32 {
    instance
        .rsplit_once('-')
        .and_then(|(_, n)| n.parse().ok())
        .unwrap_or(u32::MAX)
}

/// The lowest port in `range` that is not in `used`.
pub fn lowest_free_port(range: &RangeInclusive<u16>, used: &HashSet<u16>) -> Option<u16> {
    range.clone().find(|p| !used.contains(p))
}

/// First placement: primary on the first sorted live host, then `replicas` standbys on the
/// next hosts. Does nothing when there are not enough distinct live hosts.
fn place(next: &mut Topology, cluster: &str, replicas: u32, live: &[HostInfo]) {
    let mut hosts: Vec<&str> = live.iter().map(|h| h.host.as_str()).collect();
    hosts.sort_unstable();
    hosts.dedup();
    let needed = replicas as usize + 1;
    if hosts.len() < needed {
        return;
    }

    let mut ordinal = next.next_ordinal;
    let mut members = Vec::with_capacity(needed);
    for host in &hosts[..needed] {
        members.push(Member {
            instance: instance_id(cluster, ordinal),
            host: host.to_string(),
        });
        ordinal += 1;
    }
    next.primary = Some(members[0].instance.clone());
    next.members = members;
    next.next_ordinal = ordinal;
    next.epoch = 1;
}

/// The replicas a commit may wait for: every member except the primary and the retired ones
/// in sync mode, and none in async mode. Postgres waits for any one of them.
fn sync_names(
    next: &Topology,
    mode: ReplicationMode,
    retired: &HashSet<InstanceId>,
) -> Vec<InstanceId> {
    if mode == ReplicationMode::Async {
        return Vec::new();
    }
    next.members
        .iter()
        .filter(|m| next.primary.as_deref() != Some(m.instance.as_str()))
        .filter(|m| !retired.contains(&m.instance))
        .map(|m| m.instance.clone())
        .collect()
}

fn run_action(
    next: &Topology,
    m: &Member,
    mode: ReplicationMode,
    retired: &HashSet<InstanceId>,
) -> CommandAction {
    // A retired member stays stopped. Rejoining it as a replica needs pg_rewind or a rebuild.
    if retired.contains(&m.instance) && next.primary.as_deref() != Some(m.instance.as_str()) {
        return CommandAction::Stop;
    }
    let is_primary = next.primary.as_deref() == Some(m.instance.as_str());
    if is_primary {
        CommandAction::Run {
            role: Role::Primary,
            upstream: None,
            mode,
        }
    } else {
        CommandAction::Run {
            role: Role::Replica,
            upstream: next.primary.clone(),
            mode,
        }
    }
}

fn command(cluster: &str, m: &Member, epoch: u64, action: CommandAction) -> (String, AgentCommand) {
    (
        keys::command(&m.host, &m.instance),
        AgentCommand {
            cluster: cluster.to_string(),
            instance: m.instance.clone(),
            epoch,
            action,
        },
    )
}

/// The status reported for this exact member (same instance and same host).
fn member_status<'a>(statuses: &'a [InstanceStatus], m: &Member) -> Option<&'a InstanceStatus> {
    statuses
        .iter()
        .find(|s| s.instance == m.instance && s.host == m.host)
}

fn member_role(statuses: &[InstanceStatus], m: &Member) -> Option<Role> {
    member_status(statuses, m).map(|s| s.role)
}

/// A member is healthy when its host is live, its database is reachable, it has seen the
/// current epoch, and its role matches the topology: the primary is Primary, and each
/// replica is a Replica that replicates from the primary.
fn member_healthy(
    statuses: &[InstanceStatus],
    live_hosts: &HashSet<&str>,
    m: &Member,
    next: &Topology,
) -> bool {
    // A status outlives its host, so a good-looking status alone proves nothing.
    if !live_hosts.contains(m.host.as_str()) {
        return false;
    }
    let Some(s) = member_status(statuses, m) else {
        return false;
    };
    if !s.db_reachable || s.epoch_seen != next.epoch {
        return false;
    }
    if next.primary.as_deref() == Some(m.instance.as_str()) {
        s.role == Role::Primary
    } else {
        s.role == Role::Replica && s.upstream.as_deref() == next.primary.as_deref()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use common::ReplicationMode;
    use serde_json::json;

    /// `super::plan` with port 6500 free. Tests about ports call `super::plan` directly.
    fn plan(
        spec: &ClusterSpec,
        topo: &Topology,
        statuses: &[InstanceStatus],
        live: &[HostInfo],
        commands: &[(String, AgentCommand)],
    ) -> Plan {
        super::plan(
            spec,
            topo,
            statuses,
            live,
            commands,
            Some(6500),
            &HashSet::new(),
        )
    }

    fn spec(replicas: u32, deleting: bool) -> ClusterSpec {
        ClusterSpec {
            id: "orders".into(),
            replicas,
            mode: ReplicationMode::Async,
            restore: None,
            deleting,
        }
    }

    fn fresh() -> Topology {
        Topology {
            phase: ClusterPhase::Creating,
            epoch: 0,
            primary: None,
            members: Vec::new(),
            sync_names: Vec::new(),
            writer_port: 0,
            next_ordinal: 0,
        }
    }

    fn host(h: &str) -> HostInfo {
        HostInfo {
            host: h.into(),
            agent_url: format!("http://{h}:7000"),
        }
    }

    fn status(
        instance: &str,
        host: &str,
        role: &str,
        epoch_seen: u64,
        upstream: Option<&str>,
    ) -> InstanceStatus {
        serde_json::from_value(json!({
            "instance": instance,
            "host": host,
            "role": role,
            "db_reachable": true,
            "receive_lsn": 0,
            "replay_lsn": 0,
            "timeline": 1,
            "epoch_seen": epoch_seen,
            "upstream": upstream,
            "reported_at": "2026-01-01T00:00:00Z",
        }))
        .unwrap()
    }

    /// Three hosts, replicas 2, placed once. Returns the placement plan.
    fn placed() -> Plan {
        let live = [host("h3"), host("h1"), host("h2")];
        plan(&spec(2, false), &fresh(), &[], &live, &[])
    }

    fn healthy_statuses() -> Vec<InstanceStatus> {
        vec![
            status("orders-0", "h1", "primary", 1, None),
            status("orders-1", "h2", "replica", 1, Some("orders-0")),
            status("orders-2", "h3", "replica", 1, Some("orders-0")),
        ]
    }

    fn action_of(cmds: &[(String, AgentCommand)], instance: &str) -> CommandAction {
        cmds.iter()
            .find(|(_, c)| c.instance == instance)
            .map(|(_, c)| c.action.clone())
            .unwrap()
    }

    #[test]
    fn placement_with_three_hosts() {
        let p = placed();
        assert!(p.changed);
        assert_eq!(p.topology.epoch, 1);
        assert_eq!(p.topology.members.len(), 3);
        let hosts: Vec<&str> = p.topology.members.iter().map(|m| m.host.as_str()).collect();
        assert_eq!(hosts, ["h1", "h2", "h3"], "distinct hosts, sorted order");
        assert_eq!(p.topology.primary.as_deref(), Some("orders-0"));
        assert_eq!(p.topology.members[0].host, "h1");
        assert_eq!(p.primary_put.as_deref(), Some("orders-0"));
        assert_eq!(p.topology.writer_port, 6500);
        assert_eq!(p.commands.len(), 3);
        assert_eq!(
            action_of(&p.commands, "orders-0"),
            CommandAction::Run {
                role: Role::Primary,
                upstream: None,
                mode: ReplicationMode::Async,
            }
        );
        assert_eq!(
            action_of(&p.commands, "orders-1"),
            CommandAction::Run {
                role: Role::Replica,
                upstream: Some("orders-0".into()),
                mode: ReplicationMode::Async,
            }
        );
        assert!(p.delete_keys.is_empty());
    }

    fn sync_spec(deleting: bool) -> ClusterSpec {
        ClusterSpec {
            mode: ReplicationMode::Sync,
            ..spec(2, deleting)
        }
    }

    #[test]
    fn async_placement_has_no_sync_names() {
        assert!(placed().topology.sync_names.is_empty());
    }

    #[test]
    fn sync_placement_lists_every_replica() {
        let live = [host("h1"), host("h2"), host("h3")];
        let p = plan(&sync_spec(false), &fresh(), &[], &live, &[]);
        assert_eq!(p.topology.sync_names, ["orders-1", "orders-2"]);
        assert_eq!(
            action_of(&p.commands, "orders-0"),
            CommandAction::Run {
                role: Role::Primary,
                upstream: None,
                mode: ReplicationMode::Sync,
            }
        );
    }

    #[test]
    fn missing_sync_names_are_filled_once() {
        // Placed as async, then the stored spec is changed to sync.
        let first = placed();
        let live = [host("h1"), host("h2"), host("h3")];
        let filled = plan(
            &sync_spec(false),
            &first.topology,
            &[],
            &live,
            &first.commands,
        );
        assert_eq!(filled.topology.sync_names, ["orders-1", "orders-2"]);
        assert!(filled.changed);

        let again = plan(
            &sync_spec(false),
            &filled.topology,
            &[],
            &live,
            &filled.commands,
        );
        assert!(!again.changed);
    }

    #[test]
    fn deleting_keeps_sync_names() {
        let live = [host("h1"), host("h2"), host("h3")];
        let first = plan(&sync_spec(false), &fresh(), &[], &live, &[]);
        let p = plan(
            &sync_spec(true),
            &first.topology,
            &healthy_statuses(),
            &live,
            &first.commands,
        );
        assert_eq!(p.topology.sync_names, first.topology.sync_names);
    }

    #[test]
    fn not_enough_hosts_changes_nothing() {
        let live = [host("h1"), host("h2")];
        let p = plan(&spec(2, false), &fresh(), &[], &live, &[]);
        assert_eq!(p.topology, fresh());
        assert!(p.commands.is_empty());
        assert!(p.delete_keys.is_empty());
        assert_eq!(p.primary_put, None);
        assert!(!p.changed);
    }

    #[test]
    fn no_free_port_places_nothing() {
        let live = [host("h1"), host("h2"), host("h3")];
        let p = super::plan(
            &spec(2, false),
            &fresh(),
            &[],
            &live,
            &[],
            None,
            &HashSet::new(),
        );
        assert_eq!(p.topology, fresh());
        assert!(p.commands.is_empty());
        assert_eq!(p.primary_put, None);
        assert!(!p.changed);
    }

    #[test]
    fn an_assigned_port_is_kept() {
        let first = placed();
        let live = [host("h1"), host("h2"), host("h3")];
        let p = super::plan(
            &spec(2, false),
            &first.topology,
            &[],
            &live,
            &first.commands,
            Some(6501),
            &HashSet::new(),
        );
        assert_eq!(p.topology.writer_port, 6500);
        assert!(!p.changed);
    }

    #[test]
    fn placed_topology_without_a_port_gets_one_and_a_primary_key() {
        let first = placed();
        let mut old = first.topology.clone();
        old.writer_port = 0;
        let live = [host("h1"), host("h2"), host("h3")];
        let p = super::plan(
            &spec(2, false),
            &old,
            &[],
            &live,
            &first.commands,
            Some(6507),
            &HashSet::new(),
        );
        assert_eq!(p.topology.writer_port, 6507);
        assert_eq!(p.topology.members, old.members);
        assert_eq!(p.primary_put.as_deref(), Some("orders-0"));
        assert!(p.changed);
    }

    #[test]
    fn not_available_without_a_port() {
        let first = placed();
        let mut old = first.topology.clone();
        old.writer_port = 0;
        let live = [host("h1"), host("h2"), host("h3")];
        let p = super::plan(
            &spec(2, false),
            &old,
            &healthy_statuses(),
            &live,
            &first.commands,
            None,
            &HashSet::new(),
        );
        assert_eq!(p.topology.phase, ClusterPhase::Creating);
    }

    #[test]
    fn lowest_free_port_skips_used_ports() {
        let used = HashSet::from([6500, 6502]);
        assert_eq!(lowest_free_port(&(6500..=6502), &used), Some(6501));
        let full = HashSet::from([6500, 6501]);
        assert_eq!(lowest_free_port(&(6500..=6501), &full), None);
    }

    #[test]
    fn placement_is_idempotent() {
        let first = placed();
        let live = [host("h3"), host("h1"), host("h2")];
        let second = plan(
            &spec(2, false),
            &first.topology,
            &[],
            &live,
            &first.commands,
        );
        assert!(!second.changed);
        assert_eq!(second.topology, first.topology);
        assert_eq!(second.commands, first.commands);
        assert_eq!(second.primary_put, None, "the primary key is written once");
        assert!(second.delete_keys.is_empty());
    }

    #[test]
    fn available_when_every_member_is_healthy() {
        let first = placed();
        let live = [host("h3"), host("h1"), host("h2")];
        let p = plan(
            &spec(2, false),
            &first.topology,
            &healthy_statuses(),
            &live,
            &first.commands,
        );
        assert_eq!(p.topology.phase, ClusterPhase::Available);
        assert!(p.changed);
    }

    #[test]
    fn stays_creating_when_a_member_host_is_dead() {
        let first = placed();
        // h3 is gone, but the last status of orders-2 still looks healthy.
        let live = [host("h1"), host("h2")];
        let p = plan(
            &spec(2, false),
            &first.topology,
            &healthy_statuses(),
            &live,
            &first.commands,
        );
        assert_eq!(p.topology.phase, ClusterPhase::Creating);
    }

    #[test]
    fn stays_creating_when_a_replica_is_missing() {
        let first = placed();
        let live = [host("h3"), host("h1"), host("h2")];
        let mut statuses = healthy_statuses();
        statuses.retain(|s| s.instance != "orders-2");
        let p = plan(
            &spec(2, false),
            &first.topology,
            &statuses,
            &live,
            &first.commands,
        );
        assert_eq!(p.topology.phase, ClusterPhase::Creating);
    }

    #[test]
    fn stays_creating_when_a_replica_follows_the_wrong_primary() {
        let first = placed();
        let live = [host("h3"), host("h1"), host("h2")];
        let mut statuses = healthy_statuses();
        statuses[1] = status("orders-1", "h2", "replica", 1, None);
        let p = plan(
            &spec(2, false),
            &first.topology,
            &statuses,
            &live,
            &first.commands,
        );
        assert_eq!(p.topology.phase, ClusterPhase::Creating);
    }

    #[test]
    fn deleting_with_live_hosts_emits_stop_and_deletes_nothing() {
        let first = placed();
        let live = [host("h3"), host("h1"), host("h2")];
        let statuses = healthy_statuses();
        let p = plan(
            &spec(2, true),
            &first.topology,
            &statuses,
            &live,
            &first.commands,
        );
        assert_eq!(p.topology.phase, ClusterPhase::Deleting);
        assert_eq!(p.commands.len(), 3);
        for (_, c) in &p.commands {
            assert_eq!(c.action, CommandAction::Stop);
            assert_eq!(c.epoch, 1);
        }
        assert!(p.delete_keys.is_empty());
        assert!(p.changed);
    }

    #[test]
    fn deleting_when_all_stopped_removes_cluster_keys() {
        let first = placed();
        let live = [host("h3"), host("h1"), host("h2")];
        let statuses = vec![
            status("orders-0", "h1", "stopped", 1, None),
            status("orders-1", "h2", "stopped", 1, None),
            status("orders-2", "h3", "stopped", 1, None),
        ];
        let p = plan(
            &spec(2, true),
            &first.topology,
            &statuses,
            &live,
            &first.commands,
        );
        assert!(p.commands.is_empty());
        assert!(p.delete_keys.contains(&keys::spec("orders")));
        assert!(p.delete_keys.contains(&keys::topology("orders")));
        assert!(p.delete_keys.contains(&keys::primary("orders")));
        assert!(p.delete_keys.contains(&keys::status("orders", "orders-1")));
        assert_eq!(p.primary_put, None);
        for (key, _) in &first.commands {
            assert!(p.delete_keys.contains(key), "{key}");
        }
        assert!(p.changed);
    }

    #[test]
    fn deleting_counts_members_on_dead_hosts_as_done() {
        let first = placed();
        // Only h1 is alive, and it is already stopped.
        let live = [host("h1")];
        let statuses = vec![
            status("orders-0", "h1", "stopped", 1, None),
            status("orders-1", "h2", "replica", 1, Some("orders-0")),
            status("orders-2", "h3", "replica", 1, Some("orders-0")),
        ];
        let p = plan(
            &spec(2, true),
            &first.topology,
            &statuses,
            &live,
            &first.commands,
        );
        assert!(p.commands.is_empty());
        assert!(p.delete_keys.contains(&keys::spec("orders")));
    }

    #[test]
    fn deleting_with_a_dead_member_does_not_loop() {
        // orders-2 sits on h3, which is dead. It gets Stop like the others, replacing its
        // stored Run. The second pass must report no change.
        let first = placed();
        let live = [host("h1"), host("h2")];
        let statuses = vec![
            status("orders-0", "h1", "primary", 1, None),
            status("orders-1", "h2", "replica", 1, Some("orders-0")),
            status("orders-2", "h3", "replica", 1, Some("orders-0")),
        ];
        let pass1 = plan(
            &spec(2, true),
            &first.topology,
            &statuses,
            &live,
            &first.commands,
        );
        assert!(pass1.changed);
        assert_eq!(pass1.commands.len(), 3, "Stop for every member");
        for (_, c) in &pass1.commands {
            assert_eq!(c.action, CommandAction::Stop);
        }

        // Apply pass 1: planned commands replace stored ones at their keys.
        let mut stored = first.commands.clone();
        for (key, cmd) in &pass1.commands {
            if let Some(slot) = stored.iter_mut().find(|(k, _)| k == key) {
                slot.1 = cmd.clone();
            }
        }

        let pass2 = plan(&spec(2, true), &pass1.topology, &statuses, &live, &stored);
        assert!(!pass2.changed, "second pass must not rewrite anything");
        assert!(pass2.delete_keys.is_empty());
    }

    #[test]
    fn stored_command_for_a_non_member_is_deleted() {
        let first = placed();
        let live = [host("h3"), host("h1"), host("h2")];
        let stale = AgentCommand {
            cluster: "orders".into(),
            instance: "orders-9".into(),
            epoch: 1,
            action: CommandAction::Stop,
        };
        let stale_key = keys::command("h1", "orders-9");
        let mut stored = first.commands.clone();
        stored.push((stale_key.clone(), stale));
        let p = plan(&spec(2, false), &first.topology, &[], &live, &stored);
        assert_eq!(p.delete_keys, vec![stale_key]);
        assert!(p.changed);
    }

    #[test]
    fn deleting_a_cluster_that_never_placed_removes_it() {
        let p = plan(&spec(2, true), &fresh(), &[], &[], &[]);
        assert!(p.delete_keys.contains(&keys::spec("orders")));
        assert!(p.delete_keys.contains(&keys::topology("orders")));
    }
    // ---- failover ----

    /// Why it is skipped, the statuses, the live hosts, and the failed set.
    type Case = (
        &'static str,
        Vec<InstanceStatus>,
        Vec<HostInfo>,
        HashSet<InstanceId>,
    );

    fn failed(names: &[&str]) -> HashSet<InstanceId> {
        names.iter().map(|n| n.to_string()).collect()
    }

    fn live3() -> [HostInfo; 3] {
        [host("h1"), host("h2"), host("h3")]
    }

    /// A status with a chosen LSN and reachability.
    fn report(
        instance: &str,
        host: &str,
        role: &str,
        epoch_seen: u64,
        lsn: u64,
        reachable: bool,
    ) -> InstanceStatus {
        let mut s = status(instance, host, role, epoch_seen, None);
        s.receive_lsn = lsn;
        s.db_reachable = reachable;
        s
    }

    /// Statuses of a healthy cluster at epoch 1: orders-2 has the most WAL.
    fn replicas_at(lsn1: u64, lsn2: u64) -> Vec<InstanceStatus> {
        vec![
            report("orders-0", "h1", "primary", 1, 300, false),
            report("orders-1", "h2", "replica", 1, lsn1, true),
            report("orders-2", "h3", "replica", 1, lsn2, true),
        ]
    }

    /// The stored state of an available cluster, with its commands.
    fn available_with(spec: &ClusterSpec) -> (Topology, Vec<(String, AgentCommand)>) {
        let first = super::plan(spec, &fresh(), &[], &live3(), &[], Some(6500), &failed(&[]));
        let mut topo = first.topology;
        topo.phase = ClusterPhase::Available;
        (topo, first.commands)
    }

    fn available() -> (Topology, Vec<(String, AgentCommand)>) {
        available_with(&spec(2, false))
    }

    fn run_failover(
        spec: &ClusterSpec,
        topo: &Topology,
        statuses: &[InstanceStatus],
        live: &[HostInfo],
        commands: &[(String, AgentCommand)],
        failed: &HashSet<InstanceId>,
    ) -> Plan {
        super::plan(spec, topo, statuses, live, commands, Some(6500), failed)
    }

    /// What etcd holds after a plan is applied: its commands replace the stored ones.
    fn stored_after(before: &[(String, AgentCommand)], p: &Plan) -> Vec<(String, AgentCommand)> {
        let mut out: Vec<_> = before
            .iter()
            .filter(|(k, _)| !p.delete_keys.contains(k) && !p.commands.iter().any(|(n, _)| n == k))
            .cloned()
            .collect();
        out.extend(p.commands.iter().cloned());
        out
    }

    fn started() -> (Plan, Vec<(String, AgentCommand)>) {
        let (topo, cmds) = available();
        let p = run_failover(
            &spec(2, false),
            &topo,
            &replicas_at(100, 200),
            &live3(),
            &cmds,
            &failed(&["orders-0"]),
        );
        let stored = stored_after(&cmds, &p);
        (p, stored)
    }

    #[test]
    fn the_replica_with_the_most_wal_is_chosen() {
        let (topo, cmds) = available();
        for (lsn1, lsn2, expected) in [(100, 200, "orders-2"), (500, 200, "orders-1")] {
            let p = run_failover(
                &spec(2, false),
                &topo,
                &replicas_at(lsn1, lsn2),
                &live3(),
                &cmds,
                &failed(&["orders-0"]),
            );
            assert_eq!(p.topology.primary.as_deref(), Some(expected));
        }
    }

    #[test]
    fn a_tie_goes_to_the_lowest_ordinal_compared_as_a_number() {
        let topo = Topology {
            phase: ClusterPhase::Available,
            epoch: 1,
            primary: Some("x-0".into()),
            members: ["x-0", "x-10", "x-2"]
                .iter()
                .zip(["h1", "h2", "h3"])
                .map(|(i, h)| Member {
                    instance: i.to_string(),
                    host: h.to_string(),
                })
                .collect(),
            sync_names: vec![],
            writer_port: 6500,
            next_ordinal: 11,
        };
        let statuses = vec![
            report("x-0", "h1", "primary", 1, 50, false),
            report("x-10", "h2", "replica", 1, 80, true),
            report("x-2", "h3", "replica", 1, 80, true),
        ];
        let sp = ClusterSpec {
            id: "x".into(),
            ..spec(2, false)
        };
        let p = run_failover(&sp, &topo, &statuses, &live3(), &[], &failed(&["x-0"]));
        assert_eq!(p.topology.primary.as_deref(), Some("x-2"), "2 before 10");
        assert_eq!(ordinal("x-10"), 10);
        assert_eq!(ordinal("nodash"), u32::MAX);
    }

    #[test]
    fn unusable_replicas_are_skipped() {
        let (topo, cmds) = available();
        let cases: Vec<Case> = vec![
            (
                "not a replica",
                vec![
                    report("orders-0", "h1", "primary", 1, 300, false),
                    report("orders-1", "h2", "replica", 1, 100, true),
                    report("orders-2", "h3", "fenced", 1, 900, true),
                ],
                live3().to_vec(),
                failed(&["orders-0"]),
            ),
            (
                "database not reachable",
                vec![
                    report("orders-0", "h1", "primary", 1, 300, false),
                    report("orders-1", "h2", "replica", 1, 100, true),
                    report("orders-2", "h3", "replica", 1, 900, false),
                ],
                live3().to_vec(),
                failed(&["orders-0"]),
            ),
            (
                "host not live",
                replicas_at(100, 900),
                vec![host("h1"), host("h2")],
                failed(&["orders-0"]),
            ),
            (
                "behind on epoch",
                vec![
                    report("orders-0", "h1", "primary", 1, 300, false),
                    report("orders-1", "h2", "replica", 1, 100, true),
                    report("orders-2", "h3", "replica", 0, 900, true),
                ],
                live3().to_vec(),
                failed(&["orders-0"]),
            ),
            (
                "failed",
                replicas_at(100, 900),
                live3().to_vec(),
                failed(&["orders-0", "orders-2"]),
            ),
        ];
        for (why, statuses, live, failed) in cases {
            let p = run_failover(&spec(2, false), &topo, &statuses, &live, &cmds, &failed);
            assert_eq!(p.topology.primary.as_deref(), Some("orders-1"), "{why}");
        }
    }

    #[test]
    fn sync_mode_prefers_a_member_of_sync_names() {
        let sp = ClusterSpec {
            mode: ReplicationMode::Sync,
            ..spec(2, false)
        };
        let (mut topo, cmds) = available_with(&sp);
        // orders-2 has more WAL but is not in sync_names.
        topo.sync_names = vec!["orders-1".into()];
        let p = run_failover(
            &sp,
            &topo,
            &replicas_at(100, 900),
            &live3(),
            &cmds,
            &failed(&["orders-0"]),
        );
        assert_eq!(p.topology.primary.as_deref(), Some("orders-1"));
        let Some(FailoverEvent::Started(promotion)) = p.failover else {
            panic!("expected a start");
        };
        assert!(!promotion.sync_fallback);

        // Nobody in sync_names can be used: best replica, with a warning flag.
        topo.sync_names = vec!["orders-9".into()];
        let p = run_failover(
            &sp,
            &topo,
            &replicas_at(100, 900),
            &live3(),
            &cmds,
            &failed(&["orders-0"]),
        );
        assert_eq!(p.topology.primary.as_deref(), Some("orders-2"));
        let Some(FailoverEvent::Started(promotion)) = p.failover else {
            panic!("expected a start");
        };
        assert!(promotion.sync_fallback);
    }

    #[test]
    fn async_mode_ignores_sync_names() {
        let (mut topo, cmds) = available();
        topo.sync_names = vec!["orders-1".into()];
        let p = run_failover(
            &spec(2, false),
            &topo,
            &replicas_at(100, 900),
            &live3(),
            &cmds,
            &failed(&["orders-0"]),
        );
        assert_eq!(p.topology.primary.as_deref(), Some("orders-2"));
    }

    #[test]
    fn no_candidate_changes_nothing() {
        let (topo, cmds) = available();
        let statuses = vec![report("orders-0", "h1", "primary", 1, 300, false)];
        let p = run_failover(
            &spec(2, false),
            &topo,
            &statuses,
            &live3(),
            &cmds,
            &failed(&["orders-0"]),
        );
        assert_eq!(p.topology, topo);
        assert!(!p.changed);
        assert_eq!(
            p.failover,
            Some(FailoverEvent::NoCandidate {
                primary: "orders-0".into()
            })
        );
    }

    #[test]
    fn a_failover_starts_with_a_new_epoch_and_the_right_commands() {
        let (p, _) = started();
        assert!(p.changed);
        assert_eq!(p.topology.phase, ClusterPhase::FailingOver);
        assert_eq!(p.topology.epoch, 2);
        assert_eq!(p.topology.primary.as_deref(), Some("orders-2"));
        assert_eq!(p.primary_put, None, "/primary moves only once confirmed");
        assert_eq!(
            p.topology.members.len(),
            3,
            "the old primary stays a member"
        );
        for (_, c) in &p.commands {
            assert_eq!(c.epoch, 2);
        }
        assert_eq!(
            action_of(&p.commands, "orders-2"),
            CommandAction::Run {
                role: Role::Primary,
                upstream: None,
                mode: ReplicationMode::Async,
            }
        );
        assert_eq!(
            action_of(&p.commands, "orders-1"),
            CommandAction::Run {
                role: Role::Replica,
                upstream: Some("orders-2".into()),
                mode: ReplicationMode::Async,
            }
        );
        assert_eq!(action_of(&p.commands, "orders-0"), CommandAction::Stop);
        let Some(FailoverEvent::Started(promotion)) = &p.failover else {
            panic!("expected a start");
        };
        assert_eq!(promotion.from, "orders-0");
        assert_eq!(promotion.to, "orders-2");
        assert_eq!(promotion.receive_lsn, 200);
        assert_eq!(promotion.epoch, 2);
    }

    #[test]
    fn waiting_for_the_candidate_does_not_loop() {
        let (p, stored) = started();
        // The candidate is still a replica, so nothing is confirmed.
        let again = run_failover(
            &spec(2, false),
            &p.topology,
            &replicas_at(100, 200),
            &live3(),
            &stored,
            &failed(&["orders-0"]),
        );
        assert!(!again.changed);
        assert_eq!(again.topology, p.topology);
        assert_eq!(again.failover, None);
    }

    #[test]
    fn a_confirmed_failover_makes_the_cluster_available_and_moves_primary() {
        let (p, stored) = started();
        let statuses = vec![
            report("orders-0", "h1", "primary", 1, 300, false),
            report("orders-1", "h2", "replica", 2, 100, true),
            report("orders-2", "h3", "primary", 2, 200, true),
        ];
        let done = run_failover(
            &spec(2, false),
            &p.topology,
            &statuses,
            &live3(),
            &stored,
            &failed(&["orders-0"]),
        );
        assert_eq!(done.topology.phase, ClusterPhase::Available);
        assert_eq!(done.topology.epoch, 2);
        assert_eq!(done.primary_put.as_deref(), Some("orders-2"));
        assert_eq!(
            done.failover,
            Some(FailoverEvent::Completed {
                primary: "orders-2".into()
            })
        );
        // The old primary stays stopped, and nothing else changes.
        assert_eq!(action_of(&done.commands, "orders-0"), CommandAction::Stop);

        let stored = stored_after(&stored, &done);
        let again = run_failover(
            &spec(2, false),
            &done.topology,
            &statuses,
            &live3(),
            &stored,
            &failed(&["orders-0"]),
        );
        assert!(!again.changed, "idempotent once completed");
        assert_eq!(again.primary_put, None);
    }

    #[test]
    fn an_unconfirmed_candidate_is_not_promoted_by_a_wrong_status() {
        let (p, stored) = started();
        // Primary role, but still at the old epoch: not confirmed.
        let statuses = vec![
            report("orders-1", "h2", "replica", 2, 100, true),
            report("orders-2", "h3", "primary", 1, 200, true),
        ];
        let again = run_failover(
            &spec(2, false),
            &p.topology,
            &statuses,
            &live3(),
            &stored,
            &failed(&[]),
        );
        assert_eq!(again.topology.phase, ClusterPhase::FailingOver);
    }

    #[test]
    fn a_candidate_that_fails_is_replaced_at_a_higher_epoch() {
        let (p, stored) = started();
        // Replicas are at epoch 2 now. orders-2, the candidate, died.
        let statuses = vec![
            report("orders-1", "h2", "replica", 2, 100, true),
            report("orders-2", "h3", "replica", 2, 200, false),
        ];
        let next = run_failover(
            &spec(2, false),
            &p.topology,
            &statuses,
            &live3(),
            &stored,
            &failed(&["orders-0", "orders-2"]),
        );
        assert_eq!(next.topology.phase, ClusterPhase::FailingOver);
        assert_eq!(next.topology.epoch, 3);
        assert_eq!(next.topology.primary.as_deref(), Some("orders-1"));
        assert_eq!(next.primary_put, None);
        assert_eq!(action_of(&next.commands, "orders-0"), CommandAction::Stop);
        assert_eq!(action_of(&next.commands, "orders-2"), CommandAction::Stop);
        assert!(matches!(next.failover, Some(FailoverEvent::Switched(_))));

        let stored = stored_after(&stored, &next);
        let again = run_failover(
            &spec(2, false),
            &next.topology,
            &statuses,
            &live3(),
            &stored,
            &failed(&["orders-0", "orders-2"]),
        );
        assert!(!again.changed);
    }

    #[test]
    fn a_failed_candidate_with_nobody_left_waits() {
        let (p, stored) = started();
        let statuses = vec![report("orders-2", "h3", "replica", 2, 200, false)];
        let next = run_failover(
            &spec(2, false),
            &p.topology,
            &statuses,
            &live3(),
            &stored,
            &failed(&["orders-0", "orders-1", "orders-2"]),
        );
        assert!(!next.changed);
        assert_eq!(next.topology, p.topology);
        assert!(matches!(
            next.failover,
            Some(FailoverEvent::NoCandidate { .. })
        ));
    }

    #[test]
    fn a_failed_replica_causes_no_failover() {
        let (topo, cmds) = available();
        let p = run_failover(
            &spec(2, false),
            &topo,
            &replicas_at(100, 200),
            &live3(),
            &cmds,
            &failed(&["orders-1"]),
        );
        assert!(!p.changed);
        assert_eq!(p.failover, None);
    }

    #[test]
    fn a_failed_primary_in_a_creating_cluster_causes_nothing() {
        let (mut topo, cmds) = available();
        topo.phase = ClusterPhase::Creating;
        let p = run_failover(
            &spec(2, false),
            &topo,
            &replicas_at(100, 200),
            &live3(),
            &cmds,
            &failed(&["orders-0"]),
        );
        assert_eq!(p.topology.epoch, 1);
        assert_eq!(p.failover, None);
    }

    #[test]
    fn a_failed_primary_in_a_deleting_cluster_follows_the_delete_path() {
        let (topo, cmds) = available();
        let p = run_failover(
            &spec(2, true),
            &topo,
            &replicas_at(100, 200),
            &live3(),
            &cmds,
            &failed(&["orders-0"]),
        );
        assert_eq!(p.topology.phase, ClusterPhase::Deleting);
        assert_eq!(p.topology.epoch, 1);
        assert_eq!(p.failover, None);
        for (_, c) in &p.commands {
            assert_eq!(c.action, CommandAction::Stop);
        }
        // Also while a failover is in progress.
        let (started, stored) = started();
        let p = run_failover(
            &spec(2, true),
            &started.topology,
            &replicas_at(100, 200),
            &live3(),
            &stored,
            &failed(&[]),
        );
        assert_eq!(p.topology.phase, ClusterPhase::Deleting);
        assert_eq!(p.failover, None);
    }

    fn sync_spec_of(replicas: u32) -> ClusterSpec {
        ClusterSpec {
            mode: ReplicationMode::Sync,
            ..spec(replicas, false)
        }
    }

    #[test]
    fn a_failover_that_just_started_drops_the_old_primary_from_sync_names() {
        let sp = sync_spec_of(2);
        let (topo, cmds) = available_with(&sp);
        assert_eq!(topo.sync_names, ["orders-1", "orders-2"]);
        let p = run_failover(
            &sp,
            &topo,
            &replicas_at(100, 200),
            &live3(),
            &cmds,
            &failed(&["orders-0"]),
        );
        assert_eq!(p.topology.primary.as_deref(), Some("orders-2"));
        assert_eq!(p.topology.sync_names, ["orders-1"]);
        assert!(!p.no_standby);
    }

    #[test]
    fn sync_names_stay_without_the_retired_member_after_the_failover() {
        let sp = sync_spec_of(2);
        let (topo, cmds) = available_with(&sp);
        let p = run_failover(
            &sp,
            &topo,
            &replicas_at(100, 200),
            &live3(),
            &cmds,
            &failed(&["orders-0"]),
        );
        let stored = stored_after(&cmds, &p);
        let again = run_failover(
            &sp,
            &p.topology,
            &replicas_at(100, 200),
            &live3(),
            &stored,
            &failed(&["orders-0"]),
        );
        assert_eq!(again.topology.sync_names, ["orders-1"]);
        assert!(!again.changed);
    }

    #[test]
    fn sync_names_are_empty_when_no_standby_is_left() {
        // One replica: after the failover only the new primary and the retired member remain.
        let sp = sync_spec_of(1);
        let first = super::plan(
            &sp,
            &fresh(),
            &[],
            &[host("h1"), host("h2")],
            &[],
            Some(6500),
            &failed(&[]),
        );
        let mut topo = first.topology;
        topo.phase = ClusterPhase::Available;
        let statuses = vec![
            report("orders-0", "h1", "primary", 1, 300, false),
            report("orders-1", "h2", "replica", 1, 200, true),
        ];
        let p = run_failover(
            &sp,
            &topo,
            &statuses,
            &[host("h1"), host("h2")],
            &first.commands,
            &failed(&["orders-0"]),
        );
        assert!(p.topology.sync_names.is_empty());
        assert!(p.no_standby, "the caller is told to warn");
    }

    #[test]
    fn async_clusters_never_report_no_standby() {
        let (topo, cmds) = available();
        let p = run_failover(
            &spec(2, false),
            &topo,
            &replicas_at(100, 200),
            &live3(),
            &cmds,
            &failed(&["orders-0"]),
        );
        assert!(p.topology.sync_names.is_empty());
        assert!(!p.no_standby);
    }
}
