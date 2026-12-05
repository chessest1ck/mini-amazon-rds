//! Pure planning for one cluster. Given what is stored, decide the next topology, the
//! commands agents should run, and the keys to delete. No etcd calls happen here; the
//! reconciler applies the result.
//!
//! Inputs for one cluster: its spec, its topology, its statuses, the live hosts, the
//! stored commands, and a writer port that no cluster uses yet. Callers pass statuses for this cluster only. Commands may include
//! other clusters; only commands whose `cluster` is this cluster are looked at.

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
}

pub fn plan(
    spec: &ClusterSpec,
    topo: &Topology,
    statuses: &[InstanceStatus],
    live: &[HostInfo],
    commands: &[(String, AgentCommand)],
    free_port: Option<u16>,
) -> Plan {
    let cluster = spec.id.as_str();
    let live_hosts: HashSet<&str> = live.iter().map(|h| h.host.as_str()).collect();
    let mut next = topo.clone();
    let mut planned: Vec<(String, AgentCommand)> = Vec::new();
    let mut delete_keys: Vec<String> = Vec::new();
    let mut cluster_removed = false;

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
        // Recomputed every pass, so it follows the mode and the current primary, and fills
        // in topologies that were stored without it.
        next.sync_names = sync_names(&next, spec.mode);
        for m in next.members.clone() {
            let action = run_action(&next, &m, spec.mode);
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

    // A topology stored without a port also has no primary key yet, so write it then too.
    let primary_put = if next.primary != topo.primary || next.writer_port != topo.writer_port {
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
    }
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

/// The replicas a commit may wait for: every member except the primary in sync mode, and
/// none in async mode. Postgres waits for any one of them.
fn sync_names(next: &Topology, mode: ReplicationMode) -> Vec<InstanceId> {
    if mode == ReplicationMode::Async {
        return Vec::new();
    }
    next.members
        .iter()
        .filter(|m| next.primary.as_deref() != Some(m.instance.as_str()))
        .map(|m| m.instance.clone())
        .collect()
}

fn run_action(next: &Topology, m: &Member, mode: ReplicationMode) -> CommandAction {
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
        super::plan(spec, topo, statuses, live, commands, Some(6500))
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
        let p = super::plan(&spec(2, false), &fresh(), &[], &live, &[], None);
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
}
