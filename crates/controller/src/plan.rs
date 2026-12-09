//! Pure planning for one cluster. Given what is stored, decide the next topology, the
//! commands agents should run, and the keys to delete. No etcd calls happen here; the
//! reconciler applies the result.
//!
//! Inputs for one cluster: its spec, its topology, its statuses, the live hosts, the
//! stored commands, a writer port that no cluster uses yet, the members that failure
//! detection has judged `Failed`, and the members that have been gone long enough to replace. Callers pass statuses for this cluster only. Commands may
//! include other clusters; only commands whose `cluster` is this cluster are looked at.
//!
//! Failover lives here too, as a pure step. The saved progress is the topology itself:
//! `phase = FailingOver`, the new epoch and the new primary. Any leader can resume from it.
//! A stored `Stop` command is the record of a member that was retired (the old primary, or a
//! candidate that failed); it stays stopped until it is replaced.
//!
//! Replacing a member is a pure step too. Nothing is rejoined: the old member leaves `members`
//! and gets a `Destroy`, and a new instance with a new ordinal takes its place on a free live
//! host. The `Destroy` stays stored until the instance's status key is gone, which is how the
//! agent says it has removed the instance.

use std::cmp::Reverse;
use std::collections::{HashMap, HashSet};
use std::ops::RangeInclusive;

use common::{
    AgentCommand, ClusterPhase, ClusterSpec, CommandAction, HostInfo, InstanceId, InstanceStatus,
    Member, ReplicationMode, RestoreFrom, Role, Topology, backup_prefix, instance_id, keys,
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
    /// What the replacement step decided this pass, for the caller to log.
    pub replace: Option<ReplaceEvent>,
    /// What the scaling step decided this pass, for the caller to log.
    pub scale: Option<ScaleEvent>,
}

/// Why a member is being replaced.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReplaceReason {
    /// It has a stored `Stop`: the old primary, or a candidate that failed.
    Retired,
    /// Its host has been gone, or its database failed, for the replace-after time.
    Unhealthy,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ReplaceEvent {
    /// `old` is out of the cluster and `new` takes its place on `host`.
    Replaced {
        old: InstanceId,
        /// Where `old` runs, and so where its `Destroy` is stored.
        old_host: String,
        new: InstanceId,
        host: String,
        reason: ReplaceReason,
    },
    /// `old` should be replaced but no live host is free. Nothing was changed.
    NoHost { old: InstanceId },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ScaleEvent {
    /// A new replica `instance` was added on `host`.
    Added { instance: InstanceId, host: String },
    /// `instance`, which ran on `host`, left the cluster and is destroyed.
    Removed { instance: InstanceId, host: String },
    /// The cluster should have `want` members but has `have`, and no live host is free.
    /// Nothing was changed.
    NoHost { want: usize, have: usize },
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

// One input per kind of stored or observed fact, so the callers and tests stay plain.
#[allow(clippy::too_many_arguments)]
pub fn plan(
    spec: &ClusterSpec,
    topo: &Topology,
    statuses: &[InstanceStatus],
    live: &[HostInfo],
    commands: &[(String, AgentCommand)],
    free_port: Option<u16>,
    failed: &HashSet<InstanceId>,
    replaceable: &HashSet<InstanceId>,
) -> Plan {
    let cluster = spec.id.as_str();
    let live_hosts: HashSet<&str> = live.iter().map(|h| h.host.as_str()).collect();
    let mut next = topo.clone();
    let mut planned: Vec<(String, AgentCommand)> = Vec::new();
    let mut delete_keys: Vec<String> = Vec::new();
    let mut cluster_removed = false;
    let mut failover = None;
    let mut no_standby = false;
    let mut replace = None;
    let mut scale = None;
    // Members kept stopped: a stored Stop is written in the same transaction as the topology
    // change that retired the member, so it survives a restart of the controller.
    let mut retired = retired_members(commands, cluster);

    if spec.deleting {
        next.phase = ClusterPhase::Deleting;
        // Done when every member is stopped, its host is gone, or it never reported a
        // status (it never started, e.g. a replica held back during a restore; if a container
        // does exist, the agent's cleanup removes it as a leftover of a deleted cluster).
        // A cluster with no members is also done.
        let all_stopped = next.members.iter().all(|m| {
            !live_hosts.contains(m.host.as_str())
                || matches!(member_role(statuses, m), None | Some(Role::Stopped))
        });
        if all_stopped {
            cluster_removed = true;
            delete_keys.push(keys::spec(cluster));
            delete_keys.push(keys::topology(cluster));
            delete_keys.push(keys::primary(cluster));
            delete_keys.push(keys::backups(cluster));
            delete_keys.push(keys::backup_request(cluster));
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
        // One replacement per pass, and none in a pass that starts or confirms a failover. Also
        // none while the primary has failed with no candidate: a new replica would copy from a
        // dead primary and never become healthy.
        let primary_failed = next.primary.as_ref().is_some_and(|p| failed.contains(p));
        if topo.phase == ClusterPhase::Available
            && next.phase == ClusterPhase::Available
            && !primary_failed
        {
            replace = replace_step(cluster, &mut next, &live_hosts, live, &retired, replaceable);
            if let Some(ReplaceEvent::Replaced { old, old_host, .. }) = &replace {
                let old = Member {
                    instance: old.clone(),
                    host: old_host.clone(),
                };
                planned.push(command(cluster, &old, next.epoch, CommandAction::Destroy));
            }
            // One membership change per pass: scale only when nothing was replaced.
            if replace.is_none() {
                scale = scale_step(
                    cluster,
                    &mut next,
                    spec.replicas,
                    &live_hosts,
                    live,
                    &retired,
                );
                if let Some(ScaleEvent::Removed { instance, host }) = &scale {
                    let old = Member {
                        instance: instance.clone(),
                        host: host.clone(),
                    };
                    planned.push(command(cluster, &old, next.epoch, CommandAction::Destroy));
                }
            }
        }
        // Recomputed every pass, so it follows the mode and the current primary, and fills
        // in topologies that were stored without it.
        // After the failover step, so `retired` already holds an old primary that was just
        // replaced: Postgres must not wait for a standby that is stopped.
        next.sync_names = sync_names(&next, spec.mode, &retired);
        // With nobody to wait for, sync mode stalls writes until a standby exists. The mode
        // is left alone: acknowledging writes that no replica has would break the promise.
        no_standby = spec.mode == ReplicationMode::Sync
            && !next.members.is_empty()
            && next.sync_names.is_empty();
        // While a restored cluster is being created, its primary replays archived WAL and
        // promotes itself. Replicas wait until it has: they would copy from a server that is
        // still in recovery. Once the phase is no longer Creating the restore source is dropped.
        let restore = spec
            .restore
            .as_ref()
            .filter(|_| next.phase == ClusterPhase::Creating)
            .map(|src| RestoreFrom {
                prefix: backup_prefix(&src.from_cluster),
                target_time: src.target_time,
            });
        let primary_promoted = restore.is_none()
            || next.members.iter().any(|m| {
                next.primary.as_deref() == Some(m.instance.as_str())
                    && live_hosts.contains(m.host.as_str())
                    && member_status(statuses, m)
                        .is_some_and(|s| s.role == Role::Primary && s.db_reachable)
            });
        for m in next.members.clone() {
            let mut action = run_action(&next, &m, spec.mode, &retired);
            let is_primary = next.primary.as_deref() == Some(m.instance.as_str());
            if let CommandAction::Run { restore: slot, .. } = &mut action {
                if is_primary {
                    slot.clone_from(&restore);
                } else if !primary_promoted {
                    continue;
                }
            }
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

    // A stored command for this cluster that does not belong to a member is stale, except a
    // `Destroy` whose instance still has a status key: the agent deletes that key when it has
    // removed the instance, so until then the `Destroy` must stay. For a host that is down it
    // stays until the host comes back. Skipped when the cluster is removed, because every
    // command is already in delete_keys.
    if !cluster_removed {
        for (key, cmd) in commands.iter().filter(|(_, c)| c.cluster == cluster) {
            let is_member = next.members.iter().any(|m| m.instance == cmd.instance);
            let being_destroyed = cmd.action == CommandAction::Destroy
                && statuses.iter().any(|s| s.instance == cmd.instance);
            // A command planned in this pass under the same key replaces the stored one.
            let rewritten = planned.iter().any(|(k, _)| k == key);
            if !is_member && !being_destroyed && !rewritten {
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
        replace,
        scale,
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

/// Replace one member that is gone, if there is one: the lowest ordinal among the retired
/// members and the `replaceable` ones, never the primary. The new member takes the first sorted
/// live host that holds no other member (the old one's host is free once it is removed, so a
/// retired member on a live host can be replaced on that same host: the new instance has another
/// name and another volume). With no such host nothing changes. Epoch and primary stay as they
/// are, because this is not a failover.
///
fn replace_step(
    cluster: &str,
    next: &mut Topology,
    live_hosts: &HashSet<&str>,
    live: &[HostInfo],
    retired: &HashSet<InstanceId>,
    replaceable: &HashSet<InstanceId>,
) -> Option<ReplaceEvent> {
    let primary = next.primary.as_deref()?;
    let mut gone: Vec<&Member> = next
        .members
        .iter()
        .filter(|m| m.instance != primary)
        .filter(|m| retired.contains(&m.instance) || replaceable.contains(&m.instance))
        .collect();
    gone.sort_by_key(|m| ordinal(&m.instance));
    let first = gone.first()?.instance.clone();

    let mut hosts: Vec<&str> = live.iter().map(|h| h.host.as_str()).collect();
    hosts.sort_unstable();
    hosts.dedup();
    // The first one that has a host: a member on a dead host frees nothing, so the next
    // one may be the only one that can be replaced.
    for old in gone {
        let free = hosts.iter().find(|h| {
            live_hosts.contains(**h)
                && !next
                    .members
                    .iter()
                    .any(|m| m.instance != old.instance && m.host == **h)
        });
        let Some(&host) = free else { continue };
        let old = old.clone();
        let new = Member {
            instance: instance_id(cluster, next.next_ordinal),
            host: host.to_string(),
        };
        let reason = if retired.contains(&old.instance) {
            ReplaceReason::Retired
        } else {
            ReplaceReason::Unhealthy
        };
        next.next_ordinal += 1;
        next.members.retain(|m| m.instance != old.instance);
        next.members.push(new.clone());
        return Some(ReplaceEvent::Replaced {
            old: old.instance,
            old_host: old.host,
            new: new.instance,
            host: new.host,
            reason,
        });
    }
    Some(ReplaceEvent::NoHost { old: first })
}

/// Move the member count toward `spec_replicas + 1`, one member per call. Up: a new member on
/// the first sorted live host that holds no member of this cluster. Down: remove a non-primary
/// member, a retired one first, else the highest ordinal; the caller stores its `Destroy`. The
/// primary is never removed. Epoch and primary stay as they are.
fn scale_step(
    cluster: &str,
    next: &mut Topology,
    spec_replicas: u32,
    live_hosts: &HashSet<&str>,
    live: &[HostInfo],
    retired: &HashSet<InstanceId>,
) -> Option<ScaleEvent> {
    let want = spec_replicas as usize + 1;
    let have = next.members.len();
    if have < want {
        let mut hosts: Vec<&str> = live.iter().map(|h| h.host.as_str()).collect();
        hosts.sort_unstable();
        hosts.dedup();
        let free = hosts
            .into_iter()
            .find(|h| live_hosts.contains(h) && !next.members.iter().any(|m| m.host == *h));
        let Some(host) = free else {
            return Some(ScaleEvent::NoHost { want, have });
        };
        let new = Member {
            instance: instance_id(cluster, next.next_ordinal),
            host: host.to_string(),
        };
        next.next_ordinal += 1;
        next.members.push(new.clone());
        return Some(ScaleEvent::Added {
            instance: new.instance,
            host: new.host,
        });
    }
    if have > want {
        let primary = next.primary.as_deref();
        let victim = next
            .members
            .iter()
            .filter(|m| Some(m.instance.as_str()) != primary)
            .max_by_key(|m| (retired.contains(&m.instance), ordinal(&m.instance)))?
            .clone();
        next.members.retain(|m| m.instance != victim.instance);
        return Some(ScaleEvent::Removed {
            instance: victim.instance,
            host: victim.host,
        });
    }
    None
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
            restore: None,
        }
    } else {
        CommandAction::Run {
            role: Role::Replica,
            upstream: next.primary.clone(),
            mode,
            restore: None,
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
    use common::{ReplicationMode, RestoreSource};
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

    fn restore_spec(replicas: u32) -> ClusterSpec {
        ClusterSpec {
            restore: Some(RestoreSource {
                from_cluster: "src".into(),
                target_time: Some("2026-12-09T10:00:00Z".parse().unwrap()),
            }),
            ..spec(replicas, false)
        }
    }

    fn restore_plan(sp: &ClusterSpec, topo: &Topology, statuses: &[InstanceStatus], cmds: &[(String, AgentCommand)]) -> Plan {
        let live = [host("h1"), host("h2"), host("h3")];
        super::plan(sp, topo, statuses, &live, cmds, Some(6500), &HashSet::new(), &HashSet::new())
    }

    #[test]
    fn restore_primary_gets_restore_source() {
        let p = restore_plan(&restore_spec(2), &fresh(), &[], &[]);
        let CommandAction::Run { role: Role::Primary, restore, .. } = action_of(&p.commands, "orders-0") else {
            panic!("expected a primary Run")
        };
        let r = restore.expect("restore source");
        assert_eq!(r.prefix, "s3://minirds-backups/src");
        assert_eq!(r.target_time, Some("2026-12-09T10:00:00Z".parse().unwrap()));
    }

    #[test]
    fn restore_holds_replicas_until_primary_promoted() {
        let sp = restore_spec(2);
        let first = restore_plan(&sp, &fresh(), &[], &[]);
        assert_eq!(first.commands.len(), 1, "only the primary has a command");
        // Still recovering: the agent reports it as a replica.
        let recovering = [status("orders-0", "h1", "replica", 1, None)];
        let p = restore_plan(&sp, &first.topology, &recovering, &first.commands);
        assert_eq!(p.commands.len(), 1);
        assert_eq!(p.topology.phase, ClusterPhase::Creating);
    }

    #[test]
    fn restore_replicas_start_after_promotion() {
        let sp = restore_spec(2);
        let first = restore_plan(&sp, &fresh(), &[], &[]);
        let promoted = [status("orders-0", "h1", "primary", 1, None)];
        let p = restore_plan(&sp, &first.topology, &promoted, &first.commands);
        assert_eq!(p.commands.len(), 3);
        assert!(matches!(
            action_of(&p.commands, "orders-1"),
            CommandAction::Run { role: Role::Replica, restore: None, .. }
        ));
        // The primary keeps its restore source while the cluster is still Creating.
        assert!(matches!(
            action_of(&p.commands, "orders-0"),
            CommandAction::Run { restore: Some(_), .. }
        ));
        // Everything healthy: Available, and the restore source is dropped on the next pass.
        let healthy = healthy_statuses();
        let done = restore_plan(&sp, &p.topology, &healthy, &p.commands);
        assert_eq!(done.topology.phase, ClusterPhase::Available);
        let after = restore_plan(&sp, &done.topology, &healthy, &done.commands);
        assert!(after.commands.iter().all(|(_, c)| matches!(c.action, CommandAction::Run { restore: None, .. })));
    }

    #[test]
    fn normal_create_has_no_restore() {
        let p = placed();
        assert_eq!(p.commands.len(), 3);
        assert!(p.commands.iter().all(|(_, c)| matches!(c.action, CommandAction::Run { restore: None, .. })));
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
                restore: None,
            }
        );
        assert_eq!(
            action_of(&p.commands, "orders-1"),
            CommandAction::Run {
                role: Role::Replica,
                upstream: Some("orders-0".into()),
                mode: ReplicationMode::Async,
                restore: None,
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
                restore: None,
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
    fn deleting_counts_a_member_that_never_reported_as_done() {
        // A restore whose primary never promoted: a replica was held back and never started.
        let first = placed();
        let live = [host("h1"), host("h2"), host("h3")];
        let statuses = vec![
            status("orders-0", "h1", "stopped", 1, None),
            status("orders-1", "h2", "stopped", 1, None),
        ];
        let p = plan(
            &spec(2, true),
            &first.topology,
            &statuses,
            &live,
            &first.commands,
        );
        assert!(p.delete_keys.contains(&keys::spec("orders")));
    }

    #[test]
    fn deleting_waits_for_a_member_that_is_still_running() {
        let first = placed();
        let live = [host("h1"), host("h2"), host("h3")];
        let statuses = vec![
            status("orders-0", "h1", "stopped", 1, None),
            status("orders-1", "h2", "replica", 1, Some("orders-0")),
        ];
        let p = plan(
            &spec(2, true),
            &first.topology,
            &statuses,
            &live,
            &first.commands,
        );
        assert!(!p.delete_keys.contains(&keys::spec("orders")));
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
        let first = super::plan(
            spec,
            &fresh(),
            &[],
            &live3(),
            &[],
            Some(6500),
            &failed(&[]),
            &HashSet::new(),
        );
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
        super::plan(
            spec,
            topo,
            statuses,
            live,
            commands,
            Some(6500),
            failed,
            &HashSet::new(),
        )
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
                restore: None,
            }
        );
        assert_eq!(
            action_of(&p.commands, "orders-1"),
            CommandAction::Run {
                role: Role::Replica,
                upstream: Some("orders-2".into()),
                mode: ReplicationMode::Async,
                restore: None,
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
        // The old primary stays stopped in this pass: a failover pass replaces nothing.
        assert_eq!(action_of(&done.commands, "orders-0"), CommandAction::Stop);
        assert_eq!(done.replace, None);

        // The next pass replaces it, and the pass after that has nothing left to do.
        let stored = stored_after(&stored, &done);
        let next = run_failover(
            &spec(2, false),
            &done.topology,
            &statuses,
            &live3(),
            &stored,
            &failed(&["orders-0"]),
        );
        assert!(matches!(next.replace, Some(ReplaceEvent::Replaced { .. })));
        assert_eq!(next.primary_put, None);
        let stored = stored_after(&stored, &next);
        let again = run_failover(
            &spec(2, false),
            &next.topology,
            &statuses,
            &live3(),
            &stored,
            &failed(&["orders-0"]),
        );
        assert!(!again.changed, "idempotent once completed and replaced");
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
            &HashSet::new(),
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

    // --- replacing members ---

    fn live4() -> Vec<HostInfo> {
        vec![host("h1"), host("h2"), host("h3"), host("h4")]
    }

    fn healthy_at(epoch: u64) -> Vec<InstanceStatus> {
        vec![
            report("orders-0", "h1", "primary", epoch, 300, true),
            report("orders-1", "h2", "replica", epoch, 100, true),
            report("orders-2", "h3", "replica", epoch, 200, true),
        ]
    }

    /// The stored commands with `instance` turned into a stored `Stop`, as a failover leaves it.
    fn retire(cmds: &[(String, AgentCommand)], instance: &str) -> Vec<(String, AgentCommand)> {
        cmds.iter()
            .cloned()
            .map(|(k, mut c)| {
                if c.instance == instance {
                    c.action = CommandAction::Stop;
                }
                (k, c)
            })
            .collect()
    }

    fn run_replace(
        sp: &ClusterSpec,
        topo: &Topology,
        statuses: &[InstanceStatus],
        live: &[HostInfo],
        cmds: &[(String, AgentCommand)],
        replaceable: &[&str],
    ) -> Plan {
        let set = failed(replaceable);
        super::plan(
            sp,
            topo,
            statuses,
            live,
            cmds,
            Some(6500),
            &failed(&[]),
            &set,
        )
    }

    /// The statuses of the cluster after the agent destroyed orders-1 and deleted its key.
    fn without_orders_1() -> Vec<InstanceStatus> {
        let mut s = healthy_at(1);
        s.retain(|x| x.instance != "orders-1");
        s
    }

    fn members_of(t: &Topology) -> Vec<(&str, &str)> {
        t.members
            .iter()
            .map(|m| (m.instance.as_str(), m.host.as_str()))
            .collect()
    }

    #[test]
    fn a_retired_replica_is_replaced_at_once() {
        let (topo, cmds) = available();
        let stored = retire(&cmds, "orders-1");
        let p = run_replace(
            &spec(2, false),
            &topo,
            &healthy_at(1),
            &live4(),
            &stored,
            &[],
        );
        assert!(p.changed);
        // h2 is free once orders-1 is out, and it is the first host in sorted order.
        assert_eq!(
            p.replace,
            Some(ReplaceEvent::Replaced {
                old: "orders-1".into(),
                old_host: "h2".into(),
                new: "orders-3".into(),
                host: "h2".into(),
                reason: ReplaceReason::Retired,
            })
        );
        assert_eq!(
            members_of(&p.topology),
            [("orders-0", "h1"), ("orders-2", "h3"), ("orders-3", "h2")]
        );
        assert_eq!(p.topology.next_ordinal, 4);
        assert_eq!(p.topology.epoch, topo.epoch, "not a failover");
        assert_eq!(p.topology.primary, topo.primary);
        assert_eq!(p.topology.phase, ClusterPhase::Available);
        assert_eq!(p.primary_put, None);
        assert_eq!(
            action_of(&p.commands, "orders-3"),
            CommandAction::Run {
                role: Role::Replica,
                upstream: Some("orders-0".into()),
                mode: ReplicationMode::Async,
                restore: None,
            }
        );
        let (key, destroy) = p
            .commands
            .iter()
            .find(|(_, c)| c.instance == "orders-1")
            .unwrap();
        assert_eq!(key, &keys::command("h2", "orders-1"));
        assert_eq!(destroy.action, CommandAction::Destroy);
        assert_eq!(destroy.epoch, topo.epoch);
        assert!(
            !p.delete_keys.contains(key),
            "the Destroy replaces the stored Stop"
        );
    }

    #[test]
    fn a_replaceable_replica_goes_to_the_spare_host() {
        let (topo, cmds) = available();
        // h2 is dead, so only h1, h3 and h4 are live.
        let live = [host("h1"), host("h3"), host("h4")];
        let p = run_replace(
            &spec(2, false),
            &topo,
            &healthy_at(1),
            &live,
            &cmds,
            &["orders-1"],
        );
        assert_eq!(
            members_of(&p.topology),
            [("orders-0", "h1"), ("orders-2", "h3"), ("orders-3", "h4")]
        );
        assert!(matches!(
            p.replace,
            Some(ReplaceEvent::Replaced {
                reason: ReplaceReason::Unhealthy,
                ..
            })
        ));
        // The Destroy waits under the dead host's key and runs when it comes back.
        let (key, c) = p
            .commands
            .iter()
            .find(|(_, c)| c.instance == "orders-1")
            .unwrap();
        assert_eq!(key, &keys::command("h2", "orders-1"));
        assert_eq!(c.action, CommandAction::Destroy);
    }

    #[test]
    fn a_member_that_is_not_replaceable_stays() {
        let (topo, cmds) = available();
        let p = run_replace(&spec(2, false), &topo, &healthy_at(1), &live4(), &cmds, &[]);
        assert_eq!(p.replace, None);
        assert_eq!(p.topology, topo);
        assert!(!p.changed);
    }

    #[test]
    fn the_primary_is_never_replaced() {
        let (topo, cmds) = available();
        let p = run_replace(
            &spec(2, false),
            &topo,
            &healthy_at(1),
            &live4(),
            &cmds,
            &["orders-0"],
        );
        assert_eq!(p.replace, None);
        assert_eq!(p.topology, topo);
        // Not even a stored Stop on the primary makes it replaceable.
        let stored = retire(&cmds, "orders-0");
        let p = run_replace(
            &spec(2, false),
            &topo,
            &healthy_at(1),
            &live4(),
            &stored,
            &[],
        );
        assert_eq!(p.replace, None);
    }

    #[test]
    fn nothing_is_replaced_outside_the_available_phase() {
        let (topo, cmds) = available();
        let stored = retire(&cmds, "orders-1");
        for phase in [ClusterPhase::Creating, ClusterPhase::FailingOver] {
            let t = Topology {
                phase,
                ..topo.clone()
            };
            let p = run_replace(
                &spec(2, false),
                &t,
                &healthy_at(1),
                &live4(),
                &stored,
                &["orders-2"],
            );
            assert_eq!(p.replace, None, "{phase:?}");
            assert_eq!(p.topology.members, t.members, "{phase:?}");
        }
        let p = run_replace(
            &spec(2, true),
            &topo,
            &healthy_at(1),
            &live4(),
            &stored,
            &["orders-2"],
        );
        assert_eq!(p.replace, None, "deleting");
    }

    #[test]
    fn a_pass_that_starts_a_failover_replaces_nothing() {
        let (topo, cmds) = available();
        let stored = retire(&cmds, "orders-1");
        let set = failed(&["orders-2"]);
        let p = super::plan(
            &spec(2, false),
            &topo,
            &replicas_at(100, 200),
            &live4(),
            &stored,
            Some(6500),
            &failed(&["orders-0"]),
            &set,
        );
        assert!(matches!(p.failover, Some(FailoverEvent::Started(_))));
        assert_eq!(p.replace, None);
    }

    #[test]
    fn with_no_free_host_nothing_changes() {
        let (topo, cmds) = available();
        // h2 is dead and there is no fourth host.
        let live = [host("h1"), host("h3")];
        let p = run_replace(
            &spec(2, false),
            &topo,
            &healthy_at(1),
            &live,
            &cmds,
            &["orders-1"],
        );
        assert_eq!(
            p.replace,
            Some(ReplaceEvent::NoHost {
                old: "orders-1".into()
            })
        );
        assert_eq!(p.topology, topo);
        assert!(!p.changed);
    }

    #[test]
    fn one_replacement_per_pass_lowest_ordinal_first() {
        // orders-2 and orders-10 are both gone. Compared as numbers, 2 comes before 10.
        let topo = Topology {
            phase: ClusterPhase::Available,
            epoch: 3,
            primary: Some("orders-0".into()),
            members: vec![
                Member {
                    instance: "orders-0".into(),
                    host: "h1".into(),
                },
                Member {
                    instance: "orders-10".into(),
                    host: "h2".into(),
                },
                Member {
                    instance: "orders-2".into(),
                    host: "h3".into(),
                },
            ],
            sync_names: Vec::new(),
            writer_port: 6500,
            next_ordinal: 11,
        };
        let live = [host("h1"), host("h4"), host("h5")];
        let p = run_replace(
            &spec(2, false),
            &topo,
            &[],
            &live,
            &[],
            &["orders-10", "orders-2"],
        );
        let Some(ReplaceEvent::Replaced { old, new, .. }) = &p.replace else {
            panic!("expected a replacement, got {:?}", p.replace)
        };
        assert_eq!((old.as_str(), new.as_str()), ("orders-2", "orders-11"));
        assert!(p.topology.members.iter().any(|m| m.instance == "orders-10"));
    }

    #[test]
    fn a_member_with_no_host_does_not_block_one_that_has_one() {
        // orders-1 (lowest) is on a dead host and nothing else is free, but retiring orders-2
        // frees h3, which is live.
        let (topo, cmds) = available();
        let stored = retire(&cmds, "orders-2");
        let live = [host("h1"), host("h3")];
        let p = run_replace(
            &spec(2, false),
            &topo,
            &healthy_at(1),
            &live,
            &stored,
            &["orders-1"],
        );
        let Some(ReplaceEvent::Replaced { old, host, .. }) = &p.replace else {
            panic!("expected a replacement, got {:?}", p.replace)
        };
        assert_eq!((old.as_str(), host.as_str()), ("orders-2", "h3"));
    }

    #[test]
    fn the_destroy_stays_until_the_status_key_is_gone() {
        let (topo, cmds) = available();
        let stored = retire(&cmds, "orders-1");
        let first = run_replace(
            &spec(2, false),
            &topo,
            &healthy_at(1),
            &live4(),
            &stored,
            &[],
        );
        let stored = stored_after(&stored, &first);
        let destroy_key = keys::command("h2", "orders-1");

        // The agent has not removed it yet: its status key is still there.
        let mut with_status = without_orders_1();
        with_status.push(report("orders-1", "h2", "stopped", 1, 100, false));
        let p = run_replace(
            &spec(2, false),
            &first.topology,
            &with_status,
            &live4(),
            &stored,
            &[],
        );
        assert!(!p.delete_keys.contains(&destroy_key));
        assert!(!p.changed);

        // The agent removed the instance and its status key.
        let p = run_replace(
            &spec(2, false),
            &first.topology,
            &without_orders_1(),
            &live4(),
            &stored,
            &[],
        );
        assert_eq!(p.delete_keys, [destroy_key]);
        assert!(p.changed);
    }

    #[test]
    fn a_stale_run_or_stop_for_a_removed_member_is_deleted() {
        let (topo, cmds) = available();
        let stored = retire(&cmds, "orders-1");
        let first = run_replace(
            &spec(2, false),
            &topo,
            &healthy_at(1),
            &live4(),
            &stored,
            &[],
        );
        // A Run for orders-1 is somehow stored again under another host's key.
        let stale = (
            keys::command("h3", "orders-1"),
            AgentCommand {
                cluster: "orders".into(),
                instance: "orders-1".into(),
                epoch: 1,
                action: CommandAction::Run {
                    role: Role::Replica,
                    upstream: Some("orders-0".into()),
                    mode: ReplicationMode::Async,
                    restore: None,
                },
            },
        );
        let mut stored = stored_after(&stored, &first);
        stored.push(stale.clone());
        let mut with_status = without_orders_1();
        with_status.push(report("orders-1", "h2", "stopped", 1, 100, false));
        let p = run_replace(
            &spec(2, false),
            &first.topology,
            &with_status,
            &live4(),
            &stored,
            &[],
        );
        assert_eq!(
            p.delete_keys,
            [stale.0],
            "only the Run goes; the Destroy stays"
        );
    }

    #[test]
    fn a_new_ordinal_is_never_reused() {
        let (topo, cmds) = available();
        let live = live4();
        let first = run_replace(
            &spec(2, false),
            &topo,
            &healthy_at(1),
            &live,
            &retire(&cmds, "orders-1"),
            &[],
        );
        assert_eq!(first.topology.next_ordinal, 4);
        let stored = stored_after(&retire(&cmds, "orders-1"), &first);
        // Now orders-3 (the new member) is retired too and gets replaced.
        let stored = retire(&stored, "orders-3");
        let second = run_replace(&spec(2, false), &first.topology, &[], &live, &stored, &[]);
        let Some(ReplaceEvent::Replaced { new, .. }) = &second.replace else {
            panic!("expected a replacement, got {:?}", second.replace)
        };
        assert_eq!(new, "orders-4");
        assert_eq!(second.topology.next_ordinal, 5);
        assert!(
            !second
                .topology
                .members
                .iter()
                .any(|m| m.instance == "orders-1")
        );
    }

    #[test]
    fn sync_names_follow_the_new_members() {
        let sp = sync_spec_of(2);
        let (topo, cmds) = available_with(&sp);
        assert_eq!(topo.sync_names, ["orders-1", "orders-2"]);
        let stored = retire(&cmds, "orders-1");
        let p = run_replace(&sp, &topo, &healthy_at(1), &live4(), &stored, &[]);
        assert_eq!(p.topology.sync_names, ["orders-2", "orders-3"]);
        assert!(!p.no_standby);
    }

    #[test]
    fn replacing_is_idempotent_with_and_without_the_old_status_key() {
        let (topo, cmds) = available();
        let stored = retire(&cmds, "orders-1");
        let first = run_replace(
            &spec(2, false),
            &topo,
            &healthy_at(1),
            &live4(),
            &stored,
            &[],
        );
        let after = stored_after(&stored, &first);

        // With the old status key: the Destroy is kept and nothing changes.
        let mut with = without_orders_1();
        with.push(report("orders-1", "h2", "stopped", 1, 100, false));
        let again = run_replace(
            &spec(2, false),
            &first.topology,
            &with,
            &live4(),
            &after,
            &[],
        );
        assert!(!again.changed, "waiting for the agent is not a change");
        assert_eq!(again.replace, None);

        // Without it: the Destroy is deleted once, and then nothing changes.
        let gone = run_replace(
            &spec(2, false),
            &first.topology,
            &without_orders_1(),
            &live4(),
            &after,
            &[],
        );
        assert!(gone.changed);
        let after = stored_after(&after, &gone);
        let again = run_replace(
            &spec(2, false),
            &gone.topology,
            &without_orders_1(),
            &live4(),
            &after,
            &[],
        );
        assert!(!again.changed);
        assert_eq!(again.topology, first.topology);
    }

    #[test]
    fn nothing_is_replaced_while_the_primary_has_failed_with_no_candidate() {
        let (topo, cmds) = available();
        let stored = retire(&cmds, "orders-1");
        // The only other replica is on a dead host, so there is no candidate.
        let live = [host("h1"), host("h4")];
        let set = failed(&["orders-1"]);
        let p = super::plan(
            &spec(2, false),
            &topo,
            &replicas_at(100, 200),
            &live,
            &stored,
            Some(6500),
            &failed(&["orders-0"]),
            &set,
        );
        assert!(matches!(
            p.failover,
            Some(FailoverEvent::NoCandidate { .. })
        ));
        assert_eq!(p.replace, None);
        assert_eq!(p.topology.members, topo.members);
    }

    // --- scaling ---

    fn live5() -> Vec<HostInfo> {
        vec![host("h1"), host("h2"), host("h3"), host("h4"), host("h5")]
    }

    fn run_scale(sp: &ClusterSpec, topo: &Topology, live: &[HostInfo], cmds: &[(String, AgentCommand)]) -> Plan {
        super::plan(
            sp,
            topo,
            &healthy_at(1),
            live,
            cmds,
            Some(6500),
            &failed(&[]),
            &HashSet::new(),
        )
    }

    #[test]
    fn scale_up_adds_one_member_per_pass() {
        let (topo, cmds) = available();
        // Two more replicas wanted: the first pass adds only orders-3, on the lowest free host.
        let sp = spec(4, false);
        let first = run_scale(&sp, &topo, &live5(), &cmds);
        assert_eq!(
            first.scale,
            Some(ScaleEvent::Added {
                instance: "orders-3".into(),
                host: "h4".into()
            })
        );
        assert_eq!(first.topology.members.len(), 4);
        assert_eq!(first.topology.next_ordinal, 4);
        assert_eq!(first.topology.primary, topo.primary);
        assert_eq!(first.topology.epoch, topo.epoch);
        assert_eq!(
            action_of(&first.commands, "orders-3"),
            CommandAction::Run {
                role: Role::Replica,
                upstream: Some("orders-0".into()),
                mode: ReplicationMode::Async,
                restore: None,
            }
        );
        assert!(first.changed);

        let stored = stored_after(&cmds, &first);
        let second = run_scale(&sp, &first.topology, &live5(), &stored);
        assert_eq!(
            second.scale,
            Some(ScaleEvent::Added {
                instance: "orders-4".into(),
                host: "h5".into()
            })
        );
        assert_eq!(second.topology.members.len(), 5);

        let stored = stored_after(&stored, &second);
        let third = run_scale(&sp, &second.topology, &live5(), &stored);
        assert_eq!(third.scale, None);
        assert!(!third.changed);
    }

    #[test]
    fn scale_up_without_free_host_is_no_host() {
        let (topo, cmds) = available();
        let p = run_scale(&spec(3, false), &topo, &live3(), &cmds);
        assert_eq!(p.scale, Some(ScaleEvent::NoHost { want: 4, have: 3 }));
        assert_eq!(p.topology, topo);
        assert!(!p.changed);
    }

    #[test]
    fn scale_down_removes_highest_replica_and_destroys_it() {
        let (topo, cmds) = available();
        let p = run_scale(&spec(1, false), &topo, &live3(), &cmds);
        assert_eq!(
            p.scale,
            Some(ScaleEvent::Removed {
                instance: "orders-2".into(),
                host: "h3".into()
            })
        );
        assert_eq!(members_of(&p.topology), [("orders-0", "h1"), ("orders-1", "h2")]);
        assert_eq!(p.topology.primary.as_deref(), Some("orders-0"));
        // Its stored Run is replaced by a Destroy under the same key.
        let key = keys::command("h3", "orders-2");
        let (_, destroy) = p.commands.iter().find(|(k, _)| *k == key).unwrap();
        assert_eq!(destroy.action, CommandAction::Destroy);
        assert!(!p.delete_keys.contains(&key));
        assert!(p.changed);
    }

    #[test]
    fn scale_down_prefers_a_retired_member() {
        let (topo, _) = available();
        let mut next = topo.clone();
        let retired: HashSet<InstanceId> = ["orders-1".to_string()].into();
        let live_hosts: HashSet<&str> = ["h1", "h2", "h3"].into();
        let ev = scale_step("orders", &mut next, 1, &live_hosts, &live3(), &retired);
        assert_eq!(
            ev,
            Some(ScaleEvent::Removed {
                instance: "orders-1".into(),
                host: "h2".into()
            })
        );
        assert_eq!(members_of(&next), [("orders-0", "h1"), ("orders-2", "h3")]);
    }

    #[test]
    fn scale_down_never_removes_the_primary() {
        let (mut topo, cmds) = available();
        // The primary has the highest ordinal.
        topo.primary = Some("orders-2".into());
        let p = run_scale(&spec(1, false), &topo, &live3(), &cmds);
        assert_eq!(
            p.scale,
            Some(ScaleEvent::Removed {
                instance: "orders-1".into(),
                host: "h2".into()
            })
        );
        // Down to zero replicas, one per pass: only the primary is left, then nothing happens.
        let sp = spec(0, false);
        let first = run_scale(&sp, &topo, &live3(), &cmds);
        let stored = stored_after(&cmds, &first);
        let second = run_scale(&sp, &first.topology, &live3(), &stored);
        assert_eq!(members_of(&second.topology), [("orders-2", "h3")]);
        let stored = stored_after(&stored, &second);
        let third = run_scale(&sp, &second.topology, &live3(), &stored);
        assert_eq!(third.scale, None);
        assert_eq!(members_of(&third.topology), [("orders-2", "h3")]);
    }

    #[test]
    fn no_scale_while_creating_or_failing_over() {
        // Creating: placed, but not yet available.
        let (mut topo, cmds) = available();
        topo.phase = ClusterPhase::Creating;
        let p = run_scale(&spec(0, false), &topo, &live3(), &cmds);
        assert_eq!(p.scale, None);
        assert_eq!(p.topology.members.len(), 3);

        // A pass that starts a failover.
        let (topo, cmds) = available();
        let p = run_failover(
            &spec(0, false),
            &topo,
            &replicas_at(100, 200),
            &live3(),
            &cmds,
            &failed(&["orders-0"]),
        );
        assert!(matches!(p.failover, Some(FailoverEvent::Started(_))));
        assert_eq!(p.scale, None);
        assert_eq!(p.topology.members.len(), 3);

        // A failover in progress.
        let (started_plan, stored) = started();
        let p = run_failover(
            &spec(0, false),
            &started_plan.topology,
            &replicas_at(100, 200),
            &live3(),
            &stored,
            &failed(&[]),
        );
        assert_eq!(p.scale, None);
        assert_eq!(p.topology.members.len(), 3);
    }

    #[test]
    fn no_scale_in_a_pass_that_replaces() {
        let (topo, cmds) = available();
        let stored = retire(&cmds, "orders-1");
        // One replica wanted, three members, and orders-1 is retired with a free host: the
        // pass replaces it and does not also scale.
        let p = run_replace(&spec(0, false), &topo, &healthy_at(1), &live4(), &stored, &[]);
        assert!(matches!(p.replace, Some(ReplaceEvent::Replaced { .. })));
        assert_eq!(p.scale, None);
        assert_eq!(p.topology.members.len(), 3);
    }

    #[test]
    fn sync_names_follow_scale() {
        let sp = sync_spec_of(2);
        let (topo, cmds) = available_with(&sp);
        assert_eq!(topo.sync_names, ["orders-1", "orders-2"]);

        let down = run_scale(&sync_spec_of(1), &topo, &live4(), &cmds);
        assert_eq!(down.topology.sync_names, ["orders-1"]);

        let up = run_scale(&sync_spec_of(3), &topo, &live4(), &cmds);
        assert_eq!(up.topology.sync_names, ["orders-1", "orders-2", "orders-3"]);
    }
}
