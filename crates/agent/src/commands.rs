//! Acting on the controller's commands.
//!
//! The controller writes one `AgentCommand` per instance to
//! `/minirds/commands/{host}/{instance}`. Each command says what that instance
//! should look like (run as primary, run as replica of X, stopped, destroyed).
//! The agent's job is to make its containers match.

use std::time::Duration;

use anyhow::{Result, bail};
use common::{AgentCommand, CommandAction, HostId, Role, keys};
use etcd_client::{Client, GetOptions, WatchOptions};
use tracing::{info, warn};

use crate::runtime::{InstanceSpec, Runtime};
use crate::status::EpochSeen;

/// What the agent will do for one command.
#[derive(Clone, Debug, PartialEq)]
pub enum Step {
    /// Make sure this container exists and runs.
    Run(InstanceSpec),
    /// Stop the container, keep its disk.
    Stop,
    /// Remove the container and its disk.
    Destroy,
}

/// The MINIRDS_ROLE value the Postgres image expects for a role.
/// Only primary and replica can be started.
pub fn role_env(role: Role) -> Option<&'static str> {
    match role {
        Role::Primary => Some("primary"),
        Role::Replica => Some("replica"),
        _ => None,
    }
}

/// Turn a command into a step. Pure (no Docker, no etcd), so it is easy to test.
pub fn plan_command(host: &HostId, cmd: &AgentCommand) -> Result<Step> {
    match &cmd.action {
        CommandAction::Stop => Ok(Step::Stop),
        CommandAction::Destroy => Ok(Step::Destroy),
        CommandAction::Run { role, upstream, .. } => {
            let Some(role_env) = role_env(*role) else {
                bail!("{}: cannot run with role {role:?}", cmd.instance);
            };
            let mut env = Vec::new();
            match (role, upstream) {
                (Role::Replica, Some(up)) => env.push(("MINIRDS_UPSTREAM".to_string(), up.clone())),
                (Role::Replica, None) => bail!("{}: a replica needs an upstream", cmd.instance),
                _ => {}
            }
            Ok(Step::Run(InstanceSpec {
                instance: cmd.instance.clone(),
                cluster: cmd.cluster.clone(),
                host: host.clone(),
                role_env: role_env.to_string(),
                env,
            }))
        }
    }
}

/// Read every command addressed to this host from etcd.
/// A note we can't read (bad JSON) is logged and skipped, so one bad note
/// doesn't stop the others.
pub async fn list_commands(client: &mut Client, host: &HostId) -> Result<Vec<AgentCommand>> {
    let resp = client
        .get(
            keys::commands_prefix(host),
            Some(GetOptions::new().with_prefix()),
        )
        .await?;
    let mut commands = Vec::new();
    for kv in resp.kvs() {
        match serde_json::from_slice::<AgentCommand>(kv.value()) {
            Ok(cmd) => commands.push(cmd),
            Err(e) => {
                warn!(key = %String::from_utf8_lossy(kv.key()), error = %e, "skipping unreadable command")
            }
        }
    }
    Ok(commands)
}

/// Do one step for one command. Safe to repeat: running a running container,
/// stopping a stopped one, or destroying a missing one changes nothing.
pub async fn apply_step(
    client: &mut Client,
    rt: &Runtime,
    cmd: &AgentCommand,
    step: &Step,
    epoch_seen: &EpochSeen,
) -> Result<()> {
    match step {
        Step::Run(spec) => {
            rt.ensure_running(spec).await?;
            // Remember the newest epoch the controller told this instance about.
            // The controller only calls a member healthy once its status shows the
            // current epoch (replicas too), and fencing uses it to tell a freshly
            // promoted primary from a stale one.
            {
                let mut seen = epoch_seen.lock().unwrap();
                let entry = seen.entry(cmd.instance.clone()).or_insert(0);
                if cmd.epoch > *entry {
                    *entry = cmd.epoch;
                    info!(instance = %cmd.instance, epoch = cmd.epoch, role = %spec.role_env, "running");
                }
            } // the lock is released here, before we wait on Postgres below
            // The container may have been running already (e.g. during a
            // failover): make Postgres match the command too.
            crate::roles::fix_role(cmd).await?;
        }
        Step::Stop => rt.stop(&cmd.instance).await?,
        Step::Destroy => {
            rt.remove(&cmd.instance, true).await?;
            epoch_seen.lock().unwrap().remove(&cmd.instance);
            // Remove its bookmark (slot) on the primary first. If the primary
            // can't be reached, this fails and we stop here: the status key
            // stays, so the controller keeps the Destroy and we retry in 2 s.
            crate::slots::drop_removed_slot(client, cmd).await?;
            // The instance is gone, so its status must go too. Done on every
            // pass (deleting a missing key is fine), so a status report that
            // raced with the removal gets cleaned up 2 s later.
            client.delete(keys::status(&cmd.cluster, &cmd.instance), None).await?;
        }
    }
    Ok(())
}

/// How often we re-apply every command even if nothing changed. Catches any
/// missed watch event, and repairs containers someone stopped by hand.
pub const RESYNC_EVERY: Duration = Duration::from_secs(2);

/// Follow the controller's commands forever: apply them all, then wait until a
/// command changes (etcd watch) or 2 s pass, and apply them all again.
pub async fn run_command_loop(
    mut client: Client,
    rt: Runtime,
    host: HostId,
    epoch_seen: EpochSeen,
) {
    let mut tick = tokio::time::interval(RESYNC_EVERY);
    loop {
        // Ask etcd to tell us whenever something under our commands folder changes.
        let watch = client
            .watch(
                keys::commands_prefix(&host),
                Some(WatchOptions::new().with_prefix()),
            )
            .await;
        let mut changes = match watch {
            Ok(stream) => stream,
            Err(e) => {
                warn!(%host, error = %e, "cannot watch commands, retrying in 1 s");
                tokio::time::sleep(Duration::from_secs(1)).await;
                continue;
            }
        };
        loop {
            apply_all(&mut client, &rt, &host, &epoch_seen).await;
            tokio::select! {
                _ = tick.tick() => {}
                change = changes.message() => match change {
                    Ok(Some(_)) => {}
                    _ => {
                        warn!(%host, "command watch ended, re-creating it");
                        break;
                    }
                },
            }
        }
    }
}

/// One round: read every command for this host and apply it.
/// A failing command is logged; the others still run.
async fn apply_all(client: &mut Client, rt: &Runtime, host: &HostId, epoch_seen: &EpochSeen) {
    let commands = match list_commands(client, host).await {
        Ok(c) => c,
        Err(e) => {
            warn!(%host, error = %e, "cannot read commands");
            return;
        }
    };
    for cmd in commands {
        let result = match plan_command(host, &cmd) {
            Ok(step) => apply_step(client, rt, &cmd, &step, epoch_seen).await,
            Err(e) => Err(e),
        };
        if let Err(e) = result {
            warn!(instance = %cmd.instance, error = %e, "command failed, will retry");
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use common::ReplicationMode;

    fn cmd(action: CommandAction) -> AgentCommand {
        AgentCommand {
            cluster: "orders".into(),
            instance: "orders-1".into(),
            epoch: 1,
            action,
        }
    }

    fn run(role: Role, upstream: Option<&str>) -> CommandAction {
        CommandAction::Run {
            role,
            upstream: upstream.map(String::from),
            mode: ReplicationMode::Async,
            restore: None,
        }
    }

    #[test]
    fn replica_run_sets_upstream() {
        let step =
            plan_command(&"host2".into(), &cmd(run(Role::Replica, Some("orders-0")))).unwrap();
        let Step::Run(spec) = step else {
            panic!("expected Run, got {step:?}")
        };
        assert_eq!(spec.role_env, "replica");
        assert_eq!(spec.host, "host2");
        assert_eq!(spec.cluster, "orders");
        assert_eq!(
            spec.env,
            vec![("MINIRDS_UPSTREAM".to_string(), "orders-0".to_string())]
        );
    }

    #[test]
    fn primary_run_has_no_upstream() {
        let step = plan_command(&"host1".into(), &cmd(run(Role::Primary, None))).unwrap();
        let Step::Run(spec) = step else {
            panic!("expected Run, got {step:?}")
        };
        assert_eq!(spec.role_env, "primary");
        assert!(spec.env.is_empty());
    }

    #[test]
    fn replica_without_upstream_is_rejected() {
        assert!(plan_command(&"h".into(), &cmd(run(Role::Replica, None))).is_err());
    }

    #[test]
    fn cannot_run_as_fenced_or_unknown() {
        assert!(plan_command(&"h".into(), &cmd(run(Role::Fenced, None))).is_err());
        assert!(plan_command(&"h".into(), &cmd(run(Role::Unknown, None))).is_err());
    }

    #[test]
    fn stop_and_destroy() {
        assert_eq!(
            plan_command(&"h".into(), &cmd(CommandAction::Stop)).unwrap(),
            Step::Stop
        );
        assert_eq!(
            plan_command(&"h".into(), &cmd(CommandAction::Destroy)).unwrap(),
            Step::Destroy
        );
    }
}
