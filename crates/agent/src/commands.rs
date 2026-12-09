//! Acting on the controller's commands.
//!
//! The controller writes one `AgentCommand` per instance to
//! `/minirds/commands/{host}/{instance}`. Each command says what that instance
//! should look like (run as primary, run as replica of X, stopped, destroyed).
//! The agent's job is to make its containers match.

use std::time::Duration;

use anyhow::{Result, bail};
use chrono::SecondsFormat;
use common::{AgentCommand, CommandAction, HostId, Role, backup_prefix, keys};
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

/// The S3 (MinIO) settings the agent passes on to every container it creates,
/// so WAL-G can archive and restore. Read once from the agent's own environment.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct S3Env {
    pub access_key_id: Option<String>,
    pub secret_access_key: Option<String>,
    pub endpoint: Option<String>,
}

impl S3Env {
    pub fn from_env() -> S3Env {
        let get = |k: &str| std::env::var(k).ok().filter(|v| !v.is_empty());
        S3Env {
            access_key_id: get("AWS_ACCESS_KEY_ID"),
            secret_access_key: get("AWS_SECRET_ACCESS_KEY"),
            endpoint: get("AWS_ENDPOINT"),
        }
    }

    /// The variables that are set, in container-environment form.
    fn vars(&self) -> Vec<(String, String)> {
        [
            ("AWS_ACCESS_KEY_ID", &self.access_key_id),
            ("AWS_SECRET_ACCESS_KEY", &self.secret_access_key),
            ("AWS_ENDPOINT", &self.endpoint),
        ]
        .into_iter()
        .filter_map(|(k, v)| v.as_ref().map(|v| (k.to_string(), v.clone())))
        .collect()
    }
}

/// Turn a command into a step. Pure (no Docker, no etcd), so it is easy to test.
pub fn plan_command(host: &HostId, cmd: &AgentCommand, s3: &S3Env) -> Result<Step> {
    match &cmd.action {
        CommandAction::Stop => Ok(Step::Stop),
        CommandAction::Destroy => Ok(Step::Destroy),
        CommandAction::Run { role, upstream, restore, .. } => {
            let Some(mut role_env) = role_env(*role) else {
                bail!("{}: cannot run with role {role:?}", cmd.instance);
            };
            let mut env = vec![("WALG_S3_PREFIX".to_string(), backup_prefix(&cmd.cluster))];
            env.extend(s3.vars());
            match (role, restore) {
                (Role::Primary, Some(r)) => {
                    role_env = "restore";
                    env.push(("MINIRDS_RESTORE_PREFIX".to_string(), r.prefix.clone()));
                    if let Some(t) = r.target_time {
                        env.push((
                            "MINIRDS_RESTORE_TARGET".to_string(),
                            t.to_rfc3339_opts(SecondsFormat::AutoSi, true),
                        ));
                    }
                }
                (_, Some(_)) => bail!("{}: only a primary can be restored", cmd.instance),
                (_, None) => {}
            }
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
    s3: S3Env,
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
            apply_all(&mut client, &rt, &host, &epoch_seen, &s3).await;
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
async fn apply_all(
    client: &mut Client,
    rt: &Runtime,
    host: &HostId,
    epoch_seen: &EpochSeen,
    s3: &S3Env,
) {
    let commands = match list_commands(client, host).await {
        Ok(c) => c,
        Err(e) => {
            warn!(%host, error = %e, "cannot read commands");
            return;
        }
    };
    for cmd in commands {
        let result = match plan_command(host, &cmd, s3) {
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
    use common::{ReplicationMode, RestoreFrom};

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

    fn s3() -> S3Env {
        S3Env {
            access_key_id: Some("key".into()),
            secret_access_key: Some("secret".into()),
            endpoint: Some("http://minio:9000".into()),
        }
    }

    fn run_restore(role: Role, restore: RestoreFrom) -> CommandAction {
        CommandAction::Run {
            role,
            upstream: None,
            mode: ReplicationMode::Async,
            restore: Some(restore),
        }
    }

    fn env_of(step: Step) -> Vec<(String, String)> {
        let Step::Run(spec) = step else { panic!("expected Run, got {step:?}") };
        spec.env
    }

    fn get<'a>(env: &'a [(String, String)], k: &str) -> Option<&'a str> {
        env.iter().find(|(n, _)| n == k).map(|(_, v)| v.as_str())
    }

    #[test]
    fn every_run_gets_the_wal_g_prefix_and_s3_settings() {
        let env = env_of(plan_command(&"h".into(), &cmd(run(Role::Primary, None)), &s3()).unwrap());
        assert_eq!(get(&env, "WALG_S3_PREFIX"), Some("s3://minirds-backups/orders"));
        assert_eq!(get(&env, "AWS_ACCESS_KEY_ID"), Some("key"));
        assert_eq!(get(&env, "AWS_SECRET_ACCESS_KEY"), Some("secret"));
        assert_eq!(get(&env, "AWS_ENDPOINT"), Some("http://minio:9000"));
        let env = env_of(plan_command(&"h".into(), &cmd(run(Role::Replica, Some("orders-0"))), &s3()).unwrap());
        assert_eq!(get(&env, "WALG_S3_PREFIX"), Some("s3://minirds-backups/orders"));
    }

    #[test]
    fn unset_s3_settings_are_not_passed() {
        let env = env_of(plan_command(&"h".into(), &cmd(run(Role::Primary, None)), &S3Env::default()).unwrap());
        assert_eq!(env.len(), 1);
        assert!(get(&env, "AWS_ENDPOINT").is_none());
    }

    #[test]
    fn restoring_primary_uses_restore_role_and_target() {
        let target: chrono::DateTime<chrono::Utc> = "2026-12-09T10:00:00Z".parse().unwrap();
        let restore = RestoreFrom { prefix: "s3://minirds-backups/src".into(), target_time: Some(target) };
        let step = plan_command(&"h".into(), &cmd(run_restore(Role::Primary, restore)), &s3()).unwrap();
        let Step::Run(spec) = step else { panic!("expected Run") };
        assert_eq!(spec.role_env, "restore");
        assert_eq!(get(&spec.env, "MINIRDS_RESTORE_PREFIX"), Some("s3://minirds-backups/src"));
        assert_eq!(get(&spec.env, "MINIRDS_RESTORE_TARGET"), Some("2026-12-09T10:00:00Z"));
        // It still archives into its own prefix.
        assert_eq!(get(&spec.env, "WALG_S3_PREFIX"), Some("s3://minirds-backups/orders"));
    }

    #[test]
    fn restore_without_target_sets_no_target() {
        let restore = RestoreFrom { prefix: "s3://minirds-backups/src".into(), target_time: None };
        let env = env_of(plan_command(&"h".into(), &cmd(run_restore(Role::Primary, restore)), &s3()).unwrap());
        assert!(get(&env, "MINIRDS_RESTORE_TARGET").is_none());
    }

    #[test]
    fn restore_on_a_replica_is_an_error() {
        let restore = RestoreFrom { prefix: "s3://minirds-backups/src".into(), target_time: None };
        let mut action = run_restore(Role::Replica, restore);
        if let CommandAction::Run { upstream, .. } = &mut action {
            *upstream = Some("orders-0".into());
        }
        assert!(plan_command(&"h".into(), &cmd(action), &s3()).is_err());
    }

    #[test]
    fn replica_run_sets_upstream() {
        let step =
            plan_command(&"host2".into(), &cmd(run(Role::Replica, Some("orders-0"))), &s3()).unwrap();
        let Step::Run(spec) = step else {
            panic!("expected Run, got {step:?}")
        };
        assert_eq!(spec.role_env, "replica");
        assert_eq!(spec.host, "host2");
        assert_eq!(spec.cluster, "orders");
        assert_eq!(get(&spec.env, "MINIRDS_UPSTREAM"), Some("orders-0"));
    }

    #[test]
    fn primary_run_has_no_upstream() {
        let step = plan_command(&"host1".into(), &cmd(run(Role::Primary, None)), &s3()).unwrap();
        let Step::Run(spec) = step else {
            panic!("expected Run, got {step:?}")
        };
        assert_eq!(spec.role_env, "primary");
        assert!(get(&spec.env, "MINIRDS_UPSTREAM").is_none());
    }

    #[test]
    fn replica_without_upstream_is_rejected() {
        assert!(plan_command(&"h".into(), &cmd(run(Role::Replica, None)), &s3()).is_err());
    }

    #[test]
    fn cannot_run_as_fenced_or_unknown() {
        assert!(plan_command(&"h".into(), &cmd(run(Role::Fenced, None)), &s3()).is_err());
        assert!(plan_command(&"h".into(), &cmd(run(Role::Unknown, None)), &s3()).is_err());
    }

    #[test]
    fn stop_and_destroy() {
        assert_eq!(
            plan_command(&"h".into(), &cmd(CommandAction::Stop), &s3()).unwrap(),
            Step::Stop
        );
        assert_eq!(
            plan_command(&"h".into(), &cmd(CommandAction::Destroy), &s3()).unwrap(),
            Step::Destroy
        );
    }
}
