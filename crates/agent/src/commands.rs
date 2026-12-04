//! Acting on the controller's commands.
//!
//! The controller writes one `AgentCommand` per instance to
//! `/minirds/commands/{host}/{instance}`. Each command says what that instance
//! should look like (run as primary, run as replica of X, stopped, destroyed).
//! The agent's job is to make its containers match.

use anyhow::{Result, bail};
use common::{AgentCommand, CommandAction, HostId, Role};

use crate::runtime::InstanceSpec;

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

#[cfg(test)]
mod tests {
    use super::*;
    use common::ReplicationMode;

    fn cmd(action: CommandAction) -> AgentCommand {
        AgentCommand { cluster: "orders".into(), instance: "orders-1".into(), epoch: 1, action }
    }

    fn run(role: Role, upstream: Option<&str>) -> CommandAction {
        CommandAction::Run { role, upstream: upstream.map(String::from), mode: ReplicationMode::Async }
    }

    #[test]
    fn replica_run_sets_upstream() {
        let step = plan_command(&"host2".into(), &cmd(run(Role::Replica, Some("orders-0")))).unwrap();
        let Step::Run(spec) = step else { panic!("expected Run, got {step:?}") };
        assert_eq!(spec.role_env, "replica");
        assert_eq!(spec.host, "host2");
        assert_eq!(spec.cluster, "orders");
        assert_eq!(spec.env, vec![("MINIRDS_UPSTREAM".to_string(), "orders-0".to_string())]);
    }

    #[test]
    fn primary_run_has_no_upstream() {
        let step = plan_command(&"host1".into(), &cmd(run(Role::Primary, None))).unwrap();
        let Step::Run(spec) = step else { panic!("expected Run, got {step:?}") };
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
        assert_eq!(plan_command(&"h".into(), &cmd(CommandAction::Stop)).unwrap(), Step::Stop);
        assert_eq!(plan_command(&"h".into(), &cmd(CommandAction::Destroy)).unwrap(), Step::Destroy);
    }
}
