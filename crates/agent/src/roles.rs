//! Carrying out a failover on this host.
//!
//! During a failover the controller tells a running replica "you are the
//! primary now", and tells the other replicas "follow the new primary". The
//! containers are already running, so starting them changes nothing: the agent
//! has to compare what the controller wants with what Postgres is, and fix it.

use anyhow::Result;
use common::pg;
use common::{AgentCommand, CommandAction, Role, instance_addr};
use tracing::{info, warn};

use crate::pgconf::primary_conninfo;

/// What has to change so that Postgres matches the controller's command.
#[derive(Clone, Debug, PartialEq)]
pub enum RoleFix {
    /// Already what the controller wants.
    Nothing,
    /// A copy that must become the primary (`pg_promote`).
    Promote,
    /// A copy that follows the wrong primary: follow `upstream` instead.
    Repoint { upstream: String },
    /// A primary told to be a copy. Postgres can't turn a primary back into a
    /// copy in place; it needs a fresh copy. The controller stops old primaries
    /// instead, so for now we only log this.
    NeedsRebuild,
}

/// Compare the command with what Postgres reports. Pure, so it is easy to test.
/// `following` is the host in the replica's current `primary_conninfo`.
/// `restoring` is true when the command carries a restore source: the instance is
/// then replaying archived WAL and promotes itself when it reaches its target, so
/// it must not be promoted early (that would cut a point-in-time recovery short).
pub fn role_fix(
    want: Role,
    want_upstream: Option<&str>,
    in_recovery: bool,
    following: Option<&str>,
    restoring: bool,
) -> RoleFix {
    match (want, in_recovery) {
        (Role::Primary, true) if restoring => RoleFix::Nothing,
        (Role::Primary, true) => RoleFix::Promote,
        (Role::Replica, false) => RoleFix::NeedsRebuild,
        (Role::Replica, true) => match want_upstream {
            Some(up) if following != Some(up) => RoleFix::Repoint { upstream: up.to_string() },
            _ => RoleFix::Nothing,
        },
        _ => RoleFix::Nothing,
    }
}

/// The `host=` value from a conninfo string such as
/// `user=postgres host=orders-0 port=5432 application_name=orders-1`.
/// Quotes around the value are removed.
pub fn conninfo_host(conninfo: &str) -> Option<&str> {
    conninfo
        .split_whitespace()
        .find_map(|part| part.strip_prefix("host="))
        .map(|h| h.trim_matches('\''))
        .filter(|h| !h.is_empty())
}

/// Make Postgres match a `Run` command: promote it or repoint it if needed.
/// Safe to call every pass: when nothing differs, it only asks two questions.
pub async fn fix_role(cmd: &AgentCommand) -> Result<()> {
    let CommandAction::Run { role, upstream, restore, .. } = &cmd.action else {
        return Ok(());
    };
    // Postgres may still be starting up; we'll look again on the next pass.
    let Ok(c) = pg::connect(&instance_addr(&cmd.instance)).await else {
        return Ok(());
    };
    let in_recovery: bool = c.query_one("SELECT pg_is_in_recovery()", &[]).await?.get(0);
    let conninfo: String = if in_recovery {
        c.query_one("SHOW primary_conninfo", &[]).await?.get(0)
    } else {
        String::new()
    };
    match role_fix(*role, upstream.as_deref(), in_recovery, conninfo_host(&conninfo), restore.is_some()) {
        RoleFix::Nothing => {}
        RoleFix::Promote => {
            warn!(instance = %cmd.instance, epoch = cmd.epoch, "controller named me primary, promoting");
            pg::promote(&c).await?;
            info!(instance = %cmd.instance, "promoted to primary");
        }
        RoleFix::Repoint { upstream } => repoint(&cmd.instance, &upstream).await?,
        RoleFix::NeedsRebuild => {
            warn!(instance = %cmd.instance, "told to be a replica but I'm a primary; needs a rebuild, leaving it");
        }
    }
    Ok(())
}

/// Make replica `me` stream from `upstream` instead.
async fn repoint(me: &str, upstream: &str) -> Result<()> {
    warn!(instance = %me, %upstream, "following the wrong primary, repointing");
    // 1. Our replication slot on the new upstream, so it keeps the WAL we still
    //    need. The old primary had one; the new one doesn't yet.
    let slot = pg::slot_name(&me.to_string());
    let up = pg::connect(&instance_addr(&upstream.to_string())).await?;
    up.execute(
        "SELECT pg_create_physical_replication_slot($1) \
         WHERE NOT EXISTS (SELECT 1 FROM pg_replication_slots WHERE slot_name = $1)",
        &[&slot],
    )
    .await?;
    // 2. Point the replica at it. A reload restarts its WAL receiver with the
    //    new settings; no container restart needed.
    let c = pg::connect(&instance_addr(&me.to_string())).await?;
    pg::set_conf_and_reload(&c, "primary_slot_name", &slot).await?;
    pg::set_conf_and_reload(&c, "primary_conninfo", &primary_conninfo(&upstream.to_string(), &me.to_string())).await?;
    info!(instance = %me, %upstream, %slot, "repointed");
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn promote_a_copy_named_primary() {
        assert_eq!(role_fix(Role::Primary, None, true, Some("orders-0"), false), RoleFix::Promote);
        assert_eq!(role_fix(Role::Primary, None, false, None, false), RoleFix::Nothing);
    }

    #[test]
    fn a_restoring_primary_is_left_to_promote_itself() {
        assert_eq!(role_fix(Role::Primary, None, true, None, true), RoleFix::Nothing);
        assert_eq!(role_fix(Role::Primary, None, false, None, true), RoleFix::Nothing);
    }

    #[test]
    fn repoint_a_copy_following_the_old_primary() {
        assert_eq!(
            role_fix(Role::Replica, Some("orders-1"), true, Some("orders-0"), false),
            RoleFix::Repoint { upstream: "orders-1".into() }
        );
        assert_eq!(role_fix(Role::Replica, Some("orders-1"), true, Some("orders-1"), false), RoleFix::Nothing);
    }

    #[test]
    fn a_primary_told_to_be_a_copy_needs_a_rebuild() {
        assert_eq!(role_fix(Role::Replica, Some("orders-1"), false, None, false), RoleFix::NeedsRebuild);
    }

    #[test]
    fn reads_host_from_conninfo() {
        let generated = "user=postgres password=postgres channel_binding=prefer host=orders-0 port=5432 application_name=orders-1";
        assert_eq!(conninfo_host(generated), Some("orders-0"));
        assert_eq!(conninfo_host("host='orders-1' port=5432"), Some("orders-1"));
        assert_eq!(conninfo_host(""), None);
    }
}
