//! Carrying out a failover on this host.
//!
//! During a failover the controller tells a running replica "you are the
//! primary now", and tells the other replicas "follow the new primary". The
//! containers are already running, so starting them changes nothing: the agent
//! has to compare what the controller wants with what Postgres is, and fix it.

use common::Role;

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
pub fn role_fix(want: Role, want_upstream: Option<&str>, in_recovery: bool, following: Option<&str>) -> RoleFix {
    match (want, in_recovery) {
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn promote_a_copy_named_primary() {
        assert_eq!(role_fix(Role::Primary, None, true, Some("orders-0")), RoleFix::Promote);
        assert_eq!(role_fix(Role::Primary, None, false, None), RoleFix::Nothing);
    }

    #[test]
    fn repoint_a_copy_following_the_old_primary() {
        assert_eq!(
            role_fix(Role::Replica, Some("orders-1"), true, Some("orders-0")),
            RoleFix::Repoint { upstream: "orders-1".into() }
        );
        assert_eq!(role_fix(Role::Replica, Some("orders-1"), true, Some("orders-1")), RoleFix::Nothing);
    }

    #[test]
    fn a_primary_told_to_be_a_copy_needs_a_rebuild() {
        assert_eq!(role_fix(Role::Replica, Some("orders-1"), false, None), RoleFix::NeedsRebuild);
    }

    #[test]
    fn reads_host_from_conninfo() {
        let generated = "user=postgres password=postgres channel_binding=prefer host=orders-0 port=5432 application_name=orders-1";
        assert_eq!(conninfo_host(generated), Some("orders-0"));
        assert_eq!(conninfo_host("host='orders-1' port=5432"), Some("orders-1"));
        assert_eq!(conninfo_host(""), None);
    }
}
