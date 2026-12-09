//! Timings the agent and the controller must agree on.
//!
//! The agent reports each instance's status every `STATUS_REPORT_EVERY` and
//! keeps its host key alive with a lease of `HOST_LEASE_TTL_SECS`. The
//! controller calls a status stale once it is `STATUS_STALE_AFTER` old. Keeping
//! the numbers in one place means changing one side changes the other too.

use std::time::Duration;

/// How often the agent writes each instance's status.
pub const STATUS_REPORT_EVERY: Duration = Duration::from_secs(1);

/// How long an agent's host key (`/minirds/hosts/{host}`) lives without a renewal.
pub const HOST_LEASE_TTL_SECS: i64 = 5;

/// A status this old or older is stale: as long as the host lease, so a status
/// goes stale at about the time a silent agent's host key expires.
pub const STATUS_STALE_AFTER: Duration = Duration::from_secs(HOST_LEASE_TTL_SECS as u64);

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_few_missed_reports_do_not_make_a_status_stale() {
        // One slow or lost report must not look like a dead database.
        assert!(STATUS_REPORT_EVERY * 3 < STATUS_STALE_AFTER);
    }

    #[test]
    fn stale_after_matches_the_host_lease() {
        assert_eq!(STATUS_STALE_AFTER, Duration::from_secs(HOST_LEASE_TTL_SECS as u64));
    }
}
