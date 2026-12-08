//! Spotting a failover that takes too long.
//!
//! A real failover waits in `FailingOver` until the agent promotes the candidate, and
//! nothing times it out: the candidate may only be slow, so the controller never aborts it.
//! This only makes the wait visible. The clock is kept in memory, so a new leader starts it
//! again, and a failover that was already stuck is reported late by at most the warn time.

use std::collections::{HashMap, HashSet};
use std::time::{Duration, Instant};

use common::{ClusterId, ClusterPhase, InstanceStatus};

#[derive(Debug)]
pub struct FailoverClock {
    since: HashMap<ClusterId, Instant>,
    warn_after: Duration,
}

impl FailoverClock {
    pub fn new(warn_after: Duration) -> Self {
        Self {
            since: HashMap::new(),
            warn_after,
        }
    }

    /// Record this pass for one cluster. Returns how long it has been failing over once that
    /// is `warn_after` or more, and `None` before that or in any other phase. Leaving
    /// `FailingOver` forgets the cluster, so a later failover starts a new clock.
    pub fn observe(
        &mut self,
        cluster: &str,
        phase: ClusterPhase,
        now: Instant,
    ) -> Option<Duration> {
        if phase != ClusterPhase::FailingOver {
            self.since.remove(cluster);
            return None;
        }
        let first = *self.since.entry(cluster.to_string()).or_insert(now);
        let waited = now.saturating_duration_since(first);
        (waited >= self.warn_after).then_some(waited)
    }

    /// Forget clusters that were not failing over this pass, such as ones that were removed.
    pub fn retain(&mut self, failing: &HashSet<ClusterId>) {
        self.since.retain(|c, _| failing.contains(c));
    }
}

/// What the candidate's status shows, for the warning.
pub fn describe_candidate(statuses: &[InstanceStatus], candidate: &str) -> String {
    match statuses.iter().find(|s| s.instance == candidate) {
        Some(s) => format!(
            "role {:?}, epoch seen {}, db reachable {}",
            s.role, s.epoch_seen, s.db_reachable
        ),
        None => "no status".to_string(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    const WARN: Duration = Duration::from_secs(60);

    fn status(role: &str) -> InstanceStatus {
        serde_json::from_value(json!({
            "instance": "orders-2", "host": "h3", "role": role, "db_reachable": true,
            "receive_lsn": 0, "replay_lsn": 0, "timeline": 1, "epoch_seen": 2,
            "upstream": null, "reported_at": "2026-01-01T00:00:00Z",
        }))
        .unwrap()
    }

    #[test]
    fn quiet_until_the_warn_time_then_reports_the_wait() {
        let mut clock = FailoverClock::new(WARN);
        let t0 = Instant::now();
        let failing = ClusterPhase::FailingOver;
        assert_eq!(clock.observe("orders", failing, t0), None);
        assert_eq!(
            clock.observe("orders", failing, t0 + Duration::from_secs(59)),
            None
        );
        let at = t0 + Duration::from_secs(60);
        assert_eq!(clock.observe("orders", failing, at), Some(WARN));
        let later = t0 + Duration::from_secs(90);
        assert_eq!(
            clock.observe("orders", failing, later),
            Some(Duration::from_secs(90))
        );
    }

    #[test]
    fn leaving_the_phase_forgets_the_cluster() {
        let mut clock = FailoverClock::new(WARN);
        let t0 = Instant::now();
        clock.observe("orders", ClusterPhase::FailingOver, t0);
        let t1 = t0 + Duration::from_secs(100);
        assert_eq!(clock.observe("orders", ClusterPhase::Available, t1), None);
        // A new failover starts a new clock instead of continuing the old one.
        let again = clock.observe(
            "orders",
            ClusterPhase::FailingOver,
            t1 + Duration::from_secs(1),
        );
        assert_eq!(again, None);
    }

    #[test]
    fn a_new_leader_starts_the_clock_again() {
        let mut clock = FailoverClock::new(WARN);
        let t0 = Instant::now();
        clock.observe("orders", ClusterPhase::FailingOver, t0);
        // What the reconciler does when it becomes a follower, then leader.
        clock = FailoverClock::new(WARN);
        let late = t0 + Duration::from_secs(500);
        assert_eq!(
            clock.observe("orders", ClusterPhase::FailingOver, late),
            None
        );
    }

    #[test]
    fn clusters_are_timed_separately_and_removed_ones_are_dropped() {
        let mut clock = FailoverClock::new(WARN);
        let t0 = Instant::now();
        clock.observe("a", ClusterPhase::FailingOver, t0);
        clock.observe("b", ClusterPhase::FailingOver, t0 + Duration::from_secs(50));
        let t = t0 + Duration::from_secs(61);
        assert!(clock.observe("a", ClusterPhase::FailingOver, t).is_some());
        assert_eq!(clock.observe("b", ClusterPhase::FailingOver, t), None);
        clock.retain(&HashSet::from(["b".to_string()]));
        assert_eq!(
            clock.observe("a", ClusterPhase::FailingOver, t),
            None,
            "a was dropped"
        );
    }

    #[test]
    fn the_candidate_is_described() {
        assert_eq!(
            describe_candidate(&[status("replica")], "orders-2"),
            "role Replica, epoch seen 2, db reachable true"
        );
        assert_eq!(
            describe_candidate(&[status("replica")], "orders-9"),
            "no status"
        );
        assert_eq!(describe_candidate(&[], "orders-2"), "no status");
    }
}
