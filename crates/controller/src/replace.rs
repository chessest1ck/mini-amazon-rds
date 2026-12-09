//! Which members have been gone long enough to be replaced.
//!
//! A member is replaceable when its host has had no live lease for `after`, or when failure
//! detection has judged it `Failed` for `after`. (A retired member, one with a stored `Stop`,
//! is replaced at once; the planner knows about those, so they are not tracked here.)
//!
//! The clocks live in memory, per instance, and are pure: every call takes `now`. A new
//! leader starts them again, which only delays a replacement; it never starts one early.
//! The planner decides which of the replaceable members is replaced, and never the primary.

use std::collections::{HashMap, HashSet};
use std::time::{Duration, Instant};

use common::{InstanceId, Member, MemberHealth};

use crate::detect::MemberReport;

/// A member that has never been seen healthy is judged `Failed` as soon as its database has
/// been silent for `FAIL_AFTER`. A new replica is silent while it copies its data, so such a
/// member may not be replaced for a failed database before it has been a member this long.
pub const STARTUP_GRACE: Duration = Duration::from_secs(600);

#[derive(Debug)]
struct Seen {
    /// When this tracker first saw the member.
    first: Instant,
    /// Since when the member's host has had no live lease.
    host_gone: Option<Instant>,
    /// Since when detection has said `Failed`.
    failed: Option<Instant>,
    /// Whether the member has ever been healthy since this tracker started.
    was_healthy: bool,
}

#[derive(Debug)]
pub struct ReplaceTracker {
    after: Duration,
    seen: HashMap<InstanceId, Seen>,
}

impl ReplaceTracker {
    pub fn new(after: Duration) -> Self {
        Self {
            after,
            seen: HashMap::new(),
        }
    }

    /// Record one pass for one cluster's members and return the ones that are replaceable
    /// now. `reports` are this pass's detection results; a member without a report only has
    /// its host watched.
    pub fn observe(
        &mut self,
        now: Instant,
        members: &[Member],
        live_hosts: &HashSet<&str>,
        reports: &[MemberReport],
    ) -> HashSet<InstanceId> {
        let mut replaceable = HashSet::new();
        for m in members {
            let seen = self.seen.entry(m.instance.clone()).or_insert(Seen {
                first: now,
                host_gone: None,
                failed: None,
                was_healthy: false,
            });
            seen.host_gone = if live_hosts.contains(m.host.as_str()) {
                None
            } else {
                Some(seen.host_gone.unwrap_or(now))
            };
            let health = reports
                .iter()
                .find(|r| r.instance == m.instance)
                .map(|r| r.health);
            seen.was_healthy |= health == Some(MemberHealth::Healthy);
            seen.failed = if health == Some(MemberHealth::Failed) {
                Some(seen.failed.unwrap_or(now))
            } else {
                None
            };

            let long = |since: Option<Instant>| {
                since.is_some_and(|s| now.saturating_duration_since(s) >= self.after)
            };
            let settled =
                seen.was_healthy || now.saturating_duration_since(seen.first) >= STARTUP_GRACE;
            if long(seen.host_gone) || (long(seen.failed) && settled) {
                replaceable.insert(m.instance.clone());
            }
        }
        replaceable
    }

    /// Forget instances that are no longer members of any cluster.
    pub fn retain(&mut self, keep: &HashSet<InstanceId>) {
        self.seen.retain(|i, _| keep.contains(i));
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const AFTER: Duration = Duration::from_secs(300);

    fn member(instance: &str, host: &str) -> Member {
        Member {
            instance: instance.into(),
            host: host.into(),
        }
    }

    fn report(instance: &str, host: &str, health: MemberHealth) -> MemberReport {
        MemberReport {
            instance: instance.into(),
            host: host.into(),
            health,
        }
    }

    fn live<'a>(hosts: &[&'a str]) -> HashSet<&'a str> {
        hosts.iter().copied().collect()
    }

    fn ids(names: &[&str]) -> HashSet<InstanceId> {
        names.iter().map(|s| s.to_string()).collect()
    }

    #[test]
    fn a_new_tracker_is_empty() {
        let t = ReplaceTracker::new(AFTER);
        assert!(t.seen.is_empty());
    }

    #[test]
    fn a_dead_host_is_replaceable_only_after_the_threshold() {
        let mut t = ReplaceTracker::new(AFTER);
        let t0 = Instant::now();
        let ms = [member("x-1", "h2")];
        assert!(t.observe(t0, &ms, &live(&[]), &[]).is_empty());
        let almost = t0 + AFTER - Duration::from_secs(1);
        assert!(t.observe(almost, &ms, &live(&[]), &[]).is_empty());
        assert_eq!(t.observe(t0 + AFTER, &ms, &live(&[]), &[]), ids(&["x-1"]));
    }

    #[test]
    fn the_clock_resets_when_the_host_comes_back() {
        let mut t = ReplaceTracker::new(AFTER);
        let t0 = Instant::now();
        let ms = [member("x-1", "h2")];
        t.observe(t0, &ms, &live(&[]), &[]);
        let back = t0 + Duration::from_secs(200);
        assert!(t.observe(back, &ms, &live(&["h2"]), &[]).is_empty());
        // Gone again: the 300 s count starts from here, not from t0.
        let gone = t0 + Duration::from_secs(250);
        t.observe(gone, &ms, &live(&[]), &[]);
        assert!(
            t.observe(t0 + AFTER, &ms, &live(&[]), &[]).is_empty(),
            "only 50 s since the host went away again"
        );
        assert_eq!(t.observe(gone + AFTER, &ms, &live(&[]), &[]), ids(&["x-1"]));
    }

    #[test]
    fn a_failed_member_counts_from_its_first_failed_pass() {
        let mut t = ReplaceTracker::new(AFTER);
        let t0 = Instant::now();
        let ms = [member("x-1", "h2")];
        let up = live(&["h2"]);
        let healthy = [report("x-1", "h2", MemberHealth::Healthy)];
        let failed = [report("x-1", "h2", MemberHealth::Failed)];
        t.observe(t0, &ms, &up, &healthy);
        let f0 = t0 + Duration::from_secs(10);
        assert!(t.observe(f0, &ms, &up, &failed).is_empty());
        assert!(
            t.observe(f0 + AFTER - Duration::from_secs(1), &ms, &up, &failed)
                .is_empty()
        );
        assert_eq!(t.observe(f0 + AFTER, &ms, &up, &failed), ids(&["x-1"]));
    }

    #[test]
    fn recovering_ends_the_failed_clock() {
        let mut t = ReplaceTracker::new(AFTER);
        let t0 = Instant::now();
        let ms = [member("x-1", "h2")];
        let up = live(&["h2"]);
        t.observe(t0, &ms, &up, &[report("x-1", "h2", MemberHealth::Healthy)]);
        let f = [report("x-1", "h2", MemberHealth::Failed)];
        t.observe(t0 + Duration::from_secs(1), &ms, &up, &f);
        // A pass in between where it is merely unreachable ends the run.
        let u = [report("x-1", "h2", MemberHealth::Unreachable)];
        t.observe(t0 + Duration::from_secs(200), &ms, &up, &u);
        assert!(t.observe(t0 + AFTER, &ms, &up, &f).is_empty());
    }

    #[test]
    fn a_new_member_is_not_replaced_while_it_starts_up() {
        let mut t = ReplaceTracker::new(AFTER);
        let t0 = Instant::now();
        let ms = [member("x-3", "h4")];
        let up = live(&["h4"]);
        // It never reports, so detection says Failed from the start.
        let failed = [report("x-3", "h4", MemberHealth::Failed)];
        t.observe(t0, &ms, &up, &failed);
        assert!(
            t.observe(t0 + AFTER, &ms, &up, &failed).is_empty(),
            "failed for 300 s, but still inside the startup grace"
        );
        assert!(
            t.observe(
                t0 + STARTUP_GRACE - Duration::from_secs(1),
                &ms,
                &up,
                &failed
            )
            .is_empty()
        );
        assert_eq!(
            t.observe(t0 + STARTUP_GRACE, &ms, &up, &failed),
            ids(&["x-3"])
        );
    }

    #[test]
    fn a_member_that_was_healthy_gets_no_startup_grace() {
        let mut t = ReplaceTracker::new(AFTER);
        let t0 = Instant::now();
        let ms = [member("x-1", "h2")];
        let up = live(&["h2"]);
        t.observe(t0, &ms, &up, &[report("x-1", "h2", MemberHealth::Healthy)]);
        let f = [report("x-1", "h2", MemberHealth::Failed)];
        let f0 = t0 + Duration::from_secs(5);
        t.observe(f0, &ms, &up, &f);
        assert_eq!(t.observe(f0 + AFTER, &ms, &up, &f), ids(&["x-1"]));
    }

    #[test]
    fn a_dead_host_ignores_the_startup_grace() {
        let mut t = ReplaceTracker::new(AFTER);
        let t0 = Instant::now();
        let ms = [member("x-3", "h4")];
        t.observe(t0, &ms, &live(&[]), &[]);
        assert_eq!(t.observe(t0 + AFTER, &ms, &live(&[]), &[]), ids(&["x-3"]));
    }

    #[test]
    fn a_member_that_is_gone_is_forgotten() {
        let mut t = ReplaceTracker::new(AFTER);
        let t0 = Instant::now();
        t.observe(t0, &[member("x-1", "h2")], &live(&[]), &[]);
        t.retain(&ids(&["x-2"]));
        assert!(t.seen.is_empty());
        // A new member with the same name would start from zero.
        assert!(
            t.observe(t0 + AFTER, &[member("x-1", "h2")], &live(&[]), &[])
                .is_empty()
        );
    }

    #[test]
    fn a_healthy_member_on_a_live_host_is_never_replaceable() {
        let mut t = ReplaceTracker::new(AFTER);
        let t0 = Instant::now();
        let ms = [member("x-1", "h2")];
        let ok = [report("x-1", "h2", MemberHealth::Healthy)];
        for secs in [0, 400, 4000] {
            let now = t0 + Duration::from_secs(secs);
            assert!(t.observe(now, &ms, &live(&["h2"]), &ok).is_empty());
        }
    }
}
