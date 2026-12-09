//! Failure detection: is a cluster member really down?
//!
//! Two signals, kept apart on purpose. The agent's host lease (`hosts/{h}`) and its status
//! report tell us the agent is alive. A direct database check (`common::pg::direct_check`)
//! tells us the database is alive. A dead agent alone is NOT a failure: only a database
//! that stops answering is. A member counts as `Failed` once it has been unreachable on
//! every pass for at least `FAIL_AFTER`, over at least `GRACE_PASSES` passes.
//!
//! Nothing here writes to etcd. The reconciler passes the `Failed` members to the planner,
//! which fails over when the primary is one of them.
//! `classify` and `FailureTracker` are pure, in the same spirit as `plan.rs`.

use std::collections::{HashMap, HashSet};
use std::future::Future;
use std::time::{Duration, Instant};

use common::health::{DateTime, Utc};
use common::{HostId, InstanceId, InstanceStatus, Member, MemberHealth, instance_addr};
use tracing::warn;

/// A status this old or older is stale. Comes from `common::timing`, which also sets how
/// often the agent reports and how long its host lease lives, so the two stay in step.
pub const STALE_AFTER: Duration = common::timing::STATUS_STALE_AFTER;

/// The fewest passes in a row a member must be unreachable before it can be `Failed`.
/// This stops two observations far apart, with nothing checked in between, from being enough.
pub const GRACE_PASSES: u32 = 3;

/// How long a member must have been unreachable, counted from the first pass that saw it,
/// before it can be `Failed`. Passes are not evenly spaced (a topology change runs one
/// early), so counting passes alone is not enough. Just under two 5 s ticks, so the third
/// tick counts even if it runs a little early. With the time to notice the first miss, a
/// database is `Failed` about 10 to 15 s after it stops.
pub const FAIL_AFTER: Duration = Duration::from_secs(9);

fn is_fresh(status: &InstanceStatus, now: DateTime<Utc>) -> bool {
    match (now - status.reported_at).to_std() {
        Ok(age) => age < STALE_AFTER,
        // `reported_at` is ahead of our clock. Treat it as fresh.
        Err(_) => true,
    }
}

/// Whether a direct database check is needed to judge this member. Not needed only when
/// the host lease is live and the status is fresh: then the agent's own report is enough.
pub fn needs_probe(lease_live: bool, status: Option<&InstanceStatus>, now: DateTime<Utc>) -> bool {
    !(lease_live && status.is_some_and(|s| is_fresh(s, now)))
}

/// Judge one member. `db_up` is the direct check result and must be `Some` whenever
/// `needs_probe` is true; if it is missing, the database is treated as down.
pub fn classify(
    lease_live: bool,
    status: Option<&InstanceStatus>,
    now: DateTime<Utc>,
    db_up: Option<bool>,
) -> MemberHealth {
    if lease_live && let Some(s) = status.filter(|s| is_fresh(s, now)) {
        return if s.db_reachable {
            MemberHealth::Healthy
        } else {
            MemberHealth::Unreachable
        };
    }
    let up = db_up.unwrap_or_else(|| {
        warn!("detect: a database check was needed but has no result; treating it as down");
        false
    });
    match (lease_live, up) {
        (true, true) => MemberHealth::Suspect,
        (false, true) => MemberHealth::AgentLost,
        (_, false) => MemberHealth::Unreachable,
    }
}

/// One instance's current run of `Unreachable` passes.
#[derive(Debug)]
struct Streak {
    since: Instant,
    passes: u32,
}

/// Remembers, per instance, since when and for how many passes it has been `Unreachable`.
/// Lives in memory on the controller. After a restart the streak starts again, which only
/// delays a failure verdict; it never invents one.
#[derive(Debug, Default)]
pub struct FailureTracker {
    streaks: HashMap<InstanceId, Streak>,
}

impl FailureTracker {
    /// Record the health one pass saw at `at` and return the verdict: `Failed` once the
    /// instance has been `Unreachable` for `FAIL_AFTER` and `GRACE_PASSES` passes in a row,
    /// otherwise `health` unchanged. Any other state ends the streak.
    pub fn observe(&mut self, instance: &str, health: MemberHealth, at: Instant) -> MemberHealth {
        if health != MemberHealth::Unreachable {
            self.streaks.remove(instance);
            return health;
        }
        let streak = self.streaks.entry(instance.to_string()).or_insert(Streak {
            since: at,
            passes: 0,
        });
        streak.passes = streak.passes.saturating_add(1);
        if streak.passes >= GRACE_PASSES && at.duration_since(streak.since) >= FAIL_AFTER {
            MemberHealth::Failed
        } else {
            health
        }
    }

    /// Forget instances that are not in `keep` (deleted, or their cluster is not being watched).
    pub fn retain(&mut self, keep: &HashSet<InstanceId>) {
        self.streaks.retain(|instance, _| keep.contains(instance));
    }
}

/// Asks "does this database answer?". A trait so tests can use a fake.
pub trait DbProbe: Clone + Send + Sync + 'static {
    fn is_alive(&self, addr: String) -> impl Future<Output = bool> + Send;
}

/// The real check: connect and `SELECT 1`, with retries (`common::pg::direct_check`).
/// Reaches Postgres by container name, so it only works on the `minirds` Docker network.
#[derive(Clone, Copy, Debug, Default)]
pub struct PgProbe;

impl DbProbe for PgProbe {
    async fn is_alive(&self, addr: String) -> bool {
        common::pg::direct_check(&addr).await
    }
}

/// What detection concluded about one member this pass.
#[derive(Clone, Debug, PartialEq)]
pub struct MemberReport {
    pub instance: InstanceId,
    pub host: HostId,
    pub health: MemberHealth,
}

/// Judge every member of one cluster. Probes only the members that need one, all at once.
pub async fn assess<P: DbProbe>(
    probe: &P,
    tracker: &mut FailureTracker,
    members: &[Member],
    statuses: &[InstanceStatus],
    live_hosts: &HashSet<&str>,
    now: DateTime<Utc>,
    at: Instant,
) -> Vec<MemberReport> {
    // The status reported for this exact member: same instance and same host.
    let status_of = |m: &Member| {
        statuses
            .iter()
            .find(|s| s.instance == m.instance && s.host == m.host)
    };

    let mut probes = tokio::task::JoinSet::new();
    for m in members {
        if needs_probe(live_hosts.contains(m.host.as_str()), status_of(m), now) {
            let probe = probe.clone();
            let instance = m.instance.clone();
            let addr = instance_addr(&m.instance);
            probes.spawn(async move { (instance, probe.is_alive(addr).await) });
        }
    }
    let mut answers: HashMap<InstanceId, bool> = HashMap::new();
    while let Some(done) = probes.join_next().await {
        match done {
            Ok((instance, up)) => {
                answers.insert(instance, up);
            }
            Err(e) => warn!("detect: a database check task failed: {e}"),
        }
    }

    members
        .iter()
        .map(|m| {
            let lease_live = live_hosts.contains(m.host.as_str());
            let raw = classify(
                lease_live,
                status_of(m),
                now,
                answers.get(&m.instance).copied(),
            );
            MemberReport {
                instance: m.instance.clone(),
                host: m.host.clone(),
                health: tracker.observe(&m.instance, raw, at),
            }
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;

    use serde_json::json;

    const T0: &str = "2026-01-01T00:00:00Z";

    fn at(s: &str) -> DateTime<Utc> {
        s.parse().unwrap()
    }

    fn status(instance: &str, host: &str, db_reachable: bool, reported_at: &str) -> InstanceStatus {
        serde_json::from_value(json!({
            "instance": instance,
            "host": host,
            "role": "replica",
            "db_reachable": db_reachable,
            "receive_lsn": 0,
            "replay_lsn": 0,
            "timeline": 1,
            "epoch_seen": 1,
            "upstream": "orders-0",
            "reported_at": reported_at,
        }))
        .unwrap()
    }

    fn fresh_ok() -> InstanceStatus {
        status("orders-1", "h2", true, T0)
    }

    #[test]
    fn live_lease_and_fresh_status_trusts_the_status() {
        let now = at("2026-01-01T00:00:02Z");
        let ok = fresh_ok();
        assert!(!needs_probe(true, Some(&ok), now));
        assert_eq!(classify(true, Some(&ok), now, None), MemberHealth::Healthy);

        let down = status("orders-1", "h2", false, T0);
        assert!(!needs_probe(true, Some(&down), now));
        assert_eq!(
            classify(true, Some(&down), now, None),
            MemberHealth::Unreachable
        );
    }

    #[test]
    fn live_lease_but_missing_or_stale_status_needs_a_probe() {
        let now = at("2026-01-01T00:00:30Z");
        let old = fresh_ok();
        for status in [None, Some(&old)] {
            assert!(needs_probe(true, status, now));
            assert_eq!(
                classify(true, status, now, Some(true)),
                MemberHealth::Suspect
            );
            assert_eq!(
                classify(true, status, now, Some(false)),
                MemberHealth::Unreachable
            );
        }
    }

    #[test]
    fn gone_lease_needs_a_probe_even_with_a_fresh_status() {
        let now = at("2026-01-01T00:00:01Z");
        let ok = fresh_ok();
        for status in [None, Some(&ok)] {
            assert!(needs_probe(false, status, now));
            assert_eq!(
                classify(false, status, now, Some(true)),
                MemberHealth::AgentLost
            );
            assert_eq!(
                classify(false, status, now, Some(false)),
                MemberHealth::Unreachable
            );
        }
    }

    #[test]
    fn a_missing_probe_result_counts_as_down() {
        let now = at(T0);
        assert_eq!(classify(false, None, now, None), MemberHealth::Unreachable);
    }

    #[test]
    fn freshness_boundary() {
        let ok = fresh_ok();
        // Just under STALE_AFTER old is fresh; exactly STALE_AFTER is stale.
        assert!(!needs_probe(
            true,
            Some(&ok),
            at("2026-01-01T00:00:04.999Z")
        ));
        assert!(needs_probe(true, Some(&ok), at("2026-01-01T00:00:05Z")));
        // A report from slightly in the future (clock skew) is fresh.
        assert!(!needs_probe(true, Some(&ok), at("2025-12-31T23:59:59Z")));
    }

    /// `secs` after an arbitrary start.
    fn after(start: Instant, secs: u64) -> Instant {
        start + Duration::from_secs(secs)
    }

    #[test]
    fn tracker_fails_after_the_grace_period() {
        let mut t = FailureTracker::default();
        let t0 = Instant::now();
        let down = MemberHealth::Unreachable;
        assert_eq!(t.observe("orders-0", down, t0), down);
        assert_eq!(t.observe("orders-0", down, after(t0, 5)), down);
        assert_eq!(
            t.observe("orders-0", down, after(t0, 10)),
            MemberHealth::Failed
        );
        assert_eq!(
            t.observe("orders-0", down, after(t0, 15)),
            MemberHealth::Failed,
            "stays failed while unreachable"
        );
    }

    #[test]
    fn many_quick_passes_do_not_fail_early() {
        let mut t = FailureTracker::default();
        let t0 = Instant::now();
        let down = MemberHealth::Unreachable;
        for ms in 0..30 {
            let at = t0 + Duration::from_millis(ms * 100);
            assert_eq!(t.observe("orders-0", down, at), down);
        }
        assert_eq!(
            t.observe("orders-0", down, t0 + FAIL_AFTER),
            MemberHealth::Failed
        );
    }

    #[test]
    fn a_long_gap_alone_does_not_fail() {
        let mut t = FailureTracker::default();
        let t0 = Instant::now();
        let down = MemberHealth::Unreachable;
        assert_eq!(t.observe("orders-0", down, t0), down);
        // Long after FAIL_AFTER, but only the second pass.
        assert_eq!(t.observe("orders-0", down, after(t0, 60)), down);
    }

    #[test]
    fn suspect_and_agent_lost_never_fail() {
        let mut t = FailureTracker::default();
        let t0 = Instant::now();
        for pass in 0..10 {
            for health in [MemberHealth::Suspect, MemberHealth::AgentLost] {
                assert_eq!(t.observe("orders-0", health, after(t0, pass * 5)), health);
            }
        }
    }

    #[test]
    fn a_good_pass_resets_the_streak() {
        let mut t = FailureTracker::default();
        let t0 = Instant::now();
        let down = MemberHealth::Unreachable;
        t.observe("orders-0", down, t0);
        t.observe("orders-0", down, after(t0, 5));
        t.observe("orders-0", MemberHealth::Healthy, after(t0, 8));
        for secs in [10, 15] {
            assert_eq!(t.observe("orders-0", down, after(t0, secs)), down);
        }
    }

    #[test]
    fn streaks_are_per_instance_and_can_be_dropped() {
        let mut t = FailureTracker::default();
        let t0 = Instant::now();
        let down = MemberHealth::Unreachable;
        t.observe("orders-0", down, t0);
        t.observe("orders-0", down, after(t0, 5));
        assert_eq!(t.observe("orders-1", down, after(t0, 10)), down);
        t.retain(&HashSet::from(["orders-1".to_string()]));
        // orders-0 was forgotten, so it starts again.
        assert_eq!(t.observe("orders-0", down, after(t0, 10)), down);
    }

    #[derive(Clone)]
    struct FakeProbe(Arc<HashMap<String, bool>>);

    impl FakeProbe {
        fn new(answers: &[(&str, bool)]) -> Self {
            Self(Arc::new(
                answers.iter().map(|(a, up)| (a.to_string(), *up)).collect(),
            ))
        }
    }

    impl DbProbe for FakeProbe {
        async fn is_alive(&self, addr: String) -> bool {
            self.0.get(&addr).copied().unwrap_or(false)
        }
    }

    fn members() -> Vec<Member> {
        [("orders-0", "h1"), ("orders-1", "h2"), ("orders-2", "h3")]
            .iter()
            .map(|(i, h)| Member {
                instance: i.to_string(),
                host: h.to_string(),
            })
            .collect()
    }

    fn health_of(reports: &[MemberReport], instance: &str) -> MemberHealth {
        reports
            .iter()
            .find(|r| r.instance == instance)
            .unwrap()
            .health
    }

    #[tokio::test]
    async fn assess_separates_a_dead_agent_from_a_dead_database() {
        let now = at("2026-01-01T00:00:01Z");
        // h1: lease gone, database answers -> AgentLost.
        // h2: lease gone, database silent -> Unreachable.
        // h3: lease live, fresh healthy status -> Healthy, and must not be probed.
        let live: HashSet<&str> = HashSet::from(["h3"]);
        let statuses = vec![status("orders-2", "h3", true, T0)];
        let probe = FakeProbe::new(&[("orders-0:5432", true), ("orders-1:5432", false)]);
        let mut tracker = FailureTracker::default();

        let r = assess(
            &probe,
            &mut tracker,
            &members(),
            &statuses,
            &live,
            now,
            Instant::now(),
        )
        .await;
        assert_eq!(health_of(&r, "orders-0"), MemberHealth::AgentLost);
        assert_eq!(health_of(&r, "orders-1"), MemberHealth::Unreachable);
        assert_eq!(health_of(&r, "orders-2"), MemberHealth::Healthy);
    }

    #[tokio::test]
    async fn assess_reports_failed_after_the_grace_period() {
        let now = at("2026-01-01T00:00:01Z");
        let live: HashSet<&str> = HashSet::from(["h2", "h3"]);
        let statuses = vec![
            status("orders-1", "h2", true, T0),
            status("orders-2", "h3", true, T0),
        ];
        // The primary's host is gone and its database is silent.
        let probe = FakeProbe::new(&[]);
        let mut tracker = FailureTracker::default();

        let t0 = Instant::now();
        for pass in 1..=GRACE_PASSES {
            let at = after(t0, u64::from(pass - 1) * 5);
            let r = assess(&probe, &mut tracker, &members(), &statuses, &live, now, at).await;
            let want = if pass < GRACE_PASSES {
                MemberHealth::Unreachable
            } else {
                MemberHealth::Failed
            };
            assert_eq!(health_of(&r, "orders-0"), want, "pass {pass}");
            assert_eq!(health_of(&r, "orders-1"), MemberHealth::Healthy);
        }
    }

    #[tokio::test]
    async fn assess_ignores_a_status_from_the_wrong_host() {
        // A status for orders-1 that names another host does not belong to this member.
        let now = at("2026-01-01T00:00:01Z");
        let live: HashSet<&str> = HashSet::from(["h1", "h2", "h3"]);
        let statuses = vec![status("orders-1", "h9", true, T0)];
        let probe = FakeProbe::new(&[
            ("orders-0:5432", true),
            ("orders-1:5432", true),
            ("orders-2:5432", true),
        ]);
        let mut tracker = FailureTracker::default();

        let r = assess(
            &probe,
            &mut tracker,
            &members(),
            &statuses,
            &live,
            now,
            Instant::now(),
        )
        .await;
        // No matching status, lease live, database answers.
        assert_eq!(health_of(&r, "orders-1"), MemberHealth::Suspect);
    }

    #[test]
    fn a_member_with_no_status_yet_is_failed_after_fail_after() {
        // A replica that was just placed has no status and no database while it copies its
        // data. Detection alone calls that Failed once FAIL_AFTER has passed, so it gives a
        // new member no grace. `replace::ReplaceTracker` does: it will not replace a member
        // that was never healthy for `replace::STARTUP_GRACE`.
        let mut tracker = FailureTracker::default();
        let t0 = Instant::now();
        let now = at("2026-01-01T00:00:30Z");
        let verdict = |tracker: &mut FailureTracker, secs: u64| {
            let raw = classify(true, None, now, Some(false));
            tracker.observe("orders-3", raw, t0 + Duration::from_secs(secs))
        };
        assert_eq!(verdict(&mut tracker, 0), MemberHealth::Unreachable);
        assert_eq!(verdict(&mut tracker, 5), MemberHealth::Unreachable);
        assert_eq!(verdict(&mut tracker, 10), MemberHealth::Failed);
    }
}
