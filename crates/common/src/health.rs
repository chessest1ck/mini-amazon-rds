//! How the controller judges one cluster member. Produced by the controller's failure
//! detection; step 4 (failover) reads it.

// Re-exported so a crate that only compares status timestamps does not need its own
// chrono dependency.
pub use chrono::{DateTime, Utc};

#[derive(Hash, Eq, PartialEq, Clone, Copy, Debug)]
pub enum MemberHealth {
    /// Host lease live, status fresh, `db_reachable` true.
    Healthy,
    /// Host lease live, but the status is missing or stale, and the database answers a
    /// direct check. The agent is stuck; the database is fine. Never a failure.
    Suspect,
    /// Host lease gone, but the database answers a direct check. The agent is down, not
    /// the database. Not a failure.
    AgentLost,
    /// The database does not answer, or a fresh status says `db_reachable` is false.
    /// Counts toward failure.
    Unreachable,
    /// `Unreachable` for several passes in a row. Failover (step 4) acts on this.
    Failed,
}
