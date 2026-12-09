//! Pure analysis of a write run: which acknowledged rows are gone, how long was
//! the database unavailable, how fast were the writes.

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use std::collections::HashSet;

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Ack {
    pub id: u64,
    pub sent_at: DateTime<Utc>,
    pub acked_at: DateTime<Utc>,
}

#[derive(Debug, PartialEq, Serialize, Deserialize)]
pub struct Report {
    pub acked: usize,
    /// Acked ids missing from the table, ascending.
    pub lost: Vec<u64>,
    /// Ids in the table that were never acked (outcome of the insert was unknown).
    pub unknown_present: usize,
    /// Largest gap between consecutive `acked_at`.
    pub max_unavailable_ms: i64,
    pub p50_ms: f64,
    pub p99_ms: f64,
}

/// Value at quantile `q` (0..=1) of sorted data, linear interpolation.
fn percentile(sorted: &[f64], q: f64) -> f64 {
    match sorted.len() {
        0 => 0.0,
        n => {
            let rank = q * (n - 1) as f64;
            let (lo, frac) = (rank.floor() as usize, rank.fract());
            let hi = (lo + 1).min(n - 1);
            sorted[lo] + (sorted[hi] - sorted[lo]) * frac
        }
    }
}

pub fn analyze(acks: &[Ack], present: &HashSet<u64>) -> Report {
    let acked_ids: HashSet<u64> = acks.iter().map(|a| a.id).collect();
    let mut lost: Vec<u64> = acked_ids.iter().filter(|id| !present.contains(id)).copied().collect();
    lost.sort_unstable();
    let unknown_present = present.iter().filter(|id| !acked_ids.contains(id)).count();

    let mut times: Vec<DateTime<Utc>> = acks.iter().map(|a| a.acked_at).collect();
    times.sort_unstable();
    let max_unavailable_ms =
        times.windows(2).map(|w| (w[1] - w[0]).num_milliseconds()).max().unwrap_or(0);

    let mut lat: Vec<f64> = acks
        .iter()
        .map(|a| (a.acked_at - a.sent_at).num_microseconds().unwrap_or(i64::MAX) as f64 / 1000.0)
        .collect();
    lat.sort_by(f64::total_cmp);

    Report {
        acked: acks.len(),
        lost,
        unknown_present,
        max_unavailable_ms,
        p50_ms: percentile(&lat, 0.50),
        p99_ms: percentile(&lat, 0.99),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::Duration;

    fn t0() -> DateTime<Utc> {
        "2026-12-03T10:00:00Z".parse().unwrap()
    }

    /// Ack for `id`, acked `at_ms` after t0, with `lat_ms` latency.
    fn ack(id: u64, at_ms: i64, lat_ms: i64) -> Ack {
        let acked_at = t0() + Duration::milliseconds(at_ms);
        Ack { id, sent_at: acked_at - Duration::milliseconds(lat_ms), acked_at }
    }

    fn set(ids: &[u64]) -> HashSet<u64> {
        ids.iter().copied().collect()
    }

    #[test]
    fn no_loss_when_all_present() {
        let acks: Vec<Ack> = (1..=5).map(|i| ack(i, i as i64 * 10, 1)).collect();
        let r = analyze(&acks, &set(&[1, 2, 3, 4, 5]));
        assert_eq!(r.acked, 5);
        assert!(r.lost.is_empty());
        assert_eq!(r.unknown_present, 0);
    }

    #[test]
    fn reports_lost_ids() {
        let acks: Vec<Ack> = (1..=5).map(|i| ack(i, i as i64 * 10, 1)).collect();
        let r = analyze(&acks, &set(&[1, 2, 4]));
        assert_eq!(r.lost, vec![3, 5]);
    }

    #[test]
    fn present_but_not_acked_is_not_a_loss() {
        let acks = vec![ack(1, 0, 1), ack(3, 10, 1)];
        let r = analyze(&acks, &set(&[1, 2, 3, 4]));
        assert!(r.lost.is_empty());
        assert_eq!(r.unknown_present, 2);
    }

    #[test]
    fn unavailability_is_max_gap() {
        let acks = vec![ack(1, 0, 1), ack(2, 20, 1), ack(3, 1520, 1), ack(4, 1540, 1)];
        assert_eq!(analyze(&acks, &set(&[1, 2, 3, 4])).max_unavailable_ms, 1500);
    }

    #[test]
    fn percentiles() {
        let acks: Vec<Ack> = (1..=100u64).map(|i| ack(i, i as i64 * 100, i as i64)).collect();
        let present: HashSet<u64> = (1..=100).collect();
        let r = analyze(&acks, &present);
        assert!((r.p50_ms - 50.5).abs() < 1e-9, "{}", r.p50_ms);
        assert!((r.p99_ms - 99.01).abs() < 1e-9, "{}", r.p99_ms);
    }

    #[test]
    fn empty_acks_give_zeros() {
        let r = analyze(&[], &set(&[]));
        assert_eq!(
            r,
            Report { acked: 0, lost: vec![], unknown_present: 0, max_unavailable_ms: 0, p50_ms: 0.0, p99_ms: 0.0 }
        );
        assert_eq!(analyze(&[], &set(&[7])).unknown_present, 1);
    }

    #[test]
    fn single_ack_has_no_gap() {
        let r = analyze(&[ack(1, 0, 7)], &set(&[1]));
        assert_eq!(r.max_unavailable_ms, 0);
        assert_eq!((r.p50_ms, r.p99_ms), (7.0, 7.0));
    }

    #[test]
    fn gap_uses_ack_time_order_not_file_order() {
        let acks = vec![ack(2, 100, 1), ack(1, 0, 1), ack(3, 150, 1)];
        assert_eq!(analyze(&acks, &set(&[1, 2, 3])).max_unavailable_ms, 100);
    }
}
