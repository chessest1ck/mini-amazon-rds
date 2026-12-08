use std::net::SocketAddr;
use std::ops::RangeInclusive;
use std::time::Duration;

/// Runtime configuration, read from environment variables.
///
/// - `MINIRDS_ETCD`: comma-separated list, e.g. `http://127.0.0.1:2379,http://127.0.0.1:2380`.
///   Defaults to `http://127.0.0.1:2379`.
/// - `MINIRDS_LISTEN`: address for the HTTP API. Defaults to `127.0.0.1:8080`.
/// - `MINIRDS_PORT_RANGE`: writer ports to hand out to clusters, as `first-last`, both
///   included. Defaults to `6500-6599`.
/// - `MINIRDS_CONTROLLER_ID`: this controller's name in the leader election and the logs.
///   Defaults to the hostname (`HOSTNAME`), then to `controller`.
/// - `MINIRDS_FAILOVER_WARN_AFTER`: seconds a cluster may stay in `failing_over` before the
///   controller starts warning about it. Defaults to 60. Must be at least 1.
/// - `MINIRDS_REPLACE_AFTER`: seconds a member's host must be gone, or its database failed,
///   before the controller replaces the member. Defaults to 300. Must be at least 1. A retired
///   member is replaced at once, whatever this says.
#[derive(Debug, Clone, PartialEq)]
pub struct Config {
    pub etcd_endpoints: Vec<String>,
    pub listen_addr: SocketAddr,
    pub port_range: RangeInclusive<u16>,
    pub controller_id: String,
    pub failover_warn_after: Duration,
    pub replace_after: Duration,
}

impl Config {
    pub fn from_env() -> Result<Self, String> {
        Self::from_lookup(|k| std::env::var(k).ok())
    }

    /// Same as `from_env`, but takes the variable lookup as a parameter so it can be tested
    /// without touching the process environment.
    pub fn from_lookup(get: impl Fn(&str) -> Option<String>) -> Result<Self, String> {
        let etcd_endpoints: Vec<String> = get("MINIRDS_ETCD")
            .unwrap_or_else(|| "http://127.0.0.1:2379".to_string())
            .split(',')
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_string)
            .collect();
        if etcd_endpoints.is_empty() {
            return Err("MINIRDS_ETCD is empty".into());
        }

        let listen_raw = get("MINIRDS_LISTEN").unwrap_or_else(|| "127.0.0.1:8080".to_string());
        let listen_addr = listen_raw
            .parse::<SocketAddr>()
            .map_err(|e| format!("MINIRDS_LISTEN={listen_raw:?} is not a socket address: {e}"))?;

        let range_raw = get("MINIRDS_PORT_RANGE").unwrap_or_else(|| "6500-6599".to_string());
        let port_range = parse_port_range(&range_raw).ok_or_else(|| {
            format!("MINIRDS_PORT_RANGE={range_raw:?} is not a port range like 6500-6599")
        })?;

        // The id is only a label. Two controllers with the same id still elect one leader.
        let controller_id = get("MINIRDS_CONTROLLER_ID")
            .or_else(|| get("HOSTNAME"))
            .map(|id| id.trim().to_string())
            .filter(|id| !id.is_empty())
            .unwrap_or_else(|| "controller".to_string());

        let failover_warn_after = seconds(&get, "MINIRDS_FAILOVER_WARN_AFTER", 60)?;
        let replace_after = seconds(&get, "MINIRDS_REPLACE_AFTER", 300)?;

        Ok(Self {
            etcd_endpoints,
            listen_addr,
            port_range,
            controller_id,
            failover_warn_after,
            replace_after,
        })
    }
}

/// A whole number of seconds, at least 1, from the variable `name` (or `default` when unset).
fn seconds(
    get: &impl Fn(&str) -> Option<String>,
    name: &str,
    default: u64,
) -> Result<Duration, String> {
    let raw = get(name).unwrap_or_else(|| default.to_string());
    raw.trim()
        .parse::<u64>()
        .ok()
        .filter(|secs| *secs > 0)
        .map(Duration::from_secs)
        .ok_or_else(|| format!("{name}={raw:?} is not a number of seconds above 0"))
}

/// Parse `first-last`. Port 0 is not allowed, because the topology uses 0 for "unassigned".
fn parse_port_range(raw: &str) -> Option<RangeInclusive<u16>> {
    let (first, last) = raw.split_once('-')?;
    let first: u16 = first.trim().parse().ok()?;
    let last: u16 = last.trim().parse().ok()?;
    (first != 0 && first <= last).then_some(first..=last)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashMap;

    fn env(pairs: &[(&str, &str)]) -> impl Fn(&str) -> Option<String> {
        let map: HashMap<String, String> = pairs
            .iter()
            .map(|(k, v)| (k.to_string(), v.to_string()))
            .collect();
        move |k| map.get(k).cloned()
    }

    #[test]
    fn defaults_when_unset() {
        let cfg = Config::from_lookup(env(&[])).unwrap();
        assert_eq!(cfg.etcd_endpoints, vec!["http://127.0.0.1:2379"]);
        assert_eq!(cfg.listen_addr, "127.0.0.1:8080".parse().unwrap());
        assert_eq!(cfg.port_range, 6500..=6599);
        assert_eq!(cfg.controller_id, "controller");
        assert_eq!(cfg.failover_warn_after, Duration::from_secs(60));
        assert_eq!(cfg.replace_after, Duration::from_secs(300));
    }

    #[test]
    fn parses_the_replace_time() {
        let cfg = Config::from_lookup(env(&[("MINIRDS_REPLACE_AFTER", " 10 ")])).unwrap();
        assert_eq!(cfg.replace_after, Duration::from_secs(10));
    }

    #[test]
    fn rejects_a_bad_replace_time() {
        for bad in ["", "0", "-1", "1.5", "later"] {
            let err = Config::from_lookup(env(&[("MINIRDS_REPLACE_AFTER", bad)])).unwrap_err();
            assert!(err.contains("MINIRDS_REPLACE_AFTER"), "{bad:?}");
        }
    }

    #[test]
    fn parses_the_failover_warn_time() {
        let cfg = Config::from_lookup(env(&[("MINIRDS_FAILOVER_WARN_AFTER", " 5 ")])).unwrap();
        assert_eq!(cfg.failover_warn_after, Duration::from_secs(5));
    }

    #[test]
    fn rejects_a_bad_failover_warn_time() {
        for bad in ["", "0", "-1", "1.5", "soon"] {
            let err =
                Config::from_lookup(env(&[("MINIRDS_FAILOVER_WARN_AFTER", bad)])).unwrap_err();
            assert!(err.contains("MINIRDS_FAILOVER_WARN_AFTER"), "{bad:?}");
        }
    }

    #[test]
    fn controller_id_prefers_the_setting_then_the_hostname() {
        let both = [("MINIRDS_CONTROLLER_ID", " ctl-a "), ("HOSTNAME", "box")];
        let cfg = Config::from_lookup(env(&both)).unwrap();
        assert_eq!(cfg.controller_id, "ctl-a");

        let cfg = Config::from_lookup(env(&[("HOSTNAME", "box")])).unwrap();
        assert_eq!(cfg.controller_id, "box");

        let blank = [("MINIRDS_CONTROLLER_ID", "  "), ("HOSTNAME", "box")];
        let cfg = Config::from_lookup(env(&blank)).unwrap();
        assert_eq!(
            cfg.controller_id, "controller",
            "a blank setting is not an id"
        );
    }

    #[test]
    fn parses_port_range() {
        let cfg = Config::from_lookup(env(&[("MINIRDS_PORT_RANGE", " 7000 - 7000 ")])).unwrap();
        assert_eq!(cfg.port_range, 7000..=7000);
    }

    #[test]
    fn rejects_bad_port_range() {
        for bad in [
            "",
            "6500",
            "6599-6500",
            "0-10",
            "a-b",
            "6500-70000",
            "1-2-3",
        ] {
            let err = Config::from_lookup(env(&[("MINIRDS_PORT_RANGE", bad)])).unwrap_err();
            assert!(err.contains("MINIRDS_PORT_RANGE"), "{bad:?}");
        }
    }

    #[test]
    fn parses_multiple_endpoints_with_whitespace() {
        let cfg = Config::from_lookup(env(&[(
            "MINIRDS_ETCD",
            " http://a:2379 , http://b:2379,,http://c:2379 ",
        )]))
        .unwrap();
        assert_eq!(
            cfg.etcd_endpoints,
            vec!["http://a:2379", "http://b:2379", "http://c:2379"]
        );
    }

    #[test]
    fn rejects_empty_endpoints() {
        assert!(Config::from_lookup(env(&[("MINIRDS_ETCD", " , ")])).is_err());
    }

    #[test]
    fn rejects_bad_listen_addr() {
        let err = Config::from_lookup(env(&[("MINIRDS_LISTEN", "not-an-addr")])).unwrap_err();
        assert!(err.contains("MINIRDS_LISTEN"));
    }
}
