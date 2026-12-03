use std::net::SocketAddr;

/// Runtime configuration, read from environment variables.
///
/// - `MINIRDS_ETCD`: comma-separated list, e.g. `http://127.0.0.1:2379,http://127.0.0.1:2380`.
///   Defaults to `http://127.0.0.1:2379`.
/// - `MINIRDS_LISTEN`: address for the HTTP API. Defaults to `127.0.0.1:8080`.
#[derive(Debug, Clone, PartialEq)]
pub struct Config {
    pub etcd_endpoints: Vec<String>,
    pub listen_addr: SocketAddr,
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

        Ok(Self { etcd_endpoints, listen_addr })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashMap;

    fn env(pairs: &[(&str, &str)]) -> impl Fn(&str) -> Option<String> {
        let map: HashMap<String, String> =
            pairs.iter().map(|(k, v)| (k.to_string(), v.to_string())).collect();
        move |k| map.get(k).cloned()
    }

    #[test]
    fn defaults_when_unset() {
        let cfg = Config::from_lookup(env(&[])).unwrap();
        assert_eq!(cfg.etcd_endpoints, vec!["http://127.0.0.1:2379"]);
        assert_eq!(cfg.listen_addr, "127.0.0.1:8080".parse().unwrap());
    }

    #[test]
    fn parses_multiple_endpoints_with_whitespace() {
        let cfg = Config::from_lookup(env(&[(
            "MINIRDS_ETCD",
            " http://a:2379 , http://b:2379,,http://c:2379 ",
        )]))
        .unwrap();
        assert_eq!(cfg.etcd_endpoints, vec!["http://a:2379", "http://b:2379", "http://c:2379"]);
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
