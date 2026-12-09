//! `minirds`: command-line client for the Mini-RDS controller REST API.

use anyhow::{Context, Result, bail};
use chrono::{DateTime, SecondsFormat, Utc};
use clap::{Parser, Subcommand};
use common::valid_cluster_id;
use reqwest::blocking::Client;
use serde::{Deserialize, Serialize};
use serde_json::json;
use std::time::Duration;

const TIMEOUT: Duration = Duration::from_secs(10);

#[derive(Parser)]
#[command(name = "minirds", about = "Mini-RDS command-line client")]
struct Cli {
    /// Controller API base URL.
    #[arg(
        long,
        global = true,
        env = "MINIRDS_API",
        default_value = "http://localhost:8080"
    )]
    api: String,
    #[command(subcommand)]
    cmd: Cmd,
}

#[derive(Subcommand)]
enum Cmd {
    /// Create a cluster.
    Create {
        name: String,
        /// Number of standby replicas.
        #[arg(long, default_value_t = 2)]
        replicas: u32,
        /// Synchronous replication (default: async).
        #[arg(long)]
        sync: bool,
    },
    /// List clusters.
    List,
    /// Show one cluster.
    #[command(alias = "status")]
    Get { name: String },
    /// Change a cluster's number of standby replicas.
    Scale {
        name: String,
        /// New number of standby replicas.
        #[arg(long)]
        replicas: u32,
    },
    /// Delete a cluster.
    Delete { name: String },
    /// Request an immediate backup of a cluster.
    Backup { name: String },
    /// List a cluster's backups, oldest first.
    Backups { name: String },
    /// Create a new cluster from another cluster's backups.
    Restore {
        /// Name of the new cluster.
        name: String,
        /// Cluster to restore from.
        #[arg(long = "from")]
        from: String,
        /// Restore to this point in time (RFC3339); default: latest.
        #[arg(long)]
        at: Option<String>,
        /// Number of standby replicas.
        #[arg(long, default_value_t = 2)]
        replicas: u32,
        /// Synchronous replication (default: async).
        #[arg(long)]
        sync: bool,
    },
}

/// One entry of a cluster's backup list.
#[derive(Debug, Deserialize)]
struct BackupView {
    name: String,
    finish_time: String,
}

/// The reply to a backup request.
#[derive(Debug, Deserialize)]
struct BackupRequested {
    requested_at: String,
}

/// The fields of the controller's cluster view that the CLI shows. `phase` stays a
/// string so a phase added later does not break the CLI.
#[derive(Debug, Deserialize, Serialize)]
struct ClusterView {
    name: String,
    replicas: u32,
    mode: String,
    #[serde(default)]
    deleting: bool,
    phase: Option<String>,
    writer_port: Option<u16>,
}

impl ClusterView {
    fn phase(&self) -> &str {
        self.phase.as_deref().unwrap_or("-")
    }

    fn writer(&self) -> String {
        match self.writer_port {
            Some(p) => format!("localhost:{p}"),
            None => "-".to_string(),
        }
    }
}

fn check_name(name: &str) -> Result<()> {
    if !valid_cluster_id(name) {
        bail!("invalid cluster name {name:?}: must match ^[a-z][a-z0-9-]{{2,30}}$");
    }
    Ok(())
}

struct Api {
    base: String,
    http: Client,
}

impl Api {
    /// One request. Returns the body of a 2xx response; anything else is an error
    /// carrying the status and the server's body as-is.
    fn call(&self, req: reqwest::blocking::RequestBuilder) -> Result<String> {
        let resp = req
            .timeout(TIMEOUT)
            .send()
            .map_err(|e| anyhow::anyhow!("cannot reach the controller at {}: {e}", self.base))?;
        let status = resp.status();
        let text = resp.text().context("reading the response body")?;
        if !status.is_success() {
            bail!("HTTP {}: {}", status.as_u16(), text.trim());
        }
        Ok(text)
    }

    fn url(&self, path: &str) -> String {
        format!("{}{path}", self.base)
    }
}

fn parse<T: serde::de::DeserializeOwned>(body: &str, what: &str) -> Result<T> {
    serde_json::from_str(body).with_context(|| format!("parsing {what}"))
}

/// Left-aligned columns separated by two spaces, no trailing spaces.
fn table(rows: &[Vec<String>]) -> String {
    let cols = rows.iter().map(Vec::len).max().unwrap_or(0);
    let widths: Vec<usize> = (0..cols)
        .map(|c| {
            rows.iter()
                .filter_map(|r| r.get(c))
                .map(String::len)
                .max()
                .unwrap_or(0)
        })
        .collect();
    rows.iter()
        .map(|r| {
            let cells: Vec<String> = r
                .iter()
                .enumerate()
                .map(|(i, c)| format!("{c:<w$}", w = widths[i]))
                .collect();
            format!("{}\n", cells.join("  ").trim_end())
        })
        .collect()
}

fn list_table(views: &[ClusterView]) -> String {
    let mut rows = vec![
        ["NAME", "PHASE", "REPLICAS", "MODE", "WRITER"]
            .map(String::from)
            .to_vec(),
    ];
    for v in views {
        rows.push(vec![
            v.name.clone(),
            v.phase().to_string(),
            v.replicas.to_string(),
            v.mode.clone(),
            v.writer(),
        ]);
    }
    table(&rows)
}

fn view_text(v: &ClusterView) -> String {
    format!(
        "name: {}\nphase: {}\nreplicas: {}\nmode: {}\ndeleting: {}\nwriter endpoint: {}\n",
        v.name,
        v.phase(),
        v.replicas,
        v.mode,
        v.deleting,
        v.writer(),
    )
}

fn backups_table(backups: &[BackupView]) -> String {
    let mut rows = vec![["NAME", "FINISHED"].map(String::from).to_vec()];
    for b in backups {
        rows.push(vec![b.name.clone(), b.finish_time.clone()]);
    }
    table(&rows)
}

fn run(cli: Cli) -> Result<String> {
    let api = Api {
        base: cli.api.trim_end_matches('/').to_string(),
        http: Client::new(),
    };
    Ok(match cli.cmd {
        Cmd::Create {
            name,
            replicas,
            sync,
        } => {
            check_name(&name)?;
            let mode = if sync { "sync" } else { "async" };
            let body = json!({"name": name, "replicas": replicas, "mode": mode});
            let text = api.call(api.http.post(api.url("/clusters")).json(&body))?;
            let v: ClusterView = parse(&text, "the created cluster")?;
            format!("created {} (phase {})\n", v.name, v.phase())
        }
        Cmd::List => {
            let text = api.call(api.http.get(api.url("/clusters")))?;
            let views: Vec<ClusterView> = parse(&text, "the cluster list")?;
            list_table(&views)
        }
        Cmd::Get { name } => {
            check_name(&name)?;
            let text = api.call(api.http.get(api.url(&format!("/clusters/{name}"))))?;
            view_text(&parse(&text, "the cluster")?)
        }
        Cmd::Scale { name, replicas } => {
            check_name(&name)?;
            let body = json!({"replicas": replicas});
            let text = api.call(
                api.http
                    .patch(api.url(&format!("/clusters/{name}")))
                    .json(&body),
            )?;
            let v: ClusterView = parse(&text, "the scaled cluster")?;
            format!(
                "scaling {} to {} replicas (phase {})\n",
                v.name,
                v.replicas,
                v.phase()
            )
        }
        Cmd::Delete { name } => {
            check_name(&name)?;
            api.call(api.http.delete(api.url(&format!("/clusters/{name}"))))?;
            format!("deleting {name}\n")
        }
        Cmd::Backup { name } => {
            check_name(&name)?;
            let text = api.call(api.http.post(api.url(&format!("/clusters/{name}/backups"))))?;
            let r: BackupRequested = parse(&text, "the backup request")?;
            format!("backup requested for {name} at {}\n", r.requested_at)
        }
        Cmd::Backups { name } => {
            check_name(&name)?;
            let text = api.call(api.http.get(api.url(&format!("/clusters/{name}/backups"))))?;
            backups_table(&parse::<Vec<BackupView>>(&text, "the backup list")?)
        }
        Cmd::Restore {
            name,
            from,
            at,
            replicas,
            sync,
        } => {
            check_name(&name)?;
            check_name(&from)?;
            if from == name {
                bail!("cannot restore {name:?} from itself");
            }
            let target: Option<String> = at
                .map(|s| {
                    DateTime::parse_from_rfc3339(&s)
                        .map(|t| {
                            t.with_timezone(&Utc)
                                .to_rfc3339_opts(SecondsFormat::AutoSi, true)
                        })
                        .with_context(|| format!("invalid --at {s:?}: expected RFC3339"))
                })
                .transpose()?;
            let mode = if sync { "sync" } else { "async" };
            let body = json!({
                "name": name, "replicas": replicas, "mode": mode,
                "restore": {"from_cluster": from, "target_time": target},
            });
            let text = api.call(api.http.post(api.url("/clusters")).json(&body))?;
            let v: ClusterView = parse(&text, "the restored cluster")?;
            format!(
                "restoring {} from {from} (to {}) (phase {})\n",
                v.name,
                target.as_deref().unwrap_or("latest"),
                v.phase()
            )
        }
    })
}

fn main() {
    match run(Cli::parse()) {
        Ok(out) => print!("{out}"),
        Err(e) => {
            eprintln!("error: {e:#}");
            std::process::exit(1);
        }
    }
}
