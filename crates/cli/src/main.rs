//! `minirds`: command-line client for the Mini-RDS controller REST API.

use anyhow::{Context, Result, bail};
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
    /// Delete a cluster.
    Delete { name: String },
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
        Cmd::Delete { name } => {
            check_name(&name)?;
            api.call(api.http.delete(api.url(&format!("/clusters/{name}"))))?;
            format!("deleting {name}\n")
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
