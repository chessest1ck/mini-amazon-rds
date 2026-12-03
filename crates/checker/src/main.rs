//! `minirds-check`: write-checking client.
//!
//! `write` inserts sequential ids and records each acknowledged one;
//! `verify` reports which acknowledged ids are missing from the table.
//! Exit codes: 0 ok, 1 error, 2 an acknowledged row was lost.

use anyhow::Result;
use clap::{Parser, Subcommand};
use minirds_check::runner::{parse_duration, verify, write};
use std::path::PathBuf;
use std::process::ExitCode;

#[derive(Parser)]
#[command(name = "minirds-check")]
struct Cli {
    #[command(subcommand)]
    cmd: Cmd,
}

#[derive(Subcommand)]
enum Cmd {
    /// Insert sequential ids for a while, appending each acked insert to --out.
    Write {
        #[arg(long)]
        dsn: String,
        #[arg(long, default_value = "60s", value_parser = parse_duration)]
        duration: std::time::Duration,
        #[arg(long)]
        out: PathBuf,
    },
    /// Compare the acks file with the rows in `checks` and print a JSON report.
    Verify {
        #[arg(long)]
        dsn: String,
        #[arg(long)]
        acks: PathBuf,
    },
}

async fn run(cli: Cli) -> Result<ExitCode> {
    match cli.cmd {
        Cmd::Write { dsn, duration, out } => {
            let s = write(&dsn, duration, &out).await?;
            eprintln!("write finished: {} acked, {} failed or timed out", s.acked, s.failed);
            Ok(ExitCode::SUCCESS)
        }
        Cmd::Verify { dsn, acks } => {
            let report = verify(&dsn, &acks).await?;
            println!("{}", serde_json::to_string_pretty(&report)?);
            if report.lost.is_empty() {
                Ok(ExitCode::SUCCESS)
            } else {
                eprintln!("LOST {} acknowledged rows", report.lost.len());
                Ok(ExitCode::from(2))
            }
        }
    }
}

#[tokio::main]
async fn main() -> ExitCode {
    match run(Cli::parse()).await {
        Ok(code) => code,
        Err(e) => {
            eprintln!("error: {e:#}");
            ExitCode::from(1)
        }
    }
}
