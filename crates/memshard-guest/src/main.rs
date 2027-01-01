//! In-guest program for the MemShard kill-test.
//!
//! Everything here runs inside a virtax machine. It never talks to the virtax
//! control API and never reads cluster credentials.

mod dataset;
mod index;
mod probe;
mod serve;
mod smaps;

use std::path::PathBuf;
use std::time::Instant;

use anyhow::{Context, Result};
use clap::{Parser, Subcommand};

#[derive(Parser, Debug)]
#[command(name = "memshard-guest", about = "MemShard in-guest query service")]
struct Cli {
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand, Debug)]
enum Command {
    /// Write a synthetic JSONL dataset of about `--bytes` bytes.
    Generate {
        #[arg(long)]
        bytes: u64,
        #[arg(long, default_value = "/var/lib/memshard/dataset.jsonl")]
        out: PathBuf,
        #[arg(long, default_value_t = 1)]
        seed: u64,
    },
    /// Build a Tantivy index. `--ram` keeps the finished index in process memory.
    Index {
        #[arg(long, default_value = "/var/lib/memshard/dataset.jsonl")]
        data: PathBuf,
        #[arg(long, default_value = "/var/lib/memshard/index")]
        dir: PathBuf,
        /// Keep the index in a RAM directory after building (also writes `dir`).
        #[arg(long)]
        ram: bool,
    },
    /// Serve read-only queries from an index already loaded in RAM.
    Serve {
        #[arg(long, default_value = "/var/lib/memshard/index")]
        dir: PathBuf,
        #[arg(long, default_value = "127.0.0.1:18080")]
        listen: String,
        /// Load the on-disk index into a RAM directory before serving.
        #[arg(long)]
        ram: bool,
    },
    /// Probe `/health` only. Does not search the index.
    Health {
        #[arg(long, default_value = "127.0.0.1:18080")]
        addr: String,
    },
    /// Run one read-only query against a local serve process.
    Query {
        #[arg(long, default_value = "127.0.0.1:18080")]
        addr: String,
        #[arg(long)]
        q: String,
        #[arg(long, default_value_t = 10)]
        n: u32,
    },
    /// Run a read-only query workload against a local server.
    Workload {
        #[arg(long, default_value = "127.0.0.1:18080")]
        addr: String,
        #[arg(long, default_value_t = 40)]
        queries: u32,
        /// Keep querying for this many seconds. Overrides `--queries` when set.
        #[arg(long)]
        duration_secs: Option<u64>,
    },
    /// Time a cold load: open the on-disk index and run the first query.
    ColdQuery {
        #[arg(long, default_value = "/var/lib/memshard/index")]
        dir: PathBuf,
    },
    /// Print smaps_rollup for this process, or for `--pid`.
    Smaps {
        #[arg(long)]
        pid: Option<u32>,
    },
    /// TCP connect probe. Prints one JSON object.
    Probe {
        #[arg(long)]
        addr: String,
        #[arg(long, default_value_t = 2000)]
        timeout_ms: u64,
    },
    /// Print the PID of a serve process listening on `--listen`, if found.
    FindServe {
        #[arg(long, default_value = "18080")]
        port: u16,
    },
}

fn main() -> Result<()> {
    let cli = Cli::parse();
    match cli.command {
        Command::Generate { bytes, out, seed } => {
            let written = dataset::generate(&out, bytes, seed)?;
            println!("generated_bytes={written}");
            Ok(())
        }
        Command::Index { data, dir, ram } => {
            let started = Instant::now();
            index::build(&data, &dir, ram)?;
            println!("index_ms={}", started.elapsed().as_millis());
            Ok(())
        }
        Command::Serve { dir, listen, ram } => serve::serve(&dir, &listen, ram),
        Command::Health { addr } => {
            serve::check_health(&addr)?;
            println!("{{\"ok\":true}}");
            Ok(())
        }
        Command::Query { addr, q, n } => {
            let (code, body) = serve::query_once(&addr, &q, n)?;
            println!("{body}");
            if code == 200 {
                Ok(())
            } else {
                anyhow::bail!("query returned HTTP {code}");
            }
        }
        Command::Workload {
            addr,
            queries,
            duration_secs,
        } => {
            let report = if let Some(secs) = duration_secs {
                serve::run_workload_for(&addr, None, Some(secs))?
            } else {
                serve::run_workload(&addr, queries)?
            };
            println!("{}", serde_json::to_string(&report)?);
            Ok(())
        }
        Command::ColdQuery { dir } => {
            let started = Instant::now();
            let hits = index::first_query_from_disk(&dir)?;
            println!(
                "cold_first_query_ms={} hits={hits}",
                started.elapsed().as_millis()
            );
            Ok(())
        }
        Command::Smaps { pid } => {
            let rollup = smaps::read(pid)?;
            println!("{}", serde_json::to_string(&rollup)?);
            Ok(())
        }
        Command::Probe { addr, timeout_ms } => {
            let result = probe::tcp(&addr, timeout_ms);
            println!("{}", serde_json::to_string(&result)?);
            Ok(())
        }
        Command::FindServe { port } => {
            let pid = serve::find_listener_pid(port)
                .with_context(|| format!("no process listening on port {port}"))?;
            println!("{pid}");
            Ok(())
        }
    }
}
