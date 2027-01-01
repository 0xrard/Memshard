//! In-guest program for the MemShard kill-test.
//!
//! Everything here runs inside a virtax machine. It never talks to the virtax
//! control API and never reads cluster credentials.

mod dataset;
mod index;
mod mem_report;
mod private;
mod probe;
mod serve;
mod sha256;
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
    /// Serve queries from the shared RAM index plus the private overlay.
    Serve {
        #[arg(long, default_value = "/var/lib/memshard/index")]
        dir: PathBuf,
        #[arg(long, default_value = "127.0.0.1:18080")]
        listen: String,
        /// Load the on-disk index into a RAM directory before serving.
        #[arg(long)]
        ram: bool,
        /// Append-only private JSONL on the tenant disk.
        #[arg(long, default_value = private::DEFAULT_JSONL)]
        private_jsonl: PathBuf,
        /// After each ingest commit, sync, drop caches, and fstrim.
        #[arg(long, default_value_t = true, action = clap::ArgAction::Set)]
        ingest_trim: bool,
        /// Disable ingest trim. Equivalent to `--ingest-trim false`.
        #[arg(long)]
        no_ingest_trim: bool,
    },
    /// POST JSONL documents into the local private overlay.
    Ingest {
        #[arg(long, default_value = "127.0.0.1:18080")]
        addr: String,
        #[arg(long)]
        file: PathBuf,
    },
    /// Dump private docs with a count and a checksum.
    Export {
        #[arg(long, default_value = "127.0.0.1:18080")]
        addr: String,
    },
    /// Print private doc count and checksum.
    Private {
        #[arg(long, default_value = "127.0.0.1:18080")]
        addr: String,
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
    /// Touch `--bytes` of anonymous memory, print smaps, then hold.
    TouchMem {
        #[arg(long, default_value_t = 64 * 1024 * 1024)]
        bytes: u64,
        #[arg(long, default_value_t = 15000)]
        hold_ms: u64,
    },
    /// Print serve/helper RSS, page cache, and /tmp usage.
    MemReport {
        #[arg(long)]
        pid: Option<u32>,
        #[arg(long, default_value = private::DEFAULT_JSONL)]
        private_jsonl: PathBuf,
    },
    /// Print /proc/meminfo, serve RSS/Pss/Private_Dirty, slab, and page tables.
    DiagMem {
        #[arg(long, default_value = "snapshot")]
        step: String,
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
        Command::Serve {
            dir,
            listen,
            ram,
            private_jsonl,
            ingest_trim,
            no_ingest_trim,
        } => serve::serve_with_private(
            &dir,
            &listen,
            ram,
            &private_jsonl,
            ingest_trim && !no_ingest_trim,
        ),
        Command::Ingest { addr, file } => {
            let (code, out) = serve::ingest_file(&addr, &file)?;
            println!("{out}");
            if code == 200 {
                Ok(())
            } else {
                anyhow::bail!("ingest returned HTTP {code}");
            }
        }
        Command::TouchMem { bytes, hold_ms } => {
            touch_mem(bytes, hold_ms)?;
            Ok(())
        }
        Command::Export { addr } => {
            let (code, out) = serve::export_once(&addr)?;
            println!("{out}");
            if code == 200 {
                Ok(())
            } else {
                anyhow::bail!("export returned HTTP {code}");
            }
        }
        Command::Private { addr } => {
            let (code, out) = serve::private_once(&addr)?;
            println!("{out}");
            if code == 200 {
                Ok(())
            } else {
                anyhow::bail!("private stats returned HTTP {code}");
            }
        }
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
        Command::MemReport { pid, private_jsonl } => {
            let report = mem_report::capture(pid, &private_jsonl)?;
            println!("{}", serde_json::to_string(&report)?);
            Ok(())
        }
        Command::DiagMem { step } => {
            let report = mem_report::capture_diag(&step)?;
            println!("{}", serde_json::to_string(&report)?);
            Ok(())
        }
    }
}

fn touch_mem(bytes: u64, hold_ms: u64) -> Result<()> {
    let len = bytes as usize;
    let mut buf = vec![0_u8; len];
    let page = 4096;
    let mut i = 0;
    while i < buf.len() {
        buf[i] = 1;
        i += page;
    }
    if let Some(last) = buf.last_mut() {
        *last = 1;
    }
    let rollup = smaps::read(None)?;
    println!(
        "{}",
        serde_json::json!({
            "ready": true,
            "bytes": bytes,
            "rss_kb": rollup.rss_kb,
            "private_dirty_kb": rollup.private_dirty_kb,
        })
    );
    let _ = std::io::Write::flush(&mut std::io::stdout());
    std::thread::sleep(std::time::Duration::from_millis(hold_ms));
    drop(buf);
    private::release_heap();
    Ok(())
}
