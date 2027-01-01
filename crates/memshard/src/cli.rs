//! CLI for the MemShard control plane.

use std::path::PathBuf;

use clap::{Parser, Subcommand};

use memshard_killtest::config::{
    DEFAULT_CPUS, DEFAULT_DATASET_GIB, DEFAULT_IMAGE, DEFAULT_LOAD_SECS, DEFAULT_MEMORY_GIB,
};

#[derive(Parser, Debug, Clone)]
#[command(
    name = "memshard",
    about = "Turn one warm RAM index into isolated per-tenant query endpoints"
)]
pub struct Cli {
    /// Print the plan and create nothing. Never opens a virtax client.
    #[arg(long, global = true)]
    pub dry_run: bool,
    /// Run id. Generated on `index build` when omitted; later commands read state.
    #[arg(long, global = true)]
    pub run_id: Option<String>,
    /// Directory for generation metadata and tenant records.
    #[arg(long, global = true, default_value = ".memshard")]
    pub state_dir: PathBuf,
    /// Path to the compiled `memshard-guest` binary.
    #[arg(long, global = true)]
    pub guest_bin: Option<PathBuf>,
    /// Seconds to wait for `/health` on a cold start that loads an index into RAM.
    #[arg(long, global = true, default_value_t = 300)]
    pub cold_health_secs: u64,
    /// Seconds to wait for `/health` on a warm fork or a wake.
    #[arg(long, global = true, default_value_t = 15)]
    pub warm_health_secs: u64,
    /// After each private ingest commit, sync, drop guest caches, and fstrim.
    /// Pass `--ingest-trim false` to compare without the extra trim.
    #[arg(long, global = true, default_value_t = true, action = clap::ArgAction::Set)]
    pub ingest_trim: bool,
    /// Disable ingest trim. Equivalent to `--ingest-trim false`.
    #[arg(long, global = true)]
    pub no_ingest_trim: bool,
    #[command(subcommand)]
    pub command: Command,
}

#[derive(Subcommand, Debug, Clone)]
pub enum Command {
    /// Build a generation: load, index, capture a Point, delete the loader.
    Index {
        #[command(subcommand)]
        command: IndexCommand,
    },
    /// Add, remove, list, ingest, or fork tenant VMs.
    Tenant {
        #[command(subcommand)]
        command: TenantCommand,
    },
    /// Query one tenant. Health is checked before the first query of this process.
    Query {
        tenant: String,
        q: String,
        #[arg(long, default_value_t = 10)]
        n: u32,
    },
    /// HTTP router: `/t/<tenant>/query?q=` forwards into that tenant VM.
    Serve {
        #[arg(long, default_value = "127.0.0.1:8080")]
        listen: String,
        /// Hibernate a tenant after this many idle seconds. 0 disables hibernate.
        #[arg(long, default_value_t = 120)]
        idle_secs: u64,
        /// Bench or local demo only. Disables per-tenant bearer tokens.
        #[arg(long)]
        no_auth: bool,
    },
    /// Print tenants, current point, and worker memory from the API.
    Status,
    /// List, then delete, every resource this run created.
    Down {
        #[arg(long)]
        list_only: bool,
    },
    /// Reproducible benchmark with a fair prebuilt-index cold baseline.
    Bench {
        #[arg(long, default_value_t = 6)]
        tenants: u8,
        #[arg(long, default_value_t = DEFAULT_DATASET_GIB)]
        dataset_gib: f64,
        #[arg(long, default_value_t = DEFAULT_MEMORY_GIB)]
        memory_gib: u64,
        #[arg(long, default_value_t = DEFAULT_LOAD_SECS)]
        load_secs: u64,
        /// Keep tenants and the point after the bench.
        #[arg(long)]
        keep: bool,
        /// Ingest this many MiB of unique private docs per tenant. 0 keeps the default bench.
        #[arg(long, default_value_t = 0)]
        private_docs_mib: u64,
        /// Comma-separated tenant counts for one warm RAM-ratio sweep, e.g. 2,4,8,12,16.
        #[arg(long)]
        sweep: Option<String>,
        /// Write sweep JSON here. CSV uses the same stem.
        #[arg(long, default_value = "memshard-sweep.json")]
        sweep_out: PathBuf,
    },
    /// Build a new generation, start replacement tenants, switch routing, remove old forks.
    Refresh {
        #[arg(long, default_value_t = DEFAULT_DATASET_GIB)]
        dataset_gib: f64,
        /// Seconds to wait for in-flight queries on an old fork after the route switches.
        #[arg(long, default_value_t = 3)]
        drain_secs: u64,
        /// Run continuous queries and ingests through a local --no-auth router during refresh.
        #[arg(long)]
        under_load: bool,
        /// Seconds of query/ingest load when --under-load is set.
        #[arg(long, default_value_t = 20)]
        load_secs: u64,
        /// Keep the previous generation Point for rollback. Default on.
        #[arg(long, default_value_t = true, action = clap::ArgAction::Set)]
        keep_previous: bool,
        /// Move this tenant first and probe it before rolling out the rest.
        #[arg(long)]
        canary: Option<String>,
        /// Seconds of probe workload on the canary and the tenants still on the old generation.
        #[arg(long, default_value_t = 20)]
        canary_secs: u64,
        /// Abort the canary if its p99 exceeds this multiple of the old-generation p99.
        #[arg(long, default_value_t = 1.5)]
        canary_max_p99_ratio: f64,
        /// Make the new-generation canary guest return query errors, to demo auto-abort.
        #[arg(long)]
        canary_fail_inject: bool,
    },
    /// Swap the guest binary for every tenant by building a new Point from the current corpus.
    Upgrade {
        /// Seconds to wait for in-flight queries on an old fork after the route switches.
        #[arg(long, default_value_t = 3)]
        drain_secs: u64,
        /// Run continuous queries and ingests through a local --no-auth router during upgrade.
        #[arg(long)]
        under_load: bool,
        /// Seconds of query/ingest load when --under-load is set.
        #[arg(long, default_value_t = 20)]
        load_secs: u64,
        /// Keep the previous generation Point for rollback. Default on.
        #[arg(long, default_value_t = true, action = clap::ArgAction::Set)]
        keep_previous: bool,
    },
    /// Re-fork every tenant from the previous generation Point and rebase private docs.
    Rollback {
        /// Seconds to wait for in-flight queries on an old fork after the route switches.
        #[arg(long, default_value_t = 3)]
        drain_secs: u64,
    },
    /// Guest and host diagnostics.
    Diag {
        #[command(subcommand)]
        command: DiagCommand,
    },
}

#[derive(Subcommand, Debug, Clone)]
pub enum IndexCommand {
    Build {
        #[arg(long, default_value_t = DEFAULT_DATASET_GIB)]
        dataset_gib: f64,
        #[arg(long, default_value_t = DEFAULT_MEMORY_GIB)]
        memory_gib: u64,
        #[arg(long, default_value_t = DEFAULT_CPUS)]
        cpus: u32,
        #[arg(long, default_value = DEFAULT_IMAGE)]
        image: String,
    },
}

#[derive(Subcommand, Debug, Clone)]
pub enum TenantCommand {
    Add {
        name: String,
    },
    Rm {
        name: String,
    },
    Ls,
    /// Ingest private JSONL documents into one tenant.
    Ingest {
        name: String,
        file: PathBuf,
    },
    /// Create `dst` from the current Point plus a verified copy of `src` private docs.
    Fork {
        src: String,
        dst: String,
    },
}

#[derive(Subcommand, Debug, Clone)]
pub enum DiagCommand {
    /// Record guest meminfo, serve RSS/Pss/Private_Dirty, slab, and page tables.
    Mem {
        tenant: String,
        /// Optional step label stored with the snapshot.
        #[arg(long, default_value = "snapshot")]
        step: String,
    },
}
