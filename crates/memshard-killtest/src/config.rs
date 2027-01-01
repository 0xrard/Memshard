//! CLI parsing and bounded run configuration.

use std::path::PathBuf;

use anyhow::{bail, Result};
use clap::{Parser, Subcommand};

pub const LABEL_RUN: &str = "memshard.run";
pub const LABEL_ROLE: &str = "memshard.role";
pub const NAME_PREFIX: &str = "ms-";
pub const DEFAULT_FORKS: u8 = 6;
pub const MAX_FORKS: u8 = 8;
pub const MIN_FORKS: u8 = 2;
pub const DEFAULT_DATASET_GIB: f64 = 2.0;
pub const MIN_DATASET_GIB: f64 = 0.05;
pub const MAX_DATASET_GIB: f64 = 4.0;
pub const DEFAULT_MEMORY_GIB: u64 = 6;
pub const DEFAULT_CPUS: u32 = 2;
pub const DEFAULT_DEADLINE_SECS: u64 = 3 * 60 * 60;
pub const DEFAULT_IMAGE: &str = "docker.io/library/debian:bookworm-slim";
pub const GUEST_BIN_IN_GUEST: &str = "/usr/local/bin/memshard-guest";
pub const GUEST_DATA_DIR: &str = "/var/lib/memshard";
pub const QUERY_PORT: u16 = 18080;
/// Extra machines created during isolation: one canary and two same-network peers.
pub const ISOLATION_EXTRA_GIB: u64 = 3;
/// Capacity margin over the allocated peak, as a percent.
pub const CAPACITY_MARGIN_PERCENT: u64 = 20;

#[derive(Parser, Debug, Clone)]
#[command(
    name = "memshard-killtest",
    about = "Kill-test harness for the MemShard virtax idea"
)]
pub struct Cli {
    #[command(subcommand)]
    pub command: Command,
}

#[derive(Subcommand, Debug, Clone)]
pub enum Command {
    /// Print the plan and create nothing. Never constructs a mutating client.
    DryRun(RunFlags),
    /// Run the kill-test against the configured virtax cluster.
    Run(RunFlags),
    /// List, then delete, every resource carrying `--run-id`.
    Cleanup {
        #[arg(long)]
        run_id: String,
        /// Print what would be deleted and exit without deleting.
        #[arg(long)]
        list_only: bool,
    },
    /// Generate a synthetic dataset on this machine. No cluster calls.
    GenerateDataset {
        #[arg(long, default_value_t = DEFAULT_DATASET_GIB)]
        dataset_gib: f64,
        #[arg(long, default_value = "dataset.jsonl")]
        out: PathBuf,
        #[arg(long)]
        guest_bin: Option<PathBuf>,
    },
}

#[derive(Parser, Debug, Clone)]
pub struct RunFlags {
    /// Print the plan and create nothing.
    #[arg(long)]
    pub dry_run: bool,
    /// Number of tenant forks. Default 6, maximum 8.
    #[arg(long, default_value_t = DEFAULT_FORKS)]
    pub forks: u8,
    /// Also start 8 forks when the cluster has room. Memory is always measured at `--forks`.
    #[arg(long)]
    pub try_eight: bool,
    /// Synthetic dataset size in GiB (guest-generated).
    #[arg(long, default_value_t = DEFAULT_DATASET_GIB)]
    pub dataset_gib: f64,
    /// Memory of each machine in GiB.
    #[arg(long, default_value_t = DEFAULT_MEMORY_GIB)]
    pub memory_gib: u64,
    /// Processors of each machine.
    #[arg(long, default_value_t = DEFAULT_CPUS)]
    pub cpus: u32,
    /// OCI image for guest machines. The cluster pulls it; the harness does not.
    #[arg(long, default_value = DEFAULT_IMAGE)]
    pub image: String,
    /// Path to the compiled `memshard-guest` binary.
    #[arg(long)]
    pub guest_bin: Option<PathBuf>,
    /// Hard stop for the whole run, in seconds. Default 3 hours.
    #[arg(long, default_value_t = DEFAULT_DEADLINE_SECS)]
    pub deadline_secs: u64,
    /// Directory for results JSON and Markdown.
    #[arg(long, default_value = "results")]
    pub results_dir: PathBuf,
    /// Optional run id. Generated when omitted.
    #[arg(long)]
    pub run_id: Option<String>,
    /// Host-RAM PASS ratio versus one loaded VM.
    #[arg(long, default_value_t = 2.0)]
    pub ram_ratio_limit: f64,
    /// Per-fork Private_Dirty PASS limit as a fraction of loaded guest RSS.
    #[arg(long, default_value_t = 0.15)]
    pub dirty_fraction_limit: f64,
    /// Fork first-query must be at least this many times faster than cold load.
    #[arg(long, default_value_t = 5.0)]
    pub speedup_min: f64,
    /// Fork startup PASS limit in milliseconds.
    #[arg(long, default_value_t = 1000)]
    pub startup_limit_ms: u64,
}

#[derive(Debug, Clone)]
pub struct RunConfig {
    pub dry_run: bool,
    pub forks: u8,
    pub try_eight: bool,
    pub dataset_bytes: u64,
    pub memory_gib: u64,
    pub cpus: u32,
    pub image: String,
    pub guest_bin: PathBuf,
    pub deadline_secs: u64,
    pub results_dir: PathBuf,
    pub run_id: String,
    pub ram_ratio_limit: f64,
    pub dirty_fraction_limit: f64,
    pub speedup_min: f64,
    pub startup_limit_ms: u64,
}

impl RunConfig {
    pub fn from_flags(flags: RunFlags, dry_run: bool) -> Result<Self> {
        if flags.forks < MIN_FORKS || flags.forks > MAX_FORKS {
            bail!(
                "--forks must be between {MIN_FORKS} and {MAX_FORKS}, got {}",
                flags.forks
            );
        }
        if !(MIN_DATASET_GIB..=MAX_DATASET_GIB).contains(&flags.dataset_gib) {
            bail!(
                "--dataset-gib must be between {MIN_DATASET_GIB} and {MAX_DATASET_GIB}, got {}",
                flags.dataset_gib
            );
        }
        if flags.memory_gib < 2 || flags.memory_gib > 32 {
            bail!(
                "--memory-gib must be between 2 and 32, got {}",
                flags.memory_gib
            );
        }
        if flags.cpus == 0 || flags.cpus > 16 {
            bail!("--cpus must be between 1 and 16, got {}", flags.cpus);
        }
        if flags.deadline_secs == 0 || flags.deadline_secs > DEFAULT_DEADLINE_SECS {
            bail!("--deadline-secs must be between 1 and {DEFAULT_DEADLINE_SECS} (3 hours)");
        }
        let guest_bin = resolve_guest_bin(flags.guest_bin)?;
        let run_id = match flags.run_id {
            Some(id) => validate_run_id(&id)?,
            None => new_run_id(),
        };
        Ok(Self {
            dry_run: dry_run || flags.dry_run,
            forks: flags.forks,
            try_eight: flags.try_eight,
            dataset_bytes: (flags.dataset_gib * 1024.0 * 1024.0 * 1024.0) as u64,
            memory_gib: flags.memory_gib,
            cpus: flags.cpus,
            image: flags.image,
            guest_bin,
            deadline_secs: flags.deadline_secs,
            results_dir: flags.results_dir,
            run_id,
            ram_ratio_limit: flags.ram_ratio_limit,
            dirty_fraction_limit: flags.dirty_fraction_limit,
            speedup_min: flags.speedup_min,
            startup_limit_ms: flags.startup_limit_ms,
        })
    }

    pub fn resource_name(&self, role: &str) -> String {
        format!("{NAME_PREFIX}{}-{role}", self.run_id)
    }
}

pub fn validate_run_id(id: &str) -> Result<String> {
    if id.len() < 6 || id.len() > 40 {
        bail!("run id must be 6 to 40 characters");
    }
    if !id
        .chars()
        .all(|c| c.is_ascii_alphanumeric() || c == '-' || c == '_')
    {
        bail!("run id may contain only ASCII letters, digits, '-' and '_'");
    }
    Ok(id.to_owned())
}

pub fn new_run_id() -> String {
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs();
    let rand = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .subsec_nanos();
    format!("{now:x}-{rand:08x}")
}

pub fn resolve_guest_bin(given: Option<PathBuf>) -> Result<PathBuf> {
    if let Some(path) = given {
        return Ok(path);
    }
    if let Ok(path) = std::env::var("MEMSHARD_GUEST_BIN") {
        if !path.is_empty() {
            return Ok(PathBuf::from(path));
        }
    }
    let candidates = [
        PathBuf::from("target/release/memshard-guest"),
        PathBuf::from("target/debug/memshard-guest"),
    ];
    for path in candidates {
        if path.exists() {
            return Ok(path);
        }
    }
    Ok(PathBuf::from("target/release/memshard-guest"))
}

pub fn name_prefix(run_id: &str) -> String {
    format!("{NAME_PREFIX}{run_id}-")
}

/// Allocated peak: loader + cold VM + N forks, plus isolation extras, plus margin.
pub fn expected_peak_bytes(config: &RunConfig) -> u64 {
    let gib = 1024 * 1024 * 1024;
    let machines = config.memory_gib * (2 + u64::from(config.forks)) + ISOLATION_EXTRA_GIB;
    let base = machines.saturating_mul(gib);
    base.saturating_add(base.saturating_mul(CAPACITY_MARGIN_PERCENT) / 100)
}

/// Sum of worker free memory (`memory_total - memory_in_use`, or `memory_given`).
pub fn worker_free_bytes(nodes: &[crate::cluster::NodeMemory]) -> Result<u64> {
    let mut free = 0_u64;
    let mut workers = 0_u32;
    for node in nodes.iter().filter(|n| n.kind == "worker") {
        let Some(total) = node.memory_total else {
            bail!(
                "worker {} did not report memory_total; refusing to start",
                node.name
            );
        };
        let used = match (node.memory_in_use, node.memory_given) {
            (Some(used), _) => used,
            (None, Some(given)) => given,
            (None, None) => bail!(
                "worker {} did not report memory_in_use or memory_given; refusing to start",
                node.name
            ),
        };
        free = free.saturating_add(total.saturating_sub(used));
        workers += 1;
    }
    if workers == 0 {
        bail!("cluster reported no workers; refusing to start");
    }
    Ok(free)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn flags() -> RunFlags {
        RunFlags {
            dry_run: false,
            forks: 6,
            try_eight: false,
            dataset_gib: 2.0,
            memory_gib: 6,
            cpus: 2,
            image: DEFAULT_IMAGE.into(),
            guest_bin: Some(PathBuf::from("/tmp/memshard-guest")),
            deadline_secs: DEFAULT_DEADLINE_SECS,
            results_dir: PathBuf::from("results"),
            run_id: Some("testrun1".into()),
            ram_ratio_limit: 2.0,
            dirty_fraction_limit: 0.15,
            speedup_min: 5.0,
            startup_limit_ms: 1000,
        }
    }

    #[test]
    fn rejects_too_many_forks() {
        let mut f = flags();
        f.forks = 9;
        assert!(RunConfig::from_flags(f, false).is_err());
    }

    #[test]
    fn rejects_dataset_over_4_gib() {
        let mut f = flags();
        f.dataset_gib = 4.5;
        assert!(RunConfig::from_flags(f, false).is_err());
    }

    #[test]
    fn accepts_defaults() {
        let cfg = RunConfig::from_flags(flags(), false).unwrap();
        assert_eq!(cfg.forks, 6);
        assert_eq!(cfg.run_id, "testrun1");
        assert!(cfg.resource_name("loader").starts_with("ms-testrun1-"));
    }

    #[test]
    fn rejects_deadline_over_three_hours() {
        let mut f = flags();
        f.deadline_secs = DEFAULT_DEADLINE_SECS + 1;
        assert!(RunConfig::from_flags(f, false).is_err());
    }

    #[test]
    fn default_peak_includes_loader_cold_forks_and_margin() {
        let cfg = RunConfig::from_flags(flags(), false).unwrap();
        let gib = 1024 * 1024 * 1024;
        // 6 GiB * (loader + cold + 6 forks) + 3 GiB isolation extras = 51 GiB, plus 20%.
        let base = (6 * 8 + 3) * gib;
        assert_eq!(expected_peak_bytes(&cfg), base + base / 5);
    }

    #[test]
    fn worker_free_bytes_sums_workers() {
        let nodes = vec![crate::cluster::NodeMemory {
            name: "w1".into(),
            address: "10.0.0.1".into(),
            kind: "worker".into(),
            memory_in_use: Some(2),
            memory_given: Some(2),
            memory_total: Some(10),
        }];
        assert_eq!(worker_free_bytes(&nodes).unwrap(), 8);
    }
}
