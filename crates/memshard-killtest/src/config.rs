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
pub const DEFAULT_DATASET_GIB: f64 = 2.5;
pub const MIN_DATASET_GIB: f64 = 0.05;
pub const MAX_DATASET_GIB: f64 = 4.0;
pub const DEFAULT_MEMORY_GIB: u64 = 4;
pub const DEFAULT_CPUS: u32 = 2;
pub const DEFAULT_DEADLINE_SECS: u64 = 3 * 60 * 60;
pub const DEFAULT_LOAD_SECS: u64 = 60;
pub const MAX_LOAD_SECS: u64 = 600;
pub const DEFAULT_IMAGE: &str = "docker.io/library/debian:bookworm-slim";
pub const GUEST_BIN_IN_GUEST: &str = "/usr/local/bin/memshard-guest";
pub const GUEST_DATA_DIR: &str = "/var/lib/memshard";
pub const QUERY_PORT: u16 = 18080;
/// Extra machines created during isolation: one canary and two same-network peers.
pub const ISOLATION_EXTRA_GIB: u64 = 3;
/// Host reserve required on top of the current phase's allocated peak.
pub const CAPACITY_HOST_RESERVE_GIB: u64 = 2;
/// Datasets of at least this size must show a multi-GiB loaded index RSS.
pub const LARGE_DATASET_BYTES: u64 = 2 * 1024 * 1024 * 1024;
pub const MIN_LOADED_RSS_BYTES: u64 = 1024 * 1024 * 1024;
/// virtax image disks start at the image size (often about 1 GiB). A 2–3 GiB
/// dataset plus Tantivy segments needs a grown boot disk.
pub const MIN_BOOT_DISK_GIB: u64 = 8;
/// Expected loaded index RSS as a fraction of dataset bytes.
pub const EXPECTED_INDEX_RSS_NUM: u64 = 85;
pub const EXPECTED_INDEX_RSS_DEN: u64 = 100;
/// OS plus serve-process headroom required on top of expected index RSS.
pub const INDEX_MEMORY_HEADROOM_GIB: u64 = 1;
/// Concurrent-load RAM gate needs at least this many valid worker samples.
pub const MIN_VALID_MEMORY_SAMPLES: usize = 10;
/// Workload error rate above this marks RAM and dirty gates INVALID.
pub const MAX_WORKLOAD_ERROR_RATE: f64 = 0.01;
/// After loader and cold machines are removed, worker `memory_in_use` can stay
/// high until the cluster accounts for the freed guests. Poll this often.
pub const CAPACITY_SETTLE_INTERVAL_SECS: u64 = 2;
/// Upper bound on that settle poll. Workers report memory about every 10 s.
pub const CAPACITY_SETTLE_TIMEOUT_SECS: u64 = 120;
/// `memory_in_use` must stay unchanged for at least this long. 25 s spans at
/// least two ~10 s worker report intervals, so four identical 2 s polls cannot
/// pass on one stale heartbeat.
pub const DEFAULT_SETTLE_WINDOW_SECS: u64 = 25;
pub const MIN_SETTLE_WINDOW_SECS: u64 = 25;
pub const MAX_SETTLE_WINDOW_SECS: u64 = 120;

/// True when `memory_in_use` has been unchanged for the required window.
pub fn memory_unchanged_long_enough(unchanged_for_secs: u64, window_secs: u64) -> bool {
    unchanged_for_secs >= window_secs
}

/// Pick the more conservative (higher) RAM ratio and name which definition won.
pub fn conservative_ram_ratio(settled_ratio: f64, prerun_ratio: f64) -> (f64, &'static str) {
    if settled_ratio >= prerun_ratio {
        (settled_ratio, "settled post-removal baseline")
    } else {
        (prerun_ratio, "pre-run baseline")
    }
}

/// Expected serve RSS for a dataset, using the audited 0.85x ratio.
pub fn expected_index_rss_bytes(dataset_bytes: u64) -> u64 {
    dataset_bytes.saturating_mul(EXPECTED_INDEX_RSS_NUM) / EXPECTED_INDEX_RSS_DEN
}

/// Bytes a machine must have for the loaded index plus OS headroom.
pub fn required_guest_memory_bytes(dataset_bytes: u64) -> u64 {
    expected_index_rss_bytes(dataset_bytes)
        .saturating_add(INDEX_MEMORY_HEADROOM_GIB.saturating_mul(1024 * 1024 * 1024))
}

/// Boot disk size for the loader and the cold-load machine.
pub fn boot_disk_bytes(dataset_bytes: u64) -> u64 {
    let gib = 1024 * 1024 * 1024;
    let raw = dataset_bytes
        .saturating_mul(3)
        .saturating_add(4 * gib)
        .max(MIN_BOOT_DISK_GIB.saturating_mul(gib));
    raw.div_ceil(gib).saturating_mul(gib)
}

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
    /// Concurrent query load duration in seconds. Default 60.
    #[arg(long, default_value_t = DEFAULT_LOAD_SECS)]
    pub load_secs: u64,
    /// Seconds worker memory_in_use must stay unchanged after loader/cold removal.
    #[arg(long, default_value_t = DEFAULT_SETTLE_WINDOW_SECS)]
    pub settle_window_secs: u64,
    /// Upper bound on the post-removal memory settle poll, in seconds.
    #[arg(long, default_value_t = CAPACITY_SETTLE_TIMEOUT_SECS)]
    pub settle_timeout_secs: u64,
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
    pub load_secs: u64,
    pub settle_window_secs: u64,
    pub settle_timeout_secs: u64,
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
        let dataset_bytes = (flags.dataset_gib * 1024.0 * 1024.0 * 1024.0) as u64;
        let needed = required_guest_memory_bytes(dataset_bytes);
        let have = flags.memory_gib.saturating_mul(1024 * 1024 * 1024);
        if needed > have {
            bail!(
                "dataset/index will not fit in VM memory: expected index RSS {} bytes (~0.85x dataset) plus {} GiB headroom is {} bytes, but --memory-gib {} is {} bytes",
                expected_index_rss_bytes(dataset_bytes),
                INDEX_MEMORY_HEADROOM_GIB,
                needed,
                flags.memory_gib,
                have
            );
        }
        if flags.cpus == 0 || flags.cpus > 16 {
            bail!("--cpus must be between 1 and 16, got {}", flags.cpus);
        }
        if flags.deadline_secs == 0 || flags.deadline_secs > DEFAULT_DEADLINE_SECS {
            bail!("--deadline-secs must be between 1 and {DEFAULT_DEADLINE_SECS} (3 hours)");
        }
        if flags.load_secs == 0 || flags.load_secs > MAX_LOAD_SECS {
            bail!("--load-secs must be between 1 and {MAX_LOAD_SECS}");
        }
        if flags.settle_window_secs < MIN_SETTLE_WINDOW_SECS
            || flags.settle_window_secs > MAX_SETTLE_WINDOW_SECS
        {
            bail!(
                "--settle-window-secs must be between {MIN_SETTLE_WINDOW_SECS} and {MAX_SETTLE_WINDOW_SECS}, got {}",
                flags.settle_window_secs
            );
        }
        if flags.settle_timeout_secs < flags.settle_window_secs
            || flags.settle_timeout_secs > CAPACITY_SETTLE_TIMEOUT_SECS
        {
            bail!(
                "--settle-timeout-secs must be between --settle-window-secs and {CAPACITY_SETTLE_TIMEOUT_SECS}, got {}",
                flags.settle_timeout_secs
            );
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
            dataset_bytes,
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
            load_secs: flags.load_secs,
            settle_window_secs: flags.settle_window_secs,
            settle_timeout_secs: flags.settle_timeout_secs,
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

/// One sequential phase and the memory it allocates.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PhasePeak {
    pub name: &'static str,
    pub allocated_bytes: u64,
}

/// Sequential phases. Cold load finishes and is deleted before forks start,
/// so the peak is the largest single phase, not the sum of every machine.
pub fn phase_peaks(config: &RunConfig) -> Vec<PhasePeak> {
    let gib = 1024 * 1024 * 1024;
    let machine = config.memory_gib.saturating_mul(gib);
    let forks = machine.saturating_mul(u64::from(config.forks));
    vec![
        PhasePeak {
            name: "loader",
            allocated_bytes: machine,
        },
        PhasePeak {
            name: "loader+cold",
            allocated_bytes: machine.saturating_mul(2),
        },
        PhasePeak {
            name: "forks",
            allocated_bytes: forks,
        },
        PhasePeak {
            name: "forks+isolation",
            allocated_bytes: forks.saturating_add(ISOLATION_EXTRA_GIB.saturating_mul(gib)),
        },
    ]
}

/// Largest sequential-phase allocation, plus a host reserve.
pub fn expected_peak_bytes(config: &RunConfig) -> u64 {
    phase_allocated_bytes(config, "forks+isolation").saturating_add(host_reserve_bytes())
}

pub fn host_reserve_bytes() -> u64 {
    CAPACITY_HOST_RESERVE_GIB.saturating_mul(1024 * 1024 * 1024)
}

pub fn phase_allocated_bytes(config: &RunConfig, phase: &str) -> u64 {
    phase_peaks(config)
        .into_iter()
        .find(|p| p.name == phase)
        .map(|p| p.allocated_bytes)
        .unwrap_or_else(|| {
            phase_peaks(config)
                .into_iter()
                .map(|p| p.allocated_bytes)
                .max()
                .unwrap_or(0)
        })
}

/// Free memory required before a phase starts.
/// Later phases ask only for the machines that phase still has to allocate,
/// because earlier machines from that phase are already counted in free memory.
pub fn phase_free_needed(config: &RunConfig, phase: &str) -> u64 {
    let gib = 1024 * 1024 * 1024;
    match phase {
        "start" => expected_peak_bytes(config),
        "loader" => phase_allocated_bytes(config, "loader").saturating_add(host_reserve_bytes()),
        "cold" => phase_allocated_bytes(config, "loader").saturating_add(host_reserve_bytes()),
        "forks" => phase_allocated_bytes(config, "forks").saturating_add(host_reserve_bytes()),
        "isolation" => ISOLATION_EXTRA_GIB
            .saturating_mul(gib)
            .saturating_add(host_reserve_bytes()),
        _ => expected_peak_bytes(config),
    }
}

pub fn render_phase_peaks(config: &RunConfig) -> String {
    let mut out = String::from("sequential phase peaks (allocated guest memory):\n");
    for phase in phase_peaks(config) {
        out.push_str(&format!(
            "  {:<18} {} bytes\n",
            phase.name, phase.allocated_bytes
        ));
    }
    out.push_str(&format!(
        "  expected peak with {} GiB host reserve: {} bytes\n",
        CAPACITY_HOST_RESERVE_GIB,
        expected_peak_bytes(config)
    ));
    out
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
            dataset_gib: DEFAULT_DATASET_GIB,
            memory_gib: DEFAULT_MEMORY_GIB,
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
            load_secs: DEFAULT_LOAD_SECS,
            settle_window_secs: DEFAULT_SETTLE_WINDOW_SECS,
            settle_timeout_secs: CAPACITY_SETTLE_TIMEOUT_SECS,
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
        assert_eq!(cfg.memory_gib, 4);
        assert_eq!(cfg.load_secs, 60);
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
    fn default_peak_is_the_largest_sequential_phase_plus_reserve() {
        let cfg = RunConfig::from_flags(flags(), false).unwrap();
        let gib = 1024 * 1024 * 1024;
        // 6 forks * 4 GiB + 3 GiB isolation extras = 27 GiB, plus 2 GiB host reserve.
        assert_eq!(expected_peak_bytes(&cfg), (6 * 4 + 3 + 2) * gib);
        let phases = phase_peaks(&cfg);
        assert_eq!(phases[1].allocated_bytes, 8 * gib);
        assert_eq!(phases[3].allocated_bytes, 27 * gib);
        assert_eq!(phase_free_needed(&cfg, "isolation"), (3 + 2) * gib);
        assert_eq!(phase_free_needed(&cfg, "start"), expected_peak_bytes(&cfg));
        assert_eq!(boot_disk_bytes(cfg.dataset_bytes), 12 * gib);
        assert!(required_guest_memory_bytes(cfg.dataset_bytes) <= 4 * gib);
    }

    #[test]
    fn rejects_dataset_that_cannot_fit_in_vm_memory() {
        let mut f = flags();
        f.dataset_gib = 4.0;
        f.memory_gib = 4;
        let err = RunConfig::from_flags(f, false).unwrap_err().to_string();
        assert!(err.contains("will not fit in VM memory"));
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
            memory_reclaimable: None,
            disk_used: None,
            pool_free: None,
            health: None,
        }];
        assert_eq!(worker_free_bytes(&nodes).unwrap(), 8);
    }

    #[test]
    fn four_identical_readings_over_six_seconds_are_not_settled() {
        assert!(!memory_unchanged_long_enough(6, DEFAULT_SETTLE_WINDOW_SECS));
        assert!(memory_unchanged_long_enough(25, DEFAULT_SETTLE_WINDOW_SECS));
    }

    #[test]
    fn rejects_settle_window_shorter_than_two_heartbeats() {
        let mut f = flags();
        f.settle_window_secs = 6;
        let err = RunConfig::from_flags(f, false).unwrap_err().to_string();
        assert!(err.contains("--settle-window-secs"));
    }

    #[test]
    fn conservative_ratio_picks_the_higher_definition() {
        let (ratio, which) = conservative_ram_ratio(1.2, 1.8);
        assert_eq!(ratio, 1.8);
        assert_eq!(which, "pre-run baseline");
        let (ratio, which) = conservative_ram_ratio(2.1, 1.8);
        assert_eq!(ratio, 2.1);
        assert_eq!(which, "settled post-removal baseline");
    }

    #[test]
    fn stale_high_baseline_would_shrink_the_ram_delta() {
        let stale_high = 10_u64;
        let settled = 4_u64;
        let peak = 12_u64;
        let stale_delta = peak.saturating_sub(stale_high);
        let settled_delta = peak.saturating_sub(settled);
        assert!(settled_delta > stale_delta);
    }
}
