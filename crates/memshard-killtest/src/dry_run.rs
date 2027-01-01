//! Dry-run entry. This module never constructs [`crate::live::LiveCluster`]
//! and never calls a mutating [`crate::cluster::ClusterApi`] method.

use anyhow::Result;

use crate::cluster::{ClusterApi, DryRunCluster};
use crate::config::RunConfig;
use crate::connect;
use crate::plan;

/// Print the plan. Creates nothing and opens no virtax connection.
pub fn print_plan(config: &RunConfig) -> Result<()> {
    print!("{}", plan::render(config));
    print!("{}", crate::config::render_phase_peaks(config));
    println!(
        "expected peak memory: {} bytes",
        crate::config::expected_peak_bytes(config)
    );
    Ok(())
}

/// Production dry-run entry used by both `dry-run` and `run --dry-run`.
/// A recording probe is constructed so any accidental cluster call is visible.
pub fn execute(config: &RunConfig) -> Result<()> {
    execute_with_probe(config, &DryRunCluster::new())
}

/// Same path as [`execute`], with a caller-supplied probe for tests.
pub fn execute_with_probe(config: &RunConfig, probe: &dyn ClusterApi) -> Result<()> {
    if !config.dry_run {
        anyhow::bail!("dry-run execute requires a dry-run config");
    }
    let before = connect::client_open_attempts();
    print_plan(config)?;
    if connect::client_open_attempts() != before {
        anyhow::bail!("dry-run opened a virtax client");
    }
    if probe.mutations() != 0 {
        anyhow::bail!("dry-run mutated the cluster");
    }
    if !probe.calls().is_empty() {
        anyhow::bail!("dry-run made cluster calls");
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::cluster::{ClusterApi, DryRunCluster};
    use crate::config::{RunConfig, RunFlags, DEFAULT_DEADLINE_SECS, DEFAULT_IMAGE};
    use std::path::PathBuf;

    fn config() -> RunConfig {
        RunConfig::from_flags(
            RunFlags {
                dry_run: true,
                forks: 6,
                try_eight: false,
                dataset_gib: 2.5,
                memory_gib: 4,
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
                load_secs: 60,
                settle_window_secs: crate::config::DEFAULT_SETTLE_WINDOW_SECS,
                settle_timeout_secs: crate::config::CAPACITY_SETTLE_TIMEOUT_SECS,
            },
            true,
        )
        .unwrap()
    }

    #[test]
    fn dry_run_execute_makes_no_mutating_calls() {
        let before = crate::connect::client_open_attempts();
        let probe = DryRunCluster::new();
        execute_with_probe(&config(), &probe).unwrap();
        execute(&config()).unwrap();
        assert_eq!(probe.mutations(), 0);
        assert!(probe.calls().is_empty());
        assert_eq!(crate::connect::client_open_attempts(), before);
    }

    #[tokio::test]
    async fn dry_run_cluster_refuses_create() {
        let probe = DryRunCluster::new();
        let err = probe
            .create_network("ms-testrun1-net", "testrun1", "loader")
            .await
            .unwrap_err();
        assert!(err.to_string().contains("refused mutating call"));
        assert_eq!(probe.mutations(), 1);
    }
}
