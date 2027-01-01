//! Human-readable plan used by `--dry-run`. Printing a plan creates nothing.

use crate::config::{self, RunConfig};

pub fn render(config: &RunConfig) -> String {
    let eight = if config.try_eight || config.forks >= 8 {
        "yes, if the cluster has room after the 6-fork measurement"
    } else {
        "no (pass --try-eight to attempt 8 after the default 6)"
    };
    format!(
        "\
MemShard kill-test plan
  run id:              {run_id}
  dry-run:             {dry}
  forks:               {forks} (max 8)
  try 8 forks:         {eight}
  dataset:             {dataset} bytes, generated inside the guest
  machine size:        {cpus} cpus, {memory} GiB
  image:               {image}
  guest binary:        {guest}
  deadline:            {deadline} s (hard stop at 3 hours)
  results:             {results}/
  RAM ratio limit:     {ram:.2}x one loaded VM (peak during concurrent load)
  dirty fraction:      {dirty:.0}% of loaded RSS (Private_Dirty delta after queries)
  speedup minimum:     {speed:.1}x vs cold load
  startup limit:       {startup} ms
  concurrent load:     {load} s from every tenant at once
  expected peak:       {peak} bytes
  expected index RSS:  {index_rss} bytes (~0.85x dataset) + {headroom} GiB headroom

{phases}
Steps
  1. Connect only to the configured virtax API (skipped on dry-run).
  2. Check free worker memory against the largest sequential phase plus host reserve.
  3. Create labelled networks, grow the loader boot disk so the dataset and index fit, start the loader. Command is /bin/sleep with args infinity so the image CMD cannot be reused.
  4. Copy the guest binary in, generate the dataset, build a Tantivy RAM index, load it into process RAM, serve queries.
  5. Measure cold load on a fresh machine with a similarly grown boot disk, then delete that machine before forks.
  6. Capture a point of the loaded loader, wait until ready, delete the loader.
  7. Poll worker memory until memory_in_use stays unchanged for {settle_window} s (cap {settle_timeout} s), then refuse if free memory is below the forks phase. If the cap expires before that window, the RAM gate is INVALID. Start {forks} forks, each on its own network, Egress::Nothing. Wait until the serve port is up with /health (no index query), then capture smaps_rollup before the first query.
  8. Fire the query workload from every tenant at once for {load} s; sample worker memory_in_use; report both RAM ratios (settled post-removal baseline and pre-run baseline) and gate on the higher one.
  9. Capture smaps_rollup again; gate dirty pages on the post-query minus post-start delta.
 10. Probe isolation: same-network peers, per-tenant peers, other machines, cluster nodes,
     host services, metadata, internet. Apply per-network isolation (virtax's setting).
 11. Write stdout table plus results JSON/Markdown.
 12. Clean up every resource carrying this run id.

This plan creates nothing.
",
        run_id = config.run_id,
        dry = config.dry_run,
        forks = config.forks,
        eight = eight,
        dataset = config.dataset_bytes,
        cpus = config.cpus,
        memory = config.memory_gib,
        image = config.image,
        guest = config.guest_bin.display(),
        deadline = config.deadline_secs,
        results = config.results_dir.display(),
        ram = config.ram_ratio_limit,
        dirty = config.dirty_fraction_limit * 100.0,
        speed = config.speedup_min,
        startup = config.startup_limit_ms,
        load = config.load_secs,
        settle_window = config.settle_window_secs,
        settle_timeout = config.settle_timeout_secs,
        peak = config::expected_peak_bytes(config),
        index_rss = config::expected_index_rss_bytes(config.dataset_bytes),
        headroom = config::INDEX_MEMORY_HEADROOM_GIB,
        phases = config::render_phase_peaks(config),
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::{RunConfig, RunFlags, DEFAULT_DEADLINE_SECS, DEFAULT_IMAGE};
    use std::path::PathBuf;

    #[test]
    fn plan_mentions_creates_nothing() {
        let cfg = RunConfig::from_flags(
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
        .unwrap();
        let plan = render(&cfg);
        assert!(plan.contains("creates nothing"));
        assert!(plan.contains("testrun1"));
        assert!(plan.contains("Egress::Nothing"));
        assert!(plan.contains("expected peak"));
    }
}
