//! Human-readable plan used by `--dry-run`. Printing a plan creates nothing.

use crate::config::RunConfig;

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
  RAM ratio limit:     {ram:.2}x one loaded VM
  dirty fraction:      {dirty:.0}% of loaded RSS
  speedup minimum:     {speed:.1}x vs cold load
  startup limit:       {startup} ms

Steps
  1. Connect only to the configured virtax API (skipped on dry-run).
  2. Create labelled networks, boot disk, loader machine.
  3. Copy the guest binary in, generate the dataset, build a Tantivy RAM index, serve queries.
  4. Measure cold load on a fresh machine: disk index open + first query.
  5. Capture a point of the loaded loader, wait until ready, delete the loader.
  6. Start {forks} forks, each on its own network, Egress::Nothing.
  7. Time fork startup and first query; run the read-only workload; read smaps_rollup.
  8. Read worker memory_in_use / memory_given and compute the RAM ratio.
  9. Probe isolation: same-network peers, per-tenant peers, other machines, cluster nodes,
     host services, metadata, internet. Apply per-network isolation (virtax's setting).
 10. Write stdout table plus results JSON/Markdown.
 11. Clean up every resource carrying this run id.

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
            },
            true,
        )
        .unwrap();
        let plan = render(&cfg);
        assert!(plan.contains("creates nothing"));
        assert!(plan.contains("testrun1"));
        assert!(plan.contains("Egress::Nothing"));
    }
}
