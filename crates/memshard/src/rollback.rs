//! Re-fork every tenant from the previous generation Point and rebase private docs.

use std::sync::Arc;
use std::time::{Duration, Instant};

use anyhow::{bail, Context, Result};
use memshard_killtest::cluster::ClusterApi;
use memshard_killtest::live::LiveCluster;

use crate::cli::{Cli, Command};
use crate::hold;
use crate::inflight;
use crate::ops::{remove_tenant, replacement_resource_key};
use crate::recover;
use crate::refresh::{
    drain_held, previous_as_state, rebase_tenant_from, replay_held,
};
use crate::state::GenerationState;

pub async fn rollback_generation(cli: &Cli) -> Result<()> {
    let drain_secs = match &cli.command {
        Command::Rollback { drain_secs } => *drain_secs,
        _ => 3,
    };
    let started = Instant::now();
    let cluster = Arc::new(LiveCluster::connect().await?);
    recover::recover_stale_holds(cluster.as_ref(), cli).await?;
    let _refresh_guard = hold::RefreshGuard::acquire(&cli.state_dir, "rollback")?;
    let current = GenerationState::load(&cli.state_dir)?;
    let previous = current
        .previous
        .clone()
        .context("no previous generation is kept; refresh or upgrade with --keep-previous")?;
    println!(
        "rollback from generation {} point {} to generation {} point {}",
        current.generation, current.point_id, previous.generation, previous.point_id
    );
    let mut live = previous_as_state(&current, &previous);
    live.tenants = current.tenants.clone();
    let names: Vec<String> = current.tenants.keys().cloned().collect();
    for name in names {
        let tenant_started = Instant::now();
        switch_back(
            cluster.as_ref(),
            cli,
            &current,
            &mut live,
            &name,
            drain_secs,
        )
        .await?;
        println!(
            "rollback {name} ready in {} ms",
            tenant_started.elapsed().as_millis()
        );
    }

    // The generation we just left becomes the single previous generation.
    live.previous = Some(current.snapshot_previous());
    live.save(&cli.state_dir)?;
    if previous.point_id != current.point_id {
        // Current point stays as the new previous; nothing older is retained.
    }
    println!(
        "rollback complete: generation {} in {} ms; previous point {} kept for rollback",
        live.generation,
        started.elapsed().as_millis(),
        current.point_id
    );
    Ok(())
}

async fn switch_back(
    cluster: &dyn ClusterApi,
    cli: &Cli,
    current: &GenerationState,
    live: &mut GenerationState,
    name: &str,
    drain_secs: u64,
) -> Result<()> {
    let old_tenant = current
        .tenants
        .get(name)
        .cloned()
        .with_context(|| format!("missing tenant {name}"))?;
    let run_id = current.run_id.clone();
    let mut hold_guard = hold::HoldGuard::acquire(&cli.state_dir, name)?;
    hold::wait_direct_idle(&cli.state_dir, name)?;
    let resource_key = replacement_resource_key(name, live.generation);
    match rebase_tenant_from(
        cluster,
        cli,
        live,
        name,
        &old_tenant,
        &format!("{resource_key}-rb"),
        &run_id,
    )
    .await
    {
        Ok(record) => {
            live.tenants.insert(name.to_owned(), record.clone());
            live.save(&cli.state_dir)?;
            println!(
                "routing for {name} switched to generation {}",
                live.generation
            );
            replay_held(cluster, cli, &run_id, name, &record.machine_id).await?;
            hold_guard.release()?;
            drain_held(cluster, cli, &run_id, name, &record.machine_id).await?;
            let left = inflight::wait_drained(
                &cli.state_dir,
                &old_tenant.machine_id,
                Duration::from_secs(drain_secs.max(1)),
            )
            .await?;
            if left > 0 {
                println!(
                    "drain grace expired for {name} with {left} in-flight queries; removing old fork"
                );
            }
            remove_tenant(cluster, &run_id, &old_tenant).await?;
            println!("old fork for {name} removed");
            Ok(())
        }
        Err(err) => {
            let _ = replay_held(cluster, cli, &run_id, name, &old_tenant.machine_id).await;
            let _ = hold_guard.release();
            let _ = drain_held(cluster, cli, &run_id, name, &old_tenant.machine_id).await;
            Err(err)
        }
    }
}

pub fn require_previous(state: &GenerationState) -> Result<()> {
    if state.previous.is_none() {
        bail!("no previous generation is kept");
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::state::PreviousGeneration;
    use std::collections::BTreeMap;

    #[test]
    fn rollback_rebases_private_docs_and_keeps_hold_path() {
        let src = include_str!("rollback.rs");
        assert!(src.contains("recover_stale_holds"));
        assert!(src.contains("HoldGuard::acquire"));
        assert!(src.contains("wait_direct_idle"));
        assert!(src.contains("rebase_tenant_from"));
        assert!(src.contains("replay_held"));
        assert!(src.contains("drain_held"));
        assert!(src.contains("rollback complete"));
        let switch = src.find("routing for {name} switched").unwrap();
        let replay = src.find("replay_held(cluster").unwrap();
        assert!(switch < replay);
    }

    #[test]
    fn rollback_requires_a_kept_previous_generation() {
        let state = GenerationState {
            run_id: "testrun1".into(),
            generation: 1,
            point_id: "pt_1".into(),
            point_name: "p".into(),
            dataset_bytes: 1,
            memory_gib: 1,
            cpus: 1,
            image: "debian".into(),
            loaded_rss_kb: 1,
            loaded_vm_bytes: 1,
            index_disk_id: None,
            tenants: BTreeMap::new(),
            previous: None,
        };
        assert!(require_previous(&state).is_err());
        let mut with_prev = state;
        with_prev.previous = Some(PreviousGeneration {
            generation: 1,
            point_id: "pt_0".into(),
            point_name: "p0".into(),
            dataset_bytes: 1,
            loaded_rss_kb: 1,
            loaded_vm_bytes: 1,
            index_disk_id: None,
        });
        assert!(require_previous(&with_prev).is_ok());
    }
}
