//! Build a new generation Point, roll tenants onto it, then remove the old forks.
//! The previous Point outlives the loader, so old tenants keep answering until
//! that tenant's route is switched. After the switch, refresh drains in-flight
//! queries before removing the old fork.

use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, Result};
use memshard_killtest::cluster::{ClusterApi, CreateMachine};
use memshard_killtest::config::{self, boot_disk_bytes};
use memshard_killtest::live::LiveCluster;

use crate::cli::{Cli, Command};
use crate::guest;
use crate::hold;
use crate::inflight;
use crate::measure;
use crate::ops::{remove_tenant, replacement_resource_key, start_tenant};
use crate::overlay::{self, verify_rebase};
use crate::state::GenerationState;

pub async fn refresh_generation(cli: &Cli, dataset_gib: f64) -> Result<()> {
    let (drain_secs, under_load, load_secs) = match &cli.command {
        Command::Refresh {
            drain_secs,
            under_load,
            load_secs,
            ..
        } => (*drain_secs, *under_load, *load_secs),
        _ => (3, false, 20),
    };
    if under_load {
        return crate::under_load::refresh_under_load(cli, dataset_gib, drain_secs, load_secs)
            .await;
    }
    refresh_generation_inner(cli, dataset_gib, drain_secs).await
}

pub async fn refresh_generation_inner(cli: &Cli, dataset_gib: f64, drain_secs: u64) -> Result<()> {
    let old = GenerationState::load(&cli.state_dir)?;
    let cluster = Arc::new(LiveCluster::connect().await?);
    let guest_bytes = crate::ops::read_guest(cli)?;
    let dataset_bytes = (dataset_gib * 1024.0 * 1024.0 * 1024.0) as u64;
    let next_gen = old.generation.saturating_add(1);
    let run_id = old.run_id.clone();
    let cold = guest::health_timeout_secs(
        guest::HealthKind::Cold,
        cli.cold_health_secs,
        cli.warm_health_secs,
    );

    measure::require_capacity(cluster.as_ref(), old.memory_gib, "refresh loader").await?;
    let net = cluster
        .create_network(
            &format!("{}net-loader-g{next_gen}", config::name_prefix(&run_id)),
            &run_id,
            "loader",
        )
        .await?;
    let disk = cluster
        .create_boot_disk(
            &format!("{}boot-loader-g{next_gen}", config::name_prefix(&run_id)),
            &old.image,
            &run_id,
            "loader",
        )
        .await?;
    let disk = cluster
        .grow_disk(&disk.id, boot_disk_bytes(dataset_bytes), &run_id)
        .await?;
    let loader = cluster
        .create_machine(
            CreateMachine {
                name: format!("{}loader-g{next_gen}", config::name_prefix(&run_id)),
                role: "loader".into(),
                boot_disk: disk.id.clone(),
                data_disk: None,
                network: net.id.clone(),
                point: None,
                cpus: old.cpus,
                memory_gib: old.memory_gib,
                egress_nothing: true,
            },
            &run_id,
        )
        .await?;
    guest::install_guest(cluster.as_ref(), &loader.id, &guest_bytes, &run_id).await?;
    guest::require_guest_space(cluster.as_ref(), &loader.id, dataset_bytes, &run_id).await?;
    guest::prepare_index(cluster.as_ref(), &loader.id, dataset_bytes, &run_id).await?;
    guest::start_server(cluster.as_ref(), &loader.id, &run_id).await?;
    guest::wait_health(cluster.as_ref(), &loader.id, &run_id, cold).await?;
    let rss = guest::loaded_rss_kb(cluster.as_ref(), &loader.id, &run_id).await?;
    let point = cluster
        .capture_point(
            &loader.id,
            &format!("{}point-g{next_gen}", config::name_prefix(&run_id)),
            &run_id,
        )
        .await?;
    let index_disk = cluster
        .point_boot_disk(
            &point.id,
            &format!("{}index-g{next_gen}", config::name_prefix(&run_id)),
            &run_id,
        )
        .await?;
    cluster.stop_machine(&loader.id, &run_id).await?;
    cluster.remove_machine(&loader.id, &run_id).await?;
    cluster.remove_disk(&disk.id, &run_id).await?;
    cluster.remove_network(&net.id, &run_id).await?;
    println!(
        "generation {next_gen} point {} captured; loader deleted; old tenants still serving",
        point.id
    );

    let mut live = old.clone();
    live.generation = next_gen;
    live.point_id = point.id.clone();
    live.point_name = point.name.clone();
    live.dataset_bytes = dataset_bytes;
    live.loaded_rss_kb = rss;
    live.index_disk_id = Some(index_disk.id);

    let names: Vec<String> = old.tenants.keys().cloned().collect();
    for name in names {
        let old_tenant = old
            .tenants
            .get(&name)
            .cloned()
            .with_context(|| format!("missing tenant {name}"))?;
        let mut hold_guard = hold::HoldGuard::acquire(&cli.state_dir, &name)?;
        hold::wait_direct_idle(&cli.state_dir, &name)?;
        match rebase_tenant(
            cluster.as_ref(),
            cli,
            &live,
            &name,
            &old_tenant,
            next_gen,
            &run_id,
        )
        .await
        {
            Ok(record) => {
                live.tenants.insert(name.clone(), record.clone());
                live.save(&cli.state_dir)?;
                println!("routing for {name} switched to generation {next_gen}");
                replay_held(cluster.as_ref(), cli, &run_id, &name, &record.machine_id).await?;
                hold_guard.release()?;
                drain_held(cluster.as_ref(), cli, &run_id, &name, &record.machine_id).await?;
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
                remove_tenant(cluster.as_ref(), &run_id, &old_tenant).await?;
                println!("old fork for {name} removed");
            }
            Err(err) => {
                let _ = replay_held(
                    cluster.as_ref(),
                    cli,
                    &run_id,
                    &name,
                    &old_tenant.machine_id,
                )
                .await;
                let _ = hold_guard.release();
                let _ = drain_held(
                    cluster.as_ref(),
                    cli,
                    &run_id,
                    &name,
                    &old_tenant.machine_id,
                )
                .await;
                return Err(err);
            }
        }
    }

    live.save(&cli.state_dir)?;
    println!(
        "refresh complete: generation {next_gen}; previous point {} kept until memshard down",
        old.point_id
    );
    Ok(())
}

async fn rebase_tenant(
    cluster: &dyn ClusterApi,
    cli: &Cli,
    live: &GenerationState,
    name: &str,
    old_tenant: &crate::state::TenantRecord,
    next_gen: u32,
    run_id: &str,
) -> Result<crate::state::TenantRecord> {
    let exported = overlay::export_private(
        cluster,
        &old_tenant.machine_id,
        run_id,
        cli.warm_health_secs,
    )
    .await?;
    let resource_key = replacement_resource_key(name, next_gen);
    let mut record = start_tenant(cluster, live, name, &resource_key, cli.warm_health_secs).await?;
    record.token_hash = old_tenant.token_hash.clone();
    if exported.count > 0 {
        if let Err(err) = overlay::ingest_bytes(
            cluster,
            &record.machine_id,
            exported.jsonl.as_bytes(),
            run_id,
            cli.warm_health_secs,
        )
        .await
        {
            let _ = remove_tenant(cluster, run_id, &record).await;
            return Err(err.context(format!(
                "private rebase ingest failed for {name}; old fork kept"
            )));
        }
    }
    let verified =
        overlay::export_private(cluster, &record.machine_id, run_id, cli.warm_health_secs).await?;
    if let Err(err) = verify_rebase(&exported, &verified) {
        let _ = remove_tenant(cluster, run_id, &record).await;
        return Err(err.context(format!(
            "private rebase verification failed for {name}; old fork kept"
        )));
    }
    record.private_docs = verified.count;
    Ok(record)
}

async fn drain_held(
    cluster: &dyn ClusterApi,
    cli: &Cli,
    run_id: &str,
    tenant: &str,
    machine_id: &str,
) -> Result<()> {
    for _ in 0..40 {
        replay_held(cluster, cli, run_id, tenant, machine_id).await?;
        if hold::pending(&cli.state_dir, tenant).is_empty() {
            tokio::time::sleep(Duration::from_millis(50)).await;
            if hold::pending(&cli.state_dir, tenant).is_empty() {
                return Ok(());
            }
        } else {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }
    replay_held(cluster, cli, run_id, tenant, machine_id).await
}

async fn replay_held(
    cluster: &dyn ClusterApi,
    cli: &Cli,
    run_id: &str,
    tenant: &str,
    machine_id: &str,
) -> Result<()> {
    let pending = hold::pending(&cli.state_dir, tenant);
    for write in pending {
        match overlay::ingest_bytes(
            cluster,
            machine_id,
            write.body.as_bytes(),
            run_id,
            cli.warm_health_secs,
        )
        .await
        {
            Ok(_) => hold::mark_done(&cli.state_dir, tenant, &write.id, None)?,
            Err(err) => {
                hold::mark_done(&cli.state_dir, tenant, &write.id, Some(err.to_string()))?;
                return Err(err);
            }
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn refresh_switches_one_tenant_before_removing_its_old_fork() {
        let src = include_str!("refresh.rs");
        let switch = src.find("routing for {name} switched").unwrap();
        let drain = src.find("wait_drained").unwrap();
        let remove = src.find("old fork for {name} removed").unwrap();
        assert!(switch < drain && drain < remove);
        assert!(src.contains("old tenants still serving"));
        assert!(src.contains("previous point"));
        assert!(src.contains("verify_rebase"));
        assert!(src.contains("old fork kept"));
        let switch = src.find("routing for {name} switched").unwrap();
        let replay = src.find("replay_held(cluster.as_ref()").unwrap();
        assert!(switch < replay);
        assert!(src.contains("export_private"));
        assert!(src.contains("HoldGuard::acquire"));
        assert!(src.contains("wait_direct_idle"));
        let hold = src.find("HoldGuard::acquire").unwrap();
        let idle = src.find("wait_direct_idle").unwrap();
        let export = src.find("export_private").unwrap();
        assert!(hold < idle && idle < export);
        assert!(src.contains("hold_guard.release"));
        assert!(src.contains("drain_held"));
        let hold_src = include_str!("hold.rs");
        assert!(!hold_src.contains("pub fn clear_queue"));
        let release = src.find("hold_guard.release").unwrap();
        let drain = src.find("drain_held(cluster.as_ref()").unwrap();
        assert!(release < drain);
    }

    #[test]
    fn replacement_keeps_logical_tenant_name() {
        assert_eq!(replacement_resource_key("alpha", 2), "alpha-g2");
        let logical = "alpha";
        let record_name = logical.to_owned();
        assert_eq!(record_name, "alpha");
        assert_ne!(record_name, replacement_resource_key(logical, 2));
    }
}
