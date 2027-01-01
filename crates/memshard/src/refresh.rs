//! Build a new generation Point, roll tenants onto it, then remove the old forks.
//! The previous Point outlives the loader, so old tenants keep answering until
//! that tenant's route is switched.

use std::sync::Arc;

use anyhow::{Context, Result};
use memshard_killtest::cluster::{ClusterApi, CreateMachine};
use memshard_killtest::config::{self, boot_disk_bytes};
use memshard_killtest::live::LiveCluster;

use crate::cli::Cli;
use crate::guest;
use crate::measure;
use crate::ops::{remove_tenant, start_tenant};
use crate::state::GenerationState;

pub async fn refresh_generation(cli: &Cli, dataset_gib: f64) -> Result<()> {
    let old = GenerationState::load(&cli.state_dir)?;
    let cluster = Arc::new(LiveCluster::connect().await?);
    let guest_bytes = crate::ops::read_guest(cli)?;
    let dataset_bytes = (dataset_gib * 1024.0 * 1024.0 * 1024.0) as u64;
    let next_gen = old.generation.saturating_add(1);
    let run_id = old.run_id.clone();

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
    guest::wait_health(cluster.as_ref(), &loader.id, &run_id).await?;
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
        let fresh = format!("{name}-g{next_gen}");
        let record = start_tenant(cluster.as_ref(), &live, &fresh).await?;
        live.tenants.insert(name.clone(), record);
        live.save(&cli.state_dir)?;
        println!("routing for {name} switched to generation {next_gen}");
        remove_tenant(cluster.as_ref(), &run_id, &old_tenant).await?;
        println!("old fork for {name} removed");
    }

    live.save(&cli.state_dir)?;
    println!(
        "refresh complete: generation {next_gen}; previous point {} kept until memshard down",
        old.point_id
    );
    Ok(())
}

#[cfg(test)]
mod tests {
    #[test]
    fn refresh_switches_one_tenant_before_removing_its_old_fork() {
        let src = include_str!("refresh.rs");
        let switch = src.find("routing for {name} switched").unwrap();
        let remove = src.find("old fork for {name} removed").unwrap();
        assert!(switch < remove);
        assert!(src.contains("old tenants still serving"));
        assert!(src.contains("previous point"));
    }
}
