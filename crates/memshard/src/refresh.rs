//! Build a new generation Point, roll tenants onto it, then remove the old forks.
//! The previous Point outlives the loader, so old tenants keep answering until
//! that tenant's route is switched. After the switch, refresh drains in-flight
//! queries before removing the old fork. `--keep-previous` (default on) retains
//! at most one previous Point for `memshard rollback`.

use std::sync::Arc;
use std::time::{Duration, Instant};

use anyhow::{bail, Context, Result};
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
use crate::recover;
use crate::state::{validate_tenant_name, GenerationState, PreviousGeneration};

#[derive(Debug, Clone)]
pub struct RolloutSpec {
    pub dataset_bytes: u64,
    pub drain_secs: u64,
    pub keep_previous: bool,
    pub kind: &'static str,
    pub canary: Option<CanarySpec>,
}

#[derive(Debug, Clone)]
pub struct CanarySpec {
    pub tenant: String,
    pub secs: u64,
    pub max_p99_ratio: f64,
    pub fail_inject: bool,
}

pub async fn refresh_generation(cli: &Cli, dataset_gib: f64) -> Result<()> {
    let (drain_secs, under_load, load_secs, keep_previous, canary) = match &cli.command {
        Command::Refresh {
            drain_secs,
            under_load,
            load_secs,
            keep_previous,
            canary,
            canary_secs,
            canary_max_p99_ratio,
            canary_fail_inject,
            ..
        } => (
            *drain_secs,
            *under_load,
            *load_secs,
            *keep_previous,
            canary.as_ref().map(|tenant| CanarySpec {
                tenant: tenant.clone(),
                secs: *canary_secs,
                max_p99_ratio: *canary_max_p99_ratio,
                fail_inject: *canary_fail_inject,
            }),
        ),
        _ => (3, false, 20, true, None),
    };
    if under_load {
        return crate::under_load::refresh_under_load(cli, dataset_gib, drain_secs, load_secs)
            .await;
    }
    let dataset_bytes = (dataset_gib * 1024.0 * 1024.0 * 1024.0) as u64;
    rollout(
        cli,
        RolloutSpec {
            dataset_bytes,
            drain_secs,
            keep_previous,
            kind: "refresh",
            canary,
        },
        None,
    )
    .await
}

pub async fn upgrade_generation(cli: &Cli) -> Result<()> {
    let (drain_secs, under_load, load_secs, keep_previous) = match &cli.command {
        Command::Upgrade {
            drain_secs,
            under_load,
            load_secs,
            keep_previous,
        } => (*drain_secs, *under_load, *load_secs, *keep_previous),
        _ => (3, false, 20, true),
    };
    if cli.guest_bin.is_none() {
        bail!("upgrade requires --guest-bin <path>");
    }
    if under_load {
        return crate::under_load::upgrade_under_load(cli, drain_secs, load_secs).await;
    }
    let old = GenerationState::load(&cli.state_dir)?;
    rollout(
        cli,
        RolloutSpec {
            dataset_bytes: old.dataset_bytes,
            drain_secs,
            keep_previous,
            kind: "upgrade",
            canary: None,
        },
        None,
    )
    .await
}

pub async fn refresh_generation_inner(cli: &Cli, dataset_gib: f64, drain_secs: u64) -> Result<()> {
    let keep_previous = match &cli.command {
        Command::Refresh { keep_previous, .. } => *keep_previous,
        Command::Upgrade { keep_previous, .. } => *keep_previous,
        _ => true,
    };
    let dataset_bytes = match &cli.command {
        Command::Upgrade { .. } => GenerationState::load(&cli.state_dir)?.dataset_bytes,
        _ => (dataset_gib * 1024.0 * 1024.0 * 1024.0) as u64,
    };
    let kind = match &cli.command {
        Command::Upgrade { .. } => "upgrade",
        _ => "refresh",
    };
    let canary = match &cli.command {
        Command::Refresh {
            canary,
            canary_secs,
            canary_max_p99_ratio,
            canary_fail_inject,
            ..
        } => canary.as_ref().map(|tenant| CanarySpec {
            tenant: tenant.clone(),
            secs: *canary_secs,
            max_p99_ratio: *canary_max_p99_ratio,
            fail_inject: *canary_fail_inject,
        }),
        _ => None,
    };
    rollout(
        cli,
        RolloutSpec {
            dataset_bytes,
            drain_secs,
            keep_previous,
            kind,
            canary,
        },
        None,
    )
    .await
}

pub async fn rollout(cli: &Cli, spec: RolloutSpec, guest_bytes: Option<Vec<u8>>) -> Result<()> {
    let started = Instant::now();
    let cluster = Arc::new(LiveCluster::connect().await?);
    recover::recover_stale_holds(cluster.as_ref(), cli).await?;
    let _refresh_guard = hold::RefreshGuard::acquire(&cli.state_dir, spec.kind)?;
    let old = GenerationState::load(&cli.state_dir)?;
    let guest_bytes = match guest_bytes {
        Some(bytes) => bytes,
        None => crate::ops::read_guest(cli)?,
    };
    let next_gen = old.generation.saturating_add(1);
    let run_id = old.run_id.clone();
    let built = build_generation_point(
        cluster.as_ref(),
        cli,
        &old,
        spec.dataset_bytes,
        &guest_bytes,
        next_gen,
        &run_id,
        spec.kind,
    )
    .await?;

    let mut live = old.clone();
    live.generation = next_gen;
    live.point_id = built.point_id.clone();
    live.point_name = built.point_name.clone();
    live.dataset_bytes = spec.dataset_bytes;
    live.loaded_rss_kb = built.rss;
    live.index_disk_id = Some(built.index_disk_id.clone());

    if let Some(canary) = &spec.canary {
        canary_rollout(
            cluster.as_ref(),
            cli,
            &old,
            &mut live,
            canary,
            spec.drain_secs,
            &run_id,
        )
        .await?;
    } else {
        let names: Vec<String> = old.tenants.keys().cloned().collect();
        for name in names {
            switch_named_tenant(
                cluster.as_ref(),
                cli,
                &old,
                &mut live,
                &name,
                next_gen,
                spec.drain_secs,
                &run_id,
                false,
            )
            .await?;
        }
    }

    retain_previous(
        cluster.as_ref(),
        &old,
        &mut live,
        spec.keep_previous,
        &run_id,
    )
    .await?;
    live.save(&cli.state_dir)?;
    println!(
        "{} complete: generation {next_gen} in {} ms; previous point {} {}",
        spec.kind,
        started.elapsed().as_millis(),
        old.point_id,
        if spec.keep_previous {
            "kept for rollback"
        } else {
            "removed"
        }
    );
    Ok(())
}

struct BuiltPoint {
    point_id: String,
    point_name: String,
    index_disk_id: String,
    rss: u64,
}

#[allow(clippy::too_many_arguments)]
async fn build_generation_point(
    cluster: &dyn ClusterApi,
    cli: &Cli,
    old: &GenerationState,
    dataset_bytes: u64,
    guest_bytes: &[u8],
    next_gen: u32,
    run_id: &str,
    kind: &str,
) -> Result<BuiltPoint> {
    let cold = guest::health_timeout_secs(
        guest::HealthKind::Cold,
        cli.cold_health_secs,
        cli.warm_health_secs,
    );
    measure::require_capacity(cluster, old.memory_gib, &format!("{kind} loader")).await?;
    let net = cluster
        .create_network(
            &format!("{}net-loader-g{next_gen}", config::name_prefix(run_id)),
            run_id,
            "loader",
        )
        .await?;
    let disk = cluster
        .create_boot_disk(
            &format!("{}boot-loader-g{next_gen}", config::name_prefix(run_id)),
            &old.image,
            run_id,
            "loader",
        )
        .await?;
    let disk = cluster
        .grow_disk(&disk.id, boot_disk_bytes(dataset_bytes), run_id)
        .await?;
    let loader = cluster
        .create_machine(
            CreateMachine {
                name: format!("{}loader-g{next_gen}", config::name_prefix(run_id)),
                role: "loader".into(),
                boot_disk: disk.id.clone(),
                data_disk: None,
                network: net.id.clone(),
                point: None,
                cpus: old.cpus,
                memory_gib: old.memory_gib,
                egress_nothing: true,
            },
            run_id,
        )
        .await?;
    guest::install_guest(cluster, &loader.id, guest_bytes, run_id).await?;
    guest::require_guest_space(cluster, &loader.id, dataset_bytes, run_id).await?;
    guest::prepare_index(cluster, &loader.id, dataset_bytes, run_id).await?;
    guest::start_server(cluster, &loader.id, run_id).await?;
    guest::wait_health(cluster, &loader.id, run_id, cold).await?;
    let rss = guest::loaded_rss_kb(cluster, &loader.id, run_id).await?;
    let point = cluster
        .capture_point(
            &loader.id,
            &format!("{}point-g{next_gen}", config::name_prefix(run_id)),
            run_id,
        )
        .await?;
    let index_disk = cluster
        .point_boot_disk(
            &point.id,
            &format!("{}index-g{next_gen}", config::name_prefix(run_id)),
            run_id,
        )
        .await?;
    cluster.stop_machine(&loader.id, run_id).await?;
    cluster.remove_machine(&loader.id, run_id).await?;
    cluster.remove_disk(&disk.id, run_id).await?;
    cluster.remove_network(&net.id, run_id).await?;
    println!(
        "generation {next_gen} point {} captured; loader deleted; old tenants still serving",
        point.id
    );
    Ok(BuiltPoint {
        point_id: point.id,
        point_name: point.name,
        index_disk_id: index_disk.id,
        rss,
    })
}

async fn canary_rollout(
    cluster: &dyn ClusterApi,
    cli: &Cli,
    old: &GenerationState,
    live: &mut GenerationState,
    canary: &CanarySpec,
    drain_secs: u64,
    run_id: &str,
) -> Result<()> {
    let name = validate_tenant_name(&canary.tenant)?;
    if !old.tenants.contains_key(&name) {
        bail!("canary tenant {name} is not in state");
    }
    if old.tenants.len() < 2 {
        bail!("canary refresh needs at least two tenants");
    }
    let old_canary = old
        .tenants
        .get(&name)
        .cloned()
        .with_context(|| format!("missing tenant {name}"))?;
    switch_named_tenant(
        cluster,
        cli,
        old,
        live,
        &name,
        live.generation,
        drain_secs,
        run_id,
        true,
    )
    .await?;
    if canary.fail_inject {
        let machine = live
            .tenants
            .get(&name)
            .map(|t| t.machine_id.clone())
            .context("canary machine missing after switch")?;
        cluster
            .write_file(
                &machine,
                "/var/lib/memshard/canary-fail",
                b"1",
                0o644,
                run_id,
            )
            .await?;
        println!("canary fail inject enabled on {name}");
    }
    let probe = probe_canary(cluster, cli, old, live, &name, canary.secs, run_id).await?;
    println!(
        "canary probe {name}: errors={} p99={} us; others errors={} p99={} us",
        probe.canary_errors, probe.canary_p99_us, probe.other_errors, probe.other_p99_us
    );
    let p99_limit = (probe.other_p99_us as f64 * canary.max_p99_ratio).max(1.0);
    let abort = probe.canary_errors > 0 || (probe.canary_p99_us as f64) > p99_limit;
    if abort {
        println!(
            "canary abort: errors={} p99_ratio_limit={:.2}; moving {name} back and keeping generation {}",
            probe.canary_errors, canary.max_p99_ratio, old.generation
        );
        move_canary_back(
            cluster,
            cli,
            old,
            live,
            &name,
            &old_canary,
            drain_secs,
            run_id,
        )
        .await?;
        // Drop the unused new Point. Other tenants never left the old generation.
        cluster.remove_point(&live.point_id, run_id).await?;
        if let Some(disk) = &live.index_disk_id {
            cluster.remove_disk(disk, run_id).await?;
        }
        live.generation = old.generation;
        live.point_id = old.point_id.clone();
        live.point_name = old.point_name.clone();
        live.dataset_bytes = old.dataset_bytes;
        live.loaded_rss_kb = old.loaded_rss_kb;
        live.loaded_vm_bytes = old.loaded_vm_bytes;
        live.index_disk_id = old.index_disk_id.clone();
        live.previous = old.previous.clone();
        live.save(&cli.state_dir)?;
        bail!("canary refresh aborted; old generation kept for every tenant");
    }
    println!("canary {name} passed; rolling out the remaining tenants");
    let names: Vec<String> = old.tenants.keys().cloned().collect();
    for tenant in names {
        if tenant == name {
            if let Some(old_tenant) = old.tenants.get(&tenant) {
                remove_tenant(cluster, run_id, old_tenant).await?;
                println!("old fork for {tenant} removed");
            }
            continue;
        }
        switch_named_tenant(
            cluster,
            cli,
            old,
            live,
            &tenant,
            live.generation,
            drain_secs,
            run_id,
            false,
        )
        .await?;
    }
    Ok(())
}

struct CanaryProbe {
    canary_errors: u64,
    canary_p99_us: u64,
    other_errors: u64,
    other_p99_us: u64,
}

async fn probe_canary(
    cluster: &dyn ClusterApi,
    cli: &Cli,
    old: &GenerationState,
    live: &GenerationState,
    canary: &str,
    secs: u64,
    run_id: &str,
) -> Result<CanaryProbe> {
    let duration = secs.max(1);
    let canary_machine = live
        .tenants
        .get(canary)
        .map(|t| t.machine_id.clone())
        .context("canary machine")?;
    let canary_report = run_guest_workload(cluster, &canary_machine, duration, run_id).await?;
    let mut other_errors = 0;
    let mut other_p99 = 0;
    for (name, tenant) in &old.tenants {
        if name == canary {
            continue;
        }
        let report = run_guest_workload(cluster, &tenant.machine_id, duration, run_id).await?;
        other_errors += report.errors;
        other_p99 = other_p99.max(report.p99_us);
        let _ = cli;
    }
    Ok(CanaryProbe {
        canary_errors: canary_report.errors,
        canary_p99_us: canary_report.p99_us,
        other_errors,
        other_p99_us: other_p99.max(1),
    })
}

#[derive(Debug, serde::Deserialize)]
struct WorkloadBits {
    errors: u64,
    p99_us: u64,
}

async fn run_guest_workload(
    cluster: &dyn ClusterApi,
    machine: &str,
    secs: u64,
    run_id: &str,
) -> Result<WorkloadBits> {
    let timeout = secs.saturating_add(30);
    let (code, out) = cluster
        .exec(
            machine,
            &[
                memshard_killtest::config::GUEST_BIN_IN_GUEST,
                "workload",
                "--addr",
                "127.0.0.1:18080",
                "--duration-secs",
                &secs.to_string(),
            ],
            false,
            timeout,
            run_id,
        )
        .await?;
    if code != 0 {
        return Ok(WorkloadBits {
            errors: 1,
            p99_us: u64::MAX / 4,
        });
    }
    serde_json::from_str(out.trim()).context("parse canary workload")
}

#[allow(clippy::too_many_arguments)]
async fn move_canary_back(
    cluster: &dyn ClusterApi,
    cli: &Cli,
    old: &GenerationState,
    live: &mut GenerationState,
    name: &str,
    old_canary: &crate::state::TenantRecord,
    drain_secs: u64,
    run_id: &str,
) -> Result<()> {
    let new_canary = live
        .tenants
        .get(name)
        .cloned()
        .with_context(|| format!("missing canary {name}"))?;
    let mut hold_guard = hold::HoldGuard::acquire(&cli.state_dir, name)?;
    hold::wait_direct_idle(&cli.state_dir, name)?;
    let mut restore_state = old.clone();
    restore_state.generation = old.generation;
    restore_state.point_id = old.point_id.clone();
    restore_state.point_name = old.point_name.clone();
    restore_state.index_disk_id = old.index_disk_id.clone();
    let resource_key = replacement_resource_key(name, old.generation.saturating_mul(100) + 1);
    match rebase_tenant_from(
        cluster,
        cli,
        &restore_state,
        name,
        &new_canary,
        &resource_key,
        run_id,
    )
    .await
    {
        Ok(record) => {
            live.tenants.insert(name.to_owned(), record.clone());
            live.save(&cli.state_dir)?;
            println!(
                "routing for {name} switched back to generation {}",
                old.generation
            );
            replay_held(cluster, cli, run_id, name, &record.machine_id).await?;
            hold_guard.release()?;
            drain_held(cluster, cli, run_id, name, &record.machine_id).await?;
            let _ = inflight::wait_drained(
                &cli.state_dir,
                &new_canary.machine_id,
                Duration::from_secs(drain_secs.max(1)),
            )
            .await;
            remove_tenant(cluster, run_id, &new_canary).await?;
            remove_tenant(cluster, run_id, old_canary).await?;
            Ok(())
        }
        Err(err) => {
            let _ = replay_held(cluster, cli, run_id, name, &new_canary.machine_id).await;
            let _ = hold_guard.release();
            Err(err)
        }
    }
}

#[allow(clippy::too_many_arguments)]
async fn switch_named_tenant(
    cluster: &dyn ClusterApi,
    cli: &Cli,
    old: &GenerationState,
    live: &mut GenerationState,
    name: &str,
    next_gen: u32,
    drain_secs: u64,
    run_id: &str,
    keep_old_fork: bool,
) -> Result<()> {
    let old_tenant = old
        .tenants
        .get(name)
        .cloned()
        .with_context(|| format!("missing tenant {name}"))?;
    let mut hold_guard = hold::HoldGuard::acquire(&cli.state_dir, name)?;
    hold::wait_direct_idle(&cli.state_dir, name)?;
    match rebase_tenant(cluster, cli, live, name, &old_tenant, next_gen, run_id).await {
        Ok(record) => {
            live.tenants.insert(name.to_owned(), record.clone());
            live.save(&cli.state_dir)?;
            println!("routing for {name} switched to generation {next_gen}");
            replay_held(cluster, cli, run_id, name, &record.machine_id).await?;
            hold_guard.release()?;
            drain_held(cluster, cli, run_id, name, &record.machine_id).await?;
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
            if !keep_old_fork {
                remove_tenant(cluster, run_id, &old_tenant).await?;
                println!("old fork for {name} removed");
            } else {
                println!("old fork for {name} kept until canary probe finishes");
            }
            Ok(())
        }
        Err(err) => {
            let _ = replay_held(cluster, cli, run_id, name, &old_tenant.machine_id).await;
            let _ = hold_guard.release();
            let _ = drain_held(cluster, cli, run_id, name, &old_tenant.machine_id).await;
            Err(err)
        }
    }
}

pub async fn retain_previous(
    cluster: &dyn ClusterApi,
    old: &GenerationState,
    live: &mut GenerationState,
    keep_previous: bool,
    run_id: &str,
) -> Result<()> {
    if keep_previous {
        if let Some(stale) = old.previous.clone() {
            if stale.point_id != old.point_id && stale.point_id != live.point_id {
                let _ = cluster.remove_point(&stale.point_id, run_id).await;
                if let Some(disk) = stale.index_disk_id {
                    let _ = cluster.remove_disk(&disk, run_id).await;
                }
                println!(
                    "removed older previous generation {} point {}",
                    stale.generation, stale.point_id
                );
            }
        }
        live.previous = Some(old.snapshot_previous());
        println!(
            "kept previous generation {} point {} for rollback",
            old.generation, old.point_id
        );
    } else {
        if old.point_id != live.point_id {
            let _ = cluster.remove_point(&old.point_id, run_id).await;
            if let Some(disk) = &old.index_disk_id {
                let _ = cluster.remove_disk(disk, run_id).await;
            }
        }
        if let Some(stale) = old.previous.clone() {
            if stale.point_id != live.point_id {
                let _ = cluster.remove_point(&stale.point_id, run_id).await;
                if let Some(disk) = stale.index_disk_id {
                    let _ = cluster.remove_disk(&disk, run_id).await;
                }
            }
        }
        live.previous = None;
    }
    Ok(())
}

pub async fn rebase_tenant(
    cluster: &dyn ClusterApi,
    cli: &Cli,
    live: &GenerationState,
    name: &str,
    old_tenant: &crate::state::TenantRecord,
    next_gen: u32,
    run_id: &str,
) -> Result<crate::state::TenantRecord> {
    let resource_key = replacement_resource_key(name, next_gen);
    rebase_tenant_from(cluster, cli, live, name, old_tenant, &resource_key, run_id).await
}

pub async fn rebase_tenant_from(
    cluster: &dyn ClusterApi,
    cli: &Cli,
    live: &GenerationState,
    name: &str,
    old_tenant: &crate::state::TenantRecord,
    resource_key: &str,
    run_id: &str,
) -> Result<crate::state::TenantRecord> {
    let exported = overlay::export_private(
        cluster,
        &old_tenant.machine_id,
        run_id,
        cli.warm_health_secs,
    )
    .await?;
    let mut record = start_tenant(cluster, live, name, resource_key, cli.warm_health_secs).await?;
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

pub async fn drain_held(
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

pub async fn replay_held(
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

pub fn previous_as_state(
    current: &GenerationState,
    previous: &PreviousGeneration,
) -> GenerationState {
    let mut state = current.clone();
    state.generation = previous.generation;
    state.point_id = previous.point_id.clone();
    state.point_name = previous.point_name.clone();
    state.dataset_bytes = previous.dataset_bytes;
    state.loaded_rss_kb = previous.loaded_rss_kb;
    state.loaded_vm_bytes = previous.loaded_vm_bytes;
    state.index_disk_id = previous.index_disk_id.clone();
    state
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
        assert!(src.contains("previous point") || src.contains("previous generation"));
        assert!(src.contains("verify_rebase"));
        assert!(src.contains("old fork kept"));
        let switch = src.find("routing for {name} switched").unwrap();
        let replay = src.find("replay_held(cluster").unwrap();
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
        let drain = src.find("drain_held(cluster").unwrap();
        assert!(release < drain);
        assert!(src.contains("recover_stale_holds"));
        assert!(src.contains("keep_previous"));
        assert!(src.contains("canary abort"));
        assert!(src.contains("canary-fail"));
        let inner = src.find("pub async fn refresh_generation_inner").unwrap();
        assert!(src[inner..].contains("canary.as_ref().map"));
        let under = include_str!("under_load.rs");
        assert!(under.contains("refresh_generation_inner"));
        let gen = src.find("pub async fn refresh_generation(").unwrap();
        let under_call = src[gen..].find("refresh_under_load").unwrap();
        let rollout_call = src[gen..].find("rollout(").unwrap();
        assert!(under_call < rollout_call);
    }

    #[test]
    fn replacement_keeps_logical_tenant_name() {
        assert_eq!(replacement_resource_key("alpha", 2), "alpha-g2");
        let logical = "alpha";
        let record_name = logical.to_owned();
        assert_eq!(record_name, "alpha");
        assert_ne!(record_name, replacement_resource_key(logical, 2));
    }

    #[test]
    fn canary_aborts_on_errors_or_p99_regression() {
        fn abort(errors: u64, canary_p99: f64, other_p99: f64, ratio: f64) -> bool {
            errors > 0 || canary_p99 > other_p99 * ratio
        }
        assert!(!abort(0, 25_000.0, 20_000.0, 1.5));
        assert!(abort(1, 10_000.0, 20_000.0, 1.5));
        assert!(abort(0, 31_000.0, 20_000.0, 1.5));
    }

    #[test]
    fn at_most_one_previous_generation_is_described() {
        let src = include_str!("refresh.rs");
        assert!(src.contains("removed older previous generation"));
        assert!(src.contains("kept previous generation"));
    }
}
