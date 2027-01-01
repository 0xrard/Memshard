//! Reproducible benchmark. Measurement rules match the kill-test: settled
//! baseline, both RAM ratios, INVALID on bad samples or errors.

use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use anyhow::{bail, Context, Result};
use memshard_killtest::cleanup::{cleanup_run, CleanupGuard};
use memshard_killtest::cluster::{ClusterApi, CreateMachine};
use memshard_killtest::config::{
    self, boot_disk_bytes, resolve_guest_bin, validate_run_id, GUEST_BIN_IN_GUEST, GUEST_DATA_DIR,
    QUERY_PORT,
};
use memshard_killtest::live::LiveCluster;
use memshard_killtest::report::TenantLatency;
use memshard_killtest::thresholds::{
    dirty_check, ram_ratio_check_both, workload_check, DirtySample,
};
use tokio::task::JoinSet;

use crate::cli::{Cli, Command};
use crate::guest;
use crate::measure;
use crate::ops::{remove_tenant, start_tenant};
use crate::state::GenerationState;

pub async fn run(cli: &Cli) -> Result<()> {
    let Command::Bench {
        tenants,
        dataset_gib,
        memory_gib,
        load_secs,
        keep,
    } = &cli.command
    else {
        unreachable!()
    };
    if *tenants < 2 || *tenants > 8 {
        bail!("--tenants must be between 2 and 8");
    }
    let run_id = match &cli.run_id {
        Some(id) => validate_run_id(id)?,
        None => config::new_run_id(),
    };
    println!("run id: {run_id}");
    let cluster = Arc::new(LiveCluster::connect().await?);
    let guard = CleanupGuard::new(run_id.clone(), cluster.clone());
    let result = run_inner(
        cluster.clone(),
        cli,
        &run_id,
        *tenants,
        *dataset_gib,
        *memory_gib,
        *load_secs,
    )
    .await;
    if *keep && result.is_ok() {
        guard.disarm();
        return result.map(|_| ());
    }
    match cleanup_run(cluster.as_ref(), &run_id, true).await {
        Ok(remaining) if remaining.is_empty() => {
            guard.disarm();
            result.map(|_| ())
        }
        Ok(_) => bail!("bench cleanup left resources for run id {run_id}"),
        Err(err) => Err(err),
    }
}

async fn run_inner(
    cluster: Arc<LiveCluster>,
    cli: &Cli,
    run_id: &str,
    tenants: u8,
    dataset_gib: f64,
    memory_gib: u64,
    load_secs: u64,
) -> Result<()> {
    let before_nodes = cluster.nodes().await?;
    let before_used = measure::sum_used(&before_nodes);
    let guest_bin = resolve_guest_bin(cli.guest_bin.clone())?;
    let guest_bytes = std::fs::read(&guest_bin)?;
    let dataset_bytes = (dataset_gib * 1024.0 * 1024.0 * 1024.0) as u64;

    let mut build_cli = cli.clone();
    build_cli.run_id = Some(run_id.to_owned());
    build_cli.command = crate::cli::Command::Index {
        command: crate::cli::IndexCommand::Build {
            dataset_gib,
            memory_gib,
            cpus: 2,
            image: config::DEFAULT_IMAGE.into(),
        },
    };
    crate::ops::index_build(&build_cli).await?;
    let mut state = GenerationState::load(&cli.state_dir)?;

    let fair_cold_ms = fair_cold(cluster.as_ref(), &state).await?;
    let scratch_cold_ms =
        scratch_cold(cluster.as_ref(), &state, &guest_bytes, dataset_bytes).await?;

    let (settled, baseline_settled) = measure::settle_used(cluster.as_ref()).await?;

    let mut started = Vec::new();
    let mut first_query = Vec::new();
    let mut dirty_samples = Vec::new();
    for i in 0..tenants {
        let name = format!("t{i}");
        let t0 = Instant::now();
        let record = start_tenant(cluster.as_ref(), &state, &name).await?;
        started.push(t0.elapsed().as_millis() as u64);
        let dirty_before =
            guest::private_dirty_kb(cluster.as_ref(), &record.machine_id, run_id).await?;
        let q0 = Instant::now();
        guest::query_once(cluster.as_ref(), &record.machine_id, "alpha", 10, run_id).await?;
        first_query.push(q0.elapsed().as_millis() as u64);
        let dirty_after_first =
            guest::private_dirty_kb(cluster.as_ref(), &record.machine_id, run_id).await?;
        dirty_samples.push(DirtySample {
            fork: name.clone(),
            post_start_private_dirty_kb: dirty_before,
            post_query_private_dirty_kb: dirty_after_first,
            delta_private_dirty_kb: 0,
            post_start_private_clean_kb: 0,
            post_query_private_clean_kb: 0,
            post_start_rss_kb: 0,
            post_query_rss_kb: 0,
            post_start_anon_private_dirty_kb: 0,
            post_query_anon_private_dirty_kb: 0,
            post_start_file_private_dirty_kb: 0,
            post_query_file_private_dirty_kb: 0,
            post_start_vma_count: 0,
            post_query_vma_count: 0,
            after_first_query_private_dirty_kb: dirty_after_first,
            first_query_delta_private_dirty_kb: dirty_after_first.saturating_sub(dirty_before),
            absolute_private_dirty_kb: dirty_after_first,
            rss_kb: 0,
        });
        state.tenants.insert(name, record);
    }
    state.save(&cli.state_dir)?;

    let load = concurrent_load(cluster.clone(), &state, load_secs).await?;
    let host_settled = load.peak.saturating_sub(settled);
    let host_prerun = load.peak.saturating_sub(before_used);
    let loaded_vm = if state.loaded_vm_bytes > 0 {
        state.loaded_vm_bytes
    } else {
        state.loaded_rss_kb.saturating_mul(1024).max(1)
    };

    for (sample, tenant) in dirty_samples.iter_mut().zip(state.tenants.values()) {
        let after = guest::private_dirty_kb(cluster.as_ref(), &tenant.machine_id, run_id).await?;
        sample.post_query_private_dirty_kb = after;
        sample.delta_private_dirty_kb = after.saturating_sub(sample.post_start_private_dirty_kb);
        sample.absolute_private_dirty_kb = after;
    }

    let isolation_ok = isolation_probe(cluster.as_ref(), &state).await?;
    let workload = workload_check(&load.latency);
    let mut ram = ram_ratio_check_both(
        host_settled,
        host_prerun,
        loaded_vm,
        2.0,
        load.samples.len(),
        load.failed as usize,
        baseline_settled,
    );
    let mut dirty = dirty_check(&dirty_samples, state.loaded_rss_kb, 0.15);
    if !workload.pass {
        ram.pass = false;
        ram.detail = format!(
            "INVALID: query workload was not trustworthy; {}",
            ram.detail
        );
        dirty.pass = false;
        dirty.detail = format!(
            "INVALID: query workload was not trustworthy; {}",
            dirty.detail
        );
    }

    let dirty_max = dirty_samples
        .iter()
        .map(|s| s.delta_private_dirty_kb)
        .max()
        .unwrap_or(0);
    let first_dirty_max = dirty_samples
        .iter()
        .map(|s| s.first_query_delta_private_dirty_kb)
        .max()
        .unwrap_or(0);

    println!("MemShard bench");
    println!("  tenants:                 {tenants}");
    println!("  loaded index RSS:        {} KiB", state.loaded_rss_kb);
    println!("  one loaded VM:           {loaded_vm} bytes");
    println!("  fair cold (fresh VM loads prebuilt index from disk into RAM): {fair_cold_ms} ms");
    println!(
        "  from-scratch cold (generate + index + first query; not a fair comparison): {scratch_cold_ms} ms"
    );
    println!(
        "  fork start max:          {} ms",
        started.iter().copied().max().unwrap_or(0)
    );
    println!(
        "  first query max:         {} ms",
        first_query.iter().copied().max().unwrap_or(0)
    );
    for row in &load.latency {
        println!(
            "  {} successes={} errors={} p50={} us p99={} us",
            row.fork, row.successes, row.errors, row.p50_us, row.p99_us
        );
    }
    println!("  first-query dirty max:   {first_dirty_max} KiB");
    println!("  dirty delta max:         {dirty_max} KiB");
    println!("  dirty:                   {}", dirty.detail);
    println!(
        "  isolation:               {}",
        if isolation_ok { "PASS" } else { "FAIL" }
    );
    println!("  RAM:                     {}", ram.detail);
    println!("  workload:                {}", workload.detail);
    if !ram.pass || !dirty.pass || !isolation_ok || !workload.pass {
        bail!("bench gates failed");
    }
    Ok(())
}

async fn fair_cold(cluster: &dyn ClusterApi, state: &GenerationState) -> Result<u64> {
    let run_id = &state.run_id;
    measure::require_capacity(cluster, state.memory_gib, "fair cold").await?;
    let net = cluster
        .create_network(
            &format!("{}net-fair", config::name_prefix(run_id)),
            run_id,
            "cold",
        )
        .await?;
    let source = state
        .index_disk_id
        .as_deref()
        .context("index disk missing from state")?;
    let disk = cluster
        .copy_disk(
            source,
            &format!("{}boot-fair", config::name_prefix(run_id)),
            run_id,
            "cold",
        )
        .await?;
    let started = Instant::now();
    let machine = cluster
        .create_machine(
            CreateMachine {
                name: format!("{}fair", config::name_prefix(run_id)),
                role: "cold".into(),
                boot_disk: disk.id.clone(),
                data_disk: None,
                network: net.id.clone(),
                point: None,
                cpus: state.cpus,
                memory_gib: state.memory_gib,
                egress_nothing: true,
            },
            run_id,
        )
        .await?;
    // Disk already holds the guest binary and the prebuilt on-disk index.
    // serve --ram loads that index from disk into a RAM directory.
    guest::start_server(cluster, &machine.id, run_id).await?;
    guest::wait_health(cluster, &machine.id, run_id).await?;
    guest::query_once(cluster, &machine.id, "alpha", 10, run_id).await?;
    let ms = started.elapsed().as_millis() as u64;
    cluster.stop_machine(&machine.id, run_id).await?;
    cluster.remove_machine(&machine.id, run_id).await?;
    cluster.remove_disk(&disk.id, run_id).await?;
    cluster.remove_network(&net.id, run_id).await?;
    Ok(ms)
}

async fn scratch_cold(
    cluster: &dyn ClusterApi,
    state: &GenerationState,
    guest_bytes: &[u8],
    dataset_bytes: u64,
) -> Result<u64> {
    let run_id = &state.run_id;
    measure::require_capacity(cluster, state.memory_gib, "scratch cold").await?;
    let net = cluster
        .create_network(
            &format!("{}net-scratch", config::name_prefix(run_id)),
            run_id,
            "cold",
        )
        .await?;
    let disk = cluster
        .create_boot_disk(
            &format!("{}boot-scratch", config::name_prefix(run_id)),
            &state.image,
            run_id,
            "cold",
        )
        .await?;
    let disk = cluster
        .grow_disk(&disk.id, boot_disk_bytes(dataset_bytes), run_id)
        .await?;
    let machine = cluster
        .create_machine(
            CreateMachine {
                name: format!("{}scratch", config::name_prefix(run_id)),
                role: "cold".into(),
                boot_disk: disk.id.clone(),
                data_disk: None,
                network: net.id.clone(),
                point: None,
                cpus: state.cpus,
                memory_gib: state.memory_gib,
                egress_nothing: true,
            },
            run_id,
        )
        .await?;
    guest::install_guest(cluster, &machine.id, guest_bytes, run_id).await?;
    let started = Instant::now();
    let data = format!("{GUEST_DATA_DIR}/dataset.jsonl");
    let index = format!("{GUEST_DATA_DIR}/index");
    let (code, out) = cluster
        .exec(
            &machine.id,
            &[
                GUEST_BIN_IN_GUEST,
                "generate",
                "--bytes",
                &dataset_bytes.to_string(),
                "--out",
                &data,
            ],
            false,
            1800,
            run_id,
        )
        .await?;
    if code != 0 {
        bail!("scratch generate failed: {out}");
    }
    let (code, out) = cluster
        .exec(
            &machine.id,
            &[
                GUEST_BIN_IN_GUEST,
                "index",
                "--data",
                &data,
                "--dir",
                &index,
            ],
            false,
            1800,
            run_id,
        )
        .await?;
    if code != 0 {
        bail!("scratch index failed: {out}");
    }
    let (code, out) = cluster
        .exec(
            &machine.id,
            &[GUEST_BIN_IN_GUEST, "cold-query", "--dir", &index],
            false,
            600,
            run_id,
        )
        .await?;
    if code != 0 {
        bail!("scratch cold-query failed: {out}");
    }
    let ms = started.elapsed().as_millis() as u64;
    cluster.stop_machine(&machine.id, run_id).await?;
    cluster.remove_machine(&machine.id, run_id).await?;
    cluster.remove_disk(&disk.id, run_id).await?;
    cluster.remove_network(&net.id, run_id).await?;
    Ok(ms)
}

struct LoadOut {
    latency: Vec<TenantLatency>,
    peak: u64,
    samples: Vec<u64>,
    failed: u64,
}

async fn concurrent_load(
    cluster: Arc<LiveCluster>,
    state: &GenerationState,
    load_secs: u64,
) -> Result<LoadOut> {
    let stop = Arc::new(AtomicBool::new(false));
    let samples = Arc::new(std::sync::Mutex::new(Vec::new()));
    let failed = Arc::new(AtomicU64::new(0));
    let mut tasks = JoinSet::new();
    let sampler_cluster = cluster.clone();
    let sampler_stop = stop.clone();
    let sampler_samples = samples.clone();
    let sampler_failed = failed.clone();
    tasks.spawn(async move {
        while !sampler_stop.load(Ordering::SeqCst) {
            match sampler_cluster.nodes().await {
                Ok(nodes) => {
                    if let Some(used) = measure::sample_used(&nodes) {
                        sampler_samples.lock().expect("samples").push(used);
                    } else {
                        sampler_failed.fetch_add(1, Ordering::SeqCst);
                    }
                }
                Err(_) => {
                    sampler_failed.fetch_add(1, Ordering::SeqCst);
                }
            }
            tokio::time::sleep(Duration::from_secs(1)).await;
        }
        Ok::<_, anyhow::Error>(None)
    });
    let timeout = load_secs.saturating_add(30);
    let duration = load_secs.to_string();
    for tenant in state.tenants.values() {
        let cluster = cluster.clone();
        let id = tenant.machine_id.clone();
        let name = tenant.name.clone();
        let run_id = state.run_id.clone();
        let duration = duration.clone();
        tasks.spawn(async move {
            let (code, out) = cluster
                .exec(
                    &id,
                    &[
                        GUEST_BIN_IN_GUEST,
                        "workload",
                        "--addr",
                        &format!("127.0.0.1:{QUERY_PORT}"),
                        "--duration-secs",
                        &duration,
                    ],
                    false,
                    timeout,
                    &run_id,
                )
                .await?;
            if code != 0 {
                bail!("workload on {name} failed: {out}");
            }
            #[derive(serde::Deserialize)]
            struct W {
                queries: u64,
                #[serde(default)]
                successes: u64,
                #[serde(default)]
                errors: u64,
                p50_us: u64,
                p99_us: u64,
            }
            let parsed: W = serde_json::from_str(out.trim())?;
            let successes = if parsed.successes > 0 {
                parsed.successes
            } else {
                parsed.queries
            };
            Ok(Some(TenantLatency {
                fork: name,
                queries: successes,
                successes,
                errors: parsed.errors,
                p50_us: parsed.p50_us,
                p99_us: parsed.p99_us,
            }))
        });
    }
    let mut latency = Vec::new();
    let expect = state.tenants.len();
    while let Some(joined) = tasks.join_next().await {
        match joined {
            Ok(Ok(Some(row))) => latency.push(row),
            Ok(Ok(None)) => {}
            Ok(Err(err)) => {
                stop.store(true, Ordering::SeqCst);
                tasks.abort_all();
                return Err(err);
            }
            Err(err) => {
                stop.store(true, Ordering::SeqCst);
                tasks.abort_all();
                bail!("load task failed: {err}");
            }
        }
        if latency.len() == expect {
            stop.store(true, Ordering::SeqCst);
        }
    }
    let samples = samples.lock().expect("samples").clone();
    let peak = samples.iter().copied().max().unwrap_or(0);
    Ok(LoadOut {
        latency,
        peak,
        samples,
        failed: failed.load(Ordering::SeqCst),
    })
}

async fn isolation_probe(cluster: &dyn ClusterApi, state: &GenerationState) -> Result<bool> {
    let tenants: Vec<_> = state.tenants.values().cloned().collect();
    if tenants.len() < 2 {
        return Ok(false);
    }
    let a = &tenants[0];
    let b = cluster.get_machine(&tenants[1].machine_id).await?;
    let Some(addr) = b.addresses.first() else {
        println!("isolation: tenant has no address; treating as FAIL");
        return Ok(false);
    };
    let peer_blocked = probe_blocked(
        cluster,
        &a.machine_id,
        &format!("{addr}:{}", QUERY_PORT),
        &state.run_id,
    )
    .await?;
    let internet_blocked =
        probe_blocked(cluster, &a.machine_id, "1.1.1.1:443", &state.run_id).await?;
    println!("isolation: other-tenant blocked={peer_blocked} internet blocked={internet_blocked}");
    Ok(peer_blocked && internet_blocked)
}

async fn probe_blocked(
    cluster: &dyn ClusterApi,
    machine: &str,
    addr: &str,
    run_id: &str,
) -> Result<bool> {
    let (code, out) = cluster
        .exec(
            machine,
            &[GUEST_BIN_IN_GUEST, "probe", "--addr", addr],
            false,
            10,
            run_id,
        )
        .await?;
    if code != 0 {
        println!("isolation probe exec failed for {addr}: {out}");
        return Ok(false);
    }
    #[derive(serde::Deserialize)]
    struct Probe {
        reachable: bool,
    }
    let parsed: Probe = serde_json::from_str(out.trim()).unwrap_or(Probe { reachable: true });
    Ok(!parsed.reachable)
}

/// Step 3: new generation, new forks, switch state, remove old forks.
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

    let old_tenants = old.tenants.clone();
    let mut new_state = old.clone();
    new_state.generation = next_gen;
    new_state.point_id = point.id;
    new_state.point_name = point.name;
    new_state.dataset_bytes = dataset_bytes;
    new_state.loaded_rss_kb = rss;
    new_state.index_disk_id = Some(index_disk.id);
    new_state.tenants.clear();

    for name in old_tenants.keys() {
        let fresh = format!("{name}-g{next_gen}");
        let record = start_tenant(cluster.as_ref(), &new_state, &fresh).await?;
        new_state.tenants.insert(name.clone(), record);
    }
    new_state.save(&cli.state_dir)?;
    println!("routing switched to generation {next_gen}");
    for tenant in old_tenants.values() {
        remove_tenant(cluster.as_ref(), &run_id, tenant).await?;
    }
    let _ = old.point_id;
    Ok(())
}
