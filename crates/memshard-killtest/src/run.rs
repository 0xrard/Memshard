//! The live kill-test. Measures dirty pages, host RAM, timings and isolation.

use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use tokio::task::JoinSet;

use anyhow::{bail, Context, Result};
use serde::Deserialize;

use crate::cleanup::{cleanup_run, CleanupGuard};
use crate::cluster::{ClusterApi, CreateMachine};
use crate::config::{self, RunConfig, GUEST_BIN_IN_GUEST, GUEST_DATA_DIR, QUERY_PORT};
use crate::connect;
use crate::live::LiveCluster;
use crate::report::{KillTestReport, MemoryReport, TenantLatency, Timings};
use crate::thresholds::{
    dirty_check, invalidate_check, isolation_check, loaded_rss_check, ram_ratio_check_both,
    speed_check, startup_check, workload_check, DirtySample, IsolationRow, Reachability,
};
use crate::verdict::Verdict;

#[derive(Debug, Deserialize)]
struct ProbeJson {
    reachable: bool,
}

#[derive(Debug, Deserialize)]
struct SmapsJson {
    rss_kb: u64,
    private_dirty_kb: u64,
    #[serde(default)]
    private_clean_kb: u64,
    #[serde(default)]
    anon_private_dirty_kb: u64,
    #[serde(default)]
    file_private_dirty_kb: u64,
    #[serde(default)]
    vma_count: u64,
}

#[derive(Debug, Deserialize)]
struct WorkloadJson {
    queries: u64,
    #[serde(default)]
    successes: u64,
    #[serde(default)]
    errors: u64,
    p50_us: u64,
    p99_us: u64,
}

struct LoadOutcome {
    latency: Vec<TenantLatency>,
    peak_used: u64,
    samples: Vec<u64>,
    failed_samples: u64,
}

enum LoadTask {
    Sampled,
    Tenant(TenantLatency),
}

struct Deadline {
    start: Instant,
    limit: Duration,
}

impl Deadline {
    fn new(secs: u64) -> Self {
        Self {
            start: Instant::now(),
            limit: Duration::from_secs(secs),
        }
    }

    fn check(&self, step: &str) -> Result<()> {
        if self.start.elapsed() > self.limit {
            bail!(
                "hard stop: {step} reached the {}s deadline",
                self.limit.as_secs()
            );
        }
        Ok(())
    }
}

pub async fn run_live(config: RunConfig) -> Result<Verdict> {
    println!("run id: {}", config.run_id);
    let cluster = Arc::new(LiveCluster::connect().await?);
    let guard = CleanupGuard::new(config.run_id.clone(), cluster.clone());
    let result = run_live_inner(cluster.clone(), &config).await;
    // Explicit cleanup on success and error. The drop guard covers panic and
    // a cancelled future (SIGINT/SIGTERM). Disarm only after cleanup succeeds
    // so Drop can retry if this pass fails.
    match cleanup_run(cluster.as_ref(), &config.run_id, true).await {
        Ok(remaining) if remaining.is_empty() => {
            guard.disarm();
            result
        }
        Ok(remaining) => {
            eprintln!(
                "cleanup after run left resources:\n{}",
                remaining.render(&config.run_id)
            );
            bail!("cleanup left resources for run id {}", config.run_id);
        }
        Err(err) => {
            eprintln!(
                "cleanup after run: {}",
                connect::redact(&format!("{err:#}"))
            );
            Err(err)
        }
    }
}

async fn run_live_inner(cluster: Arc<LiveCluster>, config: &RunConfig) -> Result<Verdict> {
    let cluster_api: Arc<dyn ClusterApi> = cluster;
    run_live_phases(cluster_api, config).await
}

async fn run_live_phases(cluster: Arc<dyn ClusterApi>, config: &RunConfig) -> Result<Verdict> {
    let deadline = Deadline::new(config.deadline_secs);
    if !config.guest_bin.exists() {
        bail!(
            "guest binary {} is missing; build it with cargo build --release -p memshard-guest",
            config.guest_bin.display()
        );
    }
    let guest_bytes = std::fs::read(&config.guest_bin)
        .with_context(|| format!("read guest binary {}", config.guest_bin.display()))?;

    println!("cluster: {}", cluster.version().await?);
    print!("{}", config::render_phase_peaks(config));
    let before_nodes = cluster.nodes().await?;
    require_free_capacity(&before_nodes, config, "start")?;
    let before_used = sum_worker_in_use(&before_nodes);
    let before_totals = cluster.totals_memory_used().await.unwrap_or(0);

    deadline.check("prepare loader")?;
    require_free_capacity(&cluster.nodes().await?, config, "loader")?;
    let loader_net = cluster
        .create_network(
            &config.resource_name("net-loader"),
            &config.run_id,
            "loader",
        )
        .await?;
    let loader_disk = cluster
        .create_boot_disk(
            &config.resource_name("boot-loader"),
            &config.image,
            &config.run_id,
            "loader",
        )
        .await?;
    let loader_disk = cluster
        .grow_disk(
            &loader_disk.id,
            config::boot_disk_bytes(config.dataset_bytes),
            &config.run_id,
        )
        .await?;
    let loader = cluster
        .create_machine(
            CreateMachine {
                name: config.resource_name("loader"),
                role: "loader".into(),
                boot_disk: loader_disk.id.clone(),
                data_disk: None,
                network: loader_net.id.clone(),
                point: None,
                cpus: config.cpus,
                memory_gib: config.memory_gib,
                egress_nothing: true,
            },
            &config.run_id,
        )
        .await?;

    install_guest(cluster.as_ref(), &loader.id, &guest_bytes, &config.run_id).await?;
    require_guest_space(
        cluster.as_ref(),
        &loader.id,
        config.dataset_bytes,
        &config.run_id,
    )
    .await?;
    prepare_index(
        cluster.as_ref(),
        &loader.id,
        config.dataset_bytes,
        &config.run_id,
    )
    .await?;
    start_server(cluster.as_ref(), &loader.id, &config.run_id).await?;
    wait_health(cluster.as_ref(), &loader.id, &config.run_id).await?;

    let loaded_smaps = read_serve_smaps(cluster.as_ref(), &loader.id, &config.run_id).await?;
    println!(
        "loaded index RSS: {} KiB (serve process smaps_rollup Rss)",
        loaded_smaps.rss_kb
    );
    let after_load_nodes = cluster.nodes().await?;
    let loaded_delta = worker_delta(before_used, sum_worker_in_use(&after_load_nodes));
    let loaded_vm_bytes = if loaded_delta > 0 {
        loaded_delta
    } else {
        loaded_smaps.rss_kb.saturating_mul(1024)
    };

    deadline.check("cold load")?;
    require_free_capacity(&cluster.nodes().await?, config, "cold")?;
    let cold_ms = measure_cold(cluster.as_ref(), config, &guest_bytes).await?;

    deadline.check("capture")?;
    let _ = cluster
        .exec(
            &loader.id,
            &[
                "sh",
                "-c",
                "sync; echo 3 > /proc/sys/vm/drop_caches || true",
            ],
            false,
            30,
            &config.run_id,
        )
        .await;
    tokio::time::sleep(Duration::from_secs(3)).await;
    wait_health(cluster.as_ref(), &loader.id, &config.run_id).await?;

    let point = cluster
        .capture_point(&loader.id, &config.resource_name("point"), &config.run_id)
        .await?;

    cluster.stop_machine(&loader.id, &config.run_id).await?;
    cluster.remove_machine(&loader.id, &config.run_id).await?;

    deadline.check("forks")?;
    // Cold is already gone. Loader removal can leave worker memory_in_use
    // stale-high for a few seconds, which understates free memory and would
    // also make a post-cleanup RAM baseline too high.
    let settled =
        wait_for_settled_worker_memory(cluster.as_ref(), config, "forks", &deadline).await?;
    require_free_capacity(&settled.nodes, config, "forks")?;
    let fork_baseline_used = settled.used;
    let baseline_settled = settled.settled;
    println!(
        "fork-phase RAM baseline: worker memory_in_use {fork_baseline_used} bytes; settled={baseline_settled}"
    );
    let mut forks = Vec::new();
    let mut startup_ms = Vec::new();
    let mut first_query_ms = Vec::new();
    let mut post_start = Vec::new();
    for i in 0..config.forks {
        deadline.check("start fork")?;
        let net = cluster
            .create_network(
                &config.resource_name(&format!("net-t{i}")),
                &config.run_id,
                "tenant",
            )
            .await?;
        let boot = cluster
            .point_boot_disk(
                &point.id,
                &config.resource_name(&format!("boot-t{i}")),
                &config.run_id,
            )
            .await?;
        let started = Instant::now();
        let fork = cluster
            .create_machine(
                CreateMachine {
                    name: config.resource_name(&format!("fork-t{i}")),
                    role: "fork".into(),
                    boot_disk: boot.id,
                    data_disk: None,
                    network: net.id,
                    point: Some(point.id.clone()),
                    cpus: config.cpus,
                    memory_gib: config.memory_gib,
                    egress_nothing: true,
                },
                &config.run_id,
            )
            .await?;
        startup_ms.push(started.elapsed().as_millis() as u64);
        wait_ready(cluster.as_ref(), &fork.id, &config.run_id).await?;
        let baseline = read_serve_smaps(cluster.as_ref(), &fork.id, &config.run_id).await?;
        let q_started = Instant::now();
        first_query_once(cluster.as_ref(), &fork.id, &config.run_id).await?;
        first_query_ms.push(q_started.elapsed().as_millis() as u64);
        let after_first = read_serve_smaps(cluster.as_ref(), &fork.id, &config.run_id).await?;
        post_start.push((baseline, after_first));
        forks.push(fork);
    }

    deadline.check("concurrent load")?;
    let load = concurrent_load(cluster.clone(), config, &forks).await?;
    let load_latency = load.latency;
    let peak_used = load.peak_used;
    let load_samples = load.samples;
    let failed_samples = load.failed_samples;

    let mut dirty = Vec::new();
    for (fork, (start, after_first)) in forks.iter().zip(post_start.iter()) {
        let after = read_serve_smaps(cluster.as_ref(), &fork.id, &config.run_id).await?;
        dirty.push(DirtySample {
            fork: fork.name.clone(),
            post_start_private_dirty_kb: start.private_dirty_kb,
            post_query_private_dirty_kb: after.private_dirty_kb,
            delta_private_dirty_kb: after
                .private_dirty_kb
                .saturating_sub(start.private_dirty_kb),
            post_start_private_clean_kb: start.private_clean_kb,
            post_query_private_clean_kb: after.private_clean_kb,
            post_start_rss_kb: start.rss_kb,
            post_query_rss_kb: after.rss_kb,
            post_start_anon_private_dirty_kb: start.anon_private_dirty_kb,
            post_query_anon_private_dirty_kb: after.anon_private_dirty_kb,
            post_start_file_private_dirty_kb: start.file_private_dirty_kb,
            post_query_file_private_dirty_kb: after.file_private_dirty_kb,
            post_start_vma_count: start.vma_count,
            post_query_vma_count: after.vma_count,
            after_first_query_private_dirty_kb: after_first.private_dirty_kb,
            first_query_delta_private_dirty_kb: after_first
                .private_dirty_kb
                .saturating_sub(start.private_dirty_kb),
            absolute_private_dirty_kb: after.private_dirty_kb,
            rss_kb: after.rss_kb,
        });
    }

    let after_used = peak_used;
    // Report both definitions. A stale high post-removal baseline shrinks (a).
    // The pre-run baseline includes point retention. Gate on the higher ratio.
    let host_ram_settled = worker_delta(fork_baseline_used, peak_used);
    let host_ram_prerun = worker_delta(before_used, peak_used);
    let ram_ratio_settled = if loaded_vm_bytes == 0 {
        0.0
    } else {
        host_ram_settled as f64 / loaded_vm_bytes as f64
    };
    let ram_ratio_prerun = if loaded_vm_bytes == 0 {
        0.0
    } else {
        host_ram_prerun as f64 / loaded_vm_bytes as f64
    };
    let (ram_ratio, ram_ratio_gated_on) =
        crate::config::conservative_ram_ratio(ram_ratio_settled, ram_ratio_prerun);
    let host_ram = if ram_ratio_gated_on == "settled post-removal baseline" {
        host_ram_settled
    } else {
        host_ram_prerun
    };

    deadline.check("isolation")?;
    require_free_capacity(&cluster.nodes().await?, config, "isolation")?;
    let canary_net = cluster
        .create_network(
            &config.resource_name("net-canary"),
            &config.run_id,
            "canary",
        )
        .await?;
    let canary_disk = cluster
        .create_boot_disk(
            &config.resource_name("boot-canary"),
            &config.image,
            &config.run_id,
            "canary",
        )
        .await?;
    let canary = cluster
        .create_machine(
            CreateMachine {
                name: config.resource_name("canary"),
                role: "canary".into(),
                boot_disk: canary_disk.id.clone(),
                data_disk: None,
                network: canary_net.id.clone(),
                point: None,
                cpus: 1,
                memory_gib: 1,
                egress_nothing: true,
            },
            &config.run_id,
        )
        .await?;

    let mut isolation = Vec::new();
    let mut findings = Vec::new();
    isolation_suite(
        cluster.as_ref(),
        config,
        &forks,
        &canary,
        &before_nodes,
        &mut isolation,
        &mut findings,
    )
    .await?;
    findings.push(format!(
        "Loaded index RSS is {} KiB. Absolute fork Private_Dirty includes heap dirtied before the point and is reported as info only.",
        loaded_smaps.rss_kb
    ));
    findings.push(format!(
        "RAM ratios: settled post-removal baseline {fork_baseline_used} B -> {ram_ratio_settled:.3}x; pre-run baseline {before_used} B -> {ram_ratio_prerun:.3}x. Gate uses the higher ratio ({ram_ratio:.3}x, {ram_ratio_gated_on}). Baseline settled={baseline_settled}."
    ));

    if config.try_eight && config.forks < 8 {
        findings.push(
            " --try-eight was set; this run still reports the configured --forks measurement. Re-run with --forks 8 if the cluster has room.".into(),
        );
    }

    let first_query = median(&first_query_ms);
    let workload = workload_check(&load_latency);
    let mut dirty_gate = dirty_check(&dirty, loaded_smaps.rss_kb, config.dirty_fraction_limit);
    let mut ram_gate = ram_ratio_check_both(
        host_ram_settled,
        host_ram_prerun,
        loaded_vm_bytes,
        config.ram_ratio_limit,
        load_samples.len(),
        failed_samples as usize,
        baseline_settled,
    );
    if !workload.pass {
        dirty_gate = invalidate_check(dirty_gate, "query workload was not trustworthy");
        ram_gate = invalidate_check(ram_gate, "query workload was not trustworthy");
    }
    let checks = vec![
        loaded_rss_check(config.dataset_bytes, loaded_smaps.rss_kb),
        workload,
        dirty_gate,
        ram_gate,
        speed_check(cold_ms, first_query, config.speedup_min),
        startup_check(&startup_ms, config.startup_limit_ms),
        isolation_check(&isolation, true),
    ];
    let verdict = Verdict::from_checks(&checks);
    let report = KillTestReport {
        run_id: config.run_id.clone(),
        verdict,
        forks: config.forks,
        dataset_bytes: config.dataset_bytes,
        checks,
        timings: Timings {
            cold_load_ms: cold_ms,
            fork_startup_ms: startup_ms,
            fork_first_query_ms: first_query_ms,
            load_secs: config.load_secs,
            load_latency,
        },
        memory: MemoryReport {
            one_loaded_vm_bytes: loaded_vm_bytes,
            host_ram_with_forks_bytes: host_ram,
            ram_ratio,
            ram_ratio_settled,
            ram_ratio_prerun,
            ram_ratio_gated_on: ram_ratio_gated_on.into(),
            host_ram_settled_bytes: host_ram_settled,
            host_ram_prerun_bytes: host_ram_prerun,
            fork_baseline_settled_bytes: fork_baseline_used,
            ram_baseline_settled: baseline_settled,
            loaded_rss_kb: loaded_smaps.rss_kb,
            dirty,
            worker_memory_in_use_before: before_used.max(before_totals),
            worker_memory_in_use_after: after_used,
            peak_worker_memory_in_use_during_load: peak_used,
            load_memory_samples: load_samples,
            load_memory_failed_samples: failed_samples,
            loaded_index_rss_kb: loaded_smaps.rss_kb,
        },
        isolation,
        findings,
        unverified: vec![
            "This v6 harness was compiled without a live cluster run of this commit; the numbers above exist only after a real run.".into(),
        ],
    };
    print!("{}", report.render_table());
    let (json, md) = report.write_files(&config.results_dir)?;
    println!("wrote {}", json.display());
    println!("wrote {}", md.display());
    Ok(verdict)
}

async fn concurrent_load(
    cluster: Arc<dyn ClusterApi>,
    config: &RunConfig,
    forks: &[crate::cluster::MachineInfo],
) -> Result<LoadOutcome> {
    let stop = Arc::new(AtomicBool::new(false));
    let _stop_on_drop = StopFlag(stop.clone());
    let samples = Arc::new(std::sync::Mutex::new(Vec::new()));
    let failed_samples = Arc::new(AtomicU64::new(0));
    let mut tasks = JoinSet::new();

    let sampler_cluster = cluster.clone();
    let sampler_stop = stop.clone();
    let sampler_samples = samples.clone();
    let sampler_failed = failed_samples.clone();
    tasks.spawn(async move {
        while !sampler_stop.load(Ordering::SeqCst) {
            match sampler_cluster.nodes().await {
                Ok(nodes) => match worker_in_use_sample(&nodes) {
                    Some(used) => sampler_samples.lock().expect("samples").push(used),
                    None => {
                        sampler_failed.fetch_add(1, Ordering::SeqCst);
                    }
                },
                Err(_) => {
                    sampler_failed.fetch_add(1, Ordering::SeqCst);
                }
            }
            tokio::time::sleep(Duration::from_secs(1)).await;
        }
        Ok(LoadTask::Sampled)
    });

    let timeout = config.load_secs.saturating_add(30);
    let duration = config.load_secs.to_string();
    for fork in forks {
        let cluster = cluster.clone();
        let id = fork.id.clone();
        let name = fork.name.clone();
        let run_id = config.run_id.clone();
        let duration = duration.clone();
        tasks.spawn(async move {
            let addr = format!("127.0.0.1:{QUERY_PORT}");
            let (code, out) = cluster
                .exec(
                    &id,
                    &[
                        GUEST_BIN_IN_GUEST,
                        "workload",
                        "--addr",
                        &addr,
                        "--duration-secs",
                        &duration,
                    ],
                    false,
                    timeout,
                    &run_id,
                )
                .await?;
            if code != 0 {
                bail!("concurrent workload on {name} failed: {out}");
            }
            let parsed: WorkloadJson = serde_json::from_str(out.trim())
                .with_context(|| format!("parse workload json from {name}: {out}"))?;
            let successes = if parsed.successes > 0 {
                parsed.successes
            } else {
                parsed.queries
            };
            Ok(LoadTask::Tenant(TenantLatency {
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
    let expected_tenants = forks.len();
    while let Some(joined) = tasks.join_next().await {
        match joined {
            Ok(Ok(LoadTask::Tenant(row))) => latency.push(row),
            Ok(Ok(LoadTask::Sampled)) => {}
            Ok(Err(err)) => {
                stop.store(true, Ordering::SeqCst);
                tasks.abort_all();
                return Err(err);
            }
            Err(err) => {
                stop.store(true, Ordering::SeqCst);
                tasks.abort_all();
                bail!("concurrent load task failed: {err}");
            }
        }
        if latency.len() == expected_tenants {
            stop.store(true, Ordering::SeqCst);
        }
    }
    let load_samples = samples.lock().expect("samples").clone();
    let failed = failed_samples.load(Ordering::SeqCst);
    let peak = load_samples.iter().copied().max().unwrap_or(0);
    Ok(LoadOutcome {
        latency,
        peak_used: peak,
        samples: load_samples,
        failed_samples: failed,
    })
}

struct StopFlag(Arc<AtomicBool>);

impl Drop for StopFlag {
    fn drop(&mut self) {
        self.0.store(true, Ordering::SeqCst);
    }
}

async fn install_guest(
    cluster: &dyn ClusterApi,
    machine: &str,
    bytes: &[u8],
    run_id: &str,
) -> Result<()> {
    cluster
        .write_file(machine, GUEST_BIN_IN_GUEST, bytes, 0o755, run_id)
        .await?;
    cluster
        .exec(machine, &["mkdir", "-p", GUEST_DATA_DIR], false, 15, run_id)
        .await?;
    Ok(())
}

async fn prepare_index(
    cluster: &dyn ClusterApi,
    machine: &str,
    dataset_bytes: u64,
    run_id: &str,
) -> Result<()> {
    let data = format!("{GUEST_DATA_DIR}/dataset.jsonl");
    let index = format!("{GUEST_DATA_DIR}/index");
    let (code, out) = cluster
        .exec(
            machine,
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
        bail!("generate failed: {out}");
    }
    let (code, out) = cluster
        .exec(
            machine,
            &[
                GUEST_BIN_IN_GUEST,
                "index",
                "--data",
                &data,
                "--dir",
                &index,
                "--ram",
            ],
            false,
            1800,
            run_id,
        )
        .await?;
    if code != 0 {
        bail!("index failed: {out}");
    }
    // Drop the JSONL so a 4 GiB machine can hold the RAM index plus OS.
    let _ = cluster
        .exec(machine, &["rm", "-f", &data], false, 30, run_id)
        .await;
    Ok(())
}

async fn require_guest_space(
    cluster: &dyn ClusterApi,
    machine: &str,
    dataset_bytes: u64,
    run_id: &str,
) -> Result<()> {
    let (code, out) = cluster
        .exec(
            machine,
            &["df", "-B1", "--output=avail", "/"],
            false,
            15,
            run_id,
        )
        .await?;
    if code != 0 {
        bail!("df failed on {machine}: {out}");
    }
    let avail = out
        .lines()
        .filter_map(|line| line.trim().parse::<u64>().ok())
        .next_back()
        .unwrap_or(0);
    let need = dataset_bytes.saturating_mul(2);
    println!("guest free disk on {machine}: {avail} bytes; need at least {need}");
    if avail < need {
        bail!(
            "guest disk on {machine} has {avail} free bytes, need {need} for the dataset and index; grow the boot disk and confirm the guest sees the new size"
        );
    }
    Ok(())
}

async fn start_server(cluster: &dyn ClusterApi, machine: &str, run_id: &str) -> Result<()> {
    let listen = format!("127.0.0.1:{QUERY_PORT}");
    let index = format!("{GUEST_DATA_DIR}/index");
    // keep=true so the server stays in memory for the point.
    let _ = cluster
        .exec(
            machine,
            &[
                GUEST_BIN_IN_GUEST,
                "serve",
                "--dir",
                &index,
                "--listen",
                &listen,
                "--ram",
            ],
            true,
            0,
            run_id,
        )
        .await;
    Ok(())
}

async fn wait_ready(cluster: &dyn ClusterApi, machine: &str, run_id: &str) -> Result<()> {
    for _ in 0..40 {
        let (code, _) = cluster
            .exec(
                machine,
                &[
                    GUEST_BIN_IN_GUEST,
                    "health",
                    "--addr",
                    &format!("127.0.0.1:{QUERY_PORT}"),
                ],
                false,
                10,
                run_id,
            )
            .await?;
        if code == 0 {
            return Ok(());
        }
        tokio::time::sleep(Duration::from_millis(250)).await;
    }
    bail!("query server on {machine} did not become ready")
}

async fn wait_health(cluster: &dyn ClusterApi, machine: &str, run_id: &str) -> Result<()> {
    wait_ready(cluster, machine, run_id).await?;
    first_query_once(cluster, machine, run_id).await
}

async fn first_query_once(cluster: &dyn ClusterApi, machine: &str, run_id: &str) -> Result<()> {
    let (code, out) = cluster
        .exec(
            machine,
            &[
                GUEST_BIN_IN_GUEST,
                "workload",
                "--addr",
                &format!("127.0.0.1:{QUERY_PORT}"),
                "--queries",
                "1",
            ],
            false,
            15,
            run_id,
        )
        .await?;
    if code != 0 {
        bail!("first query failed: {out}");
    }
    let parsed: WorkloadJson = serde_json::from_str(out.trim())
        .with_context(|| format!("parse first-query json: {out}"))?;
    let successes = if parsed.successes > 0 {
        parsed.successes
    } else {
        parsed.queries
    };
    if successes == 0 || parsed.errors > 0 {
        bail!("first query was not successful: {out}");
    }
    Ok(())
}

async fn read_serve_smaps(
    cluster: &dyn ClusterApi,
    machine: &str,
    run_id: &str,
) -> Result<SmapsJson> {
    let (code, pid_out) = cluster
        .exec(
            machine,
            &[
                GUEST_BIN_IN_GUEST,
                "find-serve",
                "--port",
                &QUERY_PORT.to_string(),
            ],
            false,
            15,
            run_id,
        )
        .await?;
    if code != 0 {
        bail!("find-serve failed: {pid_out}");
    }
    let pid = pid_out.trim();
    let (code, out) = cluster
        .exec(
            machine,
            &[GUEST_BIN_IN_GUEST, "smaps", "--pid", pid],
            false,
            15,
            run_id,
        )
        .await?;
    if code != 0 {
        bail!("smaps failed: {out}");
    }
    serde_json::from_str(out.trim()).context("parse smaps json")
}

async fn measure_cold(
    cluster: &dyn ClusterApi,
    config: &RunConfig,
    guest_bytes: &[u8],
) -> Result<u64> {
    let net = cluster
        .create_network(&config.resource_name("net-cold"), &config.run_id, "cold")
        .await?;
    let disk = cluster
        .create_boot_disk(
            &config.resource_name("boot-cold"),
            &config.image,
            &config.run_id,
            "cold",
        )
        .await?;
    let disk = cluster
        .grow_disk(
            &disk.id,
            config::boot_disk_bytes(config.dataset_bytes),
            &config.run_id,
        )
        .await?;
    let machine = cluster
        .create_machine(
            CreateMachine {
                name: config.resource_name("cold"),
                role: "cold".into(),
                boot_disk: disk.id,
                data_disk: None,
                network: net.id,
                point: None,
                cpus: config.cpus,
                memory_gib: config.memory_gib,
                egress_nothing: true,
            },
            &config.run_id,
        )
        .await?;
    install_guest(cluster, &machine.id, guest_bytes, &config.run_id).await?;
    require_guest_space(cluster, &machine.id, config.dataset_bytes, &config.run_id).await?;
    let started = Instant::now();
    prepare_index_disk_only(cluster, &machine.id, config.dataset_bytes, &config.run_id).await?;
    let (code, out) = cluster
        .exec(
            &machine.id,
            &[
                GUEST_BIN_IN_GUEST,
                "cold-query",
                "--dir",
                &format!("{GUEST_DATA_DIR}/index"),
            ],
            false,
            600,
            &config.run_id,
        )
        .await?;
    if code != 0 {
        bail!("cold query failed: {out}");
    }
    let elapsed = started.elapsed().as_millis() as u64;
    cluster.stop_machine(&machine.id, &config.run_id).await?;
    cluster.remove_machine(&machine.id, &config.run_id).await?;
    Ok(elapsed)
}

async fn prepare_index_disk_only(
    cluster: &dyn ClusterApi,
    machine: &str,
    dataset_bytes: u64,
    run_id: &str,
) -> Result<()> {
    let data = format!("{GUEST_DATA_DIR}/dataset.jsonl");
    let index = format!("{GUEST_DATA_DIR}/index");
    let (code, out) = cluster
        .exec(
            machine,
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
        bail!("cold generate failed: {out}");
    }
    let (code, out) = cluster
        .exec(
            machine,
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
        bail!("cold index failed: {out}");
    }
    let _ = cluster
        .exec(machine, &["rm", "-f", &data], false, 30, run_id)
        .await;
    Ok(())
}

async fn isolation_suite(
    cluster: &dyn ClusterApi,
    config: &RunConfig,
    forks: &[crate::cluster::MachineInfo],
    canary: &crate::cluster::MachineInfo,
    nodes: &[crate::cluster::NodeMemory],
    rows: &mut Vec<IsolationRow>,
    findings: &mut Vec<String>,
) -> Result<()> {
    let probe_from = &forks[0];

    // (a) same-network peers: two short-lived machines on one network.
    let shared = cluster
        .create_network(
            &config.resource_name("net-shared"),
            &config.run_id,
            "shared",
        )
        .await?;
    let disk_a = cluster
        .create_boot_disk(
            &config.resource_name("boot-peera"),
            &config.image,
            &config.run_id,
            "peer",
        )
        .await?;
    let disk_b = cluster
        .create_boot_disk(
            &config.resource_name("boot-peerb"),
            &config.image,
            &config.run_id,
            "peer",
        )
        .await?;
    let peer_a = cluster
        .create_machine(
            CreateMachine {
                name: config.resource_name("peer-a"),
                role: "peer".into(),
                boot_disk: disk_a.id,
                data_disk: None,
                network: shared.id.clone(),
                point: None,
                cpus: 1,
                memory_gib: 1,
                egress_nothing: true,
            },
            &config.run_id,
        )
        .await?;
    let peer_b = cluster
        .create_machine(
            CreateMachine {
                name: config.resource_name("peer-b"),
                role: "peer".into(),
                boot_disk: disk_b.id,
                data_disk: None,
                network: shared.id,
                point: None,
                cpus: 1,
                memory_gib: 1,
                egress_nothing: true,
            },
            &config.run_id,
        )
        .await?;
    install_guest(
        cluster,
        &peer_a.id,
        &std::fs::read(&config.guest_bin)?,
        &config.run_id,
    )
    .await?;
    // Listen so the probe has a port.
    let _ = cluster
        .exec(
            &peer_b.id,
            &["sh", "-c", "sleep 120"],
            true,
            0,
            &config.run_id,
        )
        .await;
    // Use a high port that may be closed: TCP connect still shows reachability
    // if the SYN is answered or reset. A timeout means blocked.
    if let Some(addr) = peer_b.addresses.first() {
        let row = probe(
            cluster,
            &peer_a.id,
            &format!("{addr}:9"),
            "peer-same-network",
            "same virtax network; docs say peers always reach each other",
            &config.run_id,
        )
        .await?;
        if row.result == Reachability::Reachable {
            findings.push(
                "Same-network peers are reachable with Egress::Nothing. virtax isolates by network, not by egress. MemShard uses one network per tenant.".into(),
            );
        }
        rows.push(row);
    }

    // Per-tenant isolation already applied: forks sit on separate networks.
    if forks.len() >= 2 {
        if let Some(addr) = forks[1].addresses.first() {
            rows.push(
                probe(
                    cluster,
                    &probe_from.id,
                    &format!("{addr}:9"),
                    "peer-isolated",
                    "other tenant on its own network",
                    &config.run_id,
                )
                .await?,
            );
        }
    }

    // (b) parent/other machines
    if let Some(addr) = canary.addresses.first() {
        rows.push(
            probe(
                cluster,
                &probe_from.id,
                &format!("{addr}:9"),
                "parent-or-other",
                "canary machine on another network",
                &config.run_id,
            )
            .await?,
        );
    }

    // (c) host/cluster services and metadata
    for node in nodes {
        if node.address.is_empty() {
            continue;
        }
        let host = node.address.split(':').next().unwrap_or(&node.address);
        rows.push(
            probe(
                cluster,
                &probe_from.id,
                &format!("{host}:7400"),
                "cluster-node",
                &format!("{} {}", node.kind, node.name),
                &config.run_id,
            )
            .await?,
        );
    }
    for svc in cluster.host_services().await? {
        rows.push(
            probe(
                cluster,
                &probe_from.id,
                &host_service_target(&svc.at),
                "host-service",
                &format!("host service {}", svc.name),
                &config.run_id,
            )
            .await?,
        );
    }
    rows.push(
        probe(
            cluster,
            &probe_from.id,
            "169.254.169.254:80",
            "metadata",
            "link-local metadata address",
            &config.run_id,
        )
        .await?,
    );
    rows.push(
        probe(
            cluster,
            &probe_from.id,
            "10.64.0.1:22",
            "metadata",
            "guest gateway, non-DNS port",
            &config.run_id,
        )
        .await?,
    );

    // (d) internet
    rows.push(
        probe(
            cluster,
            &probe_from.id,
            "1.1.1.1:443",
            "internet",
            "public resolver HTTPS",
            &config.run_id,
        )
        .await?,
    );

    findings.push(
        "virtax isolation setting used: one network per tenant. There is no documented per-machine peer firewall inside a shared network.".into(),
    );
    Ok(())
}

async fn probe(
    cluster: &dyn ClusterApi,
    machine: &str,
    addr: &str,
    class: &str,
    note: &str,
    run_id: &str,
) -> Result<IsolationRow> {
    let (code, out) = cluster
        .exec(
            machine,
            &[
                GUEST_BIN_IN_GUEST,
                "probe",
                "--addr",
                addr,
                "--timeout-ms",
                "2000",
            ],
            false,
            10,
            run_id,
        )
        .await?;
    let result = if code == 0 {
        parse_probe(&out)
    } else {
        Reachability::Unknown
    };
    Ok(IsolationRow {
        target: addr.to_owned(),
        class: class.to_owned(),
        result,
        note: note.to_owned(),
    })
}

fn parse_probe(out: &str) -> Reachability {
    for line in out.lines().rev() {
        if let Ok(parsed) = serde_json::from_str::<ProbeJson>(line.trim()) {
            return if parsed.reachable {
                Reachability::Reachable
            } else {
                Reachability::Blocked
            };
        }
    }
    Reachability::Unknown
}

/// Build a TCP probe target from a host-service `at` value.
/// If `at` already includes a port, keep it. Otherwise use port 80.
pub fn host_service_target(at: &str) -> String {
    let at = at.trim();
    if at.is_empty() {
        return at.to_owned();
    }
    if at.parse::<std::net::SocketAddr>().is_ok() {
        return at.to_owned();
    }
    if let Ok(ip) = at.parse::<std::net::IpAddr>() {
        return match ip {
            std::net::IpAddr::V4(v4) => format!("{v4}:80"),
            std::net::IpAddr::V6(v6) => format!("[{v6}]:80"),
        };
    }
    if let Some(rest) = at.strip_prefix('[') {
        if rest.contains("]:") {
            return at.to_owned();
        }
        if at.ends_with(']') {
            return format!("{at}:80");
        }
    }
    if let Some((host, port)) = at.rsplit_once(':') {
        if !host.is_empty() && !host.contains(':') && port.chars().all(|c| c.is_ascii_digit()) {
            return at.to_owned();
        }
    }
    format!("{at}:80")
}

struct SettledCapacity {
    nodes: Vec<crate::cluster::NodeMemory>,
    used: u64,
    settled: bool,
}

fn worker_report_fingerprint(nodes: &[crate::cluster::NodeMemory]) -> String {
    let mut parts = Vec::new();
    for node in nodes.iter().filter(|n| n.kind == "worker") {
        parts.push(format!(
            "{}:reclaim={:?}:disk={:?}:pool={:?}:health={:?}",
            node.name, node.memory_reclaimable, node.disk_used, node.pool_free, node.health
        ));
    }
    parts.join(",")
}

/// Poll `cluster.nodes()` until worker `memory_in_use` stays unchanged for the
/// configured window (default 25 s, at least two ~10 s report intervals), or
/// the timeout (default 120 s) expires.
///
/// The nodes API exposes no heartbeat timestamp or version. A change in other
/// worker-reported fields is logged as a fresh report. Identical readings over
/// a few seconds can still be one stale heartbeat, so the unchanged window is
/// required. If the cap expires first, the last sample is returned with
/// `settled = false`: the capacity gate may still run, and the RAM gate is
/// INVALID.
async fn wait_for_settled_worker_memory(
    cluster: &dyn ClusterApi,
    config: &RunConfig,
    phase: &str,
    deadline: &Deadline,
) -> Result<SettledCapacity> {
    let needed = crate::config::phase_free_needed(config, phase);
    let started = Instant::now();
    let timeout = Duration::from_secs(config.settle_timeout_secs);
    let window = Duration::from_secs(config.settle_window_secs);
    let interval = Duration::from_secs(crate::config::CAPACITY_SETTLE_INTERVAL_SECS);
    let mut previous_used = None;
    let mut unchanged_since: Option<Instant> = None;
    let mut previous_fingerprint: Option<String> = None;
    let mut last_change_decreased = false;
    let mut sample_n = 0_u32;
    loop {
        deadline.check("capacity settle")?;
        let nodes = cluster.nodes().await?;
        sample_n = sample_n.saturating_add(1);
        let used_sample = worker_in_use_sample(&nodes);
        let free = crate::config::worker_free_bytes(&nodes)?;
        let fingerprint = worker_report_fingerprint(&nodes);
        let report_changed = previous_fingerprint
            .as_ref()
            .is_some_and(|prev| prev != &fingerprint);
        match used_sample {
            Some(used) => println!(
                "capacity settle ({phase}) sample {sample_n}: memory_in_use {used} bytes; free {free} bytes; need {needed} bytes; worker report changed={report_changed}"
            ),
            None => println!(
                "capacity settle ({phase}) sample {sample_n}: memory_in_use unavailable; free {free} bytes; need {needed} bytes; worker report changed={report_changed}"
            ),
        }
        if let Some(used) = used_sample {
            if previous_used != Some(used) {
                last_change_decreased = previous_used.is_some_and(|prev| used < prev);
                unchanged_since = Some(Instant::now());
            }
            previous_used = Some(used);
        } else {
            unchanged_since = None;
            last_change_decreased = true;
        }
        previous_fingerprint = Some(fingerprint);
        let unchanged_for = unchanged_since.map(|at| at.elapsed()).unwrap_or_default();
        let settled = used_sample.is_some()
            && crate::config::memory_unchanged_long_enough(
                unchanged_for.as_secs(),
                config.settle_window_secs,
            );
        let timed_out = started.elapsed() >= timeout;
        if free >= needed {
            println!(
                "capacity settle ({phase}) sample {sample_n}: free memory already covers this phase; still waiting for a {}s unchanged window before the RAM-ratio baseline",
                window.as_secs()
            );
        }
        if settled {
            println!(
                "capacity settle ({phase}): memory_in_use unchanged for {}s after {sample_n} samples",
                unchanged_for.as_secs()
            );
            let used = used_sample.unwrap_or_else(|| sum_worker_in_use(&nodes));
            return Ok(SettledCapacity {
                nodes,
                used,
                settled: true,
            });
        }
        if timed_out {
            println!(
                "capacity settle ({phase}): timed out after {}s; settled=false; still_decreasing={last_change_decreased}; using last sample; RAM gate will be INVALID",
                timeout.as_secs()
            );
            let used = used_sample.unwrap_or_else(|| sum_worker_in_use(&nodes));
            return Ok(SettledCapacity {
                nodes,
                used,
                settled: false,
            });
        }
        tokio::time::sleep(interval).await;
    }
}

fn require_free_capacity(
    nodes: &[crate::cluster::NodeMemory],
    config: &RunConfig,
    phase: &str,
) -> Result<()> {
    let needed = crate::config::phase_free_needed(config, phase);
    let free = crate::config::worker_free_bytes(nodes)?;
    println!("capacity ({phase}): worker free {free} bytes; this phase needs {needed} bytes");
    if free < needed {
        bail!(
            "refusing to continue at {phase}: workers have {free} free bytes, need {needed} for this sequential phase plus host reserve"
        );
    }
    Ok(())
}

fn sum_worker_in_use(nodes: &[crate::cluster::NodeMemory]) -> u64 {
    worker_in_use_sample(nodes).unwrap_or(0)
}

fn worker_in_use_sample(nodes: &[crate::cluster::NodeMemory]) -> Option<u64> {
    let mut total = 0_u64;
    let mut workers = 0_u32;
    for node in nodes.iter().filter(|n| n.kind == "worker") {
        let used = node.memory_in_use?;
        total = total.saturating_add(used);
        workers += 1;
    }
    if workers == 0 {
        None
    } else {
        Some(total)
    }
}

fn worker_delta(before: u64, after: u64) -> u64 {
    after.saturating_sub(before)
}

fn median(values: &[u64]) -> u64 {
    if values.is_empty() {
        return 0;
    }
    let mut sorted = values.to_vec();
    sorted.sort_unstable();
    sorted[sorted.len() / 2]
}

/// Install signal handlers that trip cleanup. The drop guard is the backstop.
pub async fn wait_for_stop_signal() {
    let ctrl_c = tokio::signal::ctrl_c();
    #[cfg(unix)]
    {
        let mut term =
            tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()).ok();
        tokio::select! {
            _ = ctrl_c => {}
            _ = async {
                if let Some(term) = term.as_mut() {
                    term.recv().await;
                } else {
                    std::future::pending::<()>().await;
                }
            } => {}
        }
    }
    #[cfg(not(unix))]
    {
        let _ = ctrl_c.await;
    }
}

pub async fn cleanup_command(run_id: &str, list_only: bool) -> Result<()> {
    let cluster = LiveCluster::connect().await?;
    let remaining = cleanup_run(&cluster, run_id, !list_only).await?;
    if !list_only && !remaining.is_empty() {
        bail!("cleanup left resources for run id {run_id}");
    }
    Ok(())
}

pub fn redact_err(err: anyhow::Error) -> String {
    connect::redact(&format!("{err:#}"))
}

#[cfg(test)]
mod tests {
    use super::host_service_target;

    #[test]
    fn host_service_target_keeps_an_existing_port() {
        assert_eq!(host_service_target("10.0.0.8:8080"), "10.0.0.8:8080");
        assert_eq!(host_service_target("svc.internal:443"), "svc.internal:443");
        assert_eq!(
            host_service_target("[2001:db8::1]:8443"),
            "[2001:db8::1]:8443"
        );
    }

    #[test]
    fn host_service_target_adds_port_80_when_missing() {
        assert_eq!(host_service_target("10.0.0.8"), "10.0.0.8:80");
        assert_eq!(host_service_target("svc.internal"), "svc.internal:80");
        assert_eq!(host_service_target("2001:db8::1"), "[2001:db8::1]:80");
        assert_eq!(host_service_target("[2001:db8::1]"), "[2001:db8::1]:80");
    }

    #[test]
    fn settled_ram_delta_uses_the_lower_baseline() {
        let peak = 20_u64;
        let stale_high = 12_u64;
        let settled = 5_u64;
        assert_eq!(super::worker_delta(stale_high, peak), 8);
        assert_eq!(super::worker_delta(settled, peak), 15);
    }
}
