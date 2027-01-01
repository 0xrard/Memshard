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
use crate::ops::start_tenant;
use crate::state::GenerationState;

pub async fn run(cli: &Cli) -> Result<()> {
    let Command::Bench {
        tenants,
        dataset_gib,
        memory_gib,
        load_secs,
        keep,
        private_docs_mib,
        sweep,
        sweep_out,
    } = &cli.command
    else {
        unreachable!()
    };
    if sweep.is_some() {
        return crate::sweep::run(cli).await;
    }
    if *tenants < 2 || *tenants > 8 {
        bail!("--tenants must be between 2 and 8");
    }
    let _ = sweep_out;
    let run_id = match &cli.run_id {
        Some(id) => validate_run_id(id)?,
        None => config::new_run_id(),
    };
    println!("run id: {run_id}");
    let cluster = Arc::new(LiveCluster::connect().await?);
    let guard = CleanupGuard::new(run_id.clone(), cluster.clone());
    let result = run_inner(
        cluster.clone(),
        BenchSpec {
            cli,
            run_id: &run_id,
            tenants: *tenants,
            dataset_gib: *dataset_gib,
            memory_gib: *memory_gib,
            load_secs: *load_secs,
            private_docs_mib: *private_docs_mib,
        },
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

struct BenchSpec<'a> {
    cli: &'a Cli,
    run_id: &'a str,
    tenants: u8,
    dataset_gib: f64,
    memory_gib: u64,
    load_secs: u64,
    private_docs_mib: u64,
}

async fn run_inner(cluster: Arc<LiveCluster>, spec: BenchSpec<'_>) -> Result<()> {
    let cli = spec.cli;
    let run_id = spec.run_id;
    let tenants = spec.tenants;
    let dataset_gib = spec.dataset_gib;
    let memory_gib = spec.memory_gib;
    let load_secs = spec.load_secs;
    let private_docs_mib = spec.private_docs_mib;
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

    let fair_cold_ms = fair_cold(cluster.as_ref(), &state, cli.cold_health_secs).await?;
    let scratch_cold_ms =
        scratch_cold(cluster.as_ref(), &state, &guest_bytes, dataset_bytes).await?;

    let (settled, baseline_settled) = measure::settle_used(cluster.as_ref()).await?;

    let mut started = Vec::new();
    let mut first_query = Vec::new();
    let mut dirty_samples = Vec::new();
    for i in 0..tenants {
        let name = format!("t{i}");
        let t0 = Instant::now();
        let record =
            start_tenant(cluster.as_ref(), &state, &name, &name, cli.warm_health_secs).await?;
        started.push(t0.elapsed().as_millis() as u64);
        let dirty_before =
            guest::private_dirty_kb(cluster.as_ref(), &record.machine_id, run_id).await?;
        let q0 = Instant::now();
        guest::query_once(
            cluster.as_ref(),
            &record.machine_id,
            "alpha",
            10,
            run_id,
            cli.warm_health_secs,
        )
        .await?;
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
    if private_docs_mib > 0 {
        private_phase(cluster, cli, &mut state, private_docs_mib).await?;
    }
    Ok(())
}

async fn private_phase(
    cluster: Arc<LiveCluster>,
    cli: &Cli,
    state: &mut GenerationState,
    private_docs_mib: u64,
) -> Result<()> {
    use crate::http;
    use crate::overlay;
    use crate::token;

    let bytes = private_docs_mib.saturating_mul(1024 * 1024);
    let names: Vec<String> = state.tenants.keys().cloned().collect();
    let probe = state.tenants.get(&names[0]).unwrap().clone();
    let host_before_touch = measure::sum_used(&cluster.nodes().await?);
    let touch_bytes = 64 * 1024 * 1024;
    let touch_cluster = cluster.clone();
    let touch_machine = probe.machine_id.clone();
    let touch_run = state.run_id.clone();
    let touch_task = tokio::spawn(async move {
        touch_cluster
            .exec(
                &touch_machine,
                &[
                    memshard_killtest::config::GUEST_BIN_IN_GUEST,
                    "touch-mem",
                    "--bytes",
                    &touch_bytes.to_string(),
                    "--hold-ms",
                    "15000",
                ],
                false,
                25,
                &touch_run,
            )
            .await
    });
    let mut host_during_touch = host_before_touch;
    let sample_until = Instant::now() + Duration::from_secs(15);
    while Instant::now() < sample_until {
        tokio::time::sleep(Duration::from_millis(500)).await;
        let now = measure::sum_used(&cluster.nodes().await?);
        if now > host_during_touch {
            host_during_touch = now;
        }
        if touch_task.is_finished() {
            break;
        }
    }
    let (touch_code, touch_out) = touch_task.await.context("touch-mem task")??;
    if touch_code != 0 {
        bail!("touch-mem failed: {touch_out}");
    }
    #[derive(serde::Deserialize)]
    struct Touch {
        private_dirty_kb: u64,
        rss_kb: u64,
    }
    let touch: Touch = serde_json::from_str(touch_out.lines().next().unwrap_or(touch_out.trim()))
        .context("parse touch-mem")?;
    let host_touch_delta = host_during_touch.saturating_sub(host_before_touch);

    let before_host = measure::sum_used(&cluster.nodes().await?);
    print_guest_mem(
        cluster.as_ref(),
        &probe.machine_id,
        &state.run_id,
        "before ingest",
    )
    .await;
    let mut tokens = std::collections::BTreeMap::new();
    let started = Instant::now();
    let mut ingested_bytes = 0_u64;
    let mut first_chunk_reported = false;
    for tenant in state.tenants.values_mut() {
        let secret = format!("privsecret{}", tenant.name);
        let (jsonl, _) = overlay::synthetic_private_jsonl(&tenant.name, &secret, bytes);
        ingested_bytes = ingested_bytes.saturating_add(jsonl.len() as u64);
        if !first_chunk_reported {
            let chunks = overlay::chunk_jsonl(jsonl.as_bytes(), overlay::INGEST_BATCH_BYTES);
            if let Some(first) = chunks.first() {
                overlay::ingest_bytes(
                    cluster.as_ref(),
                    &tenant.machine_id,
                    first,
                    &state.run_id,
                    cli.warm_health_secs,
                )
                .await?;
                print_guest_mem(
                    cluster.as_ref(),
                    &tenant.machine_id,
                    &state.run_id,
                    "after first chunk",
                )
                .await;
            }
            if chunks.len() > 1 {
                let rest: Vec<u8> = chunks.into_iter().skip(1).flatten().collect();
                overlay::ingest_bytes(
                    cluster.as_ref(),
                    &tenant.machine_id,
                    &rest,
                    &state.run_id,
                    cli.warm_health_secs,
                )
                .await?;
            }
            first_chunk_reported = true;
            let export = overlay::export_private(
                cluster.as_ref(),
                &tenant.machine_id,
                &state.run_id,
                cli.warm_health_secs,
            )
            .await?;
            tenant.private_docs = export.count;
        } else {
            let export = overlay::ingest_bytes(
                cluster.as_ref(),
                &tenant.machine_id,
                jsonl.as_bytes(),
                &state.run_id,
                cli.warm_health_secs,
            )
            .await?;
            tenant.private_docs = export.count;
        }
        let plaintext = token::mint()?;
        tenant.token_hash = token::hash_token(&plaintext);
        tokens.insert(tenant.name.clone(), (plaintext, secret));
    }
    state.save(&cli.state_dir)?;
    print_guest_mem(
        cluster.as_ref(),
        &probe.machine_id,
        &state.run_id,
        "after all chunks",
    )
    .await;
    let ingest_ms = started.elapsed().as_millis().max(1) as u64;
    let ingest_bps = ingested_bytes.saturating_mul(1000) / ingest_ms;
    let (after_host, settled) = measure::short_settle(cluster.as_ref()).await?;
    print_guest_mem(
        cluster.as_ref(),
        &probe.machine_id,
        &state.run_id,
        "after settle",
    )
    .await;
    let host_growth = after_host.saturating_sub(before_host);
    let tenants_n = state.tenants.len().max(1) as u64;
    let per_tenant_private = ingested_bytes / tenants_n;
    let per_tenant_host = host_growth / tenants_n;
    let overhead_ratio = if ingested_bytes == 0 {
        0.0
    } else {
        host_growth as f64 / ingested_bytes as f64
    };

    let a = names[0].clone();
    let b = names[1].clone();
    let secret_a = tokens.get(&a).unwrap().1.clone();
    let b_hits = guest::query_once(
        cluster.as_ref(),
        &state.tenants.get(&b).unwrap().machine_id,
        &secret_a,
        10,
        &state.run_id,
        cli.warm_health_secs,
    )
    .await?;
    let isolated = b_hits.contains("\"hits\":0");

    let listen = "127.0.0.1:18082";
    let mut child = spawn_auth_router(cli, listen)?;
    wait_router(listen).await?;
    let token_a = tokens.get(&a).unwrap().0.clone();
    let token_b = tokens.get(&b).unwrap().0.clone();
    let (ok_a, _) = http::request(
        listen,
        "GET",
        &format!("/t/{a}/query?q=alpha&n=3"),
        Some(&token_a),
        None,
    )?;
    let (cross, _) = http::request(
        listen,
        "GET",
        &format!("/t/{a}/query?q=alpha&n=3"),
        Some(&token_b),
        None,
    )?;
    let (missing, _) = http::request(
        listen,
        "GET",
        &format!("/t/{a}/query?q=alpha&n=3"),
        None,
        None,
    )?;
    let (tenants_no_auth, _) = http::request(listen, "GET", "/tenants", None, None)?;
    let (health_no_auth, _) = http::request(listen, "GET", &format!("/t/{a}/health"), None, None)?;
    let _ = child.kill();
    let _ = child.wait();
    let token_ok = ok_a == 200
        && cross == 403
        && missing == 401
        && tenants_no_auth == 401
        && health_no_auth == 401;

    println!("MemShard private docs bench");
    println!("  private_docs_mib:        {private_docs_mib}");
    println!("  ingest bytes:            {ingested_bytes}");
    println!("  ingest throughput:       {ingest_bps} bytes/s");
    println!("  host memory_in_use before private ingest: {before_host} bytes");
    println!("  host memory_in_use after settle:          {after_host} bytes");
    println!("  settle unchanged:        {settled}");
    println!("  host memory_in_use rise: {host_growth} bytes");
    println!("  private data size:       {ingested_bytes} bytes");
    println!("  private bytes / tenant:  {per_tenant_private}");
    println!("  host delta / tenant:     {per_tenant_host} bytes");
    println!("  host delta / private bytes: {overhead_ratio:.3}");
    println!(
        "  isolation secret:        {}",
        if isolated { "PASS" } else { "FAIL" }
    );
    println!(
        "  token isolation:         {}",
        if token_ok { "PASS" } else { "FAIL" }
    );
    println!("  host-vs-guest touch:     {touch_bytes} bytes");
    println!("  guest helper rss:        {} KiB", touch.rss_kb);
    println!("  guest helper dirty:      {} KiB", touch.private_dirty_kb);
    println!("  host memory_in_use rise: {host_touch_delta} bytes");
    if !isolated || !token_ok {
        bail!("private bench isolation failed");
    }
    Ok(())
}

async fn print_guest_mem(cluster: &dyn ClusterApi, machine: &str, run_id: &str, label: &str) {
    match cluster
        .exec(
            machine,
            &[memshard_killtest::config::GUEST_BIN_IN_GUEST, "mem-report"],
            false,
            15,
            run_id,
        )
        .await
    {
        Ok((0, out)) => println!("  guest mem {label}: {}", out.trim()),
        Ok((code, out)) => println!("  guest mem {label}: exit {code} {out}"),
        Err(err) => println!("  guest mem {label}: {err}"),
    }
}

fn spawn_auth_router(cli: &Cli, listen: &str) -> Result<std::process::Child> {
    let exe = std::env::current_exe().context("current exe")?;
    let mut cmd = std::process::Command::new(exe);
    cmd.arg("--state-dir").arg(&cli.state_dir);
    cmd.arg("--warm-health-secs")
        .arg(cli.warm_health_secs.to_string());
    cmd.arg("serve")
        .arg("--listen")
        .arg(listen)
        .arg("--idle-secs")
        .arg("0")
        .stdin(std::process::Stdio::null())
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null());
    cmd.spawn().context("start auth router")
}

async fn wait_router(listen: &str) -> Result<()> {
    for _ in 0..40 {
        if crate::http::request(listen, "GET", "/health", None, None)
            .map(|(code, _)| code == 200)
            .unwrap_or(false)
        {
            return Ok(());
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    bail!("auth router did not become ready")
}

async fn fair_cold(
    cluster: &dyn ClusterApi,
    state: &GenerationState,
    cold_health_secs: u64,
) -> Result<u64> {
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
    let cold = guest::health_timeout_secs(
        guest::HealthKind::Cold,
        cold_health_secs,
        guest::DEFAULT_WARM_HEALTH_SECS,
    );
    guest::wait_health(cluster, &machine.id, run_id, cold).await?;
    guest::query_once(cluster, &machine.id, "alpha", 10, run_id, cold).await?;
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
