//! One warm session RAM-ratio sweep across tenant counts.

use std::fs;
use std::sync::Arc;
use std::time::Instant;

use anyhow::{bail, Context, Result};
use memshard_killtest::cleanup::{cleanup_run, CleanupGuard};
use memshard_killtest::cluster::ClusterApi;
use memshard_killtest::config::{self, validate_run_id};
use memshard_killtest::live::LiveCluster;
use serde::Serialize;

use crate::cli::{Cli, Command};
use crate::guest;
use crate::measure;
use crate::ops::start_tenant;
use crate::state::GenerationState;

const GIB: u64 = 1024 * 1024 * 1024;

#[derive(Debug, Clone, Serialize)]
pub struct SweepRow {
    pub tenants: u16,
    pub host_memory_in_use: u64,
    pub baseline_bytes: u64,
    pub net_bytes: u64,
    pub one_loaded_vm_bytes: u64,
    pub ratio_vs_one_loaded_vm: f64,
    pub nominal_promised_bytes: u64,
    pub memory_sample_count: u32,
    pub memory_sample_min: u64,
    pub memory_sample_max: u64,
    pub first_query_max_ms: u64,
    pub p50_us: u64,
    pub p99_us: u64,
    pub errors: u64,
}

#[derive(Debug, Clone, Serialize)]
pub struct SweepReport {
    pub max_tenants_reached: u16,
    pub refusal_reason: Option<String>,
    pub baseline_bytes: u64,
    pub one_loaded_vm_bytes: u64,
    pub rows: Vec<SweepRow>,
}

pub fn parse_sweep(raw: &str) -> Result<Vec<u16>> {
    let mut counts = Vec::new();
    for part in raw.split(',') {
        let part = part.trim();
        if part.is_empty() {
            continue;
        }
        let n: u16 = part
            .parse()
            .with_context(|| format!("invalid sweep tenant count {part}"))?;
        if n < 2 {
            bail!("sweep tenant counts must be at least 2");
        }
        counts.push(n);
    }
    if counts.is_empty() {
        bail!("--sweep needs at least one tenant count");
    }
    counts.sort_unstable();
    counts.dedup();
    Ok(counts)
}

pub fn is_capacity_error(msg: &str) -> bool {
    let lower = msg.to_lowercase();
    lower.contains("refusing")
        || lower.contains("capacity")
        || lower.contains("overcommit")
        || lower.contains("insufficient")
        || lower.contains("no space")
        || lower.contains("quota")
        || lower.contains("limit")
        || lower.contains("no worker has room")
        || lower.contains("lacks memory")
}

pub fn net_and_ratio(host: u64, baseline: u64, loaded_vm: u64) -> (u64, f64) {
    let net = host.saturating_sub(baseline);
    let ratio = net as f64 / loaded_vm.max(1) as f64;
    (net, ratio)
}

pub fn nominal_promised_bytes(tenants: u16, memory_gib: u64) -> u64 {
    u64::from(tenants)
        .saturating_mul(memory_gib)
        .saturating_mul(GIB)
}

pub async fn run(cli: &Cli) -> Result<()> {
    let Command::Bench {
        dataset_gib,
        memory_gib,
        load_secs,
        keep,
        sweep,
        sweep_out,
        ..
    } = &cli.command
    else {
        unreachable!()
    };
    let counts = parse_sweep(sweep.as_deref().unwrap_or(""))?;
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
        *dataset_gib,
        *memory_gib,
        *load_secs,
        &counts,
        sweep_out,
    )
    .await;
    if *keep && result.is_ok() {
        guard.disarm();
        return result;
    }
    match cleanup_run(cluster.as_ref(), &run_id, true).await {
        Ok(remaining) if remaining.is_empty() => {
            guard.disarm();
            result
        }
        Ok(_) => bail!("sweep cleanup left resources for run id {run_id}"),
        Err(err) => Err(err),
    }
}

#[allow(clippy::too_many_arguments)]
async fn run_inner(
    cluster: Arc<LiveCluster>,
    cli: &Cli,
    run_id: &str,
    dataset_gib: f64,
    memory_gib: u64,
    load_secs: u64,
    counts: &[u16],
    sweep_out: &std::path::Path,
) -> Result<()> {
    let mut report = SweepReport {
        max_tenants_reached: 0,
        refusal_reason: None,
        baseline_bytes: 0,
        one_loaded_vm_bytes: 0,
        rows: Vec::new(),
    };
    let outcome = collect_sweep(
        cluster,
        cli,
        run_id,
        dataset_gib,
        memory_gib,
        load_secs,
        counts,
        &mut report,
    )
    .await;
    let write = write_results(sweep_out, &report);
    match (outcome, write) {
        (Ok(()), Ok(())) => Ok(()),
        (Err(err), Ok(())) => Err(err),
        (Ok(()), Err(err)) => Err(err),
        (Err(err), Err(write_err)) => {
            Err(err.context(format!("also failed to write sweep results: {write_err}")))
        }
    }
}

#[allow(clippy::too_many_arguments)]
async fn collect_sweep(
    cluster: Arc<LiveCluster>,
    cli: &Cli,
    run_id: &str,
    dataset_gib: f64,
    memory_gib: u64,
    load_secs: u64,
    counts: &[u16],
    report: &mut SweepReport,
) -> Result<()> {
    // Baseline is worker memory_in_use before the loaded VM exists.
    // Bench samples the same virtax nodes() API; host /proc/meminfo is omitted.
    let baseline = sample_host(cluster.as_ref(), "baseline-before-loaded-vm").await?;
    report.baseline_bytes = baseline;
    println!("sweep baseline before loaded VM: memory_in_use {baseline}");

    let mut build_cli = cli.clone();
    build_cli.run_id = Some(run_id.to_owned());
    build_cli.command = Command::Index {
        command: crate::cli::IndexCommand::Build {
            dataset_gib,
            memory_gib,
            cpus: 2,
            image: config::DEFAULT_IMAGE.into(),
        },
    };
    crate::ops::index_build(&build_cli).await?;
    let mut state = GenerationState::load(&cli.state_dir)?;
    let loaded_vm = if state.loaded_vm_bytes > 0 {
        state.loaded_vm_bytes
    } else {
        state.loaded_rss_kb.saturating_mul(1024).max(1)
    };
    report.one_loaded_vm_bytes = loaded_vm;
    let max = *counts.iter().max().unwrap_or(&2);
    let mut first_query_max = 0_u64;
    for n in 1..=max {
        let name = format!("t{}", n - 1);
        if let Err(err) = measure::require_capacity(
            cluster.as_ref(),
            state.memory_gib,
            &format!("tenant {name}"),
        )
        .await
        {
            let msg = err.to_string();
            if is_capacity_error(&msg) {
                record_capacity_stop(report, n, &msg);
                break;
            }
            state.save(&cli.state_dir)?;
            return Err(err);
        }
        match start_tenant(cluster.as_ref(), &state, &name, &name, cli.warm_health_secs).await {
            Ok(record) => {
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
                first_query_max = first_query_max.max(q0.elapsed().as_millis() as u64);
                state.tenants.insert(name, record);
                report.max_tenants_reached = n;
            }
            Err(err) => {
                let msg = err.to_string();
                if is_capacity_error(&msg) {
                    record_capacity_stop(report, n, &msg);
                    break;
                }
                state.save(&cli.state_dir)?;
                return Err(err);
            }
        }
        if counts.contains(&n) {
            let row = measure_point(
                cluster.clone(),
                &state,
                n,
                load_secs.max(1),
                baseline,
                loaded_vm,
                memory_gib,
                first_query_max,
            )
            .await?;
            println!(
                "sweep tenants={} host_memory_in_use={} baseline={} net={} ratio={:.3} nominal={} samples={} min={} max={} first_query_max={} p50={} p99={} errors={}",
                row.tenants,
                row.host_memory_in_use,
                row.baseline_bytes,
                row.net_bytes,
                row.ratio_vs_one_loaded_vm,
                row.nominal_promised_bytes,
                row.memory_sample_count,
                row.memory_sample_min,
                row.memory_sample_max,
                row.first_query_max_ms,
                row.p50_us,
                row.p99_us,
                row.errors
            );
            report.rows.push(row);
        }
    }
    state.save(&cli.state_dir)?;
    if let Some(msg) = &report.refusal_reason {
        println!("{msg}");
    }
    Ok(())
}

fn record_capacity_stop(report: &mut SweepReport, attempted: u16, msg: &str) {
    let reached = attempted.saturating_sub(1);
    report.max_tenants_reached = report.max_tenants_reached.max(reached);
    let text = format!(
        "sweep stopped: virtax refused capacity at {attempted} tenants after reaching {}: {msg}",
        report.max_tenants_reached
    );
    report.refusal_reason = Some(text);
}

async fn sample_host(cluster: &dyn ClusterApi, label: &str) -> Result<u64> {
    let nodes = cluster.nodes().await?;
    let used = measure::sum_used(&nodes);
    for node in nodes.iter().filter(|n| n.kind == "worker") {
        println!(
            "sweep sample {label}: worker {} memory_in_use={:?} memory_given={:?} memory_total={:?}",
            node.name, node.memory_in_use, node.memory_given, node.memory_total
        );
    }
    if measure::sample_used(&nodes).is_none() {
        println!("sweep sample {label}: worker memory_in_use missing");
    }
    Ok(used)
}

#[allow(clippy::too_many_arguments)]
async fn measure_point(
    cluster: Arc<LiveCluster>,
    state: &GenerationState,
    tenants: u16,
    load_secs: u64,
    baseline: u64,
    loaded_vm: u64,
    memory_gib: u64,
    first_query_max_ms: u64,
) -> Result<SweepRow> {
    let duration = load_secs.to_string();
    let timeout = load_secs.saturating_add(30);
    let mut p50 = 0;
    let mut p99 = 0;
    let mut errors = 0;
    let mut samples = Vec::new();
    let first = sample_host(cluster.as_ref(), &format!("tenants-{tenants}-start")).await?;
    samples.push(first);
    let mut peak = first;
    let mut tasks = tokio::task::JoinSet::new();
    for tenant in state.tenants.values() {
        let cluster = cluster.clone();
        let id = tenant.machine_id.clone();
        let run_id = state.run_id.clone();
        let duration = duration.clone();
        tasks.spawn(async move {
            cluster
                .exec(
                    &id,
                    &[
                        memshard_killtest::config::GUEST_BIN_IN_GUEST,
                        "workload",
                        "--addr",
                        "127.0.0.1:18080",
                        "--duration-secs",
                        &duration,
                    ],
                    false,
                    timeout,
                    &run_id,
                )
                .await
        });
    }
    let started = Instant::now();
    while started.elapsed().as_secs() < load_secs {
        let used = sample_host(cluster.as_ref(), &format!("tenants-{tenants}-load")).await?;
        samples.push(used);
        peak = peak.max(used);
        tokio::time::sleep(std::time::Duration::from_millis(500)).await;
    }
    while let Some(joined) = tasks.join_next().await {
        match joined {
            Ok(Ok((0, out))) => {
                #[derive(serde::Deserialize)]
                struct Bits {
                    errors: u64,
                    p50_us: u64,
                    p99_us: u64,
                }
                if let Ok(bits) = serde_json::from_str::<Bits>(out.trim()) {
                    errors += bits.errors;
                    p50 = p50.max(bits.p50_us);
                    p99 = p99.max(bits.p99_us);
                } else {
                    errors += 1;
                }
            }
            _ => errors += 1,
        }
    }
    let after = sample_host(cluster.as_ref(), &format!("tenants-{tenants}-after")).await?;
    samples.push(after);
    peak = peak.max(after);
    let sample_min = samples.iter().copied().min().unwrap_or(0);
    let sample_max = samples.iter().copied().max().unwrap_or(0);
    if sample_min == sample_max {
        println!(
            "sweep tenants={tenants}: virtax reported identical memory_in_use {sample_min} on {} fresh nodes() calls",
            samples.len()
        );
    } else {
        println!(
            "sweep tenants={tenants}: memory_in_use moved from {sample_min} to {sample_max} across {} fresh nodes() calls",
            samples.len()
        );
    }
    let host = peak;
    let (net, ratio) = net_and_ratio(host, baseline, loaded_vm);
    Ok(SweepRow {
        tenants,
        host_memory_in_use: host,
        baseline_bytes: baseline,
        net_bytes: net,
        one_loaded_vm_bytes: loaded_vm,
        ratio_vs_one_loaded_vm: ratio,
        nominal_promised_bytes: nominal_promised_bytes(tenants, memory_gib),
        memory_sample_count: samples.len() as u32,
        memory_sample_min: sample_min,
        memory_sample_max: sample_max,
        first_query_max_ms,
        p50_us: p50,
        p99_us: p99,
        errors,
    })
}

pub fn write_results(json_path: &std::path::Path, report: &SweepReport) -> Result<()> {
    if let Some(parent) = json_path.parent() {
        if !parent.as_os_str().is_empty() {
            fs::create_dir_all(parent)?;
        }
    }
    fs::write(json_path, serde_json::to_vec_pretty(report)?)?;
    let csv_path = json_path.with_extension("csv");
    let mut csv = String::from(
        "tenants,host_memory_in_use,baseline_bytes,net_bytes,one_loaded_vm_bytes,ratio_vs_one_loaded_vm,nominal_promised_bytes,memory_sample_count,memory_sample_min,memory_sample_max,first_query_max_ms,p50_us,p99_us,errors\n",
    );
    for row in &report.rows {
        csv.push_str(&format!(
            "{},{},{},{},{},{:.6},{},{},{},{},{},{},{},{}\n",
            row.tenants,
            row.host_memory_in_use,
            row.baseline_bytes,
            row.net_bytes,
            row.one_loaded_vm_bytes,
            row.ratio_vs_one_loaded_vm,
            row.nominal_promised_bytes,
            row.memory_sample_count,
            row.memory_sample_min,
            row.memory_sample_max,
            row.first_query_max_ms,
            row.p50_us,
            row.p99_us,
            row.errors
        ));
    }
    fs::write(&csv_path, csv)?;
    println!(
        "wrote {} and {} (max_tenants_reached={} refusal={})",
        json_path.display(),
        csv_path.display(),
        report.max_tenants_reached,
        report.refusal_reason.as_deref().unwrap_or("-")
    );
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_sweep_accepts_large_counts() {
        assert_eq!(parse_sweep("2,4,8,12,16").unwrap(), vec![2, 4, 8, 12, 16]);
        assert_eq!(parse_sweep("32,64,96").unwrap(), vec![32, 64, 96]);
        assert!(parse_sweep("1,2").is_err());
        assert!(parse_sweep("").is_err());
    }

    #[test]
    fn capacity_errors_are_recognised() {
        assert!(is_capacity_error(
            "refusing tenant t8: workers have 1 free bytes, need 2"
        ));
        assert!(is_capacity_error("overcommit admission refused"));
        assert!(is_capacity_error(
            "no worker has room for the machine (why every worker lacks memory it may still give: worker-a 1 GiB)"
        ));
        assert!(is_capacity_error(
            "worker-a lacks memory with its put-away file: need 2 GiB"
        ));
        assert!(is_capacity_error("NO WORKER HAS ROOM for the machine"));
        assert!(!is_capacity_error("query failed: timeout"));
    }

    #[test]
    fn ratio_uses_net_over_one_loaded_vm() {
        let (net, ratio) = net_and_ratio(500, 100, 200);
        assert_eq!(net, 400);
        assert!((ratio - 2.0).abs() < f64::EPSILON);
        let (zero, zero_ratio) = net_and_ratio(50, 100, 200);
        assert_eq!(zero, 0);
        assert_eq!(zero_ratio, 0.0);
        assert_eq!(nominal_promised_bytes(4, 1), 4 * GIB);
    }

    #[test]
    fn sweep_writes_json_and_csv() {
        let dir = tempfile::tempdir().unwrap();
        let json = dir.path().join("sweep.json");
        write_results(
            &json,
            &SweepReport {
                max_tenants_reached: 4,
                refusal_reason: Some("no worker has room".into()),
                baseline_bytes: 50,
                one_loaded_vm_bytes: 80,
                rows: vec![SweepRow {
                    tenants: 4,
                    host_memory_in_use: 150,
                    baseline_bytes: 50,
                    net_bytes: 100,
                    one_loaded_vm_bytes: 80,
                    ratio_vs_one_loaded_vm: 1.25,
                    nominal_promised_bytes: 4 * GIB,
                    memory_sample_count: 3,
                    memory_sample_min: 140,
                    memory_sample_max: 150,
                    first_query_max_ms: 12,
                    p50_us: 1000,
                    p99_us: 2000,
                    errors: 0,
                }],
            },
        )
        .unwrap();
        let raw = fs::read_to_string(&json).unwrap();
        assert!(raw.contains("\"tenants\": 4"));
        assert!(raw.contains("\"max_tenants_reached\": 4"));
        assert!(raw.contains("\"net_bytes\": 100"));
        let csv = fs::read_to_string(json.with_extension("csv")).unwrap();
        assert!(csv.contains("tenants,host_memory_in_use,baseline_bytes,net_bytes"));
        assert!(csv.contains("4,150,50,100,80,1.250000,"));
    }

    #[test]
    fn empty_capacity_stop_still_writes_rows() {
        let dir = tempfile::tempdir().unwrap();
        let json = dir.path().join("sweep.json");
        write_results(
            &json,
            &SweepReport {
                max_tenants_reached: 0,
                refusal_reason: Some("lacks memory".into()),
                baseline_bytes: 10,
                one_loaded_vm_bytes: 0,
                rows: vec![],
            },
        )
        .unwrap();
        let raw = fs::read_to_string(&json).unwrap();
        assert!(raw.contains("\"rows\": []"));
        assert!(raw.contains("lacks memory"));
        let csv = fs::read_to_string(json.with_extension("csv")).unwrap();
        assert!(csv.starts_with("tenants,host_memory_in_use"));
    }
}
