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

#[derive(Debug, Clone, Serialize)]
pub struct SweepRow {
    pub tenants: u16,
    pub host_memory_in_use: u64,
    pub ratio_vs_one_loaded_vm: f64,
    pub first_query_max_ms: u64,
    pub p50_us: u64,
    pub p99_us: u64,
    pub errors: u64,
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
    let (settled, _) = measure::settle_used(cluster.as_ref()).await?;
    let mut rows = Vec::new();
    let mut stopped = None;
    let max = *counts.iter().max().unwrap_or(&2);
    let mut first_query_max = 0_u64;
    for n in 1..=max {
        let name = format!("t{}", n - 1);
        if let Err(err) =
            measure::require_capacity(cluster.as_ref(), state.memory_gib, &format!("tenant {name}"))
                .await
        {
            let msg = err.to_string();
            if is_capacity_error(&msg) {
                stopped = Some(format!(
                    "sweep stopped: virtax refused capacity at {n} tenants: {msg}"
                ));
                break;
            }
            return Err(err);
        }
        match start_tenant(
            cluster.as_ref(),
            &state,
            &name,
            &name,
            cli.warm_health_secs,
        )
        .await
        {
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
            }
            Err(err) => {
                let msg = err.to_string();
                if is_capacity_error(&msg) {
                    stopped = Some(format!(
                        "sweep stopped: virtax refused capacity at {n} tenants: {msg}"
                    ));
                    break;
                }
                return Err(err);
            }
        }
        if counts.contains(&n) {
            let row = measure_point(
                cluster.clone(),
                &state,
                n,
                load_secs.max(1),
                settled,
                loaded_vm,
                first_query_max,
            )
            .await?;
            println!(
                "sweep tenants={} host_memory_in_use={} ratio={:.3} first_query_max={} p50={} p99={} errors={}",
                row.tenants,
                row.host_memory_in_use,
                row.ratio_vs_one_loaded_vm,
                row.first_query_max_ms,
                row.p50_us,
                row.p99_us,
                row.errors
            );
            rows.push(row);
        }
    }
    state.save(&cli.state_dir)?;
    write_results(sweep_out, &rows)?;
    if let Some(msg) = stopped {
        println!("{msg}");
        if rows.is_empty() {
            bail!("{msg}");
        }
        return Ok(());
    }
    Ok(())
}

async fn measure_point(
    cluster: Arc<LiveCluster>,
    state: &GenerationState,
    tenants: u16,
    load_secs: u64,
    settled: u64,
    loaded_vm: u64,
    first_query_max_ms: u64,
) -> Result<SweepRow> {
    let duration = load_secs.to_string();
    let timeout = load_secs.saturating_add(30);
    let mut p50 = 0;
    let mut p99 = 0;
    let mut errors = 0;
    let mut peak = measure::sum_used(&cluster.nodes().await?);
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
        peak = peak.max(measure::sum_used(&cluster.nodes().await?));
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
    peak = peak.max(measure::sum_used(&cluster.nodes().await?));
    let host = peak;
    let used = host.saturating_sub(settled).max(host);
    let ratio = used as f64 / loaded_vm.max(1) as f64;
    Ok(SweepRow {
        tenants,
        host_memory_in_use: host,
        ratio_vs_one_loaded_vm: ratio,
        first_query_max_ms,
        p50_us: p50,
        p99_us: p99,
        errors,
    })
}

pub fn write_results(json_path: &std::path::Path, rows: &[SweepRow]) -> Result<()> {
    if let Some(parent) = json_path.parent() {
        if !parent.as_os_str().is_empty() {
            fs::create_dir_all(parent)?;
        }
    }
    fs::write(json_path, serde_json::to_vec_pretty(rows)?)?;
    let csv_path = json_path.with_extension("csv");
    let mut csv = String::from(
        "tenants,host_memory_in_use,ratio_vs_one_loaded_vm,first_query_max_ms,p50_us,p99_us,errors\n",
    );
    for row in rows {
        csv.push_str(&format!(
            "{},{},{:.6},{},{},{},{}\n",
            row.tenants,
            row.host_memory_in_use,
            row.ratio_vs_one_loaded_vm,
            row.first_query_max_ms,
            row.p50_us,
            row.p99_us,
            row.errors
        ));
    }
    fs::write(&csv_path, csv)?;
    println!("wrote {} and {}", json_path.display(), csv_path.display());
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
        assert!(!is_capacity_error("query failed: timeout"));
    }

    #[test]
    fn sweep_writes_json_and_csv() {
        let dir = tempfile::tempdir().unwrap();
        let json = dir.path().join("sweep.json");
        write_results(
            &json,
            &[SweepRow {
                tenants: 4,
                host_memory_in_use: 100,
                ratio_vs_one_loaded_vm: 1.25,
                first_query_max_ms: 12,
                p50_us: 1000,
                p99_us: 2000,
                errors: 0,
            }],
        )
        .unwrap();
        let raw = fs::read_to_string(&json).unwrap();
        assert!(raw.contains("\"tenants\": 4"));
        let csv = fs::read_to_string(json.with_extension("csv")).unwrap();
        assert!(csv.contains("tenants,host_memory_in_use"));
        assert!(csv.contains("4,100,1.250000,12,1000,2000,0"));
    }
}
