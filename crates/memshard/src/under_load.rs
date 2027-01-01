//! Refresh while queries and ingests keep running through a local router.
//! The router is started with `--no-auth` because this is a measurement mode.

use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;

use anyhow::{bail, Context, Result};

use crate::cli::Cli;
use crate::http;
use crate::overlay;
use crate::refresh;
use crate::state::GenerationState;

const LISTEN: &str = "127.0.0.1:18081";

pub async fn refresh_under_load(
    cli: &Cli,
    dataset_gib: f64,
    drain_secs: u64,
    load_secs: u64,
) -> Result<()> {
    let state = GenerationState::load(&cli.state_dir)?;
    if state.tenants.len() < 2 {
        bail!("refresh --under-load needs at least two tenants");
    }
    let before = snapshot_counts(cli, &state).await?;
    println!("private docs before refresh:");
    for (name, count) in &before {
        println!("  {name} {count}");
    }

    let mut child = spawn_router(cli)?;
    wait_router().await?;

    let stop = Arc::new(AtomicBool::new(false));
    let queries_ok = Arc::new(AtomicU64::new(0));
    let queries_failed = Arc::new(AtomicU64::new(0));
    let writes_acked = Arc::new(AtomicU64::new(0));
    let writes_lost = Arc::new(AtomicU64::new(0));
    let names: Vec<String> = state.tenants.keys().cloned().collect();
    let mut tasks = Vec::new();
    for name in names.clone() {
        let stop = stop.clone();
        let queries_ok = queries_ok.clone();
        let queries_failed = queries_failed.clone();
        let writes_acked = writes_acked.clone();
        let writes_lost = writes_lost.clone();
        tasks.push(tokio::task::spawn_blocking(move || {
            let mut i = 0_u64;
            while !stop.load(Ordering::SeqCst) {
                match http::request(
                    LISTEN,
                    "GET",
                    &format!("/t/{name}/query?q=alpha&n=5"),
                    None,
                    None,
                ) {
                    Ok((200, _)) => {
                        queries_ok.fetch_add(1, Ordering::SeqCst);
                    }
                    _ => {
                        queries_failed.fetch_add(1, Ordering::SeqCst);
                    }
                }
                let line = format!(
                    "{{\"id\":{},\"tenant\":0,\"title\":\"load-{name}-{i}\",\"body\":\"underload {name} {i}\"}}\n",
                    1_000_000 + i
                );
                match http::request(
                    LISTEN,
                    "POST",
                    &format!("/t/{name}/docs"),
                    None,
                    Some(&line),
                ) {
                    Ok((200, _)) => {
                        writes_acked.fetch_add(1, Ordering::SeqCst);
                    }
                    _ => {
                        writes_lost.fetch_add(1, Ordering::SeqCst);
                    }
                }
                i = i.saturating_add(1);
                std::thread::sleep(Duration::from_millis(50));
            }
        }));
    }

    tokio::time::sleep(Duration::from_secs(load_secs.clamp(1, 5))).await;
    let refresh_result = refresh::refresh_generation_inner(cli, dataset_gib, drain_secs).await;
    tokio::time::sleep(Duration::from_secs(2)).await;
    stop.store(true, Ordering::SeqCst);
    for task in tasks {
        let _ = task.await;
    }
    let _ = child.kill();
    let _ = child.wait();

    let after_state = GenerationState::load(&cli.state_dir).unwrap_or(state);
    let after = snapshot_counts(cli, &after_state).await.unwrap_or_default();
    println!("MemShard refresh under load");
    println!("  queries ok:     {}", queries_ok.load(Ordering::SeqCst));
    println!(
        "  queries failed: {}",
        queries_failed.load(Ordering::SeqCst)
    );
    println!("  writes acked:   {}", writes_acked.load(Ordering::SeqCst));
    println!("  writes lost:    {}", writes_lost.load(Ordering::SeqCst));
    println!("private docs after refresh:");
    for (name, count) in &after {
        let before_n = before.get(name).copied().unwrap_or(0);
        println!("  {name} before={before_n} after={count}");
    }
    refresh_result?;
    if queries_failed.load(Ordering::SeqCst) > 0 || writes_lost.load(Ordering::SeqCst) > 0 {
        bail!("refresh under load saw failed queries or lost writes");
    }
    Ok(())
}

async fn snapshot_counts(
    cli: &Cli,
    state: &GenerationState,
) -> Result<std::collections::BTreeMap<String, u64>> {
    let cluster = memshard_killtest::live::LiveCluster::connect().await?;
    let mut out = std::collections::BTreeMap::new();
    for tenant in state.tenants.values() {
        let count = overlay::private_count(
            &cluster,
            &tenant.machine_id,
            &state.run_id,
            cli.warm_health_secs,
        )
        .await
        .unwrap_or(tenant.private_docs);
        out.insert(tenant.name.clone(), count);
    }
    Ok(out)
}

fn spawn_router(cli: &Cli) -> Result<Child> {
    let exe = std::env::current_exe().context("current exe")?;
    let mut cmd = Command::new(exe);
    cmd.arg("--state-dir").arg(&cli.state_dir);
    cmd.arg("--warm-health-secs")
        .arg(cli.warm_health_secs.to_string());
    if let Some(run_id) = &cli.run_id {
        cmd.arg("--run-id").arg(run_id);
    }
    cmd.arg("serve")
        .arg("--listen")
        .arg(LISTEN)
        .arg("--idle-secs")
        .arg("0")
        .arg("--no-auth")
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null());
    cmd.spawn().context("start local --no-auth router")
}

async fn wait_router() -> Result<()> {
    for _ in 0..40 {
        if http::request(LISTEN, "GET", "/health", None, None)
            .map(|(code, _)| code == 200)
            .unwrap_or(false)
        {
            return Ok(());
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    bail!("local router did not become ready")
}
