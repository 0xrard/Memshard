//! Refresh while queries and ingests keep running through a local router.
//! The router is started with `--no-auth` because this is a measurement mode.

use std::collections::{BTreeMap, BTreeSet};
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use anyhow::{bail, Context, Result};

use crate::cli::Cli;
use crate::http;
use crate::overlay;
use crate::refresh;
use crate::sha256;
use crate::state::GenerationState;

const LISTEN: &str = "127.0.0.1:18081";

pub async fn refresh_under_load(
    cli: &Cli,
    dataset_gib: f64,
    drain_secs: u64,
    load_secs: u64,
) -> Result<()> {
    run_under_load(cli, dataset_gib, drain_secs, load_secs, "refresh").await
}

pub async fn upgrade_under_load(cli: &Cli, drain_secs: u64, load_secs: u64) -> Result<()> {
    let dataset_gib = {
        let state = GenerationState::load(&cli.state_dir)?;
        state.dataset_bytes as f64 / (1024.0 * 1024.0 * 1024.0)
    };
    let _ = drain_secs;
    run_under_load(cli, dataset_gib, drain_secs, load_secs, "upgrade").await
}

async fn run_under_load(
    cli: &Cli,
    dataset_gib: f64,
    drain_secs: u64,
    load_secs: u64,
    kind: &str,
) -> Result<()> {
    let state = GenerationState::load(&cli.state_dir)?;
    if state.tenants.len() < 2 {
        bail!("{kind} --under-load needs at least two tenants");
    }
    let before = snapshot_exports(cli, &state).await?;
    println!("private docs before {kind}:");
    for (name, export) in &before {
        println!("  {name} {}", export.count);
    }

    let child = spawn_router(cli)?;
    wait_router().await?;

    let stop = Arc::new(AtomicBool::new(false));
    let queries_ok = Arc::new(AtomicU64::new(0));
    let queries_failed = Arc::new(AtomicU64::new(0));
    let writes_acked = Arc::new(AtomicU64::new(0));
    let writes_lost = Arc::new(AtomicU64::new(0));
    let http_503 = Arc::new(AtomicU64::new(0));
    let acked_docs = Arc::new(Mutex::new(BTreeMap::<String, Vec<String>>::new()));
    let names: Vec<String> = state.tenants.keys().cloned().collect();
    let mut tasks = Vec::new();
    for name in names.clone() {
        let stop = stop.clone();
        let queries_ok = queries_ok.clone();
        let queries_failed = queries_failed.clone();
        let writes_acked = writes_acked.clone();
        let writes_lost = writes_lost.clone();
        let http_503 = http_503.clone();
        let acked_docs = acked_docs.clone();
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
                    Ok((503, _)) => {
                        http_503.fetch_add(1, Ordering::SeqCst);
                        queries_failed.fetch_add(1, Ordering::SeqCst);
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
                        acked_docs
                            .lock()
                            .expect("acked docs")
                            .entry(name.clone())
                            .or_default()
                            .push(line);
                    }
                    Ok((503, _)) => {
                        http_503.fetch_add(1, Ordering::SeqCst);
                        writes_lost.fetch_add(1, Ordering::SeqCst);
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
    finish_under_load(
        cli,
        state,
        before,
        child,
        stop,
        tasks,
        queries_ok,
        queries_failed,
        writes_acked,
        writes_lost,
        http_503,
        acked_docs,
        refresh_result,
        kind,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
async fn finish_under_load(
    cli: &Cli,
    state: GenerationState,
    before: BTreeMap<String, overlay::Export>,
    mut child: Child,
    stop: Arc<AtomicBool>,
    tasks: Vec<tokio::task::JoinHandle<()>>,
    queries_ok: Arc<AtomicU64>,
    queries_failed: Arc<AtomicU64>,
    writes_acked: Arc<AtomicU64>,
    writes_lost: Arc<AtomicU64>,
    http_503: Arc<AtomicU64>,
    acked_docs: Arc<Mutex<BTreeMap<String, Vec<String>>>>,
    refresh_result: Result<()>,
    kind: &str,
) -> Result<()> {
    tokio::time::sleep(Duration::from_secs(2)).await;
    stop.store(true, Ordering::SeqCst);
    for task in tasks {
        let _ = task.await;
    }
    let _ = child.kill();
    let _ = child.wait();

    let after_state = GenerationState::load(&cli.state_dir).unwrap_or(state);
    let after = snapshot_exports(cli, &after_state)
        .await
        .unwrap_or_default();
    let acked = writes_acked.load(Ordering::SeqCst);
    let lost = writes_lost.load(Ordering::SeqCst);
    let failed_q = queries_failed.load(Ordering::SeqCst);
    let n503 = http_503.load(Ordering::SeqCst);
    let acked_map = acked_docs.lock().expect("acked docs").clone();
    let landed: u64 = after
        .iter()
        .map(|(name, export)| {
            let before_n = before.get(name).map(|e| e.count).unwrap_or(0);
            export.count.saturating_sub(before_n)
        })
        .sum();

    println!("MemShard {kind} under load");
    println!("  queries ok:     {}", queries_ok.load(Ordering::SeqCst));
    println!("  queries failed: {failed_q}");
    println!("  writes acked:   {acked}");
    println!("  writes lost:    {lost}");
    println!("  writes landed:  {landed}");
    println!("  http 503:       {n503}");
    println!("private docs after {kind}:");
    let mut content_ok = true;
    for (name, export) in &after {
        let before_export = before.get(name);
        let before_n = before_export.map(|e| e.count).unwrap_or(0);
        println!("  {name} before={before_n} after={}", export.count);
        let mut expected_lines = jsonl_lines(before_export.map(|e| e.jsonl.as_str()).unwrap_or(""));
        if let Some(extra) = acked_map.get(name) {
            expected_lines.extend(extra.iter().cloned());
        }
        let actual_lines = jsonl_lines(&export.jsonl);
        let expected_ids = doc_ids(&expected_lines);
        let actual_ids = doc_ids(&actual_lines);
        let expected_sum = checksum_ids(&expected_ids);
        let actual_sum = checksum_ids(&actual_ids);
        println!(
            "  {name} expected_ids={} actual_ids={}",
            expected_ids.len(),
            actual_ids.len()
        );
        println!("  {name} expected_checksum={expected_sum}");
        println!("  {name} actual_checksum={actual_sum}");
        if expected_ids != actual_ids || expected_sum != actual_sum {
            content_ok = false;
            let missing: Vec<_> = expected_ids.difference(&actual_ids).copied().collect();
            println!("  {name} missing ids: {missing:?}");
        }
    }
    refresh_result?;
    if failed_q > 0 || lost > 0 || acked != landed || !content_ok || n503 > 0 {
        println!("FAIL");
        bail!(
            "{kind} under load failed: acked={acked} landed={landed} lost={lost} query_errors={failed_q} http_503={n503} content_ok={content_ok}"
        );
    }
    println!("PASS");
    Ok(())
}

fn jsonl_lines(jsonl: &str) -> Vec<String> {
    jsonl
        .lines()
        .filter(|line| !line.trim().is_empty())
        .map(|line| line.trim_end().to_string())
        .collect()
}

fn doc_ids(lines: &[String]) -> BTreeSet<u64> {
    let mut ids = BTreeSet::new();
    for line in lines {
        if let Ok(value) = serde_json::from_str::<serde_json::Value>(line) {
            if let Some(id) = value.get("id").and_then(|v| v.as_u64()) {
                ids.insert(id);
            }
        }
    }
    ids
}

fn checksum_ids(ids: &BTreeSet<u64>) -> String {
    let mut bytes = Vec::new();
    for id in ids {
        bytes.extend_from_slice(id.to_string().as_bytes());
        bytes.push(b'\n');
    }
    sha256::hex_digest(&bytes)
}

async fn snapshot_exports(
    cli: &Cli,
    state: &GenerationState,
) -> Result<BTreeMap<String, overlay::Export>> {
    let cluster = memshard_killtest::live::LiveCluster::connect().await?;
    let mut out = BTreeMap::new();
    for tenant in state.tenants.values() {
        let export = overlay::export_private(
            &cluster,
            &tenant.machine_id,
            &state.run_id,
            cli.warm_health_secs,
        )
        .await
        .unwrap_or(overlay::Export {
            count: tenant.private_docs,
            checksum: String::new(),
            jsonl: String::new(),
        });
        out.insert(tenant.name.clone(), export);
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn landed_count_and_id_checksum_detect_a_missing_acked_doc() {
        let before = vec!["{\"id\":1,\"tenant\":0,\"title\":\"a\",\"body\":\"a\"}".to_string()];
        let acked = vec!["{\"id\":1000709,\"tenant\":0,\"title\":\"load-beta-709\",\"body\":\"underload beta 709\"}\n".to_string()];
        let mut expected = before.clone();
        expected.extend(acked);
        let actual = before;
        assert_ne!(doc_ids(&expected), doc_ids(&actual));
        assert_ne!(
            checksum_ids(&doc_ids(&expected)),
            checksum_ids(&doc_ids(&actual))
        );
        assert_eq!(doc_ids(&expected).len() as u64 - 1, 1);
    }
}
