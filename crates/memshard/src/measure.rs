//! Worker memory sampling. Same conservative rules as the kill-test.

use std::time::{Duration, Instant};

use anyhow::Result;
use memshard_killtest::cluster::{ClusterApi, NodeMemory};
use memshard_killtest::config;

pub fn sample_used(nodes: &[NodeMemory]) -> Option<u64> {
    let mut total = 0;
    let mut n = 0;
    for node in nodes.iter().filter(|n| n.kind == "worker") {
        total += node.memory_in_use?;
        n += 1;
    }
    if n == 0 {
        None
    } else {
        Some(total)
    }
}

pub fn sum_used(nodes: &[NodeMemory]) -> u64 {
    sample_used(nodes).unwrap_or(0)
}

pub fn worker_delta(before: u64, after: u64) -> u64 {
    after.saturating_sub(before)
}

/// Poll until `memory_in_use` stays unchanged for the settle window.
/// Returns `(last_sample, settled)`. A timeout is unsettled, not a PASS.
pub async fn settle_used(cluster: &dyn ClusterApi) -> Result<(u64, bool)> {
    let mut last = None;
    let mut unchanged_since = Instant::now();
    let started = Instant::now();
    loop {
        let nodes = cluster.nodes().await?;
        let used = sample_used(&nodes).unwrap_or(0);
        println!("settle: memory_in_use {used}");
        if last != Some(used) {
            unchanged_since = Instant::now();
            last = Some(used);
        }
        if unchanged_since.elapsed() >= Duration::from_secs(config::DEFAULT_SETTLE_WINDOW_SECS) {
            return Ok((used, true));
        }
        if started.elapsed() >= Duration::from_secs(config::CAPACITY_SETTLE_TIMEOUT_SECS) {
            println!(
                "settle timed out before memory_in_use stayed unchanged for {}s",
                config::DEFAULT_SETTLE_WINDOW_SECS
            );
            return Ok((used, false));
        }
        tokio::time::sleep(Duration::from_secs(config::CAPACITY_SETTLE_INTERVAL_SECS)).await;
    }
}

/// Short settle for private-RAM reporting. Does not use the kill-test 25 s window.
pub async fn short_settle(cluster: &dyn ClusterApi) -> Result<(u64, bool)> {
    let mut last = None;
    let mut unchanged_since = Instant::now();
    let started = Instant::now();
    loop {
        let nodes = cluster.nodes().await?;
        let used = sample_used(&nodes).unwrap_or(0);
        println!("private settle: memory_in_use {used}");
        if last != Some(used) {
            unchanged_since = Instant::now();
            last = Some(used);
        }
        if unchanged_since.elapsed() >= Duration::from_secs(6) {
            return Ok((used, true));
        }
        if started.elapsed() >= Duration::from_secs(20) {
            println!("private settle timed out; reporting the last sample");
            return Ok((used, false));
        }
        tokio::time::sleep(Duration::from_secs(2)).await;
    }
}

pub async fn require_capacity(cluster: &dyn ClusterApi, memory_gib: u64, what: &str) -> Result<()> {
    let nodes = cluster.nodes().await?;
    let free = config::worker_free_bytes(&nodes)?;
    let need = memory_gib
        .saturating_mul(1024 * 1024 * 1024)
        .saturating_add(config::host_reserve_bytes());
    println!("capacity ({what}): worker free {free} bytes; need {need} bytes");
    if free < need {
        anyhow::bail!("refusing {what}: workers have {free} free bytes, need {need}");
    }
    Ok(())
}
