//! Guest install, health, and query helpers. Every call is ownership-checked
//! by the live cluster implementation.

use std::time::Duration;

use anyhow::{bail, Context, Result};
use memshard_killtest::cluster::ClusterApi;
use memshard_killtest::config::{GUEST_BIN_IN_GUEST, GUEST_DATA_DIR, QUERY_PORT};

pub async fn wait_guest_ready(cluster: &dyn ClusterApi, machine: &str, run_id: &str) -> Result<()> {
    for _ in 0..40 {
        match cluster.exec(machine, &["true"], false, 10, run_id).await {
            Ok((0, _)) => return Ok(()),
            Ok(_) | Err(_) => {
                tokio::time::sleep(Duration::from_millis(250)).await;
            }
        }
    }
    bail!("guest on {machine} did not become ready for exec")
}

pub async fn install_guest(
    cluster: &dyn ClusterApi,
    machine: &str,
    bytes: &[u8],
    run_id: &str,
) -> Result<()> {
    wait_guest_ready(cluster, machine, run_id).await?;
    cluster
        .write_file(machine, GUEST_BIN_IN_GUEST, bytes, 0o755, run_id)
        .await?;
    cluster
        .exec(machine, &["mkdir", "-p", GUEST_DATA_DIR], false, 15, run_id)
        .await?;
    Ok(())
}

pub async fn require_guest_space(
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
    if avail < need {
        bail!("guest disk on {machine} has {avail} free bytes, need {need}");
    }
    Ok(())
}

pub async fn prepare_index(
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
    let _ = cluster
        .exec(machine, &["rm", "-f", &data], false, 30, run_id)
        .await;
    Ok(())
}

pub async fn start_server(cluster: &dyn ClusterApi, machine: &str, run_id: &str) -> Result<()> {
    start_server_from(cluster, machine, &format!("{GUEST_DATA_DIR}/index"), run_id).await
}

pub async fn start_server_from(
    cluster: &dyn ClusterApi,
    machine: &str,
    index_dir: &str,
    run_id: &str,
) -> Result<()> {
    wait_guest_ready(cluster, machine, run_id).await?;
    let listen = format!("127.0.0.1:{QUERY_PORT}");
    let (code, out) = cluster
        .exec(
            machine,
            &[
                GUEST_BIN_IN_GUEST,
                "serve",
                "--dir",
                index_dir,
                "--listen",
                &listen,
                "--ram",
            ],
            true,
            0,
            run_id,
        )
        .await?;
    if code != 0 {
        bail!("start serve on {machine} failed: {out}");
    }
    Ok(())
}

/// Health only. Does not search the index.
pub async fn wait_health(cluster: &dyn ClusterApi, machine: &str, run_id: &str) -> Result<()> {
    for _ in 0..40 {
        let result = cluster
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
            .await;
        if matches!(result, Ok((0, _))) {
            return Ok(());
        }
        tokio::time::sleep(Duration::from_millis(250)).await;
    }
    bail!("query server on {machine} did not become ready")
}

pub async fn query_once(
    cluster: &dyn ClusterApi,
    machine: &str,
    q: &str,
    n: u32,
    run_id: &str,
) -> Result<String> {
    wait_health(cluster, machine, run_id).await?;
    let n = n.to_string();
    let (code, out) = cluster
        .exec(
            machine,
            &[
                GUEST_BIN_IN_GUEST,
                "query",
                "--addr",
                &format!("127.0.0.1:{QUERY_PORT}"),
                "--q",
                q,
                "--n",
                &n,
            ],
            false,
            15,
            run_id,
        )
        .await?;
    if code != 0 {
        bail!("query failed: {out}");
    }
    Ok(out)
}

pub async fn loaded_rss_kb(cluster: &dyn ClusterApi, machine: &str, run_id: &str) -> Result<u64> {
    let parsed = read_smaps(cluster, machine, run_id).await?;
    Ok(parsed.rss_kb)
}

pub async fn private_dirty_kb(
    cluster: &dyn ClusterApi,
    machine: &str,
    run_id: &str,
) -> Result<u64> {
    let parsed = read_smaps(cluster, machine, run_id).await?;
    Ok(parsed.private_dirty_kb)
}

#[derive(serde::Deserialize)]
struct Smaps {
    rss_kb: u64,
    private_dirty_kb: u64,
}

async fn read_smaps(cluster: &dyn ClusterApi, machine: &str, run_id: &str) -> Result<Smaps> {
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
    let (code, out) = cluster
        .exec(
            machine,
            &[GUEST_BIN_IN_GUEST, "smaps", "--pid", pid_out.trim()],
            false,
            15,
            run_id,
        )
        .await?;
    if code != 0 {
        bail!("smaps failed: {out}");
    }
    serde_json::from_str(out.trim()).context("parse smaps")
}
