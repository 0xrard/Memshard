//! Control-plane helpers for private ingest, export, and rebase verification.

use anyhow::{bail, Context, Result};
use memshard_killtest::cluster::ClusterApi;
use memshard_killtest::config::{GUEST_BIN_IN_GUEST, QUERY_PORT};
use serde::{Deserialize, Serialize};

use crate::guest;

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct Export {
    pub count: u64,
    pub checksum: String,
    #[serde(default)]
    pub jsonl: String,
}

#[derive(Debug, Deserialize)]
struct PrivateStats {
    count: u64,
    #[serde(default)]
    checksum: String,
}

pub fn verify_rebase(expected: &Export, actual: &Export) -> Result<()> {
    if expected.count != actual.count {
        bail!(
            "private rebase count mismatch: expected {} got {}",
            expected.count,
            actual.count
        );
    }
    if expected.checksum != actual.checksum {
        bail!(
            "private rebase checksum mismatch: expected {} got {}",
            expected.checksum,
            actual.checksum
        );
    }
    Ok(())
}

pub async fn ingest_bytes(
    cluster: &dyn ClusterApi,
    machine: &str,
    jsonl: &[u8],
    run_id: &str,
    health_timeout_secs: u64,
) -> Result<Export> {
    guest::wait_health(cluster, machine, run_id, health_timeout_secs).await?;
    let path = format!("/tmp/memshard-ingest-{}.jsonl", std::process::id());
    cluster
        .write_file(machine, &path, jsonl, 0o600, run_id)
        .await?;
    let (code, out) = cluster
        .exec(
            machine,
            &[
                GUEST_BIN_IN_GUEST,
                "ingest",
                "--addr",
                &format!("127.0.0.1:{QUERY_PORT}"),
                "--file",
                &path,
            ],
            false,
            120,
            run_id,
        )
        .await?;
    let _ = cluster
        .exec(machine, &["rm", "-f", &path], false, 15, run_id)
        .await;
    if code != 0 {
        bail!("ingest failed: {out}");
    }
    parse_ingest_ack(&out)
}

pub async fn export_private(
    cluster: &dyn ClusterApi,
    machine: &str,
    run_id: &str,
    health_timeout_secs: u64,
) -> Result<Export> {
    guest::wait_health(cluster, machine, run_id, health_timeout_secs).await?;
    let (code, out) = cluster
        .exec(
            machine,
            &[
                GUEST_BIN_IN_GUEST,
                "export",
                "--addr",
                &format!("127.0.0.1:{QUERY_PORT}"),
            ],
            false,
            60,
            run_id,
        )
        .await?;
    if code != 0 {
        bail!("export failed: {out}");
    }
    serde_json::from_str(out.trim()).context("parse private export")
}

pub async fn private_count(
    cluster: &dyn ClusterApi,
    machine: &str,
    run_id: &str,
    health_timeout_secs: u64,
) -> Result<u64> {
    guest::wait_health(cluster, machine, run_id, health_timeout_secs).await?;
    let (code, out) = cluster
        .exec(
            machine,
            &[
                GUEST_BIN_IN_GUEST,
                "private",
                "--addr",
                &format!("127.0.0.1:{QUERY_PORT}"),
            ],
            false,
            30,
            run_id,
        )
        .await?;
    if code != 0 {
        bail!("private stats failed: {out}");
    }
    let stats: PrivateStats = serde_json::from_str(out.trim()).context("parse private stats")?;
    let _ = stats.checksum;
    Ok(stats.count)
}

fn parse_ingest_ack(out: &str) -> Result<Export> {
    #[derive(Deserialize)]
    struct Ack {
        count: u64,
        checksum: String,
    }
    let ack: Ack = serde_json::from_str(out.trim()).context("parse ingest ack")?;
    Ok(Export {
        count: ack.count,
        checksum: ack.checksum,
        jsonl: String::new(),
    })
}

/// Build unique private JSONL of about `bytes` bytes. Each doc carries `secret`.
pub fn synthetic_private_jsonl(tenant: &str, secret: &str, bytes: u64) -> (String, u64) {
    let mut out = String::new();
    let mut id = 1_u64;
    while (out.len() as u64) < bytes {
        let line = format!(
            "{{\"id\":{id},\"tenant\":0,\"title\":\"{tenant}-private-{id}\",\"body\":\"{secret} {tenant} doc {id} padding-xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx\"}}\n"
        );
        out.push_str(&line);
        id += 1;
    }
    (out, id.saturating_sub(1))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rebase_verification_failure_path() {
        let expected = Export {
            count: 3,
            checksum: "abc".into(),
            jsonl: "a\n".into(),
        };
        let mismatch = Export {
            count: 2,
            checksum: "abc".into(),
            jsonl: "a\n".into(),
        };
        let err = verify_rebase(&expected, &mismatch).unwrap_err();
        assert!(err.to_string().contains("count mismatch"));
        let bad_sum = Export {
            count: 3,
            checksum: "zzz".into(),
            jsonl: "a\n".into(),
        };
        let err = verify_rebase(&expected, &bad_sum).unwrap_err();
        assert!(err.to_string().contains("checksum mismatch"));
        assert!(verify_rebase(&expected, &expected).is_ok());
    }

    #[test]
    fn synthetic_private_docs_carry_secret_and_reach_size() {
        let (jsonl, n) = synthetic_private_jsonl("t0", "secrett0", 2048);
        assert!(jsonl.len() >= 2048);
        assert!(n > 0);
        assert!(jsonl.contains("secrett0"));
        assert!(!jsonl.contains("secrett1"));
    }
}
