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

pub const INGEST_BATCH_BYTES: usize = 4 * 1024 * 1024;

pub fn ingest_temp_path() -> String {
    static SEQ: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(1);
    let seq = SEQ.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    let nonce = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos();
    format!(
        "/var/lib/memshard/ingest-{}-{seq}-{nonce}.jsonl",
        std::process::id()
    )
}

pub fn chunk_jsonl(jsonl: &[u8], max_bytes: usize) -> Vec<Vec<u8>> {
    let text = String::from_utf8_lossy(jsonl);
    let max_bytes = max_bytes.max(1);
    let mut chunks = Vec::new();
    let mut current = Vec::new();
    for line in text.lines() {
        if line.trim().is_empty() {
            continue;
        }
        let extra = line.len() + 1;
        if !current.is_empty() && current.len() + extra > max_bytes {
            chunks.push(std::mem::take(&mut current));
        }
        current.extend_from_slice(line.as_bytes());
        current.push(b'\n');
    }
    if !current.is_empty() {
        chunks.push(current);
    }
    chunks
}

pub async fn ingest_path(
    cluster: &dyn ClusterApi,
    machine: &str,
    path: &std::path::Path,
    run_id: &str,
    health_timeout_secs: u64,
) -> Result<Export> {
    use std::io::{BufRead, BufReader};
    guest::wait_health(cluster, machine, run_id, health_timeout_secs).await?;
    let file = std::fs::File::open(path).with_context(|| format!("open {}", path.display()))?;
    let mut batch = Vec::new();
    let mut last = Export {
        count: 0,
        checksum: String::new(),
        jsonl: String::new(),
    };
    let mut saw_doc = false;
    for line in BufReader::new(file).lines() {
        let line = line?;
        if line.trim().is_empty() {
            continue;
        }
        if !batch.is_empty() && batch.len() + line.len() + 1 > INGEST_BATCH_BYTES {
            last = ingest_one_batch(cluster, machine, &batch, run_id).await?;
            batch.clear();
        }
        batch.extend_from_slice(line.as_bytes());
        batch.push(b'\n');
        saw_doc = true;
    }
    if !saw_doc {
        bail!("ingest body contained no JSONL documents");
    }
    if !batch.is_empty() {
        last = ingest_one_batch(cluster, machine, &batch, run_id).await?;
    }
    Ok(last)
}

pub async fn ingest_bytes(
    cluster: &dyn ClusterApi,
    machine: &str,
    jsonl: &[u8],
    run_id: &str,
    health_timeout_secs: u64,
) -> Result<Export> {
    guest::wait_health(cluster, machine, run_id, health_timeout_secs).await?;
    let chunks = chunk_jsonl(jsonl, INGEST_BATCH_BYTES);
    if chunks.is_empty() {
        bail!("ingest body contained no JSONL documents");
    }
    let mut last = Export {
        count: 0,
        checksum: String::new(),
        jsonl: String::new(),
    };
    for chunk in chunks {
        last = ingest_one_batch(cluster, machine, &chunk, run_id).await?;
    }
    Ok(last)
}

async fn ingest_one_batch(
    cluster: &dyn ClusterApi,
    machine: &str,
    jsonl: &[u8],
    run_id: &str,
) -> Result<Export> {
    let path = ingest_temp_path();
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

    #[test]
    fn ingest_chunks_stay_within_batch_limit() {
        let (jsonl, _) = synthetic_private_jsonl("t0", "secrett0", 10 * 1024 * 1024);
        let chunks = chunk_jsonl(jsonl.as_bytes(), INGEST_BATCH_BYTES);
        assert!(chunks.len() > 1);
        for chunk in &chunks {
            assert!(chunk.len() <= INGEST_BATCH_BYTES + 512);
        }
        let joined: Vec<u8> = chunks.into_iter().flatten().collect();
        assert_eq!(joined, jsonl.as_bytes());
    }

    #[test]
    fn ingest_temp_path_includes_pid_seq_and_nonce() {
        let a = ingest_temp_path();
        let b = ingest_temp_path();
        assert_ne!(a, b);
        assert!(a.starts_with("/var/lib/memshard/ingest-"));
        assert!(a.ends_with(".jsonl"));
        let parts: Vec<_> = a
            .trim_start_matches("/var/lib/memshard/ingest-")
            .trim_end_matches(".jsonl")
            .split('-')
            .collect();
        assert!(parts.len() >= 3);
    }
}
