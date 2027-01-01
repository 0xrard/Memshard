//! Cross-process in-flight query counts. The router writes; refresh drains.

use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

use anyhow::{Context, Result};

pub fn path(state_dir: &Path) -> PathBuf {
    state_dir.join("inflight.json")
}

pub fn load(state_dir: &Path) -> BTreeMap<String, u32> {
    let Ok(bytes) = fs::read(path(state_dir)) else {
        return BTreeMap::new();
    };
    serde_json::from_slice(&bytes).unwrap_or_default()
}

pub fn count(state_dir: &Path, machine_id: &str) -> u32 {
    load(state_dir).get(machine_id).copied().unwrap_or(0)
}

pub fn store(state_dir: &Path, counts: &BTreeMap<String, u32>) -> Result<()> {
    fs::create_dir_all(state_dir)
        .with_context(|| format!("create state dir {}", state_dir.display()))?;
    let dest = path(state_dir);
    let tmp = state_dir.join(format!(
        "inflight.json.tmp.{}.{}",
        std::process::id(),
        now_nanos()
    ));
    fs::write(&tmp, serde_json::to_vec(counts)?)?;
    fs::rename(&tmp, &dest)?;
    Ok(())
}

/// Wait until `machine_id` has no in-flight queries, or `grace` elapses.
pub async fn wait_drained(state_dir: &Path, machine_id: &str, grace: Duration) -> Result<u32> {
    let started = Instant::now();
    loop {
        let n = count(state_dir, machine_id);
        if n == 0 {
            return Ok(0);
        }
        if started.elapsed() >= grace {
            return Ok(n);
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

fn now_nanos() -> u128 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn missing_inflight_file_counts_as_zero() {
        let dir = tempfile::tempdir().unwrap();
        assert_eq!(count(dir.path(), "m1"), 0);
    }

    #[tokio::test]
    async fn wait_drained_returns_when_count_hits_zero() {
        let dir = tempfile::tempdir().unwrap();
        let mut counts = BTreeMap::new();
        counts.insert("m1".into(), 1);
        store(dir.path(), &counts).unwrap();
        let dir_path = dir.path().to_path_buf();
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(80)).await;
            store(&dir_path, &BTreeMap::new()).unwrap();
        });
        let left = wait_drained(dir.path(), "m1", Duration::from_secs(2))
            .await
            .unwrap();
        assert_eq!(left, 0);
    }
}
