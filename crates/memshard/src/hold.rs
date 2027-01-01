//! Cross-process hold queue for refresh rebase. The router enqueues ingest
//! bodies; refresh replays them onto the new fork after the route switches.

use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

use anyhow::{Context, Result};
use serde::{Deserialize, Serialize};

pub const HOLD_SECS: u64 = 30;

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
struct HoldState {
    tenants: BTreeMap<String, bool>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct HeldWrite {
    pub id: String,
    pub body: String,
    #[serde(default)]
    pub done: bool,
    #[serde(default)]
    pub error: Option<String>,
}

pub fn hold_path(state_dir: &Path) -> PathBuf {
    state_dir.join("rebase-hold.json")
}

pub fn queue_path(state_dir: &Path, tenant: &str) -> PathBuf {
    state_dir.join(format!("held-{tenant}.json"))
}

pub fn set_hold(state_dir: &Path, tenant: &str, held: bool) -> Result<()> {
    fs::create_dir_all(state_dir)?;
    let mut state = load_hold(state_dir);
    if held {
        state.tenants.insert(tenant.to_owned(), true);
    } else {
        state.tenants.remove(tenant);
    }
    write_json(&hold_path(state_dir), &state)
}

pub fn is_held(state_dir: &Path, tenant: &str) -> bool {
    load_hold(state_dir)
        .tenants
        .get(tenant)
        .copied()
        .unwrap_or(false)
}

pub fn enqueue(state_dir: &Path, tenant: &str, body: &str) -> Result<String> {
    let id = format!(
        "{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .as_nanos()
    );
    let mut writes = load_queue(state_dir, tenant);
    writes.push(HeldWrite {
        id: id.clone(),
        body: body.to_owned(),
        done: false,
        error: None,
    });
    write_json(&queue_path(state_dir, tenant), &writes)?;
    Ok(id)
}

pub fn pending(state_dir: &Path, tenant: &str) -> Vec<HeldWrite> {
    load_queue(state_dir, tenant)
        .into_iter()
        .filter(|w| !w.done)
        .collect()
}

pub fn mark_done(state_dir: &Path, tenant: &str, id: &str, error: Option<String>) -> Result<()> {
    let mut writes = load_queue(state_dir, tenant);
    for write in &mut writes {
        if write.id == id {
            write.done = true;
            write.error = error.clone();
        }
    }
    write_json(&queue_path(state_dir, tenant), &writes)
}

pub fn write_status(state_dir: &Path, tenant: &str, id: &str) -> Option<HeldWrite> {
    load_queue(state_dir, tenant)
        .into_iter()
        .find(|w| w.id == id)
}

pub async fn wait_done(
    state_dir: &Path,
    tenant: &str,
    id: &str,
    bound: Duration,
) -> Result<HeldWrite> {
    let started = Instant::now();
    loop {
        if let Some(write) = write_status(state_dir, tenant, id) {
            if write.done {
                return Ok(write);
            }
        }
        if started.elapsed() >= bound {
            anyhow::bail!("held ingest for {tenant} exceeded {}s", bound.as_secs());
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

/// Apply pending writes in order. Used by refresh after the route switch and
/// by unit tests with a fake ingest sink.
pub fn replay_pending<F>(state_dir: &Path, tenant: &str, mut ingest: F) -> Result<usize>
where
    F: FnMut(&str) -> Result<()>,
{
    let pending = pending(state_dir, tenant);
    let mut n = 0;
    for write in pending {
        match ingest(&write.body) {
            Ok(()) => {
                mark_done(state_dir, tenant, &write.id, None)?;
                n += 1;
            }
            Err(err) => {
                mark_done(state_dir, tenant, &write.id, Some(err.to_string()))?;
                return Err(err);
            }
        }
    }
    Ok(n)
}

pub fn clear_queue(state_dir: &Path, tenant: &str) -> Result<()> {
    let path = queue_path(state_dir, tenant);
    if path.exists() {
        fs::remove_file(path)?;
    }
    Ok(())
}

fn load_hold(state_dir: &Path) -> HoldState {
    fs::read(hold_path(state_dir))
        .ok()
        .and_then(|b| serde_json::from_slice(&b).ok())
        .unwrap_or_default()
}

fn load_queue(state_dir: &Path, tenant: &str) -> Vec<HeldWrite> {
    fs::read(queue_path(state_dir, tenant))
        .ok()
        .and_then(|b| serde_json::from_slice(&b).ok())
        .unwrap_or_default()
}

fn write_json<T: Serialize>(path: &Path, value: &T) -> Result<()> {
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent)?;
    }
    let tmp = path.with_extension(format!(
        "tmp.{}.{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .as_nanos()
    ));
    fs::write(&tmp, serde_json::to_vec_pretty(value)?)?;
    fs::rename(&tmp, path).with_context(|| format!("rename {}", path.display()))?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn held_writes_replay_in_order() {
        let dir = tempfile::tempdir().unwrap();
        set_hold(dir.path(), "acme", true).unwrap();
        assert!(is_held(dir.path(), "acme"));
        enqueue(dir.path(), "acme", "one").unwrap();
        enqueue(dir.path(), "acme", "two").unwrap();
        let mut seen = Vec::new();
        let n = replay_pending(dir.path(), "acme", |body| {
            seen.push(body.to_owned());
            Ok(())
        })
        .unwrap();
        assert_eq!(n, 2);
        assert_eq!(seen, vec!["one".to_string(), "two".to_string()]);
        assert!(pending(dir.path(), "acme").is_empty());
        set_hold(dir.path(), "acme", false).unwrap();
        assert!(!is_held(dir.path(), "acme"));
    }

    #[test]
    fn replay_stops_on_ingest_failure() {
        let dir = tempfile::tempdir().unwrap();
        enqueue(dir.path(), "acme", "one").unwrap();
        let err = replay_pending(dir.path(), "acme", |_| anyhow::bail!("boom")).unwrap_err();
        assert!(err.to_string().contains("boom"));
    }
}
