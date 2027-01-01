//! Cross-process hold queue for refresh rebase. Each write is its own file so
//! enqueue and completion cannot clobber each other. `wait_done` removes the
//! files after it reads `done=true`.

use std::fs::{self, File, OpenOptions};
use std::os::unix::io::AsRawFd;
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

use anyhow::{Context, Result};
use serde::{Deserialize, Serialize};

pub const HOLD_SECS: u64 = 30;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct HeldWrite {
    pub id: String,
    pub body: String,
    #[serde(default)]
    pub done: bool,
    #[serde(default)]
    pub error: Option<String>,
}

pub struct HoldGuard {
    state_dir: PathBuf,
    tenant: String,
    active: bool,
}

impl HoldGuard {
    pub fn acquire(state_dir: &Path, tenant: &str) -> Result<Self> {
        set_hold(state_dir, tenant, true)?;
        Ok(Self {
            state_dir: state_dir.to_path_buf(),
            tenant: tenant.to_owned(),
            active: true,
        })
    }

    pub fn release(&mut self) -> Result<()> {
        if self.active {
            set_hold(&self.state_dir, &self.tenant, false)?;
            self.active = false;
        }
        Ok(())
    }
}

impl Drop for HoldGuard {
    fn drop(&mut self) {
        if self.active {
            let _ = set_hold(&self.state_dir, &self.tenant, false);
        }
    }
}

pub fn queue_dir(state_dir: &Path, tenant: &str) -> PathBuf {
    state_dir.join("held").join(tenant)
}

fn hold_flag_path(state_dir: &Path, tenant: &str) -> PathBuf {
    queue_dir(state_dir, tenant).join("HOLD")
}

fn lock_path(state_dir: &Path, tenant: &str) -> PathBuf {
    queue_dir(state_dir, tenant).join(".lock")
}

fn write_path(state_dir: &Path, tenant: &str, id: &str) -> PathBuf {
    queue_dir(state_dir, tenant).join(format!("{id}.json"))
}

struct DirLock {
    file: File,
}

impl DirLock {
    fn acquire(state_dir: &Path, tenant: &str) -> Result<Self> {
        fs::create_dir_all(queue_dir(state_dir, tenant))?;
        let file = OpenOptions::new()
            .create(true)
            .write(true)
            .truncate(false)
            .open(lock_path(state_dir, tenant))?;
        flock_exclusive(&file)?;
        Ok(Self { file })
    }
}

impl Drop for DirLock {
    fn drop(&mut self) {
        let _ = flock_unlock(&self.file);
    }
}

fn flock_shared(file: &File) -> Result<()> {
    const LOCK_SH: i32 = 1;
    let rc = unsafe { flock(file.as_raw_fd(), LOCK_SH) };
    if rc != 0 {
        anyhow::bail!("flock shared failed");
    }
    Ok(())
}

fn flock_exclusive(file: &File) -> Result<()> {
    const LOCK_EX: i32 = 2;
    let rc = unsafe { flock(file.as_raw_fd(), LOCK_EX) };
    if rc != 0 {
        anyhow::bail!("flock exclusive failed");
    }
    Ok(())
}

fn flock_unlock(file: &File) -> Result<()> {
    const LOCK_UN: i32 = 8;
    let rc = unsafe { flock(file.as_raw_fd(), LOCK_UN) };
    if rc != 0 {
        anyhow::bail!("flock unlock failed");
    }
    Ok(())
}

extern "C" {
    fn flock(fd: i32, operation: i32) -> i32;
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct HoldOwner {
    pub pid: u32,
    #[serde(default)]
    pub kind: String,
}

pub fn set_hold(state_dir: &Path, tenant: &str, held: bool) -> Result<()> {
    fs::create_dir_all(state_dir)?;
    let _lock = DirLock::acquire(state_dir, tenant)?;
    let flag = hold_flag_path(state_dir, tenant);
    if held {
        let owner = HoldOwner {
            pid: std::process::id(),
            kind: current_refresh_kind(state_dir).unwrap_or_else(|| "hold".into()),
        };
        fs::write(&flag, serde_json::to_vec(&owner)?)?;
    } else if flag.exists() {
        fs::remove_file(&flag)?;
    }
    Ok(())
}

pub fn is_held(state_dir: &Path, tenant: &str) -> bool {
    hold_flag_path(state_dir, tenant).exists()
}

pub fn hold_owner(state_dir: &Path, tenant: &str) -> Option<HoldOwner> {
    let bytes = fs::read(hold_flag_path(state_dir, tenant)).ok()?;
    serde_json::from_slice(&bytes).ok().or_else(|| {
        // Legacy flags stored a bare `1`. Treat them as an unknown owner.
        Some(HoldOwner {
            pid: 0,
            kind: "legacy".into(),
        })
    })
}

pub fn pid_alive(pid: u32) -> bool {
    if pid == 0 {
        return false;
    }
    Path::new(&format!("/proc/{pid}")).exists()
}

fn refresh_marker_path(state_dir: &Path) -> PathBuf {
    state_dir.join("refresh.lock")
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RefreshMarker {
    pub pid: u32,
    pub kind: String,
}

pub fn mark_refresh_in_progress(state_dir: &Path, kind: &str) -> Result<()> {
    fs::create_dir_all(state_dir)?;
    let marker = RefreshMarker {
        pid: std::process::id(),
        kind: kind.to_owned(),
    };
    fs::write(refresh_marker_path(state_dir), serde_json::to_vec(&marker)?)?;
    Ok(())
}

pub fn clear_refresh_in_progress(state_dir: &Path) -> Result<()> {
    let path = refresh_marker_path(state_dir);
    if path.exists() {
        fs::remove_file(path)?;
    }
    Ok(())
}

pub fn refresh_marker(state_dir: &Path) -> Option<RefreshMarker> {
    let bytes = fs::read(refresh_marker_path(state_dir)).ok()?;
    serde_json::from_slice(&bytes).ok()
}

pub fn refresh_in_progress(state_dir: &Path) -> bool {
    match refresh_marker(state_dir) {
        Some(marker) => pid_alive(marker.pid),
        None => false,
    }
}

fn current_refresh_kind(state_dir: &Path) -> Option<String> {
    refresh_marker(state_dir).map(|m| m.kind)
}

/// A hold is stale when its owner pid is gone, or when run state says no
/// refresh/upgrade/rollback is in progress.
pub fn is_stale_hold(state_dir: &Path, tenant: &str) -> bool {
    if !is_held(state_dir, tenant) {
        return false;
    }
    let owner_alive = hold_owner(state_dir, tenant)
        .map(|owner| pid_alive(owner.pid))
        .unwrap_or(false);
    !owner_alive || !refresh_in_progress(state_dir)
}

pub struct RefreshGuard {
    state_dir: PathBuf,
}

impl RefreshGuard {
    pub fn acquire(state_dir: &Path, kind: &str) -> Result<Self> {
        mark_refresh_in_progress(state_dir, kind)?;
        Ok(Self {
            state_dir: state_dir.to_path_buf(),
        })
    }
}

impl Drop for RefreshGuard {
    fn drop(&mut self) {
        let _ = clear_refresh_in_progress(&self.state_dir);
    }
}

/// Replay held writes with `ingest`, then clear the hold. Used by recovery
/// and by unit tests with a fake sink.
pub fn recover_stale_hold<F>(state_dir: &Path, tenant: &str, ingest: F) -> Result<usize>
where
    F: FnMut(&str) -> Result<()>,
{
    if !is_stale_hold(state_dir, tenant) {
        return Ok(0);
    }
    let n = replay_pending(state_dir, tenant, ingest)?;
    set_hold(state_dir, tenant, false)?;
    Ok(n)
}

/// Shared lock held for the whole direct ingest. Refresh takes the exclusive
/// hold-dir lock, so it cannot export until in-flight direct writes finish.
pub struct DirectGuard {
    file: File,
}

impl Drop for DirectGuard {
    fn drop(&mut self) {
        let _ = flock_unlock(&self.file);
    }
}

/// Decide hold vs direct write under the hold-dir lock.
/// `Ok(None)` means the tenant is held and the caller must enqueue.
/// `Ok(Some(guard))` means the caller may write directly and must keep the
/// guard until that write finishes.
pub fn admit_write(state_dir: &Path, tenant: &str) -> Result<Option<DirectGuard>> {
    fs::create_dir_all(queue_dir(state_dir, tenant))?;
    let file = OpenOptions::new()
        .create(true)
        .write(true)
        .truncate(false)
        .open(lock_path(state_dir, tenant))?;
    flock_shared(&file)?;
    if is_held(state_dir, tenant) {
        let _ = flock_unlock(&file);
        return Ok(None);
    }
    Ok(Some(DirectGuard { file }))
}

/// Block until no direct writer still holds the shared lock.
pub fn wait_direct_idle(state_dir: &Path, tenant: &str) -> Result<()> {
    let _lock = DirLock::acquire(state_dir, tenant)?;
    Ok(())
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
    let _lock = DirLock::acquire(state_dir, tenant)?;
    write_json(
        &write_path(state_dir, tenant, &id),
        &HeldWrite {
            id: id.clone(),
            body: body.to_owned(),
            done: false,
            error: None,
        },
    )?;
    Ok(id)
}

pub fn pending(state_dir: &Path, tenant: &str) -> Vec<HeldWrite> {
    let mut writes = Vec::new();
    let Ok(entries) = fs::read_dir(queue_dir(state_dir, tenant)) else {
        return writes;
    };
    for entry in entries.flatten() {
        let path = entry.path();
        if path.extension().and_then(|e| e.to_str()) != Some("json") {
            continue;
        }
        if let Ok(bytes) = fs::read(&path) {
            if let Ok(write) = serde_json::from_slice::<HeldWrite>(&bytes) {
                if !write.done {
                    writes.push(write);
                }
            }
        }
    }
    writes.sort_by(|a, b| a.id.cmp(&b.id));
    writes
}

pub fn mark_done(state_dir: &Path, tenant: &str, id: &str, error: Option<String>) -> Result<()> {
    let _lock = DirLock::acquire(state_dir, tenant)?;
    let path = write_path(state_dir, tenant, id);
    let mut write: HeldWrite = serde_json::from_slice(&fs::read(&path)?)
        .with_context(|| format!("read held write {id}"))?;
    write.done = true;
    write.error = error;
    write_json(&path, &write)
}

pub fn write_status(state_dir: &Path, tenant: &str, id: &str) -> Option<HeldWrite> {
    fs::read(write_path(state_dir, tenant, id))
        .ok()
        .and_then(|b| serde_json::from_slice(&b).ok())
}

pub fn remove_write(state_dir: &Path, tenant: &str, id: &str) -> Result<()> {
    let path = write_path(state_dir, tenant, id);
    if path.exists() {
        fs::remove_file(path)?;
    }
    Ok(())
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
                let _ = remove_write(state_dir, tenant, id);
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

    #[tokio::test]
    async fn wait_done_sees_done_after_replay_and_removes_file() {
        let dir = tempfile::tempdir().unwrap();
        let id = enqueue(dir.path(), "acme", "payload").unwrap();
        replay_pending(dir.path(), "acme", |_| Ok(())).unwrap();
        let done = wait_done(dir.path(), "acme", &id, Duration::from_secs(1))
            .await
            .unwrap();
        assert!(done.done);
        assert!(done.error.is_none());
        assert!(write_status(dir.path(), "acme", &id).is_none());
    }

    #[test]
    fn hold_guard_clears_flag_on_drop() {
        let dir = tempfile::tempdir().unwrap();
        {
            let _guard = HoldGuard::acquire(dir.path(), "acme").unwrap();
            assert!(is_held(dir.path(), "acme"));
        }
        assert!(!is_held(dir.path(), "acme"));
    }

    #[test]
    fn concurrent_enqueues_do_not_lose_writes() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().to_path_buf();
        let mut joins = Vec::new();
        for i in 0..8 {
            let path = path.clone();
            joins.push(std::thread::spawn(move || {
                enqueue(&path, "acme", &format!("body-{i}")).unwrap();
            }));
        }
        for join in joins {
            join.join().unwrap();
        }
        assert_eq!(pending(dir.path(), "acme").len(), 8);
    }

    #[test]
    fn hold_flag_is_per_tenant() {
        let dir = tempfile::tempdir().unwrap();
        set_hold(dir.path(), "acme", true).unwrap();
        assert!(is_held(dir.path(), "acme"));
        assert!(!is_held(dir.path(), "beta"));
        set_hold(dir.path(), "beta", true).unwrap();
        set_hold(dir.path(), "acme", false).unwrap();
        assert!(!is_held(dir.path(), "acme"));
        assert!(is_held(dir.path(), "beta"));
    }

    #[test]
    fn refresh_waits_for_in_flight_direct_write_before_export() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().to_path_buf();
        let store = std::sync::Arc::new(std::sync::Mutex::new(Vec::<String>::new()));
        let started = std::sync::Arc::new(std::sync::Barrier::new(2));
        let writer_store = store.clone();
        let writer_path = path.clone();
        let writer_started = started.clone();
        let writer = std::thread::spawn(move || {
            let guard = admit_write(&writer_path, "beta")
                .unwrap()
                .expect("direct write before hold");
            writer_started.wait();
            std::thread::sleep(Duration::from_millis(80));
            writer_store.lock().unwrap().push("load-beta-709".into());
            drop(guard);
        });
        started.wait();
        set_hold(&path, "beta", true).unwrap();
        wait_direct_idle(&path, "beta").unwrap();
        let exported = store.lock().unwrap().clone();
        writer.join().unwrap();
        assert_eq!(exported, vec!["load-beta-709".to_string()]);
        assert!(admit_write(&path, "beta").unwrap().is_none());
        enqueue(&path, "beta", "after-hold").unwrap();
        set_hold(&path, "beta", false).unwrap();
    }

    #[test]
    fn held_admit_does_not_take_a_direct_guard() {
        let dir = tempfile::tempdir().unwrap();
        set_hold(dir.path(), "acme", true).unwrap();
        assert!(admit_write(dir.path(), "acme").unwrap().is_none());
        set_hold(dir.path(), "acme", false).unwrap();
        assert!(admit_write(dir.path(), "acme").unwrap().is_some());
    }

    #[test]
    fn stale_hold_replays_and_clears_when_owner_is_gone() {
        let dir = tempfile::tempdir().unwrap();
        set_hold(dir.path(), "acme", true).unwrap();
        enqueue(dir.path(), "acme", "kept-write").unwrap();
        // Overwrite the owner with a pid that cannot be alive.
        let flag = dir.path().join("held").join("acme").join("HOLD");
        fs::write(&flag, br#"{"pid":999999991,"kind":"refresh"}"#).unwrap();
        assert!(is_stale_hold(dir.path(), "acme"));
        let mut seen = Vec::new();
        let n = recover_stale_hold(dir.path(), "acme", |body| {
            seen.push(body.to_owned());
            Ok(())
        })
        .unwrap();
        assert_eq!(n, 1);
        assert_eq!(seen, vec!["kept-write".to_string()]);
        assert!(!is_held(dir.path(), "acme"));
        assert!(pending(dir.path(), "acme").is_empty());
    }

    #[test]
    fn live_refresh_hold_is_not_stale() {
        let dir = tempfile::tempdir().unwrap();
        let _refresh = RefreshGuard::acquire(dir.path(), "refresh").unwrap();
        set_hold(dir.path(), "acme", true).unwrap();
        assert!(refresh_in_progress(dir.path()));
        assert!(!is_stale_hold(dir.path(), "acme"));
        let n = recover_stale_hold(dir.path(), "acme", |_| Ok(())).unwrap();
        assert_eq!(n, 0);
        assert!(is_held(dir.path(), "acme"));
    }

    #[test]
    fn hold_is_stale_when_run_state_says_no_refresh() {
        let dir = tempfile::tempdir().unwrap();
        set_hold(dir.path(), "acme", true).unwrap();
        assert!(!refresh_in_progress(dir.path()));
        assert!(is_stale_hold(dir.path(), "acme"));
    }
}
